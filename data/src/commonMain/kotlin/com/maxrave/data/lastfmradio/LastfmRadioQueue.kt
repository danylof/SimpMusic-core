package com.maxrave.data.lastfmradio

import com.maxrave.common.Config
import com.maxrave.data.db.getDatabasePath
import com.maxrave.data.parser.search.parseSearchSong
import com.maxrave.domain.data.model.browse.album.Track
import com.maxrave.domain.data.model.searchResult.songs.Album
import com.maxrave.domain.data.model.searchResult.songs.Artist
import com.maxrave.domain.data.model.searchResult.songs.Thumbnail
import com.maxrave.domain.manager.DataStoreManager
import com.maxrave.domain.mediaservice.handler.MediaPlayerHandler
import com.maxrave.domain.mediaservice.handler.PlaylistType
import com.maxrave.domain.mediaservice.handler.QueueData
import com.maxrave.domain.mediaservice.handler.SimpleMediaState
import com.maxrave.domain.repository.SongRepository
import com.maxrave.domain.utils.LASTFM_RADIO_PLAYLIST_ID
import com.maxrave.domain.utils.toTrack
import com.maxrave.kotlinytmusicscraper.YouTube
import com.maxrave.ktorext.network.AppNetwork
import com.maxrave.logger.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.filterIsInstance
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import okio.Path
import okio.Path.Companion.toPath
import org.simpmusic.lastfmradio.api.LastfmPeriod
import org.simpmusic.lastfmradio.api.LastfmReadClient
import org.simpmusic.lastfmradio.api.LastfmReadConfig
import org.simpmusic.lastfmradio.api.ResponseCache
import org.simpmusic.lastfmradio.engine.ArtistKey
import org.simpmusic.lastfmradio.engine.Familiarity
import org.simpmusic.lastfmradio.engine.RadioPick
import org.simpmusic.lastfmradio.engine.RadioSuggestions
import org.simpmusic.lastfmradio.engine.RadioTuning
import org.simpmusic.lastfmradio.engine.Released
import org.simpmusic.lastfmradio.engine.StationConfig
import org.simpmusic.lastfmradio.engine.StationKind
import org.simpmusic.lastfmradio.engine.TrackKey
import org.simpmusic.lastfmradio.engine.suggestArtists
import org.simpmusic.lastfmradio.engine.suggestGenres
import org.simpmusic.lastfmradio.match.CachingReleaseCatalog
import org.simpmusic.lastfmradio.match.CachingTrackMatcher
import org.simpmusic.lastfmradio.match.MatchCandidate
import org.simpmusic.lastfmradio.session.LastfmRadioDataSource
import org.simpmusic.lastfmradio.session.RadioSession
import org.simpmusic.lastfmradio.session.ResolvedPick
import org.simpmusic.lastfmradio.session.SavedStation
import org.simpmusic.lastfmradio.session.genresOf
import org.simpmusic.lastfmradio.session.nearbyGenresOf
import org.simpmusic.lastfmradio.session.isEarlyExit
import kotlin.random.Random

// LFM-RADIO: fork feature (SPEC §3.4–3.5, §4.7). Both media handlers' loadMore() delegate here.

private const val TAG = "LfmRadio"

/** DataStore key of the running station (settings + recent picks), read back after a restart. */
private const val SAVED_STATION_KEY = "lfm_radio_saved_station"

/**
 * Plays Last.fm stations through the app's queue. One station at a time.
 *
 * This is the only place that knows both sides: the `:lastfmRadio` session, which decides what plays,
 * and upstream's [MediaPlayerHandler], which plays it. Keeping it here lets the hooks in the two
 * handlers stay one branch each, with no station logic copied into them. Restore and feedback need no
 * hooks at all:
 * - **Restore.** Upstream already restores the queue with its id. When that queue asks for more, the
 *   station is rebuilt here from what [persist] saved.
 * - **Feedback.** Skips and loves are read from the player's and the song's own state flows.
 *
 * Work runs in [scope] rather than a caller's scope, so a batch keeps resolving when the screen that
 * asked for it goes away. [lock] guards [station], and it is also how a second loadMore() call arriving
 * while a batch is on its way gets turned away.
 *
 * @param readConfig the API key; supplied by the app, which is where BuildKonfig lives. Read lazily,
 *   so DI module order doesn't matter.
 */
class LastfmRadioQueue(
    private val dataStoreManager: DataStoreManager,
    private val songRepository: SongRepository,
    private val youTube: YouTube,
    private val readConfig: () -> LastfmReadConfig?,
    private val blocklist: BlocklistStore,
    private val tuning: RadioTuning = RadioTuning(),
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val lock = Mutex()
    private var station: Station? = null

    // Next to the database: app-private, and it survives cache clearing, which matters for graph data
    // kept for weeks.
    private val cacheRoot: Path? by lazy {
        runCatching { getDatabasePath().toPath().parent?.parent?.div("lastfm-radio") }.getOrNull()
    }

    private val client: LastfmReadClient? by lazy {
        readConfig()?.takeIf { it.apiKey.isNotBlank() }?.let { LastfmReadClient.create(it, cacheRoot?.div("responses")) }
    }

    private val matcher by lazy {
        CachingTrackMatcher(search = ::searchSongs, cache = ResponseCache(cacheRoot?.div("matches")), tuning = tuning)
    }

    // One instance for every station, so its cache lock is shared too.
    private val releaseCatalog by lazy {
        CachingReleaseCatalog(YouTubeReleaseCatalog(youTube), ResponseCache(cacheRoot?.div("releases")), tuning)
    }

    private val _notice = MutableStateFlow<String?>(null)

    /** One line for the queue UI (SPEC §3.4), set while the station is covering with YouTube's radio. */
    val notice: StateFlow<String?> = _notice.asStateFlow()

    /** Whether this build has a Last.fm read key at all; the station picker says so when it doesn't. */
    val isAvailable: Boolean get() = client != null

    sealed interface StartResult {
        data object Started : StartResult

        /** No `LASTFM_API_KEY` in this build. */
        data object NoApiKey : StartResult

        data object NotLoggedIn : StartResult

        /** "Downloaded music only" is on: a station needs Last.fm and YouTube Music. */
        data object Offline : StartResult

        /** Last.fm or YouTube Music gave nothing playable for the first batch. */
        data object NothingPlayable : StartResult
    }

    private class Station(
        val playlistId: String,
        val session: RadioSession,
        /** The session's own scope, cancelled when another station starts, so its expansion stops calling Last.fm. */
        val scope: CoroutineScope,
        var next: Deferred<List<ResolvedPick<Track>>>,
    ) {
        /** Each queued track's pick, by videoId, for feedback. An atomic reference: written by batches, read by observers. */
        val picks = MutableStateFlow<Map<String, ResolvedPick<Track>>>(emptyMap())

        fun remember(batch: List<ResolvedPick<Track>>) = picks.update { it + batch.associateBy { resolved -> resolved.match.videoId } }
    }

    /** Starts [config] in the background and reports how it went. */
    fun launch(
        config: StationConfig,
        handler: MediaPlayerHandler,
        onResult: (StartResult) -> Unit,
    ) {
        scope.launch { onResult(start(config, handler)) }
    }

    /**
     * Builds the session, resolves the first batch and hands it to [handler], the way Replay Mix
     * starts. The queue id starts with `RD`, so the player treats it as a radio.
     */
    suspend fun start(
        config: StationConfig,
        handler: MediaPlayerHandler,
    ): StartResult {
        val (session, stationScope) =
            when (val opened = open(config, restored = emptyList())) {
                is Opened.Ready -> opened.session to opened.scope
                is Opened.Failed -> return opened.result
            }
        // Only the first track before playing: matching a whole batch first took 5–10 s more. The rest
        // of the batch is fetched while it plays (install() prefetches, keepAhead() fills the queue).
        val first = resolveBatch(session, tuning.firstBatchSize)
        if (first.isEmpty()) {
            stationScope.cancel()
            return StartResult.NothingPlayable
        }
        val playlistId = playlistIdOf(config.kind)
        val tracks = first.map { it.match }
        lock.withLock {
            station?.scope?.cancel()
            station = install(playlistId, session, stationScope, first, handler)
        }
        play(handler, tracks, playlistId, stationName(config))
        Logger.i(TAG, "Started ${config.kind} with ${tracks.size} tracks")
        return StartResult.Started
    }

    /** [startFromSong] in the background, for the song menu, which closes at once. */
    fun launchFromSong(
        config: StationConfig,
        lead: Track,
        handler: MediaPlayerHandler,
        onResult: (StartResult) -> Unit,
    ) {
        scope.launch { onResult(startFromSong(config, lead, handler)) }
    }

    /**
     * Song radio: [lead] plays at once, then a Similar-to station around its artist ([config]'s seed).
     *
     * Unlike [start] it doesn't wait for a first batch, because the song itself is the first track;
     * [keepAhead] fetches the batch while it plays. The song starts the session's history, so the
     * station won't hand it out again and keeps the usual spacing after its artist.
     */
    suspend fun startFromSong(
        config: StationConfig,
        lead: Track,
        handler: MediaPlayerHandler,
    ): StartResult {
        val seed = config.seedArtist ?: return StartResult.NothingPlayable
        val leadPick =
            RadioPick(
                artist = seed,
                title = lead.title,
                durationSeconds = lead.durationSeconds,
                artistKey = ArtistKey.of(seed),
                trackKey = TrackKey.of(seed, lead.title),
                familiarity = Familiarity.KNOWN,
                score = 0.0,
                listeners = null,
            )
        val (session, stationScope) =
            when (val opened = open(config, restored = listOf(leadPick))) {
                is Opened.Ready -> opened.session to opened.scope
                is Opened.Failed -> return opened.result
            }
        val playlistId = playlistIdOf(config.kind)
        lock.withLock {
            station?.scope?.cancel()
            station = install(playlistId, session, stationScope, first = emptyList(), handler)
        }
        play(handler, listOf(lead), playlistId, "Last.fm Radio · ${lead.title}")
        Logger.i(TAG, "Started song radio from ${lead.videoId}, seed $seed")
        return StartResult.Started
    }

    /** Replaces the queue with [tracks] and plays the first, the way Replay Mix starts. */
    private suspend fun play(
        handler: MediaPlayerHandler,
        tracks: List<Track>,
        playlistId: String,
        name: String,
    ) {
        _notice.value = null
        // The player is driven from the main thread (Android's player requires it); upstream switches
        // there the same way before it adds media items.
        withContext(Dispatchers.Main) {
            handler.reset()
            handler.setQueueData(
                QueueData.Data(
                    listTracks = tracks,
                    firstPlayedTrack = tracks.first(),
                    playlistId = playlistId,
                    playlistName = name,
                    playlistType = PlaylistType.RADIO,
                    continuation = null,
                ),
            )
            handler.loadMediaItem(tracks.first(), Config.PLAYLIST_CLICK, 0)
        }
    }

    /**
     * Both handlers' loadMore() branch for a station queue. Returns at once; tracks arrive through
     * [MediaPlayerHandler.loadMoreCatalog]. The session never hands the queue over to a YouTube radio
     * the way Replay Mix does.
     */
    fun loadMore(
        handler: MediaPlayerHandler,
        playlistId: String,
    ) {
        // The sleep timer stops at the end of the queue, so nothing is added after it. With "Downloaded music
        // only" on nothing new could play. The next track change asks again, should either be turned off.
        if (handler.sleepTimerState.value.atQueueEnd || AppNetwork.current.offlineOnly) return
        scope.launch {
            // A batch is already on its way; keepAhead() checks again once it lands.
            if (!lock.tryLock()) return@launch
            try {
                val active = station?.takeIf { it.playlistId == playlistId } ?: restore(playlistId, handler)
                if (active == null) {
                    fallBack(handler, "Last.fm station couldn't be restored, playing YouTube radio")
                    return@launch
                }
                repeat(tuning.failedBatchesBeforeFallback) { attempt ->
                    val batch = active.next.await()
                    active.next = prefetch(active.scope, active.session)
                    if (batch.isNotEmpty()) {
                        _notice.value = null
                        active.remember(batch)
                        active.scope.launch { persist(active) }
                        withContext(Dispatchers.Main) {
                            // If the queue ran dry, playback stopped at its end: start again at the first new track.
                            val resumeAt = handler.player.mediaItemCount.takeIf { handler.simpleMediaState.value is SimpleMediaState.Ended }
                            handler.loadMoreCatalog(ArrayList(batch.map { it.match }))
                            resumeAt?.let { handler.playMediaItemInMediaSource(it) }
                        }
                        return@launch
                    }
                    Logger.w(TAG, "Empty batch (attempt ${attempt + 1})")
                    delay(RETRY_DELAY_MILLIS)
                }
                fallBack(handler, "Last.fm unavailable, playing YouTube radio")
            } finally {
                lock.unlock()
            }
        }
    }

    /**
     * The Home panel (SPEC §5.1): artists of three kinds drawn from the user's charts, plus some of their
     * genres and of the genres next to them. Null without a key or a login, or when a chart didn't
     * load: suggesting from partial charts could offer an artist played last week as "not played
     * lately". Genres that can't be worked out are just left empty. [avoid] and [avoidGenres] are the
     * previous panel's picks.
     */
    suspend fun suggestions(
        avoid: Collection<String>,
        avoidGenres: Collection<String> = emptyList(),
        random: Random = Random.Default,
    ): RadioSuggestions? {
        val source = readSource() ?: return null
        val charts =
            coroutineScope {
                listOf(LastfmPeriod.WEEK, LastfmPeriod.QUARTER, LastfmPeriod.OVERALL)
                    .map { period -> async { source.topArtists(period, tuning.suggestChartLimit) } }
                    .awaitAll()
            }
        // Blocked artists are left out of the charts, so no card offers them.
        val (week, quarter, overall) = charts.map { chart -> chart?.filterNot { blocklist.current.blocksArtist(it.name) } }
        if (week == null || quarter == null || overall == null) return null
        val artists = random.suggestArtists(week, quarter, overall, avoid.mapTo(HashSet()) { ArtistKey.of(it) }, tuning)
        val own = source.genresOf(overall, tuning)
        // Page 1 of the library is the overall chart above, so only the later pages are new requests.
        val library = source.libraryArtists(tuning.libraryChartLimit, tuning.libraryChartPages) ?: overall
        val nearby = source.nearbyGenresOf(library, own, tuning)
        val genres = random.suggestGenres(own, tuning.suggestPerKind, avoidGenres)
        return artists.copy(
            genres = genres,
            nearby = random.suggestGenres(nearby, tuning.suggestPerKind, avoidGenres),
            // New releases in the user's genres: others than the Genre cards', while there are others.
            fresh = random.suggestGenres(own, tuning.suggestPerKind, avoidGenres + genres),
        )
    }

    /**
     * The user's top genres, strongest first, for the picker's Tag suggestions (SPEC §2 Tag). Empty
     * without a key or a login, or when Last.fm is unreachable and nothing is cached.
     */
    suspend fun userGenres(): List<String> {
        val source = readSource() ?: return emptyList()
        // The same chart request every station's cold start makes, so it's usually cached.
        val overall = source.topArtists(LastfmPeriod.OVERALL, tuning.topArtistsPerPeriod) ?: return emptyList()
        return source.genresOf(overall, tuning)
    }

    /**
     * Genres next to the user's [own] (from [userGenres]), strongest first, for the picker's Nearby
     * suggestions (SPEC §2 Tag). Slower than [userGenres] on a cold cache (about 60 requests), so the
     * picker asks for it second. Empty when it can't be worked out.
     */
    suspend fun nearbyGenres(own: List<String>): List<String> {
        val source = readSource() ?: return emptyList()
        val library = source.libraryArtists(tuning.libraryChartLimit, tuning.libraryChartPages) ?: return emptyList()
        return source.nearbyGenresOf(library, own, tuning)
    }

    private suspend fun readSource(): LastfmRadioDataSource? {
        val client = client ?: return null
        val user = dataStoreManager.lastfmUsername.first().takeIf { it.isNotBlank() } ?: return null
        return LastfmRadioDataSource(client, user)
    }

    /** The station a restored queue belongs to, rebuilt from [SAVED_STATION_KEY]; called under [lock]. */
    private suspend fun restore(
        playlistId: String,
        handler: MediaPlayerHandler,
    ): Station? {
        val saved = SavedStation.decode(dataStoreManager.getString(SAVED_STATION_KEY).first()) ?: return null
        val config = saved.config()?.takeIf { playlistIdOf(it.kind) == playlistId } ?: return null
        val opened = open(config, restored = saved.picks()) as? Opened.Ready ?: return null
        Logger.i(TAG, "Restored ${config.kind} with ${saved.history.size} past picks")
        station?.scope?.cancel()
        return install(playlistId, opened.session, opened.scope, first = emptyList(), handler).also { station = it }
    }

    private sealed interface Opened {
        class Ready(
            val session: RadioSession,
            val scope: CoroutineScope,
        ) : Opened

        class Failed(
            val result: StartResult,
        ) : Opened
    }

    private suspend fun open(
        config: StationConfig,
        restored: List<RadioPick>,
    ): Opened {
        val client = client ?: return Opened.Failed(StartResult.NoApiKey)
        if (AppNetwork.current.offlineOnly) return Opened.Failed(StartResult.Offline)
        val user = dataStoreManager.lastfmUsername.first().takeIf { it.isNotBlank() } ?: return Opened.Failed(StartResult.NotLoggedIn)
        val stationScope = CoroutineScope(scope.coroutineContext + SupervisorJob(scope.coroutineContext[Job]))
        val session =
            RadioSession(
                config,
                LastfmRadioDataSource(client, user),
                stationScope,
                tuning,
                restoredHistory = restored,
                catalog = releaseCatalog,
                blocked = { blocklist.current },
            )
        return Opened.Ready(session, stationScope)
    }

    /** Makes the station current: next batch on its way, state saved, feedback watched. */
    private fun install(
        playlistId: String,
        session: RadioSession,
        stationScope: CoroutineScope,
        first: List<ResolvedPick<Track>>,
        handler: MediaPlayerHandler,
    ): Station =
        Station(playlistId, session, stationScope, prefetch(stationScope, session)).also {
            it.remember(first)
            stationScope.launch { persist(it) }
            watchFeedback(it, handler)
            keepAhead(it, handler)
        }

    /**
     * Keeps [RadioTuning.tracksAhead] tracks queued after the current one, so the queue shows what's
     * coming and Next always has somewhere to go.
     *
     * Upstream's paging trigger isn't enough on its own: it runs only on a track change, and it skips
     * queues of 3 tracks or fewer. A station's first batch is often that short, because the session
     * hands over what it has while it is still expanding. Every batch that lands changes the queue, so
     * this checks again until the gap is filled. A batch that adds nothing changes nothing, so it waits
     * for the next track change rather than spinning.
     */
    private fun keepAhead(
        station: Station,
        handler: MediaPlayerHandler,
    ) {
        station.scope.launch {
            // combine re-emits whenever either flow changes; null while another queue is playing.
            combine(handler.queueData, handler.currentSongIndex) { queue, index ->
                queue?.data?.takeIf { it.playlistId == station.playlistId }?.let { it.listTracks.size - index - 1 }
            }.distinctUntilChanged().collect { ahead ->
                if (ahead != null && ahead < tuning.tracksAhead) loadMore(handler, station.playlistId)
            }
        }
    }

    private suspend fun persist(station: Station) {
        val saved = SavedStation.of(station.session.station, station.session.history(), tuning)
        dataStoreManager.putString(SAVED_STATION_KEY, saved.encode())
    }

    /**
     * Session feedback (§4.7), read from state upstream already publishes:
     * - **Skip:** the current track changed before the old one reached its end. The session then
     *   ignores anything heard for 30 s or more.
     * - **Love:** the playing track's liked flag turned on. Upstream sends that love to Last.fm itself.
     */
    private fun watchFeedback(
        station: Station,
        handler: MediaPlayerHandler,
    ) {
        station.scope.launch {
            var current = handler.nowPlaying.value?.mediaId
            var positionMillis = 0L
            merge(
                handler.nowPlaying.map { PlayerEvent.Now(it?.mediaId) },
                handler.simpleMediaState.filterIsInstance<SimpleMediaState.Progress>().map { PlayerEvent.Position(it.progress) },
            ).collect { event ->
                when (event) {
                    is PlayerEvent.Position -> positionMillis = event.millis
                    is PlayerEvent.Now ->
                        if (event.videoId != current) {
                            val left = current?.let { station.picks.value[it] }
                            if (left != null && isEarlyExit(positionMillis, left.match.durationSeconds, tuning)) {
                                station.session.onSkipped(left.pick, (positionMillis / 1000).toInt())
                            }
                            current = event.videoId
                            positionMillis = 0L
                        }
                }
            }
        }
        station.scope.launch {
            val loved = mutableSetOf<String>()
            handler.nowPlaying.map { it?.mediaId }.distinctUntilChanged().collectLatest { videoId ->
                val resolved = videoId?.let { station.picks.value[it] } ?: return@collectLatest
                var wasLiked: Boolean? = null
                songRepository.getSongAsFlow(videoId).map { it?.liked == true }.distinctUntilChanged().collect { liked ->
                    if (wasLiked == false && liked && loved.add(videoId)) station.session.onLoved(resolved.pick)
                    wasLiked = liked
                }
            }
        }
    }

    private sealed interface PlayerEvent {
        data class Now(
            val videoId: String?,
        ) : PlayerEvent

        data class Position(
            val millis: Long,
        ) : PlayerEvent
    }

    /** Once, for the last track; the next loadMore() tries the station again. */
    private fun fallBack(
        handler: MediaPlayerHandler,
        notice: String,
    ) {
        val last = handler.queueData.value?.data?.listTracks?.lastOrNull() ?: return
        Logger.w(TAG, "$notice; related tracks of ${last.videoId}")
        _notice.value = notice
        handler.getRelated(last.videoId)
    }

    private fun prefetch(
        stationScope: CoroutineScope,
        session: RadioSession,
    ): Deferred<List<ResolvedPick<Track>>> = stationScope.async { resolveBatch(session) }

    private suspend fun resolveBatch(
        session: RadioSession,
        size: Int = tuning.batchSize,
    ): List<ResolvedPick<Track>> =
        try {
            // A Released-filter pick comes with its recording from the release page: nothing to match.
            // A match that turns out blocked (by video or channel) is rejected, and the slot drawn again.
            session.nextBatch(size) { pick ->
                (pick.match ?: matcher.match(pick))?.takeUnless { blocklist.current.blocks(it) }?.toTrack()
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Logger.e(TAG, "Batch failed", e)
            emptyList()
        }

    /** One page of YouTube Music song results; null when the search did not complete. */
    private suspend fun searchSongs(query: String): List<MatchCandidate>? =
        youTube
            .search(query, YouTube.SearchFilter.FILTER_SONG)
            .mapCatching { result -> parseSearchSong(result).map { it.toTrack().toCandidate() } }
            .onFailure { Logger.w(TAG, "YouTube search failed: ${it.message}") }
            .getOrNull()

    private companion object {
        const val RETRY_DELAY_MILLIS = 2_000L
    }
}

private fun playlistIdOf(kind: StationKind) = "${LASTFM_RADIO_PLAYLIST_ID}_${kind.name}"

/** The queue header's title, e.g. "Last.fm Radio · Discovery" or "Last.fm Radio · Similar to Low". */
private fun stationName(config: StationConfig): String {
    val station =
        when (config.kind) {
            StationKind.LIBRARY -> "Library"
            StationKind.MIX -> "Mix"
            StationKind.DISCOVERY -> "Discovery"
            StationKind.SIMILAR_ARTIST -> "Similar to ${config.seedArtist}"
            StationKind.TAG -> "Tag: ${config.seedTag}"
        }
    val released =
        when (config.released) {
            Released.ANY -> null
            Released.RECENT -> "new releases"
            Released.Y2020S -> "2020s"
            Released.Y2010S -> "2010s"
            Released.Y2000S -> "2000s"
            Released.Y1990S -> "1990s"
            Released.Y1980S -> "1980s"
            Released.EARLIER -> "before 1980"
        }
    return listOfNotNull("Last.fm Radio", station, released).joinToString(" · ")
}

internal fun Track.toCandidate() =
    MatchCandidate(
        videoId = videoId,
        title = title,
        artists = artists.orEmpty().map { it.name },
        artistIds = artists.orEmpty().map { it.id.orEmpty() },
        durationSeconds = durationSeconds?.takeIf { it > 0 },
        videoType = videoType?.takeIf { it.isNotEmpty() },
        album = album?.name,
        thumbnailUrl = thumbnails?.lastOrNull()?.url,
    )

private fun MatchCandidate.toTrack() =
    Track(
        album = album?.let { Album(id = "", name = it) },
        artists = artists.mapIndexed { i, name -> Artist(id = artistIds.getOrNull(i)?.takeIf { it.isNotEmpty() }, name = name) },
        duration = null,
        durationSeconds = durationSeconds,
        isAvailable = true,
        isExplicit = false,
        likeStatus = null,
        thumbnails = thumbnailUrl?.let { listOf(Thumbnail(height = 544, url = it, width = 544)) },
        title = title,
        videoId = videoId,
        videoType = videoType,
        category = null,
        feedbackTokens = null,
        resultType = null,
    )
