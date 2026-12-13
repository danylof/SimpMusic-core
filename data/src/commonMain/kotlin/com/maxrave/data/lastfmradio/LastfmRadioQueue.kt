package com.maxrave.data.lastfmradio

import com.maxrave.common.Config
import com.maxrave.data.db.getDatabasePath
import com.maxrave.data.parser.search.parseSearchSong
import com.maxrave.domain.data.model.browse.album.Track
import com.maxrave.domain.data.model.searchResult.songs.Album
import com.maxrave.domain.data.model.searchResult.songs.Artist
import com.maxrave.domain.data.model.searchResult.songs.Thumbnail
import com.maxrave.domain.mediaservice.handler.PlaylistType
import com.maxrave.domain.manager.DataStoreManager
import com.maxrave.domain.mediaservice.handler.MediaPlayerHandler
import com.maxrave.domain.mediaservice.handler.QueueData
import com.maxrave.domain.utils.LASTFM_RADIO_PLAYLIST_ID
import com.maxrave.domain.utils.toTrack
import com.maxrave.kotlinytmusicscraper.YouTube
import com.maxrave.logger.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import okio.Path
import okio.Path.Companion.toPath
import org.simpmusic.lastfmradio.api.LastfmReadClient
import org.simpmusic.lastfmradio.api.LastfmReadConfig
import org.simpmusic.lastfmradio.api.ResponseCache
import org.simpmusic.lastfmradio.engine.RadioTuning
import org.simpmusic.lastfmradio.engine.StationConfig
import org.simpmusic.lastfmradio.match.CachingTrackMatcher
import org.simpmusic.lastfmradio.match.MatchCandidate
import org.simpmusic.lastfmradio.session.LastfmRadioDataSource
import org.simpmusic.lastfmradio.session.RadioSession

// LFM-RADIO: fork feature (SPEC §3.4–3.5). Both media handlers' loadMore() delegate here.

private const val TAG = "LfmRadio"

/**
 * Plays Last.fm stations through the app's queue. One station at a time.
 *
 * This is the only place that knows both sides: the `:lastfmRadio` session, which decides what plays,
 * and upstream's [MediaPlayerHandler], which plays it. Keeping it here lets the hooks in the two
 * handlers stay one branch each, with no station logic copied into them.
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
    private val youTube: YouTube,
    private val readConfig: () -> LastfmReadConfig?,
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

    private val _notice = MutableStateFlow<String?>(null)

    /** One line for the queue UI (SPEC §3.4), set while the station is covering with YouTube's radio. */
    val notice: StateFlow<String?> = _notice.asStateFlow()

    sealed interface StartResult {
        data object Started : StartResult

        /** No `LASTFM_API_KEY` in this build. */
        data object NoApiKey : StartResult

        data object NotLoggedIn : StartResult

        /** Last.fm or YouTube Music gave nothing playable for the first batch. */
        data object NothingPlayable : StartResult
    }

    private class Station(
        val playlistId: String,
        val session: RadioSession,
        /** The session's own scope, cancelled when another station starts, so its expansion stops calling Last.fm. */
        val scope: CoroutineScope,
        var next: Deferred<List<Track>>,
    )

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
        val client = client ?: return StartResult.NoApiKey
        val user = dataStoreManager.lastfmUsername.first().takeIf { it.isNotBlank() } ?: return StartResult.NotLoggedIn
        val stationScope = CoroutineScope(scope.coroutineContext + SupervisorJob(scope.coroutineContext[Job]))
        val session = RadioSession(config, LastfmRadioDataSource(client, user), stationScope, tuning)
        val first = resolveBatch(session)
        if (first.isEmpty()) {
            stationScope.cancel()
            return StartResult.NothingPlayable
        }
        val playlistId = "${LASTFM_RADIO_PLAYLIST_ID}_${config.kind.name}"
        lock.withLock {
            station?.scope?.cancel()
            station = Station(playlistId, session, stationScope, prefetch(stationScope, session))
        }
        _notice.value = null
        // The player is driven from the main thread (Android's player requires it); upstream switches
        // there the same way before it adds media items.
        withContext(Dispatchers.Main) {
            handler.reset()
            handler.setQueueData(
                QueueData.Data(
                    listTracks = first,
                    firstPlayedTrack = first.first(),
                    playlistId = playlistId,
                    playlistName = "Last.fm Radio · ${config.kind.label()}",
                    playlistType = PlaylistType.RADIO,
                    continuation = null,
                ),
            )
            handler.loadMediaItem(first.first(), Config.PLAYLIST_CLICK, 0)
        }
        Logger.i(TAG, "Started ${config.kind} with ${first.size} tracks")
        return StartResult.Started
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
        scope.launch {
            // A batch is already on its way; the paging trigger fires again once it lands.
            if (!lock.tryLock()) return@launch
            try {
                val active = station?.takeIf { it.playlistId == playlistId }
                if (active == null) {
                    // A queue restored after a restart has no session yet; rebuilding one is SPEC §8.4.
                    fallBack(handler, "No Last.fm station is running")
                    return@launch
                }
                repeat(tuning.failedBatchesBeforeFallback) { attempt ->
                    val batch = active.next.await()
                    active.next = prefetch(active.scope, active.session)
                    if (batch.isNotEmpty()) {
                        _notice.value = null
                        withContext(Dispatchers.Main) { handler.loadMoreCatalog(ArrayList(batch)) }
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
    ): Deferred<List<Track>> = stationScope.async { resolveBatch(session) }

    private suspend fun resolveBatch(session: RadioSession): List<Track> =
        try {
            session.nextBatch(tuning.batchSize) { pick -> matcher.match(pick)?.toTrack() }.map { it.match }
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

private fun org.simpmusic.lastfmradio.engine.StationKind.label(): String = name.lowercase().replace('_', ' ').replaceFirstChar { it.uppercase() }

private fun Track.toCandidate() =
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
