package com.maxrave.data.lastfmradio

import com.maxrave.common.MERGING_DATA_TYPE
import com.maxrave.domain.data.model.blocked.BlockedContent
import com.maxrave.domain.data.model.browse.album.Track
import com.maxrave.domain.data.player.GenericMediaItem
import com.maxrave.domain.manager.DataStoreManager
import com.maxrave.domain.mediaservice.handler.MediaPlayerHandler
import com.maxrave.domain.mediaservice.handler.PlayerEvent
import com.maxrave.domain.mediaservice.handler.QueueData
import com.maxrave.domain.repository.BlockedContentRepository
import com.maxrave.logger.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.conflate
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.distinctUntilChangedBy
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import org.simpmusic.lastfmradio.engine.BlockedArtist
import org.simpmusic.lastfmradio.engine.BlockedSong
import org.simpmusic.lastfmradio.engine.Blocklist
import com.maxrave.domain.data.model.blocked.BlockedArtist as SavedArtist
import com.maxrave.domain.data.model.blocked.BlockedSong as SavedSong

// LFM-RADIO: fork feature (SPEC §2 "Blocked"). Upstream keeps the block list and its screens, and
// applies it to radios and Home. This file applies the same list to every other queue and to stations.

private const val TAG = "LfmRadio"

/** Where the fork saved its own list before upstream had one (2.9.0); read once, then emptied. */
private const val OLD_BLOCKLIST_KEY = "lfm_blocklist"

/** How long the player may take to hold the same tracks as the queue before this change is given up. */
private const val SETTLE_TIMEOUT_MILLIS = 1_000L

/**
 * Upstream's block list in the engine's form ([Blocklist]), which also matches by name and base title.
 *
 * Last.fm knows neither videos nor channels, so stations can only compare names; the queue guard uses
 * the same rules, so a song means the same thing everywhere.
 */
class BlocklistStore(
    private val repository: BlockedContentRepository,
    private val dataStoreManager: DataStoreManager,
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val _blocklist = MutableStateFlow(Blocklist.NONE)

    val blocklist: StateFlow<Blocklist> = _blocklist.asStateFlow()

    /** The list as it is now; empty for the few milliseconds before it has loaded. */
    val current: Blocklist get() = _blocklist.value

    init {
        scope.launch { repository.blocked.map { it.toBlocklist() }.distinctUntilChanged().collect { _blocklist.value = it } }
        scope.launch { moveOldList() }
    }

    /** The key is emptied only after every entry is in the database, so a failure here is retried at the next start. */
    private suspend fun moveOldList() {
        try {
            val text = dataStoreManager.getString(OLD_BLOCKLIST_KEY).first()
            if (text.isNullOrEmpty()) return
            val old = Json { ignoreUnknownKeys = true }.decodeFromString(Blocklist.serializer(), text)
            // Oldest first: the database stamps each one as it arrives and lists the newest first.
            old.songs.asReversed().forEach { repository.setSongBlocked(SavedSong(it.videoId, it.title, it.artists.joinToString(", ")), true) }
            old.artists.asReversed().forEach { repository.setArtistBlocked(SavedArtist(it.id, it.name), true) }
            dataStoreManager.putString(OLD_BLOCKLIST_KEY, "")
            Logger.i(TAG, "Moved ${old.songs.size} blocked songs and ${old.artists.size} artists to the app's block list")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Logger.e(TAG, "The old block list could not be moved", e)
        }
    }
}

internal fun BlockedContent.toBlocklist() =
    Blocklist(
        artists = artists.map { BlockedArtist(name = it.name, id = it.id) },
        // Upstream saves a song's artists as one string ("A, B"); the engine splits a joined credit itself.
        songs = songs.map { BlockedSong(videoId = it.videoId, title = it.title, artists = listOf(it.artists).filter(String::isNotBlank)) },
    )

fun Blocklist.blocks(track: Track): Boolean =
    blocks(track.videoId, track.title, track.artists.orEmpty().map { it.name }, track.artists.orEmpty().map { it.id })

/**
 * Keeps blocked songs out of whatever queue is playing: albums, playlists, YouTube's radio, Last.fm
 * stations, a restored queue. It watches the handler's state rather than hooking into it:
 * - **Upcoming tracks** that are blocked are removed through the same [MediaPlayerHandler.removeMediaItem]
 *   the queue screen uses.
 * - **The playing track** is skipped if it is blocked, unless it is the one the queue was started
 *   with (a song the user tapped). Blocking the playing track skips it either way.
 *
 * In a Listen Together room it does nothing: the queue is everyone's, and leaving a track on our own
 * would put this device out of step with the room.
 *
 * It stands in for upstream's dropBlockedFromRadio(), which its block list screen no longer calls: the
 * two together would each skip the playing song, and so skip two.
 *
 * Each handler starts it from its constructor ([watch]): upstream loads its DI modules without
 * creating eager singletons, so nothing else would. It runs on the main thread the player needs.
 */
class BlockedQueueGuard(
    private val store: BlocklistStore,
    private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Main),
) {
    private var watching: Job? = null

    /** Starts watching [handler]; a handler built again replaces the old one. */
    fun watch(handler: MediaPlayerHandler) {
        watching?.cancel()
        watching =
            scope.launch {
                launch {
                    // Conflated: a clean-up can take a moment, and only the newest queue matters after it.
                    combine(handler.queueData, store.blocklist, handler.nowPlaying) { queue, list, _ -> queue to list }
                        .conflate()
                        .collect { (queue, list) -> handler.removeUpcomingBlocked(queue, list) }
                }
                launch {
                    var before: Blocklist? = null
                    combine(handler.nowPlaying.distinctUntilChangedBy { it?.mediaId }, store.blocklist) { item, list -> item to list }
                        .collect { (item, list) ->
                            val previous = before
                            before = list
                            handler.skipIfBlocked(item, list, previous)
                        }
                }
            }
    }

    /**
     * One removal at a time, each waiting for the player: it removes later, on its own thread, and with
     * shuffle on a position is translated through an order the removal before it has changed. The queue
     * is read again for each, because it can change during that wait.
     */
    private suspend fun MediaPlayerHandler.removeUpcomingBlocked(
        queue: QueueData?,
        list: Blocklist,
    ) {
        val tracks = queue?.data?.listTracks.orEmpty()
        if (list.isEmpty || tracks.isEmpty()) return
        // Comparing names is regex work, and a playlist can hold thousands of tracks: not on the main thread.
        val blocked = withContext(Dispatchers.Default) { tracks.filter { list.blocks(it) }.mapTo(HashSet()) { it.videoId } }
        if (blocked.isEmpty()) return
        repeat(tracks.size) {
            if (player.crossfadeSuppressed || !awaitInStep()) return
            val now = queueData.value?.data?.listTracks.orEmpty()
            val playing = currentOrderIndex()
            if (playing !in now.indices) return
            val position = (playing + 1..now.lastIndex).firstOrNull { now[it].videoId in blocked } ?: return
            // The same check upstream makes before trusting a position: the player holds this track there.
            val index = if (player.shuffleModeEnabled) player.getUnshuffledIndex(position) else position
            if (player.getMediaItemAt(index)?.mediaId?.let(::videoIdOf) != now[position].videoId) return
            Logger.i(TAG, "Removing blocked ${now[position].videoId} from the queue")
            removeMediaItem(position)
        }
    }

    /**
     * Waits until the player holds as many tracks as the queue lists. False while a queue is loading
     * (its end is a change of its own, which starts this again) or when it takes too long.
     */
    private suspend fun MediaPlayerHandler.awaitInStep(): Boolean {
        fun loaded() = queueData.value?.queueState == QueueData.StateSource.STATE_INITIALIZED

        fun inStep() = queueData.value?.data?.listTracks?.size == player.mediaItemCount

        withTimeoutOrNull(SETTLE_TIMEOUT_MILLIS) { while (loaded() && !inStep()) delay(10) }
        return loaded() && inStep()
    }

    private suspend fun MediaPlayerHandler.skipIfBlocked(
        item: GenericMediaItem?,
        list: Blocklist,
        previous: Blocklist?,
    ) {
        if (item == null || list.isEmpty || player.crossfadeSuppressed) return
        val videoId = videoIdOf(item.mediaId).takeIf { it.isNotEmpty() } ?: return
        val queue = queueData.value?.data
        val track = queue?.listTracks?.firstOrNull { it.videoId == videoId }
        val blockedBy: (Blocklist) -> Boolean = { l ->
            track?.let { l.blocks(it) } ?: l.blocks(videoId, item.metadata.title.orEmpty(), listOfNotNull(item.metadata.artist))
        }
        if (!blockedBy(list)) return
        // Blocked just now, while it plays: skip even the song the queue started with.
        val justBlocked = previous != null && previous !== list && !blockedBy(previous)
        val startedWith = queue?.firstPlayedTrack?.videoId == videoId
        if (startedWith && !justBlocked) return
        Logger.i(TAG, "Skipping blocked $videoId")
        onPlayerEvent(PlayerEvent.Next)
    }
}

private fun videoIdOf(mediaId: String) = mediaId.removePrefix(MERGING_DATA_TYPE.VIDEO)
