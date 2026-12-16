package com.maxrave.data.lastfmradio

import com.maxrave.common.MERGING_DATA_TYPE
import com.maxrave.domain.data.model.browse.album.Track
import com.maxrave.domain.data.player.GenericMediaItem
import com.maxrave.domain.manager.DataStoreManager
import com.maxrave.domain.mediaservice.handler.MediaPlayerHandler
import com.maxrave.domain.mediaservice.handler.PlayerEvent
import com.maxrave.domain.mediaservice.handler.QueueData
import com.maxrave.logger.Logger
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChangedBy
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.Json
import org.simpmusic.lastfmradio.engine.BlockedArtist
import org.simpmusic.lastfmradio.engine.BlockedSong
import org.simpmusic.lastfmradio.engine.Blocklist

// LFM-RADIO: fork feature (SPEC §2 "Blocked"). Blocked artists and songs, kept out of every queue.

private const val TAG = "LfmRadio"

/** DataStore key of the blocklist, as JSON. */
private const val BLOCKLIST_KEY = "lfm_blocklist"

/**
 * The user's blocked artists and songs, saved in DataStore.
 *
 * A Koin single: the song menu adds to it, Settings removes from it, and stations and the queue
 * guard read [current] on every draw and queue change.
 */
class BlocklistStore(
    private val dataStoreManager: DataStoreManager,
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val lock = Mutex()
    private val loaded = CompletableDeferred<Unit>()
    private val _blocklist = MutableStateFlow(Blocklist.NONE)

    val blocklist: StateFlow<Blocklist> = _blocklist.asStateFlow()

    /** The list as it is now; empty for the few milliseconds before it has loaded. */
    val current: Blocklist get() = _blocklist.value

    init {
        scope.launch {
            val text = dataStoreManager.getString(BLOCKLIST_KEY).first()
            _blocklist.value = text?.let { runCatching { json.decodeFromString(Blocklist.serializer(), it) }.getOrNull() } ?: Blocklist.NONE
            loaded.complete(Unit)
        }
    }

    fun block(track: Track) =
        change { it.with(BlockedSong(videoId = track.videoId, title = track.title, artists = track.artists.orEmpty().map { a -> a.name })) }

    fun block(artist: BlockedArtist) = change { it.with(artist) }

    fun unblock(song: BlockedSong) = change { it.without(song) }

    fun unblock(artist: BlockedArtist) = change { it.without(artist) }

    private fun change(transform: (Blocklist) -> Blocklist) {
        scope.launch {
            // Changes wait for the saved list, so an early tap can't overwrite it with an empty one.
            loaded.await()
            lock.withLock {
                val next = transform(_blocklist.value)
                _blocklist.value = next
                dataStoreManager.putString(BLOCKLIST_KEY, json.encodeToString(Blocklist.serializer(), next))
            }
        }
    }

    private companion object {
        val json = Json { ignoreUnknownKeys = true }
    }
}

fun Blocklist.blocks(track: Track): Boolean =
    blocks(track.videoId, track.title, track.artists.orEmpty().map { it.name }, track.artists.orEmpty().map { it.id })

/**
 * Keeps blocked songs out of whatever queue is playing: albums, playlists, YouTube's radio, Last.fm
 * stations, a restored queue. It watches the handler's state rather than hooking into it, so neither
 * handler needed a change:
 * - **Upcoming tracks** that are blocked are removed, one per queue change, through the same
 *   [MediaPlayerHandler.removeMediaItem] the queue screen uses. Only while the queue is settled and
 *   the player holds the same tracks; during a load the two lists are briefly out of step, and a
 *   position would point at the wrong track.
 * - **The playing track** is skipped if it is blocked, unless it is the one the queue was started
 *   with (a song the user tapped). Blocking the playing track skips it either way.
 *
 * Each handler starts it from its constructor ([watch]): upstream loads its DI modules without
 * creating eager singletons, so nothing else would. It runs on the main thread the player needs.
 */
class BlockedQueueGuard(
    private val store: BlocklistStore,
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main)
    private var watching: Job? = null

    /** Starts watching [handler]; a handler built again replaces the old one. */
    fun watch(handler: MediaPlayerHandler) {
        watching?.cancel()
        watching =
            scope.launch {
                launch {
                    combine(handler.queueData, store.blocklist, handler.nowPlaying) { queue, list, _ -> queue to list }
                        .collect { (queue, list) -> handler.removeNextBlocked(queue, list) }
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

    /** Removes the last blocked track after the playing one; the queue change that follows removes the next. */
    private fun MediaPlayerHandler.removeNextBlocked(
        queue: QueueData?,
        list: Blocklist,
    ) {
        if (list.isEmpty || queue == null || queue.queueState != QueueData.StateSource.STATE_INITIALIZED) return
        val tracks = queue.data.listTracks
        if (tracks.size != player.mediaItemCount) return
        val playing = currentOrderIndex()
        if (playing !in tracks.indices) return
        val position = (tracks.lastIndex downTo playing + 1).firstOrNull { list.blocks(tracks[it]) } ?: return
        // The same check upstream makes before trusting a position: the player holds this track there.
        val index = if (player.shuffleModeEnabled) player.getUnshuffledIndex(position) else position
        if (player.getMediaItemAt(index)?.mediaId?.let(::videoIdOf) != tracks[position].videoId) return
        Logger.i(TAG, "Removing blocked ${tracks[position].videoId} from the queue")
        removeMediaItem(position)
    }

    private suspend fun MediaPlayerHandler.skipIfBlocked(
        item: GenericMediaItem?,
        list: Blocklist,
        previous: Blocklist?,
    ) {
        if (item == null || list.isEmpty) return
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
