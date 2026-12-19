package com.maxrave.data.lastfmradio

import com.maxrave.domain.data.model.blocked.BlockedArtist
import com.maxrave.domain.data.model.blocked.BlockedContent
import com.maxrave.domain.data.model.blocked.BlockedSong
import com.maxrave.domain.data.model.browse.album.Track
import com.maxrave.domain.data.model.searchResult.songs.Artist
import com.maxrave.domain.data.player.GenericMediaItem
import com.maxrave.domain.data.player.GenericMediaMetadata
import com.maxrave.domain.manager.DataStoreManager
import com.maxrave.domain.mediaservice.handler.MediaPlayerHandler
import com.maxrave.domain.mediaservice.handler.PlayerEvent
import com.maxrave.domain.mediaservice.handler.QueueData
import com.maxrave.domain.mediaservice.player.MediaPlayerInterface
import com.maxrave.domain.repository.BlockedContentRepository
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.lang.reflect.Proxy
import java.util.concurrent.Executors
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** LFM-RADIO: upstream's block list applied to every queue (SPEC §2 "Blocked"). */
class BlockingTest {
    // Stands in for the main thread: the guard, the queue and the player's removals all run on it, as on Android.
    private val main = Executors.newSingleThreadExecutor().asCoroutineDispatcher()
    private val scope = CoroutineScope(main + SupervisorJob())

    @AfterTest
    fun stop() {
        scope.cancel()
        main.close()
    }

    private fun track(
        id: String,
        artist: String = "Artist $id",
    ) = Track(
        album = null,
        artists = listOf(Artist("UC-$artist", artist)),
        duration = null,
        durationSeconds = 200,
        isAvailable = true,
        isExplicit = false,
        likeStatus = null,
        thumbnails = null,
        title = "Song $id",
        videoId = id,
        videoType = null,
        category = null,
        feedbackTokens = null,
        resultType = null,
    )

    private fun item(track: Track) = GenericMediaItem(track.videoId, track.videoId, GenericMediaMetadata(title = track.title))

    private class Saved(
        content: BlockedContent = BlockedContent(),
    ) : BlockedContentRepository {
        val content = MutableStateFlow(content)
        override val blocked: Flow<BlockedContent> = this.content

        override suspend fun setSongBlocked(
            song: BlockedSong,
            blocked: Boolean,
        ) = content.update { it.copy(songs = (if (blocked) listOf(song) else emptyList()) + it.songs.filterNot { s -> s.videoId == song.videoId }) }

        override suspend fun setArtistBlocked(
            artist: BlockedArtist,
            blocked: Boolean,
        ) = content.update { it.copy(artists = (if (blocked) listOf(artist) else emptyList()) + it.artists.filterNot { a -> a.name == artist.name }) }
    }

    /** Only what the code under test calls; anything else fails loudly. */
    private inline fun <reified T> fake(crossinline answer: (method: String, args: List<Any?>) -> Any?): T =
        Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { self, method, args ->
            when (method.name) {
                "equals" -> self === args[0]
                "hashCode" -> System.identityHashCode(self)
                "toString" -> "fake ${T::class.simpleName}"
                else -> answer(method.name, args.orEmpty().toList())
            }
        } as T

    private val settings = MutableStateFlow(mapOf<String, String>())

    private fun store(saved: Saved) =
        BlocklistStore(
            repository = saved,
            dataStoreManager =
                fake<DataStoreManager> { method, args ->
                    when (method) {
                        "getString" -> settings.map { it[args[0]] }
                        "putString" -> settings.update { it + (args[0] as String to args[1] as String) }
                        else -> error("unexpected $method")
                    }
                },
        )

    /** A queue and a player that, like the real ones, removes a moment after it was asked to. */
    private inner class Playing(
        tracks: List<Track>,
        playing: Int = 0,
        private val removalDelay: Long = 30,
    ) {
        val queue =
            MutableStateFlow<QueueData?>(
                QueueData(QueueData.StateSource.STATE_INITIALIZED, QueueData.Data(listTracks = tracks, firstPlayedTrack = tracks[playing])),
            )
        val held = tracks.mapTo(mutableListOf()) { item(it) }
        val now = MutableStateFlow<GenericMediaItem?>(held[playing])
        var inRoom = false
        var skips = 0

        val player =
            fake<MediaPlayerInterface> { method, args ->
                when (method) {
                    "getMediaItemCount" -> held.size
                    "getShuffleModeEnabled" -> false
                    "getCrossfadeSuppressed" -> inRoom
                    "getMediaItemAt" -> held.getOrNull(args[0] as Int)
                    else -> error("unexpected $method")
                }
            }

        val handler =
            fake<MediaPlayerHandler> { method, args ->
                when (method) {
                    "getPlayer" -> player
                    "getQueueData" -> queue
                    "getNowPlaying" -> now
                    "currentOrderIndex" -> index()
                    "removeMediaItem" -> remove(args[0] as Int)
                    "onPlayerEvent" -> if (args[0] == PlayerEvent.Next) next() else error("unexpected ${args[0]}")
                    else -> error("unexpected $method")
                }
            }

        private fun index() = held.indexOfFirst { it.mediaId == now.value?.mediaId }

        private fun remove(position: Int) {
            queue.update { it!!.copy(data = it.data.copy(listTracks = it.data.listTracks.toMutableList().apply { removeAt(position) })) }
            scope.launch {
                delay(removalDelay)
                held.removeAt(position)
            }
        }

        private fun next() {
            skips++
            now.value = held.getOrNull(index() + 1) ?: now.value
        }

        fun ids() = queue.value!!.data.listTracks.map { it.videoId }
    }

    private fun run(test: suspend () -> Unit) = runBlocking { withContext(main) { test() } }

    private suspend fun until(condition: () -> Boolean): Boolean = withTimeoutOrNull(3_000) { while (!condition()) delay(5); true } == true

    @Test
    fun everyBlockedSongLeavesAPlaylistThoughThePlayerRemovesLate() =
        run {
            val tracks = (0..9).map { track("$it", artist = if (it in setOf(2, 3, 5, 9)) "Blocked" else "Fine $it") }
            val queue = Playing(tracks)
            BlockedQueueGuard(store(Saved(BlockedContent(artists = listOf(BlockedArtist("UC-Blocked", "Blocked"))))), scope).watch(queue.handler)
            assertTrue(until { queue.ids().size == 6 && queue.held.size == 6 }, "left ${queue.ids()}")
            assertEquals(listOf("0", "1", "4", "6", "7", "8"), queue.ids())
            assertEquals(queue.ids(), queue.held.map { it.mediaId }, "the player and the queue hold the same tracks")
            assertEquals(0, queue.skips)
        }

    @Test
    fun theTappedSongPlaysOnButBlockingItNowSkipsOnce() =
        run {
            val saved = Saved(BlockedContent(songs = listOf(BlockedSong("0", "Song 0", "Artist 0"))))
            val queue = Playing((0..4).map { track("$it") })
            BlockedQueueGuard(store(saved), scope).watch(queue.handler)
            delay(200)
            assertEquals(0, queue.skips, "a song the user tapped plays although it is blocked")

            saved.setArtistBlocked(BlockedArtist(null, "Artist 1"), true)
            assertTrue(until { "1" !in queue.ids() })
            queue.now.value = item(track("2"))
            delay(100)
            saved.setSongBlocked(BlockedSong("2", "Song 2", "Artist 2"), true)
            assertTrue(until { queue.skips > 0 })
            delay(200)
            assertEquals(1, queue.skips, "the playing song is skipped once")
            assertEquals("3", queue.now.value?.mediaId)
        }

    @Test
    fun aQueueStillLoadingIsLeftUntilItSettles() =
        run {
            val queue = Playing((0..4).map { track("$it") })
            queue.queue.update { it!!.copy(queueState = QueueData.StateSource.STATE_INITIALIZING) }
            BlockedQueueGuard(store(Saved(BlockedContent(songs = listOf(BlockedSong("3", "Song 3", "Artist 3"))))), scope).watch(queue.handler)
            delay(200)
            assertEquals(5, queue.ids().size)
            queue.queue.update { it!!.copy(queueState = QueueData.StateSource.STATE_INITIALIZED) }
            assertTrue(until { queue.ids() == listOf("0", "1", "2", "4") }, "left ${queue.ids()}")
        }

    @Test
    fun aListenTogetherRoomKeepsItsQueue() =
        run {
            val queue = Playing((0..4).map { track("$it") }).apply { inRoom = true }
            val saved = Saved()
            BlockedQueueGuard(store(saved), scope).watch(queue.handler)
            saved.setSongBlocked(BlockedSong("0", "Song 0", "Artist 0"), true)
            saved.setSongBlocked(BlockedSong("3", "Song 3", "Artist 3"), true)
            delay(300)
            assertEquals(5, queue.ids().size)
            assertEquals(0, queue.skips)
        }

    @Test
    fun theForksOldListMovesOverOnceInTheSameOrder() =
        run {
            settings.value =
                mapOf(
                    "lfm_blocklist" to
                        """{"artists":[{"name":"Newer","id":"UC2"},{"name":"Older"}],"songs":[{"videoId":"v1","title":"Get Lucky","artists":["Daft Punk","Pharrell Williams"]}]}""",
                )
            val saved = Saved()
            val store = store(saved)
            assertTrue(until { settings.value["lfm_blocklist"] == "" })
            assertEquals(listOf(BlockedArtist("UC2", "Newer"), BlockedArtist(null, "Older")), saved.content.value.artists)
            assertEquals(listOf(BlockedSong("v1", "Get Lucky", "Daft Punk, Pharrell Williams")), saved.content.value.songs)
            assertTrue(until { store.current.blocks(null, "Get Lucky", listOf("Daft Punk")) })
        }
}
