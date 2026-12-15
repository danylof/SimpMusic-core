package com.maxrave.data.lastfmradio

import com.maxrave.data.mapping.toTrack
import com.maxrave.kotlinytmusicscraper.YouTube
import com.maxrave.kotlinytmusicscraper.models.AlbumItem
import com.maxrave.kotlinytmusicscraper.models.ArtistItem
import com.maxrave.kotlinytmusicscraper.models.PlaylistItem
import com.maxrave.kotlinytmusicscraper.models.SongItem
import com.maxrave.kotlinytmusicscraper.models.VideoItem
import com.maxrave.kotlinytmusicscraper.pages.ArtistSection
import com.maxrave.logger.Logger
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import org.simpmusic.lastfmradio.engine.CatalogArtist
import org.simpmusic.lastfmradio.engine.Release
import org.simpmusic.lastfmradio.engine.ReleaseCatalog
import org.simpmusic.lastfmradio.engine.ReleaseKind
import org.simpmusic.lastfmradio.engine.ReleaseTracks
import org.simpmusic.lastfmradio.engine.sameArtistName

// LFM-RADIO: fork feature (SPEC §2 "Released"). Release years and tracks from YouTube Music.

private const val TAG = "LfmRadio"

/**
 * The Released filter's catalogue: YouTube Music artist pages (top songs, albums, singles) and album
 * pages. Picking which artist is the Last.fm one, and skipping reissues, is the engine's job; this
 * only reads pages. Any failed request makes the whole answer null, so a half-read discography is
 * never cached as the full one.
 *
 * Requests per artist: one search, one page per same-name result (at most [maxNamesakes]), and one
 * more per release shelf with a "More" link (the full discography).
 */
internal class YouTubeReleaseCatalog(
    private val youTube: YouTube,
    private val maxNamesakes: Int = 2,
) : ReleaseCatalog {
    override suspend fun artists(name: String): List<CatalogArtist>? {
        val found =
            youTube
                .search(name, YouTube.SearchFilter.FILTER_ARTIST)
                .onFailure { Logger.w(TAG, "YouTube artist search failed: ${it.message}") }
                .getOrNull() ?: return null
        val sameName =
            found.items
                .filterIsInstance<ArtistItem>()
                .filter { sameArtistName(it.title, name) }
                .take(maxNamesakes)
        val pages = coroutineScope { sameName.map { async { page(it.id) } }.awaitAll() }
        // A page that failed to load might have been the right artist: no answer rather than a partial one.
        if (pages.any { it.isFailure }) return null
        return pages.mapNotNull { it.getOrNull() }
    }

    override suspend fun tracks(release: Release): ReleaseTracks? {
        val page =
            youTube
                .album(release.id)
                .onFailure { Logger.w(TAG, "YouTube album page failed: ${it.message}") }
                .getOrNull() ?: return null
        return ReleaseTracks(
            artists = page.album.artists.orEmpty().map { it.name },
            tracks = page.songs.map { it.toTrack().toCandidate() },
        )
    }

    /**
     * The artist's page; success(null) for a channel that has no artist page (the scraper's `!!` on
     * the missing header throws a NullPointerException), failure when the request itself failed.
     */
    private suspend fun page(id: String): Result<CatalogArtist?> {
        val page =
            youTube.artist(id).getOrElse { e ->
                if (e is NullPointerException) return Result.success(null)
                Logger.w(TAG, "YouTube artist page failed: ${e.message}")
                return Result.failure(e)
            }
        val releases = mutableListOf<Release>()
        for (section in releaseSections(page.sections)) {
            // Informational only: the engine treats albums and singles alike.
            val kind = if (section.title.contains("single", ignoreCase = true)) ReleaseKind.SINGLE else ReleaseKind.ALBUM
            // The shelf shows the latest few; its "More" page is the whole discography.
            val items =
                section.moreEndpoint?.let { more ->
                    youTube
                        .browse(more.browseId, more.params)
                        .getOrElse { e ->
                            Logger.w(TAG, "YouTube discography failed: ${e.message}")
                            return Result.failure(e)
                        }.items
                        .flatMap { it.items }
                } ?: section.items
            items.filterIsInstance<AlbumItem>().mapTo(releases) { Release(it.browseId, it.title, it.year, kind) }
        }
        val topSongs = page.sections.flatMap { it.items }.filterIsInstance<SongItem>().map { it.title }.distinct()
        return Result.success(CatalogArtist(id = id, name = page.artist.title, topSongs = topSongs, releases = releases.distinctBy { it.id }))
    }

    /**
     * The artist's own album and single shelves. Shelf titles are in the user's language, so they're
     * told apart by position: the own releases come before the first shelf of videos, playlists or
     * related artists, and "Appears on" (other artists' albums) after. Should one slip through, the
     * engine still drops releases not credited to the artist.
     */
    private fun releaseSections(sections: List<ArtistSection>): List<ArtistSection> {
        val end =
            sections
                .indexOfFirst { section -> section.items.any { it is VideoItem || it is PlaylistItem || it is ArtistItem } }
                .takeIf { it >= 0 } ?: sections.size
        return sections.take(end).filter { section -> section.items.any { it is AlbumItem } }
    }
}
