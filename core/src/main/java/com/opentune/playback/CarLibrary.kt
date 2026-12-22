package com.opentune.playback

import com.opentune.data.radio.Radio
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Bundle
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.MediaMetadata
import androidx.media3.common.Player
import androidx.media3.common.util.UnstableApi
import androidx.media3.session.MediaConstants
import androidx.media3.session.MediaSession
import com.opentune.data.DebugLog as Log
import com.opentune.data.MusicRepository
import com.opentune.data.account.AccountStore
import com.opentune.data.audiobooks.Audiobooks
import com.opentune.data.audiobooks.Audiobooks.toSong
import com.opentune.data.download.DownloadedLists
import com.opentune.data.download.Downloads
import com.opentune.data.history.History
import com.opentune.data.library.LibraryCache
import com.opentune.data.library.LibraryStore
import com.opentune.data.model.BrowseType
import com.opentune.data.model.CARD_ART_PX
import com.opentune.data.model.HomeShelf
import com.opentune.data.model.QueueTier
import com.opentune.data.model.SearchFilter
import com.opentune.data.model.SearchResult
import com.opentune.data.model.ShelfItem
import com.opentune.data.model.Song
import com.opentune.data.model.artworkAt
import com.opentune.data.podcasts.PodcastEpisode
import com.opentune.data.podcasts.Podcasts
import com.opentune.data.releases.NewReleases
import com.opentune.data.settings.AppSettings
import com.opentune.data.subsonic.Subsonic
import com.opentune.i18n.Tr
import com.opentune.ui.theme.AppIcons
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withContext

/**
 * What Android Auto (and any other media browser) can browse and play:
 *
 *  - Home: resume the saved queue, pick up unfinished episodes and books, then browse recent music;
 *  - Library: playlists, albums, artists, podcasts and books, plus radio and your music server;
 *  - Downloaded: browse only media files that are on the phone;
 *  - search, typed or spoken.
 *
 * Each tab carries its own icon from the app's icon system (AppIcons).
 *
 * Albums, playlists and artists open as their own pages. A song carries the
 * list it was shown in (`<parent>|<videoId>`), so tapping it queues that list
 * from there, as tapping a song in the app does; [resolve] turns those back
 * into the plain queue items the rest of the app uses.
 */
@UnstableApi
class CarLibrary(
    private val context: Context,
    private val background: CoroutineScope? = null,
    private val loadSavedQueue: suspend () -> QueueStore.Saved? = { withContext(Dispatchers.IO) { QueueStore.load() } },
) {
    /** The songs last listed under each node, for queueing a tapped song's list. */
    private val listed = ConcurrentHashMap<String, List<Song>>()

    /** Every item handed out, so a browser can look one up again by id. */
    private val known = ConcurrentHashMap<String, MediaItem>()

    /** Episodes handed out, so a tapped one is remembered as started and resumes where it was left. */
    private val episodes = ConcurrentHashMap<String, com.opentune.data.podcasts.PodcastEpisode>()

    internal var online: () -> Boolean = AppSettings::isOnline
    internal var loadBook: suspend (String) -> Audiobooks.BookPage = { Audiobooks.book(it, BOOK_TIMEOUT_MS) }
    internal var loadPopular: suspend () -> List<Audiobooks.Book> = { Audiobooks.popular(timeoutMs = BOOK_TIMEOUT_MS) }
    private val popular = BrowseCache { loadPopular() }

    /** Refresh recommendations without delaying a page that already has local rows. */
    private inner class BrowseCache<T>(private val load: suspend () -> List<T>) {
        private val mutex = Mutex()
        @Volatile private var saved: Pair<Long, List<T>>? = null

        private fun fresh() = saved?.takeIf { System.currentTimeMillis() - it.first < HOME_FRESH_MS }?.second

        private suspend fun refresh() = mutex.withLock {
            fresh() ?: load().also { saved = System.currentTimeMillis() to it }
        }

        suspend fun rows(hasLocal: Boolean): List<T> {
            val cached = saved?.second.orEmpty()
            if (!online()) return cached
            fresh()?.let { return it }
            if (!hasLocal && cached.isEmpty()) return refresh()
            if (!mutex.isLocked) background?.launch(Dispatchers.IO) { loadOr(emptyList()) { refresh() } }
            return cached
        }
    }

    private var homeCache: Pair<Long, List<HomeShelf>>? = null
    private val bookPages = ConcurrentHashMap<String, Audiobooks.BookPage>()

    /** The podcast library; tests can substitute a local source. */
    internal var podcasts: PodcastSource = PodcastSource.Live

    /** How many root items each browser can show (EXTRAS_KEY_ROOT_CHILDREN_LIMIT), by package. */
    private val rootLimits = ConcurrentHashMap<String, Int>()

    /** Notes the root children limit [browser] asked for when it fetched the root. */
    fun rootRequested(browser: MediaSession.ControllerInfo, hints: Bundle?) {
        val limit = hints?.getInt(MediaConstants.EXTRAS_KEY_ROOT_CHILDREN_LIMIT, 0) ?: 0
        if (limit > 0) rootLimits[browser.packageName] = limit else rootLimits.remove(browser.packageName)
    }

    /** With one tab, show a directory so even offline browsers can reach every destination. */
    internal fun rootTabs(limit: Int): List<MediaItem> = when (limit) {
        1 -> listOf(tab(BROWSE, "Browse", AppIcons.LibraryMusic, grid = true))
        2 -> destinations().take(limit)
        else -> destinations()
    }

    private fun destinations() = listOf(
        tab(HOME, "Home", AppIcons.Home, grid = true),
        tab(LIBRARY, "Library", AppIcons.LibraryMusic, grid = true),
        tab(DOWNLOADS, "Downloaded", AppIcons.DownloadDone, grid = true, playableGrid = false),
    )

    fun root(): MediaItem = folder(ROOT, "NepTune", browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM)

    /** Extras for the root: search is supported, folders show as a grid and songs as a list. */
    fun rootExtras(): Bundle = Bundle().apply {
        putBoolean(EXTRA_SEARCH_SUPPORTED, true)
        putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_BROWSABLE, MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM)
        putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_PLAYABLE, MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM)
    }

    fun item(mediaId: String): MediaItem? = known[mediaId] ?: if (mediaId == ROOT) root() else null

    suspend fun children(parentId: String, browser: MediaSession.ControllerInfo?): List<MediaItem> {
        val limit = browser?.let { rootLimits[it.packageName] } ?: 0
        val items = when {
            parentId == ROOT -> rootTabs(limit)
            parentId == BROWSE -> destinations()
            parentId == DOWNLOADS -> downloadedItems()
            parentId.startsWith(DOWNLOAD_PAGE) -> downloadPage(parentId)
            isDownloadNode(parentId) -> downloadRows(parentId)
            parentId == DOWNLOAD_PLAYLISTS -> downloadedLists(BrowseType.PLAYLIST)
            parentId == DOWNLOAD_ALBUMS -> downloadedAlbums()
            parentId == DOWNLOAD_ARTISTS -> downloadGroups(downloadedFiles().filter(::isMusic), DOWNLOAD_ARTIST, AppIcons.Person, Song::artist)
            parentId == DOWNLOAD_PODCASTS -> downloadGroups(downloadedFiles().filter(::isPodcast), DOWNLOAD_SHOW, AppIcons.Podcasts, ::showName, ::showKey)
            parentId == DOWNLOAD_BOOKS -> downloadedBooks()
            parentId == PODCASTS -> podcastItems()
            parentId == BOOKS -> books()
            parentId.startsWith(BOOK_CHAPTER_PAGE) -> bookChapterPage(parentId)
            parentId.startsWith(BOOK_PAGE) -> bookItems(parentId)
            parentId == BOOK_CONTINUE -> bookResumeRows()
            // Each episode row on its own, so a tapped episode still resolves after the app restarts.
            parentId == PODCAST_CONTINUE -> episodes(PODCAST_CONTINUE, carryOn(), CONTINUE_TITLE)
            parentId == PODCAST_NEW -> episodes(PODCAST_NEW, newest(carryOn()), NEW_TITLE)
            parentId.startsWith(PODCAST_SHOW) -> showItems(parentId)
            parentId == HOME -> homeItems()
            parentId == RECENT -> songs(RECENT, History.recents(History.records.value, MAX_SONGS))
            parentId == LIBRARY -> {
                libraryItems() + if (limit == 2) destinations().drop(limit) else emptyList()
            }
            parentId == PLAYLISTS -> playlists()
            parentId == ALBUMS -> savedLists(BrowseType.ALBUM)
            parentId == ARTISTS -> followedArtists()
            parentId == LIKED -> songs(LIKED, LibraryStore.liked.value.map { it.toSong() })
            // Favourite stations, then others played lately; next and previous change station.
            parentId == RADIO -> songs(RADIO, radioStations().map { it.toSong() })
            parentId.startsWith(PLAYLIST) -> {
                val playlist = LibraryStore.playlists.value.firstOrNull { it.id == parentId.removePrefix(PLAYLIST) }
                songs(parentId, playlist?.songs.orEmpty().map { it.toSong() })
            }
            parentId.startsWith(COLLECTION) -> collectionItems(parentId)
            parentId.startsWith(ARTIST) -> artistItems(parentId)
            parentId == SERVER -> serverItems()
            parentId.startsWith(SERVER_ALBUM) -> songs(parentId, Subsonic.album(parentId.removePrefix(SERVER_ALBUM)).second)
            parentId.startsWith(SERVER_PLAYLIST) -> songs(parentId, Subsonic.playlist(parentId.removePrefix(SERVER_PLAYLIST)).second)
            else -> emptyList()
        }
        grantArtwork(items, browser)
        return items
    }

    suspend fun search(query: String, browser: MediaSession.ControllerInfo): List<MediaItem> {
        val results = MusicRepository.search(query, SearchFilter.ALL)
        val tracks = results.mapNotNull(::songOf)
        listed[SEARCH] = tracks
        val items = results.mapNotNull { result ->
            when (result) {
                is SearchResult.TopTrack -> song(SEARCH, result.song)
                is SearchResult.Track -> song(SEARCH, result.song)
                is SearchResult.Browse -> browseFolder(result.item.browseId, result.item.title, result.item.subtitle, result.item.thumbnailUrl, null)
            }
        }.take(MAX_SONGS)
        grantArtwork(items, browser)
        return items
    }

    /**
     * Items a browser asked to play, as queue items. A single tapped song
     * brings its list with it (see [queueFor]); a spoken request ("play … on OpenTune")
     * plays the best match, and autoplay carries on after it.
     */
    suspend fun resolve(
        items: List<MediaItem>,
        startIndex: Int,
        startPositionMs: Long,
        currentQueueAvailable: Boolean = false,
    ): MediaSession.MediaItemsWithStartPosition {
        val single = items.singleOrNull()
        if (single != null) {
            if (single.mediaId == RESUME_QUEUE) {
                if (currentQueueAvailable) {
                    val keepQueue = MediaItem.Builder().setMediaId(RESUME_QUEUE).setUri(Uri.EMPTY).setTag(KeepCurrentQueue).build()
                    return MediaSession.MediaItemsWithStartPosition(listOf(keepQueue), 0, C.TIME_UNSET)
                }
                return resumeQueue() ?: throw UnsupportedOperationException("Nothing to resume")
            }
            val query = single.requestMetadata.searchQuery
            if (single.mediaId.isEmpty() && query != null) return voice(query)
            val (listedIn, videoId) = split(single.mediaId) ?: (null to single.mediaId)
            // `downloads` was the list of every download before it became the Downloaded tab;
            // an id saved from then (what a car last played) still plays on through them all.
            val parent = if (listedIn == DOWNLOADS) DOWNLOADS_ALL else listedIn
            val download = parent?.let(::isDownloadNode) == true
            if (parent == BOOK_CONTINUE && Audiobooks.isChapter(videoId)) {
                continueBook(Audiobooks.bookOf(videoId))?.let { return it }
            }
            if (parent?.startsWith(PODCAST_PREFIX) == true) {
                Podcasts.progress.value[videoId]?.episode?.let { episode ->
                    val position = episodePosition(videoId, startPositionMs)
                    return queue(listOf(episode.toSong()), 0, position, explicit = startPositionMs > 0)
                }
            }
            // Rebuild downloaded rows from storage even if the car opened this page earlier.
            // A finished download can have been removed since the row was displayed.
            val songs = parent?.let {
                if (download || listed[it]?.none { song -> song.videoId == videoId } != false) {
                    loadOr(emptyList()) { children(it, null) }
                }
                listed[it]
            }
            episodes[videoId]?.let(Podcasts::starting)
            if (parent != null) {
                val at = songs?.indexOfFirst { it.videoId == videoId } ?: -1
                if (songs != null && at >= 0) {
                    val (items, start) = queueFor(parent, songs, at)
                    val selected = items[start]
                    if (parent.startsWith(DOWNLOAD_SHOW) && !Podcasts.isEpisode(videoId)) {
                        Podcasts.starting(downloadedEpisodes(listOf(selected)).single())
                    }
                    val position = when {
                        Audiobooks.isChapter(videoId) -> bookPosition(videoId, startPositionMs)
                        isPodcast(selected) -> episodePosition(videoId, startPositionMs)
                        else -> startPositionMs
                    }
                    return queue(items, start, position, explicit = startPositionMs > 0, download = download)
                }
                if (download) throw UnsupportedOperationException("This download is no longer on the phone")
            }
        }
        return MediaSession.MediaItemsWithStartPosition(items.map(::toQueueItem), startIndex, startPositionMs)
    }

    /**
     * The queue for the song at [at] in [songs], tapped in the list [parent]: a list of its own
     * (an album, a playlist, Liked songs, an artist's top songs, the radio stations) plays on from
     * there, in its order. Home's rows of songs (Quick picks, Listen again), Recent and search
     * results only sit together loosely, and an episode is one thing to hear: the song plays alone, and its radio follows it, as on
     * YouTube Music and in the app. Queued with the rest of such a row, the songs after it had
     * nothing to do with the song playing.
     */
    internal fun queueFor(parent: String, songs: List<Song>, at: Int): Pair<List<Song>, Int> =
        if (parent.startsWith(HOME_SHELF) || parent == RECENT || parent == SEARCH ||
            parent.startsWith(PODCAST_PREFIX) || parent.startsWith(DOWNLOAD_SHOW)
        ) listOf(songs[at]) to 0 else songs to at

    /** Shared by the Home tile and Android's media resumption callback. */
    internal suspend fun resumeQueue(): MediaSession.MediaItemsWithStartPosition? {
        val saved = loadSavedQueue()?.takeIf { it.songs.isNotEmpty() } ?: return null
        val songs = saved.songs.mapIndexed { index, ref ->
            ref.toSong().copy(queueTier = saved.tiers?.getOrNull(index) ?: QueueTier.CONTEXT, queueSource = saved.source)
        }
        return queue(songs, saved.index.coerceIn(songs.indices), saved.positionMs.coerceAtLeast(0), explicit = true)
    }

    private fun queue(
        songs: List<Song>,
        start: Int,
        position: Long,
        explicit: Boolean = false,
        download: Boolean = false,
    ): MediaSession.MediaItemsWithStartPosition {
        val useLocal = download || !online()
        val items = songs.mapIndexedNotNull { index, song ->
            val file = if (useLocal) Downloads.fileFor(song.videoId) else null
            if (download && file == null) return@mapIndexedNotNull null
            val item = song.toMediaItem().buildUpon().apply {
                file?.let { setUri(Uri.fromFile(it)) }
                if (index == start && explicit) setTag(ExplicitEpisodeStart)
            }.build()
            IndexedValue(index, item)
        }
        val at = items.indexOfFirst { it.index == start }
        if (at < 0) throw UnsupportedOperationException("This download is no longer on the phone")
        return MediaSession.MediaItemsWithStartPosition(items.map { it.value }, at, position)
    }

    private fun episodePosition(id: String, requested: Long): Long =
        if (requested > 0) requested else Podcasts.resumeAt(id) ?: requested

    private suspend fun continueBook(bookId: String): MediaSession.MediaItemsWithStartPosition? {
        val local = downloadedChapters(bookId)
        val initial = Audiobooks.progress.value[bookId] ?: return null
        val localIds = local.map(Song::videoId)
        val localIndex = if (initial.chapterEnded) {
            val next = Audiobooks.nextChapter(initial)
            if (next != null) localIds.indexOf(next).takeIf { it >= 0 } else initial.resumeIndex(localIds)
        } else initial.resumeIndex(localIds)
        if (localIndex != null) {
            return queue(local, localIndex, initial.positionFor(local[localIndex].videoId) ?: 0L,
                explicit = true, download = true)
        }
        val chapters = bookChapters(bookId)
        // Re-read after the network request. The listener may have moved to a new chapter.
        val saved = Audiobooks.progress.value[bookId] ?: return null
        if (saved.finished && chapters.isNotEmpty()) return queue(chapters, 0, 0L, explicit = true)
        val expected = Audiobooks.nextChapter(saved)
        val index = if (expected != null) chapters.indexOfFirst { it.videoId == expected }.takeIf { it >= 0 }
            else saved.resumeIndex(chapters.map(Song::videoId))
        if (index != null) return queue(chapters, index, saved.positionFor(chapters[index].videoId) ?: 0L, explicit = true)
        if (saved.chapterEnded) throw java.io.IOException("Next chapter unavailable")
        return queue(listOf(bookSong(saved)), 0, saved.positionFor(saved.chapterId) ?: 0L, explicit = true)
    }

    private fun bookPosition(id: String, requested: Long): Long =
        if (requested > 0) requested else Audiobooks.progress.value[Audiobooks.bookOf(id)]?.positionFor(id) ?: requested

    /** A queue item for anything a controller sends: the app's own, or a browsed song. */
    fun toQueueItem(item: MediaItem): MediaItem {
        val (parent, videoId) = split(item.mediaId) ?: (null to item.mediaId)
        val downloaded = parent != null && (parent == DOWNLOADS || isDownloadNode(parent))
        val local = if (downloaded || !online()) Downloads.fileFor(videoId) else null
        if (downloaded && local == null) throw UnsupportedOperationException("This download is no longer on the phone")
        if (parent == null) return item.buildUpon().setUri(local?.let(Uri::fromFile) ?: trackUri(videoId)).build()
        val known = listed[parent]?.firstOrNull { it.videoId == videoId } ?: Downloads.entries.value[videoId]?.song?.toSong()
        val song = known ?: Song(
            videoId = videoId,
            title = item.mediaMetadata.title?.toString().orEmpty(),
            artist = item.mediaMetadata.artist?.toString().orEmpty(),
            thumbnailUrl = null,
        )
        val queued = song.toMediaItem()
        return if (local != null) queued.buildUpon().setUri(Uri.fromFile(local)).build() else queued
    }

    private suspend fun voice(query: String): MediaSession.MediaItemsWithStartPosition {
        val songs = if (query.isBlank()) {
            // "Play music": what was played lately, or the liked songs.
            History.recents(History.records.value, MAX_SONGS).ifEmpty { LibraryStore.liked.value.map { it.toSong() } }.shuffled()
        } else {
            // The mixed search leads with YouTube's best match; songs only if it has none.
            MusicRepository.search(query, SearchFilter.ALL).firstNotNullOfOrNull(::songOf)?.let(::listOf)
                ?: MusicRepository.search(query, SearchFilter.SONGS).mapNotNull(::songOf).take(1)
        }
        Log.d(TAG, "voice request \"$query\": ${songs.size} song(s)")
        return MediaSession.MediaItemsWithStartPosition(songs.map { it.toMediaItem() }, 0, 0L)
    }

    private suspend fun homeItems(): List<MediaItem> {
        val now = System.currentTimeMillis()
        val shelves = homeCache?.takeIf { now - it.first < HOME_FRESH_MS }?.second
            ?: if (online()) loadOr(emptyList()) {
                com.opentune.data.ContentFilter.shelves(MusicRepository.home() + MusicRepository.homeMore.value)
                    .also { homeCache = now to it }
            } else emptyList()
        // Recently played still starts a single song, distinct from the saved queue.
        val recent = History.recents(History.records.value, MAX_SONGS)
        listed[RECENT] = recent
        val recentTiles = recent.take(PER_SHELF).map { song(RECENT, it, group = com.opentune.i18n.Tr.t("Recently played")) }
        // Hidden songs are taken off on every read, so hiding one shows at once rather than when the cache runs out.
        return homeResumeItems() + recentTiles + LibraryStore.hidden.value.shelves(shelves).take(MAX_SHELVES).flatMapIndexed { index, shelf ->
            val parent = "$HOME_SHELF$index"
            val shelfSongs = shelf.items.mapNotNull { it.toSongOrNull() }
            listed[parent] = shelfSongs
            shelf.items.take(PER_SHELF).mapNotNull { item ->
                val browseId = item.browseId
                val built = if (browseId != null) {
                    browseFolder(browseId, item.title, item.subtitle, item.thumbnailUrl, shelf.title)
                } else {
                    item.toSongOrNull()?.let { song(parent, it, group = shelf.title) }
                }
                built
            }
        }
    }

    internal suspend fun homeResumeItems(): List<MediaItem> = buildList {
        loadSavedQueue()?.let { saved ->
            val ref = saved.songs.getOrNull(saved.index.coerceIn(0, saved.songs.lastIndex.coerceAtLeast(0)))
            if (ref != null) {
                val item = song("home-resume", ref.toSong(), fallbackIcon = AppIcons.PlayArrow)
                add(item.buildUpon().setMediaId(RESUME_QUEUE).setMediaMetadata(item.mediaMetadata.buildUpon()
                    .setTitle(com.opentune.i18n.Tr.t("Resume playback"))
                    .setSubtitle(ref.title)
                    .setExtras(Bundle(item.mediaMetadata.extras ?: Bundle()).apply {
                        putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_SINGLE_ITEM, MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM)
                    })
                    .build()).build().also { known[it.mediaId] = it })
            }
        }
        addAll(episodes(PODCAST_CONTINUE, carryOn(), CONTINUE_TITLE))
        addAll(bookResumeRows())
    }

    internal fun libraryItems(): List<MediaItem> = buildList {
        add(category(PLAYLISTS, "Playlists", AppIcons.QueueMusic))
        add(category(ALBUMS, "Albums", AppIcons.Album))
        add(category(ARTISTS, "Artists", AppIcons.Person))
        add(category(PODCASTS, "Podcasts", AppIcons.Podcasts))
        add(category(BOOKS, "Books", AppIcons.MenuBook))
        val stations = radioStations()
        if (stations.isNotEmpty()) add(folder(RADIO, "Radio", artwork = stations.first().favicon, fallbackIcon = AppIcons.Radio))
        if (Subsonic.server.value != null) add(folder(SERVER, "Your music server", fallbackIcon = AppIcons.Storage))
    }

    private suspend fun playlists(): List<MediaItem> = buildList {
        val icon = AppIcons.QueueMusic
        val liked = LibraryStore.liked.value
        add(folder(LIKED, "Liked songs", artwork = liked.firstOrNull()?.thumbnailUrl, type = MediaMetadata.MEDIA_TYPE_PLAYLIST, fallbackIcon = AppIcons.Favorite))
        val local = LibraryStore.playlists.value
        local.forEach { playlist ->
            add(folder("$PLAYLIST${playlist.id}", playlist.name, artwork = playlist.coverUrl ?: playlist.songs.firstOrNull()?.thumbnailUrl,
                type = MediaMetadata.MEDIA_TYPE_PLAYLIST, fallbackIcon = icon))
        }
        if (AccountStore.signedIn.value) {
            val cached = LibraryCache.playlists.value
            val account = accountPlaylists(cached, online()) { MusicRepository.libraryPlaylists() }
            com.opentune.data.library.PlaylistLinks.unlinked(account, local).forEach { list ->
                list.browseId?.let { add(browseFolder(it, list.title, list.subtitle, list.thumbnailUrl, null, fallbackIcon = icon)) }
            }
        }
        addAll(savedLists(BrowseType.PLAYLIST))
    }.distinctBy { it.mediaId }

    internal suspend fun accountPlaylists(
        cached: List<ShelfItem>,
        online: Boolean,
        load: suspend () -> List<ShelfItem>,
    ): List<ShelfItem> = if (online) loadOr(cached, load) else cached

    private fun savedLists(type: BrowseType): List<MediaItem> =
        LibraryStore.savedLists.value.filter { MusicRepository.typeOf(it.browseId) == type }.map {
            browseFolder(it.browseId, it.title, it.subtitle, it.thumbnailUrl, null,
                fallbackIcon = if (type == BrowseType.ALBUM) AppIcons.Album else AppIcons.QueueMusic)
        }

    private fun followedArtists(): List<MediaItem> = NewReleases.followed.value.map {
        browseFolder(it.browseId, it.name, "", it.thumbnailUrl, null, fallbackIcon = AppIcons.Person)
    }

    private suspend fun collectionItems(parent: String): List<MediaItem> {
        val id = parent.removePrefix(COLLECTION)
        val local = withContext(Dispatchers.IO) { LibraryCache.collection(id)?.songs }.orEmpty()
            .ifEmpty { downloadedSongs(DownloadedLists.get(id)) }
        val tracks = loadPage(local) { MusicRepository.collection(id).songs }
        return songs(parent, tracks)
    }

    internal fun downloadedItems(): List<MediaItem> = listOf(
        category(DOWNLOAD_PLAYLISTS, "Playlists", AppIcons.QueueMusic),
        category(DOWNLOAD_ALBUMS, "Albums", AppIcons.Album),
        category(DOWNLOAD_ARTISTS, "Artists", AppIcons.Person),
        category(DOWNLOAD_PODCASTS, "Podcasts", AppIcons.Podcasts),
        category(DOWNLOAD_BOOKS, "Books", AppIcons.MenuBook),
    )

    private fun category(id: String, title: String, icon: Int): MediaItem =
        folder(id, title, fallbackIcon = icon, itemStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_CATEGORY_GRID_ITEM)

    private fun downloadedFiles(): List<Song> = Downloads.doneNow().sortedByDescending { it.addedAt }
        .filter { Downloads.fileFor(it.song.videoId) != null }.map { it.song.toSong() }

    private fun downloadedLists(type: BrowseType): List<MediaItem> = buildList {
        if (type == BrowseType.PLAYLIST) {
            val music = downloadedFiles().filter(::isMusic)
            add(folder(DOWNLOAD_TRACKS, "All downloaded songs", type = MediaMetadata.MEDIA_TYPE_PLAYLIST,
                artworkId = downloadCover(music), fallbackIcon = AppIcons.Download))
        }
        DownloadedLists.lists.value.forEach { list ->
            val album = MusicRepository.typeOf(list.id) == BrowseType.ALBUM
            if (album != (type == BrowseType.ALBUM)) return@forEach
            val tracks = downloadedSongs(list)
            if (!DownloadedLists.shows(list, tracks.size)) return@forEach
            add(folder("$DOWNLOADED_LIST${list.id}", list.title,
                artwork = if (online()) list.thumbnailUrl else null,
                artworkId = downloadCover(tracks),
                type = if (album) MediaMetadata.MEDIA_TYPE_ALBUM else MediaMetadata.MEDIA_TYPE_PLAYLIST,
                fallbackIcon = if (album) AppIcons.Album else AppIcons.QueueMusic))
        }
    }

    private fun downloadedSongs(list: DownloadedLists.Saved?): List<Song> = list?.songIds.orEmpty().mapNotNull { id ->
        Downloads.entries.value[id]?.takeIf { Downloads.fileFor(id) != null }?.song?.toSong()
    }

    private fun downloadedAlbums(): List<MediaItem> {
        val lists = downloadedLists(BrowseType.ALBUM)
        val listedIds = lists.flatMap { DownloadedLists.get(it.mediaId.removePrefix(DOWNLOADED_LIST))?.songIds.orEmpty() }.toSet()
        val independentlyDownloaded = downloadedFiles().filter { isMusic(it) && it.videoId !in listedIds && !it.albumName.isNullOrBlank() }
        return lists + independentlyDownloaded.groupBy(::albumKey).map { (key, songs) ->
            val first = songs.first()
            folder(DOWNLOAD_ALBUM + Uri.encode(key), first.albumName.orEmpty(), first.artist,
                artworkId = downloadCover(songs), type = MediaMetadata.MEDIA_TYPE_ALBUM, fallbackIcon = AppIcons.Album)
        }
    }

    private fun albumKey(song: Song) = "${song.artist}\n${song.albumName.orEmpty()}"
    private fun showName(song: Song) = Podcasts.progress.value[song.videoId]?.episode?.showTitle
        ?.takeIf { it.isNotBlank() } ?: song.albumName?.takeIf { it.isNotBlank() }
        ?: song.artist.ifBlank { com.opentune.i18n.Tr.t("Other podcasts") }
    private fun showKey(song: Song) = Podcasts.progress.value[song.videoId]?.episode?.showBrowseId ?: showName(song)
    private fun downloadCover(songs: List<Song>): String? =
        songs.firstOrNull { Downloads.artFor(it.videoId) != null }?.videoId
    private fun isPodcast(song: Song) = Podcasts.isEpisode(song.videoId) || com.opentune.data.podcasts.PodcastFeeds.isFeedEpisode(song.videoId)
    private fun isMusic(song: Song) = !isPodcast(song) && !Audiobooks.isChapter(song.videoId)

    private fun downloadGroups(
        songs: List<Song>,
        prefix: String,
        icon: Int,
        name: (Song) -> String,
        keyOf: (Song) -> String = name,
    ): List<MediaItem> = songs.groupBy(keyOf).filterKeys { it.isNotBlank() }.map { (key, group) ->
        folder(prefix + Uri.encode(key), name(group.first()), artworkId = downloadCover(group), fallbackIcon = icon)
    }

    private fun downloadedEpisodes(songs: List<Song>): List<PodcastEpisode> = songs.map { song ->
        Podcasts.progress.value[song.videoId]?.episode
            ?: PodcastEpisode(song.videoId, song.title, showName(song), thumbnailUrl = song.thumbnailUrl)
    }

    // Android Auto does not request further API pages. Present deep local lists as subfolders.
    // The rows on each page keep their original parent so a tap still brings the whole queue.
    private fun downloadRows(parent: String, page: Int? = null): List<MediaItem> {
        fun key(prefix: String) = Uri.decode(parent.removePrefix(prefix))
        val list = when {
            parent == DOWNLOADS_ALL -> downloadedFiles()
            parent == DOWNLOAD_TRACKS -> downloadedFiles().filter(::isMusic)
            parent.startsWith(DOWNLOADED_LIST) -> downloadedSongs(DownloadedLists.get(parent.removePrefix(DOWNLOADED_LIST)))
            parent.startsWith(DOWNLOAD_ALBUM) -> downloadedFiles().filter { isMusic(it) && albumKey(it) == key(DOWNLOAD_ALBUM) }.asReversed()
            parent.startsWith(DOWNLOAD_ARTIST) -> downloadedFiles().filter { isMusic(it) && it.artist == key(DOWNLOAD_ARTIST) }
            parent.startsWith(DOWNLOAD_SHOW) -> downloadedFiles().filter { isPodcast(it) && showKey(it) == key(DOWNLOAD_SHOW) }
            parent.startsWith(DOWNLOAD_BOOK) -> downloadedChapters(key(DOWNLOAD_BOOK))
            else -> emptyList()
        }
        listed[parent] = list
        if (page == null && list.size > MAX_SONGS) return pageFolders(DOWNLOAD_PAGE, parent, list, AppIcons.Download)
        val rows = pageRows(list, page ?: 0)
        return when {
            parent.startsWith(DOWNLOAD_SHOW) -> episodes(parent, downloadedEpisodes(rows), null, rememberList = false)
            parent.startsWith(DOWNLOAD_BOOK) -> chapterRows(parent, rows)
            else -> rows.map { song(parent, it, fallbackIcon = AppIcons.Download) }
        }
    }

    private fun pageFolders(prefix: String, parent: String, list: List<Song>, icon: Int): List<MediaItem> =
        list.chunked(MAX_SONGS).mapIndexed { index, rows ->
            val first = index * MAX_SONGS + 1
            folder(prefix + Uri.encode(parent) + ":" + index,
                Tr.f("Items {0}–{1}", first, first + rows.lastIndex),
                artworkId = downloadCover(rows), fallbackIcon = icon)
        }

    private fun pageRows(list: List<Song>, page: Int): List<Song> {
        val start = page.toLong() * MAX_SONGS
        if (start >= list.size) return emptyList()
        return list.subList(start.toInt(), minOf(start + MAX_SONGS, list.size.toLong()).toInt())
    }

    private fun pageId(id: String, prefix: String): Pair<String, Int>? {
        val payload = id.removePrefix(prefix)
        val parent = Uri.decode(payload.substringBeforeLast(':', ""))
        val page = payload.substringAfterLast(':').toIntOrNull()?.takeIf { it >= 0 } ?: return null
        return parent to page
    }

    private fun downloadPage(id: String): List<MediaItem> {
        val (parent, page) = pageId(id, DOWNLOAD_PAGE) ?: return emptyList()
        return if (isDownloadNode(parent)) downloadRows(parent, page) else emptyList()
    }

    private fun downloadedBooks(): List<MediaItem> = downloadedFiles().filter { Audiobooks.isChapter(it.videoId) }
        .groupBy { Audiobooks.bookOf(it.videoId) }.map { (id, songs) ->
            val first = songs.first()
            folder(DOWNLOAD_BOOK + Uri.encode(id), first.albumName ?: Audiobooks.progress.value[id]?.title ?: id,
                first.artist, artworkId = downloadCover(songs), type = MediaMetadata.MEDIA_TYPE_AUDIO_BOOK, fallbackIcon = AppIcons.MenuBook)
        }

    private fun downloadedChapters(bookId: String): List<Song> {
        val files = downloadedFiles()
            .filter { Audiobooks.isChapter(it.videoId) && Audiobooks.bookOf(it.videoId) == bookId }
            .associateBy(Song::videoId)
        return Audiobooks.orderChapters(bookId, files.keys.toList()).map(files::getValue)
    }

    private suspend fun books(): List<MediaItem> {
        val started = Audiobooks.inProgress().map { Audiobooks.Book(it.bookId, it.title, it.author) }
        val local = downloadedFiles().filter { Audiobooks.isChapter(it.videoId) }.groupBy { Audiobooks.bookOf(it.videoId) }
        val kept = local.map { (id, chapters) ->
            val chapter = chapters.first()
            Audiobooks.Book(id, chapter.albumName ?: id, chapter.artist)
        }
        val discover = popular.rows(started.isNotEmpty() || kept.isNotEmpty())
        val yourBooks = (started + kept).mapTo(hashSetOf()) { it.id }
        return (started + kept + discover).distinctBy { it.id }.take(MAX_SONGS).map { book ->
            folder(BOOK_PAGE + Uri.encode(book.id), book.title, book.author, book.coverUrl,
                type = MediaMetadata.MEDIA_TYPE_AUDIO_BOOK, artworkId = downloadCover(local[book.id].orEmpty()), fallbackIcon = AppIcons.MenuBook,
                group = if (book.id in yourBooks) "Your books" else "Books to try")
        }
    }

    private suspend fun bookChapterPage(id: String): List<MediaItem> {
        val (parent, page) = pageId(id, BOOK_CHAPTER_PAGE) ?: return emptyList()
        return if (parent.startsWith(BOOK_PAGE)) bookItems(parent, page) else emptyList()
    }

    private suspend fun bookItems(parent: String, page: Int? = null): List<MediaItem> {
        val list = bookChapters(Uri.decode(parent.removePrefix(BOOK_PAGE)))
        listed[parent] = list
        if (page == null && list.size > MAX_SONGS) return pageFolders(BOOK_CHAPTER_PAGE, parent, list, AppIcons.MenuBook)
        return chapterRows(parent, pageRows(list, page ?: 0))
    }

    private suspend fun bookChapters(id: String): List<Song> {
        val local = downloadedChapters(id).ifEmpty {
            listOfNotNull(Audiobooks.progress.value[id]?.let(::bookSong))
        }
        return loadPage(local) {
            val page = bookPages[id] ?: loadBook(id).also {
                if (bookPages.size >= MAX_SONGS) bookPages.clear()
                bookPages[id] = it
            }
            page.chapters.map { it.toSong(page.book) }
        }
    }

    /** An unreachable page is an I/O error unless the phone can serve it locally. */
    private suspend fun <T> loadPage(local: List<T>, load: suspend () -> List<T>): List<T> {
        if (!online()) return local.ifEmpty { throw java.io.IOException("Page unavailable offline") }
        val loaded = if (local.isEmpty()) load() else loadOr(local, load)
        return loaded.ifEmpty { local }
    }

    private fun chapterRows(parent: String, rows: List<Song>): List<MediaItem> = rows.map {
        song(parent, it, type = MediaMetadata.MEDIA_TYPE_AUDIO_BOOK_CHAPTER, fallbackIcon = AppIcons.MenuBook) {
            putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_SINGLE_ITEM, MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM)
        }
    }

    private fun bookSong(book: Audiobooks.Progress): Song =
        Song(book.chapterId, book.title, book.author, Audiobooks.Book(book.bookId, book.title, book.author).coverUrl, albumName = book.title)

    private fun bookResumeRows(): List<MediaItem> = Audiobooks.inProgress().filter { it.positionMs > 0 && !it.finished }.take(PER_SHELF).map {
        song(BOOK_CONTINUE, bookSong(it), Tr.t("Continue books"), type = MediaMetadata.MEDIA_TYPE_AUDIO_BOOK_CHAPTER, fallbackIcon = AppIcons.MenuBook)
    }

    private suspend fun <T> loadOr(fallback: T, load: suspend () -> T): T =
        try { load() } catch (cancelled: CancellationException) { throw cancelled } catch (_: Exception) { fallback }

    private fun isDownloadNode(parent: String): Boolean =
        parent == DOWNLOADS_ALL || parent == DOWNLOAD_TRACKS || parent.startsWith(DOWNLOADED_LIST) ||
            parent.startsWith(DOWNLOAD_ARTIST) || parent.startsWith(DOWNLOAD_ALBUM) ||
            parent.startsWith(DOWNLOAD_SHOW) || parent.startsWith(DOWNLOAD_BOOK)

    /**
     * Podcasts, as in the app: episodes to carry on with, the newest from the shows you follow,
     * then those shows as tiles. Following none yet, shows to try from YouTube Music.
     */
    internal suspend fun podcastItems(): List<MediaItem> = coroutineScope {
        val following = podcasts.following()
        val toTry = async { if (following.isEmpty()) runCatching { podcasts.toTry() }.getOrDefault(emptyList()) else emptyList() }
        val carryOn = carryOn()
        episodes(PODCAST_CONTINUE, carryOn, CONTINUE_TITLE) +
            episodes(PODCAST_NEW, newest(carryOn), NEW_TITLE) +
            (following.ifEmpty { toTry.await().take(MAX_SONGS) }).map { show ->
                folder("$PODCAST_SHOW${show.browseId}", show.title, show.author, show.thumbnailUrl, MediaMetadata.MEDIA_TYPE_PODCAST,
                    group = if (following.isEmpty()) "Shows to try" else "Your shows")
            }
    }

    /** Episodes started and not finished, most recent first. */
    private fun carryOn() = podcasts.inProgress().take(PER_SHELF)

    /** The newest episode of each show followed, less those already under Continue listening. */
    private suspend fun newest(carryOn: List<com.opentune.data.podcasts.PodcastEpisode>) =
        runCatching { podcasts.latest() }.getOrDefault(emptyList()).filter { e -> carryOn.none { it.videoId == e.videoId } }

    /** A show: its episodes, newest first. */
    internal suspend fun showItems(parentId: String): List<MediaItem> {
        val id = parentId.removePrefix(PODCAST_SHOW)
        val local = downloadedEpisodes(downloadedFiles().filter { isPodcast(it) && showKey(it) == id })
        val rows = loadPage(local) { podcasts.episodesOf(id) }
        return episodes(parentId, rows.take(MAX_SONGS), null)
    }

    /** Episodes as playable items, each with how far it has been heard, which the car draws as a bar. */
    private fun episodes(parent: String, list: List<PodcastEpisode>, group: String?, rememberList: Boolean = true): List<MediaItem> {
        list.forEach { episodes[it.videoId] = it }
        if (rememberList) listed[parent] = list.map { it.toSong() }
        val progress = Podcasts.progress.value
        return list.map { e ->
            val heard = progress[e.videoId]
            val status = when {
                heard == null -> MediaConstants.EXTRAS_VALUE_COMPLETION_STATUS_NOT_PLAYED
                heard.finished -> MediaConstants.EXTRAS_VALUE_COMPLETION_STATUS_FULLY_PLAYED
                heard.positionMs > 0 -> MediaConstants.EXTRAS_VALUE_COMPLETION_STATUS_PARTIALLY_PLAYED
                else -> MediaConstants.EXTRAS_VALUE_COMPLETION_STATUS_NOT_PLAYED
            }
            song(parent, e.toSong(), group?.let(com.opentune.i18n.Tr::t),
                type = MediaMetadata.MEDIA_TYPE_PODCAST_EPISODE, fallbackIcon = AppIcons.Podcasts) {
                putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_SINGLE_ITEM, MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM)
                putInt(MediaConstants.EXTRAS_KEY_COMPLETION_STATUS, status)
                if (status == MediaConstants.EXTRAS_VALUE_COMPLETION_STATUS_PARTIALLY_PLAYED) {
                    putDouble(MediaConstants.EXTRAS_KEY_COMPLETION_PERCENTAGE, heard!!.fraction.toDouble())
                }
            }
        }
    }

    /** A root tab: its icon, and how its page lays out folders and songs. */
    private fun tab(id: String, title: String, icon: Int, grid: Boolean, playableGrid: Boolean = grid): MediaItem {
        fun style(g: Boolean) = if (g) MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM else MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM
        val built = folder(id, title, browsableStyle = style(grid))
        return built.buildUpon().setMediaMetadata(
            built.mediaMetadata.buildUpon()
                .setArtworkUri(drawableUri(icon))
                .setExtras(Bundle(built.mediaMetadata.extras ?: Bundle()).apply {
                    putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_PLAYABLE, style(playableGrid))
                })
                .build(),
        ).build().also { known[id] = it }
    }

    /** Your own server: its newest albums, then its playlists. */
    private suspend fun serverItems(): List<MediaItem> {
        val albums = runCatching { Subsonic.albums("newest", PER_SHELF * 4) }.getOrDefault(emptyList()).map { a ->
            folder("$SERVER_ALBUM${a.id}", a.name, a.artist, a.cover, MediaMetadata.MEDIA_TYPE_ALBUM, group = "Recently added")
        }
        val playlists = runCatching { Subsonic.playlists() }.getOrDefault(emptyList()).map { p ->
            folder("$SERVER_PLAYLIST${p.id}", p.name, com.opentune.i18n.Tr.f("{0} songs", p.songCount), p.cover, MediaMetadata.MEDIA_TYPE_PLAYLIST, group = "Playlists")
        }
        return albums + playlists
    }

    private suspend fun artistItems(parentId: String): List<MediaItem> {
        val id = parentId.removePrefix(ARTIST)
        val name = NewReleases.followed.value.firstOrNull { it.browseId == id }?.name
        val local = downloadedFiles().filter { isMusic(it) && it.artist == name }
        val page = when {
            !online() && local.isEmpty() -> throw java.io.IOException("Artist unavailable offline")
            !online() -> null
            local.isEmpty() -> MusicRepository.artist(id)
            else -> loadOr(null) { MusicRepository.artist(id) }
        }
        if (page == null) return songs(parentId, local)
        val top = songs(parentId, page.songs.take(MAX_SONGS), group = "Top songs")
        val more = page.sections.flatMap { section ->
            section.items.take(PER_SHELF).mapNotNull { item ->
                item.browseId?.let { browseFolder(it, item.title, item.subtitle, item.thumbnailUrl, section.title) }
            }
        }
        return top + more
    }

    private fun radioStations() = (Radio.favourites.value + Radio.recent.value).distinctBy { it.uuid }

    private fun songs(parent: String, songs: List<Song>, group: String? = null): List<MediaItem> {
        listed[parent] = songs
        return songs.take(MAX_SONGS).map { song(parent, it, group) }
    }

    private fun song(
        parent: String,
        song: Song,
        group: String? = null,
        type: Int = MediaMetadata.MEDIA_TYPE_MUSIC,
        fallbackIcon: Int? = null,
        extras: Bundle.() -> Unit = {},
    ): MediaItem {
        val id = "$parent$SEP${song.videoId}"
        return MediaItem.Builder()
            .setMediaId(id)
            .setMediaMetadata(
                MediaMetadata.Builder()
                    .setTitle(song.title)
                    .setArtist(song.artist)
                    .setAlbumTitle(song.albumName)
                    .setArtworkUri(CarArtwork.uriFor(context, song.videoId, song.thumbnailUrl) ?: fallbackIcon?.let(::drawableUri))
                    .setIsPlayable(true)
                    .setIsBrowsable(false)
                    .setMediaType(type)
                    .setExtras(groupExtras(group).apply {
                        if (isDownloadNode(parent)) putLong(MediaConstants.EXTRAS_KEY_DOWNLOAD_STATUS, MediaConstants.EXTRAS_VALUE_STATUS_DOWNLOADED)
                        extras()
                    })
                    .build(),
            )
            .build()
            .also { known[id] = it }
    }

    /** An album, playlist or artist: a page of its own. */
    private fun browseFolder(browseId: String, title: String, subtitle: String, art: String?, group: String?, fallbackIcon: Int? = null): MediaItem =
        when (MusicRepository.typeOf(browseId)) {
            BrowseType.ARTIST -> folder("$ARTIST$browseId", title, subtitle, art, MediaMetadata.MEDIA_TYPE_ARTIST, group, fallbackIcon = fallbackIcon)
            BrowseType.ALBUM -> folder("$COLLECTION$browseId", title, subtitle, art, MediaMetadata.MEDIA_TYPE_ALBUM, group, fallbackIcon = fallbackIcon)
            else -> folder("$COLLECTION$browseId", title, subtitle, art, MediaMetadata.MEDIA_TYPE_PLAYLIST, group, fallbackIcon = fallbackIcon)
        }

    private fun folder(
        id: String,
        title: String,
        subtitle: String? = null,
        artwork: String? = null,
        type: Int = MediaMetadata.MEDIA_TYPE_FOLDER_MIXED,
        group: String? = null,
        browsableStyle: Int? = null,
        fallbackIcon: Int? = null,
        artworkId: String? = null,
        itemStyle: Int? = null,
    ): MediaItem = MediaItem.Builder()
        .setMediaId(id)
        .setMediaMetadata(
            MediaMetadata.Builder()
                // The car draws these itself, so they're put in the app's language here.
                .setTitle(com.opentune.i18n.Tr.t(title))
                .setSubtitle(subtitle?.takeIf { it.isNotBlank() }?.let(com.opentune.i18n.Tr::t))
                .setArtworkUri(CarArtwork.uriFor(context, artworkId, artwork) ?: fallbackIcon?.let(::drawableUri))
                .setIsPlayable(false)
                .setIsBrowsable(true)
                .setMediaType(type)
                .setExtras(
                    groupExtras(group?.let(com.opentune.i18n.Tr::t)).apply {
                        browsableStyle?.let { putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_BROWSABLE, it) }
                        itemStyle?.let { putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_SINGLE_ITEM, it) }
                    },
                )
                .build(),
        )
        .build()
        .also { known[id] = it }

    /** One of the app's icons, as a URI Android Auto can draw. */
    private fun drawableUri(icon: Int): Uri =
        Uri.Builder().scheme(android.content.ContentResolver.SCHEME_ANDROID_RESOURCE)
            .authority(context.packageName).appendPath("drawable")
            .appendPath(context.resources.getResourceEntryName(icon)).build()

    private fun groupExtras(group: String?) = Bundle().apply {
        group?.takeIf { it.isNotBlank() }?.let { putString(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_GROUP_TITLE, it) }
    }

    /** Lets the browser that asked read the artwork this app serves it. */
    private fun grantArtwork(items: List<MediaItem>, browser: MediaSession.ControllerInfo?) {
        val pkg = browser?.packageName?.takeIf { it.isNotBlank() && it != context.packageName } ?: return
        items.mapNotNull { it.mediaMetadata.artworkUri }.filter { it.scheme == "content" }.forEach { uri ->
            runCatching { context.grantUriPermission(pkg, uri, Intent.FLAG_GRANT_READ_URI_PERMISSION) }
        }
    }

    private fun ShelfItem.toSongOrNull(): Song? = videoId?.takeIf { browseId == null }?.let {
        Song(videoId = it, title = title, artist = com.opentune.data.innertube.InnertubeParser.artistFromSubtitle(subtitle), thumbnailUrl = thumbnailUrl)
    }

    private fun songOf(result: SearchResult): Song? = when (result) {
        is SearchResult.TopTrack -> result.song
        is SearchResult.Track -> result.song
        is SearchResult.Browse -> null
    }

    private fun split(mediaId: String): Pair<String, String>? {
        // A raw chapter ID can contain the separator in its filename.
        if (Audiobooks.isChapter(mediaId)) return null
        val at = mediaId.indexOf(SEP)
        return if (at <= 0) null else mediaId.substring(0, at) to mediaId.substring(at + 1)
    }

    companion object {
        private const val TAG = "CarLibrary"
        const val ROOT = "root"
        private const val BROWSE = "browse"
        private object ExplicitEpisodeStart
        private object KeepCurrentQueue

        // Media3 applies every successful browse request with setMediaItems before calling play.
        // A local tag tells the session player to leave its queue and position in place.
        internal fun keepsCurrentQueue(item: MediaItem): Boolean = item.localConfiguration?.tag === KeepCurrentQueue
        internal fun keepsCurrentQueue(items: List<MediaItem>): Boolean = items.singleOrNull()?.let(::keepsCurrentQueue) == true

        // Only the initial setMediaItems transition owns the requested position. Later
        // visits to this episode should still use the listener's saved progress.
        internal fun hasExplicitEpisodeStart(item: MediaItem, reason: Int): Boolean =
            reason == Player.MEDIA_ITEM_TRANSITION_REASON_PLAYLIST_CHANGED &&
                item.localConfiguration?.tag === ExplicitEpisodeStart

        const val HOME = "home"
        const val RECENT = "recent"
        const val LIBRARY = "library"
        const val LIKED = "liked"
        const val DOWNLOADS = "downloads"
        const val DOWNLOADS_ALL = "downloads-all"
        internal const val RESUME_QUEUE = "resume-queue"
        private const val PLAYLISTS = "library-playlists"
        private const val ALBUMS = "library-albums"
        private const val ARTISTS = "library-artists"
        internal const val BOOKS = "books"
        internal const val BOOK_CONTINUE = "book-continue"
        internal const val BOOK_PAGE = "car-book:"
        private const val BOOK_CHAPTER_PAGE = "car-book-page:"
        internal const val DOWNLOAD_PLAYLISTS = "downloads-playlists"
        internal const val DOWNLOAD_ALBUMS = "downloads-albums"
        internal const val DOWNLOAD_ARTISTS = "downloads-artists"
        internal const val DOWNLOAD_PODCASTS = "downloads-podcasts"
        internal const val DOWNLOAD_BOOKS = "downloads-books"
        internal const val DOWNLOAD_TRACKS = "downloads-tracks"
        private const val DOWNLOAD_PAGE = "download-page:"
        private const val DOWNLOAD_ALBUM = "download-album:"
        private const val DOWNLOAD_ARTIST = "download-artist:"
        private const val DOWNLOAD_SHOW = "download-show:"
        private const val DOWNLOAD_BOOK = "download-book:"
        internal const val DOWNLOADED_LIST = "downloaded-list:"
        const val SEARCH = "search"
        internal const val HOME_SHELF = "home:"
        private const val PLAYLIST = "playlist:"
        private const val COLLECTION = "collection:"
        private const val ARTIST = "artist:"
        const val SERVER = "server"
        const val RADIO = "radio"
        const val PODCASTS = "podcasts"
        /** Every podcast node starts so, and a tapped episode plays alone. */
        private const val PODCAST_PREFIX = "podcast"
        internal const val PODCAST_CONTINUE = "podcast-continue"
        internal const val PODCAST_NEW = "podcast-new"
        internal const val PODCAST_SHOW = "podcast-show:"
        private const val CONTINUE_TITLE = "Continue listening"
        private const val NEW_TITLE = "New episodes"
        private const val SERVER_ALBUM = "server-album:"
        private const val SERVER_PLAYLIST = "server-playlist:"
        private const val SEP = '|'
        private const val MAX_SONGS = 100
        private const val MAX_SHELVES = 12
        private const val PER_SHELF = 8
        private const val BOOK_TIMEOUT_MS = 3_000L
        private const val HOME_FRESH_MS = 10 * 60 * 1000L
        /** Android Auto shows its search box when the root says so. */
        private const val EXTRA_SEARCH_SUPPORTED = "android.media.browse.SEARCH_SUPPORTED"
    }
}

/**
 * Artwork URIs Android Auto can load. It won't fetch web addresses for the
 * items it browses, so covers go through [ArtworkProvider] as content URIs:
 * a download's own cover file when there is one, the web image otherwise.
 */
object CarArtwork {
    /**
     * Covers handed to the car this run. A podcast feed's art can be on any host,
     * so [ArtworkProvider] fetches these too, but only these, so it's still no open proxy.
     */
    private val issued: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

    fun uriFor(context: Context, videoId: String?, url: String?): Uri? {
        val authority = "${context.packageName}.artwork"
        if (videoId != null && Downloads.artFor(videoId) != null) {
            return Uri.Builder().scheme("content").authority(authority).appendPath("download").appendPath(videoId).build()
        }
        val web = Subsonic.resolveCover(url, CARD_ART_PX)?.artworkAt(CARD_ART_PX) ?: return null
        if (issued.size > MAX_ISSUED) issued.clear()
        issued += web
        return Uri.Builder().scheme("content").authority(authority).appendPath("web").appendQueryParameter("u", web).build()
    }

    fun wasIssued(url: String) = url in issued

    private const val MAX_ISSUED = 5000
}
