package com.opentune.data.connect

import com.opentune.data.podcasts.PodcastBackup
import com.opentune.data.podcasts.Podcasts
import com.opentune.data.together.RoomTransport
import com.opentune.data.together.Refusal
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull

/** Shares a snapshot on connection, then only changed parts. Local files are the offline queue. */
internal class PodcastSync(
    private val mail: PodcastMail,
    private val myId: String,
    private val transport: RoomTransport,
    private val changes: StateFlow<Long> = Podcasts.changes,
    private val snapshot: () -> PodcastBackup = Podcasts::snapshot,
    private val merge: (PodcastBackup) -> Unit = Podcasts::mergeShared,
    private val interval: Long = 5_000L,
    private val pace: Long = 250L,
    /** How often a position saved as an episode plays is shared: each would resend a whole part. */
    private val playingInterval: Long = 60_000L,
    private val elapsedMs: () -> Long = { System.nanoTime() / 1_000_000L },
    /** Positions saved as an episode plays (see [Podcasts.playingChanges]). */
    private val playing: StateFlow<Long> = Podcasts.playingChanges,
    private val cleanup: PodcastCleanup? = null,
    private val receiptTimeoutMs: Long = 10_000L,
) {
    private val jobs = mutableListOf<Job>()
    /**
     * Indices of this device's parts that may hold something on the relays: sent with data since
     * this sync started, or replayed with data (from before a restart). One past the parts there
     * are now (the list shrank) is sent as an empty part, as it may hold a removed show's private
     * feed address, and again with every part when a relay connects or at the daily refresh.
     */
    private val published = MutableStateFlow(cleanup?.knownIndices().orEmpty())
    /** This device's parts as relays replayed them, by index: one that differs from what was sent is sent again. */
    private val replayed = MutableStateFlow<Map<Int, PodcastBackup>>(emptyMap())
    /** Track each connection so a quick drop and rejoin between passes still gets a copy. */
    private data class Connections(val revision: Long, val opened: Map<String, Long>, val count: Int)
    private val joined = MutableStateFlow(Connections(0, emptyMap(), 0))
    /** Other devices' parts, merged off the pool's event buffer (a full one drops events for every listener). */
    private val incoming = Channel<PodcastBackup>(Channel.UNLIMITED)

    fun start(scope: CoroutineScope) {
        // Listen before the pool starts so an immediate replay cannot be missed.
        jobs += scope.launch(start = CoroutineStart.UNDISPATCHED) {
            transport.events.collect { event ->
                // This device's own parts as they were sent: even one that wouldn't check out
                // now (dated ahead) may hold a private feed address.
                val part = mail.open(event, checked = false) ?: return@collect
                currentCoroutineContext().ensureActive()
                if (part.device != myId) {
                    // Empty replacement parts clear relay storage, never the listener's library.
                    if (part.data != PodcastBackup()) incoming.trySend(part.data.checkedShared())
                } else {
                    // Not past a moment from now: relays refuse events dated ahead, and one kept
                    // while the clock ran fast mustn't date every later part ahead too.
                    lastCreated.accumulateAndGet(minOf(event.createdAt, nowSeconds() + AHEAD_S)) { a, b -> maxOf(a, b) }
                    if (part.data != PodcastBackup()) {
                        // An earlier build may have sent more parts than the migration estimate.
                        val source = transport.receivedFrom(event)
                        val context = currentCoroutineContext()
                        synchronized(this@PodcastSync) {
                            context.ensureActive()
                            if (source != null) cleanup?.remember(source, part.index, minOf(event.createdAt, nowSeconds() + AHEAD_S))
                            published.update { it + part.index }
                        }
                    }
                    replayed.update { it + (part.index to part.data) }
                }
            }
        }
        jobs += scope.launch { for (data in incoming) merge(data) }
        jobs += scope.launch(start = CoroutineStart.UNDISPATCHED) {
            transport.connected.collect { count ->
                val before = joined.value
                val next = before.revision + 1
                val opened = (transport.hearing() + transport.reachable()).associateWith { before.opened[it] ?: next }
                joined.value = Connections(next, opened, count)
            }
        }
        jobs += scope.launch {
            transport.connected.map { it > 0 }.distinctUntilChanged().collectLatest { connected ->
                if (connected) share()
            }
        }
    }

    // Stop and the socket write plus its cleanup record must not pass each other.
    @Synchronized fun stop() = jobs.forEach { it.cancel() }

    internal companion object {
        /** How far ahead of the clock an event may be dated: relays refuse ones further ahead. */
        const val AHEAD_S = 60L

        fun nowSeconds() = System.currentTimeMillis() / 1000

        /**
         * The newest created_at this app sent or saw of its own parts: a replacement must be later,
         * as relays keep the newest, and on a tie the lower id. Shared by each session's sync, as a
         * new one can start within the same second; a replay raises it after a clock went back.
         */
        val lastCreated = java.util.concurrent.atomic.AtomicLong(0L)

        fun nextDate(previous: Long = 0L): Long = nowSeconds().let {
            maxOf(it, minOf(maxOf(previous, lastCreated.get()) + 1, it + AHEAD_S))
        }
    }

    private data class Retry(val data: PodcastBackup, val after: Long, val waitMs: Long)
    private val retries = mutableMapOf<Pair<String, Int>, Retry>()

    private suspend fun share() {
        // Keep a separate cursor per relay. A temporary refusal leaves its accepted parts intact.
        val sent = mutableMapOf<String, MutableMap<Int, PodcastBackup>>()
        val day = 24 * 60 * 60_000L
        var refreshAt = elapsedMs() + day
        var relays = joined.value
        while (true) {
            currentCoroutineContext().ensureActive()
            // Position changes can arrive every few seconds. They must not keep
            // postponing the refresh of unchanged subscriptions and removals.
            val now = elapsedMs()
            if (now >= refreshAt) {
                sent.clear()
                refreshAt = now + day
            }
            val joins = joined.value
            val reachable = transport.reachable()
            val local = reachable.isEmpty() && transport.receipts == null && transport.hearing().isEmpty()
            if (local && joins.count > relays.count) sent.clear()
            for ((url, epoch) in joins.opened) if (relays.opened[url] != epoch) sent.remove(url)
            relays = joins
            // Invalidate every stale receipt, even when a different relay just connected.
            val seen = replayed.value
            for ((index, data) in seen) for (parts in sent.values) {
                if (parts[index] != data) parts.remove(index)
            }
            replayed.update { m -> m.filterNot { (index, data) -> seen[index] === data } }
            val revision = changes.value
            val tick = playing.value
            val passAt = elapsedMs()
            val current = PodcastMail.parts(myId, snapshot())
            val known = published.value
            val parts = current + known.filter { it >= current.size }.sorted().map { PodcastPart(myId, it, PodcastBackup()) }
            val targets = if (local) listOf("") else reachable
            val paused = mutableSetOf<String>()
            // A changed part (especially an empty replacement) can go immediately.
            val payloads = parts.associate { it.index to it.data }
            retries.entries.removeAll { (key, retry) -> payloads[key.second] != retry.data }
            val created = nextDate(cleanup?.lastDate ?: 0L)
            for (part in parts) {
                val missing = targets.filter {
                    it !in paused && sent[it]?.get(part.index) != part.data &&
                        (retries[it to part.index]?.after ?: Long.MIN_VALUE) <= elapsedMs()
                }
                if (missing.isEmpty()) continue
                val event = mail.event(part, created)
                val results = coroutineScope {
                    missing.map { url ->
                        async {
                            currentCoroutineContext().ensureActive()
                            val refusal = if (local) {
                                if (transport.publish(event)) null else Refusal.Other
                            } else {
                                val receipt = transport.sendPodcastPart(event, url, receiptTimeoutMs, this@PodcastSync) {
                                    if (part.data != PodcastBackup()) {
                                        cleanup?.remember(url, part.index, created)
                                        published.update { it + part.index }
                                    }
                                }
                                if (receipt == null) Refusal.Other else receipt.refusal
                            }
                            url to refusal
                        }
                    }.awaitAll()
                }
                for ((url, refusal) in results) {
                    val key = url to part.index
                    if (refusal != null) {
                        if (local || refusal == Refusal.RateLimited) {
                            // RelayHealth controls the connection-wide rate limit.
                            paused.add(url)
                        } else {
                            val wait = minOf(3_600_000L, (retries[key]?.waitMs ?: 15_000L) * 2)
                            retries[key] = Retry(part.data, elapsedMs() + wait, wait)
                        }
                        continue
                    }
                    retries.remove(key)
                    lastCreated.accumulateAndGet(created) { a, b -> maxOf(a, b) }
                    sent.getOrPut(url) { mutableMapOf() }[part.index] = part.data
                    if (part.data != PodcastBackup()) published.update { it + part.index }
                }
                if (paused.size == targets.size) break
                delay(pace)
            }
            delay(interval)
            if (paused.isNotEmpty() || targets.isEmpty()) continue
            // As this pass left it: what it sent itself isn't news.
            val sentOut = published.value
            // A connected relay can leave its refusal cooldown without reconnecting.
            val nextRetry = retries.filterKeys { it.first in targets }.values.minOfOrNull { it.after }
            val wait = minOf(refreshAt, nextRetry ?: Long.MAX_VALUE) - elapsedMs()
            val cooling = !local && reachable.size < joins.count
            withTimeoutOrNull(if (cooling) minOf(wait, playingInterval) else wait) {
                // A change here, a part of ours replayed since, or another relay connected.
                kotlinx.coroutines.flow.merge(
                    changes.filter { it != revision },
                    published.filter { it != sentOut }.map { },
                    replayed.filter { it.isNotEmpty() }.map { },
                    joined.filter { it != relays }.map { },
                    // A position saved as an episode plays: shared with the next pass at the latest.
                    playing.filter { it != tick }.map { delay(passAt + playingInterval - elapsedMs()) },
                ).first()
            }
        }
    }
}
