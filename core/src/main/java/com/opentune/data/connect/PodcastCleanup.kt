package com.opentune.data.connect

import android.content.SharedPreferences
import androidx.core.content.edit
import com.opentune.data.SecretSealer
import com.opentune.data.podcasts.PodcastBackup
import com.opentune.data.together.NostrEvent
import com.opentune.data.together.Refusal
import com.opentune.data.together.RelayReceipt
import com.opentune.data.together.RoomTransport
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull

/**
 * Only part numbers and dates persist here. Each relay needs its own acknowledgement.
 * A stopped session can resume cleanup without reading or uploading the podcast library.
 */
internal class PodcastCleanup(
    private val prefs: SharedPreferences,
    groupTag: String,
    private val device: String,
    private val relays: List<String>,
    private val clock: () -> Long = System::currentTimeMillis,
) {
    private val prefix = "podcast_parts_${groupTag}_${device}_"
    var lastDate: Long
        get() = prefs.getLong(prefix + "date", 0L)
        private set(value) { prefs.edit { putLong(prefix + "date", value) } }

    private fun indices(url: String) = prefs.getStringSet(prefix + url, emptySet()).orEmpty()
    fun knownIndices() = relays.flatMap { indices(it) }.mapNotNull { it.toIntOrNull() }.toSet()
    fun pending() = relays.any { indices(it).isNotEmpty() }

    /** New opt-ins have no earlier uploads. Upgrades estimate once, even after a recent write. */
    fun migrated() = prefs.getBoolean(prefix + "migrated", false)
    fun markMigrated() = prefs.edit { putBoolean(prefix + "migrated", true) }

    fun includePreviousParts(count: Int) = synchronized(prefs) {
        if (migrated()) return@synchronized
        val earlier = (0 until count).map { it.toString() }
        prefs.edit {
            if (earlier.isNotEmpty()) for (url in relays) putStringSet(prefix + url, indices(url) + earlier)
            putBoolean(prefix + "migrated", true)
        }
    }

    fun remember(url: String, index: Int, created: Long) = synchronized(prefs) {
        val part = index.toString()
        val known = indices(url)
        prefs.edit {
            if (part !in known) putStringSet(prefix + url, known + part)
            if (created > lastDate) putLong(prefix + "date", created)
        }
    }

    fun due(now: Long = clock()) = relays.filter {
        indices(it).isNotEmpty() && prefs.getLong(prefix + "retry_" + it, 0) <= now
    }

    fun nextAttempt() = relays.filter { indices(it).isNotEmpty() }
        .minOfOrNull { prefs.getLong(prefix + "retry_" + it, 0L) }

    private fun defer(url: String, permanent: Boolean) {
        val previous = prefs.getLong(prefix + "wait_" + url, 30_000L)
        val wait = if (permanent) 86_400_000L else minOf(previous * 2, 3_600_000L)
        prefs.edit {
            putLong(prefix + "wait_" + url, wait)
            putLong(prefix + "retry_" + url, clock() + wait)
        }
    }

    suspend fun clear(mail: PodcastMail, transport: RoomTransport, retryMs: Long = 30_000L) = coroutineScope {
        if (transport.receipts == null) return@coroutineScope
        for (url in due()) launch {
            // One bounded attempt per relay. Cancellation by the user leaves the work pending.
            val completed = withTimeoutOrNull(90_000L) {
                val ready = withTimeoutOrNull(retryMs) {
                    transport.connected.first { it > 0 }
                    while (url !in transport.reachable()) delay(minOf(250L, retryMs))
                    true
                }
                if (ready == null) return@withTimeoutOrNull false
                val date = PodcastSync.nextDate(lastDate)
                PodcastSync.lastCreated.accumulateAndGet(date) { a, b -> maxOf(a, b) }
                for (part in indices(url)) {
                    currentCoroutineContext().ensureActive()
                    val event = mail.event(PodcastPart(device, part.toInt(), PodcastBackup()), date)
                    val receipt = transport.sendPodcastPart(event, url, retryMs) ?: return@withTimeoutOrNull false
                    when (receipt.refusal) {
                        null -> synchronized(prefs) {
                            prefs.edit {
                                putStringSet(prefix + url, indices(url) - part)
                                remove(prefix + "wait_" + url)
                                remove(prefix + "retry_" + url)
                            }
                            if (date > lastDate) lastDate = date
                        }
                        Refusal.Unwelcome, Refusal.Banned, Refusal.Invalid, Refusal.AuthRequired -> {
                            defer(url, permanent = true)
                            return@withTimeoutOrNull true
                        }
                        else -> return@withTimeoutOrNull false
                    }
                    if (indices(url).isNotEmpty()) delay(250)
                }
                true
            }
            if (completed != true && indices(url).isNotEmpty()) defer(url, permanent = false)
        }
    }
}

/** Listen before queuing the frame, so a fast acknowledgement cannot be missed. */
internal suspend fun RoomTransport.sendPodcastPart(
    event: NostrEvent, url: String, timeoutMs: Long, lock: Any = this, sent: () -> Unit = {},
): RelayReceipt? = coroutineScope {
    val ack = receipts?.let { replies ->
        async(start = CoroutineStart.UNDISPATCHED) {
            withTimeoutOrNull(timeoutMs) { replies.firstOrNull { it.url == url && it.id == event.id } }
        }
    }
    val context = currentCoroutineContext()
    synchronized(lock) {
        context.ensureActive()
        if (!publishOnly(event, listOf(url))) {
            ack?.cancel()
            return@coroutineScope null
        }
        sent()
    }
    if (ack == null) RelayReceipt(url, event.id) else ack.await()
}

/** Use former group secrets here only to make empty replacement events. Never feed them into group discovery. */
internal class PodcastCleanupQueue(
    private val prefs: SharedPreferences,
    private val sealer: SecretSealer,
    private val device: String,
    private val relays: List<String>,
    private val open: (List<String>) -> RoomTransport,
) {
    private val prefix = "podcast_erase_${device}_"
    // Keystore failures must never put a former group secret in plaintext preferences.
    private val held = java.util.concurrent.ConcurrentHashMap<String, ConnectGroup>()
    fun parts(tag: String) = PodcastCleanup(prefs, tag, device, relays)

    @Synchronized fun enqueue(group: ConnectGroup) {
        if (!parts(group.tag).pending()) return
        val sealed = runCatching { sealer.seal(group.encoded) }.getOrNull()
        if (sealed == null) held[group.tag] = group
        else {
            prefs.edit { putString(prefix + group.tag, sealed) }
            held.remove(group.tag)
        }
    }

    @Synchronized fun forget(tag: String) {
        held.remove(tag)
        prefs.edit { remove(prefix + tag) }
    }

    fun pending() = prefs.all.keys.filter { it.startsWith(prefix) }.map { it.removePrefix(prefix) }.toSet() + held.keys

    suspend fun drain() {
        while (pending().isNotEmpty()) {
            for (tag in pending()) {
                currentCoroutineContext().ensureActive()
                val cleanup = parts(tag)
                if (!cleanup.pending()) {
                    forget(tag)
                    continue
                }
                // Retry sealing after a transient Keystore outage, even while a relay is cooling down.
                synchronized(this) { held[tag]?.let(::enqueue) }
                val due = cleanup.due()
                if (due.isEmpty()) continue
                val group = held[tag] ?: prefs.getString(prefix + tag, null)?.let {
                    runCatching { ConnectGroup.parse(sealer.open(it)) }.getOrNull()
                } ?: continue
                if (group.tag != tag) continue
                val pool = open(due)
                try {
                    pool.start()
                    cleanup.clear(PodcastMail(group.secret), pool)
                } finally {
                    pool.close()
                }
                currentCoroutineContext().ensureActive()
                if (!cleanup.pending()) forget(tag)
            }
            val next = pending().minOfOrNull { parts(it).nextAttempt() ?: 0L } ?: return
            // Retry a locked Keystore separately from relay scheduling.
            val wait = (next - System.currentTimeMillis()).takeIf { it > 0L } ?: 60_000L
            delay(if (held.isEmpty()) wait else minOf(wait, 60_000L))
        }
    }
}
