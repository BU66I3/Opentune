package com.opentune.data.connect

import android.content.SharedPreferences
import com.opentune.data.podcasts.PodcastBackup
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
) {
    private val prefix = "podcast_parts_${groupTag}_${device}_"
    var lastDate: Long
        get() = prefs.getLong(prefix + "date", 0L)
        private set(value) { prefs.edit().putLong(prefix + "date", value).apply() }

    private fun indices(url: String) = prefs.getStringSet(prefix + url, emptySet()).orEmpty()
    fun knownIndices() = relays.flatMap { indices(it) }.mapNotNull { it.toIntOrNull() }.toSet()
    fun pending() = relays.any { indices(it).isNotEmpty() }

    /** For a phone upgraded from a version that did not record its published indices. */
    fun includePreviousParts(count: Int) {
        if (lastDate == 0L && !pending()) repeat(count) { remember(it, System.currentTimeMillis() / 1000) }
    }

    fun remember(index: Int, created: Long) = synchronized(prefs) {
        val edit = prefs.edit()
        val part = index.toString()
        for (url in relays) {
            val known = indices(url)
            if (part !in known) edit.putStringSet(prefix + url, known + part)
        }
        if (created > lastDate) edit.putLong(prefix + "date", created)
        edit.apply()
    }

    suspend fun clear(mail: PodcastMail, transport: RoomTransport, retryMs: Long = 30_000L) = coroutineScope {
        for (url in relays) launch {
            while (indices(url).isNotEmpty()) {
                transport.connected.first { it > 0 }
                if (url !in transport.reachable()) {
                    delay(retryMs)
                    continue
                }
                val date = PodcastSync.nextDate(lastDate)
                PodcastSync.lastCreated.accumulateAndGet(date) { a, b -> maxOf(a, b) }
                for (part in indices(url)) {
                    currentCoroutineContext().ensureActive()
                    val event = mail.event(PodcastPart(device, part.toInt(), PodcastBackup()), date)
                    val ack = async(start = CoroutineStart.UNDISPATCHED) {
                        withTimeoutOrNull(retryMs) { transport.acceptedEvents.firstOrNull { it.first == url && it.second == event.id } }
                    }
                    currentCoroutineContext().ensureActive()
                    if (!transport.publishOnly(event, listOf(url))) {
                        ack.cancel()
                        break
                    }
                    if (ack.await() == null) break
                    currentCoroutineContext().ensureActive()
                    synchronized(prefs) {
                        prefs.edit().putStringSet(prefix + url, indices(url) - part).apply()
                        if (date > lastDate) lastDate = date
                    }
                    delay(250)
                }
                if (indices(url).isNotEmpty()) delay(retryMs)
            }
        }
    }
}
