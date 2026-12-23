package com.opentune.data.connect

import android.content.Context
import com.opentune.data.podcasts.PodcastBackup
import com.opentune.data.together.NostrEvent
import com.opentune.data.together.RoomTransport
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [35], application = android.app.Application::class)
class PodcastCleanupTest {
    @Test fun cleanupSurvivesDisconnectAndWaitsForTheRightRelayToAcknowledge() = runBlocking {
        val prefs = RuntimeEnvironment.getApplication().getSharedPreferences("cleanup", Context.MODE_PRIVATE)
        val mail = PodcastMail(ConnectGroup.generate().secret)
        val sent = Channel<Pair<String, NostrEvent>>(Channel.UNLIMITED)
        val pool = object : RoomTransport {
            var open = "a"
            override val connected = MutableStateFlow(1)
            override val events = MutableSharedFlow<NostrEvent>()
            override val acceptedEvents = MutableSharedFlow<Pair<String, String>>()
            override fun reachable() = listOf(open)
            override fun start() {}
            override fun close() {}
            override fun publish(event: NostrEvent): Boolean = error("Unexpected broadcast")
            override fun publish(event: NostrEvent, relays: Collection<String>) = sent.trySend(relays.single() to event).isSuccess
        }
        fun restored() = PodcastCleanup(prefs, "group", "phone", listOf("a", "b"))
        val cleanup = restored()
        cleanup.remember(2, 100)
        withTimeout(10_000) {
            val first = launch { cleanup.clear(mail, pool, 500) }
            val (url, event) = sent.receive()
            assertEquals("a", url)
            assertEquals(PodcastPart("phone", 2, PodcastBackup()), mail.open(event))
            pool.acceptedEvents.emit("b" to event.id)
            pool.acceptedEvents.emit("a" to event.id)
            while (prefs.all.keys.any { it.endsWith("_a") && prefs.getStringSet(it, emptySet())!!.isNotEmpty() }) kotlinx.coroutines.delay(5)
            first.cancelAndJoin()
            assertTrue(restored().pending())
            assertEquals(setOf(2), restored().knownIndices())
            pool.open = "b"
            val retry = launch { restored().clear(mail, pool, 500) }
            val (second, next) = sent.receive()
            assertEquals("b", second)
            assertEquals(PodcastPart("phone", 2, PodcastBackup()), mail.open(next))
            pool.acceptedEvents.emit(second to next.id)
            retry.join()
            assertFalse(restored().pending())
        }
    }
}
