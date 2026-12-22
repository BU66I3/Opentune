package com.opentune.playback

import android.app.Application
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.MediaMetadata
import androidx.media3.common.Player
import androidx.media3.exoplayer.ExoPlayer
import androidx.test.core.app.ApplicationProvider
import androidx.media3.common.util.UnstableApi
import androidx.media3.session.CommandButton
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@UnstableApi
@RunWith(RobolectricTestRunner::class)
@Config(sdk = [35], application = Application::class)
class CarSeekControlsTest {
    @Test
    fun spokenItemsGetTenSecondTransportActions() {
        val podcast = MediaItem.Builder().setMediaId("episodeId")
            .setMediaMetadata(MediaMetadata.Builder().setMediaType(MediaMetadata.MEDIA_TYPE_PODCAST_EPISODE).build())
            .build()
        assertTrue(CarSeekControls.isSpokenAudio(podcast))
        assertTrue(CarSeekControls.isSpokenAudio(MediaItem.Builder().setMediaId("book:example/one.mp3").build()))
        assertFalse(CarSeekControls.isSpokenAudio(MediaItem.Builder().setMediaId("ordinary-song").build()))
        assertFalse(CarSeekControls.isSpokenAudio(null))

        val buttons = CarSeekControls.buttons()
        assertEquals(listOf(CommandButton.ICON_SKIP_BACK_10, CommandButton.ICON_SKIP_FORWARD_10), buttons.map { it.icon })
        assertEquals(listOf(CarSeekControls.BACK, CarSeekControls.FORWARD), buttons.map { it.sessionCommand?.customAction })
    }

    @Test
    fun carSlotsReplaceTheDisplayedButtonsWhilePlayerCommandsRemainAvailable() {
        val player = ExoPlayer.Builder(ApplicationProvider.getApplicationContext<Application>()).build()
        try {
            player.setMediaItems(listOf(
                MediaItem.fromUri("https://example.test/one.mp3"),
                MediaItem.fromUri("https://example.test/two.mp3"),
                MediaItem.fromUri("https://example.test/three.mp3"),
            ), 1, 0L)
            val layout = CommandButton.DisplayConstraints.Builder().build().resolve(CarSeekControls.buttons(), player)
            assertEquals(CarSeekControls.back, layout.single { it.slots.get(0) == CommandButton.SLOT_BACK }.sessionCommand)
            assertEquals(CarSeekControls.forward, layout.single { it.slots.get(0) == CommandButton.SLOT_FORWARD }.sessionCommand)
            assertTrue(player.isCommandAvailable(Player.COMMAND_SEEK_TO_PREVIOUS))
            assertTrue(player.isCommandAvailable(Player.COMMAND_SEEK_TO_NEXT))
        } finally {
            player.release()
        }
    }

    @Test
    fun seekIsTenSecondsAndStaysInsideTheCurrentItem() {
        assertEquals(10_000L, CarSeekControls.position(20_000L, 60_000L, forward = false))
        assertEquals(30_000L, CarSeekControls.position(20_000L, 60_000L, forward = true))
        assertEquals(0L, CarSeekControls.position(2_000L, 60_000L, forward = false))
        assertEquals(60_000L, CarSeekControls.position(59_000L, 60_000L, forward = true))
        assertEquals(30_000L, CarSeekControls.position(20_000L, C.TIME_UNSET, forward = true))
    }
}
