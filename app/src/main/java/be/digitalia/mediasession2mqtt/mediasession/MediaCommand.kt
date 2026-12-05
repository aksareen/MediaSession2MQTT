package be.digitalia.mediasession2mqtt.mediasession

import android.media.session.MediaController
import android.media.session.PlaybackState

/**
 * A playback command received over MQTT, to apply to the current MediaSession.
 */
sealed interface MediaCommand {
    data object Play : MediaCommand
    data object Pause : MediaCommand
    data object PlayPause : MediaCommand
    data object Stop : MediaCommand
    data object Next : MediaCommand
    data object Previous : MediaCommand
    data class SeekTo(val positionInMillis: Long) : MediaCommand

    companion object {
        /**
         * Parse a payload of the "command" topic. Returns null for unknown payloads.
         */
        fun fromCommandPayload(payload: String): MediaCommand? = when (payload.trim().lowercase()) {
            "play" -> Play
            "pause" -> Pause
            "play_pause" -> PlayPause
            "stop" -> Stop
            "next" -> Next
            "previous" -> Previous
            else -> null
        }

        /**
         * Parse a payload of the "seek" topic: an absolute position in milliseconds.
         * Decimal values are truncated. Returns null for anything else, or for negative values.
         */
        fun fromSeekPayload(payload: String): MediaCommand? {
            val positionInMillis = payload.trim().toDoubleOrNull()?.toLong() ?: return null
            return if (positionInMillis >= 0L) SeekTo(positionInMillis) else null
        }
    }
}

/**
 * Send the command to the application owning this session.
 * The application ignores commands it doesn't declare in its PlaybackState actions.
 */
fun MediaController.execute(command: MediaCommand) {
    val controls = transportControls
    when (command) {
        MediaCommand.Play -> controls.play()
        MediaCommand.Pause -> controls.pause()
        MediaCommand.PlayPause -> {
            if (playbackState?.state == PlaybackState.STATE_PLAYING) controls.pause() else controls.play()
        }
        MediaCommand.Stop -> controls.stop()
        MediaCommand.Next -> controls.skipToNext()
        MediaCommand.Previous -> controls.skipToPrevious()
        is MediaCommand.SeekTo -> controls.seekTo(command.positionInMillis)
    }
}
