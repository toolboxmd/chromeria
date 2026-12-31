package expo.modules.t3voicelive

import android.content.Context
import android.media.AudioAttributes
import android.media.AudioDeviceInfo
import android.media.AudioFocusRequest
import android.media.AudioFormat
import android.media.AudioManager
import android.media.AudioRecord
import android.media.AudioTrack
import android.media.MediaRecorder
import android.media.PlaybackParams
import android.media.audiofx.AcousticEchoCanceler
import android.os.Build
import android.os.SystemClock
import android.util.Base64
import expo.modules.kotlin.modules.Module
import expo.modules.kotlin.modules.ModuleDefinition
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlin.math.min
import kotlin.math.sqrt

private const val DEFAULT_INPUT_SAMPLE_RATE = 16_000
private const val DEFAULT_OUTPUT_SAMPLE_RATE = 24_000
private const val MIN_PLAYBACK_RATE = 0.75f
private const val MAX_PLAYBACK_RATE = 2.0f
private const val METER_EMIT_INTERVAL_MS = 50L
private const val THREAD_JOIN_TIMEOUT_MS = 500L

private data class QueuedAudioChunk(
  val generation: Long,
  val bytes: ByteArray
)

class T3VoiceLiveModule : Module() {
  private val lock = Any()
  private val playbackWriteLock = Any()
  private val running = AtomicBoolean(false)
  private val muted = AtomicBoolean(false)
  private val playbackGeneration = AtomicLong(0L)
  private val playbackQueue = LinkedBlockingQueue<QueuedAudioChunk>()
  private val playbackRate = AtomicReference(1.0f)

  private var audioRecord: AudioRecord? = null
  private var audioTrack: AudioTrack? = null
  private var aec: AcousticEchoCanceler? = null
  private var audioFocusRequest: AudioFocusRequest? = null
  private var legacyFocusHeld = false
  private var previousAudioMode: Int? = null
  private var previousSpeakerphoneOn: Boolean? = null
  private var captureThread: Thread? = null
  private var playbackThread: Thread? = null

  @Volatile
  private var lastInputLevel = 0f

  @Volatile
  private var lastOutputLevel = 0f

  @Volatile
  private var lastMeterEmitMs = 0L

  private val focusChangeListener = AudioManager.OnAudioFocusChangeListener { focusChange ->
    if (!running.get()) return@OnAudioFocusChangeListener
    when (focusChange) {
      AudioManager.AUDIOFOCUS_LOSS,
      AudioManager.AUDIOFOCUS_LOSS_TRANSIENT -> {
        synchronized(lock) {
          stopLocked()
        }
        sendEvent("onInterruption", mapOf("kind" to "began", "shouldResume" to false))
      }
      AudioManager.AUDIOFOCUS_GAIN -> {
        sendEvent("onInterruption", mapOf("kind" to "ended", "shouldResume" to true))
      }
    }
  }

  override fun definition() = ModuleDefinition {
    Name("T3VoiceLive")

    Events(
      "onAudioChunk",
      "onMeter",
      "onRouteChange",
      "onInterruption",
      "onError"
    )

    AsyncFunction("start") { options: Map<String, Any>? ->
      val inputRate =
        (options?.get("inputSampleRate") as? Number)?.toInt() ?: DEFAULT_INPUT_SAMPLE_RATE
      val outputRate =
        (options?.get("outputSampleRate") as? Number)?.toInt() ?: DEFAULT_OUTPUT_SAMPLE_RATE
      val rate = (options?.get("playbackRate") as? Number)?.toFloat() ?: 1.0f
      val initialMuted = (options?.get("muted") as? Boolean) ?: false
      synchronized(lock) {
        startLocked(inputRate, outputRate, rate, initialMuted)
      }
    }

    AsyncFunction("stop") {
      synchronized(lock) {
        stopLocked()
      }
    }

    Function("enqueuePlayback") { pcmBase64: String ->
      if (!running.get()) return@Function
      val bytes = try {
        Base64.decode(pcmBase64, Base64.DEFAULT)
      } catch (_: IllegalArgumentException) {
        return@Function
      }
      if (bytes.size >= 2) {
        val gen = playbackGeneration.get()
        playbackQueue.offer(QueuedAudioChunk(gen, bytes))
      }
    }

    Function("flushPlayback") {
      synchronized(lock) {
        flushPlaybackLocked()
      }
    }

    Function("setPlaybackRate") { rate: Double ->
      val clamped = clampRate(rate.toFloat())
      playbackRate.set(clamped)
      synchronized(lock) {
        applyPlaybackRateLocked(audioTrack, clamped)
      }
    }

    Function("setMuted") { nextMuted: Boolean ->
      muted.set(nextMuted)
      if (nextMuted) {
        lastInputLevel = 0f
        emitMeter(force = true)
      }
    }

    OnDestroy {
      synchronized(lock) {
        stopLocked()
      }
    }
  }

  private fun clampRate(rate: Float): Float {
    if (!rate.isFinite()) return 1.0f
    return rate.coerceIn(MIN_PLAYBACK_RATE, MAX_PLAYBACK_RATE)
  }

  private fun startLocked(
    inputSampleRate: Int,
    outputSampleRate: Int,
    initialRate: Float,
    initialMuted: Boolean
  ): Map<String, Any> {
    if (running.get()) {
      stopLocked()
    }

    val context = requireNotNull(appContext.reactContext) { "React context unavailable." }
    val audioManager = context.getSystemService(Context.AUDIO_SERVICE) as AudioManager
    val clampedRate = clampRate(initialRate)
    resetStateForStartLocked(clampedRate, initialMuted)

    var started = false
    try {
      val focusAttrs = configureAudioRoutingLocked(audioManager)
      val chunkBytes = (inputSampleRate / 50) * 2
      val record = createAudioRecordLocked(inputSampleRate, chunkBytes)
      val aecEnabled = attachEchoCancelerLocked(record.audioSessionId)
      val track = createAudioTrackLocked(outputSampleRate, focusAttrs, clampedRate)
      startWorkerThreadsLocked(record, track, chunkBytes)
      started = true
      return mapOf(
        "aecEnabled" to aecEnabled,
        "inputSampleRate" to inputSampleRate,
        "outputSampleRate" to outputSampleRate
      )
    } finally {
      if (!started) {
        stopLocked()
      }
    }
  }

  private fun resetStateForStartLocked(clampedRate: Float, initialMuted: Boolean) {
    muted.set(initialMuted)
    playbackRate.set(clampedRate)
    playbackGeneration.incrementAndGet()
    playbackQueue.clear()
    lastInputLevel = 0f
    lastOutputLevel = 0f
    lastMeterEmitMs = 0L
  }

  private fun configureAudioRoutingLocked(audioManager: AudioManager): AudioAttributes {
    previousAudioMode = audioManager.mode
    if (Build.VERSION.SDK_INT < Build.VERSION_CODES.S) {
      @Suppress("DEPRECATION")
      previousSpeakerphoneOn = audioManager.isSpeakerphoneOn
    }
    audioManager.mode = AudioManager.MODE_IN_COMMUNICATION
    routeCommunicationSpeaker(audioManager)

    val focusAttrs = AudioAttributes.Builder()
      .setUsage(AudioAttributes.USAGE_VOICE_COMMUNICATION)
      .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
      .build()
    check(requestVoiceAudioFocus(audioManager, focusAttrs)) {
      "Audio focus was not granted for voice call."
    }
    return focusAttrs
  }

  private fun createAudioRecordLocked(inputSampleRate: Int, chunkBytes: Int): AudioRecord {
    val minRecBuf = AudioRecord.getMinBufferSize(
      inputSampleRate,
      AudioFormat.CHANNEL_IN_MONO,
      AudioFormat.ENCODING_PCM_16BIT
    )
    val recBufSize = maxOf(minRecBuf * 2, chunkBytes * 4)
    val record = AudioRecord(
      MediaRecorder.AudioSource.VOICE_COMMUNICATION,
      inputSampleRate,
      AudioFormat.CHANNEL_IN_MONO,
      AudioFormat.ENCODING_PCM_16BIT,
      recBufSize
    )
    if (record.state != AudioRecord.STATE_INITIALIZED) {
      record.release()
      error("AudioRecord failed to initialize.")
    }
    audioRecord = record
    return record
  }

  private fun attachEchoCancelerLocked(audioSessionId: Int): Boolean {
    val canceler = if (AcousticEchoCanceler.isAvailable()) {
      AcousticEchoCanceler.create(audioSessionId)
    } else {
      null
    }
    var enabled = false
    if (canceler != null) {
      canceler.enabled = true
      aec = canceler
      enabled = canceler.enabled
    }
    return enabled
  }

  private fun createAudioTrackLocked(
    outputSampleRate: Int,
    focusAttrs: AudioAttributes,
    clampedRate: Float
  ): AudioTrack {
    val minPlayBuf = AudioTrack.getMinBufferSize(
      outputSampleRate,
      AudioFormat.CHANNEL_OUT_MONO,
      AudioFormat.ENCODING_PCM_16BIT
    )
    val playBufSize = maxOf(minPlayBuf * 2, (outputSampleRate / 10) * 2)
    val track = AudioTrack.Builder()
      .setAudioAttributes(focusAttrs)
      .setAudioFormat(
        AudioFormat.Builder()
          .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
          .setSampleRate(outputSampleRate)
          .setChannelMask(AudioFormat.CHANNEL_OUT_MONO)
          .build()
      )
      .setBufferSizeInBytes(playBufSize)
      .setTransferMode(AudioTrack.MODE_STREAM)
      .build()
    if (track.state != AudioTrack.STATE_INITIALIZED) {
      track.release()
      error("AudioTrack failed to initialize.")
    }
    audioTrack = track
    applyPlaybackRateLocked(track, clampedRate)
    return track
  }

  private fun startWorkerThreadsLocked(record: AudioRecord, track: AudioTrack, chunkBytes: Int) {
    running.set(true)
    record.startRecording()
    track.play()

    captureThread = Thread({ runCaptureLoop(record, chunkBytes) }, "T3VoiceLiveCapture").apply {
      isDaemon = true
      start()
    }
    playbackThread = Thread({ runPlaybackLoop(track) }, "T3VoiceLivePlayback").apply {
      isDaemon = true
      start()
    }
  }

  private fun requestVoiceAudioFocus(
    audioManager: AudioManager,
    focusAttrs: AudioAttributes
  ): Boolean {
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
      val focusReq = AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN_TRANSIENT_EXCLUSIVE)
        .setAudioAttributes(focusAttrs)
        .setOnAudioFocusChangeListener(focusChangeListener)
        .build()
      val result = audioManager.requestAudioFocus(focusReq)
      val granted = result == AudioManager.AUDIOFOCUS_REQUEST_GRANTED
      if (granted) {
        audioFocusRequest = focusReq
      }
      return granted
    }
    @Suppress("DEPRECATION")
    val result = audioManager.requestAudioFocus(
      focusChangeListener,
      AudioManager.STREAM_VOICE_CALL,
      AudioManager.AUDIOFOCUS_GAIN_TRANSIENT_EXCLUSIVE
    )
    val granted = result == AudioManager.AUDIOFOCUS_REQUEST_GRANTED
    legacyFocusHeld = granted
    return granted
  }

  private fun stopLocked() {
    running.set(false)
    playbackGeneration.incrementAndGet()
    playbackQueue.clear()

    val rec = audioRecord
    val track = audioTrack

    // Stop active I/O first so worker threads unblock from read/write promptly.
    ignoreAudioError { rec?.stop() }
    ignoreAudioError {
      track?.pause()
      track?.flush()
      track?.stop()
    }

    val capThread = captureThread
    val playThread = playbackThread
    captureThread = null
    playbackThread = null
    capThread?.interrupt()
    playThread?.interrupt()
    joinThreadSafely(capThread)
    joinThreadSafely(playThread)

    audioRecord = null
    ignoreAudioError { rec?.release() }

    val canceler = aec
    aec = null
    ignoreAudioError { canceler?.release() }

    audioTrack = null
    synchronized(playbackWriteLock) {
      ignoreAudioError { track?.release() }
    }

    restoreAudioManagerLocked()
    lastInputLevel = 0f
    lastOutputLevel = 0f
  }

  private fun restoreAudioManagerLocked() {
    val context = appContext.reactContext ?: return
    val audioManager = context.getSystemService(Context.AUDIO_SERVICE) as AudioManager
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
      audioFocusRequest?.let { audioManager.abandonAudioFocusRequest(it) }
      audioFocusRequest = null
    } else if (legacyFocusHeld) {
      @Suppress("DEPRECATION")
      audioManager.abandonAudioFocus(focusChangeListener)
      legacyFocusHeld = false
    }
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
      audioManager.clearCommunicationDevice()
    } else {
      previousSpeakerphoneOn?.let {
        @Suppress("DEPRECATION")
        audioManager.isSpeakerphoneOn = it
      }
      previousSpeakerphoneOn = null
    }
    previousAudioMode?.let { audioManager.mode = it }
    previousAudioMode = null
  }

  private fun joinThreadSafely(thread: Thread?) {
    if (thread == null || thread === Thread.currentThread()) return
    try {
      thread.join(THREAD_JOIN_TIMEOUT_MS)
    } catch (_: InterruptedException) {
      Thread.currentThread().interrupt()
    }
  }

  private fun flushPlaybackLocked() {
    playbackGeneration.incrementAndGet()
    playbackQueue.clear()
    val track = audioTrack ?: return
    if (!running.get()) return
    synchronized(playbackWriteLock) {
      ignoreAudioError {
        track.pause()
        track.flush()
        track.play()
      }
    }
    lastOutputLevel = 0f
    emitMeter(force = true)
  }

  private fun applyPlaybackRateLocked(track: AudioTrack?, rate: Float) {
    if (track == null || track.state != AudioTrack.STATE_INITIALIZED) return
    ignoreAudioError {
      val params = PlaybackParams().setSpeed(rate).setPitch(1.0f)
      track.playbackParams = params
    }
  }

  private fun routeCommunicationSpeaker(audioManager: AudioManager) {
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
      val devices = audioManager.availableCommunicationDevices
      val preferred = devices.firstOrNull {
        it.type == AudioDeviceInfo.TYPE_BLE_HEADSET ||
          it.type == AudioDeviceInfo.TYPE_BLUETOOTH_SCO ||
          it.type == AudioDeviceInfo.TYPE_WIRED_HEADSET ||
          it.type == AudioDeviceInfo.TYPE_USB_HEADSET
      } ?: devices.firstOrNull { it.type == AudioDeviceInfo.TYPE_BUILTIN_SPEAKER }
      if (preferred != null) {
        audioManager.setCommunicationDevice(preferred)
      }
    } else {
      @Suppress("DEPRECATION")
      audioManager.isSpeakerphoneOn = true
    }
  }

  private fun runCaptureLoop(record: AudioRecord, chunkBytes: Int) {
    val buffer = ByteArray(chunkBytes)
    while (running.get() && !Thread.currentThread().isInterrupted) {
      if (!processCaptureStep(record, buffer)) {
        break
      }
    }
  }

  private fun processCaptureStep(record: AudioRecord, buffer: ByteArray): Boolean {
    val read = record.read(buffer, 0, buffer.size)
    if (read < 0) {
      if (running.get()) {
        sendEvent(
          "onError",
          mapOf("code" to "capture_read_failed", "message" to "AudioRecord read error: $read")
        )
      }
      return false
    }
    if (read > 0) {
      if (muted.get()) {
        lastInputLevel = 0f
        emitMeter(force = false)
      } else {
        val slice = if (read == buffer.size) buffer else buffer.copyOf(read)
        val rms = computePcm16Rms(slice, read)
        lastInputLevel = rms
        val encoded = Base64.encodeToString(slice, Base64.NO_WRAP)
        sendEvent("onAudioChunk", mapOf("pcmBase64" to encoded, "rms" to rms.toDouble()))
        emitMeter(force = false)
      }
    }
    return true
  }

  private fun runPlaybackLoop(track: AudioTrack) {
    while (running.get() && !Thread.currentThread().isInterrupted) {
      if (!pollAndPlayNextChunk(track)) {
        break
      }
    }
  }

  private fun pollAndPlayNextChunk(track: AudioTrack): Boolean {
    val chunk = try {
      playbackQueue.poll(50, TimeUnit.MILLISECONDS)
    } catch (_: InterruptedException) {
      Thread.currentThread().interrupt()
      return false
    }
    if (chunk == null) {
      decayOutputMeter()
    } else if (chunk.generation == playbackGeneration.get()) {
      lastOutputLevel = computePcm16Rms(chunk.bytes, chunk.bytes.size)
      emitMeter(force = false)
      writeChunkToTrack(track, chunk)
    }
    return true
  }

  private fun decayOutputMeter() {
    if (lastOutputLevel > 0.01f) {
      lastOutputLevel *= 0.6f
      emitMeter(force = false)
    }
  }

  private fun writeChunkToTrack(track: AudioTrack, chunk: QueuedAudioChunk) {
    var offset = 0
    var active = true
    while (active && offset < chunk.bytes.size && isPlaybackActive()) {
      val written = writeSliceLocked(track, chunk, offset)
      if (written < 0) {
        active = false
      } else if (written == 0) {
        active = sleepPlaybackBackoff()
      } else {
        offset += written
      }
    }
  }

  private fun isPlaybackActive(): Boolean =
    running.get() && !Thread.currentThread().isInterrupted

  private fun writeSliceLocked(track: AudioTrack, chunk: QueuedAudioChunk, offset: Int): Int =
    synchronized(playbackWriteLock) {
      if (!running.get() || chunk.generation != playbackGeneration.get()) {
        -1
      } else {
        try {
          track.write(
            chunk.bytes,
            offset,
            chunk.bytes.size - offset,
            AudioTrack.WRITE_NON_BLOCKING
          )
        } catch (_: IllegalStateException) {
          -1
        }
      }
    }

  private fun sleepPlaybackBackoff(): Boolean =
    try {
      Thread.sleep(5)
      true
    } catch (_: InterruptedException) {
      Thread.currentThread().interrupt()
      false
    }

  private fun computePcm16Rms(bytes: ByteArray, length: Int): Float {
    val sampleCount = length / 2
    if (sampleCount <= 0) return 0f
    val bb = ByteBuffer.wrap(bytes, 0, sampleCount * 2).order(ByteOrder.LITTLE_ENDIAN)
    var sumSquares = 0.0
    repeat(sampleCount) {
      val sample = bb.short.toDouble() / 32768.0
      sumSquares += sample * sample
    }
    return min(1.0, sqrt(sumSquares / sampleCount) * 2.5).toFloat()
  }

  private fun emitMeter(force: Boolean) {
    val now = SystemClock.elapsedRealtime()
    if (!force && now - lastMeterEmitMs < METER_EMIT_INTERVAL_MS) return
    lastMeterEmitMs = now
    sendEvent(
      "onMeter",
      mapOf(
        "inputLevel" to lastInputLevel.toDouble(),
        "outputLevel" to lastOutputLevel.toDouble()
      )
    )
  }

  private inline fun ignoreAudioError(block: () -> Unit) {
    try {
      block()
    } catch (_: IllegalStateException) {
      // Expected when native audio handle is already stopped or released.
    } catch (_: IllegalArgumentException) {
      // Expected if device rejects unsupported audio parameters.
    } catch (_: SecurityException) {
      // Expected if microphone permission was revoked mid-call.
    }
  }
}
