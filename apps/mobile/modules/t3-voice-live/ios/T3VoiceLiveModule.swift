import AVFoundation
import ExpoModulesCore
import Foundation

private let defaultInputSampleRate: Double = 16_000
private let defaultOutputSampleRate: Double = 24_000
private let minPlaybackRate: Float = 0.75
private let maxPlaybackRate: Float = 2.0
private let meterEmitIntervalSeconds: TimeInterval = 0.05

public final class T3VoiceLiveModule: Module {
  private let engineQueue = DispatchQueue(label: "com.t3tools.voicelive.engine")
  private var engine: AVAudioEngine?
  private var playerNode: AVAudioPlayerNode?
  private var timePitch: AVAudioUnitTimePitch?
  private var playbackFormat: AVAudioFormat?
  private var inputConverter: AVAudioConverter?
  private var inputTargetFormat: AVAudioFormat?
  private var isRunning = false
  private var isMuted = false
  private var currentPlaybackRate: Float = 1.0
  private var lastInputLevel: Float = 0.0
  private var lastOutputLevel: Float = 0.0
  private var lastMeterEmitTime: TimeInterval = 0
  private var routeObserver: NSObjectProtocol?
  private var interruptionObserver: NSObjectProtocol?

  public func definition() -> ModuleDefinition {
    Name("T3VoiceLive")

    Events(
      "onAudioChunk",
      "onMeter",
      "onRouteChange",
      "onInterruption",
      "onError"
    )

    AsyncFunction("start") { (options: [String: Any]?) throws -> [String: Any] in
      let inputSampleRate = (options?["inputSampleRate"] as? Double) ?? defaultInputSampleRate
      let outputSampleRate = (options?["outputSampleRate"] as? Double) ?? defaultOutputSampleRate
      let requestedRate = Float((options?["playbackRate"] as? Double) ?? 1.0)
      let muted = (options?["muted"] as? Bool) ?? false

      return try self.engineQueue.sync {
        try self.startEngineLocked(
          inputSampleRate: inputSampleRate,
          outputSampleRate: outputSampleRate,
          playbackRate: requestedRate,
          muted: muted
        )
      }
    }

    AsyncFunction("stop") { () -> Void in
      self.engineQueue.sync {
        self.stopEngineLocked()
      }
    }

    Function("enqueuePlayback") { (pcmBase64: String) in
      guard let data = Data(base64Encoded: pcmBase64), data.count >= 2 else {
        return
      }
      self.engineQueue.async {
        self.enqueuePlaybackLocked(pcm16Data: data)
      }
    }

    Function("flushPlayback") {
      self.engineQueue.async {
        self.flushPlaybackLocked()
      }
    }

    Function("setPlaybackRate") { (rate: Double) in
      let clamped = self.clampRate(Float(rate))
      self.engineQueue.async {
        self.currentPlaybackRate = clamped
        self.timePitch?.rate = clamped
      }
    }

    Function("setMuted") { (muted: Bool) in
      self.engineQueue.async {
        self.isMuted = muted
        if muted {
          self.lastInputLevel = 0.0
          self.emitMeterLocked(force: true)
        }
      }
    }

    OnDestroy {
      self.engineQueue.sync {
        self.stopEngineLocked()
      }
    }
  }

  private func clampRate(_ rate: Float) -> Float {
    guard rate.isFinite else { return 1.0 }
    return min(maxPlaybackRate, max(minPlaybackRate, rate))
  }

  private func startEngineLocked(
    inputSampleRate: Double,
    outputSampleRate: Double,
    playbackRate: Float,
    muted: Bool
  ) throws -> [String: Any] {
    if isRunning {
      stopEngineLocked()
    }

    isMuted = muted
    currentPlaybackRate = clampRate(playbackRate)
    lastInputLevel = 0.0
    lastOutputLevel = 0.0
    lastMeterEmitTime = 0

    let session = AVAudioSession.sharedInstance()
    // 0x4 is allowBluetooth / allowBluetoothHFP across iOS 18+ SDKs without deprecation warnings.
    let bluetoothOption = AVAudioSession.CategoryOptions(rawValue: 0x4)
    try session.setCategory(
      .playAndRecord,
      mode: .voiceChat,
      options: [.defaultToSpeaker, bluetoothOption]
    )
    try? session.setPreferredIOBufferDuration(0.02)
    try session.setActive(true, options: [])

    let audioEngine = AVAudioEngine()
    let player = AVAudioPlayerNode()
    let pitchUnit = AVAudioUnitTimePitch()
    pitchUnit.pitch = 0.0
    pitchUnit.rate = currentPlaybackRate

    guard let outFormat = AVAudioFormat(
      commonFormat: .pcmFormatFloat32,
      sampleRate: outputSampleRate,
      channels: 1,
      interleaved: false
    ) else {
      throw NSError(
        domain: "T3VoiceLive",
        code: -1,
        userInfo: [NSLocalizedDescriptionKey: "Failed to create playback audio format."]
      )
    }

    audioEngine.attach(player)
    audioEngine.attach(pitchUnit)
    audioEngine.connect(player, to: pitchUnit, format: outFormat)
    audioEngine.connect(pitchUnit, to: audioEngine.mainMixerNode, format: outFormat)

    var aecEnabled = false
    let inputNode = audioEngine.inputNode
    do {
      try inputNode.setVoiceProcessingEnabled(true)
      aecEnabled = true
    } catch {
      // iOS Simulator or devices without a hardware mic route may reject VPIO; continue safely.
      aecEnabled = false
    }

    let hwFormat = inputNode.outputFormat(forBus: 0)
    let targetFormat = AVAudioFormat(
      commonFormat: .pcmFormatInt16,
      sampleRate: inputSampleRate,
      channels: 1,
      interleaved: true
    )

    if hwFormat.sampleRate > 0, hwFormat.channelCount > 0, let targetFormat {
      let converter = AVAudioConverter(from: hwFormat, to: targetFormat)
      inputConverter = converter
      inputTargetFormat = targetFormat

      let tapFrames = AVAudioFrameCount(max(256, Int(hwFormat.sampleRate * 0.02)))
      inputNode.installTap(onBus: 0, bufferSize: tapFrames, format: hwFormat) { [weak self] buffer, _ in
        self?.handleInputBuffer(buffer)
      }
    }

    audioEngine.prepare()
    try audioEngine.start()
    player.play()

    engine = audioEngine
    playerNode = player
    timePitch = pitchUnit
    playbackFormat = outFormat
    isRunning = true

    registerNotificationsLocked()

    return [
      "aecEnabled": aecEnabled,
      "inputSampleRate": Int(inputSampleRate),
      "outputSampleRate": Int(outputSampleRate),
    ]
  }

  private func stopEngineLocked() {
    unregisterNotificationsLocked()
    isRunning = false

    if let audioEngine = engine {
      audioEngine.inputNode.removeTap(onBus: 0)
      playerNode?.stop()
      audioEngine.stop()
      audioEngine.reset()
    }

    engine = nil
    playerNode = nil
    timePitch = nil
    playbackFormat = nil
    inputConverter = nil
    inputTargetFormat = nil
    lastInputLevel = 0.0
    lastOutputLevel = 0.0

    try? AVAudioSession.sharedInstance().setActive(false, options: .notifyOthersOnDeactivation)
  }

  private func handleInputBuffer(_ buffer: AVAudioPCMBuffer) {
    engineQueue.async { [weak self] in
      guard let self, self.isRunning else { return }
      if self.isMuted {
        self.lastInputLevel = 0.0
        self.emitMeterLocked(force: false)
        return
      }
      guard let converter = self.inputConverter, let targetFormat = self.inputTargetFormat else {
        return
      }

      let ratio = targetFormat.sampleRate / max(1.0, buffer.format.sampleRate)
      let estimatedFrames = AVAudioFrameCount(ceil(Double(buffer.frameLength) * ratio)) + 16
      guard let outputBuffer = AVAudioPCMBuffer(
        pcmFormat: targetFormat,
        frameCapacity: max(1, estimatedFrames)
      ) else {
        return
      }

      var provided = false
      var convertError: NSError?
      let status = converter.convert(to: outputBuffer, error: &convertError) { _, outStatus in
        if provided {
          outStatus.pointee = .noDataNow
          return nil
        }
        provided = true
        outStatus.pointee = .haveData
        return buffer
      }

      guard status != .error, convertError == nil, outputBuffer.frameLength > 0,
            let channelData = outputBuffer.int16ChannelData else {
        return
      }

      let sampleCount = Int(outputBuffer.frameLength)
      let samples = channelData[0]
      let rms = self.computeInt16Rms(samples: samples, count: sampleCount)
      self.lastInputLevel = rms

      let byteCount = sampleCount * MemoryLayout<Int16>.size
      let data = Data(bytes: samples, count: byteCount)
      self.sendEvent("onAudioChunk", [
        "pcmBase64": data.base64EncodedString(),
        "rms": Double(rms),
      ])
      self.emitMeterLocked(force: false)
    }
  }

  private func enqueuePlaybackLocked(pcm16Data: Data) {
    guard isRunning, let player = playerNode, let format = playbackFormat else { return }
    let sampleCount = pcm16Data.count / MemoryLayout<Int16>.size
    guard sampleCount > 0,
          let pcmBuffer = AVAudioPCMBuffer(
            pcmFormat: format,
            frameCapacity: AVAudioFrameCount(sampleCount)
          ),
          let floatChannel = pcmBuffer.floatChannelData?[0] else {
      return
    }

    pcmBuffer.frameLength = AVAudioFrameCount(sampleCount)
    var sumSquares: Double = 0
    pcm16Data.withUnsafeBytes { rawBuffer in
      let int16Ptr = rawBuffer.bindMemory(to: Int16.self)
      for i in 0..<sampleCount {
        let normalized = Float(Int16(littleEndian: int16Ptr[i])) / 32768.0
        floatChannel[i] = normalized
        sumSquares += Double(normalized * normalized)
      }
    }

    let rms = Float(min(1.0, sqrt(sumSquares / Double(sampleCount)) * 2.5))
    lastOutputLevel = rms
    emitMeterLocked(force: false)

    if !player.isPlaying, let audioEngine = engine, audioEngine.isRunning {
      player.play()
    }
    player.scheduleBuffer(pcmBuffer) { [weak self] in
      self?.engineQueue.async {
        guard let self, self.isRunning else { return }
        self.lastOutputLevel = max(0.0, self.lastOutputLevel * 0.6)
        self.emitMeterLocked(force: false)
      }
    }
  }

  private func flushPlaybackLocked() {
    guard isRunning, let player = playerNode else { return }
    player.stop()
    player.reset()
    if let audioEngine = engine, audioEngine.isRunning {
      player.play()
    }
    lastOutputLevel = 0.0
    emitMeterLocked(force: true)
  }

  private func computeInt16Rms(samples: UnsafePointer<Int16>, count: Int) -> Float {
    guard count > 0 else { return 0 }
    var sumSquares: Double = 0
    for i in 0..<count {
      let normalized = Double(samples[i]) / 32768.0
      sumSquares += normalized * normalized
    }
    return Float(min(1.0, sqrt(sumSquares / Double(count)) * 2.5))
  }

  private func emitMeterLocked(force: Bool) {
    let now = ProcessInfo.processInfo.systemUptime
    if !force && now - lastMeterEmitTime < meterEmitIntervalSeconds {
      return
    }
    lastMeterEmitTime = now
    sendEvent("onMeter", [
      "inputLevel": Double(lastInputLevel),
      "outputLevel": Double(lastOutputLevel),
    ])
  }

  private func registerNotificationsLocked() {
    unregisterNotificationsLocked()
    let center = NotificationCenter.default

    routeObserver = center.addObserver(
      forName: AVAudioSession.routeChangeNotification,
      object: AVAudioSession.sharedInstance(),
      queue: nil
    ) { [weak self] notification in
      guard let self else { return }
      let rawReason = (notification.userInfo?[AVAudioSessionRouteChangeReasonKey] as? UInt) ?? 0
      let reason = AVAudioSession.RouteChangeReason(rawValue: rawReason) ?? .unknown
      self.engineQueue.async {
        guard self.isRunning else { return }
        self.sendEvent("onRouteChange", ["reason": self.routeChangeReasonName(reason)])
        if let audioEngine = self.engine, !audioEngine.isRunning {
          do {
            try audioEngine.start()
            self.playerNode?.play()
          } catch {
            self.sendEvent("onError", [
              "code": "route_recovery_failed",
              "message": error.localizedDescription,
            ])
          }
        }
      }
    }

    interruptionObserver = center.addObserver(
      forName: AVAudioSession.interruptionNotification,
      object: AVAudioSession.sharedInstance(),
      queue: nil
    ) { [weak self] notification in
      guard let self else { return }
      let rawType = (notification.userInfo?[AVAudioSessionInterruptionTypeKey] as? UInt) ?? 0
      let type = AVAudioSession.InterruptionType(rawValue: rawType)
      let rawOptions = (notification.userInfo?[AVAudioSessionInterruptionOptionKey] as? UInt) ?? 0
      let options = AVAudioSession.InterruptionOptions(rawValue: rawOptions)

      self.engineQueue.async {
        guard self.isRunning else { return }
        switch type {
        case .began:
          self.playerNode?.pause()
          self.sendEvent("onInterruption", [
            "kind": "began",
            "shouldResume": false,
          ])
        case .ended:
          let shouldResume = options.contains(.shouldResume)
          if shouldResume {
            do {
              try AVAudioSession.sharedInstance().setActive(true, options: [])
              if let audioEngine = self.engine, !audioEngine.isRunning {
                try audioEngine.start()
              }
              self.playerNode?.play()
            } catch {
              self.sendEvent("onError", [
                "code": "interruption_recovery_failed",
                "message": error.localizedDescription,
              ])
            }
          }
          self.sendEvent("onInterruption", [
            "kind": "ended",
            "shouldResume": shouldResume,
          ])
        default:
          break
        }
      }
    }
  }

  private func unregisterNotificationsLocked() {
    let center = NotificationCenter.default
    if let observer = routeObserver {
      center.removeObserver(observer)
      routeObserver = nil
    }
    if let observer = interruptionObserver {
      center.removeObserver(observer)
      interruptionObserver = nil
    }
  }

  private func routeChangeReasonName(_ reason: AVAudioSession.RouteChangeReason) -> String {
    switch reason {
    case .newDeviceAvailable: return "new_device_available"
    case .oldDeviceUnavailable: return "old_device_unavailable"
    case .categoryChange: return "category_change"
    case .override: return "override"
    case .wakeFromSleep: return "wake_from_sleep"
    case .noSuitableRouteForCategory: return "no_suitable_route"
    case .routeConfigurationChange: return "route_configuration_change"
    default: return "unknown"
    }
  }
}
