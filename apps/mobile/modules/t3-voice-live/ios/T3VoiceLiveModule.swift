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
  private let muteLock = NSLock()
  private var engine: AVAudioEngine?
  private var playerNode: AVAudioPlayerNode?
  private var timePitch: AVAudioUnitTimePitch?
  private var playbackFormat: AVAudioFormat?
  private var activeInputSampleRate: Double = defaultInputSampleRate
  private var isRunning = false
  private var hasInputTap = false
  private var mutedFlag = false
  private var currentPlaybackRate: Float = 1.0
  private var lastInputLevel: Float = 0.0
  private var lastOutputLevel: Float = 0.0
  private var lastMeterEmitTime: TimeInterval = 0
  private var routeObserver: NSObjectProtocol?
  private var interruptionObserver: NSObjectProtocol?
  private var configChangeObserver: NSObjectProtocol?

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
      self.setMutedAtomic(muted)
      self.engineQueue.async {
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

  private func getMutedAtomic() -> Bool {
    muteLock.lock()
    defer { muteLock.unlock() }
    return mutedFlag
  }

  private func setMutedAtomic(_ value: Bool) {
    muteLock.lock()
    mutedFlag = value
    muteLock.unlock()
  }

  private func clampRate(_ rate: Float) -> Float {
    guard rate.isFinite else { return 1.0 }
    return min(maxPlaybackRate, max(minPlaybackRate, rate))
  }

  internal enum InputValidationDecision: Equatable {
    case usable
    case skipOnSimulator
    case unavailableOnDevice
  }

  private static var isSimulatorEnvironment: Bool {
    #if targetEnvironment(simulator)
    return true
    #else
    return false
    #endif
  }

  internal static func isValidAudioFormat(sampleRate: Double, channelCount: UInt32) -> Bool {
    sampleRate.isFinite && sampleRate > 0 && channelCount > 0
  }

  internal static func evaluateHardwareInput(
    isSimulator: Bool,
    isInputAvailable: Bool,
    sessionSampleRate: Double,
    inputSampleRate: Double,
    inputChannelCount: UInt32
  ) -> InputValidationDecision {
    let usable =
      isInputAvailable &&
      sessionSampleRate.isFinite &&
      sessionSampleRate > 0 &&
      isValidAudioFormat(sampleRate: inputSampleRate, channelCount: inputChannelCount)
    if usable {
      return .usable
    }
    return isSimulator ? .skipOnSimulator : .unavailableOnDevice
  }

  internal static func evaluateInputTapFormats(
    isSimulator: Bool,
    isInputAvailable: Bool,
    sessionSampleRate: Double,
    inputSampleRate: Double,
    inputChannelCount: UInt32,
    outputSampleRate: Double,
    outputChannelCount: UInt32
  ) -> InputValidationDecision {
    let hardwareDecision = evaluateHardwareInput(
      isSimulator: isSimulator,
      isInputAvailable: isInputAvailable,
      sessionSampleRate: sessionSampleRate,
      inputSampleRate: inputSampleRate,
      inputChannelCount: inputChannelCount
    )
    guard hardwareDecision == .usable else {
      return hardwareDecision
    }
    if isValidAudioFormat(sampleRate: outputSampleRate, channelCount: outputChannelCount) {
      return .usable
    }
    return isSimulator ? .skipOnSimulator : .unavailableOnDevice
  }

  private func microphoneUnavailableError() -> NSError {
    NSError(
      domain: "T3VoiceLive",
      code: -2,
      userInfo: [NSLocalizedDescriptionKey: "Microphone input is unavailable on this device."]
    )
  }

  private func hasUsableHardwareInputLocked(audioEngine: AVAudioEngine) -> Bool {
    let session = AVAudioSession.sharedInstance()
    guard session.isInputAvailable, session.sampleRate.isFinite, session.sampleRate > 0 else {
      return false
    }
    let inputHwFormat = audioEngine.inputNode.inputFormat(forBus: 0)
    return Self.evaluateHardwareInput(
      isSimulator: Self.isSimulatorEnvironment,
      isInputAvailable: session.isInputAvailable,
      sessionSampleRate: session.sampleRate,
      inputSampleRate: inputHwFormat.sampleRate,
      inputChannelCount: inputHwFormat.channelCount
    ) == .usable
  }

  private func configureAudioSessionLocked() throws {
    let session = AVAudioSession.sharedInstance()
    // 0x4 is allowBluetooth / allowBluetoothHFP across iOS 18+ SDKs without deprecation warnings.
    let bluetoothOption = AVAudioSession.CategoryOptions(rawValue: 0x4)
    #if targetEnvironment(simulator)
    do {
      try session.setCategory(
        .playAndRecord,
        mode: .voiceChat,
        options: [.defaultToSpeaker, bluetoothOption]
      )
    } catch {
      // Headless Simulator hosts without an input device may reject .playAndRecord; fall back
      // to playback-only so active calls still play audio cleanly.
      try session.setCategory(.playback, mode: .default, options: [])
    }
    #else
    try session.setCategory(
      .playAndRecord,
      mode: .voiceChat,
      options: [.defaultToSpeaker, bluetoothOption]
    )
    #endif
    try? session.setPreferredIOBufferDuration(0.02)
    try session.setActive(true, options: [])
  }

  private func enableVoiceProcessingLocked(
    audioEngine: AVAudioEngine
  ) throws -> (enabled: Bool, error: String?) {
    #if targetEnvironment(simulator)
    // iOS Simulator does not provide hardware VPIO AEC and raises an uncaught ObjC NSException
    // inside setVoiceProcessingEnabled(true) when input hardware has 0 Hz / 0 channels.
    return (false, nil)
    #else
    guard hasUsableHardwareInputLocked(audioEngine: audioEngine) else {
      throw microphoneUnavailableError()
    }
    let inputNode = audioEngine.inputNode
    if !inputNode.isVoiceProcessingEnabled {
      do {
        try inputNode.setVoiceProcessingEnabled(true)
      } catch {
        return (false, error.localizedDescription)
      }
    }
    inputNode.isVoiceProcessingBypassed = false
    inputNode.isVoiceProcessingAGCEnabled = true
    return (inputNode.isVoiceProcessingEnabled, nil)
    #endif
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

    setMutedAtomic(muted)
    activeInputSampleRate = inputSampleRate
    currentPlaybackRate = clampRate(playbackRate)
    lastInputLevel = 0.0
    lastOutputLevel = 0.0
    lastMeterEmitTime = 0

    try configureAudioSessionLocked()

    guard let outFormat = AVAudioFormat(
      commonFormat: .pcmFormatFloat32,
      sampleRate: outputSampleRate,
      channels: 1,
      interleaved: false
    ) else {
      try? AVAudioSession.sharedInstance().setActive(false, options: .notifyOthersOnDeactivation)
      throw NSError(
        domain: "T3VoiceLive",
        code: -1,
        userInfo: [NSLocalizedDescriptionKey: "Failed to create playback audio format."]
      )
    }

    let audioEngine = AVAudioEngine()
    engine = audioEngine

    do {
      // Enable VPIO hardware AEC BEFORE touching mainMixerNode or attaching/connecting playback
      // nodes; otherwise AVAudioEngine initializes the default RemoteIO output unit first and
      // either fails VPIO activation or bypasses speaker echo reference routing.
      let vpio = try enableVoiceProcessingLocked(audioEngine: audioEngine)

      let player = AVAudioPlayerNode()
      let pitchUnit = AVAudioUnitTimePitch()
      pitchUnit.pitch = 0.0
      pitchUnit.rate = currentPlaybackRate

      audioEngine.attach(player)
      audioEngine.attach(pitchUnit)
      audioEngine.connect(player, to: pitchUnit, format: outFormat)
      audioEngine.connect(pitchUnit, to: audioEngine.mainMixerNode, format: outFormat)

      playerNode = player
      timePitch = pitchUnit
      playbackFormat = outFormat

      try installInputTapLocked(audioEngine: audioEngine, inputSampleRate: inputSampleRate)

      audioEngine.prepare()
      try audioEngine.start()
      player.play()
      isRunning = true

      registerNotificationsLocked(audioEngine: audioEngine)

      var result: [String: Any] = [
        "aecEnabled": vpio.enabled,
        "inputSampleRate": Int(inputSampleRate),
        "outputSampleRate": Int(outputSampleRate),
      ]
      if let aecError = vpio.error {
        result["aecError"] = aecError
        sendEvent("onError", [
          "code": "aec_unavailable",
          "message": "Hardware echo cancellation unavailable: \(aecError)",
        ])
      }
      return result
    } catch {
      stopEngineLocked()
      throw error
    }
  }

  private func installInputTapLocked(
    audioEngine: AVAudioEngine,
    inputSampleRate: Double
  ) throws {
    if hasInputTap {
      audioEngine.inputNode.removeTap(onBus: 0)
      hasInputTap = false
    }

    let session = AVAudioSession.sharedInstance()
    guard session.isInputAvailable, session.sampleRate.isFinite, session.sampleRate > 0 else {
      #if targetEnvironment(simulator)
      return
      #else
      throw microphoneUnavailableError()
      #endif
    }

    let inputNode = audioEngine.inputNode
    let inputHwFormat = inputNode.inputFormat(forBus: 0)
    let hwFormat = inputNode.outputFormat(forBus: 0)
    switch Self.evaluateInputTapFormats(
      isSimulator: Self.isSimulatorEnvironment,
      isInputAvailable: session.isInputAvailable,
      sessionSampleRate: session.sampleRate,
      inputSampleRate: inputHwFormat.sampleRate,
      inputChannelCount: inputHwFormat.channelCount,
      outputSampleRate: hwFormat.sampleRate,
      outputChannelCount: hwFormat.channelCount
    ) {
    case .usable:
      break
    case .skipOnSimulator:
      return
    case .unavailableOnDevice:
      throw microphoneUnavailableError()
    }

    guard let targetFormat = AVAudioFormat(
      commonFormat: .pcmFormatInt16,
      sampleRate: inputSampleRate,
      channels: 1,
      interleaved: true
    ), let converter = AVAudioConverter(from: hwFormat, to: targetFormat) else {
      throw NSError(
        domain: "T3VoiceLive",
        code: -3,
        userInfo: [NSLocalizedDescriptionKey: "Failed to configure microphone PCM16 converter."]
      )
    }

    let tapFrames = AVAudioFrameCount(max(256, Int(hwFormat.sampleRate * 0.02)))
    // Convert synchronously inside the tap closure because AVAudioEngine reuses `buffer`
    // immediately after the tap closure returns. Only owned Data/Float values cross queues.
    inputNode.installTap(onBus: 0, bufferSize: tapFrames, format: hwFormat) { [weak self] buffer, _ in
      guard let self else { return }
      if self.getMutedAtomic() {
        self.engineQueue.async { [weak self] in
          guard let self, self.isRunning else { return }
          self.lastInputLevel = 0.0
          self.emitMeterLocked(force: false)
        }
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
      let byteCount = sampleCount * MemoryLayout<Int16>.size
      let pcmData = Data(bytes: samples, count: byteCount)

      self.engineQueue.async { [weak self] in
        guard let self, self.isRunning else { return }
        if self.getMutedAtomic() {
          self.lastInputLevel = 0.0
          self.emitMeterLocked(force: false)
          return
        }
        self.lastInputLevel = rms
        self.sendEvent("onAudioChunk", [
          "pcmBase64": pcmData.base64EncodedString(),
          "rms": Double(rms),
        ])
        self.emitMeterLocked(force: false)
      }
    }
    hasInputTap = true
  }

  private func reconfigureCaptureAndRestartLocked() {
    guard isRunning, let audioEngine = engine else { return }
    do {
      try configureAudioSessionLocked()
      #if !targetEnvironment(simulator)
      guard hasUsableHardwareInputLocked(audioEngine: audioEngine) else {
        throw microphoneUnavailableError()
      }
      let inputNode = audioEngine.inputNode
      if !inputNode.isVoiceProcessingEnabled {
        if hasInputTap {
          inputNode.removeTap(onBus: 0)
          hasInputTap = false
        }
        if audioEngine.isRunning {
          audioEngine.stop()
        }
        let vpio = try enableVoiceProcessingLocked(audioEngine: audioEngine)
        if vpio.enabled, let player = playerNode, let pitchUnit = timePitch,
           let outFormat = playbackFormat {
          audioEngine.connect(player, to: pitchUnit, format: outFormat)
          audioEngine.connect(pitchUnit, to: audioEngine.mainMixerNode, format: outFormat)
        }
        if let aecError = vpio.error {
          sendEvent("onError", [
            "code": "aec_unavailable",
            "message": "Hardware echo cancellation unavailable after audio route change: \(aecError)",
          ])
        }
      } else {
        inputNode.isVoiceProcessingBypassed = false
        inputNode.isVoiceProcessingAGCEnabled = true
      }
      #endif
      try installInputTapLocked(audioEngine: audioEngine, inputSampleRate: activeInputSampleRate)
      audioEngine.prepare()
      if !audioEngine.isRunning {
        try audioEngine.start()
      }
      playerNode?.play()
    } catch {
      stopEngineLocked()
      sendEvent("onError", [
        "code": "route_recovery_failed",
        "message": error.localizedDescription,
      ])
    }
  }

  private func stopEngineLocked() {
    unregisterNotificationsLocked()
    isRunning = false

    if let audioEngine = engine {
      if hasInputTap {
        audioEngine.inputNode.removeTap(onBus: 0)
        hasInputTap = false
      }
      playerNode?.stop()
      audioEngine.stop()
      audioEngine.reset()
    }
    hasInputTap = false

    engine = nil
    playerNode = nil
    timePitch = nil
    playbackFormat = nil
    lastInputLevel = 0.0
    lastOutputLevel = 0.0

    try? AVAudioSession.sharedInstance().setActive(false, options: .notifyOthersOnDeactivation)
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

  private func registerNotificationsLocked(audioEngine: AVAudioEngine) {
    unregisterNotificationsLocked()
    let center = NotificationCenter.default

    configChangeObserver = center.addObserver(
      forName: .AVAudioEngineConfigurationChange,
      object: audioEngine,
      queue: nil
    ) { [weak self] _ in
      guard let self else { return }
      self.engineQueue.async {
        self.reconfigureCaptureAndRestartLocked()
      }
    }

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
        if reason == .newDeviceAvailable || reason == .oldDeviceUnavailable ||
          reason == .routeConfigurationChange || !(self.engine?.isRunning ?? false) {
          self.reconfigureCaptureAndRestartLocked()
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
            self.reconfigureCaptureAndRestartLocked()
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
    if let observer = configChangeObserver {
      center.removeObserver(observer)
      configChangeObserver = nil
    }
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
