import { beforeEach, describe, expect, it, vi } from "vite-plus/test";
import {
  VoiceInputController,
  type PreparedVoiceTranscription,
} from "@t3tools/client-runtime/voice-input";
import { resetVoiceInputGlobalsForTests } from "../../../../packages/client-runtime/src/voice-input/controller";

const expoAudioMock = vi.hoisted(() => ({
  AudioModule: {
    setAudioSessionOwner: vi.fn(),
  },
  setAudioModeAsync: vi.fn(async () => {}),
  setIsAudioActiveAsync: vi.fn(async () => {}),
}));

vi.mock("expo-audio", () => expoAudioMock);

import {
  acquireAudioSession,
  activateAudioSession,
  createAudioRecordingSession,
  isAudioSessionOwner,
  isNativeDuplexAudioActive,
  releaseAudioSession,
  subscribeAudioSessionOwner,
} from "./audioSession";

describe("audioSession nativeDuplex mode", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("claims ownership without calling expo-audio mode APIs and refuses displacement by recording or playback", async () => {
    const duplexCancelled = vi.fn();
    const ownerEvents = vi.fn();
    const unsubscribe = subscribeAudioSessionOwner(ownerEvents);

    const duplex = acquireAudioSession("nativeDuplex", duplexCancelled);
    expect(isAudioSessionOwner(duplex)).toBe(true);
    expect(isNativeDuplexAudioActive()).toBe(true);
    expect(ownerEvents).toHaveBeenCalledTimes(1);

    const activated = await activateAudioSession(duplex);
    expect(activated).toBe(true);
    expect(expoAudioMock.setAudioModeAsync).not.toHaveBeenCalled();
    expect(expoAudioMock.setIsAudioActiveAsync).not.toHaveBeenCalled();

    // Dictation (recording) cannot silently displace an active nativeDuplex call.
    const recording = acquireAudioSession("recording");
    expect(isAudioSessionOwner(recording)).toBe(false);
    expect(isAudioSessionOwner(duplex)).toBe(true);
    expect(duplexCancelled).not.toHaveBeenCalled();
    expect(await activateAudioSession(recording)).toBe(false);
    expect(expoAudioMock.setAudioModeAsync).not.toHaveBeenCalled();

    // Read-aloud (playback) cannot displace an active nativeDuplex call.
    const playback = acquireAudioSession("playback");
    expect(isAudioSessionOwner(playback)).toBe(false);
    expect(isAudioSessionOwner(duplex)).toBe(true);
    expect(await activateAudioSession(playback)).toBe(false);

    // Releasing nativeDuplex does not clobber expo-audio mode, and allows subsequent handoff.
    await releaseAudioSession(duplex);
    expect(isNativeDuplexAudioActive()).toBe(false);
    expect(expoAudioMock.setAudioModeAsync).not.toHaveBeenCalled();
    expect(expoAudioMock.setIsAudioActiveAsync).not.toHaveBeenCalled();

    const nextRecording = acquireAudioSession("recording");
    expect(isAudioSessionOwner(nextRecording)).toBe(true);
    expect(await activateAudioSession(nextRecording)).toBe(true);
    expect(expoAudioMock.setAudioModeAsync).toHaveBeenCalledWith(
      expect.objectContaining({ allowsRecording: true }),
    );
    await releaseAudioSession(nextRecording);
    unsubscribe();
  });

  it("preempts existing playback and recording sessions when nativeDuplex starts", async () => {
    const playbackCancelled = vi.fn();
    const playback = acquireAudioSession("playback", playbackCancelled);
    expect(isAudioSessionOwner(playback)).toBe(true);

    const duplex1 = acquireAudioSession("nativeDuplex");
    expect(playbackCancelled).toHaveBeenCalledTimes(1);
    expect(isAudioSessionOwner(playback)).toBe(false);
    expect(isAudioSessionOwner(duplex1)).toBe(true);
    await releaseAudioSession(duplex1);

    // Active recording (dictation) is cleanly cancelled when nativeDuplex starts.
    const recordingCancelled = vi.fn();
    const recording = acquireAudioSession("recording", recordingCancelled);
    expect(isAudioSessionOwner(recording)).toBe(true);

    const duplex2 = acquireAudioSession("nativeDuplex");
    expect(recordingCancelled).toHaveBeenCalledTimes(1);
    expect(isAudioSessionOwner(recording)).toBe(false);
    expect(isAudioSessionOwner(duplex2)).toBe(true);

    await releaseAudioSession(duplex2);
  });

  it("awaits an active recording owner's async preemption stop before nativeDuplex activates", async () => {
    let finishRecorderStop!: () => void;
    const stopPromise = new Promise<void>((resolve) => {
      finishRecorderStop = resolve;
    });
    const order: string[] = [];

    const recording = acquireAudioSession("recording", () => {
      order.push("dictation_cancel_started");
      return stopPromise.then(() => {
        order.push("dictation_recorder_stopped");
      });
    });
    expect(isAudioSessionOwner(recording)).toBe(true);

    const duplex = acquireAudioSession("nativeDuplex");
    let activated = false;
    const activatePromise = activateAudioSession(duplex).then((ok) => {
      activated = ok;
      order.push("duplex_activated");
      return ok;
    });

    await Promise.resolve();
    await Promise.resolve();
    expect(activated).toBe(false);
    expect(order).toEqual(["dictation_cancel_started"]);

    finishRecorderStop();
    expect(await activatePromise).toBe(true);
    expect(order).toEqual([
      "dictation_cancel_started",
      "dictation_recorder_stopped",
      "duplex_activated",
    ]);

    await releaseAudioSession(duplex);
  });

  it("completes dictation takeover after recording starts with delayed recorder.stop without deadlocking", async () => {
    resetVoiceInputGlobalsForTests();
    let finishRecorderStop!: () => void;
    const stopGate = new Promise<void>((resolve) => {
      finishRecorderStop = resolve;
    });
    const order: string[] = [];

    const recorder = {
      uri: "file:///dictation.m4a",
      prepareToRecordAsync: vi.fn(async () => {}),
      record: vi.fn(),
      stop: vi.fn(async () => {
        order.push("recorder_stop_started");
        await stopGate;
        order.push("recorder_stop_finished");
      }),
    };

    let controller!: VoiceInputController;
    const recordingSession = createAudioRecordingSession(() => {
      order.push("dictation_cancelled");
      controller.cancel();
    });
    controller = new VoiceInputController({
      recorder,
      getTranscriber: () => ({
        prepare: async (): Promise<PreparedVoiceTranscription> => ({
          locale: "en-US",
          transcribe: async () => "hello",
        }),
      }),
      requestPermission: async () => ({ granted: true, canAskAgain: true }),
      configureRecording: () =>
        recordingSession.configure(async () => ({ allowBluetoothRecording: false })),
      releaseRecording: () => recordingSession.release(),
      deleteRecording: vi.fn(),
      readDraft: () => ({ ownerKey: "draft-1", text: "", selection: { start: 0, end: 0 } }),
      commitDraft: vi.fn(),
      onStateChange: vi.fn(),
    });

    await controller.start();
    expect(controller.currentState.phase).toBe("recording");
    expect(recorder.record).toHaveBeenCalledTimes(1);

    const duplex = acquireAudioSession("nativeDuplex");
    let duplexActivated = false;
    const activatePromise = activateAudioSession(duplex).then((ok) => {
      duplexActivated = ok;
      order.push("duplex_activated");
      return ok;
    });

    await vi.waitFor(() => expect(recorder.stop).toHaveBeenCalledTimes(1));
    await Promise.resolve();
    await Promise.resolve();
    expect(duplexActivated).toBe(false);
    expect(order).toEqual(["dictation_cancelled", "recorder_stop_started"]);

    finishRecorderStop();
    expect(await activatePromise).toBe(true);
    expect(order).toEqual([
      "dictation_cancelled",
      "recorder_stop_started",
      "recorder_stop_finished",
      "duplex_activated",
    ]);
    expect(controller.currentState.phase).toBe("idle");

    await releaseAudioSession(duplex);

    // Subsequent audio activation must succeed (queue not deadlocked or poisoned).
    const nextPlayback = acquireAudioSession("playback");
    expect(await activateAudioSession(nextPlayback)).toBe(true);
    await releaseAudioSession(nextPlayback);
  });

  it("completes dictation takeover while recording configuration is pending without starting the recorder or deadlocking", async () => {
    resetVoiceInputGlobalsForTests();
    let finishPreferences!: () => void;
    const preferencesGate = new Promise<void>((resolve) => {
      finishPreferences = resolve;
    });
    let preferencesEntered!: () => void;
    const preferencesEnteredPromise = new Promise<void>((resolve) => {
      preferencesEntered = resolve;
    });

    const recorder = {
      uri: "file:///dictation.m4a",
      prepareToRecordAsync: vi.fn(async () => {}),
      record: vi.fn(),
      stop: vi.fn(async () => {}),
    };

    let controller!: VoiceInputController;
    const recordingSession = createAudioRecordingSession(() => {
      controller.cancel();
    });
    controller = new VoiceInputController({
      recorder,
      getTranscriber: () => ({
        prepare: async (): Promise<PreparedVoiceTranscription> => ({
          locale: "en-US",
          transcribe: async () => "hello",
        }),
      }),
      requestPermission: async () => ({ granted: true, canAskAgain: true }),
      configureRecording: () =>
        recordingSession.configure(async () => {
          preferencesEntered();
          await preferencesGate;
          return { allowBluetoothRecording: false };
        }),
      releaseRecording: () => recordingSession.release(),
      deleteRecording: vi.fn(),
      readDraft: () => ({ ownerKey: "draft-2", text: "", selection: { start: 0, end: 0 } }),
      commitDraft: vi.fn(),
      onStateChange: vi.fn(),
    });

    const startPromise = controller.start();
    await preferencesEnteredPromise;
    expect(controller.currentState.phase).toBe("preparing");

    // Preempt while configureRecording is still pending.
    const duplex = acquireAudioSession("nativeDuplex");
    expect(await activateAudioSession(duplex)).toBe(true);
    expect(controller.currentState.phase).toBe("idle");

    // Unblock pending configuration; recorder must never prepare or start.
    finishPreferences();
    await startPromise;
    expect(recorder.prepareToRecordAsync).not.toHaveBeenCalled();
    expect(recorder.record).not.toHaveBeenCalled();
    expect(controller.currentState.phase).toBe("idle");

    await releaseAudioSession(duplex);

    // Subsequent audio activation must succeed.
    const nextPlayback = acquireAudioSession("playback");
    expect(await activateAudioSession(nextPlayback)).toBe(true);
    await releaseAudioSession(nextPlayback);
  });

  it("completes dictation takeover while activateAudioSession is in flight without deadlocking", async () => {
    resetVoiceInputGlobalsForTests();
    let finishSetAudioMode!: () => void;
    const setModeGate = new Promise<void>((resolve) => {
      finishSetAudioMode = resolve;
    });
    let setModeEntered!: () => void;
    const setModeEnteredPromise = new Promise<void>((resolve) => {
      setModeEntered = resolve;
    });
    expoAudioMock.setAudioModeAsync.mockImplementationOnce(async () => {
      setModeEntered();
      await setModeGate;
    });

    const recorder = {
      uri: "file:///dictation.m4a",
      prepareToRecordAsync: vi.fn(async () => {}),
      record: vi.fn(),
      stop: vi.fn(async () => {}),
    };

    let controller!: VoiceInputController;
    const recordingSession = createAudioRecordingSession(() => {
      controller.cancel();
    });
    controller = new VoiceInputController({
      recorder,
      getTranscriber: () => ({
        prepare: async (): Promise<PreparedVoiceTranscription> => ({
          locale: "en-US",
          transcribe: async () => "hello",
        }),
      }),
      requestPermission: async () => ({ granted: true, canAskAgain: true }),
      configureRecording: () =>
        recordingSession.configure(async () => ({ allowBluetoothRecording: false })),
      releaseRecording: () => recordingSession.release(),
      deleteRecording: vi.fn(),
      readDraft: () => ({ ownerKey: "draft-3", text: "", selection: { start: 0, end: 0 } }),
      commitDraft: vi.fn(),
      onStateChange: vi.fn(),
    });

    const startPromise = controller.start();
    await setModeEnteredPromise;
    expect(controller.currentState.phase).toBe("preparing");

    const duplex = acquireAudioSession("nativeDuplex");
    const duplexActivatePromise = activateAudioSession(duplex);

    finishSetAudioMode();
    expect(await duplexActivatePromise).toBe(true);
    await startPromise;
    expect(recorder.prepareToRecordAsync).not.toHaveBeenCalled();
    expect(recorder.record).not.toHaveBeenCalled();
    expect(controller.currentState.phase).toBe("idle");

    await releaseAudioSession(duplex);

    const nextPlayback = acquireAudioSession("playback");
    expect(await activateAudioSession(nextPlayback)).toBe(true);
    await releaseAudioSession(nextPlayback);
  });
});
