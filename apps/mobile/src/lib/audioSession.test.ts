import { beforeEach, describe, expect, it, vi } from "vite-plus/test";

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
});
