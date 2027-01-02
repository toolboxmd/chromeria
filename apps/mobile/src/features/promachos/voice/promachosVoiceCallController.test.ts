import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  PromachosStartVoiceCallInput,
  PromachosStartVoiceCallResult,
  PromachosVoiceCallId,
} from "@t3tools/contracts/promachosVoice";
import { describe, expect, it, vi } from "vite-plus/test";

import type {
  T3VoiceLiveEventMap,
  T3VoiceLiveNativeModule,
} from "../../../../modules/t3-voice-live/src";
import { base64ToUint8Array, uint8ArrayToBase64 } from "./pcmBase64";
import {
  PromachosVoiceCallController,
  type PromachosVoiceAudioSessionHandle,
  type PromachosVoiceSocketLike,
} from "./promachosVoiceCallController";

const ENV_ID = "env-1" as EnvironmentId;
const THREAD_ID = "thread-1" as ThreadId;
const CALL_ID_1 = "call-1" as PromachosVoiceCallId;
const CALL_ID_2 = "call-2" as PromachosVoiceCallId;

function createFakeNativeModule() {
  const listeners = new Map<string, Set<(event: unknown) => void>>();
  const mod: T3VoiceLiveNativeModule & {
    emit<K extends keyof T3VoiceLiveEventMap>(
      name: K,
      payload: Parameters<T3VoiceLiveEventMap[K]>[0],
    ): void;
  } = {
    start: vi.fn(async () => ({
      aecEnabled: true,
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
    })),
    stop: vi.fn(async () => {}),
    enqueuePlayback: vi.fn(),
    flushPlayback: vi.fn(),
    setPlaybackRate: vi.fn(),
    setMuted: vi.fn(),
    addListener: vi.fn((eventName, listener) => {
      let set = listeners.get(eventName);
      if (!set) {
        set = new Set();
        listeners.set(eventName, set);
      }
      set.add(listener as (event: unknown) => void);
      return {
        remove: () => {
          set?.delete(listener as (event: unknown) => void);
        },
      };
    }),
    emit(name, payload) {
      for (const listener of listeners.get(name) ?? []) {
        listener(payload);
      }
    },
  };
  return mod;
}

function createFakeSocket(): PromachosVoiceSocketLike & {
  sent: Array<string | ArrayBuffer | Uint8Array>;
  open(): void;
  receiveJson(frame: unknown): void;
  receiveBinary(bytes: Uint8Array): void;
  triggerClose(code?: number, reason?: string): void;
} {
  let readyState = 0;
  const sent: Array<string | ArrayBuffer | Uint8Array> = [];
  const socket: PromachosVoiceSocketLike & {
    sent: Array<string | ArrayBuffer | Uint8Array>;
    open(): void;
    receiveJson(frame: unknown): void;
    receiveBinary(bytes: Uint8Array): void;
    triggerClose(code?: number, reason?: string): void;
  } = {
    get readyState() {
      return readyState;
    },
    binaryType: "arraybuffer",
    onopen: null,
    onmessage: null,
    onerror: null,
    onclose: null,
    sent,
    send(data) {
      sent.push(data);
    },
    close(code = 1000, reason = "") {
      readyState = 3;
      socket.onclose?.({ code, reason });
    },
    open() {
      readyState = 1;
      socket.onopen?.({});
    },
    receiveJson(frame) {
      socket.onmessage?.({ data: JSON.stringify(frame) });
    },
    receiveBinary(bytes) {
      socket.onmessage?.({
        data: bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength),
      });
    },
    triggerClose(code = 1006, reason = "") {
      readyState = 3;
      socket.onclose?.({ code, reason });
    },
  };
  return socket;
}

function makeStartResult(
  overrides: Partial<PromachosStartVoiceCallResult> = {},
): PromachosStartVoiceCallResult {
  return {
    callId: CALL_ID_1,
    threadId: THREAD_ID,
    wsPath: "/ws/promachos-voice",
    token: "tok-1",
    expiresAt: "2026-12-10T06:30:00.000Z",
    model: "gemini-4-live",
    voice: "Puck",
    speed: 1.0,
    language: "auto",
    inputSampleRate: 16_000,
    outputSampleRate: 24_000,
    ...overrides,
  };
}

function createHarness(overrides?: {
  requestMicrophonePermission?: () => Promise<boolean>;
  startVoiceCallRpc?: (
    environmentId: EnvironmentId,
    input: PromachosStartVoiceCallInput,
  ) => Promise<PromachosStartVoiceCallResult>;
}) {
  const order: string[] = [];
  const native = createFakeNativeModule();
  const sockets: Array<ReturnType<typeof createFakeSocket>> = [];
  const audioHandles: Array<
    PromachosVoiceAudioSessionHandle & {
      acquire: ReturnType<typeof vi.fn>;
      activate: ReturnType<typeof vi.fn>;
      release: ReturnType<typeof vi.fn>;
    }
  > = [];

  const declareBackgroundUse = vi.fn();
  const controller = new PromachosVoiceCallController({
    requestMicrophonePermission:
      overrides?.requestMicrophonePermission ??
      (async () => {
        order.push("mic_permission");
        return true;
      }),
    acquireNativeDuplexSession: () => {
      const handle = {
        acquire: vi.fn(() => {
          order.push("audio_acquire");
          return true;
        }),
        activate: vi.fn(async () => {
          order.push("audio_activate");
          return true;
        }),
        release: vi.fn(async () => {
          order.push("audio_release");
        }),
      };
      audioHandles.push(handle);
      return handle;
    },
    getNativeModule: () => native,
    startVoiceCallRpc:
      overrides?.startVoiceCallRpc ??
      (async (_envId, input) => {
        order.push("start_rpc");
        return makeStartResult({
          voice: input.voice ?? "Puck",
          speed: input.speed ?? 1.0,
          language: input.language ?? "auto",
        });
      }),
    resolveWsBaseUrl: () => "wss://host.example.test",
    declareBackgroundUse,
    createWebSocket: () => {
      const ws = createFakeSocket();
      sockets.push(ws);
      return ws;
    },
    now: () => 1_700_000_000_000,
  });

  return { controller, native, sockets, audioHandles, order, declareBackgroundUse };
}

describe("PromachosVoiceCallController", () => {
  it("acquires mic permission and nativeDuplex BEFORE startVoiceCall RPC, streams PCM, and flushes playback on barge_in", async () => {
    const { controller, native, sockets, order } = createHarness();

    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(order.slice(0, 4)).toEqual([
      "mic_permission",
      "audio_acquire",
      "audio_activate",
      "start_rpc",
    ]);

    const ws = sockets[0]!;
    ws.open();
    ws.receiveJson({
      type: "ready",
      callId: CALL_ID_1,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T06:20:00.000Z",
    });

    expect(controller.getSnapshot().phase).toBe("listening");
    expect(controller.getSnapshot().activeServerVoice).toBe("Puck");
    expect(controller.getSnapshot().activeServerLanguage).toBe("auto");

    // Native mic chunk -> binary WS frame
    const micBytes = new Uint8Array([1, 2, 3, 4]);
    native.emit("onAudioChunk", { pcmBase64: uint8ArrayToBase64(micBytes), rms: 0.4 });
    expect(ws.sent[0]).toEqual(micBytes);

    // Server binary audio -> native enqueuePlayback
    const serverBytes = new Uint8Array([10, 20, 30, 40]);
    ws.receiveBinary(serverBytes);
    expect(native.enqueuePlayback).toHaveBeenCalledWith(uint8ArrayToBase64(serverBytes));

    // Barge-in playback flush -> immediate native flushPlayback
    ws.receiveJson({ type: "playback_flush", reason: "barge_in" });
    expect(native.flushPlayback).toHaveBeenCalledTimes(1);

    await controller.endCall();
    expect(controller.getSnapshot().phase).toBe("idle");
    expect(controller.getSnapshot().activeServerVoice).toBeNull();
    expect(controller.getSnapshot().activeServerLanguage).toBeNull();
    expect(native.stop).toHaveBeenCalledTimes(1);
  });

  it("keeps the call's environment in background use until the call ends or fails", async () => {
    const { controller, sockets, declareBackgroundUse } = createHarness();
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(declareBackgroundUse.mock.calls).toEqual([[[ENV_ID]]]);
    await controller.endCall();
    expect(declareBackgroundUse.mock.calls).toEqual([[[ENV_ID]], [[]]]);

    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    sockets.at(-1)!.triggerClose(1006, "lost");
    await vi.waitFor(() => expect(controller.getSnapshot().phase).toBe("idle"));
    expect(declareBackgroundUse.mock.lastCall).toEqual([[]]);
  });

  it("handles FIFO overlapping settings without letting older settings_applied revert newer local speed", async () => {
    const { controller, native, sockets } = createHarness();
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const ws = sockets[0]!;
    ws.open();
    ws.receiveJson({
      type: "ready",
      callId: CALL_ID_1,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T06:20:00.000Z",
    });

    // User changes speed to 1.25 then quickly to 1.75 before first ack arrives.
    controller.updateSettings({ speed: 1.25 });
    controller.updateSettings({ speed: 1.75 });
    expect(controller.getSnapshot().speed).toBe(1.75);
    expect(native.setPlaybackRate).toHaveBeenLastCalledWith(1.75);

    // First settings_applied arrives with 1.25 -> must NOT revert speed to 1.25.
    ws.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.25,
      language: "auto",
      appliedImmediately: true,
    });
    expect(controller.getSnapshot().speed).toBe(1.75);
    expect(native.setPlaybackRate).toHaveBeenLastCalledWith(1.75);

    // Second settings_applied arrives with 1.75 -> stays 1.75.
    ws.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.75,
      language: "auto",
      appliedImmediately: true,
    });
    expect(controller.getSnapshot().speed).toBe(1.75);
  });

  it("preserves newer local speed selection even when startVoiceCall RPC resolves late", async () => {
    let resolveRpc!: (value: PromachosStartVoiceCallResult) => void;
    const rpcPromise = new Promise<PromachosStartVoiceCallResult>((resolve) => {
      resolveRpc = resolve;
    });
    const { controller, native } = createHarness({
      startVoiceCallRpc: () => rpcPromise,
    });

    const startPromise = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    // User changes speed to 1.5 while startVoiceCall RPC is still in flight.
    controller.updateSettings({ speed: 1.5 });
    expect(controller.getSnapshot().speed).toBe(1.5);

    // Late RPC resolves with old default speed 1.0 -> must keep 1.5!
    resolveRpc(makeStartResult({ speed: 1.0 }));
    await startPromise;

    expect(controller.getSnapshot().speed).toBe(1.5);
    expect(native.start).toHaveBeenCalledWith(expect.objectContaining({ playbackRate: 1.5 }));
  });

  it("cancels deferred voice/language on reselecting active server value and preserves overrides across pre-ready disconnects", async () => {
    const rpcInputs: PromachosStartVoiceCallInput[] = [];
    const { controller, sockets } = createHarness({
      startVoiceCallRpc: async (_envId, input) => {
        rpcInputs.push(input);
        return makeStartResult({
          callId: rpcInputs.length === 1 ? CALL_ID_1 : CALL_ID_2,
          voice: input.voice ?? "Puck",
          language: input.language ?? "auto",
        });
      },
    });

    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const ws1 = sockets[0]!;
    ws1.open();
    ws1.receiveJson({
      type: "ready",
      callId: CALL_ID_1,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T06:20:00.000Z",
    });

    // Request voice change -> deferred by server
    controller.updateSettings({ voice: "Kore" });
    ws1.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: false,
      note: "Applies on next call",
    });
    expect(controller.getSnapshot().voice).toBe("Kore");
    expect(controller.getSnapshot().nextCallOverrides).toEqual({ voice: "Kore" });
    expect(controller.getSnapshot().deferredSettingsNotice).toBe("Applies on next call");

    // Reselecting active server voice ("Puck") cancels nextCallOverrides and clears notice.
    controller.updateSettings({ voice: "Puck" });
    expect(controller.getSnapshot().voice).toBe("Puck");
    expect(controller.getSnapshot().nextCallOverrides).toEqual({});
    expect(controller.getSnapshot().deferredSettingsNotice).toBeNull();

    // Now queue a voice change and disconnect mid-queue -> preserved in nextCallOverrides!
    controller.updateSettings({ voice: "Fenrir" });
    ws1.triggerClose(1006, "dropped");
    await Promise.resolve();
    expect(controller.getSnapshot().nextCallOverrides).toEqual({ voice: "Fenrir" });

    // Redial disconnects BEFORE ready -> nextCallOverrides still preserved!
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(rpcInputs[1]?.voice).toBe("Fenrir");
    const ws2 = sockets[1]!;
    ws2.triggerClose(1006, "failed before ready");
    await Promise.resolve();
    expect(controller.getSnapshot().nextCallOverrides).toEqual({ voice: "Fenrir" });

    // Third call reaches ready with Fenrir -> nextCallOverrides cleared!
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const ws3 = sockets[2]!;
    ws3.open();
    ws3.receiveJson({
      type: "ready",
      callId: CALL_ID_2,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Fenrir",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T06:21:00.000Z",
    });
    expect(controller.getSnapshot().nextCallOverrides).toEqual({});
    expect(controller.getSnapshot().activeServerVoice).toBe("Fenrir");
  });

  it("isolates stale startVoiceCall RPC resolutions so they never tear down a replacement call", async () => {
    let resolveFirst!: (value: PromachosStartVoiceCallResult) => void;
    let callCount = 0;
    const { controller, audioHandles, sockets } = createHarness({
      startVoiceCallRpc: () => {
        callCount += 1;
        if (callCount === 1) {
          return new Promise<PromachosStartVoiceCallResult>((resolve) => {
            resolveFirst = resolve;
          });
        }
        return Promise.resolve(makeStartResult({ callId: CALL_ID_2 }));
      },
    });

    const firstStart = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    // User hangs up call 1 and starts call 2 before call 1's RPC returns.
    await controller.endCall();
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const ws2 = sockets[0]!;
    ws2.open();
    ws2.receiveJson({
      type: "ready",
      callId: CALL_ID_2,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T06:20:00.000Z",
    });

    // Now stale call 1 RPC resolves -> must NOT tear down call 2 or release the shared duplex lease!
    resolveFirst(makeStartResult({ callId: CALL_ID_1 }));
    await firstStart;

    expect(controller.getSnapshot().phase).toBe("listening");
    expect(controller.getSnapshot().callId).toBe(CALL_ID_2);
    expect(audioHandles[audioHandles.length - 1]!.release).not.toHaveBeenCalled();
  });

  it("surfaces busy, mic denial, and transcript_persistence_failed in a persistent dismissible error banner", async () => {
    const busyHarness = createHarness({
      startVoiceCallRpc: async () => {
        throw { code: "busy", detail: "Another voice call is already active." };
      },
    });
    await busyHarness.controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(busyHarness.controller.getSnapshot().errorBanner).toEqual({
      code: "busy",
      message: "Another voice call is already active.",
    });
    busyHarness.controller.dismissErrorBanner();
    expect(busyHarness.controller.getSnapshot().errorBanner).toBeNull();

    const activeHarness = createHarness();
    await activeHarness.controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const ws = activeHarness.sockets[0]!;
    ws.open();
    ws.receiveJson({
      type: "error",
      code: "transcript_persistence_failed",
      message: "Could not save voice transcript.",
      fatal: false,
    });
    expect(activeHarness.controller.getSnapshot().errorBanner).toEqual({
      code: "transcript_persistence_failed",
      message: "Could not save voice transcript.",
    });
  });

  it("releases only call A's audio handle when call A's deferred native stop resolves after call B starts", async () => {
    let resolveStopA!: () => void;
    let stopCalls = 0;
    const { controller, native, audioHandles, sockets } = createHarness();
    native.stop = vi.fn(() => {
      stopCalls += 1;
      if (stopCalls === 1) {
        return new Promise<void>((resolve) => {
          resolveStopA = resolve;
        });
      }
      return Promise.resolve();
    });

    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    sockets[0]!.open();

    // Begin hanging up call A (native.stop stays pending), then start call B immediately.
    const endA = controller.endCall();
    await Promise.resolve();
    const startB = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });

    // Resolve call A's deferred native stop.
    resolveStopA();
    await endA;
    await startB;

    // Controller holds a single ref-counted duplex lease across overlapping calls A -> B.
    expect(audioHandles).toHaveLength(1);
    expect(audioHandles[0]!.release).not.toHaveBeenCalled();
    expect(controller.getSnapshot().phase).toBe("connecting");
  });

  it("does not stop call B when a stale nativeModule.start() from call A resolves after call B starts", async () => {
    let resolveStartA!: (value: {
      aecEnabled: boolean;
      inputSampleRate: number;
      outputSampleRate: number;
    }) => void;
    let startCalls = 0;
    const { controller, native } = createHarness();
    native.start = vi.fn(() => {
      startCalls += 1;
      if (startCalls === 1) {
        return new Promise<{
          aecEnabled: boolean;
          inputSampleRate: number;
          outputSampleRate: number;
        }>((resolve) => {
          resolveStartA = resolve;
        });
      }
      return Promise.resolve({
        aecEnabled: true,
        inputSampleRate: 16_000,
        outputSampleRate: 24_000,
      });
    });

    const startA = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    await vi.waitFor(() => expect(native.start).toHaveBeenCalledTimes(1));

    // Hang up call A while its native.start is still pending, then start call B.
    const endA = controller.endCall();
    const startB = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });

    // Resolve A's stale native.start; B's serialized start runs next and must NOT be stopped.
    resolveStartA({ aecEnabled: true, inputSampleRate: 16_000, outputSampleRate: 24_000 });
    await startA;
    await endA;
    await startB;

    expect(controller.getSnapshot().phase).toBe("connecting");
    expect(native.start).toHaveBeenCalledTimes(2);
    // Only the stale A start (when activeNativeOwnerSeq was null) may be stopped, never B.
    expect(native.stop).toHaveBeenCalledTimes(1);
  });

  it("retires a superseded deferred voice override when a later voice change is applied immediately", async () => {
    const rpcInputs: PromachosStartVoiceCallInput[] = [];
    const { controller, sockets } = createHarness({
      startVoiceCallRpc: async (_envId, input) => {
        rpcInputs.push(input);
        return makeStartResult({
          callId: rpcInputs.length === 1 ? CALL_ID_1 : CALL_ID_2,
          voice: input.voice ?? "Puck",
          language: input.language ?? "auto",
        });
      },
    });

    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const ws1 = sockets[0]!;
    ws1.open();
    ws1.receiveJson({
      type: "ready",
      callId: CALL_ID_1,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T06:20:00.000Z",
    });

    // Request Kore -> deferred
    controller.updateSettings({ voice: "Kore" });
    ws1.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: false,
      note: "Applies on next call",
    });
    expect(controller.getSnapshot().nextCallOverrides).toEqual({ voice: "Kore" });

    // Request Fenrir -> applied immediately, must retire deferred Kore!
    controller.updateSettings({ voice: "Fenrir" });
    ws1.receiveJson({
      type: "settings_applied",
      voice: "Fenrir",
      speed: 1.0,
      language: "auto",
      appliedImmediately: true,
    });
    expect(controller.getSnapshot().activeServerVoice).toBe("Fenrir");
    expect(controller.getSnapshot().voice).toBe("Fenrir");
    expect(controller.getSnapshot().nextCallOverrides).toEqual({});
    expect(controller.getSnapshot().deferredSettingsNotice).toBeNull();

    // Redial sends Fenrir (or default), NOT stale Kore.
    await controller.endCall();
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(rpcInputs[1]?.voice).toBe("Fenrir");
  });

  it("preserves transcript_persistence_failed warnings across local endCall and during the hangup flush window", async () => {
    const { controller, sockets } = createHarness();
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const ws = sockets[0]!;
    ws.open();
    ws.receiveJson({
      type: "ready",
      callId: CALL_ID_1,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T06:20:00.000Z",
    });

    // Local hangup sends hangup frame, transitions to idle, and keeps retiring socket listening briefly.
    await controller.endCall();
    expect(controller.getSnapshot().phase).toBe("idle");

    // Server emits transcript_persistence_failed during hangup flush -> still reaches errorBanner!
    ws.receiveJson({
      type: "error",
      code: "transcript_persistence_failed",
      message: "Transcript failed to save on hangup.",
      fatal: false,
    });
    expect(controller.getSnapshot().errorBanner).toEqual({
      code: "transcript_persistence_failed",
      message: "Transcript failed to save on hangup.",
    });

    // Server sends ended -> closes retiring socket cleanly while keeping banner visible.
    ws.receiveJson({
      type: "ended",
      callId: CALL_ID_1,
      title: "Voice chat",
      durationSeconds: 10,
      endReason: "hangup",
    });
    expect(ws.readyState).toBe(3);
    expect(controller.getSnapshot().errorBanner?.code).toBe("transcript_persistence_failed");
  });

  it("holds nativeDuplex audioSession until pending nativeModule.start() cleanup completes", async () => {
    let resolveStart!: (value: {
      aecEnabled: boolean;
      inputSampleRate: number;
      outputSampleRate: number;
    }) => void;
    const { controller, native, audioHandles } = createHarness();
    native.start = vi.fn(
      () =>
        new Promise<{
          aecEnabled: boolean;
          inputSampleRate: number;
          outputSampleRate: number;
        }>((resolve) => {
          resolveStart = resolve;
        }),
    );

    const startPromise = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    await vi.waitFor(() => expect(native.start).toHaveBeenCalledTimes(1));

    // Hang up while native.start is still pending: audioSession must NOT be released yet!
    const endPromise = controller.endCall();
    await Promise.resolve();
    expect(audioHandles[0]!.release).not.toHaveBeenCalled();

    // Resolve deferred native.start -> stale native.stop runs -> ONLY THEN audioSession releases!
    resolveStart({ aecEnabled: true, inputSampleRate: 16_000, outputSampleRate: 24_000 });
    await startPromise;
    await endPromise;

    expect(native.stop).toHaveBeenCalledTimes(1);
    expect(audioHandles[0]!.release).toHaveBeenCalledTimes(1);
  });

  it("tears down active call on terminal native errors (route_recovery_failed, capture_read_failed, and startup errors)", async () => {
    for (const code of ["route_recovery_failed", "capture_read_failed"] as const) {
      const { controller, native, sockets, audioHandles } = createHarness();
      await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
      const ws = sockets[0]!;
      ws.open();
      ws.receiveJson({
        type: "ready",
        callId: CALL_ID_1,
        threadId: THREAD_ID,
        model: "gemini-4-live",
        voice: "Puck",
        speed: 1.0,
        language: "auto",
        inputSampleRate: 16_000,
        outputSampleRate: 24_000,
        startedAt: "2026-12-10T06:20:00.000Z",
      });

      native.emit("onError", { code, message: `Native error: ${code}` });

      await vi.waitFor(() => {
        expect(audioHandles[0]!.release).toHaveBeenCalledTimes(1);
      });
      expect(controller.getSnapshot().phase).toBe("idle");
      expect(controller.getSnapshot().errorBanner).toEqual({
        code,
        message: `Native error: ${code}`,
      });
      expect(ws.readyState).toBe(3);
    }

    // Startup error emitted BEFORE nativeModule.start() settles is also captured because listeners attach first.
    const { controller, native } = createHarness();
    native.start = vi.fn(async () => {
      native.emit("onError", { code: "capture_read_failed", message: "Mic failed on start" });
      return { aecEnabled: false, inputSampleRate: 16_000, outputSampleRate: 24_000 };
    });
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(controller.getSnapshot().phase).toBe("idle");
    expect(controller.getSnapshot().errorBanner).toEqual({
      code: "capture_read_failed",
      message: "Mic failed on start",
    });

    // Non-fatal aec_unavailable warning surfaces in errorBanner without tearing down the active call.
    const aecHarness = createHarness();
    aecHarness.native.start = vi.fn(async () => {
      aecHarness.native.emit("onError", {
        code: "aec_unavailable",
        message: "Hardware echo cancellation unavailable: unsupported device",
      });
      return {
        aecEnabled: false,
        aecError: "unsupported device",
        inputSampleRate: 16_000,
        outputSampleRate: 24_000,
      };
    });
    await aecHarness.controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(aecHarness.controller.getSnapshot().phase).toBe("connecting");
    expect(aecHarness.controller.getSnapshot().aecEnabled).toBe(false);
    expect(aecHarness.controller.getSnapshot().errorBanner).toEqual({
      code: "aec_unavailable",
      message: "Hardware echo cancellation unavailable: unsupported device",
    });
    await aecHarness.controller.endCall();
  });

  it("never lets a retiring call's late transcript_persistence_failed overwrite a newer call's error banner", async () => {
    let micAllow = true;
    const { controller, sockets } = createHarness({
      requestMicrophonePermission: async () => micAllow,
    });
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const wsA = sockets[0]!;
    wsA.open();
    wsA.receiveJson({
      type: "ready",
      callId: CALL_ID_1,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T06:20:00.000Z",
    });

    await controller.endCall();

    // Start call B which fails with mic_permission_denied.
    micAllow = false;
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(controller.getSnapshot().errorBanner?.code).toBe("mic_permission_denied");

    // Late transcript_persistence_failed from retiring call A must NOT overwrite call B's banner!
    wsA.receiveJson({
      type: "error",
      code: "transcript_persistence_failed",
      message: "Old call A transcript error",
      fatal: false,
    });
    expect(controller.getSnapshot().errorBanner?.code).toBe("mic_permission_denied");
  });

  it("populates deferredSettingsNotice after ready when voice/language was changed before WS opened", async () => {
    const { controller, sockets } = createHarness();
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const ws = sockets[0]!;

    // User changes voice & language while connecting (before WS opens).
    controller.updateSettings({ voice: "Kore", language: "pl" });
    ws.open();
    ws.receiveJson({
      type: "ready",
      callId: CALL_ID_1,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T06:20:00.000Z",
    });

    expect(controller.getSnapshot().voice).toBe("Kore");
    expect(controller.getSnapshot().language).toBe("pl");
    expect(controller.getSnapshot().nextCallOverrides).toEqual({ voice: "Kore", language: "pl" });
    expect(controller.getSnapshot().deferredSettingsNotice).toBe("Applies on next call");
  });

  it("keeps duplex lease held when a redial RPC fails while call A's native.start cleanup is still pending", async () => {
    let resolveStartA!: (value: {
      aecEnabled: boolean;
      inputSampleRate: number;
      outputSampleRate: number;
    }) => void;
    let rpcCalls = 0;
    const { controller, native, audioHandles } = createHarness({
      startVoiceCallRpc: async () => {
        rpcCalls += 1;
        if (rpcCalls === 1) return makeStartResult({ callId: CALL_ID_1 });
        throw { code: "busy", detail: "Server busy" };
      },
    });
    native.start = vi.fn(
      () =>
        new Promise<{
          aecEnabled: boolean;
          inputSampleRate: number;
          outputSampleRate: number;
        }>((resolve) => {
          resolveStartA = resolve;
        }),
    );

    const startA = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    await vi.waitFor(() => expect(native.start).toHaveBeenCalledTimes(1));

    // End call A while its native.start is pending, then start call B whose RPC fails.
    const endA = controller.endCall();
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(controller.getSnapshot().errorBanner?.code).toBe("busy");

    // Duplex lease MUST remain held until A's pending native.start + stale native.stop completes!
    expect(audioHandles).toHaveLength(1);
    expect(audioHandles[0]!.release).not.toHaveBeenCalled();

    // Resolve A's native.start -> stale native.stop runs -> ONLY THEN duplex lease releases.
    resolveStartA({ aecEnabled: true, inputSampleRate: 16_000, outputSampleRate: 24_000 });
    await startA;
    await endA;

    expect(native.stop).toHaveBeenCalledTimes(1);
    expect(audioHandles[0]!.release).toHaveBeenCalledTimes(1);
  });

  it("does not attach call B's native listeners until call A's native lifecycle cleanup finishes", async () => {
    let resolveStartA!: (value: {
      aecEnabled: boolean;
      inputSampleRate: number;
      outputSampleRate: number;
    }) => void;
    let startCalls = 0;
    const { controller, native, sockets } = createHarness();
    native.start = vi.fn(() => {
      startCalls += 1;
      if (startCalls === 1) {
        return new Promise<{
          aecEnabled: boolean;
          inputSampleRate: number;
          outputSampleRate: number;
        }>((resolve) => {
          resolveStartA = resolve;
        });
      }
      return Promise.resolve({
        aecEnabled: true,
        inputSampleRate: 16_000,
        outputSampleRate: 24_000,
      });
    });

    const startA = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    await vi.waitFor(() => expect(native.start).toHaveBeenCalledTimes(1));

    // End call A during native startup, then start call B whose RPC completes while A is still in nativeLifecycleTail.
    const endA = controller.endCall();
    const startB = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    // Emit capture_read_failed from retiring call A before A finishes -> call B must NOT be torn down!
    native.emit("onError", { code: "capture_read_failed", message: "Stale error from call A" });
    expect(controller.getSnapshot().phase).toBe("connecting");
    expect(controller.getSnapshot().errorBanner).toBeNull();

    // Once A finishes and stops, B attaches its own listeners, starts its native engine, and opens WS.
    resolveStartA({ aecEnabled: true, inputSampleRate: 16_000, outputSampleRate: 24_000 });
    await startA;
    await endA;
    await startB;

    expect(controller.getSnapshot().phase).toBe("connecting");
    expect(controller.getSnapshot().errorBanner).toBeNull();
    expect(sockets).toHaveLength(1);
  });

  it("decodes malformed padded base64 whose length is not a multiple of 4 without corrupting bytes", () => {
    expect([...base64ToUint8Array("Kc=")]).toEqual([41]);
    expect([...base64ToUint8Array("AB=")]).toEqual([0]);
    expect([...base64ToUint8Array("YWJj=")]).toEqual([97, 98, 99]);
    expect([...base64ToUint8Array("A=")]).toEqual([]);
    expect([...base64ToUint8Array("==")]).toEqual([]);
  });

  it("isolates 20 Hz meter ticks from main call snapshot subscribers", async () => {
    const { controller, native } = createHarness();
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });

    const snapshotListener = vi.fn();
    const levelListener = vi.fn();
    const unsubSnapshot = controller.subscribe(snapshotListener);
    const unsubLevels = controller.subscribeLevels(levelListener);
    try {
      native.emit("onMeter", { inputLevel: 0.42, outputLevel: 0.15 });
      native.emit("onMeter", { inputLevel: 0.65, outputLevel: 0.25 });
      expect(snapshotListener).not.toHaveBeenCalled();
      expect(levelListener).toHaveBeenCalledTimes(2);
      expect(controller.getLevels()).toEqual({ inputLevel: 0.65, outputLevel: 0.25 });
    } finally {
      unsubLevels();
      unsubSnapshot();
      await controller.endCall();
    }
  });
});
