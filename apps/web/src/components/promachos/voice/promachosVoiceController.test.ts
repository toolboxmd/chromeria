import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  PromachosVoiceCallError,
  PromachosVoiceCallId,
  type PromachosStartVoiceCallResult,
} from "@t3tools/contracts/promachosVoice";
import { describe, expect, it, vi } from "vite-plus/test";

import type { PromachosDuplexAudioSession } from "./duplexAudioEngine";
import {
  PromachosVoiceController,
  type PromachosVoiceSocketLike,
} from "./promachosVoiceController";
import { formatVoiceCallDuration, resolvePromachosVoiceWsUrl } from "./promachosVoiceRpc";

function createFakeSocket() {
  const sent: Array<string | ArrayBuffer> = [];
  const closed: Array<{ code?: number | undefined; reason?: string | undefined }> = [];
  const socket: PromachosVoiceSocketLike = {
    readyState: 1,
    binaryType: "arraybuffer",
    onopen: null,
    onmessage: null,
    onerror: null,
    onclose: null,
    send(data) {
      if (typeof data === "string" || data instanceof ArrayBuffer) {
        sent.push(data);
      }
    },
    close(code, reason) {
      closed.push({ code, reason });
    },
  };
  return {
    socket,
    sent,
    closed,
    receiveJson(frame: unknown) {
      socket.onmessage?.({ data: JSON.stringify(frame) } as MessageEvent);
    },
    receiveBinary(buffer: ArrayBuffer) {
      socket.onmessage?.({ data: buffer } as MessageEvent);
    },
  };
}

function createFakeAudio() {
  const pushed: ArrayBuffer[] = [];
  const drainPlayback = vi.fn();
  const flushPlayback = vi.fn();
  const setSpeed = vi.fn();
  const setMuted = vi.fn();
  const dispose = vi.fn();
  const session: PromachosDuplexAudioSession = {
    pushPlaybackPcm24k(buf) {
      pushed.push(buf);
    },
    drainPlayback,
    flushPlayback,
    setSpeed,
    setMuted,
    dispose,
  };
  return { session, pushed, drainPlayback, flushPlayback, setSpeed, setMuted, dispose };
}

const ENV_ID = EnvironmentId.make("env-voice");
const THREAD_ID = ThreadId.make("thread-promachos-1");
const CALL_ID = PromachosVoiceCallId.make("call-1");

const STARTED_RESULT: PromachosStartVoiceCallResult = {
  callId: CALL_ID,
  threadId: THREAD_ID,
  wsPath: "/ws/promachos-voice",
  token: "tok-secret-1",
  expiresAt: "2026-12-10T05:00:00.000Z",
  model: "gemini-4-live",
  voice: "Puck",
  speed: 1.0,
  language: "auto",
  inputSampleRate: 16_000,
  outputSampleRate: 24_000,
};

describe("resolvePromachosVoiceWsUrl", () => {
  it("resolves /ws/promachos-voice against remote wss origin without hardcoding localhost", () => {
    const url = resolvePromachosVoiceWsUrl(
      {
        socketUrl: "wss://rocky.tail1234.ts.net:4001/ws?clientSurface=web",
        httpBaseUrl: "https://rocky.tail1234.ts.net:4001",
      },
      STARTED_RESULT,
    );
    expect(url).toBe(
      "wss://rocky.tail1234.ts.net:4001/ws/promachos-voice?token=tok-secret-1&callId=call-1&threadId=thread-promachos-1",
    );
  });

  it("formats durations as MM:SS", () => {
    expect(formatVoiceCallDuration(0)).toBe("00:00");
    expect(formatVoiceCallDuration(42)).toBe("00:42");
    expect(formatVoiceCallDuration(125)).toBe("02:05");
  });
});

describe("PromachosVoiceController", () => {
  it("handles full lifecycle: start, binary audio, barge-in flush, mid-call settings notice, non-fatal warning, and hangup teardown", async () => {
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    let captureCb: ((pcm16: ArrayBuffer) => void) | undefined;

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockResolvedValue(STARTED_RESULT),
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-secret-1",
      createSocket: () => fakeSock.socket,
      startAudio: async (opts) => {
        captureCb = opts.callbacks.onCapturePcm16;
        return fakeAudio.session;
      },
    });

    const ok = await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      threadTitle: "Morning sync",
    });
    expect(ok).toBe(true);
    expect(controller.getSnapshot().phase).toBe("connecting");
    expect(controller.getSnapshot().callId).toBe(CALL_ID);

    // Server ready & speaking
    fakeSock.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T04:50:00.000Z",
    });
    fakeSock.receiveJson({ type: "state", state: "speaking" });
    expect(controller.getSnapshot().phase).toBe("speaking");

    // Downlink audio forwarded to WSOLA playback
    const downlink = new ArrayBuffer(640);
    fakeSock.receiveBinary(downlink);
    expect(fakeAudio.pushed).toHaveLength(1);

    // Uplink mic frame sent when unmuted, suppressed when muted
    const uplink = new ArrayBuffer(640);
    captureCb?.(uplink);
    expect(fakeSock.sent).toContain(uplink);

    controller.toggleMute();
    expect(controller.getSnapshot().muted).toBe(true);
    expect(fakeAudio.setMuted).toHaveBeenCalledWith(true);
    expect(fakeSock.sent).toContain(JSON.stringify({ type: "mute", muted: true }));

    // Barge-in playback flush drops queued audio immediately
    fakeSock.receiveJson({ type: "playback_flush", reason: "barge_in" });
    expect(fakeAudio.flushPlayback).toHaveBeenCalledTimes(1);

    // Mid-call settings update with applyOnNextCall notice
    controller.updateSettings({ voice: "Kore", speed: 1.5 });
    expect(fakeAudio.setSpeed).toHaveBeenCalledWith(1.5);
    fakeSock.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.5,
      language: "auto",
      appliedImmediately: false,
      note: "Voice or language change will apply on the next call.",
    });
    expect(controller.getSnapshot().notice?.message).toBe(
      "Voice or language change will apply on the next call.",
    );

    // Reconnecting notice and non-fatal transcript_persistence_failed warning
    fakeSock.receiveJson({
      type: "state",
      state: "reconnecting",
      detail: "Reconnecting voice session…",
    });
    expect(controller.getSnapshot().phase).toBe("reconnecting");
    expect(controller.getSnapshot().notice?.kind).toBe("warning");

    fakeSock.receiveJson({
      type: "error",
      code: "transcript_persistence_failed",
      message: "Transcript could not be saved.",
      fatal: false,
    });
    expect(controller.getSnapshot().notice?.message).toBe("Transcript could not be saved.");
    expect(controller.getSnapshot().phase).toBe("reconnecting");

    // Hangup sends hangup frame and guarantees full teardown
    controller.hangup();
    expect(fakeSock.sent).toContain(JSON.stringify({ type: "hangup" }));
    expect(fakeSock.closed).toHaveLength(1);
    expect(fakeAudio.dispose).toHaveBeenCalledTimes(1);
    expect(controller.getSnapshot().phase).toBe("idle");
  });

  it("surfaces busy contention with activeThreadId and disposes audio cleanly", async () => {
    const fakeAudio = createFakeAudio();
    const activeThreadId = ThreadId.make("thread-other-call");

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockRejectedValue(
        new PromachosVoiceCallError({
          code: "busy",
          detail: "Another Promachos voice call is already active.",
          activeCallId: CALL_ID,
          activeThreadId,
        }),
      ),
      startAudio: async () => fakeAudio.session,
    });

    const ok = await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
    });
    expect(ok).toBe(false);
    expect(controller.getSnapshot().phase).toBe("idle");
    expect(controller.getSnapshot().error).toEqual({
      code: "busy",
      message: "Another Promachos voice call is already active.",
      activeThreadId,
      activeEnvironmentId: ENV_ID,
    });
    expect(fakeAudio.dispose).toHaveBeenCalledTimes(1);
  });

  it("acquires mic/audio BEFORE calling startVoiceCall RPC so permission denial never burns token or claims slot", async () => {
    const startRpc = vi.fn().mockResolvedValue(STARTED_RESULT);
    const controller = new PromachosVoiceController({
      startRpc,
      startAudio: vi.fn().mockRejectedValue(new Error("Permission denied")),
    });

    const ok = await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
    });
    expect(ok).toBe(false);
    expect(startRpc).not.toHaveBeenCalled();
    expect(controller.getSnapshot().error?.message).toBe("Permission denied");
  });

  it("aborts in-flight startup on hangup and disposes late-resolving audio with zero leaks", async () => {
    const fakeAudio = createFakeAudio();
    const startRpc = vi.fn().mockResolvedValue(STARTED_RESULT);
    let resolveAudio!: (session: PromachosDuplexAudioSession) => void;
    let observedSignal: AbortSignal | undefined;

    const controller = new PromachosVoiceController({
      startRpc,
      startAudio: (opts) => {
        observedSignal = opts.signal;
        return new Promise<PromachosDuplexAudioSession>((resolve) => {
          resolveAudio = resolve;
        });
      },
    });

    const startPromise = controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
    });
    expect(controller.getSnapshot().phase).toBe("starting");

    controller.hangup();
    expect(observedSignal?.aborted).toBe(true);
    expect(controller.getSnapshot().phase).toBe("idle");

    // Late resolution must dispose immediately and never invoke startRpc.
    resolveAudio(fakeAudio.session);
    const ok = await startPromise;
    expect(ok).toBe(false);
    expect(fakeAudio.dispose).toHaveBeenCalledTimes(1);
    expect(startRpc).not.toHaveBeenCalled();
  });

  it("queues settings changes made during connecting until ready, and carries appliedImmediately:false overrides across hangup + redial", async () => {
    const fakeSock1 = createFakeSocket();
    const fakeSock2 = createFakeSocket();
    let sockIdx = 0;
    const fakeAudio1 = createFakeAudio();
    const fakeAudio2 = createFakeAudio();
    let audioIdx = 0;

    const startRpc = vi.fn().mockResolvedValue(STARTED_RESULT);
    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-secret-1",
      createSocket: () => (sockIdx++ === 0 ? fakeSock1.socket : fakeSock2.socket),
      startAudio: async () => (audioIdx++ === 0 ? fakeAudio1.session : fakeAudio2.session),
    });

    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
    });
    expect(controller.getSnapshot().phase).toBe("connecting");

    // Change voice + speed BEFORE server sends `ready` -> must be queued, not dropped
    controller.updateSettings({ voice: "Kore", speed: 1.5, language: "pl" });
    expect(fakeSock1.sent).toHaveLength(0);

    // Server sends `ready` -> queued settings flush immediately
    fakeSock1.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T04:50:00.000Z",
    });
    expect(fakeSock1.sent).toContain(
      JSON.stringify({ type: "update_settings", voice: "Kore", speed: 1.5, language: "pl" }),
    );

    // Server replies that voice/language will apply on next call
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.5,
      language: "auto",
      appliedImmediately: false,
      note: "Voice or language change will apply on the next call.",
    });

    // Hang up and redial -> next startVoiceCall RPC must carry the promised voice & language!
    controller.hangup();
    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    expect(startRpc).toHaveBeenLastCalledWith(
      ENV_ID,
      expect.objectContaining({
        voice: "Kore",
        language: "pl",
      }),
    );
    controller.hangup();
  });

  it("does not navigate to materialized draft thread if user already navigated away", async () => {
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    const onMaterializedThread = vi.fn();

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockResolvedValue(STARTED_RESULT),
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-secret-1",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });

    await controller.startCall({
      environmentId: ENV_ID,
      materializeDraft: { commandId: "cmd-1" as never },
      shouldNavigateToMaterializedThread: () => false,
      onMaterializedThread,
    });
    expect(onMaterializedThread).not.toHaveBeenCalled();
    controller.hangup();
  });

  it("does not tear down a newer active call when a cancelled call's startRpc resolves late", async () => {
    const ENV_B = EnvironmentId.make("env-voice-2");
    const THREAD_B = ThreadId.make("thread-voice-2");
    const CALL_B = PromachosVoiceCallId.make("call-voice-2");
    const fakeAudio1 = createFakeAudio();
    const fakeAudio2 = createFakeAudio();
    const fakeSock2 = createFakeSocket();
    let resolveRpc1!: (value: PromachosStartVoiceCallResult) => void;
    let audioIdx = 0;

    const startRpc = vi
      .fn<(envId: EnvironmentId, input: unknown) => Promise<PromachosStartVoiceCallResult>>()
      .mockImplementationOnce(
        () =>
          new Promise<PromachosStartVoiceCallResult>((resolve) => {
            resolveRpc1 = resolve;
          }),
      )
      .mockResolvedValueOnce({
        ...STARTED_RESULT,
        callId: CALL_B,
        threadId: THREAD_B,
      });

    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-2",
      createSocket: () => fakeSock2.socket,
      startAudio: async () => (audioIdx++ === 0 ? fakeAudio1.session : fakeAudio2.session),
    });

    // Start call 1 and wait until startRpc is in flight.
    const call1Promise = controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
    });
    await vi.waitFor(() => expect(startRpc).toHaveBeenCalledTimes(1));

    // Cancel call 1, then start call 2 in Environment B.
    controller.hangup();
    const call2Started = await controller.startCall({
      environmentId: ENV_B,
      threadId: THREAD_B,
    });
    expect(call2Started).toBe(true);
    expect(controller.getSnapshot().environmentId).toBe(ENV_B);
    expect(controller.getSnapshot().threadId).toBe(THREAD_B);

    // Now resolve stale call 1's startRpc: call 2 must stay completely intact.
    resolveRpc1(STARTED_RESULT);
    expect(await call1Promise).toBe(false);

    expect(fakeAudio2.dispose).not.toHaveBeenCalled();
    expect(fakeSock2.closed).toHaveLength(0);
    expect(controller.getSnapshot().phase).toBe("connecting");
    expect(controller.getSnapshot().environmentId).toBe(ENV_B);

    // Call 2 still accepts frames and sends mic audio normally.
    fakeSock2.receiveJson({
      type: "ready",
      callId: CALL_B,
      threadId: THREAD_B,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:00:00.000Z",
    });
    controller.updateSettings({ speed: 1.25 });
    expect(fakeSock2.sent).toContain(JSON.stringify({ type: "update_settings", speed: 1.25 }));

    controller.hangup();
  });

  it("preserves deferred voice override across a subsequent speed-only acknowledgment", async () => {
    const fakeSock1 = createFakeSocket();
    const fakeSock2 = createFakeSocket();
    let sockIdx = 0;
    const fakeAudio1 = createFakeAudio();
    const fakeAudio2 = createFakeAudio();
    let audioIdx = 0;

    const startRpc = vi.fn().mockResolvedValue(STARTED_RESULT);
    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-secret-1",
      createSocket: () => (sockIdx++ === 0 ? fakeSock1.socket : fakeSock2.socket),
      startAudio: async () => (audioIdx++ === 0 ? fakeAudio1.session : fakeAudio2.session),
    });

    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
    });
    fakeSock1.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:00:00.000Z",
    });

    // Request Kore -> server defers to next call (appliedImmediately: false, voice still Puck).
    controller.updateSettings({ voice: "Kore" });
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: false,
      note: "Voice change will apply on the next call.",
    });

    // Change speed to 1.25x -> server applies immediately (appliedImmediately: true, voice still Puck).
    controller.updateSettings({ speed: 1.25 });
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.25,
      language: "auto",
      appliedImmediately: true,
    });

    // Hang up and redial -> next startVoiceCall RPC must still request Kore!
    controller.hangup();
    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
    });
    expect(startRpc).toHaveBeenLastCalledWith(
      ENV_ID,
      expect.objectContaining({
        voice: "Kore",
      }),
    );
    controller.hangup();
  });

  it("tracks overlapping voice and language updates in FIFO order so final deferred values survive redial", async () => {
    const fakeSock1 = createFakeSocket();
    const fakeSock2 = createFakeSocket();
    let sockIdx = 0;
    const fakeAudio1 = createFakeAudio();
    const fakeAudio2 = createFakeAudio();
    let audioIdx = 0;

    const startRpc = vi.fn().mockResolvedValue(STARTED_RESULT);
    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-fifo",
      createSocket: () => (sockIdx++ === 0 ? fakeSock1.socket : fakeSock2.socket),
      startAudio: async () => (audioIdx++ === 0 ? fakeAudio1.session : fakeAudio2.session),
    });

    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    fakeSock1.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:00:00.000Z",
    });

    // Send 3 overlapping voice updates before any server ack arrives.
    controller.updateSettings({ voice: "Kore" });
    controller.updateSettings({ voice: "Aoede" });
    controller.updateSettings({ voice: "Kore" });

    // Deliver FIFO acks: Kore applied, Aoede applied, final Kore deferred (Aoede stays active).
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Kore",
      speed: 1.0,
      language: "auto",
      appliedImmediately: true,
    });
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Aoede",
      speed: 1.0,
      language: "auto",
      appliedImmediately: true,
    });
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Aoede",
      speed: 1.0,
      language: "auto",
      appliedImmediately: false,
      note: "Voice change will apply on the next call.",
    });

    // Send 3 overlapping language updates before any server ack arrives.
    controller.updateSettings({ language: "pl" });
    controller.updateSettings({ language: "de" });
    controller.updateSettings({ language: "pl" });

    // Deliver FIFO acks: pl applied, de applied, final pl deferred (de stays active).
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Aoede",
      speed: 1.0,
      language: "pl",
      appliedImmediately: true,
    });
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Aoede",
      speed: 1.0,
      language: "de",
      appliedImmediately: true,
    });
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Aoede",
      speed: 1.0,
      language: "de",
      appliedImmediately: false,
      note: "Language change will apply on the next call.",
    });

    // Hang up and redial -> next startVoiceCall RPC must request Kore and pl.
    controller.hangup();
    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    expect(startRpc).toHaveBeenLastCalledWith(
      ENV_ID,
      expect.objectContaining({
        voice: "Kore",
        language: "pl",
      }),
    );
    controller.hangup();
  });

  it("preserves promised redial voice and language across mid-queue WS 1006 disconnect", async () => {
    const fakeSock1 = createFakeSocket();
    const fakeSock2 = createFakeSocket();
    let sockIdx = 0;
    const fakeAudio1 = createFakeAudio();
    const fakeAudio2 = createFakeAudio();
    let audioIdx = 0;

    const startRpc = vi.fn().mockResolvedValue(STARTED_RESULT);
    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-1006-queue",
      createSocket: () => (sockIdx++ === 0 ? fakeSock1.socket : fakeSock2.socket),
      startAudio: async () => (audioIdx++ === 0 ? fakeAudio1.session : fakeAudio2.session),
    });

    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    fakeSock1.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:00:00.000Z",
    });

    // Send overlapping voice and language updates before replies arrive.
    controller.updateSettings({ voice: "Kore", language: "pl" });
    controller.updateSettings({ voice: "Aoede", language: "de" });
    controller.updateSettings({ voice: "Kore", language: "pl" });

    // First reply defers Kore/pl and shows next-call notice; socket drops with 1006 before next reply.
    fakeSock1.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: false,
      note: "Voice or language change will apply on the next call.",
    });
    expect(controller.getSnapshot().notice?.message).toBe(
      "Voice or language change will apply on the next call.",
    );

    fakeSock1.socket.onclose?.({ code: 1006, reason: "Connection dropped" } as CloseEvent);
    expect(controller.getSnapshot().phase).toBe("idle");

    // Redial must carry Kore and pl.
    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    expect(startRpc).toHaveBeenLastCalledWith(
      ENV_ID,
      expect.objectContaining({
        voice: "Kore",
        language: "pl",
      }),
    );
    controller.hangup();
  });

  it("keeps deferred redial override intact when a redial disconnects before ready", async () => {
    const sockets = [createFakeSocket(), createFakeSocket(), createFakeSocket()];
    let sockIdx = 0;
    const audios = [createFakeAudio(), createFakeAudio(), createFakeAudio()];
    let audioIdx = 0;

    const startRpc = vi
      .fn<
        (
          envId: EnvironmentId,
          input: { readonly voice?: string | undefined; readonly language?: string | undefined },
        ) => Promise<PromachosStartVoiceCallResult>
      >()
      .mockImplementation(async (_envId, input) => ({
        ...STARTED_RESULT,
        voice: input.voice ?? STARTED_RESULT.voice,
        language: input.language ?? STARTED_RESULT.language,
      }));
    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-retry",
      createSocket: () => sockets[sockIdx++]!.socket,
      startAudio: async () => audios[audioIdx++]!.session,
    });

    // Call 1: defer Kore and pl, then hang up.
    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    sockets[0]!.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:00:00.000Z",
    });
    controller.updateSettings({ voice: "Kore", language: "pl" });
    sockets[0]!.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: false,
    });
    controller.hangup();

    // Call 2 (first redial): RPC succeeds with Kore/pl; before ready, toggle Kore->Aoede->Kore
    // and pl->de->pl, then drop with 1006 BEFORE ready.
    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    expect(startRpc).toHaveBeenLastCalledWith(
      ENV_ID,
      expect.objectContaining({ voice: "Kore", language: "pl" }),
    );
    controller.updateSettings({ voice: "Aoede", language: "de" });
    controller.updateSettings({ voice: "Kore", language: "pl" });
    sockets[1]!.socket.onclose?.({ code: 1006, reason: "Handshake failed" } as CloseEvent);
    expect(controller.getSnapshot().phase).toBe("idle");

    // Call 3 (retry): must STILL request Kore and pl since call 2 never reached ready!
    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    expect(startRpc).toHaveBeenLastCalledWith(
      ENV_ID,
      expect.objectContaining({ voice: "Kore", language: "pl" }),
    );

    // Once call 3 reaches ready, the deferred override is consumed.
    sockets[2]!.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Kore",
      speed: 1.0,
      language: "pl",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:01:00.000Z",
    });
    controller.hangup();
  });

  it("does not revert newer local playback speed when a stale settings_applied reply arrives", async () => {
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockResolvedValue(STARTED_RESULT),
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-speed",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });

    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
    });
    fakeSock.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:00:00.000Z",
    });
    fakeAudio.setSpeed.mockClear();

    // Select 1.25x, then 2x before either reply arrives.
    controller.updateSettings({ speed: 1.25 });
    controller.updateSettings({ speed: 2.0 });
    expect(fakeAudio.setSpeed).toHaveBeenLastCalledWith(2.0);
    expect(controller.getSnapshot().speed).toBe(2.0);
    fakeAudio.setSpeed.mockClear();

    // Deliver only the first (stale) reply for 1.25x -> must NOT revert audio or UI from 2.0x!
    fakeSock.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.25,
      language: "auto",
      appliedImmediately: true,
    });
    expect(fakeAudio.setSpeed).not.toHaveBeenCalled();
    expect(controller.getSnapshot().speed).toBe(2.0);

    // Deliver the second reply for 2.0x -> now applies cleanly.
    fakeSock.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 2.0,
      language: "auto",
      appliedImmediately: true,
    });
    expect(fakeAudio.setSpeed).toHaveBeenCalledWith(2.0);
    expect(controller.getSnapshot().speed).toBe(2.0);
    controller.hangup();
  });

  it("preserves newer pre-connect speed when startVoiceCall RPC resolves with the old speed", async () => {
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    let resolveRpc!: (value: PromachosStartVoiceCallResult) => void;
    const startRpc = vi.fn(
      () =>
        new Promise<PromachosStartVoiceCallResult>((resolve) => {
          resolveRpc = resolve;
        }),
    );

    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-preconnect-speed",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });

    const startPromise = controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      speed: 1.0,
    });
    await vi.waitFor(() => expect(startRpc).toHaveBeenCalledTimes(1));

    // User selects 2x while startVoiceCall RPC is still in flight.
    controller.updateSettings({ speed: 2.0 });
    expect(controller.getSnapshot().speed).toBe(2.0);
    expect(fakeAudio.setSpeed).toHaveBeenLastCalledWith(2.0);
    fakeAudio.setSpeed.mockClear();

    // RPC resolves with old 1x speed -> must NOT roll back snapshot or audio to 1x!
    resolveRpc({
      ...STARTED_RESULT,
      speed: 1.0,
    });
    expect(await startPromise).toBe(true);
    expect(controller.getSnapshot().speed).toBe(2.0);
    expect(fakeAudio.setSpeed).toHaveBeenLastCalledWith(2.0);

    // Once ready arrives, 2x is flushed to the server.
    fakeSock.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:00:00.000Z",
    });
    expect(controller.getSnapshot().speed).toBe(2.0);
    expect(fakeSock.sent).toContain(JSON.stringify({ type: "update_settings", speed: 2.0 }));
    controller.hangup();
  });

  it("cancels a deferred voice/language override when reselecting the original value even if disconnect occurs before ack", async () => {
    const sockets = [createFakeSocket(), createFakeSocket()];
    let sockIdx = 0;
    const audios = [createFakeAudio(), createFakeAudio()];
    let audioIdx = 0;

    const startRpc = vi.fn().mockResolvedValue(STARTED_RESULT);
    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-cancel",
      createSocket: () => sockets[sockIdx++]!.socket,
      startAudio: async () => audios[audioIdx++]!.session,
    });

    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    sockets[0]!.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:00:00.000Z",
    });

    // Defer Kore + pl -> snapshot keeps Kore + pl visible for the controlled pickers.
    controller.updateSettings({ voice: "Kore", language: "pl" });
    sockets[0]!.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: false,
    });
    expect(controller.getSnapshot().voice).toBe("Kore");
    expect(controller.getSnapshot().language).toBe("pl");

    // Reselect Puck + auto (in-flight), then disconnect before server ack.
    controller.updateSettings({ voice: "Puck", language: "auto" });
    expect(controller.getSnapshot().notice).toBeNull();
    sockets[0]!.socket.onclose?.({ code: 1006, reason: "Dropped" } as CloseEvent);

    // Redial must request Puck + auto (not Kore + pl).
    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    expect(startRpc).toHaveBeenLastCalledWith(
      ENV_ID,
      expect.objectContaining({
        voice: "Puck",
        language: "auto",
      }),
    );
    controller.hangup();
  });

  it("drains residual playback audio on normal state: listening transition without flushing barge-in", async () => {
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockResolvedValue(STARTED_RESULT),
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-drain",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });

    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    fakeSock.receiveJson({ type: "state", state: "speaking" });
    expect(fakeAudio.drainPlayback).not.toHaveBeenCalled();

    fakeSock.receiveJson({ type: "state", state: "listening" });
    expect(fakeAudio.drainPlayback).toHaveBeenCalledTimes(1);
    expect(fakeAudio.flushPlayback).not.toHaveBeenCalled();
    controller.hangup();
  });

  it("isolates meter level updates from main call snapshot subscribers", async () => {
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    let onLevels:
      | ((levels: { readonly mic: number; readonly assistant: number }) => void)
      | undefined;

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockResolvedValue(STARTED_RESULT),
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-levels",
      createSocket: () => fakeSock.socket,
      startAudio: async (opts) => {
        onLevels = opts.callbacks.onLevels;
        return fakeAudio.session;
      },
    });

    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    const snapshotListener = vi.fn();
    const levelListener = vi.fn();
    const unsub = controller.subscribe(snapshotListener);
    const unsubLevels = controller.subscribeLevels(levelListener);
    try {
      onLevels?.({ mic: 0.4, assistant: 0.2 });
      onLevels?.({ mic: 0.8, assistant: 0.6 });
      expect(snapshotListener).not.toHaveBeenCalled();
      expect(levelListener).toHaveBeenCalledTimes(2);
      expect(controller.getLevels()).toEqual({ micLevel: 0.8, assistantLevel: 0.6 });
    } finally {
      unsubLevels();
      unsub();
      controller.hangup();
    }
  });
});
