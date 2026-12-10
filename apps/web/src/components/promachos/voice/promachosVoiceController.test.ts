import {
  EnvironmentId,
  PromachosVoiceCallError,
  PromachosVoiceCallId,
  ThreadId,
  type PromachosStartVoiceCallResult,
} from "@t3tools/contracts";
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
  const flushPlayback = vi.fn();
  const setSpeed = vi.fn();
  const setMuted = vi.fn();
  const dispose = vi.fn();
  const session: PromachosDuplexAudioSession = {
    pushPlaybackPcm24k(buf) {
      pushed.push(buf);
    },
    flushPlayback,
    setSpeed,
    setMuted,
    dispose,
  };
  return { session, pushed, flushPlayback, setSpeed, setMuted, dispose };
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
    });
    expect(fakeAudio.dispose).toHaveBeenCalledTimes(1);
  });
});
