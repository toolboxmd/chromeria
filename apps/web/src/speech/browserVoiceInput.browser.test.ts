import { BearerConnectionTarget, ConnectionBlockedError } from "@t3tools/client-runtime/connection";
import { RemoteEnvironmentAuthFetchError } from "@t3tools/client-runtime/rpc";
import { VoiceInputController } from "@t3tools/client-runtime/voice-input";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
  type EnvironmentSpeechStatus,
} from "@t3tools/contracts/speech";
import { decodeSpeechPcmRequest } from "@t3tools/shared/speech";
import { expect, it, vi } from "vite-plus/test";

import { stubGlobal } from "../../test/render";
import { createBrowserPcmCapture } from "./browserPcmCapture";
import { createBrowserVoiceInputPlatform } from "./browserVoiceInput";

vi.mock("../connection/runtime", async () => {
  const [{ ManagedRelay }, rpc, { Atom }, Context, Effect, Layer] = await Promise.all([
    import("@t3tools/client-runtime/relay"),
    import("@t3tools/client-runtime/rpc"),
    import("effect/reactivity"),
    import("effect/Context"),
    import("effect/Effect"),
    import("effect/Layer"),
  ]);
  type AuthorizedHttp =
    import("@t3tools/client-runtime/authorization").AuthorizedRemoteHttpEnvironment;
  // Services resolve by key, and client-runtime does not export this one.
  class RemoteEnvironmentAuthorization extends Context.Service<
    RemoteEnvironmentAuthorization,
    {
      readonly authorizeDpopHttp: (input: {
        readonly expectedEnvironmentId: AuthorizedHttp["environmentId"];
        readonly rejectedAccessToken?: string;
      }) => import("effect/Effect").Effect<AuthorizedHttp>;
    }
    // oxlint-disable-next-line effecttsgo/deterministic-keys -- mirrors the real service key so the mocked module stays the same service
  >()("@t3tools/client-runtime/authorization/service/RemoteEnvironmentAuthorization") {}
  return {
    connectionAtomRuntime: Atom.runtime(
      Layer.mergeAll(
        rpc.layerRemoteHttpClient((input, init) => globalThis.fetch(input, init)),
        Layer.succeed(ManagedRelay.ManagedRelayDpopSigner, {
          thumbprint: Effect.succeed("thumbprint"),
          createProof: () => Effect.succeed("dpop-proof"),
        }),
        Layer.succeed(RemoteEnvironmentAuthorization, {
          authorizeDpopHttp: ({ expectedEnvironmentId, rejectedAccessToken }) =>
            Effect.succeed({
              environmentId: expectedEnvironmentId,
              label: "Remote transcription",
              httpBaseUrl: "https://transcription.example.test",
              httpAuthorization: {
                _tag: "Dpop",
                accessToken: rejectedAccessToken ? "renewed-token" : "initial-token",
                expiresAtEpochMs: 4_102_444_800_000,
              },
            }),
        }),
      ),
    ),
  };
});

function capture() {
  let receive: ((event: { data: Float32Array | "stopped" }) => void) | undefined;
  const stopTrack = vi.fn();
  const resources = new DisposableStack();
  resources.use(
    stubGlobal(
      "AudioContext",
      class extends EventTarget {
        audioWorklet = { addModule: async () => {} };
        createMediaStreamSource() {
          return { connect() {}, disconnect() {} };
        }
        resume = async () => {};
        suspend = async () => {};
        close = async () => {};
      },
    ),
  );
  resources.use(
    stubGlobal(
      "AudioWorkletNode",
      class {
        port = {
          set onmessage(handler: typeof receive) {
            receive = handler;
          },
          postMessage(message: string) {
            if (message === "stop") receive?.({ data: "stopped" });
          },
          close() {},
        };
        connect() {}
        disconnect() {}
      },
    ),
  );
  const media = {
    getTracks: () => [{ stop: stopTrack, addEventListener() {} }],
  } as unknown as MediaStream;
  const getUserMedia = resources.use(
    vi.spyOn(navigator.mediaDevices, "getUserMedia").mockResolvedValue(media),
  );
  return {
    feed: (data: Float32Array) => receive?.({ data }),
    stopTrack,
    media,
    getUserMedia,
    [Symbol.dispose]: () => resources.dispose(),
  };
}

const target = new BearerConnectionTarget({
  environmentId: EnvironmentId.make("remote-transcription"),
  label: "Remote transcription",
  connectionId: "remote",
});
const prepared = {
  environmentId: target.environmentId,
  label: target.label,
  target,
  httpBaseUrl: "https://transcription.example.test",
  socketUrl: "wss://transcription.example.test/ws",
  httpAuthorization: { _tag: "Bearer" as const, token: "audio-grant" },
};
const status = {
  supported: true,
  state: "ready",
  modelId: "native-streaming",
  model: "Native streaming",
  size: 1,
  supportsStreaming: true,
  supportsBufferedStreaming: true,
  supportsTranslation: true,
  languages: ["en", "fr"],
  supportsLanguageDetection: false,
  acceleration: "cpu",
  modelUnloadTimeout: "never",
  gpuDevices: [],
  benchmarkTier: "cpu",
} satisfies EnvironmentSpeechStatus;

it("retains all PCM until stop, retries batch audio, and captures preferences before status resolves", async () => {
  using microphone = capture();
  let streaming = false;
  let options = { ...DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS, speechLanguage: "fr" };
  const requests: Array<{ pcm: Uint8Array; options: typeof options }> = [];
  let resolveStatus!: (response: Response) => void;
  const pendingStatus = new Promise<Response>((resolve) => {
    resolveStatus = resolve;
  });
  const fetch = globalThis.fetch;
  using _network = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const request = new Request(input, init);
    if (request.url === `${prepared.httpBaseUrl}/api/voice/status`)
      return (await pendingStatus).clone();
    if (request.url === `${prepared.httpBaseUrl}/api/voice/transcribe`) {
      expect(request.headers.get("authorization")).toBe("Bearer audio-grant");
      requests.push(decodeSpeechPcmRequest(new Uint8Array(await request.arrayBuffer())));
      return requests.length === 1
        ? new Response(null, { status: 503 })
        : Response.json({ text: "bonjour" });
    }
    return fetch(input, init);
  });
  const onError = vi.fn();
  const platform = createBrowserVoiceInputPlatform({
    getPrepared: () => prepared,
    hasAudioConsent: () => true,
    getStreamingEnabled: () => streaming,
    getTranscriptionOptions: () => options,
    getMicrophoneId: () => "",
    onLevel() {},
    onText() {},
    onError,
  });
  const commitDraft = vi.fn();
  const controller = new VoiceInputController({
    recorder: platform.recorder,
    retryFailedRecording: true,
    getTranscriber: () => platform.transcriber,
    requestPermission: async () => ({ granted: true, canAskAgain: true }),
    configureRecording: async () => {},
    releaseRecording: async () => platform.cancelRecording(),
    deleteRecording: platform.deleteRecording,
    readDraft: () => ({
      ownerKey: "draft",
      text: "",
      selection: { start: 0, end: 0 },
      revision: 0,
    }),
    commitDraft,
    onStateChange() {},
  });
  using _controller = { [Symbol.dispose]: () => controller.dispose() };
  const start = controller.start();
  await vi.waitFor(() => expect(_network).toHaveBeenCalled());
  streaming = true;
  options = { ...options, speechLanguage: "en" };
  await start;
  expect(controller.currentState.phase).toBe("recording");
  microphone.feed(new Float32Array([0.1, 0.2]));
  microphone.feed(new Float32Array([0.3]));
  expect(requests).toHaveLength(0);
  const stop = controller.stop();
  await vi.waitFor(() => expect(microphone.stopTrack).toHaveBeenCalledOnce());
  resolveStatus(Response.json(status));
  await stop;
  expect(controller.currentState.phase).toBe("error");
  expect(platform.recorder.uri).not.toBeNull();
  await controller.start();
  expect(controller.currentState.phase).toBe("idle");
  expect(commitDraft).toHaveBeenCalledExactlyOnceWith(
    "bonjour",
    { start: 7, end: 7 },
    expect.any(Function),
  );
  expect(requests).toHaveLength(2);
  for (const request of requests) {
    expect([...new Float32Array(request.pcm.slice().buffer)]).toEqual([
      Math.fround(0.1),
      Math.fround(0.2),
      Math.fround(0.3),
    ]);
    expect(request.options.speechLanguage).toBe("fr");
  }
  expect(platform.recorder.uri).toBeNull();
  expect(microphone.stopTrack).toHaveBeenCalledOnce();
  expect(onError).not.toHaveBeenCalled();
  streaming = false;
  await controller.start();
  microphone.feed(new Float32Array([0.4]));
  controller.cancel();
  await vi.waitFor(() => expect(microphone.stopTrack).toHaveBeenCalledTimes(2));
  expect(requests).toHaveLength(2);
  expect(platform.recorder.uri).toBeNull();
});

it("streams the opening audio in order when the destination becomes ready during capture", async () => {
  using microphone = capture();
  const feed = vi.fn();
  const finish = vi.fn(async () => "hello");
  const ready = Promise.withResolvers<void>();
  const platform = createBrowserPcmCapture(
    {
      getMicrophoneId: () => "",
      onLevel() {},
      onError() {},
    },
    async () => {
      await ready.promise;
      return { locale: "en", streaming: { feed, finish }, transcribe: async () => "" };
    },
  );
  const abort = new AbortController();
  using _abort = {
    [Symbol.dispose]: () => {
      abort.abort();
      platform.cancelRecording();
    },
  };
  const transcription = await platform.transcriber.prepare({ signal: abort.signal });
  await platform.recorder.prepareToRecordAsync(abort.signal);
  platform.recorder.record();
  const opening = new Float32Array([0.1]);
  const continuing = new Float32Array([0.2]);
  microphone.feed(opening);
  expect(feed).not.toHaveBeenCalled();
  ready.resolve();
  await vi.waitFor(() => expect(feed).toHaveBeenCalledExactlyOnceWith(opening));
  microphone.feed(continuing);
  await platform.recorder.stop();
  expect(feed.mock.calls).toEqual([[opening], [continuing]]);
  expect(platform.recorder.uri).not.toBeNull();
  platform.deleteRecording(platform.recorder.uri!);
  await expect(transcription.streaming?.finish({ signal: abort.signal })).resolves.toBe("hello");
});

it.each([
  { native: true, enabled: true, buffered: true, live: true },
  { native: true, enabled: false, buffered: true, live: false },
  { native: false, enabled: false, buffered: true, live: true },
  { native: false, enabled: false, buffered: false, live: false },
])(
  "selects the destination model's processing path and streams only once audio flows: %j",
  async ({ native, enabled, buffered, live }) => {
    using microphone = capture();
    const prompt = Promise.withResolvers<MediaStream>();
    microphone.getUserMedia.mockReturnValueOnce(prompt.promise);
    const onStatus = vi.fn();
    const sockets: string[] = [];
    using _socket = stubGlobal(
      "WebSocket",
      class extends EventTarget {
        constructor(url: string) {
          super();
          sockets.push(url);
        }
        close() {}
      },
    );
    using _network = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const request = new Request(input, init);
      if (request.url.endsWith("/api/voice/status"))
        return Response.json({
          ...status,
          supportsStreaming: native,
          supportsBufferedStreaming: buffered,
        });
      if (request.url.includes("/api/auth/websocket-ticket/"))
        return Response.json({ ticket: "stream-ticket", expiresAt: "2030-01-01T00:00:00.000Z" });
      throw new Error(`Unexpected request: ${request.url}`);
    });
    const abort = new AbortController();
    const platform = createBrowserVoiceInputPlatform({
      getPrepared: () => prepared,
      hasAudioConsent: () => true,
      getStatusListener: () => onStatus,
      getStreamingEnabled: () => enabled,
      getTranscriptionOptions: () => ({
        ...DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
        speechTranslateToEnglish: true,
        speechLanguage: "fr",
      }),
      getMicrophoneId: () => "",
      onLevel() {},
      onText() {},
      onError() {},
    });
    using _abort = {
      [Symbol.dispose]: () => {
        abort.abort();
        platform.cancelRecording();
      },
    };
    const transcription = await platform.transcriber.prepare({ signal: abort.signal });
    const preparing = platform.recorder.prepareToRecordAsync(abort.signal);
    await vi.waitFor(() => expect(onStatus).toHaveBeenCalledOnce());
    // An unanswered microphone prompt can outlast the environment's 15 second idle timeout.
    expect(sockets).toEqual([]);
    prompt.resolve(microphone.media);
    await preparing;
    platform.recorder.record();
    await vi.waitFor(() => expect(transcription.locale).toBe(native && enabled ? "fr" : "en"));
    expect(Boolean(transcription.streaming)).toBe(live);
    expect(sockets).toEqual(
      live ? ["wss://transcription.example.test/ws/voice?wsTicket=stream-ticket"] : [],
    );
  },
);

it("keeps a streamed take when the speech socket drops and sends it as a recording", async () => {
  using microphone = capture();
  const sockets: EventTarget[] = [];
  const streamed: unknown[] = [];
  using _socket = stubGlobal(
    "WebSocket",
    class extends EventTarget {
      constructor() {
        super();
        sockets.push(this);
        queueMicrotask(() => this.dispatchEvent(new Event("open")));
      }
      send(data: unknown) {
        if (typeof data !== "string") streamed.push(data);
        else if (JSON.parse(data).type === "start")
          this.dispatchEvent(new MessageEvent("message", { data: '{"type":"ready"}' }));
      }
      close() {}
    },
  );
  const requests: Uint8Array[] = [];
  const fetch = globalThis.fetch;
  using _network = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const request = new Request(input, init);
    if (request.url.endsWith("/api/voice/status")) return Response.json(status);
    if (request.url.includes("/api/auth/websocket-ticket/"))
      return Response.json({ ticket: "stream-ticket", expiresAt: "2030-01-01T00:00:00.000Z" });
    if (request.url.endsWith("/api/voice/transcribe")) {
      requests.push(decodeSpeechPcmRequest(new Uint8Array(await request.arrayBuffer())).pcm);
      return Response.json({ text: "kept" });
    }
    return fetch(input, init);
  });
  const onError = vi.fn();
  const platform = createBrowserVoiceInputPlatform({
    getPrepared: () => prepared,
    hasAudioConsent: () => true,
    getStreamingEnabled: () => true,
    getTranscriptionOptions: () => DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
    getMicrophoneId: () => "",
    onLevel() {},
    onText() {},
    onError,
  });
  const commitDraft = vi.fn();
  const controller = new VoiceInputController({
    recorder: platform.recorder,
    retryFailedRecording: true,
    getTranscriber: () => platform.transcriber,
    requestPermission: async () => ({ granted: true, canAskAgain: true }),
    configureRecording: async () => {},
    releaseRecording: async () => platform.cancelRecording(),
    deleteRecording: platform.deleteRecording,
    readDraft: () => ({ ownerKey: "draft", text: "", selection: { start: 0, end: 0 } }),
    commitDraft,
    onStateChange() {},
  });
  using _controller = { [Symbol.dispose]: () => controller.dispose() };
  await controller.start();
  await vi.waitFor(() => expect(sockets).toHaveLength(1));
  microphone.feed(new Float32Array([0.1]));
  await vi.waitFor(() => expect(streamed).toHaveLength(1));
  sockets[0]!.dispatchEvent(new Event("close"));
  microphone.feed(new Float32Array([0.2]));
  expect(controller.currentState.phase).toBe("recording");
  await controller.stop();
  expect(onError).not.toHaveBeenCalled();
  expect(requests.map((pcm) => [...new Float32Array(pcm.slice().buffer)])).toEqual([
    [Math.fround(0.1), Math.fround(0.2)],
  ]);
  expect(commitDraft).toHaveBeenCalledWith("kept", { start: 4, end: 4 }, expect.any(Function));
});

it("falls back to batch upload when the speech socket drops while finishing or ticket setup fails", async () => {
  using microphone = capture();
  const sockets: EventTarget[] = [];
  let failTicket = false;
  let ticketRequests = 0;
  let failFirstBatch = true;
  let denyStatus = false;
  using _socket = stubGlobal(
    "WebSocket",
    class extends EventTarget {
      constructor() {
        super();
        sockets.push(this);
        queueMicrotask(() => this.dispatchEvent(new Event("open")));
      }
      revision = 0;
      send(data: unknown) {
        if (typeof data !== "string") {
          const revision = this.revision++;
          queueMicrotask(() =>
            this.dispatchEvent(
              new MessageEvent("message", { data: JSON.stringify({ type: "update", revision }) }),
            ),
          );
          return;
        }
        const message = JSON.parse(data) as { type: string };
        if (message.type === "start") {
          this.dispatchEvent(new MessageEvent("message", { data: '{"type":"ready"}' }));
        } else if (message.type === "finish") {
          // Drop the socket after Finish while waiting for the final transcript.
          queueMicrotask(() => this.dispatchEvent(new Event("close")));
        }
      }
      close() {}
    },
  );
  const requests: Uint8Array[] = [];
  const fetch = globalThis.fetch;
  using _network = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const request = new Request(input, init);
    if (request.url.endsWith("/api/voice/status")) {
      if (denyStatus) {
        return Response.json(
          {
            _tag: "EnvironmentScopeRequiredError",
            code: "insufficient_scope",
            requiredScope: "orchestration:operate",
            traceId: "trace-status-denied",
          },
          { status: 403 },
        );
      }
      return Response.json(status);
    }
    if (request.url.includes("/api/auth/websocket-ticket/")) {
      ticketRequests += 1;
      if (failTicket) return new Response(null, { status: 503 });
      return Response.json({ ticket: "stream-ticket", expiresAt: "2030-01-01T00:00:00.000Z" });
    }
    if (request.url.endsWith("/api/voice/transcribe")) {
      requests.push(decodeSpeechPcmRequest(new Uint8Array(await request.arrayBuffer())).pcm);
      if (failFirstBatch) {
        failFirstBatch = false;
        return new Response(null, { status: 503 });
      }
      return Response.json({ text: "recovered" });
    }
    return fetch(input, init);
  });
  const onError = vi.fn();
  const platform = createBrowserVoiceInputPlatform({
    getPrepared: () => prepared,
    hasAudioConsent: () => true,
    getStreamingEnabled: () => true,
    getTranscriptionOptions: () => DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
    getMicrophoneId: () => "",
    onLevel() {},
    onText() {},
    onError,
  });
  const commitDraft = vi.fn();
  const controller = new VoiceInputController({
    recorder: platform.recorder,
    retryFailedRecording: true,
    getTranscriber: () => platform.transcriber,
    requestPermission: async () => ({ granted: true, canAskAgain: true }),
    configureRecording: async () => {},
    releaseRecording: async () => platform.cancelRecording(),
    deleteRecording: platform.deleteRecording,
    readDraft: () => ({ ownerKey: "draft", text: "", selection: { start: 0, end: 0 } }),
    commitDraft,
    onStateChange() {},
  });
  using _controller = { [Symbol.dispose]: () => controller.dispose() };

  // Case 1: socket closes during streaming.finish(); fallback batch fails once, then Retry succeeds.
  await controller.start();
  await vi.waitFor(() => expect(sockets).toHaveLength(1));
  microphone.feed(new Float32Array([0.25]));
  await controller.stop();
  expect(controller.currentState.phase).toBe("error");
  expect(platform.recorder.uri).not.toBeNull();
  await controller.start();
  expect(controller.currentState.phase).toBe("idle");
  expect(commitDraft).toHaveBeenCalledWith("recovered", { start: 9, end: 9 }, expect.any(Function));
  expect(requests).toHaveLength(2);
  expect(ticketRequests).toBe(1);

  // Case 2: WebSocket ticket request fails during capture; recording keeps going and batch uploads on stop.
  failTicket = true;
  await controller.start();
  await vi.waitFor(() => expect(ticketRequests).toBe(2));
  microphone.feed(new Float32Array([0.5]));
  await controller.stop();
  expect(onError).not.toHaveBeenCalled();
  expect(controller.currentState.phase).toBe("idle");
  expect(requests).toHaveLength(3);
  expect([...new Float32Array(requests[2]!.slice().buffer)]).toEqual([Math.fround(0.5)]);

  // Case 3: confirmed host denial during startup ends capture immediately instead of falling back.
  denyStatus = true;
  await controller.start();
  await vi.waitFor(() => expect(onError).toHaveBeenCalledTimes(1));
  controller.cancel();
});

it("ends capture on a DPoP host credential refusal wrapped in RemoteEnvironmentAuthFetchError", async () => {
  using microphone = capture();
  let blockedError: ConnectionBlockedError | null = null;
  const fetch = globalThis.fetch;
  using _network = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const request = new Request(input, init);
    if (request.url.endsWith("/api/voice/transcribe")) {
      return Response.json({ text: "skew kept" });
    }
    return fetch(input, init);
  });
  const onError = vi.fn();
  const platform = createBrowserVoiceInputPlatform({
    getPrepared: () => {
      if (blockedError) {
        const error = new RemoteEnvironmentAuthFetchError({
          message: "Could not authorize the environment request.",
          cause: blockedError,
        });
        blockedError = null;
        throw error;
      }
      return prepared;
    },
    hasAudioConsent: () => true,
    getStreamingEnabled: () => false,
    getTranscriptionOptions: () => DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
    getMicrophoneId: () => "",
    onLevel() {},
    onText() {},
    onError,
  });
  const commitDraft = vi.fn();
  const controller = new VoiceInputController({
    recorder: platform.recorder,
    retryFailedRecording: true,
    getTranscriber: () => platform.transcriber,
    requestPermission: async () => ({ granted: true, canAskAgain: true }),
    configureRecording: async () => {},
    releaseRecording: async () => platform.cancelRecording(),
    deleteRecording: platform.deleteRecording,
    readDraft: () => ({ ownerKey: "draft", text: "", selection: { start: 0, end: 0 } }),
    commitDraft,
    onStateChange() {},
  });
  using _controller = { [Symbol.dispose]: () => controller.dispose() };

  // Clock-skew refusal is transient (not a permanent credential refusal) and keeps recording.
  blockedError = new ConnectionBlockedError({
    reason: "authentication",
    hop: "server",
    failureCause: "clock_skew",
    detail: "Clock skew",
  });
  await controller.start();
  microphone.feed(new Float32Array([0.2]));
  await controller.stop();
  expect(onError).not.toHaveBeenCalled();
  expect(commitDraft).toHaveBeenCalledWith("skew kept", { start: 9, end: 9 }, expect.any(Function));

  // Server credential refusal stops capture immediately.
  blockedError = new ConnectionBlockedError({
    reason: "authentication",
    hop: "server",
    detail: "Credential revoked",
  });
  await controller.start();
  await vi.waitFor(() => expect(onError).toHaveBeenCalledTimes(1));
  controller.cancel();
});

it("treats DPoP time_window 401 after HTTP retry as transient but ends capture on invalid_credential", async () => {
  using microphone = capture();
  const dpopPrepared = {
    ...prepared,
    httpAuthorization: {
      _tag: "Dpop" as const,
      accessToken: "initial-token",
      expiresAtEpochMs: 4_102_444_800_000,
    },
  };
  let statusMode: "time_window" | "invalid_credential" = "time_window";
  let statusRequests = 0;
  const authHeaders: Array<string | null> = [];
  const fetch = globalThis.fetch;
  using _network = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const request = new Request(input, init);
    if (request.url.endsWith("/api/voice/status")) {
      statusRequests += 1;
      authHeaders.push(request.headers.get("authorization"));
      return Response.json(
        {
          _tag: "EnvironmentAuthInvalidError",
          code: "auth_invalid",
          reason: "invalid_credential",
          ...(statusMode === "time_window" ? { dpopFailureReason: "time_window" } : {}),
          traceId: `trace-${statusMode}-${statusRequests}`,
        },
        { status: 401 },
      );
    }
    if (request.url.endsWith("/api/voice/transcribe")) {
      return Response.json({ text: "http skew kept" });
    }
    return fetch(input, init);
  });
  const onError = vi.fn();
  const platform = createBrowserVoiceInputPlatform({
    getPrepared: () => dpopPrepared,
    hasAudioConsent: () => true,
    getStreamingEnabled: () => false,
    getTranscriptionOptions: () => DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
    getMicrophoneId: () => "",
    onLevel() {},
    onText() {},
    onError,
  });
  const commitDraft = vi.fn();
  const controller = new VoiceInputController({
    recorder: platform.recorder,
    retryFailedRecording: true,
    getTranscriber: () => platform.transcriber,
    requestPermission: async () => ({ granted: true, canAskAgain: true }),
    configureRecording: async () => {},
    releaseRecording: async () => platform.cancelRecording(),
    deleteRecording: platform.deleteRecording,
    readDraft: () => ({ ownerKey: "draft", text: "", selection: { start: 0, end: 0 } }),
    commitDraft,
    onStateChange() {},
  });
  using _controller = { [Symbol.dispose]: () => controller.dispose() };

  // Two 401 time_window responses exercise the DPoP renewal retry and still fall back to batch.
  await controller.start();
  await vi.waitFor(() => expect(statusRequests).toBe(2));
  expect(authHeaders).toEqual(["DPoP initial-token", "DPoP renewed-token"]);
  microphone.feed(new Float32Array([0.25]));
  await controller.stop();
  expect(onError).not.toHaveBeenCalled();
  expect(commitDraft).toHaveBeenCalledWith(
    "http skew kept",
    { start: 14, end: 14 },
    expect.any(Function),
  );

  // Two 401 invalid_credential responses without time_window represent a host refusal and stop capture.
  statusMode = "invalid_credential";
  await controller.start();
  await vi.waitFor(() => expect(statusRequests).toBe(4));
  await vi.waitFor(() => expect(onError).toHaveBeenCalledTimes(1));
  controller.cancel();
});

it("keeps recording on a transient cloud-key failure but stops on missing key or denial", async () => {
  using microphone = capture();
  let keyMode: "transient" | "missing" | "denied" = "transient";
  const uploads: Uint8Array[] = [];
  const fetch = globalThis.fetch;
  using _network = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const request = new Request(input, init);
    if (request.url.endsWith("/api/voice/cloud/keys")) {
      if (keyMode === "transient") return new Response(null, { status: 503 });
      if (keyMode === "missing") {
        return Response.json({
          openai: false,
          xai: false,
        });
      }
      return Response.json(
        {
          _tag: "EnvironmentScopeRequiredError",
          code: "insufficient_scope",
          requiredScope: "orchestration:operate",
          traceId: "trace-cloud-denied",
        },
        { status: 403 },
      );
    }
    if (request.url.endsWith("/api/voice/cloud/openai/transcribe")) {
      uploads.push(decodeSpeechPcmRequest(new Uint8Array(await request.arrayBuffer())).pcm);
      return Response.json({ text: "cloud kept" });
    }
    return fetch(input, init);
  });
  const onError = vi.fn();
  const platform = createBrowserVoiceInputPlatform({
    getPrepared: () => prepared,
    cloudProvider: "openai",
    hasAudioConsent: () => true,
    getStreamingEnabled: () => false,
    getTranscriptionOptions: () => DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
    getMicrophoneId: () => "",
    onLevel() {},
    onText() {},
    onError,
  });
  const commitDraft = vi.fn();
  const controller = new VoiceInputController({
    recorder: platform.recorder,
    retryFailedRecording: true,
    getTranscriber: () => platform.transcriber,
    requestPermission: async () => ({ granted: true, canAskAgain: true }),
    configureRecording: async () => {},
    releaseRecording: async () => platform.cancelRecording(),
    deleteRecording: platform.deleteRecording,
    readDraft: () => ({ ownerKey: "draft", text: "", selection: { start: 0, end: 0 } }),
    commitDraft,
    onStateChange() {},
  });
  using _controller = { [Symbol.dispose]: () => controller.dispose() };

  await controller.start();
  microphone.feed(new Float32Array([0.3]));
  await controller.stop();
  expect(onError).not.toHaveBeenCalled();
  expect(uploads).toHaveLength(1);
  expect(commitDraft).toHaveBeenCalledWith(
    "cloud kept",
    { start: 10, end: 10 },
    expect.any(Function),
  );

  keyMode = "missing";
  await controller.start();
  await vi.waitFor(() => expect(onError).toHaveBeenCalledTimes(1));
  controller.cancel();

  keyMode = "denied";
  await controller.start();
  await vi.waitFor(() => expect(onError).toHaveBeenCalledTimes(2));
  controller.cancel();
});
