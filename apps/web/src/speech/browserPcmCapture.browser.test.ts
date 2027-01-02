import { expect, it, vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";
import { createBrowserPcmCapture } from "./browserPcmCapture";
import { requestMicrophone } from "./requestMicrophone";
import { fakeTimers, stubGlobal } from "../../test/render";

/** Real audio graphs fed by a synthetic microphone, so only the device itself is fake. */
async function setupCapture() {
  // Audio contexts run only after a user gesture, which the microphone button provides.
  await userEvent.click(document.body);
  const source = new AudioContext();
  const streams: MediaStream[] = [];
  const resources = new AsyncDisposableStack();
  resources.defer(() => source.close());
  const microphone = resources.use(
    vi.spyOn(navigator.mediaDevices, "getUserMedia").mockImplementation(async () => {
      const { stream } = source.createMediaStreamDestination();
      streams.push(stream);
      return stream;
    }),
  );
  const contexts = resources.use(vi.spyOn(window, "AudioContext"));
  const addModule = resources.use(vi.spyOn(AudioWorklet.prototype, "addModule"));
  const onLevel = vi.fn();
  const onError = vi.fn();
  const capture = createBrowserPcmCapture(
    { getMicrophoneId: () => "", onLevel, onError },
    async () => ({ locale: "en", transcribe: async () => "" }),
  );
  resources.defer(() => capture.dispose());
  return {
    capture,
    microphone,
    addModule,
    onError,
    streams,
    contexts: () => contexts.mock.instances as AudioContext[],
    contextConstructor: contexts,
    prepare: async (signal = new AbortController().signal) => {
      await capture.transcriber.prepare({ signal });
      return capture.recorder.prepareToRecordAsync(signal);
    },
    hearAudio: async () => {
      onLevel.mockClear();
      capture.recorder.record();
      await vi.waitFor(() => expect(onLevel).toHaveBeenCalled());
    },
    [Symbol.asyncDispose]: () => resources.disposeAsync(),
  };
}
const ended = (stream: MediaStream | undefined) =>
  stream?.getTracks().every((track) => track.readyState === "ended");

it("records again through the same silent context, with the microphone released in between", async () => {
  await using test = await setupCapture();
  await test.prepare();
  const [context] = test.contexts();
  expect(context).toHaveProperty("sinkId.type", "none");
  await test.hearAudio();
  await test.capture.recorder.stop();
  expect(test.capture.recorder.uri).not.toBeNull();
  expect(ended(test.streams[0])).toBe(true);
  await vi.waitFor(() => expect(context?.state).toBe("suspended"));

  await test.prepare();
  await test.hearAudio();
  test.capture.cancelRecording();
  expect(ended(test.streams[1])).toBe(true);
  expect(test.contexts()).toHaveLength(1);
  expect(test.addModule).toHaveBeenCalledOnce();

  test.capture.dispose();
  await vi.waitFor(() => expect(context?.state).toBe("closed"));
});

it("loads the worklet while the microphone opens, and releases a microphone granted after it fails", async () => {
  await using test = await setupCapture();
  const granted = Promise.withResolvers<MediaStream>();
  const module = Promise.withResolvers<void>();
  test.microphone.mockReturnValueOnce(granted.promise);
  test.addModule.mockReturnValueOnce(module.promise);
  const failed = expect(test.prepare()).rejects.toThrow("worklet unavailable");
  await vi.waitFor(() => expect(test.microphone).toHaveBeenCalledOnce());
  expect(test.addModule).toHaveBeenCalledOnce();
  module.reject(new Error("worklet unavailable"));
  await failed;
  const late = new AudioContext();
  const { stream } = late.createMediaStreamDestination();
  granted.resolve(stream);
  await vi.waitFor(() => expect(ended(stream)).toBe(true));
  await late.close();

  await test.prepare();
  await test.hearAudio();
  expect(test.addModule).toHaveBeenCalledTimes(2);
});

it("replaces a context that closed between recordings", async () => {
  await using test = await setupCapture();
  await test.prepare();
  test.capture.cancelRecording();
  await test.contexts()[0]?.close();
  await test.prepare();
  await test.hearAudio();
  expect(test.contexts()).toHaveLength(2);
});

it("records where the browser rejects a silent output", async () => {
  await using test = await setupCapture();
  test.contextConstructor.mockImplementationOnce(function () {
    throw new TypeError("unsupported sinkId");
  });
  await test.prepare();
  await test.hearAudio();
});

it("reports a microphone that disconnects while the worklet loads", async () => {
  await using test = await setupCapture();
  const module = Promise.withResolvers<void>();
  test.addModule.mockReturnValueOnce(module.promise);
  const failed = expect(test.prepare()).rejects.toThrow("The microphone disconnected.");
  await vi.waitFor(() => expect(test.streams).toHaveLength(1));
  test.streams[0]?.getTracks().forEach((track) => track.stop());
  module.resolve();
  await failed;
  expect(test.onError).toHaveBeenCalledWith(
    expect.objectContaining({
      message: "The microphone disconnected.",
      code: "microphone-disconnected",
    }),
  );
});

it("records from the chosen microphone, cancels an unanswered prompt, and stops a late stream", async () => {
  let grantPermission!: (media: MediaStream) => void;
  const permission = new Promise<MediaStream>((resolve) => {
    grantPermission = resolve;
  });
  using microphone = vi.spyOn(navigator.mediaDevices, "getUserMedia").mockReturnValue(permission);
  const capture = createBrowserPcmCapture(
    {
      getMicrophoneId: async () => "blue-yeti",
      onLevel: vi.fn(),
      onError: vi.fn(),
    },
    async () => ({ locale: "en", transcribe: async () => "" }),
  );
  const abort = new AbortController();
  await capture.transcriber.prepare({ signal: abort.signal });
  const rejected = vi.fn();
  const preparing = capture.recorder.prepareToRecordAsync(abort.signal).catch(rejected);
  await vi.waitFor(() =>
    expect(microphone).toHaveBeenCalledExactlyOnceWith({
      audio: { deviceId: { exact: "blue-yeti" } },
    }),
  );
  abort.abort();
  const stop = vi.fn();
  try {
    await vi.waitFor(() => expect(rejected).toHaveBeenCalledWith(abort.signal.reason));
  } finally {
    grantPermission({ getTracks: () => [{ stop }] } as unknown as MediaStream);
    await preparing;
  }
  await vi.waitFor(() => expect(stop).toHaveBeenCalledOnce());
});

it("falls back to the system default when the saved microphone is gone, and reports other failures", async () => {
  const media = {} as MediaStream;
  using microphone = vi
    .spyOn(navigator.mediaDevices, "getUserMedia")
    .mockRejectedValueOnce(new DOMException("gone", "OverconstrainedError"))
    .mockResolvedValueOnce(media);
  await expect(requestMicrophone("blue-yeti")).resolves.toBe(media);
  expect(microphone).toHaveBeenLastCalledWith({ audio: true });

  const denied = new DOMException("denied", "NotAllowedError");
  microphone.mockRejectedValueOnce(denied);
  await expect(requestMicrophone("blue-yeti")).rejects.toBe(denied);
  expect(microphone).toHaveBeenCalledTimes(3);
});

async function recordingMicrophone(
  setup: {
    muted?: boolean;
    onWorkletLoad?: (track: EventTarget & { muted: boolean }) => void;
  } = {},
) {
  const resources = new DisposableStack();
  const track = Object.assign(new EventTarget(), {
    stop: vi.fn(),
    muted: setup.muted ?? false,
    readyState: "live",
  });
  let context: (EventTarget & { state: AudioContextState }) | undefined;
  type Port = {
    onmessage?: (event: { data: Float32Array | "stopped" | "sound" | "silence" }) => void;
    postMessage: (message: string) => void;
    close: () => void;
  };
  let port: Port | undefined;
  let captured: "sound" | "silence" = "silence";
  resources.use(
    stubGlobal(
      "AudioContext",
      class extends EventTarget {
        state: AudioContextState = "suspended";
        audioWorklet = { addModule: async () => setup.onWorkletLoad?.(track) };
        constructor() {
          super();
          context = this;
        }
        createMediaStreamSource() {
          return { connect() {}, disconnect() {} };
        }
        suspend = async () => {
          this.state = "suspended";
        };
        resume = async () => {
          this.state = "running";
          this.dispatchEvent(new Event("statechange"));
        };
        close = async () => {};
      },
    ),
  );
  resources.use(
    stubGlobal(
      "AudioWorkletNode",
      class {
        port: Port = {
          postMessage: (message) => {
            if (message === "stop") this.port.onmessage?.({ data: "stopped" });
            if (message === "check-sound") this.port.onmessage?.({ data: captured });
          },
          close() {},
        };
        constructor() {
          port = this.port;
        }
        connect() {}
        disconnect() {}
      },
    ),
  );
  resources.use(
    vi
      .spyOn(navigator.mediaDevices, "getUserMedia")
      .mockResolvedValue({ getTracks: () => [track] } as unknown as MediaStream),
  );
  const onError = vi.fn();
  const capture = createBrowserPcmCapture(
    { getMicrophoneId: async () => "default", onLevel: vi.fn(), onError },
    async () => ({ locale: "en", transcribe: async () => "" }),
  );
  const abort = new AbortController();
  resources.use(fakeTimers());
  await capture.transcriber.prepare({ signal: abort.signal });
  await capture.recorder.prepareToRecordAsync(abort.signal);
  capture.recorder.record();
  resources.defer(() => capture.cancelRecording());
  return {
    track,
    context: context!,
    onError,
    cancel: capture.cancelRecording,
    recorder: capture.recorder,
    speak: (samples: number, amplitude = 0) => {
      captured = amplitude === 0 ? "silence" : "sound";
      port!.onmessage?.({ data: new Float32Array(samples).fill(amplitude) });
    },
    deliverLate: (samples: number, amplitude: number) =>
      port!.onmessage?.({ data: new Float32Array(samples).fill(amplitude) }),
    [Symbol.dispose]: () => resources.dispose(),
  };
}

it("reports a failure when the microphone track mutes mid-recording", async () => {
  using microphone = await recordingMicrophone();
  microphone.track.dispatchEvent(new Event("mute"));
  vi.advanceTimersByTime(600);
  // A busy page receives sound from before the mute late.
  microphone.deliverLate(1_600, 0.1);
  expect(microphone.onError).not.toHaveBeenCalled();
  vi.advanceTimersByTime(400);
  expect(microphone.onError).toHaveBeenCalledExactlyOnceWith(
    expect.objectContaining({ code: "microphone-disconnected" }),
  );
});

it.each([
  ["is already muted when the stream arrives", { muted: true }],
  [
    "mutes while the worklet module loads",
    {
      onWorkletLoad: (track: EventTarget & { muted: boolean }) => {
        track.muted = true;
        track.dispatchEvent(new Event("mute"));
      },
    },
  ],
])("reports a failure when the microphone track %s", async (_, setup) => {
  using microphone = await recordingMicrophone(setup);
  vi.advanceTimersByTime(1_000);
  expect(microphone.onError).toHaveBeenCalledExactlyOnceWith(
    expect.objectContaining({ code: "microphone-disconnected" }),
  );
});

it("keeps recording when a track flagged as muted still delivers audio", async () => {
  using microphone = await recordingMicrophone({ muted: true });
  for (let elapsed = 0; elapsed < 3_000; elapsed += 100) {
    microphone.speak(1_600, 0.1);
    vi.advanceTimersByTime(100);
  }
  expect(microphone.onError).not.toHaveBeenCalled();
});

it("keeps speech from both sides of a brief mute, and reports a track that ends at once", async () => {
  using microphone = await recordingMicrophone();
  microphone.speak(1_600);
  microphone.track.dispatchEvent(new Event("mute"));
  microphone.track.dispatchEvent(new Event("unmute"));
  vi.advanceTimersByTime(5_000);
  microphone.speak(800);
  expect(microphone.onError).not.toHaveBeenCalled();
  await microphone.recorder.stop();
  const saved = await fetch(microphone.recorder.uri!).then((response) => response.arrayBuffer());
  expect(saved.byteLength).toBe(2_400 * Float32Array.BYTES_PER_ELEMENT);

  using ending = await recordingMicrophone();
  ending.track.dispatchEvent(new Event("ended"));
  expect(ending.onError).toHaveBeenCalledExactlyOnceWith(
    expect.objectContaining({ code: "microphone-disconnected" }),
  );
});

it("reports a failure when the audio context stops running mid-recording", async () => {
  using microphone = await recordingMicrophone();
  microphone.context.state = "suspended";
  microphone.context.dispatchEvent(new Event("statechange"));
  await vi.waitFor(() => expect(microphone.onError).toHaveBeenCalled());
});

it("stays quiet when its own cleanup closes the audio context", async () => {
  using microphone = await recordingMicrophone();
  microphone.cancel();
  microphone.context.state = "closed";
  microphone.context.dispatchEvent(new Event("statechange"));
  expect(microphone.onError).not.toHaveBeenCalled();
});
