import {
  VoiceTranscriptionError,
  type PreparedVoiceTranscription,
  type VoiceRecorder,
  type VoiceStreamingSession,
  type VoiceInputErrorCode,
  type VoiceTranscriptionOptions,
} from "@t3tools/client-runtime/voice-input";
import * as Schema from "effect/Schema";
import { requestMicrophone } from "./requestMicrophone";
import workletUrl from "./pcmWorklet.ts?worker&url";
import { msg } from "gt-react";
import { m } from "../i18n/messages";

const isVoiceTranscriptionError = Schema.is(VoiceTranscriptionError);

type PreparedBrowserTranscription = PreparedVoiceTranscription & {
  readonly streaming?: VoiceStreamingSession & { readonly feed: (pcm: Float32Array) => void };
};

// lib.dom does not type AudioContext sink selection yet.
const withoutOutputDevice: AudioContextOptions & { readonly sinkId: { readonly type: "none" } } = {
  sinkId: { type: "none" },
};

/** Capture plays nothing, and opening an output device can stall macOS startup by over 400 ms. */
function createCaptureContext(): AudioContext {
  try {
    return new AudioContext(withoutOutputDevice);
  } catch {
    return new AudioContext();
  }
}

export function createBrowserPcmCapture(
  input: {
    readonly getMicrophoneId: () => string | Promise<string>;
    readonly onLevel: (level: number) => void;
    readonly onDurationLimit: () => void;
    readonly onError: (message: string, code?: VoiceInputErrorCode) => void;
  },
  prepare: (
    options: VoiceTranscriptionOptions,
    canStream: () => boolean,
    /** The live stream failed; the kept audio is transcribed as a recording instead. */
    loseStream: () => void,
  ) => Promise<PreparedBrowserTranscription>,
) {
  let stream: MediaStream | undefined;
  let recordingUri: string | null = null;
  let chunks: Float32Array<ArrayBuffer>[] = [];
  /** Outlives a recording, suspended and with its worklet loaded, so the next one starts faster. */
  let audioContext: AudioContext | undefined;
  let source: MediaStreamAudioSourceNode | undefined;
  let worklet: AudioWorkletNode | undefined;
  let durationTimer: ReturnType<typeof setTimeout> | undefined;
  let signal: AbortSignal | undefined;
  let stopAcceptingAudio: (() => void) | undefined;
  let feed: ((pcm: Float32Array) => void) | undefined;
  let stopped:
    | { readonly resolve: () => void; readonly reject: (error: Error) => void }
    | undefined;

  const cleanupCapture = () => {
    if (durationTimer) clearTimeout(durationTimer);
    durationTimer = undefined;
    source?.disconnect();
    source = undefined;
    worklet?.disconnect();
    // A disconnected processor keeps running in a reused context until it is told to stop.
    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
    worklet?.port.postMessage("stop");
    worklet?.port.close();
    worklet = undefined;
    stream?.getTracks().forEach((track) => track.stop());
    stream = undefined;
    void audioContext?.suspend().catch(() => {});
    stopped?.resolve();
    stopped = undefined;
    chunks = [];
    stopAcceptingAudio?.();
    stopAcceptingAudio = undefined;
    feed = undefined;
    input.onLevel(0);
  };

  const dispose = () => {
    cleanupCapture();
    void audioContext?.close().catch(() => {});
    audioContext = undefined;
  };

  const recorder: VoiceRecorder = {
    get uri() {
      return recordingUri;
    },
    prepareToRecordAsync: async () => {
      const captureSignal = signal;
      if (!captureSignal) throw new Error(m(msg("Voice transcription is not prepared.")));
      captureSignal.throwIfAborted();
      if (recordingUri) URL.revokeObjectURL(recordingUri);
      recordingUri = null;
      chunks = [];
      const opening = new AbortController();
      const cancelled = Promise.withResolvers<never>();
      void cancelled.promise.catch(() => {});
      const onAbort = () => {
        opening.abort(captureSignal.reason);
        cancelled.reject(captureSignal.reason);
      };
      captureSignal.addEventListener("abort", onAbort, { once: true });
      const openMicrophone = async () => {
        const microphoneId = await input.getMicrophoneId();
        opening.signal.throwIfAborted();
        const media = await requestMicrophone(microphoneId, opening.signal);
        if (opening.signal.aborted) {
          media.getTracks().forEach((track) => track.stop());
          opening.signal.throwIfAborted();
        }
        stream = media;
        return media;
      };
      try {
        let loadingWorklet: Promise<void> | undefined;
        if (!audioContext || audioContext.state === "closed") {
          audioContext = createCaptureContext();
          loadingWorklet = audioContext.audioWorklet.addModule(workletUrl);
        }
        const context = audioContext;
        const [captured] = await Promise.race([
          Promise.all([openMicrophone(), loadingWorklet]),
          cancelled.promise,
        ]);
        captureSignal.throwIfAborted();
        if (captured.getTracks().some((track) => track.readyState === "ended")) {
          const message = m(msg("The microphone disconnected."));
          input.onError(message, "microphone-disconnected");
          throw new Error(message);
        }
        const node = new AudioWorkletNode(context, "t3-pcm-capture", { channelCount: 1 });
        worklet = node;
        node.port.onmessage = ({
          data,
        }: MessageEvent<Float32Array<ArrayBuffer> | number | "stopped" | "limit">) => {
          if (captureSignal.aborted) return;
          if (data === "stopped") {
            stopped?.resolve();
            return;
          }
          if (data === "limit") {
            input.onDurationLimit();
            return;
          }
          if (typeof data === "number") {
            input.onLevel(data);
            return;
          }
          // Kept while streaming too, so a dropped stream still leaves the take to send.
          chunks.push(data);
          feed?.(data);
        };
        node.onprocessorerror = () => {
          stopped?.reject(new Error(m(msg("Microphone processing failed."))));
          input.onError(m(msg("Microphone processing failed.")), "microphone-failed");
        };
        for (const track of captured.getTracks())
          track.addEventListener(
            "ended",
            () => input.onError(m(msg("The microphone disconnected.")), "microphone-disconnected"),
            {
              once: true,
            },
          );
        source = context.createMediaStreamSource(captured);
        source.connect(node);
        // The processor emits silence, keeping the graph active without microphone playback.
        node.connect(context.destination);
        await Promise.race([context.resume(), cancelled.promise]);
        captureSignal.throwIfAborted();
      } catch (error) {
        opening.abort(error);
        // Only a context that started a recording is known to work, so a failed start never keeps one.
        dispose();
        throw error;
      } finally {
        captureSignal.removeEventListener("abort", onAbort);
      }
    },
    record: ({ forDuration }) => {
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
      worklet?.port.postMessage("start");
      durationTimer = setTimeout(input.onDurationLimit, forDuration * 1_000);
    },
    stop: async () => {
      if (!worklet) return;
      if (signal?.aborted) {
        cleanupCapture();
        return;
      }
      const pending = new Promise<void>((resolve, reject) => {
        stopped = { resolve, reject };
      });
      const timeout = setTimeout(
        () => stopped?.reject(new Error(m(msg("Microphone capture did not stop.")))),
        5_000,
      );
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
      worklet.port.postMessage("stop");
      try {
        await pending;
        if (!feed && chunks.length) {
          const blob = new Blob(chunks, { type: "application/octet-stream" });
          recordingUri = URL.createObjectURL(blob);
        }
      } finally {
        clearTimeout(timeout);
        cleanupCapture();
      }
    },
  };

  return {
    recorder,
    cancelRecording: cleanupCapture,
    dispose,
    deleteRecording: (uri: string) => {
      URL.revokeObjectURL(uri);
      if (recordingUri === uri) recordingUri = null;
    },
    transcriber: {
      prepare: async (options: VoiceTranscriptionOptions): Promise<PreparedVoiceTranscription> => {
        signal = options.signal;
        let acceptingAudio = true;
        stopAcceptingAudio = () => {
          acceptingAudio = false;
        };
        const canStream = () => acceptingAudio && !options.signal.aborted;
        let streaming: VoiceStreamingSession | undefined;
        let streamLost = false;
        const loseStream = () => {
          streamLost = true;
          if (!streaming) return;
          streaming = undefined;
          feed = undefined;
        };
        let destination: PreparedBrowserTranscription | undefined;
        const pending = prepare(options, canStream, loseStream)
          .then((prepared) => {
            options.signal.throwIfAborted();
            destination = prepared;
            if (canStream() && prepared.streaming && !streamLost) {
              streaming = prepared.streaming;
              feed = prepared.streaming.feed;
              for (const chunk of chunks) feed(chunk);
            }
            return prepared;
          })
          .catch((cause: unknown) => {
            const error = new VoiceTranscriptionError({
              code: "preparation-failed",
              message: isVoiceTranscriptionError(cause)
                ? cause.message
                : m(msg("Could not prepare voice transcription.")),
              cause,
            });
            if (canStream()) input.onError(error.message);
            throw error;
          });
        void pending.catch(() => {});
        return {
          get locale() {
            return destination?.locale ?? "auto";
          },
          get streaming() {
            return streaming;
          },
          async transcribe(uri, transcriptionOptions) {
            const prepared = await pending;
            return prepared.transcribe(uri, transcriptionOptions);
          },
        };
      },
    },
  };
}
