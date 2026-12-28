import {
  VoiceTranscriptionError,
  type PreparedVoiceTranscription,
  type VoiceRecorder,
  type VoiceStreamingSession,
  type VoiceInputFailure,
  type VoiceTranscriptionOptions,
} from "@t3tools/client-runtime/voice-input";
import * as Schema from "effect/Schema";
import { requestMicrophone } from "./requestMicrophone";
import workletUrl from "./pcmWorklet.ts?worker&url";
import { msg } from "gt-react";
import {
  messageFromError,
  translatableError,
  translatableMessage,
} from "@t3tools/client-runtime/errors";

const isVoiceTranscriptionError = Schema.is(VoiceTranscriptionError);

/** A track can mute for a moment (a device renegotiating) and recover with the take intact. */
const MUTE_GRACE_MS = 1_000;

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
    readonly onError: (failure: VoiceInputFailure) => void;
  },
  prepare: (
    options: VoiceTranscriptionOptions,
    canStream: () => boolean,
    /** Settles once audio flows, or once it never will; `canStream` tells which. */
    recording: Promise<void>,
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
  let signal: AbortSignal | undefined;
  let stopAcceptingAudio: (() => void) | undefined;
  let feed: ((pcm: Float32Array) => void) | undefined;
  let recordingStarted: (() => void) | undefined;
  let stateListener: AbortController | undefined;
  let muteTimeout: ReturnType<typeof setTimeout> | undefined;
  let checkingMute = false;
  let onRecord: (() => void) | undefined;
  let stopped:
    | { readonly resolve: () => void; readonly reject: (error: Error) => void }
    | undefined;

  const cleanupCapture = () => {
    stateListener?.abort();
    stateListener = undefined;
    clearTimeout(muteTimeout);
    muteTimeout = undefined;
    source?.disconnect();
    source = undefined;
    checkingMute = false;
    onRecord = undefined;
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
    recordingStarted?.();
    recordingStarted = undefined;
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
    prepareToRecordAsync: async (captureSignal = signal) => {
      if (!captureSignal) throw translatableError(msg("Voice transcription is not prepared."));
      signal = captureSignal;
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
        const onTrackSilenced = () => {
          clearTimeout(muteTimeout);
          muteTimeout = undefined;
          checkingMute = false;
          if (captureSignal.aborted) return;
          input.onError({
            ...translatableMessage(msg("The microphone disconnected.")),
            code: "microphone-disconnected",
          });
        };
        let recording = false;
        const onTrackMuted = () => {
          // Until recording starts no samples arrive that could show the flag is wrong.
          if (!recording || muteTimeout !== undefined) return;
          muteTimeout = setTimeout(() => {
            muteTimeout = undefined;
            checkingMute = true;
            // Only the audio thread knows when sound was captured; a busy page gets chunks late.
            // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
            worklet?.port.postMessage("check-sound");
          }, MUTE_GRACE_MS);
        };
        onRecord = () => {
          recording = true;
          // No event fires for a state the track already had.
          if (captured.getTracks().some((track) => track.muted)) onTrackMuted();
        };
        for (const track of captured.getTracks()) {
          track.addEventListener("ended", onTrackSilenced, { once: true });
          // A muted track stays live and usually delivers only silence, but Windows can flag a
          // microphone that still delivers sound.
          track.addEventListener("mute", onTrackMuted);
          track.addEventListener("unmute", () => {
            clearTimeout(muteTimeout);
            muteTimeout = undefined;
            checkingMute = false;
          });
          if (track.readyState === "ended") onTrackSilenced();
        }
        captureSignal.throwIfAborted();
        if (captured.getTracks().some((track) => track.readyState === "ended")) {
          const error = translatableError(msg("The microphone disconnected."));
          input.onError({ ...messageFromError(error), code: "microphone-disconnected" });
          throw error;
        }
        const node = new AudioWorkletNode(context, "t3-pcm-capture", { channelCount: 1 });
        worklet = node;
        node.port.onmessage = ({
          data,
        }: MessageEvent<Float32Array<ArrayBuffer> | number | "stopped" | "sound" | "silence">) => {
          if (captureSignal.aborted) return;
          if (data === "sound" || data === "silence") {
            if (checkingMute && data === "silence") onTrackSilenced();
            checkingMute = false;
            return;
          }
          if (data === "stopped") {
            stopped?.resolve();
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
          const error = translatableError(msg("Microphone processing failed."));
          stopped?.reject(error);
          input.onError({ ...messageFromError(error), code: "microphone-failed" });
        };
        source = context.createMediaStreamSource(captured);
        source.connect(node);
        // The processor emits silence, keeping the graph active without microphone playback.
        node.connect(context.destination);
        await Promise.race([context.resume(), cancelled.promise]);
        captureSignal.throwIfAborted();
        // The reused context is suspended between recordings. Listen only for this take.
        stateListener = new AbortController();
        context.addEventListener(
          "statechange",
          () => {
            if (audioContext !== context || context.state === "running") return;
            const error = translatableError(msg("Microphone processing failed."));
            stopped?.reject(error);
            input.onError({ ...messageFromError(error), code: "microphone-failed" });
          },
          { signal: stateListener.signal },
        );
      } catch (error) {
        opening.abort(error);
        // Only a context that started a recording is known to work, so a failed start never keeps one.
        dispose();
        throw error;
      } finally {
        captureSignal.removeEventListener("abort", onAbort);
      }
    },
    record: () => {
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
      worklet?.port.postMessage("start");
      onRecord?.();
      recordingStarted?.();
      recordingStarted = undefined;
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
        () => stopped?.reject(translatableError(msg("Microphone capture did not stop."))),
        5_000,
      );
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
      worklet.port.postMessage("stop");
      try {
        await pending;
        if (chunks.length) {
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
        const recording = Promise.withResolvers<void>();
        recordingStarted = recording.resolve;
        options.signal.addEventListener("abort", () => recording.resolve(), { once: true });
        let streaming: VoiceStreamingSession | undefined;
        let streamLost = false;
        const loseStream = () => {
          streamLost = true;
          if (!streaming) return;
          streaming = undefined;
          feed = undefined;
        };
        let destination: PreparedBrowserTranscription | undefined;
        const pending = prepare(options, canStream, recording.promise, loseStream)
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
              ...(isVoiceTranscriptionError(cause)
                ? messageFromError(cause)
                : translatableMessage(msg("Could not prepare voice transcription."))),
              cause,
            });
            if (canStream()) input.onError(messageFromError(error));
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
