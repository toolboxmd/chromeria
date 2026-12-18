import { type M, msg } from "gt-react";

import { clampVoiceSpeed } from "./promachosVoiceDspConstants";
import workletUrl from "./promachosVoiceWorklet.ts?worker&url";

export interface PromachosDuplexAudioCallbacks {
  readonly onCapturePcm16: (pcm16: ArrayBuffer) => void;
  readonly onLevels: (levels: { readonly mic: number; readonly assistant: number }) => void;
  readonly onError: (message: string) => void;
}

export interface PromachosDuplexAudioSession {
  readonly pushPlaybackPcm24k: (pcm24k: ArrayBuffer) => void;
  readonly drainPlayback: () => void;
  readonly flushPlayback: () => void;
  readonly setSpeed: (speed: number) => void;
  readonly setMuted: (muted: boolean) => void;
  readonly dispose: () => void;
}

export interface StartPromachosDuplexAudioOptions {
  readonly speed: number;
  readonly deviceId?: string | undefined;
  readonly signal?: AbortSignal | undefined;
  readonly callbacks: PromachosDuplexAudioCallbacks;
  readonly resolve: M;
}

function stopAllTracks(media: MediaStream): void {
  for (const track of media.getTracks()) {
    try {
      track.stop();
    } catch {
      // ignore track stop errors during teardown
    }
  }
}

async function openVoiceMicrophone(deviceId?: string, signal?: AbortSignal): Promise<MediaStream> {
  if (!navigator.mediaDevices?.getUserMedia) {
    throw new Error("Microphone capture is unavailable in this browser.");
  }
  const baseAudio: MediaTrackConstraints = {
    echoCancellation: true,
    noiseSuppression: true,
    autoGainControl: true,
    channelCount: 1,
  };
  if (deviceId) {
    try {
      return await navigator.mediaDevices.getUserMedia({
        audio: { ...baseAudio, deviceId: { exact: deviceId } },
      });
    } catch (error) {
      if (
        signal?.aborted ||
        !(error instanceof DOMException) ||
        (error.name !== "NotFoundError" && error.name !== "OverconstrainedError")
      )
        throw error;
    }
  }
  return await navigator.mediaDevices.getUserMedia({ audio: baseAudio });
}

/**
 * Starts a dedicated output-capable Web Audio duplex session for Promachos voice calls.
 * Must be invoked directly inside the user click gesture so `AudioContext.resume()` succeeds.
 * Intentionally does NOT reuse `browserPcmCapture.ts`'s `sinkId: { type: "none" }` context.
 */
export async function startPromachosDuplexAudio(
  options: StartPromachosDuplexAudioOptions,
): Promise<PromachosDuplexAudioSession> {
  if (options.signal?.aborted) {
    throw new Error("Voice audio session was cancelled.");
  }

  // Create and resume the dedicated output-capable AudioContext synchronously in the gesture.
  const audioContext = new AudioContext();
  const resumePromise = audioContext.resume();

  let stream: MediaStream | undefined;
  let streamStopped = false;
  let source: MediaStreamAudioSourceNode | undefined;
  let worklet: AudioWorkletNode | undefined;
  let disposed = false;

  const stopStreamOnce = (media: MediaStream) => {
    if (streamStopped) return;
    streamStopped = true;
    stopAllTracks(media);
  };

  const dispose = () => {
    if (disposed) return;
    disposed = true;
    options.signal?.removeEventListener("abort", dispose);
    if (typeof window !== "undefined") {
      window.removeEventListener("pagehide", dispose);
      window.removeEventListener("beforeunload", dispose);
    }
    try {
      source?.disconnect();
    } catch {
      // ignore disconnect errors during teardown
    }
    source = undefined;
    try {
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
      worklet?.port.postMessage({ type: "stop" });
      worklet?.port.close();
      worklet?.disconnect();
    } catch {
      // ignore worklet teardown errors
    }
    worklet = undefined;
    if (stream) {
      stopStreamOnce(stream);
      stream = undefined;
    }
    void audioContext.close().catch(() => {});
  };

  options.signal?.addEventListener("abort", dispose, { once: true });
  if (typeof window !== "undefined") {
    window.addEventListener("pagehide", dispose, { once: true });
    window.addEventListener("beforeunload", dispose, { once: true });
  }

  // Track MediaStream ownership immediately upon acquisition so a failing addModule/resume
  // or concurrent abort NEVER leaks live microphone tracks.
  const mediaPromise = openVoiceMicrophone(options.deviceId, options.signal).then((media) => {
    if (disposed || options.signal?.aborted) {
      stopStreamOnce(media);
      throw new Error("Voice audio session was cancelled.");
    }
    stream = media;
    return media;
  });

  try {
    const [media] = await Promise.all([
      mediaPromise,
      audioContext.audioWorklet.addModule(workletUrl),
      resumePromise,
    ]);
    if (disposed || options.signal?.aborted) {
      stopStreamOnce(media);
      throw new Error("Voice audio session was cancelled.");
    }

    for (const track of media.getTracks()) {
      const ensureLive = () => {
        if (track.readyState === "ended")
          throw new Error(options.resolve(msg("The microphone disconnected.")));
      };
      ensureLive();
      track.addEventListener(
        "ended",
        () => {
          if (!disposed) {
            options.callbacks.onError(options.resolve(msg("The microphone disconnected.")));
          }
        },
        { once: true },
      );
      ensureLive();
    }

    const node = new AudioWorkletNode(audioContext, "promachos-voice-duplex", {
      numberOfInputs: 1,
      numberOfOutputs: 1,
      outputChannelCount: [1],
      channelCount: 1,
      processorOptions: {
        speed: clampVoiceSpeed(options.speed),
      },
    });
    worklet = node;

    node.port.onmessage = ({
      data,
    }: MessageEvent<
      | { readonly type: "capture"; readonly pcm16: ArrayBuffer }
      | { readonly type: "levels"; readonly mic: number; readonly assistant: number }
    >) => {
      if (disposed || !data || typeof data !== "object") return;
      if (data.type === "capture") {
        options.callbacks.onCapturePcm16(data.pcm16);
      } else if (data.type === "levels") {
        options.callbacks.onLevels({ mic: data.mic, assistant: data.assistant });
      }
    };
    node.onprocessorerror = () => {
      if (!disposed) {
        options.callbacks.onError(options.resolve(msg("Voice audio processing failed.")));
      }
    };

    source = audioContext.createMediaStreamSource(media);
    source.connect(node);
    node.connect(audioContext.destination);

    return {
      pushPlaybackPcm24k(pcm24k) {
        if (disposed || !worklet) return;
        worklet.port.postMessage({ type: "audio", pcm24k }, [pcm24k]);
      },
      drainPlayback() {
        if (disposed || !worklet) return;
        // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
        worklet.port.postMessage({ type: "drain" });
      },
      flushPlayback() {
        if (disposed || !worklet) return;
        // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
        worklet.port.postMessage({ type: "flush" });
      },
      setSpeed(speed) {
        if (disposed || !worklet) return;
        // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
        worklet.port.postMessage({ type: "set_speed", speed: clampVoiceSpeed(speed) });
      },
      setMuted(muted) {
        if (disposed || !worklet) return;
        // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
        worklet.port.postMessage({ type: "set_muted", muted });
      },
      dispose,
    };
  } catch (error) {
    dispose();
    // Ensure a late-resolving getUserMedia still stops its tracks if addModule/resume failed first.
    void mediaPromise.then(stopStreamOnce).catch(() => {});
    throw error;
  }
}
