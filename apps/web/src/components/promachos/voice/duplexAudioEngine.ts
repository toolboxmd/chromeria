import { clampPromachosVoiceSpeed } from "@t3tools/contracts";
import { msg } from "gt-react";

import { m } from "../../../i18n/messages";
import workletUrl from "./promachosVoiceWorklet.ts?worker&url";

export interface PromachosDuplexAudioCallbacks {
  readonly onCapturePcm16: (pcm16: ArrayBuffer) => void;
  readonly onLevels: (levels: { readonly mic: number; readonly assistant: number }) => void;
  readonly onError: (message: string) => void;
}

export interface PromachosDuplexAudioSession {
  readonly pushPlaybackPcm24k: (pcm24k: ArrayBuffer) => void;
  readonly flushPlayback: () => void;
  readonly setSpeed: (speed: number) => void;
  readonly setMuted: (muted: boolean) => void;
  readonly dispose: () => void;
}

export interface StartPromachosDuplexAudioOptions {
  readonly speed: number;
  readonly deviceId?: string | undefined;
  readonly callbacks: PromachosDuplexAudioCallbacks;
}

async function openVoiceMicrophone(deviceId?: string): Promise<MediaStream> {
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
    } catch {
      // Fall back to default microphone if the preferred device is no longer connected.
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
  // Create and resume the dedicated output-capable AudioContext synchronously in the gesture.
  const audioContext = new AudioContext();
  const resumePromise = audioContext.resume();

  let stream: MediaStream | undefined;
  let source: MediaStreamAudioSourceNode | undefined;
  let worklet: AudioWorkletNode | undefined;
  let disposed = false;

  const dispose = () => {
    if (disposed) return;
    disposed = true;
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
      for (const track of stream.getTracks()) {
        track.stop();
      }
      stream = undefined;
    }
    void audioContext.close().catch(() => {});
  };

  try {
    const [media] = await Promise.all([
      openVoiceMicrophone(options.deviceId),
      audioContext.audioWorklet.addModule(workletUrl),
      resumePromise,
    ]);
    if (disposed) {
      for (const track of media.getTracks()) track.stop();
      throw new Error("Voice audio session was cancelled.");
    }
    stream = media;

    for (const track of media.getTracks()) {
      track.addEventListener(
        "ended",
        () => {
          if (!disposed) {
            options.callbacks.onError(m(msg("The microphone disconnected.")));
          }
        },
        { once: true },
      );
    }

    const node = new AudioWorkletNode(audioContext, "promachos-voice-duplex", {
      numberOfInputs: 1,
      numberOfOutputs: 1,
      outputChannelCount: [1],
      channelCount: 1,
      processorOptions: {
        speed: clampPromachosVoiceSpeed(options.speed),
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
        options.callbacks.onError(m(msg("Voice audio processing failed.")));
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
      flushPlayback() {
        if (disposed || !worklet) return;
        // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
        worklet.port.postMessage({ type: "flush" });
      },
      setSpeed(speed) {
        if (disposed || !worklet) return;
        // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
        worklet.port.postMessage({ type: "set_speed", speed: clampPromachosVoiceSpeed(speed) });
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
    throw error;
  }
}
