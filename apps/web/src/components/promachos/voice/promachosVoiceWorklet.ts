import {
  PROMACHOS_VOICE_INPUT_SAMPLE_RATE,
  PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE,
} from "@t3tools/contracts";

import { PcmResampler } from "../../../speech/pcmResampler";
import { float32ToPcm16, WsolaPlaybackEngine } from "./wsolaTimeStretch";

declare const sampleRate: number;
declare class AudioWorkletProcessor {
  readonly port: MessagePort;
}
declare function registerProcessor(name: string, processor: typeof AudioWorkletProcessor): void;

/** 20 ms at 16 kHz mono = 320 samples = 640 bytes PCM16 per uplink frame. */
const CAPTURE_FRAME_SAMPLES = 320;

type WorkletInboundMessage =
  | { readonly type: "audio"; readonly pcm24k: ArrayBuffer }
  | { readonly type: "flush" }
  | { readonly type: "set_speed"; readonly speed: number }
  | { readonly type: "set_muted"; readonly muted: boolean }
  | { readonly type: "stop" };

/**
 * Full-duplex AudioWorkletProcessor for Promachos real-time voice calls:
 * - Uplink: downsamples mic input to 16 kHz mono PCM16 in 20 ms frames (320 samples).
 * - Downlink: plays 24 kHz mono PCM16 through pitch-preserving WSOLA at 0.75x-2.0x
 *   with immediate zero-bleed barge-in flush.
 */
class PromachosVoiceDuplexProcessor extends AudioWorkletProcessor {
  private readonly resampler: PcmResampler | null;
  private readonly playback: WsolaPlaybackEngine;
  private readonly captureFrame = new Float32Array(CAPTURE_FRAME_SAMPLES);
  private captureLength = 0;
  private muted = false;
  private stopped = false;

  private levelSamples = 0;
  private micEnergy = 0;
  private micLevel = 0;
  private assistantEnergy = 0;
  private assistantLevel = 0;

  constructor(options?: { readonly processorOptions?: { readonly speed?: number } }) {
    super();
    this.resampler =
      sampleRate >= PROMACHOS_VOICE_INPUT_SAMPLE_RATE ? new PcmResampler(sampleRate) : null;
    this.playback = new WsolaPlaybackEngine({
      inputSampleRate: PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE,
      outputSampleRate: sampleRate,
      speed: options?.processorOptions?.speed ?? 1.0,
    });

    this.port.onmessage = ({ data }: MessageEvent<WorkletInboundMessage>) => {
      if (!data || typeof data !== "object") return;
      switch (data.type) {
        case "audio":
          if (!this.stopped) {
            this.playback.pushPcm16(new Uint8Array(data.pcm24k));
          }
          break;
        case "flush":
          this.playback.flush();
          this.assistantLevel = 0;
          break;
        case "set_speed":
          this.playback.setSpeed(data.speed);
          break;
        case "set_muted":
          this.muted = data.muted;
          if (this.muted) {
            this.captureLength = 0;
            this.micLevel = 0;
          }
          break;
        case "stop":
          this.stopped = true;
          this.playback.flush();
          this.captureLength = 0;
          break;
      }
    };
  }

  private emitCaptureFrame(): void {
    const pcm16 = float32ToPcm16(this.captureFrame);
    this.port.postMessage({ type: "capture", pcm16: pcm16.buffer }, [pcm16.buffer]);
    this.captureLength = 0;
  }

  private appendCaptured(samples: Float32Array): void {
    for (let i = 0; i < samples.length; i++) {
      this.captureFrame[this.captureLength++] = samples[i]!;
      if (this.captureLength === CAPTURE_FRAME_SAMPLES) {
        this.emitCaptureFrame();
      }
    }
  }

  process(inputs: Float32Array[][], outputs: Float32Array[][]): boolean {
    if (this.stopped) return false;

    // 1. Downlink playback (24 kHz PCM16 -> WSOLA -> output sampleRate)
    const outChannels = outputs[0];
    const primaryOut = outChannels?.[0];
    let blockSize = 128;
    if (primaryOut) {
      blockSize = primaryOut.length;
      const rms = this.playback.readOutput(primaryOut);
      this.assistantEnergy += rms * rms * blockSize;
      // Copy mono output to any additional output channels (stereo speakers/headphones).
      for (let ch = 1; ch < outChannels.length; ch++) {
        outChannels[ch]!.set(primaryOut);
      }
    }

    // 2. Uplink mic capture (downsampled to 16 kHz mono PCM16 in 20 ms frames)
    const inChannels = inputs[0];
    const primaryIn = inChannels?.[0];
    if (primaryIn && !this.muted) {
      blockSize = primaryIn.length;
      const mono =
        inChannels.length === 1
          ? primaryIn
          : (() => {
              const mixed = new Float32Array(primaryIn.length);
              for (let ch = 0; ch < inChannels.length; ch++) {
                const channel = inChannels[ch]!;
                for (let i = 0; i < mixed.length; i++) {
                  mixed[i]! += channel[i]! / inChannels.length;
                }
              }
              return mixed;
            })();

      for (let i = 0; i < mono.length; i++) {
        const s = mono[i]!;
        this.micEnergy += s * s;
      }

      if (this.resampler !== null) {
        this.appendCaptured(this.resampler.push(mono));
      } else {
        this.appendCaptured(mono);
      }
    }

    // 3. Emit smoothed mic & assistant levels at ~20 Hz for waveform rendering.
    this.levelSamples += blockSize;
    if (this.levelSamples >= sampleRate / 20) {
      const micTarget = this.muted
        ? 0
        : Math.min(1, Math.sqrt(this.micEnergy / this.levelSamples) * 4);
      const micTau = micTarget > this.micLevel ? 0.06 : 0.18;
      const micDecay = Math.exp(-this.levelSamples / sampleRate / micTau);
      this.micLevel = micTarget + (this.micLevel - micTarget) * micDecay;

      const assistantTarget = Math.min(1, Math.sqrt(this.assistantEnergy / this.levelSamples));
      const asstTau = assistantTarget > this.assistantLevel ? 0.05 : 0.16;
      const asstDecay = Math.exp(-this.levelSamples / sampleRate / asstTau);
      this.assistantLevel = assistantTarget + (this.assistantLevel - assistantTarget) * asstDecay;

      this.port.postMessage(
        {
          type: "levels",
          mic: this.micLevel,
          assistant: this.assistantLevel,
        },
        [],
      );

      this.micEnergy = 0;
      this.assistantEnergy = 0;
      this.levelSamples = 0;
    }

    return true;
  }
}

registerProcessor("promachos-voice-duplex", PromachosVoiceDuplexProcessor);
