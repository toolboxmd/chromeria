import { clampPromachosVoiceSpeed, PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE } from "@t3tools/contracts";

/**
 * Window size at 24 kHz (20 ms). Long enough for speech pitch periods (80-300 Hz)
 * while keeping interactive voice latency low.
 */
const WSOLA_WINDOW_SIZE = 480;
/** 50% overlap synthesis hop (10 ms at 24 kHz) for Hann COLA. */
const WSOLA_SYNTHESIS_HOP = WSOLA_WINDOW_SIZE / 2;
/** Cross-correlation search radius (±5 ms at 24 kHz). */
const WSOLA_SEARCH_TOLERANCE = 120;
/** Cap queued input to ~8 seconds of 24 kHz audio to bound memory on stalls. */
const MAX_INPUT_BUFFER_SAMPLES = PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE * 8;
/** Cap stretched output queue to ~4 seconds of 24 kHz audio. */
const MAX_OUTPUT_BUFFER_SAMPLES = PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE * 4;

/** Precomputed Hann window for 50% overlap-add (sums to 1.0 across adjacent hops). */
function createHannWindow(size: number): Float32Array {
  const win = new Float32Array(size);
  for (let i = 0; i < size; i++) {
    win[i] = 0.5 * (1 - Math.cos((2 * Math.PI * i) / size));
  }
  return win;
}

const HANN_WINDOW = createHannWindow(WSOLA_WINDOW_SIZE);

/** Convert little-endian signed PCM16 bytes to normalized Float32 samples in [-1, 1]. */
export function pcm16ToFloat32(bytes: Uint8Array): Float32Array {
  const sampleCount = Math.floor(bytes.byteLength / 2);
  const samples = new Float32Array(sampleCount);
  const view = new DataView(bytes.buffer, bytes.byteOffset, sampleCount * 2);
  for (let i = 0; i < sampleCount; i++) {
    samples[i] = view.getInt16(i * 2, true) / 32768;
  }
  return samples;
}

/** Convert normalized Float32 samples in [-1, 1] to little-endian signed PCM16 bytes. */
export function float32ToPcm16(samples: Float32Array): Uint8Array<ArrayBuffer> {
  const buffer = new ArrayBuffer(samples.length * 2);
  const view = new DataView(buffer);
  for (let i = 0; i < samples.length; i++) {
    const clamped = Math.max(-1, Math.min(1, samples[i]!));
    const int16 = clamped < 0 ? Math.round(clamped * 32768) : Math.round(clamped * 32767);
    view.setInt16(i * 2, Math.max(-32768, Math.min(32767, int16)), true);
  }
  return new Uint8Array(buffer);
}

/**
 * Pure, pitch-preserving WSOLA (Waveform Similarity Overlap-Add) playback engine
 * for 24 kHz mono PCM16 streams, with linear resampling to the AudioContext's
 * output sample rate and immediate zero-bleed barge-in flush.
 */
export class WsolaPlaybackEngine {
  private readonly inputSampleRate: number;
  private readonly outputSampleRate: number;
  private speed: number;

  // Dynamic input FIFO (24 kHz mono float32)
  private inputQueue = new Float32Array(4096);
  private inputLength = 0;

  // Dynamic stretched 24 kHz output FIFO
  private stretchedQueue = new Float32Array(4096);
  private stretchedRead = 0;
  private stretchedLength = 0;

  // WSOLA overlap state
  private overlapTail = new Float32Array(WSOLA_SYNTHESIS_HOP);
  private naturalContinuation = new Float32Array(WSOLA_SYNTHESIS_HOP);
  private hasPreviousFrame = false;

  // Linear resampler state (24 kHz -> outputSampleRate)
  private resamplePos = 0;
  private prevSample = 0;
  private hasPrevSample = false;

  constructor(options?: {
    readonly inputSampleRate?: number;
    readonly outputSampleRate?: number;
    readonly speed?: number;
  }) {
    this.inputSampleRate = options?.inputSampleRate ?? PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE;
    this.outputSampleRate = options?.outputSampleRate ?? PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE;
    this.speed = clampPromachosVoiceSpeed(options?.speed ?? 1.0);
  }

  getSpeed(): number {
    return this.speed;
  }

  setSpeed(nextSpeed: number): void {
    const clamped = clampPromachosVoiceSpeed(nextSpeed);
    if (Math.abs(clamped - this.speed) < 1e-4) return;
    this.speed = clamped;
    if (Math.abs(this.speed - 1.0) < 1e-4) {
      // Reset WSOLA overlap state when returning to 1.0x passthrough.
      this.hasPreviousFrame = false;
      this.overlapTail.fill(0);
      this.naturalContinuation.fill(0);
    }
  }

  /** Number of 24 kHz samples currently buffered (input + stretched output). */
  get bufferedInputSamples(): number {
    return this.inputLength + (this.stretchedLength - this.stretchedRead);
  }

  /** Immediately discard all queued and in-flight audio (zero trailing bleed on barge-in). */
  flush(): void {
    this.inputLength = 0;
    this.stretchedRead = 0;
    this.stretchedLength = 0;
    this.overlapTail.fill(0);
    this.naturalContinuation.fill(0);
    this.hasPreviousFrame = false;
    this.resamplePos = 0;
    this.prevSample = 0;
    this.hasPrevSample = false;
  }

  /** Enqueue little-endian 24 kHz mono PCM16 bytes from the server. */
  pushPcm16(bytes: Uint8Array): void {
    if (bytes.byteLength < 2) return;
    this.pushSamples(pcm16ToFloat32(bytes));
  }

  /** Enqueue normalized Float32 24 kHz mono samples. */
  pushSamples(samples: Float32Array): void {
    if (samples.length === 0) return;
    if (this.inputLength + samples.length > MAX_INPUT_BUFFER_SAMPLES) {
      const keep = Math.max(0, MAX_INPUT_BUFFER_SAMPLES - samples.length);
      if (keep > 0) {
        this.inputQueue.copyWithin(0, this.inputLength - keep, this.inputLength);
      }
      this.inputLength = keep;
    }
    this.ensureInputCapacity(this.inputLength + samples.length);
    this.inputQueue.set(samples, this.inputLength);
    this.inputLength += samples.length;
    this.processAvailable();
  }

  /**
   * Fill `output` with resampled mono audio at `outputSampleRate`.
   * Writes silence when the queue is empty and returns the output RMS level in [0, 1].
   */
  readOutput(output: Float32Array): number {
    this.processAvailable();
    const available = this.stretchedLength - this.stretchedRead;
    if (available <= 0) {
      output.fill(0);
      return 0;
    }

    let energy = 0;
    if (this.inputSampleRate === this.outputSampleRate) {
      const count = Math.min(output.length, available);
      for (let i = 0; i < count; i++) {
        const s = this.stretchedQueue[this.stretchedRead + i]!;
        output[i] = s;
        energy += s * s;
      }
      for (let i = count; i < output.length; i++) {
        output[i] = 0;
      }
      this.stretchedRead += count;
      this.compactStretched();
      return Math.min(1, Math.sqrt(energy / output.length) * 3.5);
    }

    const step = this.inputSampleRate / this.outputSampleRate;
    let written = 0;
    while (written < output.length) {
      const idx = Math.floor(this.resamplePos);
      const frac = this.resamplePos - idx;
      const curAvailable = this.stretchedLength - this.stretchedRead;

      if (idx >= curAvailable) {
        break;
      }

      const s0 =
        idx === 0 && this.hasPrevSample
          ? this.prevSample
          : this.stretchedQueue[
              this.stretchedRead + Math.max(0, idx - (this.hasPrevSample ? 1 : 0))
            ]!;
      const s1Index = this.hasPrevSample ? idx : Math.min(idx + 1, curAvailable - 1);
      const s1 = this.stretchedQueue[this.stretchedRead + s1Index]!;
      const sample = s0 + (s1 - s0) * frac;
      output[written++] = sample;
      energy += sample * sample;
      this.resamplePos += step;

      while (this.resamplePos >= 1 && this.stretchedRead < this.stretchedLength) {
        this.prevSample = this.stretchedQueue[this.stretchedRead]!;
        this.hasPrevSample = true;
        this.stretchedRead += 1;
        this.resamplePos -= 1;
      }
    }

    for (let i = written; i < output.length; i++) {
      output[i] = 0;
    }
    this.compactStretched();
    return Math.min(1, Math.sqrt(energy / output.length) * 3.5);
  }

  private processAvailable(): void {
    if (this.inputLength === 0) return;

    // Exact 1.0x passthrough avoids windowing overhead and adds zero algorithmic delay.
    if (Math.abs(this.speed - 1.0) < 1e-4) {
      this.appendStretched(this.inputQueue.subarray(0, this.inputLength));
      this.inputLength = 0;
      return;
    }

    const analysisHop = Math.max(1, Math.round(WSOLA_SYNTHESIS_HOP * this.speed));
    const minRequired = WSOLA_WINDOW_SIZE + WSOLA_SEARCH_TOLERANCE + analysisHop;

    while (this.inputLength >= minRequired) {
      if (!this.hasPreviousFrame) {
        // Emit the first half-window directly and save overlap tail + natural continuation.
        const firstHalf = new Float32Array(WSOLA_SYNTHESIS_HOP);
        for (let i = 0; i < WSOLA_SYNTHESIS_HOP; i++) {
          firstHalf[i] = this.inputQueue[i]!;
          this.overlapTail[i] =
            this.inputQueue[i + WSOLA_SYNTHESIS_HOP]! * HANN_WINDOW[i + WSOLA_SYNTHESIS_HOP]!;
          this.naturalContinuation[i] = this.inputQueue[i + WSOLA_SYNTHESIS_HOP]!;
        }
        this.appendStretched(firstHalf);
        this.hasPreviousFrame = true;
        this.consumeInput(analysisHop);
        continue;
      }

      // Find the offset within [0, 2 * WSOLA_SEARCH_TOLERANCE] maximizing similarity
      // between the candidate frame's first half and the natural continuation of the previous frame.
      const maxSearch = Math.min(WSOLA_SEARCH_TOLERANCE * 2, this.inputLength - WSOLA_WINDOW_SIZE);
      let bestOffset = Math.min(WSOLA_SEARCH_TOLERANCE, maxSearch);
      let bestScore = Number.NEGATIVE_INFINITY;

      // Stride by 2 samples for fast correlation in AudioWorklet while preserving phase accuracy.
      for (let offset = 0; offset <= maxSearch; offset += 2) {
        let dot = 0;
        let candEnergy = 0;
        for (let i = 0; i < WSOLA_SYNTHESIS_HOP; i += 2) {
          const ref = this.naturalContinuation[i]!;
          const cand = this.inputQueue[offset + i]!;
          dot += ref * cand;
          candEnergy += cand * cand;
        }
        const denom = Math.sqrt(candEnergy) + 1e-6;
        const score = dot / denom;
        if (score > bestScore) {
          bestScore = score;
          bestOffset = offset;
        }
      }

      // Overlap-add first half with previous tail using Hann window.
      const outFrame = new Float32Array(WSOLA_SYNTHESIS_HOP);
      for (let i = 0; i < WSOLA_SYNTHESIS_HOP; i++) {
        const fadedIn = this.inputQueue[bestOffset + i]! * HANN_WINDOW[i]!;
        outFrame[i] = Math.max(-1, Math.min(1, this.overlapTail[i]! + fadedIn));
        this.overlapTail[i] =
          this.inputQueue[bestOffset + WSOLA_SYNTHESIS_HOP + i]! *
          HANN_WINDOW[WSOLA_SYNTHESIS_HOP + i]!;
        this.naturalContinuation[i] = this.inputQueue[bestOffset + WSOLA_SYNTHESIS_HOP + i]!;
      }
      this.appendStretched(outFrame);

      // Advance input strictly by analysisHop so long-term playback speed is exact (no drift).
      this.consumeInput(Math.min(analysisHop, this.inputLength));
    }
  }

  private consumeInput(count: number): void {
    if (count <= 0) return;
    if (count >= this.inputLength) {
      this.inputLength = 0;
      return;
    }
    this.inputQueue.copyWithin(0, count, this.inputLength);
    this.inputLength -= count;
  }

  private ensureInputCapacity(needed: number): void {
    if (needed <= this.inputQueue.length) return;
    let nextSize = this.inputQueue.length * 2;
    while (nextSize < needed) nextSize *= 2;
    const next = new Float32Array(nextSize);
    next.set(this.inputQueue.subarray(0, this.inputLength));
    this.inputQueue = next;
  }

  private appendStretched(samples: Float32Array): void {
    const unread = this.stretchedLength - this.stretchedRead;
    if (unread + samples.length > MAX_OUTPUT_BUFFER_SAMPLES) {
      this.compactStretched();
      const drop = unread + samples.length - MAX_OUTPUT_BUFFER_SAMPLES;
      this.stretchedRead = Math.min(this.stretchedLength, this.stretchedRead + drop);
      this.compactStretched();
    }
    const needed = this.stretchedLength + samples.length;
    if (needed > this.stretchedQueue.length) {
      this.compactStretched();
      if (this.stretchedLength + samples.length > this.stretchedQueue.length) {
        let nextSize = this.stretchedQueue.length * 2;
        while (nextSize < this.stretchedLength + samples.length) nextSize *= 2;
        const next = new Float32Array(nextSize);
        next.set(this.stretchedQueue.subarray(this.stretchedRead, this.stretchedLength));
        this.stretchedLength -= this.stretchedRead;
        this.stretchedRead = 0;
        this.stretchedQueue = next;
      }
    }
    this.stretchedQueue.set(samples, this.stretchedLength);
    this.stretchedLength += samples.length;
  }

  private compactStretched(): void {
    if (this.stretchedRead === 0) return;
    const remaining = this.stretchedLength - this.stretchedRead;
    if (remaining <= 0) {
      this.stretchedRead = 0;
      this.stretchedLength = 0;
      return;
    }
    if (this.stretchedRead >= 2048 || this.stretchedRead > this.stretchedQueue.length / 2) {
      this.stretchedQueue.copyWithin(0, this.stretchedRead, this.stretchedLength);
      this.stretchedRead = 0;
      this.stretchedLength = remaining;
    }
  }
}
