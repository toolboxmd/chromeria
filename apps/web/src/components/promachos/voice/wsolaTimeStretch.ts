import { clampVoiceSpeed, VOICE_OUTPUT_SAMPLE_RATE } from "./promachosVoiceDspConstants";

/**
 * Window size at 24 kHz (20 ms). Long enough for speech pitch periods (80-300 Hz)
 * while keeping interactive voice latency low.
 */
const WSOLA_WINDOW_SIZE = 480;
/** 50% overlap synthesis hop (10 ms at 24 kHz) for Hann COLA. */
const WSOLA_SYNTHESIS_HOP = WSOLA_WINDOW_SIZE / 2;
/** Cross-correlation search radius (±5 ms at 24 kHz). */
const WSOLA_SEARCH_TOLERANCE = 120;
/** High safety cap for queued raw 24 kHz input (~120 seconds) so long 0.75x replies never drop speech. */
const MAX_INPUT_BUFFER_SAMPLES = VOICE_OUTPUT_SAMPLE_RATE * 120;

/** Precomputed Hann window for 50% overlap-add (sums to 1.0 across adjacent hops). */
function createHannWindow(size: number): Float32Array {
  const win = new Float32Array(size);
  for (let i = 0; i < size; i++) {
    win[i] = 0.5 * (1 - Math.cos((2 * Math.PI * i) / size));
  }
  return win;
}

const HANN_WINDOW = createHannWindow(WSOLA_WINDOW_SIZE);
const IS_LITTLE_ENDIAN = new Uint8Array(new Uint16Array([1]).buffer)[0] === 1;
const INV_INT16_SCALE = 1 / 32768;

/** Convert little-endian signed PCM16 bytes to normalized Float32 samples in [-1, 1]. */
export function pcm16ToFloat32(bytes: Uint8Array): Float32Array {
  const sampleCount = bytes.byteLength >> 1;
  const samples = new Float32Array(sampleCount);
  if (IS_LITTLE_ENDIAN && (bytes.byteOffset & 1) === 0) {
    const view = new Int16Array(bytes.buffer, bytes.byteOffset, sampleCount);
    for (let i = 0; i < sampleCount; i++) {
      samples[i] = view[i]! * INV_INT16_SCALE;
    }
    return samples;
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, sampleCount * 2);
  for (let i = 0; i < sampleCount; i++) {
    samples[i] = view.getInt16(i * 2, true) * INV_INT16_SCALE;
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

  // Dynamic raw input FIFO (24 kHz mono float32) with O(1) amortized read cursor
  private inputQueue = new Float32Array(4096);
  private inputRead = 0;
  private inputLength = 0;

  // Small demand-driven stretched 24 kHz output FIFO
  private stretchedQueue = new Float32Array(2048);
  private stretchedRead = 0;
  private stretchedLength = 0;

  // WSOLA overlap state and reusable scratch buffers (zero allocations in the audio loop)
  private overlapTail = new Float32Array(WSOLA_SYNTHESIS_HOP);
  private naturalContinuation = new Float32Array(WSOLA_SYNTHESIS_HOP);
  private readonly outFrameScratch = new Float32Array(WSOLA_SYNTHESIS_HOP);
  private readonly drainFrameScratch = new Float32Array(WSOLA_WINDOW_SIZE);
  private hasPreviousFrame = false;
  private draining = false;

  // Linear resampler state (24 kHz -> outputSampleRate)
  private resamplePos = 0;
  private prevSample = 0;
  private hasPrevSample = false;

  constructor(options?: {
    readonly inputSampleRate?: number;
    readonly outputSampleRate?: number;
    readonly speed?: number;
  }) {
    this.inputSampleRate = options?.inputSampleRate ?? VOICE_OUTPUT_SAMPLE_RATE;
    this.outputSampleRate = options?.outputSampleRate ?? VOICE_OUTPUT_SAMPLE_RATE;
    this.speed = clampVoiceSpeed(options?.speed ?? 1.0);
  }

  getSpeed(): number {
    return this.speed;
  }

  setSpeed(nextSpeed: number): void {
    const clamped = clampVoiceSpeed(nextSpeed);
    if (Math.abs(clamped - this.speed) < 1e-4) return;
    this.speed = clamped;
    if (Math.abs(this.speed - 1.0) < 1e-4) {
      // Reset WSOLA overlap state when returning to 1.0x passthrough.
      this.hasPreviousFrame = false;
      this.overlapTail.fill(0);
      this.naturalContinuation.fill(0);
    }
  }

  /** Number of 24 kHz samples currently buffered (raw input + stretched output). */
  get bufferedInputSamples(): number {
    return this.inputLength - this.inputRead + (this.stretchedLength - this.stretchedRead);
  }

  /** Signal normal end-of-turn so any residual tail shorter than a WSOLA window plays out cleanly. */
  drain(): void {
    this.draining = true;
  }

  /** Immediately discard all queued and in-flight audio (zero trailing bleed on barge-in). */
  flush(): void {
    this.inputRead = 0;
    this.inputLength = 0;
    this.stretchedRead = 0;
    this.stretchedLength = 0;
    this.overlapTail.fill(0);
    this.naturalContinuation.fill(0);
    this.hasPreviousFrame = false;
    this.draining = false;
    this.resamplePos = 0;
    this.prevSample = 0;
    this.hasPrevSample = false;
  }

  /** Enqueue little-endian 24 kHz mono PCM16 bytes from the server. */
  pushPcm16(bytes: Uint8Array): void {
    if (bytes.byteLength < 2) return;
    this.pushSamples(pcm16ToFloat32(bytes));
  }

  /** Enqueue normalized Float32 24 kHz mono samples without eager stretching. */
  pushSamples(samples: Float32Array): void {
    if (samples.length === 0) return;
    this.draining = false;
    this.compactInput();
    const unread = this.inputLength - this.inputRead;
    if (unread + samples.length > MAX_INPUT_BUFFER_SAMPLES) {
      const keep = Math.max(0, MAX_INPUT_BUFFER_SAMPLES - samples.length);
      if (keep > 0) {
        this.inputQueue.copyWithin(0, this.inputLength - keep, this.inputLength);
      }
      this.inputRead = 0;
      this.inputLength = keep;
    }
    this.ensureInputCapacity(this.inputLength + samples.length);
    this.inputQueue.set(samples, this.inputLength);
    this.inputLength += samples.length;
  }

  /**
   * Fill `output` with resampled mono audio at `outputSampleRate`.
   * Synthesizes WSOLA frames on demand at the current speed, writes silence when
   * empty, and returns the output RMS level in [0, 1].
   */
  readOutput(output: Float32Array): number {
    const neededStretched =
      this.inputSampleRate === this.outputSampleRate
        ? output.length
        : Math.ceil(
            this.resamplePos + output.length * (this.inputSampleRate / this.outputSampleRate),
          ) + 2;
    this.ensureStretchedSamples(neededStretched);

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
    if (
      this.inputLength === this.inputRead &&
      this.stretchedLength === this.stretchedRead &&
      !this.hasPreviousFrame
    ) {
      this.resamplePos = 0;
      this.prevSample = 0;
      this.hasPrevSample = false;
    }
    return Math.min(1, Math.sqrt(energy / output.length) * 3.5);
  }

  private ensureStretchedSamples(targetSamples: number): void {
    // Exact 1.0x passthrough pulls only what is needed for the current render block
    // so mid-playback speed changes immediately apply to all remaining buffered input.
    if (Math.abs(this.speed - 1.0) < 1e-4) {
      const deficit = targetSamples - (this.stretchedLength - this.stretchedRead);
      if (deficit <= 0) return;
      const unread = this.inputLength - this.inputRead;
      if (unread <= 0) {
        this.draining = false;
        return;
      }
      const count = Math.min(unread, deficit);
      this.appendStretched(this.inputQueue.subarray(this.inputRead, this.inputRead + count));
      this.consumeInput(count);
      if (this.draining && this.inputLength - this.inputRead === 0) {
        this.draining = false;
      }
      return;
    }

    const analysisHop = Math.max(1, Math.round(WSOLA_SYNTHESIS_HOP * this.speed));
    const minRequired = WSOLA_WINDOW_SIZE + WSOLA_SEARCH_TOLERANCE + analysisHop;

    while (
      this.stretchedLength - this.stretchedRead < targetSamples &&
      this.inputLength - this.inputRead >= minRequired
    ) {
      const base = this.inputRead;
      const unread = this.inputLength - base;

      if (!this.hasPreviousFrame) {
        // Emit the first half-window directly and save overlap tail + natural continuation.
        const firstHalf = this.outFrameScratch;
        for (let i = 0; i < WSOLA_SYNTHESIS_HOP; i++) {
          firstHalf[i] = this.inputQueue[base + i]!;
          this.overlapTail[i] =
            this.inputQueue[base + i + WSOLA_SYNTHESIS_HOP]! *
            HANN_WINDOW[i + WSOLA_SYNTHESIS_HOP]!;
          this.naturalContinuation[i] = this.inputQueue[base + i + WSOLA_SYNTHESIS_HOP]!;
        }
        this.appendStretched(firstHalf);
        this.hasPreviousFrame = true;
        this.consumeInput(analysisHop);
        continue;
      }

      // Find the offset within [0, 2 * WSOLA_SEARCH_TOLERANCE] maximizing similarity
      // between the candidate frame's first half and the natural continuation of the previous frame.
      const maxSearch = Math.min(WSOLA_SEARCH_TOLERANCE * 2, unread - WSOLA_WINDOW_SIZE);
      let bestOffset = Math.min(WSOLA_SEARCH_TOLERANCE, maxSearch);
      let bestScore = Number.NEGATIVE_INFINITY;

      // Two-stage coarse-to-fine normalized cross-correlation in AudioWorklet:
      // coarse step-8 / stride-4 finds the pitch peak, fine step-2 / stride-2 locks phase.
      const inputQueue = this.inputQueue;
      const natural = this.naturalContinuation;
      for (let offset = 0; offset <= maxSearch; offset += 8) {
        let dot0 = 0;
        let dot1 = 0;
        let energy0 = 0;
        let energy1 = 0;
        const offsetBase = base + offset;
        for (let i = 0; i < WSOLA_SYNTHESIS_HOP; i += 8) {
          const c0 = inputQueue[offsetBase + i]!;
          const c1 = inputQueue[offsetBase + i + 4]!;
          dot0 += natural[i]! * c0;
          dot1 += natural[i + 4]! * c1;
          energy0 += c0 * c0;
          energy1 += c1 * c1;
        }
        const score = (dot0 + dot1) / (Math.sqrt(energy0 + energy1) + 1e-6);
        if (score > bestScore) {
          bestScore = score;
          bestOffset = offset;
        }
      }
      const fineStart = Math.max(0, bestOffset - 6);
      const fineEnd = Math.min(maxSearch, bestOffset + 6);
      bestScore = Number.NEGATIVE_INFINITY;
      for (let offset = fineStart; offset <= fineEnd; offset += 2) {
        let dot0 = 0;
        let dot1 = 0;
        let energy0 = 0;
        let energy1 = 0;
        const offsetBase = base + offset;
        for (let i = 0; i < WSOLA_SYNTHESIS_HOP; i += 4) {
          const c0 = inputQueue[offsetBase + i]!;
          const c1 = inputQueue[offsetBase + i + 2]!;
          dot0 += natural[i]! * c0;
          dot1 += natural[i + 2]! * c1;
          energy0 += c0 * c0;
          energy1 += c1 * c1;
        }
        const score = (dot0 + dot1) / (Math.sqrt(energy0 + energy1) + 1e-6);
        if (score > bestScore) {
          bestScore = score;
          bestOffset = offset;
        }
      }

      // Overlap-add first half with previous tail using Hann window.
      const outFrame = this.outFrameScratch;
      for (let i = 0; i < WSOLA_SYNTHESIS_HOP; i++) {
        const fadedIn = this.inputQueue[base + bestOffset + i]! * HANN_WINDOW[i]!;
        outFrame[i] = Math.max(-1, Math.min(1, this.overlapTail[i]! + fadedIn));
        this.overlapTail[i] =
          this.inputQueue[base + bestOffset + WSOLA_SYNTHESIS_HOP + i]! *
          HANN_WINDOW[WSOLA_SYNTHESIS_HOP + i]!;
        this.naturalContinuation[i] = this.inputQueue[base + bestOffset + WSOLA_SYNTHESIS_HOP + i]!;
      }
      this.appendStretched(outFrame);

      // Advance input strictly by analysisHop so long-term playback speed is exact (no drift).
      this.consumeInput(Math.min(analysisHop, unread));
    }

    // On end-of-turn drain, flush the residual input tail shorter than minRequired
    // with zero-padded overlap-add frames so no speech carries into the next turn.
    if (this.draining && this.stretchedLength - this.stretchedRead < targetSamples) {
      while (
        this.stretchedLength - this.stretchedRead < targetSamples &&
        this.inputLength - this.inputRead > 0
      ) {
        const base = this.inputRead;
        const curUnread = this.inputLength - base;
        const frameBuf = this.drainFrameScratch;
        const copyLen = Math.min(curUnread, WSOLA_WINDOW_SIZE);
        frameBuf.set(this.inputQueue.subarray(base, base + copyLen));
        if (copyLen < WSOLA_WINDOW_SIZE) frameBuf.fill(0, copyLen);

        if (!this.hasPreviousFrame) {
          const emitLen = Math.min(WSOLA_SYNTHESIS_HOP, curUnread);
          const firstHalf = this.outFrameScratch.subarray(0, emitLen);
          for (let i = 0; i < emitLen; i++) {
            firstHalf[i] = frameBuf[i]!;
          }
          for (let i = 0; i < WSOLA_SYNTHESIS_HOP; i++) {
            this.overlapTail[i] =
              frameBuf[i + WSOLA_SYNTHESIS_HOP]! * HANN_WINDOW[i + WSOLA_SYNTHESIS_HOP]!;
            this.naturalContinuation[i] = frameBuf[i + WSOLA_SYNTHESIS_HOP]!;
          }
          this.appendStretched(firstHalf);
          this.hasPreviousFrame = curUnread > WSOLA_SYNTHESIS_HOP;
          this.consumeInput(Math.min(analysisHop, curUnread));
          continue;
        }

        const outFrame = this.outFrameScratch;
        for (let i = 0; i < WSOLA_SYNTHESIS_HOP; i++) {
          const fadedIn = frameBuf[i]! * HANN_WINDOW[i]!;
          outFrame[i] = Math.max(-1, Math.min(1, this.overlapTail[i]! + fadedIn));
          this.overlapTail[i] =
            frameBuf[WSOLA_SYNTHESIS_HOP + i]! * HANN_WINDOW[WSOLA_SYNTHESIS_HOP + i]!;
          this.naturalContinuation[i] = frameBuf[WSOLA_SYNTHESIS_HOP + i]!;
        }
        this.appendStretched(outFrame);
        this.consumeInput(Math.min(analysisHop, curUnread));
      }

      if (this.inputLength - this.inputRead === 0) {
        if (this.hasPreviousFrame) {
          this.appendStretched(this.overlapTail);
          this.hasPreviousFrame = false;
          this.overlapTail.fill(0);
          this.naturalContinuation.fill(0);
        }
        this.draining = false;
      }
    }
  }

  private consumeInput(count: number): void {
    if (count <= 0) return;
    this.inputRead += count;
    if (this.inputRead >= this.inputLength) {
      this.inputRead = 0;
      this.inputLength = 0;
      return;
    }
    this.compactInput();
  }

  private compactInput(): void {
    if (this.inputRead === 0) return;
    const remaining = this.inputLength - this.inputRead;
    if (remaining <= 0) {
      this.inputRead = 0;
      this.inputLength = 0;
      return;
    }
    if (this.inputRead >= 4096 && this.inputRead > this.inputQueue.length / 2) {
      this.inputQueue.copyWithin(0, this.inputRead, this.inputLength);
      this.inputRead = 0;
      this.inputLength = remaining;
    }
  }

  private ensureInputCapacity(needed: number): void {
    if (needed <= this.inputQueue.length) return;
    const additional = needed - this.inputLength;
    if (this.inputRead > 0) {
      const remaining = this.inputLength - this.inputRead;
      this.inputQueue.copyWithin(0, this.inputRead, this.inputLength);
      this.inputRead = 0;
      this.inputLength = remaining;
      if (this.inputLength + additional <= this.inputQueue.length) {
        return;
      }
    }
    const targetLength = this.inputLength + additional;
    let nextSize = this.inputQueue.length * 2;
    while (nextSize < targetLength) nextSize *= 2;
    const next = new Float32Array(nextSize);
    next.set(this.inputQueue.subarray(this.inputRead, this.inputLength));
    this.inputLength -= this.inputRead;
    this.inputRead = 0;
    this.inputQueue = next;
  }

  private appendStretched(samples: Float32Array): void {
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
