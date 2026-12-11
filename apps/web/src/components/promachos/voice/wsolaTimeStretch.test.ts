import { describe, expect, it } from "vite-plus/test";

import { float32ToPcm16, pcm16ToFloat32, WsolaPlaybackEngine } from "./wsolaTimeStretch";

const SAMPLE_RATE = 24_000;

/** Synthesize a clean sine wave at `freqHz` for `durationSec` seconds at 24 kHz. */
function makeSineWave(freqHz: number, durationSec: number): Float32Array {
  const length = Math.round(SAMPLE_RATE * durationSec);
  const out = new Float32Array(length);
  for (let i = 0; i < length; i++) {
    out[i] = 0.6 * Math.sin((2 * Math.PI * freqHz * i) / SAMPLE_RATE);
  }
  return out;
}

/** Estimate fundamental frequency via positive-going zero crossings on the steady middle slice. */
function estimateFrequencyHz(samples: Float32Array, sampleRate: number): number {
  const start = Math.floor(samples.length * 0.2);
  const end = Math.floor(samples.length * 0.8);
  let crossings = 0;
  let first = -1;
  let last = -1;
  for (let i = start + 1; i < end; i++) {
    if (samples[i - 1]! <= 0 && samples[i]! > 0) {
      if (first === -1) first = i;
      last = i;
      crossings += 1;
    }
  }
  if (crossings < 2 || last <= first) return 0;
  return ((crossings - 1) * sampleRate) / (last - first);
}

/** Drain all currently stretched output samples from the engine in 128-sample blocks. */
function drainAll(engine: WsolaPlaybackEngine): Float32Array {
  const chunks: Float32Array[] = [];
  let total = 0;
  const block = new Float32Array(128);
  for (let guard = 0; guard < 10_000; guard++) {
    const rms = engine.readOutput(block);
    if (rms === 0 && engine.bufferedInputSamples === 0) {
      break;
    }
    if (rms === 0 && chunks.length > 0) {
      // Stop once trailing silence is reached
      const isZero = block.every((v) => v === 0);
      if (isZero) break;
    }
    const copy = block.slice();
    chunks.push(copy);
    total += copy.length;
  }
  const merged = new Float32Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.length;
  }
  return merged;
}

describe("WsolaPlaybackEngine", () => {
  it("round-trips PCM16 little-endian samples accurately", () => {
    const input = Float32Array.from([-1, -0.5, 0, 0.5, 0.999]);
    const pcm = float32ToPcm16(input);
    const decoded = pcm16ToFloat32(pcm);
    expect(decoded.length).toBe(input.length);
    for (let i = 0; i < input.length; i++) {
      expect(decoded[i]).toBeCloseTo(input[i]!, 3);
    }
  });

  it.each([0.75, 1.0, 1.5, 2.0])(
    "preserves pitch while scaling duration at %sx playback speed",
    (speed) => {
      const freqHz = 220;
      const durationSec = 0.5;
      const sine = makeSineWave(freqHz, durationSec);
      const engine = new WsolaPlaybackEngine({
        inputSampleRate: SAMPLE_RATE,
        outputSampleRate: SAMPLE_RATE,
        speed,
      });

      engine.pushPcm16(float32ToPcm16(sine));
      const out = drainAll(engine);

      // Duration should scale inversely with speed (within WSOLA window-tail tolerance)
      const expectedSamples = sine.length / speed;
      expect(out.length).toBeGreaterThan(expectedSamples * 0.78);
      expect(out.length).toBeLessThan(expectedSamples * 1.15);

      // Fundamental pitch must stay at ~220 Hz (NOT shifted to 220 * speed!)
      const measuredFreq = estimateFrequencyHz(out, SAMPLE_RATE);
      expect(measuredFreq).toBeGreaterThan(freqHz * 0.92);
      expect(measuredFreq).toBeLessThan(freqHz * 1.08);
    },
  );

  it("immediately flushes all queued audio on barge-in with zero trailing bleed", () => {
    const engine = new WsolaPlaybackEngine({
      inputSampleRate: SAMPLE_RATE,
      outputSampleRate: SAMPLE_RATE,
      speed: 1.5,
    });
    engine.pushPcm16(float32ToPcm16(makeSineWave(300, 0.4)));
    expect(engine.bufferedInputSamples).toBeGreaterThan(0);

    // Read one active block to confirm audio is playing
    const active = new Float32Array(128);
    expect(engine.readOutput(active)).toBeGreaterThan(0);

    // Barge-in flush must clear all queued audio immediately
    engine.flush();
    expect(engine.bufferedInputSamples).toBe(0);

    const afterFlush = new Float32Array(128);
    const rms = engine.readOutput(afterFlush);
    expect(rms).toBe(0);
    expect(afterFlush.every((sample) => sample === 0)).toBe(true);
  });

  it("resamples 24 kHz audio cleanly to 48 kHz output sample rate", () => {
    const freqHz = 240;
    const engine = new WsolaPlaybackEngine({
      inputSampleRate: SAMPLE_RATE,
      outputSampleRate: 48_000,
      speed: 1.0,
    });
    engine.pushPcm16(float32ToPcm16(makeSineWave(freqHz, 0.25)));
    const out = drainAll(engine);

    // At 48 kHz, 0.25s should yield ~12,000 samples with 240 Hz fundamental
    expect(out.length).toBeGreaterThan(11_000);
    const measuredFreq = estimateFrequencyHz(out, 48_000);
    expect(measuredFreq).toBeGreaterThan(freqHz * 0.95);
    expect(measuredFreq).toBeLessThan(freqHz * 1.05);
  });

  it("handles mid-stream speed changes without NaN or clipping", () => {
    const engine = new WsolaPlaybackEngine({
      inputSampleRate: SAMPLE_RATE,
      outputSampleRate: SAMPLE_RATE,
      speed: 1.0,
    });
    engine.pushSamples(makeSineWave(200, 0.2));
    const block = new Float32Array(128);
    engine.readOutput(block);

    engine.setSpeed(1.75);
    engine.pushSamples(makeSineWave(200, 0.2));
    const out = drainAll(engine);
    expect(out.length).toBeGreaterThan(0);
    for (let i = 0; i < out.length; i++) {
      expect(Number.isFinite(out[i]!)).toBe(true);
      expect(Math.abs(out[i]!)).toBeLessThanOrEqual(1);
    }
  });

  it("sustains 0.75x playback over 24 seconds of 24 kHz input at 48 kHz without dropping speech, and flushes cleanly", () => {
    const engine = new WsolaPlaybackEngine({
      inputSampleRate: SAMPLE_RATE,
      outputSampleRate: 48_000,
      speed: 0.75,
    });
    const fullTone = makeSineWave(200, 24);
    const block = new Float32Array(128);
    let renderedSamples = 0;

    // Stream 24s in 960-sample (40ms) chunks, reading 15 x 128-sample (40ms at 48 kHz) blocks per chunk.
    for (let offset = 0; offset < fullTone.length; offset += 960) {
      engine.pushSamples(fullTone.subarray(offset, Math.min(offset + 960, fullTone.length)));
      for (let r = 0; r < 15; r++) {
        const rms = engine.readOutput(block);
        if (rms > 0) {
          renderedSamples += block.length;
        }
      }
    }

    // Drain remaining buffered output (~8s of tail at 0.75x)
    for (let guard = 0; guard < 10_000; guard++) {
      const rms = engine.readOutput(block);
      if (rms === 0 && block.every((v) => v === 0)) {
        break;
      }
      renderedSamples += block.length;
    }

    const totalSeconds = renderedSamples / 48_000;
    // 24s / 0.75 = 32s; must not truncate to ~28s.
    expect(totalSeconds).toBeGreaterThan(31.2);
    expect(totalSeconds).toBeLessThan(32.5);

    // Queue another chunk and verify flush() clears it immediately.
    engine.pushSamples(makeSineWave(200, 1.0));
    expect(engine.bufferedInputSamples).toBeGreaterThan(0);
    engine.flush();
    expect(engine.bufferedInputSamples).toBe(0);
    expect(engine.readOutput(block)).toBe(0);
    expect(block.every((v) => v === 0)).toBe(true);
  });

  it("applies mid-reply speed change from 1x to 2x to already-buffered audio immediately", () => {
    const engine = new WsolaPlaybackEngine({
      inputSampleRate: SAMPLE_RATE,
      outputSampleRate: 48_000,
      speed: 1.0,
    });
    engine.pushSamples(makeSineWave(220, 1.0));

    // Render one 128-sample block at 1x, then switch to 2x.
    const firstBlock = new Float32Array(128);
    expect(engine.readOutput(firstBlock)).toBeGreaterThan(0);

    engine.setSpeed(2.0);
    const remaining = drainAll(engine);
    const remainingSeconds = remaining.length / 48_000;

    // Remaining ~0.997s of raw input stretched at 2x must drain in ~0.5s, not ~1.0s.
    expect(remainingSeconds).toBeGreaterThan(0.42);
    expect(remainingSeconds).toBeLessThan(0.58);
  });

  it.each([0.75, 1.5, 2.0])(
    "drains end-of-turn residual tail cleanly at %sx without carrying audio into the next turn, while flush() discards it",
    (speed) => {
      const engine = new WsolaPlaybackEngine({
        inputSampleRate: SAMPLE_RATE,
        outputSampleRate: 48_000,
        speed,
      });

      // Feed 1s of silence followed by a 20 ms (480-sample) positive marker.
      const reply = new Float32Array(SAMPLE_RATE + 480);
      reply.fill(0.5, SAMPLE_RATE);
      engine.pushSamples(reply);
      engine.drain();

      const block = new Float32Array(128);
      let markerEnergy = 0;
      for (let guard = 0; guard < 20_000; guard++) {
        engine.readOutput(block);
        for (let i = 0; i < block.length; i++) {
          if (block[i]! > 0.05) {
            markerEnergy += block[i]!;
          }
        }
        if (engine.bufferedInputSamples === 0 && block.every((v) => v === 0)) {
          break;
        }
      }

      // Marker must have played out and left zero residual input buffered.
      expect(markerEnergy).toBeGreaterThan(10);
      expect(engine.bufferedInputSamples).toBe(0);

      // Next turn starting with silence must contain zero leftover marker energy.
      engine.pushSamples(new Float32Array(SAMPLE_RATE / 4));
      engine.drain();
      let nextTurnMax = 0;
      for (let guard = 0; guard < 500; guard++) {
        engine.readOutput(block);
        for (let i = 0; i < block.length; i++) {
          nextTurnMax = Math.max(nextTurnMax, Math.abs(block[i]!));
        }
      }
      expect(nextTurnMax).toBe(0);

      // Contrast with barge-in flush(): discards queued marker immediately.
      engine.pushSamples(reply);
      engine.flush();
      expect(engine.bufferedInputSamples).toBe(0);
      expect(engine.readOutput(block)).toBe(0);
      expect(block.every((v) => v === 0)).toBe(true);
    },
  );
});
