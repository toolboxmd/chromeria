/**
 * Pure zero-dependency numeric DSP constants for Promachos voice AudioWorklet modules.
 * Must NEVER import `@t3tools/contracts` or Effect (which reference `TextEncoder` / Node APIs
 * unavailable inside `AudioWorkletGlobalScope`).
 */
export const VOICE_INPUT_SAMPLE_RATE = 16_000 as const;
export const VOICE_OUTPUT_SAMPLE_RATE = 24_000 as const;
/** 20 ms at 16 kHz mono = 320 samples = 640 bytes PCM16 per uplink frame. */
export const VOICE_CAPTURE_FRAME_SAMPLES = 320 as const;
const VOICE_MIN_SPEED = 0.75 as const;
const VOICE_MAX_SPEED = 2.0 as const;
const VOICE_DEFAULT_SPEED = 1.0 as const;

export function clampVoiceSpeed(value: number): number {
  if (!Number.isFinite(value)) return VOICE_DEFAULT_SPEED;
  return Math.min(VOICE_MAX_SPEED, Math.max(VOICE_MIN_SPEED, value));
}
