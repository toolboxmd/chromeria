import { PROMACHOS_VOICE_PRESET_VOICES } from "@t3tools/contracts/promachosVoice";

export const PROMACHOS_VOICE_SPEED_OPTIONS = [0.75, 1.0, 1.25, 1.5, 1.75, 2.0] as const;

export const PROMACHOS_VOICE_LANGUAGE_OPTIONS = [
  "auto",
  "en",
  "pl",
  "es",
  "de",
  "fr",
  "it",
  "pt",
  "ja",
  "ko",
  "zh",
  "nl",
  "sv",
  "ru",
  "uk",
  "ar",
  "hi",
] as const;

export { PROMACHOS_VOICE_PRESET_VOICES };

export function formatVoiceSpeedLabel(speed: number): string {
  return `${Number(speed.toFixed(2))}x`;
}
