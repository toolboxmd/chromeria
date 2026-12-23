import {
  DEFAULT_PROMACHOS_VOICE_LANGUAGE,
  DEFAULT_PROMACHOS_VOICE_MODEL,
  DEFAULT_PROMACHOS_VOICE_NAME,
  DEFAULT_PROMACHOS_VOICE_SPEED,
  PROMACHOS_VOICE_PRESET_VOICES,
  isSecretReference,
  type SettingsSecretValue,
} from "@t3tools/contracts";

export const PROMACHOS_VOICE_SPEED_OPTIONS = [0.75, 1.0, 1.25, 1.5, 1.75, 2.0] as const;

export const PROMACHOS_VOICE_LANGUAGE_OPTIONS = [
  { code: "auto", nativeName: "" },
  { code: "en", nativeName: "English" },
  { code: "pl", nativeName: "Polski" },
  { code: "de", nativeName: "Deutsch" },
  { code: "es", nativeName: "Español" },
  { code: "fr", nativeName: "Français" },
  { code: "ja", nativeName: "日本語" },
  { code: "ko", nativeName: "한국어" },
  { code: "pt-BR", nativeName: "Português (Brasil)" },
  { code: "ru", nativeName: "Русский" },
  { code: "sv", nativeName: "Svenska" },
  { code: "zh", nativeName: "中文" },
] as const;

export const PROMACHOS_VOICE_DEFAULTS = {
  model: DEFAULT_PROMACHOS_VOICE_MODEL,
  voice: DEFAULT_PROMACHOS_VOICE_NAME,
  speed: DEFAULT_PROMACHOS_VOICE_SPEED,
  language: DEFAULT_PROMACHOS_VOICE_LANGUAGE,
} as const;

export const PROMACHOS_VOICE_CHOICES = PROMACHOS_VOICE_PRESET_VOICES;

export function hasConfiguredGeminiVoiceKey(
  value: SettingsSecretValue | null | undefined,
): boolean {
  if (value === null || value === undefined) return false;
  if (isSecretReference(value)) return value.reference.trim().length > 0;
  return value.trim().length > 0;
}

export function formatVoiceCallDuration(durationSeconds: number): string {
  const safe = Number.isFinite(durationSeconds) ? Math.max(0, Math.floor(durationSeconds)) : 0;
  const minutes = Math.floor(safe / 60);
  const seconds = safe % 60;
  return `${String(minutes).padStart(2, "0")}:${String(seconds).padStart(2, "0")}`;
}

export function languageDisplayName(code: string, autoLabel: string): string {
  if (code === "auto" || code.trim().length === 0) return autoLabel;
  return PROMACHOS_VOICE_LANGUAGE_OPTIONS.find((item) => item.code === code)?.nativeName || code;
}

export function formatVoiceReceiptTitle(
  title: string | null | undefined,
  fallbackTitle: string,
): string {
  const trimmed = title?.trim() ?? "";
  return trimmed.length > 0 ? trimmed : fallbackTitle;
}

const speedFormatCache = new Map<string, Intl.NumberFormat>();

export function formatVoiceSpeed(speed: number, locale: string): string {
  let formatter = speedFormatCache.get(locale);
  if (formatter === undefined) {
    formatter = new Intl.NumberFormat(locale);
    speedFormatCache.set(locale, formatter);
  }
  return formatter.format(speed);
}

export function formatVoiceReceiptLabel(
  receipt: { readonly title?: string | null; readonly durationSeconds: number },
  fallbackTitle: string,
): string {
  const title = formatVoiceReceiptTitle(receipt.title, fallbackTitle);
  const duration = formatVoiceCallDuration(receipt.durationSeconds);
  return `${title} · ${duration}`;
}
