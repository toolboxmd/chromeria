import type { PromachosVoiceTranscriptEntry } from "@t3tools/contracts/promachosVoice";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import type * as Cue from "../../contextmd/Cue.ts";

const DEFAULT_GEMINI_LIVE_WS_URL =
  "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";

export const DEFAULT_PROMACHOS_VOICE_APP_CONTEXT_MAX_BYTES = 16 * 1024;
export const DEFAULT_PROMACHOS_VOICE_THINKING_LEVEL = "MEDIUM" as const;
export const DEFAULT_PROMACHOS_VOICE_SHELL_TIMEOUT_MS = 20_000;
export const MAX_PROMACHOS_VOICE_SHELL_TIMEOUT_MS = 60_000;

export type GeminiLiveThinkingLevel = "MINIMAL" | "LOW" | "MEDIUM" | "HIGH";

export interface PromachosVoiceRuntimeConfig {
  /** Overrideable in tests to target a local fake Gemini Live WebSocket server. */
  readonly endpointUrl: string;
  readonly admissionTokenTtl: Duration.Duration;
  readonly disconnectGrace: Duration.Duration;
  readonly idleTimeout: Duration.Duration;
  readonly maxDuration: Duration.Duration;
  readonly setupTimeout: Duration.Duration;
  readonly titleGenerationTimeout: Duration.Duration;
  readonly appContextMaxBytes: number;
  /** Thinking level sent for `models/gemini-4*` sessions (defaults to `"MEDIUM"`). */
  readonly thinkingLevel: GeminiLiveThinkingLevel;
  /** Default and max timeouts for the direct `run_command` tool. */
  readonly shellTimeoutMs: number;
  readonly maxShellTimeoutMs: number;
  /** Optional ContextMD serving config path override (defaults to `CONTEXTMD_SERVING_CONFIG` / `~/.config/contextmd/serving.json`). */
  readonly contextmdConfigPath?: string | undefined;
  /** Optional Cue HTTP transport override for deterministic testing. */
  readonly contextmdCueTransport?: ((baseUrl: string) => Cue.Transport) | undefined;
  /** Optional custom short-title generator; falls back to TextGeneration or "Voice chat". */
  readonly titleGenerator?: (input: {
    readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
  }) => Effect.Effect<string | null>;
}

export const defaultPromachosVoiceConfig: PromachosVoiceRuntimeConfig = {
  endpointUrl: DEFAULT_GEMINI_LIVE_WS_URL,
  admissionTokenTtl: Duration.seconds(30),
  disconnectGrace: Duration.seconds(15),
  idleTimeout: Duration.minutes(5),
  maxDuration: Duration.minutes(60),
  setupTimeout: Duration.seconds(15),
  titleGenerationTimeout: Duration.seconds(5),
  appContextMaxBytes: DEFAULT_PROMACHOS_VOICE_APP_CONTEXT_MAX_BYTES,
  thinkingLevel: DEFAULT_PROMACHOS_VOICE_THINKING_LEVEL,
  shellTimeoutMs: DEFAULT_PROMACHOS_VOICE_SHELL_TIMEOUT_MS,
  maxShellTimeoutMs: MAX_PROMACHOS_VOICE_SHELL_TIMEOUT_MS,
};

export class PromachosVoiceConfig extends Context.Service<
  PromachosVoiceConfig,
  PromachosVoiceRuntimeConfig
>()("t3/promachos/voice/PromachosVoiceConfig") {}

export const layer = Layer.succeed(PromachosVoiceConfig, defaultPromachosVoiceConfig);

export const makeLayer = (overrides: Partial<PromachosVoiceRuntimeConfig>) =>
  Layer.succeed(PromachosVoiceConfig, {
    ...defaultPromachosVoiceConfig,
    ...overrides,
  });
