import type { PromachosVoiceTranscriptEntry } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

const DEFAULT_GEMINI_LIVE_WS_URL =
  "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";

export const DEFAULT_PROMACHOS_VOICE_APP_CONTEXT_MAX_BYTES = 16 * 1024;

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
