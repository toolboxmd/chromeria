import * as Effect from "effect/Effect";
import * as Rpc from "effect/rpc/Rpc";
import * as RpcGroup from "effect/rpc/RpcGroup";
import * as Schema from "effect/Schema";

import { EnvironmentAuthorizationError } from "./auth.ts";
import {
  CommandId,
  IsoDateTime,
  NonNegativeInt,
  ProjectId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { ModelSelection } from "./modelSelection.ts";
import { ProviderInteractionMode, RuntimeMode } from "./providerPolicy.ts";

export const PROMACHOS_VOICE_WS_PATH = "/ws/promachos-voice" as const;

export const DEFAULT_PROMACHOS_VOICE_MODEL = "gemini-4-live" as const;
export const DEFAULT_PROMACHOS_VOICE_NAME = "Puck" as const;
export const DEFAULT_PROMACHOS_VOICE_SPEED = 1.0 as const;
export const MIN_PROMACHOS_VOICE_SPEED = 0.75 as const;
export const MAX_PROMACHOS_VOICE_SPEED = 2.0 as const;
export const DEFAULT_PROMACHOS_VOICE_LANGUAGE = "auto" as const;

export const PROMACHOS_VOICE_INPUT_SAMPLE_RATE = 16_000 as const;
export const PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE = 24_000 as const;

export const PROMACHOS_VOICE_PRESET_VOICES = [
  "Puck",
  "Charon",
  "Kore",
  "Fenrir",
  "Aoede",
  "Leda",
  "Orus",
  "Zephyr",
] as const;

export const PROMACHOS_VOICE_WS_METHODS = {
  startVoiceCall: "promachos.startVoiceCall",
  getVoiceCallTranscript: "promachos.getVoiceCallTranscript",
} as const;

export const PromachosVoiceCallId = TrimmedNonEmptyString.pipe(
  Schema.brand("PromachosVoiceCallId"),
);
export type PromachosVoiceCallId = typeof PromachosVoiceCallId.Type;

export const PromachosVoiceSpeed = Schema.Finite.check(
  Schema.isBetween({
    minimum: MIN_PROMACHOS_VOICE_SPEED,
    maximum: MAX_PROMACHOS_VOICE_SPEED,
  }),
);
export type PromachosVoiceSpeed = typeof PromachosVoiceSpeed.Type;

export function clampPromachosVoiceSpeed(value: number): number {
  if (!Number.isFinite(value)) return DEFAULT_PROMACHOS_VOICE_SPEED;
  return Math.min(MAX_PROMACHOS_VOICE_SPEED, Math.max(MIN_PROMACHOS_VOICE_SPEED, value));
}

export const PromachosVoiceSettings = Schema.Struct({
  model: TrimmedNonEmptyString.pipe(
    Schema.withDecodingDefault(Effect.succeed(DEFAULT_PROMACHOS_VOICE_MODEL)),
  ),
  voice: TrimmedNonEmptyString.pipe(
    Schema.withDecodingDefault(Effect.succeed(DEFAULT_PROMACHOS_VOICE_NAME)),
  ),
  speed: PromachosVoiceSpeed.pipe(
    Schema.withDecodingDefault(Effect.succeed(DEFAULT_PROMACHOS_VOICE_SPEED)),
  ),
  language: TrimmedNonEmptyString.pipe(
    Schema.withDecodingDefault(Effect.succeed(DEFAULT_PROMACHOS_VOICE_LANGUAGE)),
  ),
});
export type PromachosVoiceSettings = typeof PromachosVoiceSettings.Type;

export const PromachosVoiceSettingsPatch = Schema.Struct({
  model: Schema.optionalKey(TrimmedNonEmptyString),
  voice: Schema.optionalKey(TrimmedNonEmptyString),
  speed: Schema.optionalKey(PromachosVoiceSpeed),
  language: Schema.optionalKey(TrimmedNonEmptyString),
});
export type PromachosVoiceSettingsPatch = typeof PromachosVoiceSettingsPatch.Type;

export const DEFAULT_PROMACHOS_VOICE_SETTINGS: PromachosVoiceSettings = {
  model: DEFAULT_PROMACHOS_VOICE_MODEL,
  voice: DEFAULT_PROMACHOS_VOICE_NAME,
  speed: DEFAULT_PROMACHOS_VOICE_SPEED,
  language: DEFAULT_PROMACHOS_VOICE_LANGUAGE,
};

export const PromachosVoiceCallEndReason = Schema.Literals([
  "hangup",
  "disconnect_timeout",
  "idle_timeout",
  "max_duration",
  "session_revoked",
  "upstream_error",
  "client_error",
  "server_shutdown",
]);
export type PromachosVoiceCallEndReason = typeof PromachosVoiceCallEndReason.Type;

export const PromachosVoiceCallStatus = Schema.Literals(["active", "receipt_pending", "finalized"]);
export type PromachosVoiceCallStatus = typeof PromachosVoiceCallStatus.Type;

export const PromachosVoiceSpeaker = Schema.Literals(["user", "assistant"]);
export type PromachosVoiceSpeaker = typeof PromachosVoiceSpeaker.Type;

export const PromachosVoiceTranscriptEntry = Schema.Struct({
  id: TrimmedNonEmptyString,
  speaker: PromachosVoiceSpeaker,
  text: Schema.String,
  timestamp: IsoDateTime,
  freshContextOrdinal: Schema.optional(Schema.NullOr(NonNegativeInt)),
});
export type PromachosVoiceTranscriptEntry = typeof PromachosVoiceTranscriptEntry.Type;

/** Lightweight receipt metadata stored on a `system_notice` turn item. */
export const VoiceCallReceipt = Schema.Struct({
  callId: PromachosVoiceCallId,
  title: TrimmedNonEmptyString,
  durationSeconds: NonNegativeInt,
  startedAt: IsoDateTime,
  endedAt: IsoDateTime,
  entryCount: NonNegativeInt,
  endReason: Schema.optional(PromachosVoiceCallEndReason),
});
export type VoiceCallReceipt = typeof VoiceCallReceipt.Type;

export const PromachosVoiceCallErrorCode = Schema.Literals([
  "busy",
  "missing_api_key",
  "unreadable_api_key",
  "thread_not_found",
  "thread_ineligible",
  "draft_materialize_failed",
  "not_found",
  "internal_error",
]);
export type PromachosVoiceCallErrorCode = typeof PromachosVoiceCallErrorCode.Type;

export class PromachosVoiceCallError extends Schema.TaggedError<PromachosVoiceCallError>()(
  "PromachosVoiceCallError",
  {
    code: PromachosVoiceCallErrorCode,
    detail: Schema.String,
    activeCallId: Schema.optional(PromachosVoiceCallId),
    activeThreadId: Schema.optional(ThreadId),
  },
) {
  override get message(): string {
    return this.detail;
  }
}

export const PromachosVoiceMaterializeDraftInput = Schema.Struct({
  commandId: CommandId,
  projectId: Schema.optional(ProjectId),
  title: Schema.optional(TrimmedNonEmptyString),
  modelSelection: Schema.optional(ModelSelection),
  runtimeMode: Schema.optional(RuntimeMode),
  interactionMode: Schema.optional(ProviderInteractionMode),
});
export type PromachosVoiceMaterializeDraftInput = typeof PromachosVoiceMaterializeDraftInput.Type;

export const PromachosStartVoiceCallInput = Schema.Struct({
  threadId: Schema.optional(ThreadId),
  materializeDraft: Schema.optional(PromachosVoiceMaterializeDraftInput),
  model: Schema.optional(TrimmedNonEmptyString),
  voice: Schema.optional(TrimmedNonEmptyString),
  speed: Schema.optional(PromachosVoiceSpeed),
  language: Schema.optional(TrimmedNonEmptyString),
});
export type PromachosStartVoiceCallInput = typeof PromachosStartVoiceCallInput.Type;

export const PromachosStartVoiceCallResult = Schema.Struct({
  callId: PromachosVoiceCallId,
  threadId: ThreadId,
  wsPath: Schema.String,
  token: TrimmedNonEmptyString,
  expiresAt: IsoDateTime,
  model: TrimmedNonEmptyString,
  voice: TrimmedNonEmptyString,
  speed: PromachosVoiceSpeed,
  language: TrimmedNonEmptyString,
  inputSampleRate: Schema.Literal(PROMACHOS_VOICE_INPUT_SAMPLE_RATE),
  outputSampleRate: Schema.Literal(PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE),
});
export type PromachosStartVoiceCallResult = typeof PromachosStartVoiceCallResult.Type;

export const PromachosGetVoiceCallTranscriptInput = Schema.Struct({
  threadId: ThreadId,
  callId: PromachosVoiceCallId,
});
export type PromachosGetVoiceCallTranscriptInput = typeof PromachosGetVoiceCallTranscriptInput.Type;

export const PromachosVoiceCallTranscript = Schema.Struct({
  callId: PromachosVoiceCallId,
  threadId: ThreadId,
  title: TrimmedNonEmptyString,
  status: PromachosVoiceCallStatus,
  startedAt: IsoDateTime,
  endedAt: Schema.NullOr(IsoDateTime),
  durationSeconds: NonNegativeInt,
  model: TrimmedNonEmptyString,
  voice: TrimmedNonEmptyString,
  language: TrimmedNonEmptyString,
  endReason: Schema.NullOr(PromachosVoiceCallEndReason),
  freshContextOrdinal: Schema.optional(NonNegativeInt),
  entries: Schema.Array(PromachosVoiceTranscriptEntry),
});
export type PromachosVoiceCallTranscript = typeof PromachosVoiceCallTranscript.Type;

export const PromachosVoiceRpcGroup = RpcGroup.make(
  Rpc.make(PROMACHOS_VOICE_WS_METHODS.startVoiceCall, {
    payload: PromachosStartVoiceCallInput,
    success: PromachosStartVoiceCallResult,
    error: Schema.Union([PromachosVoiceCallError, EnvironmentAuthorizationError]),
  }),
  Rpc.make(PROMACHOS_VOICE_WS_METHODS.getVoiceCallTranscript, {
    payload: PromachosGetVoiceCallTranscriptInput,
    success: PromachosVoiceCallTranscript,
    error: Schema.Union([PromachosVoiceCallError, EnvironmentAuthorizationError]),
  }),
);

export const PromachosVoiceClientFrame = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("hangup"),
  }),
  Schema.Struct({
    type: Schema.Literal("mute"),
    muted: Schema.Boolean,
  }),
  Schema.Struct({
    type: Schema.Literal("update_settings"),
    voice: Schema.optional(TrimmedNonEmptyString),
    speed: Schema.optional(PromachosVoiceSpeed),
    language: Schema.optional(TrimmedNonEmptyString),
  }),
  Schema.Struct({
    type: Schema.Literal("ping"),
    ts: Schema.optional(Schema.Finite),
  }),
]);
export type PromachosVoiceClientFrame = typeof PromachosVoiceClientFrame.Type;

export const PromachosVoiceConnectionState = Schema.Literals([
  "connecting",
  "listening",
  "speaking",
  "reconnecting",
  "ended",
]);
export type PromachosVoiceConnectionState = typeof PromachosVoiceConnectionState.Type;

export const PromachosVoiceServerFrame = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("ready"),
    callId: PromachosVoiceCallId,
    threadId: ThreadId,
    model: TrimmedNonEmptyString,
    voice: TrimmedNonEmptyString,
    speed: PromachosVoiceSpeed,
    language: TrimmedNonEmptyString,
    inputSampleRate: Schema.Literal(PROMACHOS_VOICE_INPUT_SAMPLE_RATE),
    outputSampleRate: Schema.Literal(PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE),
    startedAt: IsoDateTime,
  }),
  Schema.Struct({
    type: Schema.Literal("state"),
    state: PromachosVoiceConnectionState,
    detail: Schema.optional(Schema.String),
  }),
  Schema.Struct({
    type: Schema.Literal("transcript"),
    speaker: PromachosVoiceSpeaker,
    text: Schema.String,
    final: Schema.Boolean,
    entryId: Schema.optional(TrimmedNonEmptyString),
    timestamp: IsoDateTime,
  }),
  Schema.Struct({
    type: Schema.Literal("playback_flush"),
    reason: Schema.Literals(["barge_in", "reconnecting", "ended"]),
  }),
  Schema.Struct({
    type: Schema.Literal("settings_applied"),
    voice: TrimmedNonEmptyString,
    speed: PromachosVoiceSpeed,
    language: TrimmedNonEmptyString,
    appliedImmediately: Schema.Boolean,
    note: Schema.optional(Schema.String),
  }),
  Schema.Struct({
    type: Schema.Literal("tool_event"),
    toolName: TrimmedNonEmptyString,
    status: Schema.Literals(["started", "completed", "cancelled", "refused"]),
    summary: Schema.optional(Schema.String),
  }),
  Schema.Struct({
    type: Schema.Literal("ended"),
    callId: PromachosVoiceCallId,
    title: TrimmedNonEmptyString,
    durationSeconds: NonNegativeInt,
    endReason: PromachosVoiceCallEndReason,
    receiptTurnItemId: Schema.optional(TrimmedNonEmptyString),
  }),
  Schema.Struct({
    type: Schema.Literal("error"),
    code: Schema.String,
    message: Schema.String,
    fatal: Schema.Boolean,
  }),
  Schema.Struct({
    type: Schema.Literal("pong"),
    ts: Schema.optional(Schema.Finite),
  }),
]);
export type PromachosVoiceServerFrame = typeof PromachosVoiceServerFrame.Type;
