import * as SchemaTransformation from "effect/SchemaTransformation";
import {
  CommandId,
  MessageId,
  NodeId,
  NonNegativeInt,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ModelSelection } from "@t3tools/contracts/modelSelection";
import { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import { SpectrumTranscriptAppend } from "@t3tools/contracts/spectrum";
import * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";

export const SpectrumReport = OrchestrationV2Command.pipe(
  Schema.refine(
    (command): command is Extract<OrchestrationV2Command, { type: "message.dispatch" }> =>
      command.type === "message.dispatch",
  ),
);

export const Participant = Schema.Struct({
  threadId: ThreadId,
  label: Schema.String,
  selection: ModelSelection,
  /** Later candidates, tried in order on launch refusal or mid-run terminal failure. */
  fallbacks: Schema.Array(ModelSelection).pipe(Schema.withDecodingDefault(Effect.succeed([]))),
  /** Candidates already tried on this slot, so a restart never repeats them. */
  attempted: Schema.Array(ModelSelection).pipe(Schema.withDecodingDefault(Effect.succeed([]))),
  instructions: Schema.optional(Schema.String),
  /**
   * What this member's thread already holds of a free discussion: the first `entries` transcript
   * entries plus its own `reply`. Absent means its next prompt carries the whole discussion.
   */
  delivered: Schema.optionalKey(
    Schema.Struct({ entries: NonNegativeInt, reply: MessageId, runId: RunId }),
  ),
});
export type Participant = typeof Participant.Type;

export const SpectrumSlot = Schema.Struct({
  threadId: ThreadId,
  commandId: CommandId,
  messageId: MessageId,
  runId: Schema.NullOr(RunId),
  replyIds: Schema.NullOr(Schema.Array(MessageId)),
  /** The transcript range `[from, to)` a free-mode prompt covers, fixed when it is prepared. */
  covers: Schema.optionalKey(Schema.Struct({ from: NonNegativeInt, to: NonNegativeInt })),
});
export type SpectrumSlot = typeof SpectrumSlot.Type;

export const SpectrumRound = Schema.Struct({
  generation: NonNegativeInt,
  step: NonNegativeInt,
  phase: Schema.Literals(["independent", "relay", "synthesis", "free", "moderation", "summary"]),
  slots: Schema.Array(SpectrumSlot),
  /** Council relay rounds run so far, this one included. Older saved rounds lack it: see `relaysOf`. */
  relays: Schema.optionalKey(NonNegativeInt),
  /** On White's council turn: the relay it reads, whose answers also open the next relay. */
  answers: Schema.optionalKey(Schema.Array(SpectrumSlot)),
  /** Transcript entries White's thread holds after its latest council turn in this cycle. */
  whiteSeen: Schema.optionalKey(NonNegativeInt),
  /** White asked for another relay round instead of writing the synthesis. */
  continued: Schema.optionalKey(Schema.Literal(true)),
  /** That request cannot run a relay round (nothing asked, or at the limit), so White is re-asked. */
  unasked: Schema.optionalKey(Schema.Literal(true)),
  /** White's one re-ask after such a request. */
  reask: Schema.optionalKey(Schema.Literal(true)),
});
export type SpectrumRound = typeof SpectrumRound.Type;

/** Free mode's persisted moderation progress, so a restart never repeats a White call. */
export const FreeProgress = Schema.Struct({
  cycle: NonNegativeInt,
  /** Color turns taken this cycle, the opening round included. */
  turns: NonNegativeInt,
  next: Schema.Union([
    Schema.Struct({ type: Schema.Literal("color"), participant: NonNegativeInt }),
    Schema.Struct({
      type: Schema.Literal("moderation"),
      reask: Schema.Boolean,
      retried: Schema.Boolean,
    }),
    Schema.Struct({ type: Schema.Literal("summary"), retried: Schema.Boolean }),
  ]),
});
export type FreeProgress = typeof FreeProgress.Type;

// Only durable command data goes in the outbox, never closures or provider handles.
const OutboxCommand = Schema.Union([OrchestrationV2Command, SpectrumTranscriptAppend]);
const SpectrumStateValue = Schema.Struct({
  automationCertificateId: Schema.optionalKey(Schema.String),
  version: Schema.Literal(2),
  threadId: ThreadId,
  callerThreadId: ThreadId,
  callerRunId: Schema.NullOr(RunId),
  scheduledTaskId: Schema.NullOr(ScheduledTaskId),
  schedulerRunId: Schema.NullOr(Schema.String),
  question: Schema.String,
  mode: Schema.Literals(["council", "free"]),
  turnsPerColor: Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 12 })).pipe(
    Schema.withDecodingDefault(Effect.succeed(3)),
  ),
  limit: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  /** Spectra started without a separate White member: the Color at this index acts as White. */
  moderator: Schema.optionalKey(NonNegativeInt),
  /** White's own member: it writes the synthesis, moderation and summary, never a Color turn. */
  white: Schema.optionalKey(Participant),
  participants: Schema.Array(Participant).check(
    Schema.isMinLength(2),
    Schema.isMaxLength(8),
    Schema.makeFilter((participants) =>
      new Set(participants.map((participant) => participant.threadId)).size === participants.length
        ? true
        : "Spectrum participants must have distinct thread IDs.",
    ),
  ),
  generation: NonNegativeInt,
  revision: NonNegativeInt,
  status: Schema.Literals(["active", "settled", "retired"]),
  cycle: NonNegativeInt,
  round: Schema.NullOr(SpectrumRound),
  transcript: Schema.Array(MessageId),
  inbox: Schema.Array(MessageId),
  outbox: Schema.Array(OutboxCommand),
  free: Schema.NullOr(FreeProgress).pipe(Schema.withDecodingDefault(Effect.succeed(null))),
  report: Schema.NullOr(SpectrumReport).pipe(Schema.withDecodingDefault(Effect.succeed(null))),
  /** The caller's delegated task row for an agent-started Spectrum; user starts have none. */
  delegatedTaskId: Schema.NullOr(NodeId).pipe(Schema.withDecodingDefault(Effect.succeed(null))),
  reportAbandonment: Schema.NullOr(
    Schema.Struct({
      commandId: CommandId,
      person: Schema.String,
      abandonedAt: Schema.DateTimeUtcFromString,
    }),
  ).pipe(Schema.withDecodingDefault(Effect.succeed(null))),
  /** Deduplication keys for usage-limit recovery notices already surfaced to the caller. */
  recoveryNotices: Schema.optionalKey(Schema.Array(Schema.String)),
}).check(
  Schema.makeFilter((state) => {
    if (state.white === undefined)
      return state.moderator !== undefined && state.moderator < state.participants.length
        ? true
        : "White must be its own member or a participating Color.";
    if (state.moderator !== undefined) return "White cannot be both a member and a Color.";
    return state.participants.every((color) => color.threadId !== state.white!.threadId)
      ? true
      : "White must have its own thread.";
  }),
);
const StampedSpectrum = Schema.Struct({
  version: Schema.Literal("destination-automation-v1"),
  status: SpectrumStateValue.fields.status,
  state: SpectrumStateValue,
});
export const SpectrumState = Schema.Union([SpectrumStateValue, StampedSpectrum]).pipe(
  Schema.decodeTo(
    Schema.toType(SpectrumStateValue),
    SchemaTransformation.transform({
      decode: (value) => (value.version === "destination-automation-v1" ? value.state : value),
      encode: (value) =>
        value.automationCertificateId === undefined
          ? value
          : { version: "destination-automation-v1" as const, status: value.status, state: value },
    }),
  ),
);
export type SpectrumState = typeof SpectrumState.Type;

export const whiteOf = (state: SpectrumState): Participant =>
  state.white ?? state.participants[state.moderator!]!;

/** Every member with a thread: the Colors, then a separate White. */
export const membersOf = (state: SpectrumState): ReadonlyArray<Participant> =>
  state.white === undefined ? state.participants : [...state.participants, state.white];

export const memberOf = (state: SpectrumState, threadId: string): Participant | undefined =>
  membersOf(state).find((member) => member.threadId === threadId);

/** The member with nothing counted as delivered, so its next prompt is whole. */
export const undelivered = ({ delivered: _, ...member }: Participant): Participant => member;

/** The state's members with one of them replaced, wherever it sits. */
export const withMember = (
  state: SpectrumState,
  member: Participant,
): Pick<SpectrumState, "participants" | "white"> => ({
  participants: state.participants.map((color) =>
    color.threadId === member.threadId ? member : color,
  ),
  ...(state.white?.threadId === member.threadId ? { white: member } : {}),
});

/** Consumed by the shared fork commit seam, inside the command transaction. */
export const SpectrumMutation = Schema.Struct({
  expectedRevision: NonNegativeInt,
  expectedGeneration: NonNegativeInt,
  state: SpectrumState,
});
export type SpectrumMutation = typeof SpectrumMutation.Type;
