import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { IsoDateTime, PositiveInt } from "./baseSchemas.ts";
import type { OrchestrationV2ThreadShell } from "./orchestrationV2.ts";
import { WightMode } from "./wight.ts";

/** Pings keep a one-hour prompt cache warm; the margin covers the last request of a run. */
export const KEEP_WARM_INTERVAL_MS = 55 * 60_000;
/** The user's figure: after this long without their message, warming costs more than it saves. */
export const KEEP_WARM_MAX_AWAY_MS = 24 * 60 * 60_000;
/** Default away cap when a new top-level Promachos thread on Claude warms automatically. */
export const PROMACHOS_KEEP_WARM_MAX_AWAY_MS = 9 * 60 * 60_000;
export const KEEP_WARM_PING_TEXT =
  "Keep-warm ping from T3 Code while the user is away. Reply with one word and use no tools.";
const KEEP_WARM_MESSAGE_ID_PREFIX = "keep-warm:";

export const KeepWarmStopReason = Schema.Literals([
  "userAway",
  "usageLimit",
  "archived",
  "settled",
  "unsupportedProvider",
]);
export type KeepWarmStopReason = typeof KeepWarmStopReason.Type;

export const KeepWarmMode = Schema.Struct({
  type: Schema.Literal("keepWarm"),
  enabledAt: IsoDateTime,
  /** A later request than the shell presents (a ping, an idle compaction), so clients see it. */
  hiddenRequestAt: Schema.NullOr(IsoDateTime).pipe(
    Schema.withDecodingDefault(Effect.succeed(null)),
  ),
  /** Per-activation away limit; absent means the manual 24-hour cap. */
  maxAwayMs: Schema.optionalKey(PositiveInt),
  stopped: Schema.NullOr(Schema.Struct({ at: IsoDateTime, reason: KeepWarmStopReason })),
});
export type KeepWarmMode = typeof KeepWarmMode.Type;

/** What a thread does while idle. One entry per thread, so Wight and keep-warm never both act. */
export const ThreadIdleMode = Schema.Union([
  Schema.Struct({ type: Schema.Literal("wight"), ...WightMode.fields }),
  KeepWarmMode,
]);
export type ThreadIdleMode = typeof ThreadIdleMode.Type;

/** Only Claude's subscription cache lives an hour; see toolboxmd/chromeria#928 for each adapter. */
export const supportsKeepWarm = (driver: string | undefined): boolean => driver === "claudeAgent";

/** The server owns this id namespace; the id makes each due ping of an activation one command. */
export const keepWarmPingMessageId = (threadId: string, mode: KeepWarmMode, dueMs: number) =>
  `${KEEP_WARM_MESSAGE_ID_PREFIX}${threadId}:${Date.parse(mode.enabledAt)}:${dueMs}`;
export const isKeepWarmPingMessage = (message: { readonly id: string }): boolean =>
  message.id.startsWith(KEEP_WARM_MESSAGE_ID_PREFIX);
/** Whether a ping message id belongs to this activation, not an earlier one. */
export const isKeepWarmPingOf = (messageId: string, threadId: string, mode: KeepWarmMode) =>
  messageId.startsWith(`${KEEP_WARM_MESSAGE_ID_PREFIX}${threadId}:${Date.parse(mode.enabledAt)}:`);

/** `limitRecovery` outlives its run, so it blocks idle work only while that run is the latest. */
export const awaitsLimitRecovery = (
  thread: Pick<OrchestrationV2ThreadShell, "latestRunId" | "limitRecovery">,
): boolean => thread.limitRecovery != null && thread.limitRecovery.runId === thread.latestRunId;

const epoch = (value: string | null | undefined): number | null => {
  if (value == null) return null;
  const ms = Date.parse(value);
  return Number.isFinite(ms) ? ms : null;
};

/**
 * When a keep-warm thread pings next and when it stops by itself: 55 minutes after the latest
 * request (shown or hidden), and `maxAwayMs` (default 24 hours, 9 hours for default Promachos
 * activation) after the later of the user's latest message and turning keep-warm on.
 */
export function keepWarmSchedule(
  mode: KeepWarmMode,
  thread: {
    readonly latestRunAt: string | null;
    readonly latestUserMessageAt: string | null;
  },
): { readonly nextPingAt: number | null; readonly stopsAt: number } {
  const lastRequest = [epoch(thread.latestRunAt), epoch(mode.hiddenRequestAt)].reduce<
    number | null
  >(
    (latest, time) => (time === null ? latest : latest === null ? time : Math.max(latest, time)),
    null,
  );
  const enabledAt = epoch(mode.enabledAt) ?? 0;
  const userAt = epoch(thread.latestUserMessageAt);
  const maxAwayMs = mode.maxAwayMs ?? KEEP_WARM_MAX_AWAY_MS;
  return {
    nextPingAt: lastRequest === null ? null : lastRequest + KEEP_WARM_INTERVAL_MS,
    stopsAt: Math.max(enabledAt, userAt ?? 0) + maxAwayMs,
  };
}
