import {
  RunId,
  type CommandId,
  type IsoDateTime,
  type MessageId,
  type ScheduledTaskId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import { RESTART_CUT_REASONS } from "@t3tools/shared/restartCut";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

import { ForkCommitGuardRejected, type ForkCommitPlan } from "../childThreads/ForkCommitPlan.ts";
import { runOutcome } from "../orchestration-v2/RestartBackgroundNote.ts";
import * as Recovery from "../prism/RecoveryHistory.ts";
import { holdsTask } from "./state.ts";
import { listCheckStates } from "./store.ts";

/**
 * Exact run handoffs for scheduled tasks (toolboxmd/chromeria#174, D32/D38).
 * The scheduler follows a run only through links persisted on runs and the
 * recovery state Prism records; it never guesses by thread or time.
 */

/** A Spectrum bound to a scheduler run, as Spectrum's state reports it (D32, D40). */
export interface BoundSpectrum {
  readonly status: "active" | "settled" | "retired";
  /** The identity of the current report's `message.dispatch`; null while none was written. */
  readonly report: {
    readonly commandId: CommandId;
    readonly messageId: MessageId;
    readonly threadId: ThreadId;
    /** Still in Spectrum's outbox, not yet dispatched. */
    readonly inOutbox: boolean;
  } | null;
  /** The user's explicit abandonment of a report; it counts only for the current report's command. */
  readonly reportAbandonment: { readonly commandId: CommandId } | null;
  /**
   * The current report attempt Spectrum will not deliver again on its own: its
   * last allowed attempt failed after recovery concluded, it failed without
   * retry, or it was explicitly stopped. `reason` is shown to the user. It
   * counts only for the current report's command.
   */
  readonly reportNeedsYou: { readonly commandId: CommandId; readonly reason: string } | null;
}

/** Where the reports bound to a scheduler run leave it (D40). */
export type ReportFence =
  | { readonly kind: "released" }
  | { readonly kind: "waiting" }
  | { readonly kind: "needs-you"; readonly reason: string };

/** Spectrum provides the Spectrums bound to a scheduler run; without Spectrum there are none. */
export class ScheduledTaskSpectra extends Context.Reference<{
  readonly boundTo: (
    schedulerRunId: string,
  ) => Effect.Effect<ReadonlyArray<BoundSpectrum>, SqlError.SqlError, SqlClient.SqlClient>;
}>("t3/scheduledTaskChecks/ScheduledTaskSpectra", {
  defaultValue: () => ({ boundTo: () => Effect.succeed([]) }),
}) {}

const TERMINAL = new Set(["completed", "failed", "interrupted", "cancelled", "rolled_back"]);
const SETTLED_RESTART_EFFECTS = new Set(["succeeded", "failed", "cancelled"]);
const MAX_HOPS = 32;
const decodeRunStatus = Schema.decodeUnknownSync(OrchestrationV2Run.fields.status);
const decodeRestart = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      restartCancelledBackgroundWork: OrchestrationV2Run.fields.restartCancelledBackgroundWork,
      restartCut: Schema.optional(Schema.Struct({ reason: Schema.optional(Schema.String) })),
    }),
  ),
);

interface RunRow {
  readonly run_id: string;
  readonly status: string;
  readonly payload_json: string;
  readonly user_message_id: string | null;
  readonly restart_source: string | null;
  readonly prism_source: string | null;
}

const readRun = (sql: SqlClient.SqlClient, where: { readonly runId: string }) =>
  sql<RunRow>`
    SELECT run_id, status, payload_json,
      json_extract(payload_json, '$.userMessageId') AS user_message_id,
      json_extract(payload_json, '$.restartContinuationOfRunId') AS restart_source,
      json_extract(payload_json, '$.forkPrismContinuationSourceRunId') AS prism_source
    FROM orchestration_v2_projection_runs WHERE run_id = ${where.runId}
  `.pipe(Effect.map((rows) => rows[0]));

const readRunByMessage = (sql: SqlClient.SqlClient, threadId: string, messageId: string) =>
  sql<{ readonly run_id: string }>`
    SELECT run_id FROM orchestration_v2_projection_runs
    WHERE thread_id = ${threadId}
      AND json_extract(payload_json, '$.userMessageId') = ${messageId}
    LIMIT 1
  `.pipe(Effect.map((rows) => rows[0]?.run_id));

/** Upstream's own restart continuation of a run, linked on the successor. */
const restartSuccessor = (sql: SqlClient.SqlClient, runId: string) =>
  sql<{ readonly run_id: string }>`
    SELECT run_id FROM orchestration_v2_projection_runs
    WHERE json_extract(payload_json, '$.restartContinuationOfRunId') = ${runId}
    LIMIT 1
  `.pipe(Effect.map((rows) => rows[0]?.run_id));

/** Pending Prism automatic recovery holding a run in the waiting state. */
export interface PendingRecoveryWait {
  readonly runId: RunId;
  readonly reason: "retry" | "reset";
  readonly resetAt: IsoDateTime | null;
}

/**
 * Where a run's work stands after following its exact continuations. Nothing will continue
 * `stopped` work, which a person stopped, or `ended` work, which failed or a restart cut.
 */
export type RunEnd =
  | { readonly kind: "waiting" }
  | { readonly kind: "completed"; readonly runId: string }
  | { readonly kind: "stopped"; readonly runId: string }
  | { readonly kind: "ended"; readonly runId: string };

export type FollowedRun =
  | { readonly kind: "waiting"; readonly pendingRecovery: PendingRecoveryWait | null }
  | Exclude<RunEnd, { readonly kind: "waiting" }>;

export const followRunDetailed = Effect.fn("ScheduledTaskChecks.followRunDetailed")(function* (
  runId: string,
) {
  const sql = yield* SqlClient.SqlClient;
  let current = runId;
  for (let hop = 0; hop < MAX_HOPS; hop += 1) {
    const run = yield* readRun(sql, { runId: current });
    if (run === undefined) return { kind: "waiting", pendingRecovery: null } satisfies FollowedRun;
    if (!TERMINAL.has(run.status))
      return { kind: "waiting", pendingRecovery: null } satisfies FollowedRun;
    const restarted = yield* restartSuccessor(sql, current);
    if (restarted !== undefined) {
      current = restarted;
      continue;
    }
    // Native recovery commits this intent with the cancelled-work projection.
    // Its settled effect may have declined without emitting a successor run.
    const restart = (yield* sql<{ readonly status: string }>`
      SELECT status FROM orchestration_v2_effect_outbox
      WHERE effect_id = ${`effect:restart-continuation:${current}`}
    `)[0];
    const restarting = restart !== undefined && !SETTLED_RESTART_EFFECTS.has(restart.status);
    const { restartCut, ...restartWork } = decodeRestart(run.payload_json);
    const outcome = runOutcome({ status: decodeRunStatus(run.status), ...restartWork });
    // Prism's recovery state for this run (D38). An admitted continuation, linked
    // from the successor run itself, is followed first; the index admits at most
    // one, so more is never chosen between. Pending recovery, such as a
    // re-enabled reset, holds even over a recorded opt-out, as does a failure without a decision.
    const recovery = yield* Recovery.readRecoveryState(RunId.make(current));
    const [admitted, ...more] = recovery.admittedContinuations;
    if (admitted !== undefined) {
      if (more.length > 0) return { kind: "waiting", pendingRecovery: null } satisfies FollowedRun;
      current = admitted.successorRunId;
      continue;
    }
    const decision = recovery.decision;
    if (recovery.pendingRecovery !== null) {
      const resetAt =
        recovery.pendingRecovery.reason === "reset"
          ? yield* Recovery.readPendingRecoveryResetAt(recovery.pendingRecovery.sourceRunId)
          : null;
      return {
        kind: "waiting",
        pendingRecovery: {
          runId: recovery.pendingRecovery.sourceRunId,
          reason: recovery.pendingRecovery.reason,
          resetAt,
        },
      } satisfies FollowedRun;
    }
    if (restarting || decision?.status === "pending")
      return { kind: "waiting", pendingRecovery: null } satisfies FollowedRun;
    if (outcome === "completed") return { kind: "completed", runId: current } satisfies FollowedRun;
    // A retry is admitted with its run, so a decided retry without one is not done yet.
    if (decision?.outcome === "retried")
      return { kind: "waiting", pendingRecovery: null } satisfies FollowedRun;
    if (
      ((run.status === "completed" || run.status === "cancelled") && outcome === "interrupted") ||
      (run.status === "cancelled" &&
        (restart !== undefined || restartCut !== undefined) &&
        restartCut?.reason !== RESTART_CUT_REASONS.STOP_REQUESTED)
    )
      return { kind: "ended", runId: current } satisfies FollowedRun;
    // Prism recovers only failed runs, so a stopped one may never get a decision.
    if (run.status !== "failed") return { kind: "stopped", runId: current } satisfies FollowedRun;
    if (decision === null) return { kind: "waiting", pendingRecovery: null } satisfies FollowedRun;
    // Not retryable, or recovery abandoned it on its own: the scheduler decides now.
    return { kind: "ended", runId: current } satisfies FollowedRun;
  }
  return { kind: "waiting", pendingRecovery: null } satisfies FollowedRun;
});

export const followRun = Effect.fn("ScheduledTaskChecks.followRun")(function* (runId: string) {
  const followed = yield* followRunDetailed(runId);
  return followed.kind === "waiting" ? ({ kind: "waiting" } satisfies RunEnd) : followed;
});

/** Rechecks the exact effective end before a caller commits a reply or failure. */
export function runEndUnchanged(
  threadId: ThreadId,
  sourceRunId: string,
  expected: Exclude<RunEnd, { readonly kind: "waiting" }>,
): ForkCommitPlan {
  return {
    guards: [
      Effect.gen(function* () {
        const current = yield* followRun(sourceRunId);
        if (
          current.kind === "waiting" ||
          current.kind !== expected.kind ||
          current.runId !== expected.runId
        )
          return yield* new ForkCommitGuardRejected({ threadId, kind: "state_conflict" });
      }).pipe(
        Effect.catchTags({
          SqlError: () => new ForkCommitGuardRejected({ threadId, kind: "storage_failure" }),
        }),
      ),
    ],
    mutations: [],
  };
}

/** Where the run started by one scheduler send stands; waiting until that send has a run. */
export const followSend = Effect.fn("ScheduledTaskChecks.followSend")(function* (
  threadId: ThreadId,
  messageId: MessageId,
) {
  const sql = yield* SqlClient.SqlClient;
  const runId = yield* readRunByMessage(sql, threadId, messageId);
  return runId === undefined ? ({ kind: "waiting" } satisfies RunEnd) : yield* followRun(runId);
});

/**
 * The completion fence (D32, D40): the scheduler run releases once each bound Spectrum's
 * current report completed through its exact continuations or the user abandoned it.
 * A report that needs the user makes the run need the user.
 */
export const reportsFence = Effect.fn("ScheduledTaskChecks.reportsFence")(function* (
  schedulerRunId: string,
) {
  const sql = yield* SqlClient.SqlClient;
  const spectra = yield* ScheduledTaskSpectra;
  let fence: ReportFence = { kind: "released" };
  for (const spectrum of yield* spectra.boundTo(schedulerRunId)) {
    const held = yield* spectrumFence(sql, spectrum);
    if (held.kind === "needs-you") return held;
    if (held.kind === "waiting") fence = held;
  }
  return fence;
});

const spectrumFence = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  spectrum: BoundSpectrum,
) {
  const waiting: ReportFence = { kind: "waiting" };
  const report = spectrum.report;
  // Only the current report's command counts; a null report or an older attempt is ignored.
  const needsYou =
    report !== null && spectrum.reportNeedsYou?.commandId === report.commandId
      ? ({ kind: "needs-you", reason: spectrum.reportNeedsYou.reason } satisfies ReportFence)
      : null;
  // An unsettled Spectrum never releases the run, though a report that needs you says so.
  if (spectrum.status === "active") return needsYou ?? waiting;
  if (report === null)
    return spectrum.status === "retired" ? ({ kind: "released" } satisfies ReportFence) : waiting;
  // The user's abandonment of the current report is the way out, needs-you included.
  if (spectrum.reportAbandonment?.commandId === report.commandId)
    return { kind: "released" } satisfies ReportFence;
  if (needsYou !== null) return needsYou;
  if (report.inOutbox) return waiting;
  const receipts = yield* sql<{ readonly status: string }>`
    SELECT status FROM orchestration_command_receipts WHERE command_id = ${report.commandId}
  `;
  // No receipt yet, or a rejected one: Spectrum still owes this or a new attempt.
  if (receipts[0]?.status !== "accepted") return waiting;
  // Only a completed report turn delivers it; an ended one waits for Spectrum's next attempt.
  const end = yield* followSend(report.threadId, report.messageId);
  return end.kind === "completed" ? ({ kind: "released" } satisfies ReportFence) : waiting;
});

/**
 * Exact binding at Spectrum start (D32): the scheduler run whose recorded send
 * started the caller's run, following the caller back through persisted
 * continuation links only. Null when the caller is not a scheduler run's work.
 */
export const resolveSchedulerRun = Effect.fn("ScheduledTaskChecks.resolveSchedulerRun")(
  function* (input: { readonly callerThreadId: ThreadId; readonly callerRunId: RunId }) {
    const sql = yield* SqlClient.SqlClient;
    let current: string = input.callerRunId;
    let origin: RunRow | undefined;
    for (let hop = 0; hop < MAX_HOPS && origin === undefined; hop += 1) {
      const run = yield* readRun(sql, { runId: current });
      if (run === undefined) return null;
      const source = run.restart_source ?? run.prism_source;
      if (source === null) origin = run;
      else current = source;
    }
    if (origin?.user_message_id == null) return null;
    for (const state of yield* listCheckStates()) {
      for (const run of state.runs) {
        if (!holdsTask(state, run) || run.threadId !== input.callerThreadId) continue;
        if (run.sends.some((send) => send.messageId === origin.user_message_id))
          return { scheduledTaskId: state.taskId, schedulerRunId: run.id } as const;
      }
    }
    return null;
  },
);

/**
 * A guard for Spectrum's registration commit plan: the scheduler run must
 * still be unfinished and bound to the caller's thread. Spectrum registers
 * unbound when it rejects.
 */
export const schedulerRunOpenGuard = Effect.fn("ScheduledTaskCheckHandoff.schedulerRunOpenGuard")(
  function* (input: {
    readonly scheduledTaskId: ScheduledTaskId;
    readonly schedulerRunId: string;
    readonly callerThreadId: ThreadId;
  }) {
    const states = yield* listCheckStates();
    const state = states.find((entry) => entry.taskId === input.scheduledTaskId);
    const run = state?.runs.find((entry) => entry.id === input.schedulerRunId);
    if (
      state === undefined ||
      run === undefined ||
      !holdsTask(state, run) ||
      run.threadId !== input.callerThreadId
    )
      return yield* new ForkCommitGuardRejected({
        threadId: input.callerThreadId,
        kind: "state_conflict",
      });
  },
  (effect, input) =>
    effect.pipe(
      Effect.catchTags({
        SqlError: () =>
          Effect.fail(
            new ForkCommitGuardRejected({
              threadId: input.callerThreadId,
              kind: "storage_failure",
            }),
          ),
        SchemaError: () =>
          Effect.fail(
            new ForkCommitGuardRejected({
              threadId: input.callerThreadId,
              kind: "storage_failure",
            }),
          ),
      }),
    ),
);
