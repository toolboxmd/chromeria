import { routineSpan } from "@t3tools/shared/observability";
import { RecoveryWaitSignals } from "../peer/recoveryWaitSignals.ts";
import { IsoDateTime, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type OrchestrationV2Run,
  OrchestrationV2AppThreadJson,
  OrchestrationV2RunJson,
  OrchestrationV2TurnItemJson,
} from "@t3tools/contracts/orchestrationV2";
import type { OrchestratorMcpThreadRun } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

import * as DateTime from "effect/DateTime";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";
import { retirementState } from "../childThreads/retirement.ts";
import { sameModelSelection } from "./recoveryPolicy.ts";

const identity = { sourceRunId: RunId, threadId: ThreadId };
/** Automatic recovery facts; abandoned never records a human report-abandon instruction. */
export const RecoveryOutcome = Schema.Union([
  Schema.Struct({
    ...identity,
    status: Schema.Literal("pending"),
    reason: Schema.Literals(["decision", "retry", "reset"]),
  }),
  Schema.Struct({
    ...identity,
    status: Schema.Literal("decided"),
    outcome: Schema.Literal("retried"),
    successorRunId: RunId,
  }),
  Schema.Struct({
    ...identity,
    status: Schema.Literal("decided"),
    outcome: Schema.Literal("not_retryable"),
    reason: Schema.Literals([
      "non_mcp",
      "superseded",
      "non_retryable",
      "missing_failure",
      "exhausted",
      "opted_out",
      "invalid_reset",
    ]),
  }),
  Schema.Struct({
    ...identity,
    status: Schema.Literal("decided"),
    outcome: Schema.Literal("abandoned"),
    reason: Schema.Literals(["stopped_or_retired", "ineligible", "interrupted", "cancelled"]),
  }),
]);
export type RecoveryOutcome = typeof RecoveryOutcome.Type;
const Json = Schema.fromJsonString(RecoveryOutcome);
const encode = Schema.encodeSync(Json);
const decode = Schema.decodeUnknownSync(Json);

const UNSENT_USAGE_LIMIT_RESUME = `status='cancelled' AND json_extract(payload_json,'$.startedAt') IS NULL
  AND json_extract(payload_json,'$.usageLimitContinuationOfRunId')
    IS json_extract(payload_json,'$.forkPrismContinuationSourceRunId')`;

/** An unsent usage-limit resume that a later resend of the same source replaces. */
export const isUnsentUsageLimitResume = (
  run: Pick<
    OrchestrationV2Run,
    "status" | "startedAt" | "usageLimitContinuationOfRunId" | "forkPrismContinuationSourceRunId"
  >,
) =>
  run.status === "cancelled" &&
  run.startedAt === null &&
  run.forkPrismContinuationSourceRunId !== undefined &&
  run.usageLimitContinuationOfRunId === run.forkPrismContinuationSourceRunId;

export const initializeRecoveryHistory = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE IF NOT EXISTS fork_prism_recovery_outcomes (
    source_run_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, status TEXT NOT NULL, payload_json TEXT NOT NULL
  )`;
  yield* sql`CREATE INDEX IF NOT EXISTS fork_prism_recovery_outcomes_pending
    ON fork_prism_recovery_outcomes(status, thread_id)`;
  yield* sql`CREATE INDEX IF NOT EXISTS fork_prism_recovery_outcomes_pending_partial
    ON fork_prism_recovery_outcomes(thread_id, source_run_id)
    WHERE status = 'pending'`;
  yield* sql`CREATE INDEX IF NOT EXISTS fork_prism_runs_failed
    ON orchestration_v2_projection_runs(thread_id, run_id)
    WHERE status = 'failed'`;
  yield* sql`CREATE INDEX IF NOT EXISTS fork_prism_runs_continuation_interrupted
    ON orchestration_v2_projection_runs(thread_id, run_id)
    WHERE status IN ('interrupted','cancelled','rolled_back')
      AND json_extract(payload_json,'$.forkPrismContinuationSourceRunId') IS NOT NULL`;
  // Upstream resends a usage-limit resume cancelled before it started as a new run. The name stays,
  // so an older build's CREATE ... IF NOT EXISTS skips this partial index after a rollback.
  yield* sql.withTransaction(
    Effect.gen(function* () {
      const existing = yield* sql<{ sql: string }>`SELECT sql FROM sqlite_master
        WHERE type='index' AND name='fork_prism_continuation_source'`;
      if (existing[0] !== undefined && !existing[0].sql.includes("usageLimitContinuationOfRunId"))
        yield* sql`DROP INDEX fork_prism_continuation_source`;
      yield* sql`CREATE UNIQUE INDEX IF NOT EXISTS fork_prism_continuation_source
        ON orchestration_v2_projection_runs(json_extract(payload_json,'$.forkPrismContinuationSourceRunId'))
        WHERE json_extract(payload_json,'$.forkPrismContinuationSourceRunId') IS NOT NULL
          AND NOT (${sql.literal(UNSENT_USAGE_LIMIT_RESUME)})`;
    }),
  );
  yield* sql`CREATE UNIQUE INDEX IF NOT EXISTS fork_prism_recovery_successor
    ON fork_prism_recovery_outcomes(json_extract(payload_json,'$.successorRunId'))
    WHERE json_extract(payload_json,'$.outcome')='retried'`;
});

/** Read through the caller's SqlClient, including its current commit transaction. Missing is undecided. */
export const readRecoveryOutcome = Effect.fn("Prism.readRecoveryOutcome", {
  attributes: routineSpan,
})(function* (
  sourceRunId: RunId,
): Effect.fn.Return<RecoveryOutcome | null, SqlError.SqlError, SqlClient.SqlClient> {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{
    payload_json: string;
  }>`SELECT payload_json FROM fork_prism_recovery_outcomes
    WHERE source_run_id=${sourceRunId}`;
  return rows[0] === undefined ? null : decode(rows[0].payload_json);
});

/** Observers may conclude pending facts, never replace a conclusive decision or a historical link. */
export const writeRecoveryOutcome = Effect.fn("Prism.writeRecoveryOutcome")(function* (
  outcome: RecoveryOutcome,
) {
  const sql = yield* SqlClient.SqlClient;
  // A wait observes recovery too; unchanged pending observations must not wake themselves.
  const changed = yield* sql<{
    thread_id: string;
  }>`INSERT INTO fork_prism_recovery_outcomes(source_run_id,thread_id,status,payload_json)
    VALUES (${outcome.sourceRunId},${outcome.threadId},${outcome.status},${encode(outcome)})
    ON CONFLICT(source_run_id) DO UPDATE SET status=excluded.status,payload_json=excluded.payload_json
    WHERE fork_prism_recovery_outcomes.status='pending'
      AND fork_prism_recovery_outcomes.payload_json<>excluded.payload_json
    RETURNING thread_id`;
  if (changed.length > 0) yield* (yield* RecoveryWaitSignals).publish(outcome.threadId);
});

/** Moves a retried decision from an unsent usage-limit resume to the run that resends it. */
export const supersedeUnsentContinuation = Effect.fn("Prism.supersedeUnsentContinuation")(
  function* (input: {
    readonly sourceRunId: RunId;
    readonly threadId: ThreadId;
    readonly unsentRunId: RunId;
    readonly successorRunId: RunId;
  }) {
    const sql = yield* SqlClient.SqlClient;
    const outcome: RecoveryOutcome = {
      sourceRunId: input.sourceRunId,
      threadId: input.threadId,
      status: "decided",
      outcome: "retried",
      successorRunId: input.successorRunId,
    };
    const changed = yield* sql<{ thread_id: string }>`UPDATE fork_prism_recovery_outcomes
      SET payload_json=${encode(outcome)}
      WHERE source_run_id=${input.sourceRunId} AND status='decided'
        AND json_extract(payload_json,'$.outcome')='retried'
        AND json_extract(payload_json,'$.successorRunId')=${input.unsentRunId}
      RETURNING thread_id`;
    if (changed.length > 0) yield* (yield* RecoveryWaitSignals).publish(input.threadId);
    return changed.length > 0;
  },
);

export type RecoveryState = {
  readonly decision: RecoveryOutcome | null;
  readonly admittedContinuations: ReadonlyArray<{
    readonly sourceRunId: RunId;
    readonly successorRunId: RunId;
    readonly threadId: ThreadId;
  }>;
  readonly pendingRecovery: {
    readonly sourceRunId: RunId;
    readonly reason: "retry" | "reset";
  } | null;
};
const decodeRun = Schema.decodeUnknownSync(Schema.fromJsonString(OrchestrationV2RunJson));
const decodeThread = Schema.decodeUnknownSync(Schema.fromJsonString(OrchestrationV2AppThreadJson));
const decodeItem = Schema.decodeUnknownSync(Schema.fromJsonString(OrchestrationV2TurnItemJson));

/** Admissions outrank historical decisions. Pending recovery is read from current persisted intent. */
export const readRecoveryState = Effect.fn("Prism.readRecoveryState")(function* (
  sourceRunId: RunId,
): Effect.fn.Return<RecoveryState, SqlError.SqlError, SqlClient.SqlClient> {
  const sql = yield* SqlClient.SqlClient;
  const decision = yield* readRecoveryOutcome(sourceRunId);
  const admitted = yield* sql<{ run_id: string; thread_id: string }>`SELECT run_id,thread_id
    FROM orchestration_v2_projection_runs
    WHERE json_extract(payload_json,'$.forkPrismContinuationSourceRunId') IS NOT NULL AND json_extract(payload_json,'$.forkPrismContinuationSourceRunId')=${sourceRunId}
      AND NOT (${sql.literal(UNSENT_USAGE_LIMIT_RESUME)})
    ORDER BY ordinal,run_id`;
  const admittedContinuations = admitted.map((row) => ({
    sourceRunId,
    successorRunId: RunId.make(row.run_id),
    threadId: ThreadId.make(row.thread_id),
  }));
  const result: RecoveryState = { decision, admittedContinuations, pendingRecovery: null };
  if (admittedContinuations.length > 0) return result;
  const rows = yield* sql<{
    run_json: string;
    thread_json: string;
  }>`SELECT r.payload_json AS run_json,t.payload_json AS thread_json
    FROM orchestration_v2_projection_runs r JOIN orchestration_v2_projection_threads t ON t.thread_id=r.thread_id
    WHERE r.run_id=${sourceRunId} AND r.status='failed' AND r.run_id=(
      SELECT run_id FROM orchestration_v2_projection_runs WHERE thread_id=r.thread_id AND status<>'queued'
        AND NOT(status='cancelled' AND json_extract(payload_json,'$.startedAt') IS NULL)
      ORDER BY (completed_at IS NULL) DESC,completed_at DESC,ordinal DESC,run_id DESC LIMIT 1)`;
  if (rows[0] === undefined) return result;
  const run = decodeRun(rows[0].run_json);
  const thread = decodeThread(rows[0].thread_json);
  if (
    thread.archivedAt !== null ||
    thread.deletedAt !== null ||
    thread.settledOverride === "settled" ||
    !sameModelSelection(thread.modelSelection, run.modelSelection)
  )
    return result;
  const ancestors = yield* sql<{
    payload_json: string;
  }>`WITH RECURSIVE ancestry(thread_id,payload_json) AS (
    SELECT thread_id,payload_json FROM orchestration_v2_projection_threads WHERE thread_id=${thread.id}
    UNION SELECT parent.thread_id,parent.payload_json FROM ancestry child JOIN orchestration_v2_projection_threads parent
      ON parent.thread_id=json_extract(child.payload_json,'$.lineage.parentThreadId')
      WHERE json_extract(child.payload_json,'$.lineage.relationshipToParent')='subagent'
    ) SELECT payload_json FROM ancestry`;
  const retirement = retirementState(
    thread,
    new Map(
      ancestors.map((row) => {
        const ancestor = decodeThread(row.payload_json);
        return [ancestor.id, ancestor] as const;
      }),
    ),
  );
  if (retirement.retired || !retirement.complete) return result;
  const requests =
    yield* sql`SELECT 1 FROM orchestration_v2_projection_runtime_requests WHERE thread_id=${thread.id} AND status='pending' LIMIT 1`;
  if (requests.length > 0) return result;
  const items = yield* sql<{
    payload_json: string;
  }>`SELECT payload_json FROM orchestration_v2_projection_turn_items
    WHERE thread_id=${thread.id} AND run_id=${sourceRunId} AND type IN('error','run_interrupt_request')`;
  const turnItems = items.map((row) => decodeItem(row.payload_json));
  if (turnItems.some((item) => item.type === "run_interrupt_request")) return result;
  const failure = latestRootProviderFailure(run, turnItems);
  const recovery = thread.limitRecovery;
  if (
    failure?.class === "usage_limit" &&
    recovery?.runId === sourceRunId &&
    recovery.resetAt === failure.resetAt &&
    recovery.autoResume &&
    Number.isFinite(Date.parse(recovery.resetAt)) &&
    Date.parse(recovery.resetAt) > DateTime.toEpochMillis(run.completedAt ?? run.requestedAt)
  ) {
    return { ...result, pendingRecovery: { sourceRunId, reason: "reset" } };
  }
  if (failure?.class === "usage_limit" && recovery?.runId === sourceRunId && !recovery.autoResume)
    return result;
  const controllers = yield* sql<{ state: string }>`SELECT state FROM fork_prism_recovery
    WHERE source_run_id=${sourceRunId} AND state IN('retry_pending','retry_started','reset_wait')`;
  if (controllers[0] !== undefined)
    return {
      ...result,
      pendingRecovery: {
        sourceRunId,
        reason: controllers[0].state === "reset_wait" ? "reset" : "retry",
      },
    };
  return result;
});

/** Reads the scheduled quota reset timestamp for a run waiting on reset recovery. */
export const readPendingRecoveryResetAt = Effect.fn("Prism.readPendingRecoveryResetAt")(function* (
  sourceRunId: RunId,
): Effect.fn.Return<IsoDateTime | null, SqlError.SqlError, SqlClient.SqlClient> {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly reset_at: string | null }>`SELECT
    CASE WHEN json_extract(t.payload_json,'$.limitRecovery.runId')=${sourceRunId}
      THEN json_extract(t.payload_json,'$.limitRecovery.resetAt')
      ELSE json_extract(c.payload_json,'$.resetAt') END AS reset_at
    FROM orchestration_v2_projection_runs r
    JOIN orchestration_v2_projection_threads t ON t.thread_id=r.thread_id
    LEFT JOIN fork_prism_recovery c ON c.thread_id=t.thread_id AND c.source_run_id=${sourceRunId}
    WHERE r.run_id=${sourceRunId}`;
  const resetAt = rows[0]?.reset_at;
  return resetAt !== undefined && resetAt !== null && Number.isFinite(Date.parse(resetAt))
    ? IsoDateTime.make(resetAt)
    : null;
});

/** Public read projection, without observing a failure or changing recovery policy. */
export const readRunRecovery = Effect.fn("Prism.readRunRecovery")(function* (
  run: OrchestrationV2Run,
): Effect.fn.Return<
  NonNullable<OrchestratorMcpThreadRun["recovery"]>,
  SqlError.SqlError,
  SqlClient.SqlClient
> {
  if (
    run.status !== "failed" &&
    !(
      run.forkPrismContinuationSourceRunId !== undefined &&
      ["interrupted", "cancelled", "rolled_back"].includes(run.status)
    )
  )
    return { state: "none" };
  const sql = yield* SqlClient.SqlClient;
  return yield* sql.withTransaction(
    Effect.gen(function* () {
      const state = yield* readRecoveryState(run.id);
      const successorRunId = state.admittedContinuations.find(
        (entry) => entry.threadId === run.threadId,
      )?.successorRunId;
      if (successorRunId !== undefined) return { state: "continued_by" as const, successorRunId };
      const decision = state.decision;
      if (decision?.status === "decided" && decision.outcome === "retried")
        return { state: "continued_by" as const, successorRunId: decision.successorRunId };
      // Current persisted intent can re-enable a previously declined quota resume.
      if (state.pendingRecovery?.reason === "reset") {
        const resetAt = yield* readPendingRecoveryResetAt(run.id);
        if (resetAt !== null) return { state: "waiting_on_quota" as const, resetAt };
      }
      if (state.pendingRecovery?.reason === "retry")
        return {
          state: "recovery_scheduled" as const,
          reason: "retry" as const,
          expectedStartAt: null,
        };
      if (decision?.status === "decided")
        return { state: "given_up" as const, reason: decision.reason };
      return { state: "none" as const };
    }),
  );
});
