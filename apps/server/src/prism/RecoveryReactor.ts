import { CommandId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { readRetirementState } from "../childThreads/retirement.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Projection from "../orchestration-v2/ProjectionStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Coordinator from "./RecoveryCoordinator.ts";
import { readRecoveryProjection } from "./recoveryProjection.ts";
import { retryCommand } from "./recoveryPolicy.ts";

export class RecoveryReactor extends Context.Service<
  RecoveryReactor,
  {
    readonly sweep: Effect.Effect<void>;
  }
>()("t3/prism/RecoveryReactor") {}

/** Shared eligibility for scheduled catch-up and indexed per-thread event recovery. */
export const recoveryCandidates = (sql: SqlClient.SqlClient, threadId?: ThreadId) => sql<{
  thread_id: string;
  source_run_id: string;
}>`
  SELECT r.thread_id,r.run_id AS source_run_id FROM orchestration_v2_projection_runs r
  LEFT JOIN fork_prism_recovery_outcomes h ON h.source_run_id=r.run_id
  WHERE h.source_run_id IS NULL AND r.status='failed'
    ${threadId === undefined ? sql`` : sql`AND r.thread_id=${threadId}`}
  UNION
  SELECT r.thread_id,r.run_id AS source_run_id FROM orchestration_v2_projection_runs r
  LEFT JOIN fork_prism_recovery_outcomes h ON h.source_run_id=r.run_id
  WHERE h.source_run_id IS NULL
    AND r.status IN ('interrupted','cancelled','rolled_back')
    AND json_extract(r.payload_json,'$.forkPrismContinuationSourceRunId') IS NOT NULL
    ${threadId === undefined ? sql`` : sql`AND r.thread_id=${threadId}`}
  UNION SELECT thread_id,source_run_id FROM fork_prism_recovery_outcomes WHERE status='pending'
    ${threadId === undefined ? sql`` : sql`AND thread_id=${threadId}`}
  UNION SELECT thread_id,source_run_id FROM fork_prism_recovery WHERE state NOT IN ('closed','cancelled')
    ${threadId === undefined ? sql`` : sql`AND thread_id=${threadId}`}
`;

export const layer = Layer.effect(
  RecoveryReactor,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const coordinator = yield* Coordinator.RecoveryCoordinator;
    const settings = yield* ServerSettings.ServerSettingsService;
    const projections = yield* Projection.ProjectionStoreV2;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const scheduler = yield* Scheduler.Scheduler;
    const permit = yield* Semaphore.make(1);
    const afterRunId = yield* Ref.make("");
    const reconcileSource = Effect.fn("RecoveryReactor.reconcileSource")(
      function* (threadId: ThreadId, sourceRunId: RunId) {
        const latest = yield* sql<{
          run_id: string;
        }>`SELECT run_id FROM orchestration_v2_projection_runs
            WHERE thread_id=${threadId} AND status <> 'queued'
              AND NOT (status='cancelled' AND json_extract(payload_json,'$.startedAt') IS NULL)
            ORDER BY (completed_at IS NULL) DESC,completed_at DESC,ordinal DESC,run_id DESC LIMIT 1`;
        const runIds = [
          sourceRunId,
          ...(latest[0] === undefined ? [] : [RunId.make(latest[0].run_id)]),
        ];
        const projection = yield* readRecoveryProjection(threadId, runIds).pipe(
          Effect.provideService(Projection.ProjectionStoreV2, projections),
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.provideService(ServerSettings.ServerSettingsService, settings),
        );
        const retirement = yield* readRetirementState(threadId).pipe(
          Effect.provideService(Projection.ProjectionStoreV2, projections),
        );
        const record = yield* coordinator.observe(
          projection,
          retirement.retired || !retirement.complete,
        );
        if (record === null) return;
        const wait =
          record.state === "retry_pending" && record.retryAt !== undefined
            ? { runId: record.sourceRunId, retryAt: record.retryAt }
            : null;
        const shown = projection.thread.transportRecovery;
        if ((shown?.runId ?? null) !== (wait?.runId ?? null) || shown?.retryAt !== wait?.retryAt) {
          yield* threads.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make(
              `transport-wait:${threadId}:${record.sourceRunId}:${wait?.retryAt ?? "clear"}`,
            ),
            threadId,
            transportRecovery: wait,
          });
        }
        const command = retryCommand(record, DateTime.toEpochMillis(yield* DateTime.now));
        // Source eligibility and ancestry are rechecked by the composed commit plans.
        if (command !== null) yield* threads.dispatch(command);
      },
      (effect, threadId, _sourceRunId) =>
        effect.pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("prism.recovery.reconcile-failed", { threadId, cause }),
          ),
        ),
    );
    const reconcile = Effect.gen(function* () {
      // A fair keyset batch covers every unresolved exact source, including old/non-MCP failures.
      // Neither a pending controller nor a newer thread run can starve historical decisions.
      const after = yield* Ref.get(afterRunId);
      const candidates = yield* sql<{ thread_id: string; source_run_id: string }>`
      SELECT thread_id,source_run_id FROM (${recoveryCandidates(sql)})
      WHERE source_run_id > ${after} ORDER BY source_run_id LIMIT 128`;
      yield* Ref.set(afterRunId, candidates.length === 128 ? candidates.at(-1)!.source_run_id : "");
      const changedThreads = new Set<ThreadId>();
      for (const candidate of candidates) {
        const threadId = ThreadId.make(candidate.thread_id);
        yield* reconcileSource(threadId, RunId.make(candidate.source_run_id));
        changedThreads.add(threadId);
      }
      for (const threadId of changedThreads) yield* orchestrator.recoverDelegatedTask(threadId);
    });
    const sweep = reconcile.pipe(
      permit.withPermits(1),
      Effect.catchCause((cause) => Effect.logWarning("prism.recovery.sweep-failed", { cause })),
    );
    yield* scheduler.register("prism-recovery", sweep);
    const sequence = yield* sink.latestSequence().pipe(Effect.orDie);
    // Event replay covers failures between subscription and server activation; the scheduler covers restarts.
    yield* forkParked(
      sink.stream({ afterSequence: sequence }).pipe(
        Stream.filter(
          (stored) =>
            stored.event.type === "run.updated" || stored.event.type === "thread.metadata-updated",
        ),
        // Coalesce signals already buffered by the event stream, without another scheduler.
        Stream.chunks,
        Stream.runForEach((storedEvents) =>
          Effect.gen(function* () {
            const changed = new Set(storedEvents.map((stored) => stored.event.threadId));
            for (const threadId of changed) {
              // Use the sweep's full eligibility, including immutable outcomes and
              // pending controllers. A stale decided event must not observe newer work.
              const candidates = yield* recoveryCandidates(sql, threadId);
              for (const candidate of candidates)
                yield* reconcileSource(threadId, RunId.make(candidate.source_run_id));
              // Closing Stop/reset/retry state releases only this child's eventual result.
              yield* orchestrator.recoverDelegatedTask(threadId);
            }
          }).pipe(
            permit.withPermits(1),
            Effect.catchCause((cause) =>
              Effect.logWarning("prism.recovery.reconcile-failed", { cause }),
            ),
          ),
        ),
        Effect.catchCause((cause) =>
          Effect.logWarning("prism.recovery.observer-failed", { cause }),
        ),
      ),
    );
    return RecoveryReactor.of({ sweep });
  }),
);
