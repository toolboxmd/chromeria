import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { ForkCommitGuardRejected, type ForkCommitPlan } from "../childThreads/ForkCommitPlan.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { type WightThread, wightIdle } from "./wightMode.ts";

const isGuardRejected = Schema.is(ForkCommitGuardRejected);

const storageCleanupIdle = (thread: WightThread): boolean =>
  thread.archivedAt === null &&
  thread.deletedAt === null &&
  thread.pendingRuntimeRequest === null &&
  thread.activeRunId === null &&
  !thread.hasPendingRuns &&
  (thread.status === "idle" ||
    thread.status === "completed" ||
    thread.status === "interrupted" ||
    thread.status === "failed" ||
    thread.status === "cancelled" ||
    thread.status === "rolled_back");

export const readWightThread = Effect.fn("Wight.readThread")(function* (threadId: ThreadId) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const shell = yield* projections.getThreadShell(threadId);
  if (shell === null) return undefined;
  const sql = yield* SqlClient.SqlClient;
  // The shell hides silent runs (idle compactions, keep-warm pings), so read the runs themselves.
  const pending = yield* sql`
    SELECT 1 FROM orchestration_v2_projection_runs
    WHERE thread_id = ${threadId}
      AND status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
    LIMIT 1
  `;
  return { ...shell, hasPendingRuns: pending.length > 0 };
});

/** A stale idle-mode turn never creates a run, a message or a queued continuation. */
export function idleAdmissionPlan(
  command: Extract<OrchestrationV2ServerCommand, { type: "message.dispatch" }>,
): ForkCommitPlan | null {
  const expected = command.idleAdmission;
  if (expected === undefined) return null;
  const threadId = command.threadId;
  return {
    guards: [
      Effect.gen(function* () {
        const current = yield* readWightThread(threadId);
        if (current === undefined)
          return yield* new ForkCommitGuardRejected({ threadId, kind: "state_conflict" });
        const idleOk =
          expected.mode === "storageCleanup" ? storageCleanupIdle(current) : wightIdle(current);
        if (
          command.creationSource !== "server" ||
          command.dispatchMode?.type !== "start_immediately" ||
          !idleOk ||
          current.latestRunId !== expected.latestRunId ||
          DateTime.toEpochMillis(current.updatedAt) !== expected.updatedAt ||
          current.providerInstanceId !== expected.providerInstanceId
        )
          return yield* new ForkCommitGuardRejected({ threadId, kind: "state_conflict" });
      }).pipe(
        Effect.mapError((error) =>
          isGuardRejected(error)
            ? error
            : new ForkCommitGuardRejected({ threadId, kind: "storage_failure" }),
        ),
      ),
    ],
    mutations: [],
  };
}
