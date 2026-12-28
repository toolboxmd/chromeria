import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { descendantQuery } from "../childThreads/stopDescendants.ts";
import { ForkCommitGuardRejected, type ForkCommitPlan } from "../childThreads/ForkCommitPlan.ts";
import { readSpectrum } from "./store.ts";

const sameCommand = Schema.toEquivalence(OrchestrationV2Command);
/** Exact run cancellation never holds a newer run's queue. Admission is rebuilt on replay. */
export function spectrumCancellationPlan(
  threadId: ThreadId,
  generation: number,
  command: OrchestrationV2Command,
): ForkCommitPlan {
  return {
    guards: [
      Effect.gen(function* () {
        const found = yield* readSpectrum(threadId);
        if (
          Option.isNone(found) ||
          found.value.generation !== generation ||
          (command.type !== "run.interrupt" && command.type !== "queued-run.cancel") ||
          (command.type === "run.interrupt" && command.holdQueue === true) ||
          !found.value.outbox.some(
            (pending) =>
              pending.type !== "spectrum.transcript.append" && sameCommand(pending, command),
          )
        )
          return yield* new ForkCommitGuardRejected({ threadId, kind: "state_conflict" });
      }).pipe(
        Effect.mapError((error) =>
          error._tag === "ForkCommitGuardRejected"
            ? error
            : new ForkCommitGuardRejected({ threadId, kind: "storage_failure" }),
        ),
      ),
    ],
    mutations: [],
  };
}

/** Planning-time enumeration also catches launches committed after Stop's original snapshot. */
export const ownedActiveRuns = Effect.fn("Spectrum.ownedActiveRuns")(function* (
  threadId: ThreadId,
) {
  const sql = yield* SqlClient.SqlClient;
  return yield* sql<{
    thread_id: string;
    run_id: string;
    status: string;
  }>`SELECT r.thread_id, r.run_id, r.status
    FROM (${descendantQuery(sql, threadId)}) o
    CROSS JOIN orchestration_v2_projection_runs r ON r.thread_id = o.thread_id
    WHERE r.status NOT IN('completed','failed','interrupted','cancelled','rolled_back')`;
});

export const ownedThreads = Effect.fn("Spectrum.ownedThreads")(function* (threadId: ThreadId) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{
    thread_id: string;
  }>`SELECT thread_id FROM (${descendantQuery(sql, threadId)})`;
  return rows.map((row) => ThreadId.make(row.thread_id));
});

/** A reopen cannot discard the cancellation generation while owned work is still live. */
export function ownedRunsDrainedPlan(
  threadId: ThreadId,
  descendants: readonly ThreadId[],
): ForkCommitPlan {
  return {
    guards: [
      Effect.gen(function* () {
        if (descendants.length === 0) return;
        const sql = yield* SqlClient.SqlClient;
        const pending = yield* sql`
          SELECT 1 FROM orchestration_v2_projection_runs
          WHERE thread_id IN ${sql.in(descendants)}
            AND status NOT IN ('completed','failed','interrupted','cancelled','rolled_back')
          UNION ALL
          SELECT 1 FROM orchestration_v2_effect_outbox
          WHERE thread_id IN ${sql.in(descendants)} AND status IN ('pending','running')
            AND json_extract(payload_json,'$.type') IN ('provider-turn.start','provider-turn.restart','provider-turn.interrupt','provider-runtime.continue')
          LIMIT 1`;
        if (pending.length > 0)
          return yield* new ForkCommitGuardRejected({ threadId, kind: "state_conflict" });
      }).pipe(
        Effect.mapError((error) =>
          error._tag === "ForkCommitGuardRejected"
            ? error
            : new ForkCommitGuardRejected({ threadId, kind: "storage_failure" }),
        ),
      ),
    ],
    mutations: [],
  };
}
