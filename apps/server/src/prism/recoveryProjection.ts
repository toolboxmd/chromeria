import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestrationV2RuntimeRequestJson } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import {
  latestExecutedRun,
  latestRootProviderFailure,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as Projection from "../orchestration-v2/ProjectionStore.ts";
import { readLimitResume } from "./limitResume.ts";

const decodeRequest = Schema.decodeUnknownSync(
  Schema.fromJsonString(OrchestrationV2RuntimeRequestJson),
);

/** Recovery needs pending existence, never resolved request history. */
export const readRecoveryProjection = Effect.fn("Prism.readRecoveryProjection")(function* (
  threadId: ThreadId,
  runIds: ReadonlyArray<RunId>,
) {
  const projections = yield* Projection.ProjectionStoreV2;
  const sql = yield* SqlClient.SqlClient;
  const records = yield* sql.withTransaction(
    Effect.gen(function* () {
      const projection = yield* projections.getThreadRecords(threadId, ["runs", "turnItems"], {
        runIds,
        turnItemRunIds: runIds,
        turnItemTypes: ["error", "run_interrupt_request"],
      });
      // Migration055 already indexes (thread_id,status); LIMIT1 bounds hydration even with many pending requests.
      const pending = yield* sql<{ payload_json: string }>`SELECT payload_json
      FROM orchestration_v2_projection_runtime_requests WHERE thread_id=${threadId} AND status='pending' LIMIT 1`;
      return {
        ...projection,
        runtimeRequests: pending.map((row) => decodeRequest(row.payload_json)),
      };
    }),
  );
  const latest = latestExecutedRun(records.runs);
  const resume =
    latestRootProviderFailure(latest, records.turnItems)?.class === "usage_limit"
      ? yield* readLimitResume(threadId)
      : null;
  return {
    ...records,
    limitResumeAt: resume?.runId === latest?.id ? (resume?.resetAt ?? null) : null,
  };
});
