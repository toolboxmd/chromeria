import {
  EventId,
  OrchestrationV2AppThreadJson,
  ThreadId,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import { ForkV1BackfillStepError } from "../persistence/forkV1Backfills.ts";

const encodeThreadIds = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));
const decodeThread = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2AppThreadJson),
);
export const lineageBackfillId = "child-threads-lineage";

function importedParentId(thread: OrchestrationV2AppThread): ThreadId | null {
  if (thread.historyOrigin !== "v1_import" || !thread.id.startsWith("sub.")) return null;
  const lastDot = thread.id.lastIndexOf(".");
  return lastDot > 4 ? ThreadId.make(thread.id.slice(4, lastDot)) : null;
}

/** Existing native links win; orphan imports stay top-level and cycles are refused. */
export function importedLineageRepairs(threads: ReadonlyArray<OrchestrationV2AppThread>) {
  const byId = new Map(threads.map((thread) => [thread.id, thread]));
  const parents = new Map<ThreadId, ThreadId>();
  for (const thread of threads) {
    const parent = importedParentId(thread);
    if (thread.lineage.parentThreadId === null && parent !== null && byId.has(parent))
      parents.set(thread.id, parent);
  }
  const repairs: Array<OrchestrationV2AppThread> = [];
  for (const [threadId, parentId] of parents) {
    const seen = new Set<ThreadId>([threadId]);
    let ancestor = byId.get(parentId);
    let valid = true;
    while (ancestor !== undefined) {
      if (seen.has(ancestor.id)) {
        valid = false;
        break;
      }
      seen.add(ancestor.id);
      const next =
        parents.get(ancestor.id) ??
        (ancestor.lineage.relationshipToParent === "subagent"
          ? ancestor.lineage.parentThreadId
          : null);
      if (next === null) break;
      ancestor = byId.get(next);
      if (ancestor === undefined) valid = false;
    }
    if (!valid || ancestor === undefined) continue;
    const thread = byId.get(threadId)!;
    repairs.push({
      ...thread,
      lineage: {
        parentThreadId: parentId,
        relationshipToParent: "subagent",
        rootThreadId: ancestor.lineage.rootThreadId,
      },
    });
  }
  return repairs;
}

export const backfillImportedLineage = Effect.fn("childThreads.backfillImportedLineage")(
  function* () {
    const sql = yield* SqlClient.SqlClient;
    const sink = yield* EventSinkV2;
    const candidates = yield* sql<{ payload_json: string }>`
      SELECT payload_json FROM orchestration_v2_projection_threads
      WHERE thread_id GLOB 'sub.*.*' AND json_valid(payload_json)
        AND json_extract(payload_json, '$.historyOrigin') = 'v1_import'
        AND json_extract(payload_json, '$.lineage.parentThreadId') IS NULL
    `;
    if (candidates.length === 0) return;
    const decode = (row: { payload_json: string }) =>
      decodeThread(row.payload_json).pipe(
        Effect.mapError(
          (cause) => new ForkV1BackfillStepError({ cause, backfillId: lineageBackfillId }),
        ),
      );
    const threads = yield* Effect.forEach(candidates, decode);
    const parents = [...new Set(threads.map(importedParentId).filter((id) => id !== null))];
    if (parents.length === 0) return;
    const ancestors = yield* sql<{ payload_json: string }>`
      WITH RECURSIVE ancestry(thread_id) AS (
        SELECT value FROM json_each(${encodeThreadIds(parents)})
        UNION
        SELECT json_extract(t.payload_json, '$.lineage.parentThreadId')
        FROM ancestry a JOIN orchestration_v2_projection_threads t ON t.thread_id = a.thread_id
        WHERE json_extract(t.payload_json, '$.lineage.relationshipToParent') = 'subagent'
      )
      SELECT t.payload_json FROM ancestry a JOIN orchestration_v2_projection_threads t ON t.thread_id = a.thread_id
    `;
    threads.push(...(yield* Effect.forEach(ancestors, decode)));
    for (const thread of importedLineageRepairs(threads)) {
      yield* sink.write({
        events: [
          {
            id: EventId.make(`migration:fork-v1:child-lineage:${thread.id}`),
            type: "thread.metadata-updated",
            threadId: thread.id,
            providerInstanceId: thread.providerInstanceId,
            occurredAt: thread.updatedAt,
            payload: thread,
          },
        ],
      });
    }
  },
);
