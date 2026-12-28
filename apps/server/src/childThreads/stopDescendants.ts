import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";
import { subagentDescendants, type RetirementThread } from "./retirement.ts";

type LineageThread = Pick<RetirementThread, "id" | "lineage">;

/** Deleted parents are absent from UI shells but still connect living descendants to Stop. */
export const readStopDescendants = Effect.fn("childThreads.readStopDescendants")(function* <E, R>(
  threadId: ThreadId,
  shells: ReadonlyArray<LineageThread>,
  loadAncestor: (id: ThreadId) => Effect.Effect<Option.Option<LineageThread>, E, R>,
) {
  const graph = new Map(shells.map((thread) => [thread.id, thread]));
  const pending = [...shells];
  const attempted = new Set<ThreadId>();
  for (let index = 0; index < pending.length; index++) {
    const thread = pending[index]!;
    const parentId = thread.lineage.parentThreadId;
    if (
      thread.lineage.relationshipToParent !== "subagent" ||
      parentId === null ||
      parentId === threadId ||
      graph.has(parentId) ||
      attempted.has(parentId)
    )
      continue;
    attempted.add(parentId);
    const parent = yield* loadAncestor(parentId);
    if (Option.isSome(parent)) {
      graph.set(parentId, parent.value);
      pending.push(parent.value);
    }
  }
  const visible = new Set(shells.map((thread) => thread.id));
  return subagentDescendants(threadId, [...graph.values()]).filter((id) => visible.has(id));
});

export const descendantQuery = (sql: SqlClient.SqlClient, threadId: ThreadId) => sql`
  WITH RECURSIVE descendant(thread_id, deleted) AS (
    SELECT ${threadId}, 0
    UNION
    SELECT child.thread_id, child.deleted_at IS NOT NULL
    FROM descendant
    JOIN orchestration_v2_projection_threads child
      ON json_valid(child.payload_json)
      AND json_extract(child.payload_json, '$.lineage.parentThreadId') = descendant.thread_id
      AND json_extract(child.payload_json, '$.lineage.relationshipToParent') = 'subagent'
  )
  SELECT thread_id, deleted FROM descendant WHERE thread_id <> ${threadId}
`;

/** Deleted ancestors connect live descendants but do not receive Stop themselves. */
export const readStopDescendantIds = Effect.fn("childThreads.readStopDescendantIds")(function* (
  threadId: ThreadId,
) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly thread_id: string }>`
    SELECT thread_id FROM (${descendantQuery(sql, threadId)}) WHERE deleted = 0
  `;
  return rows.map((row) => ThreadId.make(row.thread_id));
});
