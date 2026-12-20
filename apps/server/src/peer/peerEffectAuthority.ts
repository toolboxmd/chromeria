import { sha256 } from "@noble/hashes/sha2";
import * as Hex from "effect/encoding/Hex";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import {
  ExecutionRecord as Authority,
  conjunction,
  type Constraint,
} from "./PeerAuthorityRecord.ts";

export const PeerDispatchAuthority = Context.Reference<string | undefined>(
  "t3/peer/PeerDispatchAuthority",
  { defaultValue: () => undefined },
);

/** Initialized with the event sink so local-only services need no peer runtime. */
export const initializePeerEffectAuthority = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_task_stop_authority (task_id TEXT NOT NULL,request_id TEXT NOT NULL,record_id TEXT NOT NULL,PRIMARY KEY(task_id,request_id))`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_effect_authority (effect_id TEXT PRIMARY KEY, record_id TEXT NOT NULL)`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_run_authority (run_id TEXT PRIMARY KEY, record_id TEXT NOT NULL)`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_thread_authority (thread_id TEXT PRIMARY KEY, record_id TEXT NOT NULL)`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_message_authority (message_id TEXT PRIMARY KEY, record_id TEXT NOT NULL)`;
  // Existing queued inputs already have a run owner. Preserve that owner if
  // their stable message is subsequently promoted into another active run.
  const projections =
    yield* sql`SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'orchestration_v2_projection_runs'`;
  if (projections.length > 0) {
    yield* sql`INSERT INTO peer_message_authority (message_id, record_id)
      SELECT json_extract(run.payload_json, '$.userMessageId'), owner.record_id
      FROM orchestration_v2_projection_runs AS run JOIN peer_run_authority AS owner ON owner.run_id = run.run_id
      WHERE json_extract(run.payload_json, '$.userMessageId') IS NOT NULL
      ON CONFLICT DO NOTHING`;
  }
});

const decodeRecord = Schema.decodeUnknownEffect(Schema.fromJsonString(Authority));
const json = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const encodeRecord = Schema.encodeSync(Schema.fromJsonString(Authority));

/** A subagent can start below the task after its Stop was authorized, so its lineage counts too. */
export const isStopTarget = Effect.fn("peerEffectAuthority.isStopTarget")(function* (
  stop: Extract<typeof Constraint.Type, { readonly type: "task-stop" }>,
  threadId: ThreadId,
) {
  if (stop.targets.some((target) => target.threadId === threadId)) return true;
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql`WITH RECURSIVE lineage(id) AS (
      SELECT ${threadId}
      UNION
      SELECT json_extract(thread.payload_json, '$.lineage.parentThreadId')
      FROM lineage JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = lineage.id
      WHERE json_extract(thread.payload_json, '$.lineage.relationshipToParent') = 'subagent'
    ) SELECT 1 FROM lineage WHERE id = ${stop.pair.childThreadId}`;
  return rows.length > 0;
});

// V1 retries, onward calls and nested Stops still name their input owners during rollout.
export const recordPeerRequestOwners = Effect.fn("peerEffectAuthority.recordPeerRequestOwners")(
  function* (events: ReadonlyArray<OrchestrationV2DomainEvent>) {
    const authority = yield* PeerDispatchAuthority;
    const sql = yield* SqlClient.SqlClient;
    const read = Effect.fn("peerEffectAuthority.read")(function* (id: string) {
      const rows = yield* sql<{
        record_json: string;
      }>`SELECT record_json FROM peer_authority_records WHERE id = ${id}`;
      if (rows[0] === undefined)
        return yield* Effect.die(new Error("Missing accepted peer authority record"));
      return yield* decodeRecord(rows[0].record_json);
    });
    const combine = Effect.fn("peerEffectAuthority.combine")(function* (
      threadId: ThreadId,
      first: string | undefined,
      next: string | undefined,
    ) {
      if (first === undefined) return next;
      if (next === undefined || next === first) return first;
      const a = yield* read(first);
      const b = yield* read(next);
      const ids = [
        ...new Set(
          [a, b].flatMap((record) =>
            record.context?.type === "run-inputs" && record.context.threadId === threadId
              ? record.context.recordIds
              : [record.id],
          ),
        ),
      ].sort();
      const [head, ...tail] = ids;
      if (head === undefined)
        return yield* Effect.die(new Error("Empty accepted peer authority set"));
      const recordIds: [string, ...Array<string>] = [head, ...tail];
      const context = { type: "run-inputs" as const, threadId, recordIds };
      const records = yield* Effect.forEach(recordIds, read);
      const base = records[0];
      if (base === undefined)
        return yield* Effect.die(new Error("Empty accepted peer authority set"));
      const digest = sha256(new TextEncoder().encode(json(context)));
      const id = `context:${Hex.encode(digest)}`;
      const record = conjunction(id, context, [base, ...records.slice(1)]);
      yield* sql`INSERT INTO peer_authority_records (id, record_json) VALUES (${id}, ${encodeRecord(record)}) ON CONFLICT DO NOTHING`;
      return id;
    });
    const runOwner = (runId: string) =>
      sql<{
        record_id: string;
      }>`SELECT record_id FROM peer_run_authority WHERE run_id = ${runId}`.pipe(
        Effect.map((rows) => rows[0]?.record_id),
      );
    const attach = Effect.fn("peerEffectAuthority.attach")(function* (
      runId: string,
      threadId: ThreadId,
      contributor: string | undefined,
    ) {
      const owner = yield* combine(threadId, yield* runOwner(runId), contributor);
      if (owner !== undefined)
        yield* sql`INSERT INTO peer_run_authority (run_id, record_id) VALUES (${runId}, ${owner}) ON CONFLICT (run_id) DO UPDATE SET record_id = excluded.record_id`;
    });
    for (const event of events) {
      if (event.type !== "subagent.updated" || event.payload.remoteChild?.stop?.state !== "pending")
        continue;
      const taskId = event.payload.id;
      const { requestId } = event.payload.remoteChild.stop;
      if (authority !== undefined) {
        yield* sql`INSERT INTO peer_task_stop_authority (task_id, request_id, record_id) VALUES (${taskId},${requestId},${authority}) ON CONFLICT DO NOTHING`;
      } else if (requestId.startsWith("peer-task-stop:") && requestId.endsWith(`:stop:${taskId}`)) {
        // V1 children ask for the original Stop pair when the next hop delivers its own intent.
        const commandId = requestId.slice(0, -`:stop:${taskId}`.length);
        yield* sql`INSERT INTO peer_task_stop_authority (task_id,request_id,record_id)
          SELECT ${taskId},${requestId},owner.record_id FROM peer_task_stop_receipts receipt
          JOIN peer_task_stop_authority owner ON owner.task_id=json_extract(receipt.semantic_json,'$.pair.taskId')
            AND owner.request_id=json_extract(receipt.semantic_json,'$.operation.requestId')
          WHERE receipt.command_id=${commandId} ON CONFLICT DO NOTHING`;
      }
    }
    const continuations = new Set<string>();
    const promotedMessages = new Set(
      events.flatMap((event) =>
        event.type === "turn-item.updated" &&
        event.payload.type === "user_message" &&
        event.payload.inputIntent === "promoted_queued_to_steer"
          ? [event.payload.messageId]
          : [],
      ),
    );
    for (const event of events) {
      if (event.type === "thread.created") {
        const owner = authority;
        if (owner !== undefined)
          yield* sql`INSERT INTO peer_thread_authority (thread_id, record_id) VALUES (${event.threadId}, ${owner}) ON CONFLICT DO NOTHING`;
      }
      if (event.type !== "run.created") continue;
      const sourceRunId =
        event.payload.restartContinuationOfRunId ?? event.payload.forkPrismContinuationSourceRunId;
      if (sourceRunId !== undefined) continuations.add(event.payload.id);
      // A continuation is owned by its source, including an unowned local
      // source. An unrelated caller cannot become the recovery's authority.
      const owner = sourceRunId === undefined ? authority : yield* runOwner(sourceRunId);
      yield* attach(event.payload.id, event.threadId, owner);
      if (owner !== undefined)
        yield* sql`INSERT INTO peer_message_authority (message_id, record_id) VALUES (${event.payload.userMessageId}, ${owner}) ON CONFLICT DO NOTHING`;
    }
    for (const event of events) {
      if (
        event.type !== "message.updated" ||
        event.payload.role !== "user" ||
        event.payload.runId === null
      )
        continue;
      const message = event.payload;
      const runId = event.payload.runId;
      const saved = yield* sql<{
        record_id: string;
      }>`SELECT record_id FROM peer_message_authority WHERE message_id = ${message.id}`;
      // Promotion reattaches an existing input, not a new instruction from
      // the actor moving it. Its committed message owner is authoritative.
      const contributor =
        continuations.has(runId) || promotedMessages.has(message.id) ? undefined : authority;
      const owner = yield* combine(event.threadId, saved[0]?.record_id, contributor);
      if (owner !== undefined)
        yield* sql`INSERT INTO peer_message_authority (message_id, record_id) VALUES (${message.id}, ${owner}) ON CONFLICT (message_id) DO UPDATE SET record_id = excluded.record_id`;
      yield* attach(runId, event.threadId, owner);
    }
  },
);
