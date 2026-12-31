import type * as NodeSqlite from "node:sqlite";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";
import { canRegisterTool, KnowledgeQuery, readSnapshot } from "./KnowledgeQuery.ts";
import type { PendingRead, ReadCheck, ReadOwner } from "./ServingState.ts";

// A recovered attempt can change native session in place. In that case only
// the turn's own native reference proves where an item was executed.
const ownedTurn = `t.thread_id = a.thread_id AND t.provider_thread_id = a.provider_thread_id
  AND (a.provider_turn_id IS NULL OR a.provider_turn_id = t.provider_turn_id)
  AND CASE WHEN json_extract(t.payload_json, '$.nativeThreadRef.nativeId') IS NOT NULL
    THEN json_extract(t.payload_json, '$.nativeThreadRef.nativeId') =
         json_extract(a.payload_json, '$.nativeThreadId')
    ELSE NOT EXISTS (
      SELECT 1 FROM orchestration_events e
      WHERE e.aggregate_kind='thread' AND e.stream_id=a.thread_id
        AND e.event_type IN ('run-attempt.created','run-attempt.updated')
        AND json_extract(e.payload_json,'$.id') = a.attempt_id
        AND json_extract(e.payload_json,'$.nativeThreadId') <>
            json_extract(a.payload_json,'$.nativeThreadId'))
    END`;

// Preserve ambiguity before joining to runs or filtering by provider identity.
// At nativeSessionRegistered the provider turn may not yet be assigned.
const active = `WITH running AS MATERIALIZED (
  SELECT * FROM orchestration_v2_projection_run_attempts
  WHERE status='running' AND json_valid(payload_json)
    AND json_extract(payload_json,'$.nativeThreadId')=? LIMIT 2
)
SELECT a.thread_id thread, a.run_id run, a.attempt_id attempt, a.root_node_id root,
  t.provider_turn_id turn, a.provider_thread_id provider,
  json_extract(r.payload_json,'$.userMessageId') messageId,
  CASE WHEN t.provider_turn_id IS NULL THEN a.provider_turn_id IS NULL
       ELSE t.status IN ('pending','running') AND ${ownedTurn} END valid
FROM running a
JOIN orchestration_v2_projection_runs r ON r.run_id=a.run_id AND r.thread_id=a.thread_id
LEFT JOIN orchestration_v2_projection_provider_turns t ON t.run_attempt_id=a.attempt_id
WHERE (SELECT count(*) FROM running)=1 AND r.status='running'
  AND json_extract(r.payload_json,'$.activeAttemptId')=a.attempt_id
LIMIT 2`;

type Active = {
  thread: string;
  run: string;
  attempt: string;
  root: string;
  provider: string;
  turn: string | null;
  messageId: string;
  valid: number;
};

const unique = (rows: readonly Active[]) =>
  rows.length === 1 && rows[0]?.valid === 1 ? rows[0] : undefined;

export function readOwner(
  sql: SqlClient.SqlClient,
  session: string,
  runId: string,
  threadId: string,
) {
  return sql.unsafe<Active>(active, [session]).pipe(
    Effect.map((rows): ReadOwner | null => {
      const row = unique(rows);
      if (!row?.turn || row.run !== runId || row.thread !== threadId) return null;
      return { runId, attemptId: row.attempt, providerTurnId: row.turn };
    }),
    Effect.orElseSucceed(() => null),
  );
}

const commands = `SELECT i.status, json_extract(i.payload_json,'$.exitCode') exit_code,
  i.run_id, t.run_attempt_id, i.provider_turn_id, json_extract(a.payload_json,'$.nativeThreadId') session,
  i.thread_id = a.thread_id AND i.run_id = a.run_id AND i.provider_thread_id = a.provider_thread_id
    AND ${ownedTurn} AS verified
FROM orchestration_v2_projection_turn_items i
LEFT JOIN orchestration_v2_projection_provider_turns t ON t.provider_turn_id=i.provider_turn_id
LEFT JOIN orchestration_v2_projection_run_attempts a ON a.attempt_id=t.run_attempt_id
WHERE i.thread_id=? AND i.type='command_execution' AND json_valid(i.payload_json)
  AND json_extract(i.payload_json,'$.nativeItemRef.nativeId')=?`;

type Command = {
  status: string;
  exit_code: number | null;
  run_id: string;
  run_attempt_id: string;
  provider_turn_id: string;
  session: string;
  verified: number;
};

/** A call's verified projected command in `runId`: owns the reads of a result that outlived its attempt. */
export function callOwner(
  sql: SqlClient.SqlClient,
  session: string,
  runId: string,
  threadId: string,
  call: string,
) {
  return sql.unsafe<Command>(commands, [threadId, call]).pipe(
    Effect.map((items): ReadOwner | null => {
      const item = items.length === 1 ? items[0] : undefined;
      if (!item?.verified || item.session !== session || item.run_id !== runId) return null;
      if (!item.run_attempt_id || !item.provider_turn_id) return null;
      return { runId, attemptId: item.run_attempt_id, providerTurnId: item.provider_turn_id };
    }),
    Effect.orElseSucceed(() => null),
  );
}

function proof(items: readonly Command[], session: string, read: PendingRead) {
  let match: Command | undefined;
  for (const item of items) {
    if (!item.verified || !item.session) return null;
    if (item.run_attempt_id !== read.attemptId) continue;
    if (
      match ||
      item.session !== session ||
      item.run_id !== read.runId ||
      item.provider_turn_id !== read.providerTurnId
    )
      return null;
    match = item;
  }
  if (match?.status === "completed") return match.exit_code === null ? null : match.exit_code === 0;
  if (match && ["failed", "cancelled", "interrupted"].includes(match.status)) return false;
  return null;
}

export function checkReads(
  sql: SqlClient.SqlClient,
  session: string,
  threadId: string,
  pending: readonly PendingRead[],
) {
  return Effect.forEach(pending, (read) =>
    sql
      .unsafe<Command>(commands, [threadId, read.toolUseId])
      .pipe(Effect.map((items): ReadCheck => ({ ...read, ok: proof(items, session, read) }))),
  ).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("ContextMD read check failed", { cause }).pipe(
        Effect.as([] as ReadCheck[]),
      ),
    ),
  );
}

type Hook = Parameters<KnowledgeQuery["capture"]>[0];
export type HookSnapshot = ReturnType<KnowledgeQuery["capture"]>;

type Registration = {
  active: Active;
  consumed: Set<string>;
};

// EffectOutbox already commits the steer request before submission, with
// the message id and invoking turn. Use that ledger, never the latest prompt.
const steers = `SELECT effect_id, json_extract(payload_json,'$.messageId') messageId,
    json_extract(payload_json,'$.providerThreadId') provider
  FROM orchestration_v2_effect_outbox
  WHERE thread_id=? AND effect_type='provider-turn.steer'
    AND status IN ('running','succeeded') AND attempt_count>0
    AND json_extract(payload_json,'$.providerTurnId')=?`;

export class HookCapture extends KnowledgeQuery {
  private readonly db: NodeSqlite.DatabaseSync;
  private readonly sessions = new Map<string, Registration>();

  constructor(db: NodeSqlite.DatabaseSync, index: NodeSqlite.DatabaseSync) {
    super(db, index);
    this.db = db;
  }

  private lookup(session: string) {
    return unique(this.db.prepare(active).all(session) as Active[]);
  }

  override invalidate(session: string) {
    super.invalidate(session);
    this.sessions.delete(session);
  }

  start({ nativeSessionId: session, runId }: { nativeSessionId: string; runId: string }) {
    this.invalidate(session);
    try {
      const row = this.lookup(session);
      if (!row?.messageId || row.run !== runId) return;
      if (this.sessions.size >= 1024) this.invalidate(this.sessions.keys().next().value!);
      this.sessions.set(session, { active: row, consumed: new Set() });
      this.register({ ...row, session, kind: "start" });
    } catch {
      this.invalidate(session);
    }
  }

  private user(hook: Hook) {
    const { session } = hook;
    const binding = this.sessions.get(session);
    const row = binding && this.lookup(session);
    if (
      !binding ||
      !row ||
      row.attempt !== binding.active.attempt ||
      row.run !== binding.active.run ||
      row.root !== binding.active.root ||
      row.thread !== binding.active.thread ||
      row.provider !== binding.active.provider ||
      (binding.active.turn !== null && binding.active.turn !== row.turn)
    ) {
      this.invalidate(session);
      return;
    }
    if (!row.turn) return;
    binding.active = row;
    for (const steer of this.db.prepare(steers).iterate(row.thread, row.turn)) {
      const id = String(steer.effect_id);
      if (binding.consumed.has(id)) continue;
      binding.consumed.add(id);
      if (typeof steer.messageId !== "string" || steer.provider !== row.provider) {
        this.invalidate(session);
        return;
      }
      this.register({ ...row, session, messageId: steer.messageId, kind: "steer" });
    }
  }

  override capture(hook: Hook): HookSnapshot {
    try {
      return readSnapshot(this.db, () => {
        if (hook.kind === "pre_tool" && !canRegisterTool(this.db))
          return { query_status: "partial", query: null };
        if (hook.kind === "user_message") this.user(hook);
        return super.capture(hook);
      });
    } catch {
      this.invalidate(hook.session);
      return { query_status: "no_current", query: null };
    }
  }
}
