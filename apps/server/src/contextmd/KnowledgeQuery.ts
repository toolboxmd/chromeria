import type * as NodeSqlite from "node:sqlite";
import type { OrchestrationV2Run } from "@t3tools/contracts";

import { contextBoundaryOrdinal } from "../orchestration-v2/contextBoundary.ts";
import { goalPlusLatest, messageText } from "./KnowledgeQueryText.ts";
import { compare } from "./Unicode.ts";

export function initClearFloors(index: NodeSqlite.DatabaseSync, serving?: NodeSqlite.DatabaseSync) {
  index.exec(`CREATE TABLE IF NOT EXISTS session_clear_floors (
    harness TEXT NOT NULL, session_id TEXT NOT NULL, clear_floor_ms REAL NOT NULL,
    PRIMARY KEY (harness, session_id))`);
  if (!serving) return;
  for (const row of serving
    .prepare(`SELECT harness, session, MAX(received_at) AS received_at FROM moments
    WHERE kind = 'session_start' AND source = 'clear' AND harness IS NOT NULL AND session IS NOT NULL
    GROUP BY harness, session`)
    .all()) {
    recordClear(index, String(row.harness), String(row.session), Number(row.received_at));
  }
}

export function recordClear(
  index: NodeSqlite.DatabaseSync,
  harness: string,
  session: string,
  receivedAtSeconds: number,
) {
  index
    .prepare(`INSERT INTO session_clear_floors VALUES (?, ?, ? * 1000)
    ON CONFLICT(harness, session_id) DO UPDATE SET clear_floor_ms = MAX(clear_floor_ms, excluded.clear_floor_ms)`)
    .run(harness, session, receivedAtSeconds);
}

interface Dispatch {
  session: string;
  run: string;
  attempt: string;
  root: string;
  turn: string | null;
  messageId: string;
  kind: "start" | "steer";
}

type Hook = {
  harness: string;
  session: string;
  epoch: number;
  arrival_ms: number;
} & ({ kind: "user_message" } | { kind: "pre_tool" | "tool_failure"; toolUseId: string });

type Attempt = {
  id: string;
  run: string;
  root: string;
  provider: string;
  turn: string | null;
  session: string | null;
};
type Turn = {
  id: string;
  provider: string;
  attempt: string | null;
  session: string | null;
  node: string;
};
type ItemMetadata = {
  ref: string;
  run: string | null;
  node: string | null;
  provider: string | null;
  turn: string | null;
  type: string;
  ordinal: number;
};
type Item = ItemMetadata & {
  status: string;
  payload_json: string;
};
type Payload = {
  startedAt?: unknown;
  completedAt?: unknown;
  text?: string;
  textOmitted?: boolean;
  nativeItemRef?: { nativeId: string };
};
const projection = "orchestration_v2_projection_";
const items = projection + "turn_items";
const attempts = projection + "run_attempts";
const attemptColumns = `attempt_id id, run_id run, root_node_id root, provider_thread_id provider,
  provider_turn_id turn, json_extract(payload_json, '$.nativeThreadId') session`;

// One snapshot per capture and per build. Respect a caller's enclosing read transaction.
export function readSnapshot<T>(db: NodeSqlite.DatabaseSync, fn: () => T) {
  if (db.isTransaction) return fn();
  db.exec("BEGIN");
  try {
    return fn();
  } finally {
    db.exec("ROLLBACK");
  }
}

const tools =
  "type IN ('dynamic_tool','command_execution','file_change','file_search','web_search','subagent')";
const changes = "event_type IN ('run-attempt.created','run-attempt.updated')";
const identityColumns =
  "turn_item_id ref, run_id run, node_id node, provider_thread_id provider, provider_turn_id turn";
const itemColumns = identityColumns + ", type, status, ordinal, payload_json";

// Only timestamp and completeness affect ordering. Never store message bodies
// in the index or pull them across the SQLite boundary just to sort positions.
const completedMessages = "type IN ('user_message','assistant_message') AND status='completed'";
const positionPayload = `CASE WHEN json_valid(payload_json) THEN json_object(
  'startedAt',json_extract(payload_json,'$.startedAt'),
  'completedAt',json_extract(payload_json,'$.completedAt'),
  'text',CASE WHEN json_type(payload_json,'$.text')='text'
    AND NOT coalesce(json_extract(payload_json,'$.textOmitted'),0) THEN '' END
) ELSE '{}' END`;

// Only static statements are cached. Every execution reads the current transaction.
const statements = new WeakMap<NodeSqlite.DatabaseSync, Map<string, NodeSqlite.StatementSync>>();
function statement(db: NodeSqlite.DatabaseSync, sql: string) {
  let cache = statements.get(db);
  if (!cache) {
    cache = new Map();
    statements.set(db, cache);
  }
  let stmt = cache.get(sql);
  if (!stmt) {
    stmt = db.prepare(sql);
    cache.set(sql, stmt);
  }
  return stmt;
}

const prepared = new WeakSet<NodeSqlite.DatabaseSync>();
const fresh = "json_valid(payload_json) AND json_extract(payload_json,'$.freshContext') = 1";

const messageTypes = "type IN ('user_message','assistant_message')";
const ownerColumns = "run_id,node_id,provider_thread_id,provider_turn_id";
const toolId = "json_extract(payload_json,'$.nativeItemRef.nativeId')";
// Preserve the difference between an explicitly untimed anchor and malformed timestamps.
const itemTime = `CASE WHEN json_valid(payload_json) THEN
  CASE WHEN json_type(payload_json,'$.startedAt')='null' AND json_type(payload_json,'$.completedAt')='null'
    THEN NULL ELSE coalesce(json_extract(payload_json,'$.startedAt'),json_extract(payload_json,'$.completedAt'),0) END
  ELSE 0 END`;
const registrationColumns = `ordinal,turn_item_id,run_id,node_id,provider_thread_id,provider_turn_id,type,${itemTime}`;
const boundaryColumns = `json_extract(payload_json,'$.status') status,
  json_extract(payload_json,'$.startedAt') startedAt,
  json_extract(payload_json,'$.restartContinuationOfRunId') restartContinuationOfRunId`;
const prompt = `type='user_message' AND json_valid(payload_json)
  AND json_extract(payload_json,'$.inputIntent') IN ('turn_start','queued_turn')`;
const scheduled = "json_extract(payload_json,'$.scheduledTaskId') IS NOT NULL";
const packedAttempt = `json_object('id',attempt_id,'run',run_id,'root',root_node_id,
  'provider',provider_thread_id,'turn',provider_turn_id,'session',json_extract(payload_json,'$.nativeThreadId'))`;
const packedTurn = `json_object('id',provider_turn_id,'attempt',run_attempt_id,'node',node_id,
  'provider',provider_thread_id,'session',json_extract(payload_json,'$.nativeThreadRef.nativeId'))`;
const packedEvent = `json_object('id',json_extract(payload_json,'$.id'),
  'nativeThreadId',json_extract(payload_json,'$.nativeThreadId'))`;
const attemptEvents = `aggregate_kind='thread' AND ${changes} AND json_valid(payload_json)`;

// A per-row group_concat alone exceeds the hook budget at 20k messages.
// Keep full 32-ordinal blocks in a clustered index, updated transactionally
// from the same covering index used for the two partial blocks at capture.
const messageRange = "AND thread_id=? AND ordinal>=? AND ordinal<?";
function ownerGroups(range: string) {
  return `SELECT thread_id,ordinal >> 5 block,json_array(json_group_array(turn_item_id),${ownerColumns}) packet
    FROM ${items} INDEXED BY contextmd_message_range WHERE ${messageTypes} ${range}
    GROUP BY thread_id,ordinal >> 5,${ownerColumns}`;
}
function blockRows(range: string) {
  return `INSERT INTO contextmd_owner_blocks SELECT thread_id,block,group_concat(packet)
    FROM (${ownerGroups(range)}) GROUP BY thread_id,block;`;
}
function refreshBlock(row: "new" | "old") {
  const range = `AND thread_id=${row}.thread_id AND ordinal BETWEEN (${row}.ordinal & ~31) AND (${row}.ordinal | 31)`;
  return `DELETE FROM contextmd_owner_blocks WHERE thread_id=${row}.thread_id AND block=(${row}.ordinal >> 5);
    ${blockRows(range)}`;
}

function prepareOwnerBlocks(db: NodeSqlite.DatabaseSync) {
  if (db.prepare("SELECT 1 FROM sqlite_schema WHERE name='contextmd_owner_blocks'").get()) return;
  db.exec("SAVEPOINT contextmd_owners");
  try {
    db.exec(`
      CREATE TABLE contextmd_owner_blocks (
        thread_id TEXT NOT NULL, block INTEGER NOT NULL, ledger TEXT NOT NULL,
        PRIMARY KEY(thread_id,block)
      ) WITHOUT ROWID;
      ${blockRows("")}
      CREATE TRIGGER contextmd_owner_insert AFTER INSERT ON ${items} WHEN new.${messageTypes}
        BEGIN ${refreshBlock("new")} END;
      CREATE TRIGGER contextmd_owner_delete AFTER DELETE ON ${items} WHEN old.${messageTypes}
        BEGIN ${refreshBlock("old")} END;
      CREATE TRIGGER contextmd_owner_update AFTER UPDATE ON ${items}
        WHEN (old.${messageTypes} OR new.${messageTypes}) AND
          (old.thread_id,old.ordinal,old.type,old.turn_item_id,old.run_id,old.node_id,old.provider_thread_id,old.provider_turn_id)
          IS NOT (new.thread_id,new.ordinal,new.type,new.turn_item_id,new.run_id,new.node_id,new.provider_thread_id,new.provider_turn_id)
        BEGIN ${refreshBlock("old")} ${refreshBlock("new")} END;
    `);
  } catch (error) {
    db.exec("ROLLBACK TO contextmd_owners");
    throw error;
  } finally {
    db.exec("RELEASE contextmd_owners");
  }
}

export function prepareKnowledgeQueryIndexes(db: NodeSqlite.DatabaseSync) {
  if (prepared.has(db)) return;
  try {
    db.exec(`
    CREATE INDEX IF NOT EXISTS contextmd_tool_anchor ON ${items}(
      thread_id,${toolId},${registrationColumns}) WHERE ${tools} AND json_valid(payload_json);
    CREATE INDEX IF NOT EXISTS contextmd_arrival ON ${items}(thread_id,${registrationColumns});
    CREATE INDEX IF NOT EXISTS contextmd_message_range ON ${items}(
      thread_id,ordinal,${ownerColumns},turn_item_id) WHERE ${messageTypes};
    CREATE INDEX IF NOT EXISTS contextmd_attempt_native ON orchestration_events(
      stream_id,json_extract(payload_json,'$.id'),json_extract(payload_json,'$.nativeThreadId'))
      WHERE aggregate_kind='thread' AND ${changes} AND json_valid(payload_json);
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_run_attempts_native_idx
      ON ${attempts}(json_extract(payload_json,'$.nativeThreadId'), status)
      WHERE json_valid(payload_json);
    CREATE INDEX IF NOT EXISTS contextmd_attempt_pack ON ${attempts}(thread_id,${packedAttempt});
    CREATE INDEX IF NOT EXISTS contextmd_turn_pack ON ${projection}provider_turns(thread_id,${packedTurn});
    CREATE INDEX IF NOT EXISTS contextmd_event_pack ON orchestration_events(stream_id,${packedEvent})
      WHERE ${attemptEvents};
    CREATE INDEX IF NOT EXISTS contextmd_root_owner ON ${attempts}(
      thread_id,run_id,root_node_id,provider_thread_id,attempt_id,json_extract(payload_json,'$.nativeThreadId'));
    CREATE INDEX IF NOT EXISTS contextmd_attempt_owner ON ${attempts}(
      attempt_id,thread_id,run_id,provider_thread_id,json_extract(payload_json,'$.nativeThreadId'));
    CREATE INDEX IF NOT EXISTS contextmd_turn_owner ON ${projection}provider_turns(
      provider_turn_id,thread_id,provider_thread_id,run_attempt_id,json_extract(payload_json,'$.nativeThreadRef.nativeId'));
    CREATE INDEX IF NOT EXISTS contextmd_turn_attempt ON ${projection}provider_turns(
      run_attempt_id,thread_id,provider_turn_id,provider_thread_id,node_id,json_extract(payload_json,'$.nativeThreadRef.nativeId'));
    CREATE INDEX IF NOT EXISTS contextmd_run_start ON ${items}(run_id,ordinal,${scheduled})
      WHERE ${prompt};
    CREATE INDEX IF NOT EXISTS contextmd_start_id ON ${items}(
      thread_id,json_extract(payload_json,'$.messageId'),ordinal,${scheduled})
      WHERE ${prompt};
    CREATE INDEX IF NOT EXISTS contextmd_boundary ON ${projection}runs(
      thread_id,ordinal DESC,run_id,json_extract(payload_json,'$.userMessageId'),
      json_extract(payload_json,'$.status'),json_extract(payload_json,'$.startedAt'),
      json_extract(payload_json,'$.restartContinuationOfRunId'))
      WHERE ${fresh};
    CREATE INDEX IF NOT EXISTS contextmd_message_position ON ${items}(
      thread_id,ordinal,${positionPayload}) WHERE ${completedMessages};
    `);
    prepareOwnerBlocks(db);
  } catch (error) {
    if (!(error && typeof error === "object" && "errcode" in error && error.errcode === 8))
      throw error;
  }
  prepared.add(db);
}

type Check = () => void;
const expired = Symbol("query timeout");

function bounded<T>(now: () => number, fn: (check: Check) => T) {
  const end = now() + 50;
  const check = () => {
    if (now() >= end) throw expired;
  };
  try {
    const value = fn(check);
    check();
    return value;
  } catch (e) {
    if (e !== expired) throw e;
    return partial;
  }
}

// Unary + strips TEXT affinity so SQLite seeks the event expression index by
// attempt id as well as stream, even with many updates to one attempt.
const nativeSession = "json_extract(a.payload_json,'$.nativeThreadId')";
const turnSession = "json_extract(t.payload_json,'$.nativeThreadRef.nativeId')";
const nativeChanges = (
  thread: string,
  attempt: string,
) => `SELECT 1 FROM orchestration_events e INDEXED BY contextmd_attempt_native
  WHERE aggregate_kind='thread' AND ${changes} AND json_valid(e.payload_json)
    AND stream_id=${thread} AND json_extract(e.payload_json,'$.id')=${attempt}
    AND json_extract(e.payload_json,'$.nativeThreadId')`;
const changesForAttempt = nativeChanges("a.thread_id", "+a.attempt_id");
const changedSession = `EXISTS (${changesForAttempt} < ${nativeSession} UNION ALL ${changesForAttempt} > ${nativeSession})`;
const changesForId = nativeChanges("?", "?");
function pack(db: NodeSqlite.DatabaseSync, sql: string, thread: string) {
  return String(statement(db, sql).get(thread)?.ledger ?? "");
}

function freezeHistory(db: NodeSqlite.DatabaseSync, thread: string) {
  return {
    maxRunOrdinal: Number(
      statement(db, `SELECT MAX(ordinal) last FROM ${projection}runs WHERE thread_id=?`).get(thread)
        ?.last,
    ),
    attempts: pack(
      db,
      `SELECT group_concat(${packedAttempt}) ledger FROM ${attempts}
      INDEXED BY contextmd_attempt_pack WHERE thread_id=?`,
      thread,
    ),
    turns: pack(
      db,
      `SELECT group_concat(${packedTurn}) ledger FROM ${projection}provider_turns
      INDEXED BY contextmd_turn_pack WHERE thread_id=?`,
      thread,
    ),
    events: pack(
      db,
      `SELECT group_concat(${packedEvent}) ledger FROM orchestration_events
      INDEXED BY contextmd_event_pack WHERE stream_id=? AND ${attemptEvents}`,
      thread,
    ),
  };
}
type History = ReturnType<typeof freezeHistory>;
const unpack = <T>(ledger: string) => JSON.parse(`[${ledger}]`) as T[];

function identities(
  db: NodeSqlite.DatabaseSync,
  thread: string,
  activeId: string,
  check: Check,
  history?: History | "active",
) {
  const byId = new Map<string, Attempt>();
  const roots = new Map<string, Attempt | null>();
  const turns = new Map<string, Turn>();
  let invoking: string | undefined;
  let ambiguous = false;
  const remapped = new Set<string>();
  const activeOnly = history === "active";
  const packed = activeOnly ? undefined : history;
  const params = activeOnly ? [thread, activeId] : [thread];
  const attemptRows = packed
    ? unpack<Attempt>(packed.attempts)
    : statement(
        db,
        `SELECT ${attemptColumns} FROM ${attempts} WHERE thread_id=?
      ${activeOnly ? "AND attempt_id=?" : ""}`,
      ).iterate(...params);
  for (const row of attemptRows) {
    check();
    const a = row as Attempt;
    byId.set(a.id, a);
    const key = JSON.stringify([a.run, a.root]);
    roots.set(key, roots.has(key) ? null : a);
  }
  const turnRows = packed
    ? unpack<Turn>(packed.turns)
    : statement(
        db,
        `SELECT provider_turn_id id, provider_thread_id provider, run_attempt_id attempt, node_id node,
    json_extract(payload_json, '$.nativeThreadRef.nativeId') session FROM ${projection}provider_turns
    ${activeOnly ? "INDEXED BY contextmd_turn_attempt" : ""}
    WHERE thread_id=? ${activeOnly ? "AND run_attempt_id=? LIMIT 2" : ""}`,
      ).iterate(...params);
  for (const entry of turnRows) {
    check();
    const t = entry as Turn;
    turns.set(t.id, t);
    if (t.attempt === activeId) {
      if (invoking !== undefined) ambiguous = true;
      invoking = t.id;
    }
  }
  // Recovery may rewrite nativeThreadId in place. Check just the invoking
  // attempt at registration; all other changes are classified during build.
  if (activeOnly) {
    const session = byId.get(activeId)?.session;
    if (
      session &&
      statement(db, `${changesForId} < ? UNION ALL ${changesForId} > ? LIMIT 1`).get(
        thread,
        activeId,
        session,
        thread,
        activeId,
        session,
      )
    )
      remapped.add(activeId);
  } else {
    type Remap = { id: string; nativeThreadId?: string };
    const events = packed
      ? unpack<Remap>(packed.events)
      : statement(
          db,
          `SELECT json_extract(payload_json,'$.id') id,
        json_extract(payload_json,'$.nativeThreadId') nativeThreadId FROM orchestration_events
        WHERE stream_id=? AND ${attemptEvents}`,
        ).iterate(thread);
    for (const { id, nativeThreadId } of events) {
      check();
      if (
        typeof id === "string" &&
        nativeThreadId != null &&
        nativeThreadId !== byId.get(id)?.session
      )
        remapped.add(id);
    }
  }
  return { byId, roots, remapped, turns, invoking, ambiguous };
}
type Identities = ReturnType<typeof identities>;

function turnOwner(ids: Identities, turnId: string) {
  const t = ids.turns.get(turnId);
  if (!t?.attempt) return;
  const a = ids.byId.get(t.attempt);
  if (
    !a ||
    a.provider !== t.provider ||
    (t.session !== null && t.session !== a.session) ||
    (t.session === null && ids.remapped.has(a.id))
  )
    return;
  return a;
}

function owner(ids: Identities, item: ItemMetadata) {
  if (!item.run || !item.provider || (!item.node && item.turn === null)) return;
  const a =
    item.turn !== null
      ? turnOwner(ids, item.turn)
      : item.type === "user_message"
        ? ids.roots.get(JSON.stringify([item.run, item.node]))
        : null;
  if (!a?.session || a.run !== item.run || a.provider !== item.provider) return;
  if (item.turn === null && ids.remapped.has(a.id)) return;
  return a;
}

function invokingAttempt(ids: Identities, id: string) {
  const a = ids.byId.get(id);
  if (!a || ids.ambiguous || (a.turn !== null && a.turn !== ids.invoking)) return;
  if (ids.invoking !== undefined && turnOwner(ids, ids.invoking) !== a) return;
  a.turn = ids.invoking ?? null;
  return a;
}

function payload(item: Item): Payload {
  try {
    return (JSON.parse(item.payload_json) as Payload) ?? {};
  } catch {
    return {};
  }
}

function metadataTime(time: unknown) {
  return time === null ? null : typeof time === "string" ? Date.parse(time) : NaN;
}

function timestamp(body: Payload) {
  const time = body.startedAt ?? body.completedAt;
  if (body.startedAt === null && body.completedAt === null) return null;
  return typeof time === "string" ? Date.parse(time) : NaN;
}

type Position = Readonly<{ ts_ms: number; ordinal: number; ref: string | null }>;
type Snapshot = Readonly<{
  active: Attempt;
  thread: string;
  identities: Identities;
  runs?: ReadonlySet<string>;
  history?: History;
  messageOwners?: string;
  context_boundary_run_ordinal: number;
  clear_floor_ms: number;
  captured_at: number;
  hook: Hook;
  owners: ReadonlyMap<string, string>;
}>;
type Capture = Snapshot & {
  c: Position;
  cutoff_source: "user_message" | "tool_item" | "arrival";
  anchorRef?: string;
  dispatch?: Dispatch;
};
const noCurrent = { query_status: "no_current", query: null } as const;
const partial = { query_status: "partial", query: null } as const;
type CaptureResult = Capture | typeof noCurrent | typeof partial;

function current(db: NodeSqlite.DatabaseSync, snapshot: Snapshot, dispatch: Dispatch) {
  const a = snapshot.active;
  const matches = statement(
    db,
    `SELECT ${itemColumns} FROM ${items}
    WHERE thread_id=? AND type IN ('user_message','assistant_message') AND json_valid(payload_json)
    AND json_extract(payload_json,'$.messageId')=? AND type='user_message' LIMIT 2`,
  ).all(snapshot.thread, dispatch.messageId) as Item[];
  const item = matches[0];
  if (
    matches.length !== 1 ||
    !item ||
    item.status !== "completed" ||
    owner(snapshot.identities, item) !== a ||
    (item.turn !== null && item.turn !== a.turn) ||
    (dispatch.kind === "steer" && item.turn !== dispatch.turn)
  )
    return;
  const body = payload(item);
  if (typeof body.text !== "string" || body.textOmitted) return;
  const ts = timestamp(body);
  if (
    ts === null ||
    !Number.isFinite(ts) ||
    ts < snapshot.clear_floor_ms ||
    ts > snapshot.captured_at
  )
    return;
  return { ts_ms: ts + 1, ordinal: item.ordinal + 1, ref: item.ref };
}

const ownerKey = (item: ItemMetadata) =>
  JSON.stringify([item.run, item.node, item.provider, item.turn]);

// Only fresh runs can advance the boundary. A steer may replace userMessageId,
// so prefer the run's first prompt to the message-id fallback.
function contextBoundary(db: NodeSqlite.DatabaseSync, thread: string, check: Check) {
  for (const row of statement(
    db,
    `SELECT r.ordinal,${boundaryColumns} FROM ${projection}runs r WHERE r.thread_id=? AND ${fresh}
      AND coalesce(
        (SELECT ${scheduled} FROM ${items} WHERE run_id=r.run_id AND ${prompt} ORDER BY ordinal LIMIT 1),
        (SELECT ${scheduled} FROM ${items} WHERE thread_id=r.thread_id AND ${prompt}
          AND json_extract(payload_json,'$.messageId')=json_extract(r.payload_json,'$.userMessageId')
          ORDER BY ordinal LIMIT 1),0)=0
      ORDER BY r.ordinal DESC`,
  ).iterate(thread)) {
    check();
    const run = {
      ...row,
      freshContext: true,
      restartContinuationOfRunId: row.restartContinuationOfRunId ?? undefined,
    } as OrchestrationV2Run;
    const boundary = contextBoundaryOrdinal({ runs: [run], turnItems: [] });
    if (boundary > 0) return boundary;
  }
  return 0;
}

// Ignore only provably foreign anchors. An unresolved tool owner must still
// fail closed, while an arrival position requires a positively owned item.
const verifiedTurn = `SELECT 1 FROM ${projection}provider_turns t INDEXED BY contextmd_turn_owner
  JOIN ${attempts} a INDEXED BY contextmd_attempt_owner ON a.attempt_id=t.run_attempt_id AND a.thread_id=t.thread_id
  WHERE t.thread_id=i.thread_id AND t.provider_turn_id=i.provider_turn_id
    AND t.provider_thread_id=i.provider_thread_id AND a.provider_thread_id=i.provider_thread_id
    AND a.run_id=i.run_id AND ${nativeSession}<>''
    AND CASE WHEN ${turnSession} IS NULL THEN NOT ${changedSession}
      ELSE ${turnSession}=${nativeSession} END`;
const registrationItem = `SELECT ${identityColumns},type,ordinal,${itemTime} time FROM ${items} i`;
const visibleRun = `EXISTS (SELECT 1 FROM ${projection}runs r WHERE r.thread_id=i.thread_id
  AND r.run_id=i.run_id AND r.ordinal>=?)`;
const matchingTool = `thread_id=? AND ${tools} AND json_valid(payload_json) AND ${toolId}=?`;
const anchors = `${registrationItem} INDEXED BY contextmd_tool_anchor
  WHERE ${matchingTool}
  AND (run_id IS NULL OR ${visibleRun})
  AND NOT EXISTS (${verifiedTurn} AND a.attempt_id<>?)`;
const arrivals = `${registrationItem} INDEXED BY contextmd_arrival
  WHERE thread_id=? AND ${visibleRun}
    AND (EXISTS (${verifiedTurn} AND ${nativeSession}=?)
      OR (provider_turn_id IS NULL AND type='user_message' AND EXISTS (
        SELECT 1 FROM ${attempts} a WHERE a.thread_id=i.thread_id AND a.run_id=i.run_id
          AND a.root_node_id=i.node_id AND a.provider_thread_id=i.provider_thread_id AND ${nativeSession}=?
          AND NOT ${changedSession}
          AND NOT EXISTS (SELECT 1 FROM ${attempts} other WHERE other.thread_id=a.thread_id
            AND other.run_id=a.run_id AND other.root_node_id=a.root_node_id AND other.attempt_id<>a.attempt_id))))
  ORDER BY ordinal DESC, turn_item_id DESC`;

function visibleRuns(
  db: NodeSqlite.DatabaseSync,
  thread: string,
  boundary: number,
  check: Check,
  maxRunOrdinal = Number.MAX_SAFE_INTEGER,
) {
  const runs = new Set<string>();
  for (const r of statement(
    db,
    `SELECT run_id FROM ${projection}runs WHERE thread_id=? AND ordinal BETWEEN ? AND ?`,
  ).iterate(thread, boundary, maxRunOrdinal)) {
    check();
    runs.add(String(r.run_id));
  }
  return runs;
}

const hasRegistrationIndexes = (db: NodeSqlite.DatabaseSync) =>
  !!statement(
    db,
    `SELECT count(*) FROM sqlite_schema WHERE name IN (
    'contextmd_owner_blocks','contextmd_owner_insert','contextmd_owner_update','contextmd_owner_delete',
    'contextmd_attempt_native','contextmd_tool_anchor','contextmd_root_owner','contextmd_attempt_pack','contextmd_turn_pack','contextmd_event_pack','contextmd_turn_attempt',
    'contextmd_run_start','contextmd_start_id','contextmd_boundary','orchestration_v2_projection_run_attempts_native_idx',
    'contextmd_arrival','contextmd_message_range','contextmd_attempt_owner','contextmd_turn_owner'
  ) HAVING count(*)=19`,
  ).get();

// Without indexes a large read-only projection cannot prove uniqueness in budget.
export function canRegisterTool(db: NodeSqlite.DatabaseSync) {
  return (
    hasRegistrationIndexes(db) ||
    [
      attempts,
      projection + "runs",
      projection + "provider_turns",
      items,
      "orchestration_events",
    ].every((table) => !statement(db, `SELECT 1 FROM ${table} LIMIT 1 OFFSET 32`).get())
  );
}

function freezeMessages(
  db: NodeSqlite.DatabaseSync,
  thread: string,
  boundary: number,
  cutoff: number,
) {
  const first =
    boundary > 0
      ? Number(
          statement(
            db,
            `SELECT MIN(ordinal) first FROM ${items}
    WHERE run_id=(SELECT run_id FROM ${projection}runs WHERE thread_id=? AND ordinal=?)`,
          ).get(thread, boundary)?.first ?? 0,
        )
      : 0;
  const edge = (lo: number, hi: number) =>
    lo >= hi
      ? ""
      : String(
          statement(
            db,
            `SELECT group_concat(packet) ledger FROM (${ownerGroups(messageRange)})`,
          ).get(thread, lo, hi)?.ledger ?? "",
        );
  const start = Math.ceil(first / 32);
  const end = Math.floor(cutoff / 32);
  if (start >= end) return edge(first, cutoff);
  const blocks = statement(
    db,
    `SELECT group_concat(ledger) ledger FROM contextmd_owner_blocks
    WHERE thread_id=? AND block>=? AND block<?`,
  ).get(thread, start, end)?.ledger;
  return [edge(first, start * 32), blocks, edge(end * 32, cutoff)].filter(Boolean).join(",");
}

function capture(
  db: NodeSqlite.DatabaseSync,
  index: NodeSqlite.DatabaseSync,
  hook: Hook,
  check: Check,
  dispatch?: Dispatch,
): CaptureResult {
  const indexed = hook.kind !== "user_message" && hasRegistrationIndexes(db);
  const scoped = hook.kind === "pre_tool" && indexed;
  const running = statement(
    db,
    `SELECT attempt_id, thread_id FROM ${attempts}
    WHERE json_valid(payload_json) AND status='running' AND json_extract(payload_json,'$.nativeThreadId')=? LIMIT 2`,
  ).all(hook.session);
  if (running.length !== 1) return noCurrent;
  const thread = String(running[0]!.thread_id);
  const id = String(running[0]!.attempt_id);
  const ids = identities(db, thread, id, check, scoped ? "active" : undefined);
  const active = invokingAttempt(ids, id);
  if (!active) return noCurrent;
  const run = statement(
    db,
    `SELECT ordinal,json_extract(payload_json,'$.userMessageId') userMessageId
    FROM ${projection}runs WHERE thread_id=? AND run_id=? AND json_extract(payload_json,'$.activeAttemptId')=?`,
  ).get(thread, active.run, active.id);
  if (!run) return noCurrent;
  const boundary = contextBoundary(db, thread, check);
  if (Number(run.ordinal) < boundary) return noCurrent;
  const runs = scoped ? undefined : visibleRuns(db, thread, boundary, check);
  const floor = statement(
    index,
    "SELECT clear_floor_ms FROM session_clear_floors WHERE harness=? AND session_id=?",
  ).get(hook.harness, hook.session);
  const owners = new Map<string, string>();
  if (!scoped)
    for (const m of statement(
      db,
      `SELECT ${identityColumns} FROM ${items}
    WHERE thread_id=? AND type IN ('user_message','assistant_message')`,
    ).iterate(thread)) {
      check();
      owners.set(String(m.ref), ownerKey(m as Item));
    }
  const snapshot: Snapshot = {
    active,
    thread,
    hook,
    identities: ids,
    owners,
    ...(runs ? { runs } : {}),
    context_boundary_run_ordinal: boundary,
    clear_floor_ms: Number(floor?.clear_floor_ms ?? 0),
    captured_at: hook.arrival_ms,
  };
  if (hook.kind === "user_message") {
    if (
      !dispatch ||
      dispatch.attempt !== active.id ||
      dispatch.run !== active.run ||
      dispatch.root !== active.root ||
      (dispatch.turn !== null && dispatch.turn !== active.turn) ||
      (dispatch.kind === "start" ? dispatch.messageId !== run.userMessageId : !dispatch.turn)
    )
      return noCurrent;
    const c = current(db, snapshot, dispatch);
    return c ? { ...snapshot, c, dispatch, cutoff_source: "user_message" } : noCurrent;
  }
  if (!active.turn || !hook.toolUseId) return noCurrent;
  let anchor: ItemMetadata | undefined;
  let time: number | null = null;
  const candidates = indexed
    ? statement(db, anchors).iterate(thread, hook.toolUseId, boundary, active.id)
    : statement(db, `${registrationItem} WHERE ${matchingTool}`).iterate(thread, hook.toolUseId);
  for (const candidate of candidates) {
    check();
    const item = candidate as ItemMetadata;
    if (item.run && runs && !runs.has(item.run)) continue;
    const a = owner(ids, item);
    if (!a) return noCurrent;
    if (a !== active) continue;
    const ts = metadataTime(candidate.time);
    if (ts !== null && ts < snapshot.clear_floor_ms) continue;
    if (anchor || item.turn !== active.turn || Number.isNaN(ts)) return noCurrent;
    time = ts;
    anchor = item;
    owners.set(item.ref, ownerKey(item));
  }
  const finish = (c: Position, cutoff_source: Capture["cutoff_source"]): Capture => ({
    ...snapshot,
    c,
    cutoff_source,
    ...(anchor ? { anchorRef: anchor.ref } : {}),
    ...(scoped
      ? {
          history: freezeHistory(db, thread),
          messageOwners: freezeMessages(db, thread, boundary, c.ordinal),
        }
      : {}),
  });
  if (anchor && time != null)
    return finish({ ts_ms: time, ordinal: anchor.ordinal, ref: anchor.ref }, "tool_item");
  let ordinal = 0;
  const latest = indexed
    ? statement(db, arrivals).iterate(thread, boundary, hook.session, hook.session)
    : statement(
        db,
        `${registrationItem} WHERE thread_id=? ORDER BY ordinal DESC, turn_item_id DESC`,
      ).iterate(thread);
  for (const entry of latest) {
    check();
    const item = entry as ItemMetadata;
    if (!item.run || (runs && (!runs.has(item.run) || owner(ids, item)?.session !== hook.session)))
      continue;
    const ts = metadataTime(entry.time);
    if (ts !== null && ts < snapshot.clear_floor_ms) continue;
    ordinal = item.ordinal;
    break;
  }
  return finish({ ts_ms: hook.arrival_ms, ordinal: ordinal + 1, ref: null }, "arrival");
}

type Result = { query_status: "ok" | "no_window" | "partial" | "no_current"; query: string | null };

function build(db: NodeSqlite.DatabaseSync, snapshot: Capture, check: Check): Result {
  const { thread, c, history, active, dispatch } = snapshot;
  const ids = history ? identities(db, thread, active.id, check, history) : snapshot.identities;
  let incomplete = false;
  const latest = identities(db, thread, active.id, check);
  const stable = (a: Attempt, t: string | null) => {
    const next = latest.byId.get(a.id);
    return (
      next &&
      next.run === a.run &&
      next.root === a.root &&
      next.provider === a.provider &&
      next.session === a.session &&
      (!t ||
        (turnOwner(latest, t) === next && latest.turns.get(t)?.node === ids.turns.get(t)?.node))
    );
  };
  if (!invokingAttempt(latest, active.id) || !stable(active, active.turn)) return noCurrent;
  const runs =
    snapshot.runs ??
    visibleRuns(db, thread, snapshot.context_boundary_run_ordinal, check, history?.maxRunOrdinal);
  let owners = snapshot.owners;
  if (snapshot.messageOwners) {
    const frozen = new Map<string, string>();
    for (const [refs, ...key] of unpack<[string[], ...(string | null)[]]>(snapshot.messageOwners)) {
      check();
      const value = JSON.stringify(key);
      for (const ref of refs) frozen.set(ref, value);
    }
    owners = frozen;
  }
  const byRef = db.prepare(
    `SELECT ${itemColumns} FROM ${items} WHERE thread_id=? AND turn_item_id=?`,
  );
  if (snapshot.anchorRef) {
    const item = byRef.get(thread, snapshot.anchorRef) as Item | undefined;
    if (
      !item ||
      ownerKey(item) !== snapshot.owners.get(snapshot.anchorRef) ||
      snapshot.hook.kind === "user_message" ||
      payload(item).nativeItemRef?.nativeId !== snapshot.hook.toolUseId
    )
      return noCurrent;
  }
  if (dispatch) {
    const same = current(db, snapshot, dispatch);
    if (!same || same.ref !== c.ref || same.ts_ms !== c.ts_ms || same.ordinal !== c.ordinal)
      return noCurrent;
  }

  // Read only completed message rows in this transaction. Do not sort JSON or
  // materialize all texts: keep compact positions and seek needed bodies by id.
  const positions: { ts: number; ordinal: number; ref: string; type: string }[] = [];
  const indexed = db
    .prepare("SELECT 1 FROM sqlite_master WHERE name='contextmd_message_position'")
    .get();
  const columns = indexed
    ? identityColumns + ", type, ordinal, " + positionPayload + " AS payload_json"
    : itemColumns;
  for (const entry of db
    .prepare(`SELECT ${columns} FROM ${items} ${indexed ? "INDEXED BY contextmd_message_position" : ""}
      WHERE thread_id=? AND ${completedMessages} ${indexed ? "AND ordinal<?" : ""}`)
    .iterate(thread, ...(indexed ? [c.ordinal] : []))) {
    check();
    const item = entry as Item;
    if (item.ordinal >= c.ordinal || !item.run || !runs.has(item.run)) continue;
    const previous = owners.get(item.ref);
    if (previous !== undefined && previous !== ownerKey(item)) {
      if (dispatch && item.ref === c.ref) return noCurrent;
      incomplete = true;
      continue;
    }
    const a = owner(ids, item);
    if (a?.session && a.session !== active.session) continue;
    const body = payload(item);
    const ts = timestamp(body);
    if (ts !== null && (ts < snapshot.clear_floor_ms || ts >= c.ts_ms)) continue;
    if (
      !a ||
      typeof body.text !== "string" ||
      body.textOmitted ||
      !stable(a, item.turn) ||
      owner(latest, item)?.id !== a.id ||
      ts === null ||
      !Number.isFinite(ts)
    ) {
      if (dispatch && item.ref === c.ref) return noCurrent;
      incomplete = true;
      continue;
    }
    positions.push({ ts, ordinal: item.ordinal, ref: item.ref, type: item.type });
  }
  positions.sort((a, b) => {
    check();
    return a.ts - b.ts || a.ordinal - b.ordinal || compare(a.ref, b.ref);
  });
  const clean = (ref: string) => {
    check();
    const row = byRef.get(thread, ref) as Item;
    return messageText(payload(row).text!);
  };
  if (dispatch && c.ref && !clean(c.ref)) return noCurrent;
  let firstUser: { ts: number; text: string } | undefined;
  for (const pos of positions) {
    check();
    if (pos.type !== "user_message") continue;
    const text = clean(pos.ref);
    if (text) {
      firstUser = { ts: pos.ts, text };
      break;
    }
  }
  if (!firstUser && dispatch) return noCurrent;
  if (!firstUser) return incomplete ? partial : { query_status: "no_window", query: null };
  let first = firstUser.text;
  for (const pos of positions) {
    check();
    if (pos.ts < firstUser.ts) continue;
    const text = clean(pos.ref);
    if (text) {
      first = text;
      break;
    }
  }
  const tail: string[] = [];
  let length = 0;
  for (let i = positions.length - 1; i >= 0; i--) {
    const pos = positions[i]!;
    if (pos.ts < firstUser.ts) break;
    const text = clean(pos.ref);
    if (!text) continue;
    length += Array.from(text).length + (tail.length > 0 ? 2 : 0);
    tail.push(text);
    if (length > 3000) break;
  }
  return {
    query_status: incomplete ? "partial" : "ok",
    query: goalPlusLatest(first, tail.reverse()),
  };
}

export class KnowledgeQuery {
  readonly version = "w4_q_goal_plus_latest_3k/1";
  private readonly pending = new Map<string, Dispatch[]>();
  private readonly projection: NodeSqlite.DatabaseSync;
  private readonly index: NodeSqlite.DatabaseSync;
  private readonly now: () => number;
  constructor(
    db: NodeSqlite.DatabaseSync,
    index: NodeSqlite.DatabaseSync,
    now = () => performance.now(),
  ) {
    this.projection = db;
    this.index = index;
    this.now = now;
  }
  register(input: Dispatch) {
    this.pending.set(input.session, [...(this.pending.get(input.session) ?? []), { ...input }]);
  }
  invalidate(session: string) {
    this.pending.delete(session);
  }
  capture(hook: Hook): CaptureResult {
    const pending = this.pending.get(hook.session);
    if (hook.kind === "user_message") {
      this.pending.delete(hook.session);
      if (pending?.length !== 1) return noCurrent;
    }
    return readSnapshot(this.projection, () =>
      bounded(this.now, (check) =>
        capture(this.projection, this.index, { ...hook }, check, pending?.[0]),
      ),
    );
  }
  build(snapshot: CaptureResult): Result {
    if ("query_status" in snapshot) return snapshot;
    return readSnapshot(this.projection, () =>
      bounded(this.now, (check) => build(this.projection, snapshot, check)),
    );
  }
}
