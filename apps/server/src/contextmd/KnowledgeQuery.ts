import type * as NodeSqlite from "node:sqlite";
import type { OrchestrationV2Run, OrchestrationV2TurnItem } from "@t3tools/contracts";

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
type Item = {
  ref: string;
  run: string | null;
  node: string | null;
  provider: string | null;
  turn: string | null;
  type: string;
  status: string;
  ordinal: number;
  payload_json: string;
};
type Payload = {
  startedAt?: unknown;
  completedAt?: unknown;
  text?: string;
  textOmitted?: boolean;
  nativeItemRef?: { nativeId: string };
  messageId?: string;
  inputIntent?: string;
  scheduledTaskId?: string;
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

const prepared = new WeakSet<NodeSqlite.DatabaseSync>();
const fresh = "json_valid(payload_json) AND json_extract(payload_json,'$.freshContext') = 1";

export function prepareKnowledgeQueryIndexes(db: NodeSqlite.DatabaseSync) {
  if (prepared.has(db)) return;
  try {
    db.exec(`
    CREATE INDEX IF NOT EXISTS contextmd_tool_id ON ${items}(
      thread_id,json_extract(payload_json,'$.nativeItemRef.nativeId'))
      WHERE ${tools} AND json_valid(payload_json);
    CREATE INDEX IF NOT EXISTS contextmd_attempt_native ON orchestration_events(
      stream_id,json_extract(payload_json,'$.id'),json_extract(payload_json,'$.nativeThreadId'))
      WHERE aggregate_kind='thread' AND ${changes} AND json_valid(payload_json);
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_run_attempts_native_idx
      ON ${attempts}(json_extract(payload_json,'$.nativeThreadId'), status)
      WHERE json_valid(payload_json);
    CREATE INDEX IF NOT EXISTS contextmd_attempt_root ON ${attempts}(thread_id,run_id,root_node_id);
    CREATE INDEX IF NOT EXISTS contextmd_first_prompt ON ${items}(run_id,ordinal)
      WHERE type='user_message';
    CREATE INDEX IF NOT EXISTS contextmd_fresh_context ON ${projection}runs(thread_id,ordinal DESC)
      WHERE ${fresh};
    CREATE INDEX IF NOT EXISTS contextmd_message_position ON ${items}(
      thread_id,ordinal,${positionPayload}) WHERE ${completedMessages};
    `);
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

function remappedAttempt(db: NodeSqlite.DatabaseSync, thread: string, a: Attempt) {
  // Seek either side of the current native id, even with many updates to one attempt.
  const source = `SELECT 1 FROM orchestration_events INDEXED BY contextmd_attempt_native
    WHERE aggregate_kind='thread' AND ${changes} AND json_valid(payload_json)
      AND stream_id=? AND json_extract(payload_json,'$.id')=?
      AND json_extract(payload_json,'$.nativeThreadId')`;
  return db
    .prepare(`${source} < ? UNION ALL ${source} > ? LIMIT 1`)
    .get(thread, a.id, a.session, thread, a.id, a.session);
}

function identities(
  db: NodeSqlite.DatabaseSync,
  thread: string,
  activeId: string,
  check: Check,
  scoped = false,
) {
  const byId = new Map<string, Attempt>();
  const roots = new Map<string, Attempt | null>();
  const turns = new Map<string, Turn>();
  let invoking: string | undefined;
  let ambiguous = false;
  for (const row of db
    .prepare(
      `SELECT ${attemptColumns} FROM ${attempts} WHERE thread_id=? ${scoped ? "AND attempt_id=?" : ""}`,
    )
    .iterate(thread, ...(scoped ? [activeId] : []))) {
    check();
    const a = row as Attempt;
    byId.set(a.id, a);
    const key = JSON.stringify([a.run, a.root]);
    roots.set(key, roots.has(key) ? null : a);
  }
  // One thread scan rather than one query per historical attempt.
  for (const entry of db
    .prepare(`SELECT provider_turn_id id, provider_thread_id provider, run_attempt_id attempt, node_id node,
    json_extract(payload_json, '$.nativeThreadRef.nativeId') session FROM ${projection}provider_turns
    WHERE thread_id=? AND run_attempt_id IS NOT NULL ${scoped ? "AND run_attempt_id=? LIMIT 2" : ""}`)
    .iterate(thread, ...(scoped ? [activeId] : []))) {
    check();
    const t = entry as Turn;
    if (!t.attempt || !byId.has(t.attempt)) continue;
    turns.set(t.id, t);
    if (t.attempt === activeId) {
      if (invoking !== undefined) ambiguous = true;
      invoking = t.id;
    }
  }
  // Recovery may rewrite nativeThreadId in place. The attempt projection alone cannot
  // prove the destination of a turnless prompt (or a turn without its own native ref).
  const remapped = new Set<string>();
  if (scoped) {
    const active = byId.get(activeId);
    if (active && remappedAttempt(db, thread, active)) remapped.add(activeId);
    return { byId, roots, remapped, turns, invoking, ambiguous };
  }
  const indexed = db
    .prepare("SELECT 1 FROM sqlite_master WHERE name='contextmd_attempt_native'")
    .get();
  for (const event of db
    .prepare(`SELECT CASE WHEN ${changes} THEN payload_json END payload
    FROM orchestration_events WHERE aggregate_kind='thread' AND stream_id=? ${indexed ? "AND json_valid(payload_json) AND " + changes : ""}`)
    .iterate(thread)) {
    check();
    if (typeof event.payload !== "string") continue;
    const { id, nativeThreadId } = JSON.parse(event.payload) as {
      id: string;
      nativeThreadId?: string;
    };
    if (nativeThreadId != null && nativeThreadId !== byId.get(id)?.session) remapped.add(id);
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

function owner(ids: Identities, item: Item) {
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
  runs: ReadonlySet<string> | null;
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
  const matches = db
    .prepare(`SELECT ${itemColumns} FROM ${items}
    WHERE thread_id=? AND type IN ('user_message','assistant_message') AND json_valid(payload_json)
    AND json_extract(payload_json,'$.messageId')=? AND type='user_message' LIMIT 2`)
    .all(snapshot.thread, dispatch.messageId) as Item[];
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

const ownerKey = (item: Item) => JSON.stringify([item.run, item.node, item.provider, item.turn]);

// Only fresh runs can advance the boundary. Preserve the earliest prompt lookup
// (including a side task later steered) without decoding the rest of the thread.
function contextBoundary(
  db: NodeSqlite.DatabaseSync,
  thread: string,
  check: Check,
  scoped: boolean,
) {
  const first = db.prepare(
    `SELECT ${itemColumns} FROM ${items} WHERE run_id=? AND type='user_message' ORDER BY ordinal LIMIT 1`,
  );
  const fallback = db.prepare(`SELECT ${itemColumns} FROM ${items} WHERE thread_id=?
    AND type IN ('user_message','assistant_message') AND json_valid(payload_json)
    AND json_extract(payload_json,'$.messageId')=? AND type='user_message' LIMIT 1`);
  let remaining = 16;
  for (const row of db
    .prepare(`SELECT payload_json FROM ${projection}runs WHERE thread_id=?
    AND ${fresh} ORDER BY ordinal DESC`)
    .iterate(thread)) {
    check();
    const run = JSON.parse(String(row.payload_json)) as OrchestrationV2Run;
    if (scoped && --remaining < 0) throw expired;
    let item = first.get(run.id) as Item | undefined;
    item ??= fallback.get(thread, run.userMessageId) as Item | undefined;
    const turnItems: OrchestrationV2TurnItem[] = [];
    if (item) {
      const body = payload(item);
      turnItems.push({
        type: "user_message",
        runId: item.run,
        ordinal: item.ordinal,
        messageId: body.messageId,
        inputIntent: body.inputIntent,
        scheduledTaskId: body.scheduledTaskId ?? undefined,
      } as OrchestrationV2TurnItem);
    }
    const boundary = contextBoundaryOrdinal({ runs: [run], turnItems });
    if (boundary > 0) return boundary;
  }
  return 0;
}

// A reused tool id or the latest arrival row can belong to another attempt.
// Seek just that owner; never hydrate the thread for an anchor lookup.
function candidateOwner(db: NodeSqlite.DatabaseSync, thread: string, ids: Identities, item: Item) {
  if (item.turn !== null && ids.turns.has(item.turn)) return owner(ids, item);
  if (!item.run || !item.provider) return;
  let attempt: Attempt | undefined;
  let session: string | null = null;
  if (item.turn !== null) {
    const turn = db
      .prepare(`SELECT run_attempt_id,provider_thread_id,
        json_extract(payload_json,'$.nativeThreadRef.nativeId') session
      FROM ${projection}provider_turns WHERE thread_id=? AND provider_turn_id=?`)
      .get(thread, item.turn);
    if (
      !turn ||
      turn.provider_thread_id !== item.provider ||
      typeof turn.run_attempt_id !== "string"
    )
      return;
    attempt = db
      .prepare(`SELECT ${attemptColumns} FROM ${attempts} WHERE thread_id=? AND attempt_id=?`)
      .get(thread, turn.run_attempt_id) as Attempt | undefined;
    session = turn.session as string | null;
  } else {
    if (item.type !== "user_message" || !item.node) return;
    const matches = db
      .prepare(`SELECT ${attemptColumns} FROM ${attempts}
      WHERE thread_id=? AND run_id=? AND root_node_id=? LIMIT 2`)
      .all(thread, item.run, item.node) as Attempt[];
    if (matches.length !== 1) return;
    attempt = matches[0];
  }
  if (
    !attempt?.session ||
    attempt.run !== item.run ||
    attempt.provider !== item.provider ||
    (session === null ? remappedAttempt(db, thread, attempt) : session !== attempt.session)
  )
    return;
  return attempt;
}

function visibleRuns(db: NodeSqlite.DatabaseSync, thread: string, boundary: number, check: Check) {
  const runs = new Set<string>();
  for (const r of db
    .prepare(`SELECT run_id FROM ${projection}runs WHERE thread_id=? AND ordinal>=?`)
    .iterate(thread, boundary)) {
    check();
    runs.add(String(r.run_id));
  }
  return runs;
}

const hasRegistrationIndexes = (db: NodeSqlite.DatabaseSync) =>
  !!db
    .prepare(`SELECT count(*) FROM sqlite_schema WHERE type='index' AND name IN (
    'contextmd_attempt_native','contextmd_tool_id','contextmd_attempt_root',
    'contextmd_first_prompt','contextmd_fresh_context','orchestration_v2_projection_run_attempts_native_idx'
  ) HAVING count(*)=6`)
    .get();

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
    ].every((table) => !db.prepare(`SELECT 1 FROM ${table} LIMIT 1 OFFSET 32`).get())
  );
}

function capture(
  db: NodeSqlite.DatabaseSync,
  index: NodeSqlite.DatabaseSync,
  hook: Hook,
  check: Check,
  dispatch?: Dispatch,
): CaptureResult {
  const scoped = hook.kind === "pre_tool" && hasRegistrationIndexes(db);
  const running = db
    .prepare(`SELECT attempt_id, thread_id FROM ${attempts}
    WHERE json_valid(payload_json) AND status='running' AND json_extract(payload_json,'$.nativeThreadId')=? LIMIT 2`)
    .all(hook.session);
  if (running.length !== 1) return noCurrent;
  const thread = String(running[0]!.thread_id);
  const id = String(running[0]!.attempt_id);
  const ids = identities(db, thread, id, check, scoped);
  const active = invokingAttempt(ids, id);
  if (!active) return noCurrent;
  const row = db
    .prepare(`SELECT payload_json FROM ${projection}runs WHERE thread_id=? AND run_id=?`)
    .get(thread, active.run);
  if (!row) return noCurrent;
  const run = JSON.parse(String(row.payload_json)) as OrchestrationV2Run;
  if (run.activeAttemptId !== active.id) return noCurrent;
  const boundary = contextBoundary(db, thread, check, scoped);
  if (run.ordinal < boundary) return noCurrent;
  const runs = scoped ? null : visibleRuns(db, thread, boundary, check);
  const visible = (run: string) =>
    runs
      ? runs.has(run)
      : run === active.run ||
        !!db
          .prepare(`SELECT 1 FROM ${projection}runs WHERE thread_id=? AND run_id=? AND ordinal>=?`)
          .get(thread, run, boundary);
  const resolve = (item: Item) =>
    scoped ? candidateOwner(db, thread, ids, item) : owner(ids, item);
  const floor = index
    .prepare("SELECT clear_floor_ms FROM session_clear_floors WHERE harness=? AND session_id=?")
    .get(hook.harness, hook.session);
  // Registration freezes the active attempt, turn, boundary and anchor. Historical
  // message ownership for tool hooks is resolved in the deferred build transaction.
  const owners = new Map<string, string>();
  if (!scoped)
    for (const m of db
      .prepare(`SELECT ${identityColumns} FROM ${items}
    WHERE thread_id=? AND type IN ('user_message','assistant_message')`)
      .iterate(thread)) {
      check();
      owners.set(String(m.ref), ownerKey(m as Item));
    }
  const snapshot: Snapshot = {
    active,
    thread,
    hook,
    identities: ids,
    owners,
    runs,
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
  let anchor: Item | undefined;
  let remaining = 16;
  const indexed =
    scoped || !!db.prepare("SELECT 1 FROM sqlite_master WHERE name='contextmd_tool_id'").get();
  const candidates =
    db.prepare(`SELECT ${itemColumns} FROM ${items} ${indexed ? "INDEXED BY contextmd_tool_id" : ""}
    WHERE thread_id=? AND ${tools} ${indexed ? "AND json_valid(payload_json) AND json_extract(payload_json,'$.nativeItemRef.nativeId')=?" : ""}`);
  for (const candidate of candidates.iterate(thread, ...(indexed ? [hook.toolUseId] : []))) {
    check();
    const item = candidate as Item;
    if (scoped && --remaining < 0) return partial;
    if (item.run && !visible(item.run)) continue;
    const body = payload(item);
    if (body.nativeItemRef?.nativeId !== hook.toolUseId) continue;
    const a = resolve(item);
    if (!a) return noCurrent;
    if (a !== active) continue;
    const ts = timestamp(body);
    if (ts !== null && ts < snapshot.clear_floor_ms) continue;
    if (anchor || item.turn !== active.turn || Number.isNaN(ts)) return noCurrent;
    anchor = item;
    owners.set(item.ref, ownerKey(item));
  }
  const time = anchor && timestamp(payload(anchor));
  if (anchor && time != null)
    return {
      ...snapshot,
      c: { ts_ms: time, ordinal: anchor.ordinal, ref: anchor.ref },
      anchorRef: anchor.ref,
      cutoff_source: "tool_item",
    };
  let ordinal = 0;
  for (const entry of db
    .prepare(`SELECT ${itemColumns} FROM ${items}
    WHERE thread_id=? ORDER BY ordinal DESC, turn_item_id DESC`)
    .iterate(thread)) {
    check();
    const item = entry as Item;
    if (scoped && --remaining < 0) return partial;
    if (!item.run || !visible(item.run) || resolve(item)?.session !== hook.session) continue;
    const ts = timestamp(payload(item));
    if (ts !== null && ts < snapshot.clear_floor_ms) continue;
    ordinal = item.ordinal;
    break;
  }
  return {
    ...snapshot,
    c: { ts_ms: hook.arrival_ms, ordinal: ordinal + 1, ref: null },
    ...(anchor ? { anchorRef: anchor.ref } : {}),
    cutoff_source: "arrival",
  };
}

type Result = { query_status: "ok" | "no_window" | "partial" | "no_current"; query: string | null };

function build(db: NodeSqlite.DatabaseSync, snapshot: Capture, check: Check): Result {
  const { thread, c, identities: ids, active, dispatch } = snapshot;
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
  const history = snapshot.runs ? ids : latest;
  const runs =
    snapshot.runs ?? visibleRuns(db, thread, snapshot.context_boundary_run_ordinal, check);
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
    const previous = snapshot.owners.get(item.ref);
    if (previous !== undefined && previous !== ownerKey(item)) {
      if (dispatch && item.ref === c.ref) return noCurrent;
      incomplete = true;
      continue;
    }
    const a = owner(history, item);
    if (a && a.session !== active.session) continue;
    const body = payload(item);
    const ts = timestamp(body);
    if (ts !== null && (ts < snapshot.clear_floor_ms || ts >= c.ts_ms)) continue;
    if (
      !a ||
      typeof body.text !== "string" ||
      body.textOmitted ||
      (snapshot.runs && !stable(a, item.turn)) ||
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
