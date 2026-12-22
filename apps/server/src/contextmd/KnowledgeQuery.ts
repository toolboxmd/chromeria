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
  started: unknown;
  completed: unknown;
  messageId: string | null;
  nativeId: string | null;
  valid: number;
  hasText: number;
  untimed: number;
  scheduledTaskId: string | null;
};
const projection = "orchestration_v2_projection_";
const items = projection + "turn_items";
const attempts = projection + "run_attempts";
const attemptColumns = `attempt_id id, run_id run, root_node_id root, provider_thread_id provider,
  provider_turn_id turn, json_extract(payload_json, '$.nativeThreadId') session`;

// One snapshot per capture and per build. Respect a caller's enclosing read transaction.
function read<T>(db: NodeSqlite.DatabaseSync, fn: () => T) {
  if (db.isTransaction) return fn();
  db.exec("BEGIN");
  try {
    return fn();
  } finally {
    db.exec("ROLLBACK");
  }
}

function identities(db: NodeSqlite.DatabaseSync, thread: string) {
  const members = db
    .prepare(`SELECT ${attemptColumns} FROM ${attempts} WHERE thread_id=?`)
    .all(thread) as Attempt[];
  const turns = db
    .prepare(`SELECT provider_turn_id id, provider_thread_id provider, run_attempt_id attempt, node_id node,
    json_extract(payload_json, '$.nativeThreadRef.nativeId') session FROM ${projection}provider_turns WHERE thread_id=?`)
    .all(thread) as Turn[];
  const byId = new Map(members.map((a) => [a.id, a]));
  const roots = new Map<string, Attempt | null>();
  for (const a of members) {
    const key = JSON.stringify([a.run, a.root]);
    roots.set(key, roots.has(key) ? null : a);
  }
  // Recovery may rewrite nativeThreadId in place. The attempt projection alone cannot
  // prove the destination of a turnless prompt (or a turn without its own native ref).
  const remapped = new Set<string>();
  for (const event of db
    .prepare(`SELECT DISTINCT json_extract(payload_json,'$.id') id,
    json_extract(payload_json,'$.nativeThreadId') session FROM orchestration_events
    WHERE aggregate_kind='thread' AND stream_id=? AND event_type IN ('run-attempt.created','run-attempt.updated')`)
    .all(thread)) {
    if (
      typeof event.id === "string" &&
      event.session != null &&
      event.session !== byId.get(event.id)?.session
    )
      remapped.add(event.id);
  }
  return { byId, roots, remapped, turns: new Map(turns.map((t) => [t.id, t])) };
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
  if (
    item.turn === null
      ? ids.remapped.has(a.id)
      : item.node !== null && ids.turns.get(item.turn)?.node !== item.node
  )
    return;
  return a;
}

function metadata(db: NodeSqlite.DatabaseSync, thread: string, messagesOnly: boolean) {
  return db
    .prepare(`SELECT turn_item_id ref, run_id run, node_id node, provider_thread_id provider, provider_turn_id turn,
    type, status, ordinal, json_valid(payload_json) valid,
    CASE WHEN type IN ('user_message','assistant_message') AND json_valid(payload_json)
      THEN json_type(payload_json,'$.text')='text' AND NOT coalesce(json_extract(payload_json,'$.textOmitted'),0) END hasText,
    CASE WHEN json_valid(payload_json) THEN json_type(payload_json,'$.startedAt')='null'
      AND json_type(payload_json,'$.completedAt')='null' END untimed,
    CASE WHEN type='user_message' AND json_valid(payload_json) THEN json_extract(payload_json, '$.scheduledTaskId') END scheduledTaskId,
    CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.startedAt') END started,
    CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.completedAt') END completed,
    CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.messageId') END messageId,
    CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.nativeItemRef.nativeId') END nativeId
    FROM ${items} WHERE thread_id=? ${messagesOnly ? "AND type IN ('user_message','assistant_message')" : ""}`)
    .all(thread) as Item[];
}

function timestamp(item: Item) {
  const time = item.started ?? item.completed;
  if (!item.valid || (time !== null && typeof time !== "string")) return NaN;
  if (time === null) return item.untimed ? null : NaN;
  return Date.parse(time);
}

type Position = Readonly<{ ts_ms: number; ordinal: number; ref: string | null }>;
type Snapshot = Readonly<{
  active: Attempt;
  thread: string;
  identities: Identities;
  runs: ReadonlySet<string>;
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
type CaptureResult = Capture | typeof noCurrent;

function current(snapshot: Snapshot, rows: Item[], dispatch: Dispatch) {
  const a = snapshot.active;
  const matches = rows.filter(
    (m) => m.type === "user_message" && m.messageId === dispatch.messageId,
  );
  const item = matches[0];
  if (
    matches.length !== 1 ||
    !item ||
    item.status !== "completed" ||
    !item.hasText ||
    owner(snapshot.identities, item) !== a ||
    (item.turn !== null && item.turn !== dispatch.turn) ||
    (dispatch.kind === "steer" && item.turn !== dispatch.turn)
  )
    return;
  const ts = timestamp(item);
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

function capture(
  db: NodeSqlite.DatabaseSync,
  index: NodeSqlite.DatabaseSync,
  hook: Hook,
  dispatch?: Dispatch,
): CaptureResult {
  const running = db
    .prepare(`SELECT attempt_id, thread_id FROM ${attempts}
    WHERE json_valid(payload_json) AND status='running' AND json_extract(payload_json,'$.nativeThreadId')=?`)
    .all(hook.session);
  if (running.length !== 1) return noCurrent;
  const thread = String(running[0]!.thread_id);
  const ids = identities(db, thread);
  const active = ids.byId.get(String(running[0]!.attempt_id));
  if (!active || (active.turn !== null && turnOwner(ids, active.turn) !== active)) return noCurrent;

  const runs = db
    .prepare(`SELECT payload_json FROM ${projection}runs WHERE thread_id=?`)
    .all(thread)
    .map((r) => JSON.parse(String(r.payload_json)) as OrchestrationV2Run);
  const run = runs.find((r) => r.id === active.run);
  if (!run || run.activeAttemptId !== active.id) return noCurrent;
  const rows = metadata(db, thread, hook.kind === "user_message");
  const turnItems = rows
    .filter((item) => item.type === "user_message")
    .map(
      (item) =>
        ({
          type: "user_message",
          runId: item.run,
          ordinal: item.ordinal,
          messageId: item.messageId,
          scheduledTaskId: item.scheduledTaskId ?? undefined,
        }) as OrchestrationV2TurnItem,
    );
  const boundary = contextBoundaryOrdinal({ runs, turnItems });
  if (run.ordinal < boundary) return noCurrent;
  const floor = index
    .prepare("SELECT clear_floor_ms FROM session_clear_floors WHERE harness=? AND session_id=?")
    .get(hook.harness, hook.session);
  const snapshot: Snapshot = {
    active,
    thread,
    hook,
    identities: ids,
    owners: new Map(rows.map((item) => [item.ref, ownerKey(item)])),
    runs: new Set(runs.filter((r) => r.ordinal >= boundary).map((r) => r.id)),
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
      dispatch.turn !== active.turn ||
      (dispatch.kind === "start" ? dispatch.messageId !== run.userMessageId : !dispatch.turn)
    )
      return noCurrent;
    const c = current(snapshot, rows, dispatch);
    return c ? { ...snapshot, c, dispatch, cutoff_source: "user_message" } : noCurrent;
  }
  if (!active.turn || !hook.toolUseId) return noCurrent;
  let anchor: Item | undefined;
  let ordinal = 0;
  for (const item of rows) {
    if (item.run && !snapshot.runs.has(item.run)) continue;
    const tool =
      item.nativeId === hook.toolUseId &&
      [
        "dynamic_tool",
        "command_execution",
        "file_change",
        "file_search",
        "web_search",
        "subagent",
      ].includes(item.type);
    const a = owner(ids, item);
    if (!a && tool) return noCurrent;
    if (a?.session !== hook.session) continue;
    const ts = timestamp(item);
    if (ts !== null && ts < snapshot.clear_floor_ms) continue;
    ordinal = Math.max(ordinal, item.ordinal);
    if (tool && a === active) {
      if (anchor || item.turn !== active.turn || Number.isNaN(ts)) return noCurrent;
      anchor = item;
    }
  }
  const time = anchor && timestamp(anchor);
  if (anchor && time != null)
    return {
      ...snapshot,
      c: { ts_ms: time, ordinal: anchor.ordinal, ref: anchor.ref },
      anchorRef: anchor.ref,
      cutoff_source: "tool_item",
    };
  return {
    ...snapshot,
    c: { ts_ms: hook.arrival_ms, ordinal: ordinal + 1, ref: null },
    ...(anchor ? { anchorRef: anchor.ref } : {}),
    cutoff_source: "arrival",
  };
}

type Result = { query_status: "ok" | "no_window" | "partial" | "no_current"; query: string | null };

function build(db: NodeSqlite.DatabaseSync, snapshot: Capture, now: () => number): Result {
  const { thread, c, identities: ids, active, dispatch } = snapshot;
  let spent = 0;
  let incomplete = false;
  const timed = <T>(fn: () => T) => {
    const start = now();
    const result = fn();
    spent += now() - start;
    return result;
  };
  const latest = timed(() => identities(db, thread));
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
  if (spent >= 50) return partial;
  if (!stable(active, active.turn)) return noCurrent;
  if (snapshot.anchorRef) {
    const item = timed(() =>
      db
        .prepare(`SELECT run_id run, node_id node, provider_thread_id provider, provider_turn_id turn,
       CASE WHEN json_valid(payload_json) THEN json_extract(payload_json,'$.nativeItemRef.nativeId') END nativeId
       FROM ${items} WHERE thread_id=? AND turn_item_id=?`)
        .get(thread, snapshot.anchorRef!),
    ) as Item | undefined;
    if (
      !item ||
      ownerKey(item) !== snapshot.owners.get(snapshot.anchorRef) ||
      snapshot.hook.kind === "user_message" ||
      item.nativeId !== snapshot.hook.toolUseId
    )
      return noCurrent;
  }
  if (spent >= 50) return partial;
  const rows = timed(() => metadata(db, thread, true));
  if (spent >= 50) return partial;
  if (dispatch) {
    const same = current(snapshot, rows, dispatch);
    if (!same || same.ref !== c.ref || same.ts_ms !== c.ts_ms || same.ordinal !== c.ordinal)
      return noCurrent;
  }

  // Bind positions, not content, to the frozen membership. Keyset pages below
  // fetch only the necessary message bodies from this build's read transaction.
  const positions: [number, number, string, string][] = [];
  for (const item of rows) {
    if (
      item.status !== "completed" ||
      item.ordinal >= c.ordinal ||
      !item.run ||
      !snapshot.runs.has(item.run)
    )
      continue;
    const previous = snapshot.owners.get(item.ref);
    if (previous !== undefined && previous !== ownerKey(item)) {
      if (dispatch && item.ref === c.ref) return noCurrent;
      incomplete = true;
      continue;
    }
    const a = owner(ids, item);
    if (a && a.session !== active.session) continue;
    const ts = timestamp(item);
    if (ts !== null && (ts < snapshot.clear_floor_ms || ts >= c.ts_ms)) continue;
    if (
      !a ||
      !item.hasText ||
      !stable(a, item.turn) ||
      owner(latest, item)?.id !== a.id ||
      ts === null ||
      !Number.isFinite(ts)
    ) {
      if (dispatch && item.ref === c.ref) return noCurrent;
      incomplete = true;
      continue;
    }
    positions.push([ts, item.ordinal, item.ref, item.type]);
  }
  if (spent >= 50) return partial;
  let includedCurrent = !dispatch;
  const eligible = JSON.stringify(positions);
  function* scan(kind: "head" | "tie" | "tail", start: number) {
    const desc = kind === "tail";
    const direction = desc ? "DESC" : "ASC";
    const size = desc ? 200 : 50;
    const condition =
      kind === "head"
        ? "AND role='user_message'"
        : kind === "tie"
          ? "AND role='assistant_message' AND ts=$start"
          : "";
    const sql = db.prepare(`WITH positions AS (
      SELECT value->>0 ts, value->>1 ordinal, value->>2 ref, value->>3 role FROM json_each($eligible)
    ), page AS MATERIALIZED (
      SELECT ts,ordinal,ref FROM positions
      WHERE ts >= $start AND ts < $cutoff AND ordinal < $limitOrdinal ${condition}
      AND ($cursor IS NULL OR (ts,ordinal,ref) ${desc ? "<" : ">"} ($cursor,$ordinal,$ref))
      ORDER BY ts ${direction}, ordinal ${direction}, ref ${direction} LIMIT ${size}
    )
    SELECT page.*, payload_json FROM page JOIN ${items} i ON i.turn_item_id=page.ref
    WHERE thread_id=$thread ORDER BY ts ${direction}, page.ordinal ${direction}, ref ${direction}`);
    let cursor: number | null = null;
    let ordinal = 0,
      ref = "";
    while (spent < 50) {
      const page = timed(() =>
        sql.all({
          $eligible: eligible,
          $thread: thread,
          $start: start,
          $cutoff: c.ts_ms,
          $limitOrdinal: c.ordinal,
          $cursor: cursor,
          $ordinal: ordinal,
          $ref: ref,
        }),
      );
      if (spent >= 50) break;
      for (const row of page) {
        cursor = Number(row.ts);
        ordinal = Number(row.ordinal);
        ref = String(row.ref);
        const body = JSON.parse(String(row.payload_json)) as { text: string };
        const text = messageText(body.text);
        if (ref === c.ref && text) includedCurrent = true;
        if (text) yield { ts: cursor, ordinal, ref, text };
      }
      if (page.length < size) break;
    }
  }
  const firstUser = scan("head", snapshot.clear_floor_ms).next().value;
  if (spent >= 50) return partial;
  if (!firstUser && dispatch) return noCurrent;
  if (!firstUser) return incomplete ? partial : { query_status: "no_window", query: null };
  const tie = scan("tie", firstUser.ts).next().value;
  const first =
    tie &&
    (tie.ordinal < firstUser.ordinal ||
      (tie.ordinal === firstUser.ordinal && compare(tie.ref, firstUser.ref) < 0))
      ? tie
      : firstUser;
  const tail: string[] = [];
  let length = 0;
  for (const m of scan("tail", firstUser.ts)) {
    length += Array.from(m.text).length + (tail.length > 0 ? 2 : 0);
    tail.push(m.text);
    if (length > 3000) break;
  }
  if (spent >= 50) return partial;
  if (!includedCurrent) {
    // A longer item with the same timestamp and ordinal can fill the tail first.
    const row = timed(() =>
      db
        .prepare(`SELECT payload_json FROM ${items} WHERE turn_item_id=? AND thread_id=?`)
        .get(c.ref, thread),
    );
    if (spent >= 50) return partial;
    if (!row || !messageText((JSON.parse(String(row.payload_json)) as { text: string }).text))
      return noCurrent;
  }
  return {
    query_status: incomplete ? "partial" : "ok",
    query: goalPlusLatest(first.text, tail.reverse()),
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
      this.invalidate(hook.session);
      if (pending?.length !== 1) return noCurrent;
    }
    return read(this.projection, () =>
      capture(this.projection, this.index, { ...hook }, pending?.[0]),
    );
  }
  build(snapshot: CaptureResult): Result {
    if ("query_status" in snapshot) return snapshot;
    return read(this.projection, () => build(this.projection, snapshot, this.now));
  }
}
