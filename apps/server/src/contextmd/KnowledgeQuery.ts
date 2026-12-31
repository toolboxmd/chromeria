import type * as NodeSqlite from "node:sqlite";
import { MessageId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import { derive } from "@t3tools/provider-core/server/IdAllocator";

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
} & (
  | { kind: "user_message" }
  | { kind: "pre_tool"; toolUseId: string }
  // `run`: a call that outlived its run anchors at that run's active attempt, not the running one.
  | { kind: "tool_failure"; toolUseId: string; run?: string }
);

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

const reading = new WeakSet<NodeSqlite.DatabaseSync>();
// One snapshot per capture and per build. Respect a caller's enclosing read transaction.
export function readSnapshot<T>(db: NodeSqlite.DatabaseSync, fn: () => T) {
  if (db.isTransaction) return fn();
  db.exec("BEGIN");
  reading.add(db);
  try {
    return fn();
  } finally {
    reading.delete(db);
    db.exec("ROLLBACK");
  }
}

export const tools =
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
export function statement(db: NodeSqlite.DatabaseSync, sql: string) {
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

const fresh = "json_valid(payload_json) AND json_extract(payload_json,'$.freshContext') = 1";

const messageTypes = "type IN ('user_message','assistant_message')";
export const toolId = "json_extract(payload_json,'$.nativeItemRef.nativeId')";
// Preserve the difference between an explicitly untimed anchor and malformed timestamps.
const itemTime = `CASE WHEN json_valid(payload_json) THEN
  CASE WHEN json_type(payload_json,'$.startedAt')='null' AND json_type(payload_json,'$.completedAt')='null'
    THEN NULL ELSE coalesce(json_extract(payload_json,'$.startedAt'),json_extract(payload_json,'$.completedAt'),0) END
  ELSE 0 END`;
const boundaryColumns = `json_extract(payload_json,'$.status') status,
  json_extract(payload_json,'$.startedAt') startedAt,
  json_extract(payload_json,'$.restartContinuationOfRunId') restartContinuationOfRunId`;
const prompt = `type='user_message' AND json_valid(payload_json)
  AND json_extract(payload_json,'$.inputIntent') IN ('turn_start','queued_turn')`;
const scheduled = "json_extract(payload_json,'$.scheduledTaskId') IS NOT NULL";
const attemptEvents = `aggregate_kind='thread' AND ${changes} AND json_valid(payload_json)`;

const historySources = [
  { kind: "run", table: projection + "runs", id: "run_id", fields: ["ordinal"] },
  {
    kind: "attempt",
    table: attempts,
    id: "attempt_id",
    fields: ["run_id", "root_node_id", "provider_thread_id", "provider_turn_id"],
    session: "$.nativeThreadId",
  },
  {
    kind: "turn",
    table: projection + "provider_turns",
    id: "provider_turn_id",
    fields: ["run_attempt_id", "node_id", "provider_thread_id"],
    session: "$.nativeThreadRef.nativeId",
  },
  {
    kind: "owner",
    table: items,
    id: "turn_item_id",
    fields: ["run_id", "node_id", "provider_thread_id", "provider_turn_id"],
  },
] as const;
type Source = (typeof historySources)[number];

// Decimal suffix weights spread sequential IDs as well as UUIDs. A stable key survives
// VACUUM and same-thread REPLACE even when SQLite skips the implicit DELETE trigger.
// ProjectionStore.ts uses ON CONFLICT DO UPDATE, not cross-PK REPLACE on secondary keys.
function historyBucket(id: string) {
  return `(coalesce(length(${id})*31 + unicode(substr(${id},1,1))*7
    + unicode(substr(${id},max(1,length(${id})/2),1))*13
    + unicode(substr(${id},-1,1))
    + coalesce(unicode(substr(${id},-2,1)),0)*10
    + coalesce(unicode(substr(${id},-3,1)),0)*100
    + coalesce(unicode(substr(${id},-4,1)),0)*1000,0) & 127)`;
}

function historyFields(source: Source, prefix = "") {
  const fields = source.fields.map((column) => prefix + column);
  if ("session" in source) fields.push(`json_extract(${prefix}payload_json,'${source.session}')`);
  return fields.join(",");
}

function historyPacket(source: Source) {
  const key = source.kind === "owner" ? `json_group_array(${source.id})` : source.id;
  return `json_array(${key},${historyFields(source)})`;
}

function blockRows(source: Source, range = "") {
  const { table, kind, id } = source;
  const owner = kind === "owner";
  const bucket = historyBucket(id);
  const group = range ? "" : `thread_id,${bucket},`;
  return `SELECT thread_id,${bucket} bucket,${historyPacket(source)} packet
    FROM ${table} INDEXED BY contextmd_${kind}_bucket
    WHERE ${owner ? messageTypes : "1"} ${range}
    ${owner ? `GROUP BY ${group}${historyFields(source)}` : ""}`;
}

function historyTriggers(source: Source) {
  const { table, kind, id } = source;
  const owner = kind === "owner";
  const refresh = (row: "new" | "old") => {
    const thread = row + ".thread_id";
    const bucket = historyBucket(row + "." + id);
    const rows = blockRows(source, `AND thread_id=${thread} AND ${historyBucket(id)}=${bucket}`);
    // An empty bucket is a tombstone: a reader can be many commits behind.
    return `INSERT INTO contextmd_history_rev VALUES (${thread},1)
        ON CONFLICT(thread_id) DO UPDATE SET rev=rev+1;
      INSERT INTO contextmd_history_blocks VALUES (
        ${thread},'${kind}',${bucket},
        (SELECT rev FROM contextmd_history_rev WHERE thread_id=${thread}),
        (SELECT coalesce(group_concat(packet),'') FROM (${rows})))
        ON CONFLICT(thread_id,kind,bucket) DO UPDATE SET rev=excluded.rev,payload=excluded.payload;`;
  };
  const relevant = (row: string) => (owner ? row + "." + messageTypes : "1");
  const packet = (row: string) =>
    `(${row}.thread_id,${row}.${id},${owner ? row + ".type," : ""}${historyFields(source, row + ".")})`;
  const changed = `${packet("old")} IS NOT ${packet("new")}`;
  const moved = `old.thread_id IS NOT new.thread_id OR (old.${id} IS NOT new.${id}
    AND ${historyBucket("old." + id)} IS NOT ${historyBucket("new." + id)})`;
  const trigger = (name: string, operation: string, when: string, row: "new" | "old") => ({
    name: `contextmd_${kind}_${name}`,
    table,
    sql: `AFTER ${operation} ON ${table} WHEN ${when} BEGIN ${refresh(row)} END;`,
  });
  return [
    // REPLACE can also turn a message into a non-message without firing DELETE.
    trigger("insert", "INSERT", "1", "new"),
    trigger("delete", "DELETE", relevant("old"), "old"),
    trigger("move", "UPDATE", `${relevant("old")} AND (${moved})`, "old"),
    trigger("update", "UPDATE", `(${relevant("old")} OR ${relevant("new")}) AND ${changed}`, "new"),
  ];
}
const triggers = historySources.flatMap(historyTriggers);
const historySchema = `SELECT count(*) FROM sqlite_schema WHERE
  (type='table' AND name IN ('contextmd_history_blocks','contextmd_history_rev'))
  OR (type='index' AND name='contextmd_history_dirty' AND tbl_name='contextmd_history_blocks')
  OR (type='index' AND (name,tbl_name) IN (${historySources.map(({ kind, table }) => `('contextmd_${kind}_bucket','${table}')`).join(",")}))
  OR (type='trigger' AND (name,tbl_name) IN (${triggers.map(({ name, table }) => `('${name}','${table}')`).join(",")}))
  HAVING count(*)=${triggers.length + historySources.length + 3}`;

function historyIndex(source: Source) {
  // Index the complete packet so json_array never has to fetch payload_json for its subtype.
  const owner = source.kind === "owner";
  const covering = owner ? `${historyFields(source)},${source.id}` : historyPacket(source);
  return `CREATE INDEX IF NOT EXISTS contextmd_${source.kind}_bucket
    ON ${source.table}(thread_id,${historyBucket(source.id)},${covering})
    ${owner ? "WHERE " + messageTypes : ""};`;
}

function prepareHistoryBlocks(db: NodeSqlite.DatabaseSync) {
  db.exec("SAVEPOINT contextmd_history");
  try {
    if (db.prepare(historySchema).get()) return;
    db.exec(`
      ${triggers.map(({ name }) => `DROP TRIGGER IF EXISTS ${name};`).join("")}
      DROP INDEX IF EXISTS contextmd_message_range;
      DROP TABLE IF EXISTS contextmd_owner_blocks;
      DROP TABLE IF EXISTS contextmd_history_blocks;
      DROP TABLE IF EXISTS contextmd_history_rev;
      CREATE TABLE contextmd_history_rev (
        thread_id TEXT PRIMARY KEY, rev INTEGER NOT NULL
      ) WITHOUT ROWID;
      CREATE TABLE contextmd_history_blocks (
        thread_id TEXT NOT NULL, kind TEXT NOT NULL, bucket INTEGER NOT NULL,
        rev INTEGER NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(thread_id,kind,bucket)
      ) WITHOUT ROWID;
      ${historySources
        .map(
          (source) => `${historyIndex(source)}
        INSERT INTO contextmd_history_blocks
        SELECT thread_id,'${source.kind}',bucket,1,group_concat(packet)
        FROM (${blockRows(source)}) GROUP BY thread_id,bucket;`,
        )
        .join("")}
      INSERT INTO contextmd_history_rev SELECT DISTINCT thread_id,1 FROM contextmd_history_blocks;
      CREATE INDEX contextmd_history_dirty ON contextmd_history_blocks(thread_id,rev);
      ${triggers.map(({ name, sql }) => `CREATE TRIGGER ${name} ${sql}`).join("")}
    `);
  } catch (error) {
    db.exec("ROLLBACK TO contextmd_history");
    throw error;
  } finally {
    db.exec("RELEASE contextmd_history");
  }
}

export function prepareKnowledgeQueryIndexes(db: NodeSqlite.DatabaseSync) {
  try {
    // Covering copies of every item cost gigabytes. Registration reads one or a few rows, so seek them.
    db.exec(`
    DROP INDEX IF EXISTS contextmd_arrival;
    DROP INDEX IF EXISTS contextmd_tool_anchor;
    CREATE INDEX IF NOT EXISTS contextmd_tool_anchor_v2 ON ${items}(thread_id,${toolId})
      WHERE ${tools} AND json_valid(payload_json);
    CREATE INDEX IF NOT EXISTS ${items}_thread_ordinal_idx ON ${items}(thread_id,ordinal,turn_item_id);
    CREATE INDEX IF NOT EXISTS contextmd_attempt_native ON orchestration_events(
      stream_id,json_extract(payload_json,'$.id'),json_extract(payload_json,'$.nativeThreadId'))
      WHERE aggregate_kind='thread' AND ${changes} AND json_valid(payload_json);
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_run_attempts_native_idx
      ON ${attempts}(json_extract(payload_json,'$.nativeThreadId'), status)
      WHERE json_valid(payload_json);
    CREATE INDEX IF NOT EXISTS contextmd_root_owner ON ${attempts}(
      thread_id,run_id,root_node_id,provider_thread_id,attempt_id,json_extract(payload_json,'$.nativeThreadId'));
    CREATE INDEX IF NOT EXISTS contextmd_attempt_owner ON ${attempts}(
      attempt_id,thread_id,run_id,provider_thread_id,json_extract(payload_json,'$.nativeThreadId'));
    CREATE INDEX IF NOT EXISTS contextmd_turn_owner ON ${projection}provider_turns(
      provider_turn_id,thread_id,provider_thread_id,run_attempt_id,json_extract(payload_json,'$.nativeThreadRef.nativeId'));
    CREATE INDEX IF NOT EXISTS contextmd_turn_attempt ON ${projection}provider_turns(
      run_attempt_id,thread_id,provider_turn_id,provider_thread_id,node_id,json_extract(payload_json,'$.nativeThreadRef.nativeId'));
    CREATE INDEX IF NOT EXISTS contextmd_run_start ON ${items}(run_id,ordinal,turn_item_id,${scheduled})
      WHERE ${prompt};
    CREATE INDEX IF NOT EXISTS contextmd_start_id ON ${items}(
      thread_id,json_extract(payload_json,'$.messageId'),ordinal,turn_item_id,${scheduled})
      WHERE ${prompt};
    CREATE INDEX IF NOT EXISTS contextmd_boundary ON ${projection}runs(
      thread_id,ordinal DESC,run_id,json_extract(payload_json,'$.userMessageId'),
      json_extract(payload_json,'$.status'),json_extract(payload_json,'$.startedAt'),
      json_extract(payload_json,'$.restartContinuationOfRunId'))
      WHERE ${fresh};
    CREATE INDEX IF NOT EXISTS contextmd_message_position ON ${items}(
      thread_id,ordinal,${positionPayload}) WHERE ${completedMessages};
    `);
    prepareHistoryBlocks(db);
  } catch (error) {
    if (!(error && typeof error === "object" && "errcode" in error && error.errcode === 8))
      throw error;
  }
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
type Blocks = ReadonlyMap<string, string>;
type CachedHistory = { schema: number; rev: number; blocks: Blocks };
const histories = new WeakMap<NodeSqlite.DatabaseSync, Map<string, CachedHistory>>();

function historyBlocks(db: NodeSqlite.DatabaseSync, thread: string): Blocks {
  const schema = Number(statement(db, "PRAGMA main.schema_version").get()?.schema_version);
  const rev = Number(
    statement(db, "SELECT rev FROM contextmd_history_rev WHERE thread_id=?").get(thread)?.rev ?? 0,
  );
  // A caller-owned transaction could roll back and reuse an uncommitted revision.
  let cache = histories.get(db);
  if (!cache) {
    cache = new Map();
    histories.set(db, cache);
  }
  const previous = reading.has(db) ? cache.get(thread) : undefined;
  const base = previous && previous.schema === schema && previous.rev <= rev ? previous : undefined;
  if (base?.rev === rev) return base.blocks;
  const blocks = new Map(base?.blocks);
  const dirty = statement(
    db,
    `SELECT kind || ':' || bucket key,payload FROM contextmd_history_blocks
    ${base ? "INDEXED BY contextmd_history_dirty" : ""} WHERE thread_id=? ${base ? "AND rev>?" : ""}`,
  );
  for (const { key, payload } of dirty.iterate(thread, ...(base ? [base.rev] : []))) {
    if (payload) blocks.set(String(key), String(payload));
    else blocks.delete(String(key));
  }
  if (reading.has(db)) {
    cache.delete(thread);
    if (cache.size >= 16) cache.delete(cache.keys().next().value!);
    cache.set(thread, { schema, rev, blocks });
  }
  return blocks;
}

// Only the log is append-only. Close over immutable blocks, never a live
// projection cursor or the cache entry that the next capture will replace.
function freezeHistory(db: NodeSqlite.DatabaseSync, thread: string) {
  const blocks = historyBlocks(db, thread);
  return {
    maxEventSequence: Number(
      statement(
        db,
        `SELECT COALESCE(MAX(sequence),0) last FROM orchestration_events
        INDEXED BY idx_orchestration_events_agent_stream_sequence
        WHERE application_event_version=2 AND aggregate_kind='thread' AND stream_id=?`,
      ).get(thread)?.last,
    ),
    *rows<T>(kind: Source["kind"]) {
      for (const [key, payload] of blocks) {
        if (key.startsWith(kind + ":")) yield* JSON.parse(`[${payload}]`) as T[];
      }
    },
  };
}
type History = ReturnType<typeof freezeHistory>;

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
    ? Array.from(
        packed.rows<[string, string, string, string, string | null, string | null]>("attempt"),
        ([id, run, root, provider, turn, session]) => ({ id, run, root, provider, turn, session }),
      )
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
    ? Array.from(
        packed.rows<[string, string | null, string, string, string | null]>("turn"),
        ([id, attempt, node, provider, session]) => ({ id, attempt, node, provider, session }),
      )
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
    const events = statement(
      db,
      `SELECT ${packed ? "DISTINCT" : ""} json_extract(payload_json,'$.id') id,
        json_extract(payload_json,'$.nativeThreadId') nativeThreadId FROM orchestration_events
        ${packed ? "INDEXED BY contextmd_attempt_native" : ""}
        WHERE stream_id=? AND ${attemptEvents} ${packed ? "AND sequence <= ?" : ""}`,
    ).iterate(thread, ...(packed ? [packed.maxEventSequence] : []));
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
      : item.type === "user_message" || item.type === "notification"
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
  runs: ReadonlySet<string>;
  history?: History;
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
    AND json_extract(payload_json,'$.messageId')=? AND type='user_message'
    UNION ALL SELECT ${itemColumns} FROM ${items}
    WHERE thread_id=? AND turn_item_id=? AND type='notification' LIMIT 2`,
  ).all(
    snapshot.thread,
    dispatch.messageId,
    snapshot.thread,
    derive.userTurnItem({ messageId: MessageId.make(dispatch.messageId) }),
  ) as Item[];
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
  // Scoped capture only loaded the invoking attempt. A turnless root must still be unique.
  if (
    item.turn === null &&
    snapshot.history &&
    statement(
      db,
      `SELECT 1 FROM ${attempts} WHERE thread_id=? AND run_id=? AND root_node_id=? AND attempt_id<>? LIMIT 1`,
    ).get(snapshot.thread, a.run, a.root, a.id)
  )
    return;
  const body = payload(item);
  // notificationTurnItem strips messageId and text. Only the dispatched wake is a prompt.
  const wake = item.type === "notification";
  const message = wake
    ? statement(
        db,
        `SELECT json_extract(payload_json,'$.text') text, json_extract(payload_json,'$.textOmitted') textOmitted
        FROM ${projection}messages WHERE thread_id=? AND message_id=?
        AND json_valid(payload_json) AND json_type(payload_json,'$.text')='text'`,
      ).get(snapshot.thread, dispatch.messageId)
    : body;
  if (typeof message?.text !== "string" || message.textOmitted) return;
  const ts = timestamp(body);
  if (
    ts === null ||
    !Number.isFinite(ts) ||
    ts < snapshot.clear_floor_ms ||
    ts > snapshot.captured_at
  )
    return;
  return {
    c: { ts_ms: ts + 1, ordinal: item.ordinal + 1, ref: item.ref },
    item,
    wakeText: wake ? message.text : undefined,
  };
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
        (SELECT ${scheduled} FROM ${items} WHERE run_id=+r.run_id AND ${prompt} ORDER BY ordinal, turn_item_id LIMIT 1),
        (SELECT ${scheduled} FROM ${items} WHERE thread_id=r.thread_id AND ${prompt}
          AND json_extract(payload_json,'$.messageId')=json_extract(r.payload_json,'$.userMessageId')
          ORDER BY ordinal, turn_item_id LIMIT 1),0)=0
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
const anchors = `${registrationItem} INDEXED BY contextmd_tool_anchor_v2
  WHERE ${matchingTool}
  AND (run_id IS NULL OR ${visibleRun})
  AND NOT EXISTS (${verifiedTurn} AND a.attempt_id<>?)`;
const arrivals = `${registrationItem} INDEXED BY ${items}_thread_ordinal_idx
  WHERE thread_id=? AND ${visibleRun}
    AND (EXISTS (${verifiedTurn} AND ${nativeSession}=?)
      OR (provider_turn_id IS NULL AND type IN ('user_message','notification') AND EXISTS (
        SELECT 1 FROM ${attempts} a WHERE a.thread_id=i.thread_id AND a.run_id=i.run_id
          AND a.root_node_id=i.node_id AND a.provider_thread_id=i.provider_thread_id AND ${nativeSession}=?
          AND NOT ${changedSession}
          AND NOT EXISTS (SELECT 1 FROM ${attempts} other WHERE other.thread_id=a.thread_id
            AND other.run_id=a.run_id AND other.root_node_id=a.root_node_id AND other.attempt_id<>a.attempt_id))))
  ORDER BY ordinal DESC, turn_item_id DESC`;

function visibleRuns(db: NodeSqlite.DatabaseSync, thread: string, boundary: number, check: Check) {
  const runs = new Set<string>();
  for (const r of statement(
    db,
    `SELECT run_id FROM ${projection}runs WHERE thread_id=? AND ordinal>=?`,
  ).iterate(thread, boundary)) {
    check();
    runs.add(String(r.run_id));
  }
  return runs;
}

const indexedSchema = new WeakMap<NodeSqlite.DatabaseSync, number>();
function hasRegistrationIndexes(db: NodeSqlite.DatabaseSync) {
  const schema = Number(statement(db, "PRAGMA main.schema_version").get()?.schema_version);
  if (reading.has(db) && indexedSchema.get(db) === schema) return true;
  const indexed = !!statement(
    db,
    `SELECT count(*) FROM sqlite_schema WHERE name IN (
    'contextmd_attempt_native','contextmd_tool_anchor_v2','contextmd_root_owner','idx_orchestration_events_agent_stream_sequence','contextmd_turn_attempt',
    'contextmd_run_start','contextmd_start_id','contextmd_boundary','orchestration_v2_projection_run_attempts_native_idx',
    '${items}_thread_ordinal_idx','contextmd_attempt_owner','contextmd_turn_owner'
  ) HAVING count(*)=12 AND EXISTS (${historySchema})`,
  ).get();
  if (indexed && reading.has(db)) indexedSchema.set(db, schema);
  return indexed;
}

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

function capture(
  db: NodeSqlite.DatabaseSync,
  index: NodeSqlite.DatabaseSync,
  hook: Hook,
  check: Check,
  dispatch?: Dispatch,
): CaptureResult {
  const indexed = hasRegistrationIndexes(db);
  const scoped = (hook.kind === "pre_tool" || hook.kind === "user_message") && indexed;
  const running =
    hook.kind === "tool_failure" && hook.run !== undefined
      ? statement(
          db,
          `SELECT a.attempt_id, a.thread_id FROM ${attempts} a JOIN ${projection}runs r
          ON r.run_id=a.run_id AND r.thread_id=a.thread_id
            AND json_extract(r.payload_json,'$.activeAttemptId')=a.attempt_id
          WHERE a.run_id=? AND json_valid(a.payload_json)
            AND json_extract(a.payload_json,'$.nativeThreadId')=? LIMIT 2`,
        ).all(hook.run, hook.session)
      : statement(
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
    runs: runs ?? new Set(),
    context_boundary_run_ordinal: boundary,
    clear_floor_ms: Number(floor?.clear_floor_ms ?? 0),
    captured_at: hook.arrival_ms,
    ...(scoped ? { history: freezeHistory(db, thread) } : {}),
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
    const match = current(db, snapshot, dispatch);
    if (!match) return noCurrent;
    owners.set(match.item.ref, ownerKey(match.item));
    return { ...snapshot, c: match.c, dispatch, cutoff_source: "user_message" };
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
  let runs = snapshot.runs;
  let owners = snapshot.owners;
  if (history) {
    const visible = new Set<string>();
    for (const [id, ordinal] of history.rows<[string, number]>("run")) {
      check();
      if (ordinal >= snapshot.context_boundary_run_ordinal) visible.add(id);
    }
    runs = visible;
    const frozen = new Map<string, string>();
    for (const [refs, ...key] of history.rows<[string[], ...(string | null)[]]>("owner")) {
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
  const positions: { ts: number; ordinal: number; ref: string; type: string }[] = [];
  let wakeText: string | undefined;
  if (dispatch) {
    const same = current(db, snapshot, dispatch);
    if (
      !same ||
      same.c.ref !== c.ref ||
      same.c.ts_ms !== c.ts_ms ||
      same.c.ordinal !== c.ordinal ||
      ownerKey(same.item) !== snapshot.owners.get(same.item.ref) ||
      owner(latest, same.item)?.id !== active.id
    )
      return noCurrent;
    if (same.wakeText !== undefined) {
      wakeText = messageText(same.wakeText);
      positions.push({
        ts: c.ts_ms - 1,
        ordinal: same.item.ordinal,
        ref: same.item.ref,
        type: "user_message",
      });
    }
  }

  // Read only completed message rows in this transaction. Do not sort JSON or
  // materialize all texts: keep compact positions and seek needed bodies by id.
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
    if (ref === c.ref && wakeText !== undefined) return wakeText;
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
