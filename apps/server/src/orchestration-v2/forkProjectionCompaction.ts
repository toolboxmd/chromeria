import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Arr from "effect/Array";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

const SETTLED_TOOL_OUTPUT_RETENTION_DAYS = 14;
export const SETTLED_TOOL_OUTPUT_MAX_BYTES = 8 * 1024;
const PREVIEW_HEAD_BYTES = 3072;
const PREVIEW_TAIL_BYTES = 3072;
const COMPACT_BATCH_SIZE = 50;
const COMPACT_MAX_ITEMS_PER_PASS = 500;
const COMPACT_MAX_THREADS_PER_PASS = 50;
type CompactionCursor = {
  threadId?: string;
  item?: { ordinal: number; turn_item_id: string };
};
const INCREMENTAL_VACUUM_MAX_PAGES = 2000;

// A settled thread keeps its updated_at until something changes it, so a pass that finished the
// thread at that value has nothing left to do there. Doctor ignores the marks and visits every thread.
const ensureSettledPasses = (sql: SqlClient.SqlClient) => sql`
  CREATE TABLE IF NOT EXISTS fork_settled_passes (
    pass TEXT NOT NULL, thread_id TEXT NOT NULL, updated_at TEXT NOT NULL,
    PRIMARY KEY (pass, thread_id)
  ) WITHOUT ROWID`;

type SettledPass = "tool-output" | "leaf-nodes";
type SettledThread = { readonly thread_id: string; readonly updated_at: string };

const unfinished = (sql: SqlClient.SqlClient, pass: SettledPass, offline: boolean) =>
  offline
    ? sql`1`
    : sql`NOT EXISTS (
        SELECT 1 FROM fork_settled_passes AS done
        WHERE done.pass = ${pass}
          AND done.thread_id = orchestration_v2_projection_threads.thread_id
          AND done.updated_at = orchestration_v2_projection_threads.updated_at
      )`;

const markFinished = (
  sql: SqlClient.SqlClient,
  pass: SettledPass,
  threads: Arr.NonEmptyReadonlyArray<SettledThread>,
) => sql`
  INSERT OR REPLACE INTO fork_settled_passes ${sql.insert(
    Arr.map(threads, ({ thread_id, updated_at }) => ({ pass, thread_id, updated_at })),
  )}`;

const utf8CodePointBytes = (cp: number): number =>
  cp <= 0x7f ? 1 : cp <= 0x7ff ? 2 : cp <= 0xffff ? 3 : 4;

const sliceUtf8Prefix = (text: string, maxBytes: number): string => {
  if (maxBytes <= 0) return "";
  let index = 0;
  let used = 0;
  while (index < text.length) {
    const cp = text.codePointAt(index)!;
    const step = cp > 0xffff ? 2 : 1;
    const bytes = utf8CodePointBytes(cp);
    if (used + bytes > maxBytes) break;
    used += bytes;
    index += step;
  }
  return text.slice(0, index);
};

const sliceUtf8Suffix = (text: string, maxBytes: number): string => {
  if (maxBytes <= 0) return "";
  let start = text.length;
  let used = 0;
  while (start > 0) {
    const low = text.charCodeAt(start - 1);
    let step = 1;
    let cp = low;
    if (start >= 2 && low >= 0xdc00 && low <= 0xdfff) {
      const high = text.charCodeAt(start - 2);
      if (high >= 0xd800 && high <= 0xdbff) {
        step = 2;
        cp = 0x10000 + ((high - 0xd800) << 10) + (low - 0xdc00);
      }
    }
    const bytes = utf8CodePointBytes(cp);
    if (used + bytes > maxBytes) break;
    used += bytes;
    start -= step;
  }
  return text.slice(start);
};

const truncateToolOutput = (raw: string): string => {
  const rawBytes = Buffer.byteLength(raw, "utf8");
  if (rawBytes <= SETTLED_TOOL_OUTPUT_MAX_BYTES) return raw;
  const maxMarkerBytes = Buffer.byteLength(
    `\n... [compacted ${rawBytes} bytes of settled tool output] ...\n`,
    "utf8",
  );
  const contentBudget = Math.max(0, SETTLED_TOOL_OUTPUT_MAX_BYTES - maxMarkerBytes);
  const headBudget = Math.min(PREVIEW_HEAD_BYTES, Math.floor(contentBudget / 2));
  const tailBudget = Math.min(PREVIEW_TAIL_BYTES, contentBudget - headBudget);
  const head = sliceUtf8Prefix(raw, headBudget);
  const tail = sliceUtf8Suffix(raw.slice(head.length), tailBudget);
  const keptBytes = Buffer.byteLength(head, "utf8") + Buffer.byteLength(tail, "utf8");
  const omittedBytes = Math.max(0, rawBytes - keptBytes);
  return `${head}\n... [compacted ${omittedBytes} bytes of settled tool output] ...\n${tail}`;
};

const compactTurnItemPayloadJson = (payloadJson: string): string | null => {
  let parsed: unknown;
  try {
    parsed = JSON.parse(payloadJson);
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
  const record = parsed as Record<string, unknown>;
  const type = record.type;
  if (type !== "command_execution" && type !== "dynamic_tool") return null;
  const output = record.output;
  if (output === undefined || output === null) return null;
  const serialized = typeof output === "string" ? output : JSON.stringify(output);
  if (typeof serialized !== "string") return null;
  if (Buffer.byteLength(serialized, "utf8") <= SETTLED_TOOL_OUTPUT_MAX_BYTES) return null;
  const compacted = truncateToolOutput(serialized);
  if (compacted === serialized) return null;
  // Rewrite only `output`, preserving `bareReceipt`, `nativeItemRef`, `input`, and all other fields.
  return JSON.stringify({ ...record, output: compacted });
};

/**
 * Truncates oversized raw `output` payloads (> 8 KiB) on `command_execution` and `dynamic_tool`
 * turn items (`inline_work_output = 0`) belonging to threads settled more than 14 days ago.
 * Preserves messages, prompts, recent (<14d) threads, `inline_work_output = 1`, `bareReceipt`,
 * and `nativeItemRef`.
 */
export const compactSettledToolOutputs = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  now: DateTime.Utc,
  betweenPages: Effect.Effect<void> = Effect.void,
  options: { offline?: boolean; drain?: boolean } = {},
): Effect.fn.Return<number, SqlError.SqlError> {
  yield* sql`CREATE TABLE IF NOT EXISTS fork_tool_output_cursor (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1), thread_id TEXT NOT NULL,
    ordinal INTEGER, turn_item_id TEXT
  )`;
  yield* ensureSettledPasses(sql);
  // Doctor must also visit items that settled behind the background cursor.
  const [saved] = options.offline
    ? []
    : yield* sql<{
        thread_id: string;
        ordinal: number | null;
        turn_item_id: string | null;
      }>`SELECT thread_id, ordinal, turn_item_id FROM fork_tool_output_cursor WHERE singleton = 1`;
  const cursor: CompactionCursor = {};
  if (saved) {
    cursor.threadId = saved.thread_id;
    if (saved.ordinal !== null && saved.turn_item_id !== null)
      cursor.item = { ordinal: saved.ordinal, turn_item_id: saved.turn_item_id };
  }
  let total = 0;
  do {
    const finished: SettledThread[] = [];
    total += yield* compactPass(sql, now, betweenPages, cursor, finished, options.offline === true);
    if (Arr.isReadonlyArrayNonEmpty(finished)) yield* markFinished(sql, "tool-output", finished);
    if (cursor.threadId === undefined) {
      yield* sql`DELETE FROM fork_tool_output_cursor`;
      break;
    }
    yield* sql`INSERT OR REPLACE INTO fork_tool_output_cursor VALUES
      (1, ${cursor.threadId}, ${cursor.item?.ordinal ?? null}, ${cursor.item?.turn_item_id ?? null})`;
    yield* betweenPages;
  } while (options.offline || options.drain);
  return total;
});

const compactPass = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  now: DateTime.Utc,
  betweenPages: Effect.Effect<void>,
  cursor: CompactionCursor,
  finished: SettledThread[],
  offline: boolean,
): Effect.fn.Return<number, SqlError.SqlError> {
  const cutoffIso = DateTime.formatIso(
    DateTime.makeUnsafe(
      DateTime.toEpochMillis(now) - SETTLED_TOOL_OUTPUT_RETENTION_DAYS * 24 * 60 * 60 * 1_000,
    ),
  );
  let compacted = 0;
  let scanned = 0;
  const threads = yield* sql<SettledThread>`
    SELECT thread_id, updated_at FROM orchestration_v2_projection_threads
    WHERE thread_id >= ${cursor.threadId ?? ""}
      AND deleted_at IS NULL AND updated_at < ${cutoffIso}
      AND ${unfinished(sql, "tool-output", offline)}
      AND json_valid(payload_json) AND json_type(payload_json, '$.settledAt') = 'text'
      AND json_extract(payload_json, '$.settledAt') < ${cutoffIso}
    ORDER BY thread_id LIMIT ${COMPACT_MAX_THREADS_PER_PASS + 1}
  `.pipe(NodeSqliteClient.readOnly);

  for (const thread of threads.slice(0, COMPACT_MAX_THREADS_PER_PASS)) {
    const id = thread.thread_id;
    if (cursor.threadId !== id) delete cursor.item;
    cursor.threadId = id;
    while (scanned < COMPACT_MAX_ITEMS_PER_PASS) {
      const limit = Math.min(COMPACT_BATCH_SIZE, COMPACT_MAX_ITEMS_PER_PASS - scanned);
      const rows = yield* sql<{
        ordinal: number;
        turn_item_id: string;
        payload_json: string | null;
      }>`
        SELECT ordinal, turn_item_id,
          CASE WHEN type IN ('command_execution','dynamic_tool') AND inline_work_output = 0
            AND length(CAST(payload_json AS BLOB)) > ${SETTLED_TOOL_OUTPUT_MAX_BYTES}
            THEN payload_json END AS payload_json
        FROM orchestration_v2_projection_turn_items
        WHERE thread_id = ${id}
          ${cursor.item ? sql`AND (ordinal, turn_item_id) > (${cursor.item.ordinal}, ${cursor.item.turn_item_id})` : sql``}
        ORDER BY ordinal, turn_item_id LIMIT ${limit}
      `.pipe(NodeSqliteClient.readOnly);
      if (rows.length === 0) {
        yield* betweenPages;
        break;
      }
      scanned += rows.length;
      const updates = rows.flatMap((row) => {
        if (row.payload_json === null) return [];
        const next = compactTurnItemPayloadJson(row.payload_json);
        return next === null
          ? []
          : [
              sql`
          UPDATE orchestration_v2_projection_turn_items
          SET payload_json = ${next}
          WHERE thread_id = ${id} AND turn_item_id = ${row.turn_item_id}
            AND inline_work_output = 0 AND payload_json = ${row.payload_json}
          RETURNING turn_item_id
        `,
            ];
      });
      if (updates.length > 0) {
        yield* Effect.yieldNow;
        const changed = yield* sql.withTransaction(Effect.all(updates));
        compacted += changed.flat().length;
      }
      const last = rows.at(-1)!;
      cursor.item = { ordinal: last.ordinal, turn_item_id: last.turn_item_id };
      if (scanned === COMPACT_MAX_ITEMS_PER_PASS) return compacted;
      yield* betweenPages;
      if (rows.length < limit) break;
    }
    finished.push(thread);
  }
  delete cursor.item;
  const more = threads[COMPACT_MAX_THREADS_PER_PASS];
  if (more) cursor.threadId = more.thread_id;
  else delete cursor.threadId;
  return compacted;
});

/** Runs a bounded `PRAGMA incremental_vacuum` when the database is in INCREMENTAL mode. */
export const runBoundedIncrementalVacuum = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  maxPages = INCREMENTAL_VACUUM_MAX_PAGES,
): Effect.fn.Return<void, SqlError.SqlError> {
  const mode = yield* sql<{ readonly auto_vacuum: number }>`PRAGMA auto_vacuum`;
  if (mode[0]?.auto_vacuum !== 2) return;
  const free = yield* sql<{ readonly freelist_count: number }>`PRAGMA freelist_count`;
  const pages = Math.min(free[0]?.freelist_count ?? 0, maxPages);
  if (pages <= 0) return;
  yield* sql.unsafe(`PRAGMA incremental_vacuum(${pages})`);
});

// Migration 136 removed the per-child parent index. Keep one key per distinct parent instead.
// Install the triggers before the paged backfill so a concurrent insert or reparent cannot escape it.
const ensureParents = Effect.fn("ProjectionMaintenance.ensureParents")(function* (
  sql: SqlClient.SqlClient,
  betweenPages: Effect.Effect<void>,
) {
  yield* sql`CREATE TABLE IF NOT EXISTS fork_node_parents (id TEXT PRIMARY KEY) WITHOUT ROWID`;
  yield* sql`CREATE TABLE IF NOT EXISTS fork_node_scan (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1), through_rowid INTEGER
  )`;
  yield* sql`INSERT OR IGNORE INTO fork_node_scan VALUES(1,0)`;
  const [scan] = yield* sql<{
    through_rowid: number | null;
  }>`SELECT through_rowid FROM fork_node_scan`;
  if (scan!.through_rowid === null) return;
  for (const [name, event] of [
    ["insert", "INSERT"],
    ["update", "UPDATE OF parent_node_id"],
  ] as const) {
    yield* sql`CREATE TRIGGER IF NOT EXISTS ${sql("fork_node_parent_" + name)}
      AFTER ${sql.literal(event)} ON orchestration_v2_projection_nodes
      WHEN NEW.parent_node_id IS NOT NULL ${name === "update" ? sql`AND NEW.parent_node_id IS NOT OLD.parent_node_id` : sql``}
      BEGIN
        INSERT INTO fork_node_parents VALUES (NEW.parent_node_id) ON CONFLICT DO NOTHING;
      END`;
  }
  let after = scan!.through_rowid;
  for (;;) {
    const next = yield* sql.withTransaction(
      Effect.gen(function* () {
        const [end] = yield* sql<{ id: number | null }>`
        SELECT max(rowid) AS id FROM (
          SELECT rowid FROM orchestration_v2_projection_nodes WHERE rowid > ${after}
          ORDER BY rowid LIMIT 500
        )`;
        const through = end!.id;
        if (through !== null) {
          yield* sql`INSERT OR IGNORE INTO fork_node_parents
          SELECT DISTINCT parent_node_id FROM orchestration_v2_projection_nodes
          WHERE rowid > ${after} AND rowid <= ${through} AND parent_node_id IS NOT NULL`;
        }
        yield* sql`UPDATE fork_node_scan SET through_rowid=${through}`;
        return through;
      }),
    );
    if (next === null) return;
    after = next;
    yield* betweenPages;
  }
});

function nodePruning(sql: SqlClient.SqlClient, now: DateTime.Utc) {
  const cutoff = DateTime.formatIso(DateTime.subtract(now, { days: 30 }));
  const settled = sql`deleted_at IS NULL AND json_valid(payload_json)
      AND json_type(payload_json, '$.settledAt') = 'text'
      AND json_extract(payload_json, '$.settledAt') < ${cutoff}
      AND julianday(json_extract(payload_json, '$.settledAt')) < julianday(${cutoff})
      AND json_extract(payload_json, '$.settledOverride') IS NOT 'active'`;
  const terminal = sql`kind IN ('tool_call', 'assistant_message', 'reasoning')
      AND status IN ('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')`;

  // The feed can recover a missing leaf's attempt only for an unambiguous terminal run.
  const unreferenced = sql`NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_subagents
      WHERE parent_node_id = node.node_id)
    AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_provider_threads
      WHERE owner_node_id = node.node_id)
    AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_runs
      WHERE run_id = node.run_id AND status IN ('preparing','queued','starting','running','waiting'))
    AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_run_attempts
      WHERE run_id = node.run_id LIMIT 1 OFFSET 1)
    AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_run_attempts
      WHERE run_id = node.run_id AND (status NOT IN ('completed','failed','interrupted','cancelled')
        OR root_node_id <> node.root_node_id))`;
  return { settled, terminal, unreferenced };
}

// Doctor normally considers only already-free pages. Before the first parent scan, an
// eligible candidate is enough to schedule a pass. Deletion always checks the complete set.
export const hasNodePruningWork = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const tables = yield* sql<{ name: string }>`SELECT name FROM sqlite_master WHERE type='table'
    AND name IN ('orchestration_v2_projection_nodes','fork_node_parents')`;
  if (!tables.some((row) => row.name === "orchestration_v2_projection_nodes")) return false;
  const { settled, terminal, unreferenced } = nodePruning(sql, yield* DateTime.now);
  const knownParent = tables.some((row) => row.name === "fork_node_parents");
  const rows = yield* sql`
    SELECT 1 FROM (SELECT thread_id FROM orchestration_v2_projection_threads WHERE ${settled}) AS old
    CROSS JOIN orchestration_v2_projection_nodes AS node ON node.thread_id = old.thread_id
    WHERE ${terminal} AND ${unreferenced}
      ${knownParent ? sql`AND NOT EXISTS (SELECT 1 FROM fork_node_parents WHERE id=node.node_id)` : sql``}
    LIMIT 1
  `;
  return rows.length > 0;
});

export const pruneSettledLeafNodes = Effect.fn("ProjectionMaintenance.pruneSettledLeafNodes")(
  function* (
    sql: SqlClient.SqlClient,
    now: DateTime.Utc,
    betweenPages: Effect.Effect<void>,
    offline: boolean,
  ) {
    yield* ensureParents(sql, betweenPages);
    // A null rowid means the thread is finished. Doctor also visits newly settled threads
    // behind a saved cursor, before VACUUM can renumber the rows.
    yield* sql`CREATE TABLE IF NOT EXISTS fork_node_cursor (
      singleton INTEGER PRIMARY KEY CHECK(singleton = 1), thread_id TEXT NOT NULL, after_rowid INTEGER
    )`;
    yield* ensureSettledPasses(sql);
    const [saved] = offline
      ? []
      : yield* sql<{ thread_id: string; after_rowid: number | null }>`
          SELECT thread_id, after_rowid FROM fork_node_cursor`;
    const { settled, terminal, unreferenced } = nodePruning(sql, now);
    let thread = saved?.thread_id ?? "";
    let after: number | null = saved ? saved.after_rowid : 0;
    let total = 0;
    for (;;) {
      const [next] = yield* sql<SettledThread>`
        SELECT thread_id, updated_at FROM orchestration_v2_projection_threads
        WHERE thread_id ${after === null ? sql`>` : sql`>=`} ${thread}
          AND ${unfinished(sql, "leaf-nodes", offline)} AND ${settled}
        ORDER BY thread_id LIMIT 1
      `.pipe(NodeSqliteClient.readOnly);
      if (!next) break;
      if (next.thread_id !== thread) after = 0;
      thread = next.thread_id;
      const page = yield* sql.withTransaction(
        Effect.gen(function* () {
          // Match migration 083's expression index. Native child threads also have runless work.
          const rows = yield* sql<{ id: number }>`
            SELECT rowid AS id FROM orchestration_v2_projection_nodes
              INDEXED BY orchestration_v2_projection_nodes_settled_leaf_idx
            WHERE thread_id = ${thread} AND (${terminal} AND run_id IS NOT NULL) = 1 AND rowid > ${after}
            UNION ALL
            SELECT rowid AS id FROM orchestration_v2_projection_nodes
              INDEXED BY orchestration_v2_projection_nodes_thread_run_idx
            WHERE thread_id = ${thread} AND run_id IS NULL AND rowid > ${after}
            ORDER BY id LIMIT ${COMPACT_BATCH_SIZE}
          `;
          if (rows.length === 0) {
            yield* markFinished(sql, "leaf-nodes", [next]);
            return { last: null, count: 0 };
          }
          const ids = rows.map((row) => row.id);
          const deleted = yield* sql`
            DELETE FROM orchestration_v2_projection_nodes AS node
            WHERE ${sql.in("rowid", ids)} AND ${terminal}
              AND EXISTS (SELECT 1 FROM orchestration_v2_projection_threads
                WHERE thread_id = ${thread} AND ${settled})
              AND NOT EXISTS (SELECT 1 FROM fork_node_parents WHERE id = node.node_id)
              AND ${unreferenced}
            RETURNING 1
          `;
          const last = rows.length === COMPACT_BATCH_SIZE ? ids.at(-1)! : null;
          yield* sql`INSERT OR REPLACE INTO fork_node_cursor VALUES (1, ${thread}, ${last})`;
          if (last === null) yield* markFinished(sql, "leaf-nodes", [next]);
          return { last, count: deleted.length };
        }),
      );
      total += page.count;
      after = page.last;
      yield* betweenPages;
    }
    yield* sql`DELETE FROM fork_node_cursor`;
    return total;
  },
);
