import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";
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
    total += yield* compactPass(sql, now, betweenPages, cursor);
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
): Effect.fn.Return<number, SqlError.SqlError> {
  const cutoffIso = DateTime.formatIso(
    DateTime.makeUnsafe(
      DateTime.toEpochMillis(now) - SETTLED_TOOL_OUTPUT_RETENTION_DAYS * 24 * 60 * 60 * 1_000,
    ),
  );
  let compacted = 0;
  let scanned = 0;
  const threads = yield* sql<{ thread_id: string }>`
    SELECT thread_id FROM orchestration_v2_projection_threads
    WHERE thread_id >= ${cursor.threadId ?? ""}
      AND deleted_at IS NULL AND updated_at < ${cutoffIso}
      AND json_valid(payload_json) AND json_type(payload_json, '$.settledAt') = 'text'
      AND json_extract(payload_json, '$.settledAt') < ${cutoffIso}
    ORDER BY thread_id LIMIT ${COMPACT_MAX_THREADS_PER_PASS + 1}
  `.pipe(NodeSqliteClient.readOnly);

  for (const { thread_id: id } of threads.slice(0, COMPACT_MAX_THREADS_PER_PASS)) {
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
