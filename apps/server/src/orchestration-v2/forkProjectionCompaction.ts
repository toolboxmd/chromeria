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
): Effect.fn.Return<number, SqlError.SqlError> {
  const cutoffIso = DateTime.formatIso(
    DateTime.makeUnsafe(
      DateTime.toEpochMillis(now) - SETTLED_TOOL_OUTPUT_RETENTION_DAYS * 24 * 60 * 60 * 1_000,
    ),
  );
  let compacted = 0;
  let scanned = 0;
  let cursorRowId = 0;

  while (scanned < COMPACT_MAX_ITEMS_PER_PASS) {
    const batchLimit = Math.min(COMPACT_BATCH_SIZE, COMPACT_MAX_ITEMS_PER_PASS - scanned);
    const rows = yield* sql<{
      readonly row_id: number;
      readonly thread_id: string;
      readonly turn_item_id: string;
      readonly payload_json: string;
    }>`
      SELECT item.rowid AS row_id, item.thread_id, item.turn_item_id, item.payload_json
      FROM orchestration_v2_projection_turn_items AS item
      JOIN orchestration_v2_projection_threads AS t ON t.thread_id = item.thread_id
      WHERE item.rowid > ${cursorRowId}
        AND item.type IN ('command_execution', 'dynamic_tool')
        AND item.inline_work_output = 0
        AND LENGTH(CAST(item.payload_json AS BLOB)) > ${SETTLED_TOOL_OUTPUT_MAX_BYTES}
        AND json_valid(item.payload_json)
        AND json_extract(item.payload_json, '$.output') IS NOT NULL
        AND LENGTH(CAST(json_extract(item.payload_json, '$.output') AS BLOB)) > ${SETTLED_TOOL_OUTPUT_MAX_BYTES}
        AND t.deleted_at IS NULL
        AND t.updated_at < ${cutoffIso}
        AND json_valid(t.payload_json)
        AND json_type(t.payload_json, '$.settledAt') = 'text'
        AND json_extract(t.payload_json, '$.settledAt') < ${cutoffIso}
      ORDER BY item.rowid ASC
      LIMIT ${batchLimit}
    `.pipe(NodeSqliteClient.readOnly);
    if (rows.length === 0) break;

    cursorRowId = rows.at(-1)!.row_id;
    scanned += rows.length;

    const updates: Array<{
      readonly threadId: string;
      readonly turnItemId: string;
      readonly payloadJson: string;
    }> = [];
    for (const row of rows) {
      const nextJson = compactTurnItemPayloadJson(row.payload_json);
      if (nextJson !== null) {
        updates.push({
          threadId: row.thread_id,
          turnItemId: row.turn_item_id,
          payloadJson: nextJson,
        });
      }
    }

    yield* Effect.yieldNow;
    if (updates.length > 0) {
      yield* sql.withTransaction(
        Effect.forEach(
          updates,
          (update) =>
            sql`
              UPDATE orchestration_v2_projection_turn_items
              SET payload_json = ${update.payloadJson}
              WHERE thread_id = ${update.threadId}
                AND turn_item_id = ${update.turnItemId}
                AND inline_work_output = 0
            `,
          { discard: true },
        ),
      );
      compacted += updates.length;
    }

    if (rows.length < batchLimit) break;
    yield* betweenPages;
  }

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
