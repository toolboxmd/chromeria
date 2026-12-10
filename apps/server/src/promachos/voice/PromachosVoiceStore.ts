import {
  IsoDateTime,
  NonNegativeInt,
  PromachosVoiceCallEndReason,
  PromachosVoiceCallId,
  PromachosVoiceCallStatus,
  PromachosVoiceCallTranscript,
  PromachosVoiceTranscriptEntry,
  type ProviderThreadId,
  type ThreadId,
  type TurnItemId,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { DEFAULT_PROMACHOS_VOICE_APP_CONTEXT_MAX_BYTES } from "./PromachosVoiceConfig.ts";

export class PromachosVoiceStoreError extends Schema.TaggedError<PromachosVoiceStoreError>()(
  "PromachosVoiceStoreError",
  {
    operation: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export interface PromachosVoiceAppContextEntry {
  readonly key: string;
  readonly text: string;
  readonly updatedAt: string;
}

export interface PromachosVoiceUnseenContext {
  readonly callIds: ReadonlyArray<PromachosVoiceCallId>;
  readonly entries: ReadonlyArray<PromachosVoiceAppContextEntry>;
}

const decodeEntries = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Array(PromachosVoiceTranscriptEntry)),
);
const encodeEntries = Schema.encodeEffect(
  Schema.fromJsonString(Schema.Array(PromachosVoiceTranscriptEntry)),
);
const decodeStatus = Schema.decodeUnknownSync(PromachosVoiceCallStatus);
const decodeEndReason = Schema.decodeUnknownSync(Schema.NullOr(PromachosVoiceCallEndReason));

interface VoiceCallRow {
  readonly call_id: string;
  readonly thread_id: string;
  readonly status: string;
  readonly title: string;
  readonly model: string;
  readonly voice: string;
  readonly language: string;
  readonly started_at: string;
  readonly ended_at: string | null;
  readonly duration_seconds: number;
  readonly end_reason: string | null;
  readonly after_run_ordinal: number;
  readonly receipt_turn_item_id: string | null;
  readonly entries_json: string;
  readonly updated_at: string;
}

/**
 * Fork-owned tables for Promachos voice call persistence and cross-provider delivery tracking.
 * Created idempotently without numbered upstream SQLite migrations.
 */
export const ensurePromachosVoiceSchema = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS fork_promachos_voice_calls (
      call_id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL,
      status TEXT NOT NULL,
      title TEXT NOT NULL,
      model TEXT NOT NULL,
      voice TEXT NOT NULL,
      language TEXT NOT NULL,
      started_at TEXT NOT NULL,
      ended_at TEXT,
      duration_seconds INTEGER NOT NULL DEFAULT 0,
      end_reason TEXT,
      after_run_ordinal INTEGER NOT NULL DEFAULT 0,
      receipt_turn_item_id TEXT,
      entries_json TEXT NOT NULL DEFAULT '[]',
      updated_at TEXT NOT NULL
    )
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS fork_promachos_voice_calls_thread_idx
      ON fork_promachos_voice_calls (thread_id, started_at)
  `;
  yield* sql`
    CREATE TABLE IF NOT EXISTS fork_promachos_voice_deliveries (
      call_id TEXT NOT NULL,
      provider_thread_id TEXT NOT NULL,
      native_thread_id TEXT NOT NULL,
      delivered_at TEXT NOT NULL,
      PRIMARY KEY (call_id, provider_thread_id, native_thread_id)
    )
  `;
});

const textEncoder = new TextEncoder();

function byteLength(text: string): number {
  return textEncoder.encode(text).byteLength;
}

function truncateUtf8ToBytes(text: string, maxBytes: number): string {
  if (maxBytes <= 0) return "";
  if (byteLength(text) <= maxBytes) return text;
  const suffix = "...";
  const suffixBytes = byteLength(suffix);
  const budget = Math.max(0, maxBytes - suffixBytes);
  let low = 0;
  let high = text.length;
  while (low < high) {
    const mid = Math.ceil((low + high) / 2);
    if (byteLength(text.slice(0, mid)) <= budget) {
      low = mid;
    } else {
      high = mid - 1;
    }
  }
  let cut = low;
  if (cut > 0) {
    const prev = text.charCodeAt(cut - 1);
    if (prev >= 0xd800 && prev <= 0xdbff) cut -= 1;
  }
  return `${text.slice(0, cut)}${suffix}`;
}

export function formatVoiceCallTranscriptForContext(input: {
  readonly title: string;
  readonly startedAt: string;
  readonly durationSeconds: number;
  readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
  readonly maxBytes: number;
}): string {
  const header = `Voice call "${input.title}" (${input.startedAt}, ${input.durationSeconds}s):`;
  const lines = input.entries
    .map((entry) => {
      const text = entry.text.trim();
      if (text.length === 0) return null;
      const speaker = entry.speaker === "user" ? "User" : "Promachos";
      return `${speaker}: ${text}`;
    })
    .filter((line): line is string => line !== null);

  if (lines.length === 0) return "";
  const full = `${header}\n${lines.join("\n")}`;
  if (byteLength(full) <= input.maxBytes) return full;

  // Keep the most recent spoken turns within the budget.
  const headerPrefix = `${header}\n[earlier utterances omitted]\n`;
  const headerBytes = byteLength(headerPrefix);
  if (headerBytes >= input.maxBytes) {
    return truncateUtf8ToBytes(full, input.maxBytes);
  }
  let remaining = input.maxBytes - headerBytes;
  const kept: string[] = [];
  for (let i = lines.length - 1; i >= 0; i--) {
    const line = lines[i]!;
    const separatorBytes = kept.length === 0 ? 0 : 1;
    const needed = byteLength(line) + separatorBytes;
    if (needed <= remaining) {
      kept.unshift(line);
      remaining -= needed;
    } else if (kept.length === 0) {
      kept.unshift(truncateUtf8ToBytes(line, remaining));
      break;
    } else {
      break;
    }
  }
  return `${headerPrefix}${kept.join("\n")}`;
}

function voiceCallAppContextKey(callId: PromachosVoiceCallId): string {
  return `promachos_voice_${callId.replace(/[^\w.-]/g, "_")}`;
}

export const forProvider = Effect.fn("PromachosVoiceStore.forProvider")(function* (
  voiceStore: Option.Option<PromachosVoiceStore["Service"]>,
  input: {
    readonly threadId: ThreadId;
    readonly providerThreadId: ProviderThreadId;
    readonly nativeThreadId?: string | null | undefined;
    readonly maxBytes?: number;
  },
): Effect.fn.Return<PromachosVoiceUnseenContext> {
  if (Option.isNone(voiceStore)) return { callIds: [], entries: [] };
  return yield* voiceStore.value
    .listUnseenForProvider(input)
    .pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Failed to read Promachos voice call context.", { cause }).pipe(
          Effect.as<PromachosVoiceUnseenContext>({ callIds: [], entries: [] }),
        ),
      ),
    );
});

export const markDeliveredForProvider = Effect.fn("PromachosVoiceStore.markDeliveredForProvider")(
  function* (
    voiceStore: Option.Option<PromachosVoiceStore["Service"]>,
    input: {
      readonly callIds: ReadonlyArray<PromachosVoiceCallId>;
      readonly providerThreadId: ProviderThreadId;
      readonly nativeThreadId?: string | null | undefined;
    },
  ) {
    if (Option.isNone(voiceStore) || input.callIds.length === 0) return;
    yield* voiceStore.value
      .markDelivered(input)
      .pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Failed to mark Promachos voice call context delivered.", { cause }),
        ),
      );
  },
);

export class PromachosVoiceStore extends Context.Service<
  PromachosVoiceStore,
  {
    readonly createCall: (input: {
      readonly callId: PromachosVoiceCallId;
      readonly threadId: ThreadId;
      readonly model: string;
      readonly voice: string;
      readonly language: string;
      readonly startedAt: IsoDateTime;
      readonly afterRunOrdinal: number;
    }) => Effect.Effect<void, PromachosVoiceStoreError>;
    readonly checkpointEntries: (input: {
      readonly callId: PromachosVoiceCallId;
      readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
      readonly voice?: string;
      readonly language?: string;
    }) => Effect.Effect<void, PromachosVoiceStoreError>;
    /** Atomically transitions an active call to finalized. Returns true only for the winning caller. */
    readonly finalizeCall: (input: {
      readonly callId: PromachosVoiceCallId;
      readonly title: string;
      readonly endedAt: IsoDateTime;
      readonly durationSeconds: number;
      readonly endReason: PromachosVoiceCallEndReason;
      readonly afterRunOrdinal: number;
      readonly receiptTurnItemId: TurnItemId;
      readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
      readonly voice?: string;
      readonly language?: string;
    }) => Effect.Effect<boolean, PromachosVoiceStoreError>;
    readonly getCall: (
      threadId: ThreadId,
      callId: PromachosVoiceCallId,
    ) => Effect.Effect<Option.Option<PromachosVoiceCallTranscript>, PromachosVoiceStoreError>;
    readonly listUnseenForProvider: (input: {
      readonly threadId: ThreadId;
      readonly providerThreadId: ProviderThreadId;
      readonly nativeThreadId?: string | null | undefined;
      readonly maxBytes?: number;
    }) => Effect.Effect<PromachosVoiceUnseenContext, PromachosVoiceStoreError>;
    readonly markDelivered: (input: {
      readonly callIds: ReadonlyArray<PromachosVoiceCallId>;
      readonly providerThreadId: ProviderThreadId;
      readonly nativeThreadId?: string | null | undefined;
    }) => Effect.Effect<void, PromachosVoiceStoreError>;
  }
>()("t3/promachos/voice/PromachosVoiceStore") {}

export const layer = Layer.effect(
  PromachosVoiceStore,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* ensurePromachosVoiceSchema.pipe(
      Effect.mapError(
        (cause) => new PromachosVoiceStoreError({ operation: "ensureSchema", cause }),
      ),
      Effect.orDie,
    );

    const fail = (operation: string) => (cause: unknown) =>
      new PromachosVoiceStoreError({ operation, cause });

    const createCall: PromachosVoiceStore["Service"]["createCall"] = Effect.fn(
      "PromachosVoiceStore.createCall",
    )(function* (input) {
      const updatedAt = DateTime.formatIso(yield* DateTime.now);
      yield* sql`
        INSERT INTO fork_promachos_voice_calls (
          call_id,
          thread_id,
          status,
          title,
          model,
          voice,
          language,
          started_at,
          ended_at,
          duration_seconds,
          end_reason,
          after_run_ordinal,
          receipt_turn_item_id,
          entries_json,
          updated_at
        )
        VALUES (
          ${input.callId},
          ${input.threadId},
          ${"active"},
          ${"Voice chat"},
          ${input.model},
          ${input.voice},
          ${input.language},
          ${input.startedAt},
          ${null},
          ${0},
          ${null},
          ${input.afterRunOrdinal},
          ${null},
          ${"[]"},
          ${updatedAt}
        )
      `.pipe(Effect.mapError(fail("createCall")));
    });

    const checkpointEntries: PromachosVoiceStore["Service"]["checkpointEntries"] = Effect.fn(
      "PromachosVoiceStore.checkpointEntries",
    )(function* (input) {
      const entriesJson = yield* encodeEntries(input.entries).pipe(
        Effect.mapError(fail("checkpointEntries.encode")),
      );
      const updatedAt = DateTime.formatIso(yield* DateTime.now);
      yield* sql`
        UPDATE fork_promachos_voice_calls
        SET
          entries_json = ${entriesJson},
          voice = COALESCE(${input.voice ?? null}, voice),
          language = COALESCE(${input.language ?? null}, language),
          updated_at = ${updatedAt}
        WHERE call_id = ${input.callId} AND status = 'active'
      `.pipe(Effect.mapError(fail("checkpointEntries")));
    });

    const finalizeCall: PromachosVoiceStore["Service"]["finalizeCall"] = Effect.fn(
      "PromachosVoiceStore.finalizeCall",
    )(function* (input) {
      const entriesJson = yield* encodeEntries(input.entries).pipe(
        Effect.mapError(fail("finalizeCall.encode")),
      );
      const updatedAt = DateTime.formatIso(yield* DateTime.now);
      const rows = yield* sql<{ readonly call_id: string }>`
        UPDATE fork_promachos_voice_calls
        SET
          status = 'finalized',
          title = ${input.title},
          ended_at = ${input.endedAt},
          duration_seconds = ${Math.max(0, Math.floor(input.durationSeconds))},
          end_reason = ${input.endReason},
          after_run_ordinal = ${input.afterRunOrdinal},
          receipt_turn_item_id = ${input.receiptTurnItemId},
          entries_json = ${entriesJson},
          voice = COALESCE(${input.voice ?? null}, voice),
          language = COALESCE(${input.language ?? null}, language),
          updated_at = ${updatedAt}
        WHERE call_id = ${input.callId} AND status = 'active'
        RETURNING call_id
      `.pipe(Effect.mapError(fail("finalizeCall")));
      return rows.length > 0;
    });

    const getCall: PromachosVoiceStore["Service"]["getCall"] = Effect.fn(
      "PromachosVoiceStore.getCall",
    )(function* (threadId, callId) {
      const rows = yield* sql<VoiceCallRow>`
        SELECT
          call_id,
          thread_id,
          status,
          title,
          model,
          voice,
          language,
          started_at,
          ended_at,
          duration_seconds,
          end_reason,
          after_run_ordinal,
          receipt_turn_item_id,
          entries_json,
          updated_at
        FROM fork_promachos_voice_calls
        WHERE call_id = ${callId} AND thread_id = ${threadId}
        LIMIT 1
      `.pipe(NodeSqliteClient.readOnly, Effect.mapError(fail("getCall")));
      const row = rows[0];
      if (!row) return Option.none();
      const entries = yield* decodeEntries(row.entries_json).pipe(
        Effect.mapError(fail("getCall.decodeEntries")),
      );
      return Option.some({
        callId: PromachosVoiceCallId.make(row.call_id),
        threadId,
        title: row.title,
        status: decodeStatus(row.status),
        startedAt: IsoDateTime.make(row.started_at),
        endedAt: row.ended_at === null ? null : IsoDateTime.make(row.ended_at),
        durationSeconds: NonNegativeInt.make(Math.max(0, Math.floor(row.duration_seconds))),
        model: row.model,
        voice: row.voice,
        language: row.language,
        endReason: decodeEndReason(row.end_reason),
        entries,
      } satisfies PromachosVoiceCallTranscript);
    });

    const listUnseenForProvider: PromachosVoiceStore["Service"]["listUnseenForProvider"] =
      Effect.fn("PromachosVoiceStore.listUnseenForProvider")(function* (input) {
        const nativeKey = input.nativeThreadId ?? "";
        const maxBytes = input.maxBytes ?? DEFAULT_PROMACHOS_VOICE_APP_CONTEXT_MAX_BYTES;
        // Mirrors McpAppModelContext's /clear (freshContext) boundary CTE so finalized calls
        // completed before a non-scheduled /clear run are never injected into newer turns.
        const rows = yield* sql<VoiceCallRow>`
          WITH boundary AS (
            SELECT COALESCE(MAX(b.ordinal), 0) AS min_ordinal
            FROM orchestration_v2_projection_runs AS b
            WHERE b.thread_id = ${input.threadId}
              AND json_extract(b.payload_json, '$.freshContext') = 1
              AND b.status <> 'queued'
              AND NOT (
                b.status = 'cancelled'
                AND json_extract(b.payload_json, '$.startedAt') IS NULL
                AND json_extract(b.payload_json, '$.restartContinuationOfRunId') IS NULL
              )
              AND (
                SELECT json_extract(ti.payload_json, '$.scheduledTaskId')
                FROM orchestration_v2_projection_turn_items AS ti
                WHERE ti.thread_id = b.thread_id
                  AND ti.type = 'user_message'
                  AND (
                    ti.run_id = b.run_id
                    OR json_extract(ti.payload_json, '$.messageId') = json_extract(b.payload_json, '$.userMessageId')
                  )
                ORDER BY ti.run_id = b.run_id DESC, ti.ordinal
                LIMIT 1
              ) IS NULL
          )
          SELECT
            c.call_id,
            c.thread_id,
            c.status,
            c.title,
            c.model,
            c.voice,
            c.language,
            c.started_at,
            c.ended_at,
            c.duration_seconds,
            c.end_reason,
            c.after_run_ordinal,
            c.receipt_turn_item_id,
            c.entries_json,
            c.updated_at
          FROM fork_promachos_voice_calls AS c
          CROSS JOIN boundary
          WHERE c.thread_id = ${input.threadId}
            AND c.status = 'finalized'
            AND (
              boundary.min_ordinal = 0
              OR c.after_run_ordinal >= boundary.min_ordinal
            )
            AND NOT EXISTS (
              SELECT 1
              FROM fork_promachos_voice_deliveries AS d
              WHERE d.call_id = c.call_id
                AND d.provider_thread_id = ${input.providerThreadId}
                AND d.native_thread_id = ${nativeKey}
            )
          ORDER BY c.started_at ASC, c.call_id ASC
        `.pipe(NodeSqliteClient.readOnly, Effect.mapError(fail("listUnseenForProvider")));

        if (rows.length === 0) {
          return { callIds: [], entries: [] };
        }

        const decoded: Array<{
          readonly callId: PromachosVoiceCallId;
          readonly title: string;
          readonly startedAt: string;
          readonly endedAt: string;
          readonly durationSeconds: number;
          readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
        }> = [];

        for (const row of rows) {
          const parsed = yield* decodeEntries(row.entries_json).pipe(
            Effect.orElseSucceed(() => [] as ReadonlyArray<PromachosVoiceTranscriptEntry>),
          );
          if (parsed.every((entry) => entry.text.trim().length === 0)) continue;
          decoded.push({
            callId: PromachosVoiceCallId.make(row.call_id),
            title: row.title,
            startedAt: row.started_at,
            endedAt: row.ended_at ?? row.updated_at,
            durationSeconds: row.duration_seconds,
            entries: parsed,
          });
        }

        if (decoded.length === 0) {
          return { callIds: [], entries: [] };
        }

        // Enforce bounded byte budget, keeping the newest calls if multiple unseen calls exist.
        let remainingBytes = maxBytes;
        const selected: Array<{
          readonly callId: PromachosVoiceCallId;
          readonly entry: PromachosVoiceAppContextEntry;
        }> = [];

        for (let i = decoded.length - 1; i >= 0; i--) {
          const call = decoded[i]!;
          if (remainingBytes <= 0) break;
          const text = formatVoiceCallTranscriptForContext({
            title: call.title,
            startedAt: call.startedAt,
            durationSeconds: call.durationSeconds,
            entries: call.entries,
            maxBytes: remainingBytes,
          });
          if (text.length === 0) continue;
          const cost = byteLength(text);
          if (cost > remainingBytes && selected.length > 0) break;
          remainingBytes = Math.max(0, remainingBytes - cost);
          selected.unshift({
            callId: call.callId,
            entry: {
              key: voiceCallAppContextKey(call.callId),
              text,
              updatedAt: call.endedAt,
            },
          });
        }

        return {
          callIds: selected.map((item) => item.callId),
          entries: selected.map((item) => item.entry),
        };
      });

    const markDelivered: PromachosVoiceStore["Service"]["markDelivered"] = Effect.fn(
      "PromachosVoiceStore.markDelivered",
    )(function* (input) {
      if (input.callIds.length === 0) return;
      const deliveredAt = DateTime.formatIso(yield* DateTime.now);
      const nativeKey = input.nativeThreadId ?? "";
      for (const callId of input.callIds) {
        yield* sql`
          INSERT OR IGNORE INTO fork_promachos_voice_deliveries (
            call_id,
            provider_thread_id,
            native_thread_id,
            delivered_at
          )
          VALUES (
            ${callId},
            ${input.providerThreadId},
            ${nativeKey},
            ${deliveredAt}
          )
        `.pipe(Effect.mapError(fail("markDelivered")));
      }
    });

    return PromachosVoiceStore.of({
      createCall,
      checkpointEntries,
      finalizeCall,
      getCall,
      listUnseenForProvider,
      markDelivered,
    });
  }),
);
