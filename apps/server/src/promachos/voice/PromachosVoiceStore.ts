import {
  IsoDateTime,
  NonNegativeInt,
  type ProviderThreadId,
  type ThreadId,
  type TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  PromachosVoiceCallEndReason,
  PromachosVoiceCallId,
  PromachosVoiceCallStatus,
  PromachosVoiceCallTranscript,
  PromachosVoiceTranscriptEntry,
} from "@t3tools/contracts/promachosVoice";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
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

export interface PromachosVoicePendingReceipt {
  readonly callId: PromachosVoiceCallId;
  readonly threadId: ThreadId;
  readonly status: "active" | "receipt_pending";
  readonly becameReady: boolean;
  readonly title: string;
  readonly model: string;
  readonly voice: string;
  readonly language: string;
  readonly startedAt: IsoDateTime;
  readonly endedAt: IsoDateTime;
  readonly durationSeconds: number;
  readonly endReason: PromachosVoiceCallEndReason;
  readonly afterRunOrdinal: number;
  readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
}

export interface PromachosVoicePendingReceiptQuery {
  readonly threadId?: ThreadId | undefined;
  readonly includeOrphanedActive?: boolean | undefined;
  readonly excludeCallId?: PromachosVoiceCallId | undefined;
}

export interface PromachosVoiceThreadContextPosition {
  readonly startedOrdinal: number;
  readonly freshContextBoundaryOrdinal: number;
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
  readonly became_ready?: number | null;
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
      became_ready INTEGER NOT NULL DEFAULT 0,
      updated_at TEXT NOT NULL
    )
  `;
  const columns = yield* sql<{ readonly name: string }>`
    PRAGMA table_info(fork_promachos_voice_calls)
  `;
  if (!columns.some((col) => col.name === "became_ready")) {
    yield* sql`
      ALTER TABLE fork_promachos_voice_calls
      ADD COLUMN became_ready INTEGER NOT NULL DEFAULT 0
    `;
  }
  yield* sql`
    CREATE INDEX IF NOT EXISTS fork_promachos_voice_calls_thread_idx
      ON fork_promachos_voice_calls (thread_id, started_at)
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_fork_promachos_voice_calls_thread_started_desc
      ON fork_promachos_voice_calls (thread_id, started_at DESC, call_id DESC)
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

const NEUTRAL_VOICE_CALL_CONTEXT_TITLE = "Voice chat" as const;

/**
 * Filters a call's transcript entries against a manual `/clear` (freshContext) boundary.
 * When any pre-boundary entry is excluded, replaces the header title with a neutral
 * boundary-safe title ("Voice chat") so pre-clear titles never leak into provider context
 * or fork handoffs while the user-visible chat receipt keeps the full generated title.
 */
export function filterVoiceCallEntriesForContextBoundary(input: {
  readonly title: string;
  readonly afterRunOrdinal: number;
  readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
  readonly minOrdinal: number;
}): {
  readonly title: string;
  readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
  readonly excludedAny: boolean;
} {
  if (input.minOrdinal <= 0) {
    return { title: input.title, entries: input.entries, excludedAny: false };
  }
  const eligible = input.entries.filter((entry) => {
    // Entries captured during a context-position lookup outage carry explicit null and
    // must fail closed across any manual /clear boundary (never falling back to call ordinal).
    if (entry.freshContextOrdinal === null) {
      return false;
    }
    const effectiveOrdinal = entry.freshContextOrdinal ?? input.afterRunOrdinal;
    return effectiveOrdinal >= input.minOrdinal;
  });
  const excludedAny = eligible.length < input.entries.length;
  return {
    title: excludedAny ? NEUTRAL_VOICE_CALL_CONTEXT_TITLE : input.title,
    entries: eligible,
    excludedAny,
  };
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
  // Recover any non-live ended/orphaned calls for this thread (e.g., after a temporary SQLite
  // busy error cleared) so the very first subsequent text turn receives the spoken transcript.
  yield* voiceStore.value.recoverBeforeProviderRead(input.threadId).pipe(Effect.ignore);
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
    readonly markCallReady: (
      callId: PromachosVoiceCallId,
    ) => Effect.Effect<void, PromachosVoiceStoreError>;
    readonly checkpointEntries: (input: {
      readonly callId: PromachosVoiceCallId;
      readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
      readonly voice?: string;
      readonly language?: string;
      readonly afterRunOrdinal?: number;
    }) => Effect.Effect<void, PromachosVoiceStoreError>;
    /** Persists ended transcript state while receipt emission is still pending retry. */
    readonly markReceiptPending: (input: {
      readonly callId: PromachosVoiceCallId;
      readonly title: string;
      readonly endedAt: IsoDateTime;
      readonly durationSeconds: number;
      readonly endReason: PromachosVoiceCallEndReason;
      readonly afterRunOrdinal: number;
      readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
      readonly voice?: string;
      readonly language?: string;
    }) => Effect.Effect<void, PromachosVoiceStoreError>;
    /** Atomically transitions an active or receipt_pending call to finalized. Returns true only for the winning caller. */
    readonly finalizeCall: (input: {
      readonly callId: PromachosVoiceCallId;
      readonly title: string;
      readonly endedAt: IsoDateTime;
      readonly durationSeconds: number;
      readonly endReason: PromachosVoiceCallEndReason;
      readonly afterRunOrdinal: number;
      readonly receiptTurnItemId: TurnItemId | null;
      readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
      readonly voice?: string;
      readonly language?: string;
    }) => Effect.Effect<boolean, PromachosVoiceStoreError>;
    readonly getCall: (
      threadId: ThreadId,
      callId: PromachosVoiceCallId,
    ) => Effect.Effect<Option.Option<PromachosVoiceCallTranscript>, PromachosVoiceStoreError>;
    readonly listPendingReceipts: (
      query?: ThreadId | PromachosVoicePendingReceiptQuery,
    ) => Effect.Effect<ReadonlyArray<PromachosVoicePendingReceipt>, PromachosVoiceStoreError>;
    readonly getThreadContextPosition: (
      threadId: ThreadId,
      maxOrdinal?: number,
    ) => Effect.Effect<PromachosVoiceThreadContextPosition, PromachosVoiceStoreError>;
    readonly getFreshContextBoundaryOrdinal: (
      threadId: ThreadId,
      maxOrdinal?: number,
    ) => Effect.Effect<number, PromachosVoiceStoreError>;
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
    readonly registerPendingReceiptRecoverer: (
      recoverer: ((threadId: ThreadId) => Effect.Effect<number>) | null,
    ) => Effect.Effect<void>;
    readonly recoverBeforeProviderRead: (threadId: ThreadId) => Effect.Effect<void>;
  }
>()("t3/promachos/voice/PromachosVoiceStore") {}

export const layer = Layer.effect(
  PromachosVoiceStore,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const pendingRecovererRef = yield* Ref.make<
      ((threadId: ThreadId) => Effect.Effect<number>) | null
    >(null);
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
          became_ready,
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
          ${0},
          ${updatedAt}
        )
      `.pipe(Effect.mapError(fail("createCall")));
    });

    const markCallReady: PromachosVoiceStore["Service"]["markCallReady"] = Effect.fn(
      "PromachosVoiceStore.markCallReady",
    )(function* (callId) {
      const updatedAt = DateTime.formatIso(yield* DateTime.now);
      yield* sql`
        UPDATE fork_promachos_voice_calls
        SET became_ready = 1, updated_at = ${updatedAt}
        WHERE call_id = ${callId} AND status = 'active'
      `.pipe(Effect.mapError(fail("markCallReady")));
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
          after_run_ordinal = COALESCE(${input.afterRunOrdinal ?? null}, after_run_ordinal),
          updated_at = ${updatedAt}
        WHERE call_id = ${input.callId} AND status = 'active'
      `.pipe(Effect.mapError(fail("checkpointEntries")));
    });

    const markReceiptPending: PromachosVoiceStore["Service"]["markReceiptPending"] = Effect.fn(
      "PromachosVoiceStore.markReceiptPending",
    )(function* (input) {
      const entriesJson = yield* encodeEntries(input.entries).pipe(
        Effect.mapError(fail("markReceiptPending.encode")),
      );
      const updatedAt = DateTime.formatIso(yield* DateTime.now);
      yield* sql`
        UPDATE fork_promachos_voice_calls
        SET
          status = 'receipt_pending',
          title = ${input.title},
          ended_at = ${input.endedAt},
          duration_seconds = ${Math.max(0, Math.floor(input.durationSeconds))},
          end_reason = ${input.endReason},
          after_run_ordinal = ${input.afterRunOrdinal},
          receipt_turn_item_id = NULL,
          entries_json = ${entriesJson},
          voice = COALESCE(${input.voice ?? null}, voice),
          language = COALESCE(${input.language ?? null}, language),
          updated_at = ${updatedAt}
        WHERE call_id = ${input.callId} AND status IN ('active', 'receipt_pending')
      `.pipe(Effect.mapError(fail("markReceiptPending")));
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
        WHERE call_id = ${input.callId} AND status IN ('active', 'receipt_pending')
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
        freshContextOrdinal: NonNegativeInt.make(Math.max(0, Math.floor(row.after_run_ordinal))),
        entries,
      } satisfies PromachosVoiceCallTranscript);
    });

    const listPendingReceipts: PromachosVoiceStore["Service"]["listPendingReceipts"] = Effect.fn(
      "PromachosVoiceStore.listPendingReceipts",
    )(function* (query) {
      const options: PromachosVoicePendingReceiptQuery =
        query === undefined ? {} : typeof query === "string" ? { threadId: query } : query;
      const includeActive = options.includeOrphanedActive === true;
      const excludeCallId = options.excludeCallId ?? "";
      const rows: ReadonlyArray<VoiceCallRow> =
        options.threadId === undefined
          ? includeActive
            ? yield* sql<VoiceCallRow>`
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
                  became_ready,
                  updated_at
                FROM fork_promachos_voice_calls
                WHERE status = 'receipt_pending'
                  OR (status = 'active' AND call_id <> ${excludeCallId})
                ORDER BY started_at ASC, call_id ASC
                LIMIT 100
              `.pipe(NodeSqliteClient.readOnly, Effect.mapError(fail("listPendingReceipts")))
            : yield* sql<VoiceCallRow>`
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
                  became_ready,
                  updated_at
                FROM fork_promachos_voice_calls
                WHERE status = 'receipt_pending'
                ORDER BY started_at ASC, call_id ASC
                LIMIT 100
              `.pipe(NodeSqliteClient.readOnly, Effect.mapError(fail("listPendingReceipts")))
          : includeActive
            ? yield* sql<VoiceCallRow>`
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
                  became_ready,
                  updated_at
                FROM fork_promachos_voice_calls
                WHERE thread_id = ${options.threadId}
                  AND (
                    status = 'receipt_pending'
                    OR (status = 'active' AND call_id <> ${excludeCallId})
                  )
                ORDER BY started_at ASC, call_id ASC
                LIMIT 100
              `.pipe(NodeSqliteClient.readOnly, Effect.mapError(fail("listPendingReceipts")))
            : yield* sql<VoiceCallRow>`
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
                  became_ready,
                  updated_at
                FROM fork_promachos_voice_calls
                WHERE status = 'receipt_pending' AND thread_id = ${options.threadId}
                ORDER BY started_at ASC, call_id ASC
                LIMIT 100
              `.pipe(NodeSqliteClient.readOnly, Effect.mapError(fail("listPendingReceipts")));

      const pending: PromachosVoicePendingReceipt[] = [];
      for (const row of rows) {
        const entries = yield* decodeEntries(row.entries_json).pipe(
          Effect.orElseSucceed(() => [] as ReadonlyArray<PromachosVoiceTranscriptEntry>),
        );
        const endReason = decodeEndReason(row.end_reason) ?? "server_shutdown";
        pending.push({
          callId: PromachosVoiceCallId.make(row.call_id),
          threadId: row.thread_id as ThreadId,
          status: row.status === "active" ? "active" : "receipt_pending",
          becameReady: Number(row.became_ready ?? 0) === 1,
          title: row.title,
          model: row.model,
          voice: row.voice,
          language: row.language,
          startedAt: IsoDateTime.make(row.started_at),
          endedAt: IsoDateTime.make(row.ended_at ?? row.updated_at),
          durationSeconds: Math.max(0, Math.floor(row.duration_seconds)),
          endReason,
          afterRunOrdinal: row.after_run_ordinal,
          entries,
        });
      }
      return pending;
    });

    const getThreadContextPosition: PromachosVoiceStore["Service"]["getThreadContextPosition"] =
      Effect.fn("PromachosVoiceStore.getThreadContextPosition")(function* (threadId, maxOrdinal) {
        // Reads both startedOrdinal and freshContextBoundaryOrdinal from one atomic SQLite
        // snapshot so a concurrent manual /clear can never produce startedOrdinal < boundary.
        // Mirrors McpAppModelContext's /clear (freshContext) boundary query with split lookups:
        // older SQLite (Node 22 ships 3.51.0) rejects outer columns in a subquery's ORDER BY.
        const maxOrdinalParam = maxOrdinal ?? null;
        const rows = yield* sql<{
          readonly started_ordinal: number;
          readonly fresh_context_boundary_ordinal: number;
        }>`
          SELECT
            COALESCE(MAX(b.ordinal), 0) AS started_ordinal,
            COALESCE(
              MAX(
                CASE
                  WHEN json_extract(b.payload_json, '$.freshContext') = 1
                    AND (
                      CASE
                        WHEN EXISTS (
                          SELECT 1
                          FROM orchestration_v2_projection_turn_items AS own
                          WHERE own.thread_id = b.thread_id
                            AND own.type = 'user_message'
                            AND own.run_id = b.run_id
                        )
                        THEN (
                          SELECT json_extract(ti.payload_json, '$.scheduledTaskId')
                          FROM orchestration_v2_projection_turn_items AS ti
                          WHERE ti.thread_id = b.thread_id
                            AND ti.type = 'user_message'
                            AND ti.run_id = b.run_id
                          ORDER BY ti.ordinal
                          LIMIT 1
                        )
                        ELSE (
                          SELECT json_extract(ti.payload_json, '$.scheduledTaskId')
                          FROM orchestration_v2_projection_turn_items AS ti
                          WHERE ti.thread_id = b.thread_id
                            AND ti.type = 'user_message'
                            AND json_extract(ti.payload_json, '$.messageId') = json_extract(b.payload_json, '$.userMessageId')
                          ORDER BY ti.ordinal
                          LIMIT 1
                        )
                      END
                    ) IS NULL
                  THEN b.ordinal
                END
              ),
              0
            ) AS fresh_context_boundary_ordinal
          FROM orchestration_v2_projection_runs AS b
          WHERE b.thread_id = ${threadId}
            AND (${maxOrdinalParam} IS NULL OR b.ordinal <= ${maxOrdinalParam})
            AND b.status <> 'queued'
            AND b.status <> 'rolled_back'
            AND NOT (
              b.status = 'cancelled'
              AND json_extract(b.payload_json, '$.startedAt') IS NULL
              AND json_extract(b.payload_json, '$.restartContinuationOfRunId') IS NULL
            )
        `.pipe(NodeSqliteClient.readOnly, Effect.mapError(fail("getThreadContextPosition")));
        const rawStarted = Number(rows[0]?.started_ordinal ?? 0);
        const rawBoundary = Number(rows[0]?.fresh_context_boundary_ordinal ?? 0);
        const freshContextBoundaryOrdinal = Math.max(0, Math.floor(rawBoundary));
        const startedOrdinal = Math.max(freshContextBoundaryOrdinal, Math.floor(rawStarted));
        return {
          startedOrdinal,
          freshContextBoundaryOrdinal,
        };
      });

    const getFreshContextBoundaryOrdinal: PromachosVoiceStore["Service"]["getFreshContextBoundaryOrdinal"] =
      Effect.fn("PromachosVoiceStore.getFreshContextBoundaryOrdinal")(
        function* (threadId, maxOrdinal) {
          const position = yield* getThreadContextPosition(threadId, maxOrdinal);
          return position.freshContextBoundaryOrdinal;
        },
      );

    const listUnseenForProvider: PromachosVoiceStore["Service"]["listUnseenForProvider"] =
      Effect.fn("PromachosVoiceStore.listUnseenForProvider")(function* (input) {
        const nativeKey = input.nativeThreadId ?? "";
        const maxBytes = input.maxBytes ?? DEFAULT_PROMACHOS_VOICE_APP_CONTEXT_MAX_BYTES;
        if (maxBytes <= 0) {
          return { callIds: [], entries: [] };
        }

        const minOrdinal = yield* getFreshContextBoundaryOrdinal(input.threadId);

        // Read newest unseen calls in small keyset-paginated batches and stop as soon as the
        // bounded byte budget is filled, avoiding full-history transcript decoding.
        const BATCH_SIZE = 8;
        let cursorStartedAt: string | null = null;
        let cursorCallId: string | null = null;
        let remainingBytes = maxBytes;
        const selected: Array<{
          readonly callId: PromachosVoiceCallId;
          readonly entry: PromachosVoiceAppContextEntry;
        }> = [];
        let budgetFull = false;

        while (!budgetFull && remainingBytes > 0) {
          const rows: ReadonlyArray<VoiceCallRow> =
            cursorStartedAt === null || cursorCallId === null
              ? yield* sql<VoiceCallRow>`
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
                  WHERE c.thread_id = ${input.threadId}
                    AND c.status IN ('finalized', 'receipt_pending')
                    AND (${minOrdinal} = 0 OR c.after_run_ordinal >= ${minOrdinal})
                    AND NOT EXISTS (
                      SELECT 1
                      FROM fork_promachos_voice_deliveries AS d
                      WHERE d.call_id = c.call_id
                        AND d.provider_thread_id = ${input.providerThreadId}
                        AND d.native_thread_id = ${nativeKey}
                    )
                  ORDER BY c.started_at DESC, c.call_id DESC
                  LIMIT ${BATCH_SIZE}
                `.pipe(NodeSqliteClient.readOnly, Effect.mapError(fail("listUnseenForProvider")))
              : yield* sql<VoiceCallRow>`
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
                  WHERE c.thread_id = ${input.threadId}
                    AND c.status IN ('finalized', 'receipt_pending')
                    AND (${minOrdinal} = 0 OR c.after_run_ordinal >= ${minOrdinal})
                    AND (
                      c.started_at < ${cursorStartedAt}
                      OR (c.started_at = ${cursorStartedAt} AND c.call_id < ${cursorCallId})
                    )
                    AND NOT EXISTS (
                      SELECT 1
                      FROM fork_promachos_voice_deliveries AS d
                      WHERE d.call_id = c.call_id
                        AND d.provider_thread_id = ${input.providerThreadId}
                        AND d.native_thread_id = ${nativeKey}
                    )
                  ORDER BY c.started_at DESC, c.call_id DESC
                  LIMIT ${BATCH_SIZE}
                `.pipe(NodeSqliteClient.readOnly, Effect.mapError(fail("listUnseenForProvider")));

          if (rows.length === 0) break;

          for (const row of rows) {
            cursorStartedAt = row.started_at;
            cursorCallId = row.call_id;
            const parsed = yield* decodeEntries(row.entries_json).pipe(
              Effect.orElseSucceed(() => [] as ReadonlyArray<PromachosVoiceTranscriptEntry>),
            );
            // Respect per-entry freshContextOrdinal (falling back to the call's after_run_ordinal
            // on older rows) and replace the header with a neutral boundary-safe title whenever
            // any pre-clear entry was excluded.
            const filtered = filterVoiceCallEntriesForContextBoundary({
              title: row.title,
              afterRunOrdinal: row.after_run_ordinal,
              entries: parsed,
              minOrdinal,
            });
            if (
              filtered.entries.length === 0 ||
              filtered.entries.every((entry) => entry.text.trim().length === 0)
            ) {
              continue;
            }

            // Once we have at least one newer call, stop if the remaining budget cannot hold
            // another meaningful header + utterance instead of emitting a truncated stub.
            if (selected.length > 0 && remainingBytes < 128) {
              budgetFull = true;
              break;
            }

            const text = formatVoiceCallTranscriptForContext({
              title: filtered.title,
              startedAt: row.started_at,
              durationSeconds: row.duration_seconds,
              entries: filtered.entries,
              maxBytes: remainingBytes,
            });
            if (text.length === 0) {
              if (selected.length > 0) {
                budgetFull = true;
                break;
              }
              continue;
            }
            const cost = byteLength(text);
            if (cost > remainingBytes && selected.length > 0) {
              budgetFull = true;
              break;
            }
            remainingBytes = Math.max(0, remainingBytes - cost);
            const callId = PromachosVoiceCallId.make(row.call_id);
            selected.unshift({
              callId,
              entry: {
                key: voiceCallAppContextKey(callId),
                text,
                updatedAt: row.ended_at ?? row.updated_at,
              },
            });
            if (remainingBytes <= 0) {
              budgetFull = true;
              break;
            }
          }

          if (rows.length < BATCH_SIZE) break;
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

    const registerPendingReceiptRecoverer: PromachosVoiceStore["Service"]["registerPendingReceiptRecoverer"] =
      (recoverer) => Ref.set(pendingRecovererRef, recoverer);

    const recoverBeforeProviderRead: PromachosVoiceStore["Service"]["recoverBeforeProviderRead"] =
      Effect.fn("PromachosVoiceStore.recoverBeforeProviderRead")(function* (threadId) {
        const recoverer = yield* Ref.get(pendingRecovererRef);
        if (recoverer === null) return;
        yield* recoverer(threadId).pipe(Effect.asVoid, Effect.ignore);
      });

    return PromachosVoiceStore.of({
      createCall,
      markCallReady,
      checkpointEntries,
      markReceiptPending,
      finalizeCall,
      getCall,
      listPendingReceipts,
      getThreadContextPosition,
      getFreshContextBoundaryOrdinal,
      listUnseenForProvider,
      markDelivered,
      registerPendingReceiptRecoverer,
      recoverBeforeProviderRead,
    });
  }),
);
