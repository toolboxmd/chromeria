import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2StoredEvent,
  type ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { promachosFailureLines } from "@t3tools/shared/promachosFailures";
import { resolveT3McpToolId } from "@t3tools/shared/t3McpToolPresentation";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import * as Stream from "effect/Stream";

import { EventSinkV2, type EventSinkV2Error } from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";

/** Whether an event can change a thread's red lines. */
function changesFailureLines(event: OrchestrationV2DomainEvent): boolean {
  switch (event.type) {
    // What a line reads: a failed command, a finished reply that answers one, a status line,
    // and a task row's failures.
    case "turn-item.updated": {
      const item = event.payload;
      switch (item.type) {
        case "command_execution":
          return item.status === "failed";
        case "assistant_message":
          return item.status === "completed";
        case "dynamic_tool":
          return (
            item.status === "completed" && resolveT3McpToolId(item.toolName) === "send_to_user"
          );
        case "subagent":
          return !isOrchestrationV2WorkActive(item.status);
        default:
          return false;
      }
    }
    // A failed command counts once its run ends, and an Undo hides a run's rows.
    case "run.created":
    case "run.updated":
      return !["queued", "preparing", "starting", "running", "waiting"].includes(
        event.payload.status,
      );
    case "subagent.updated":
    case "thread.created":
    case "thread.pull-request-failures-recorded":
    case "thread.pull-request-link-updated":
      return true;
    default:
      return false;
  }
}

function sameLines(left: unknown, right: unknown): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

/**
 * Fork (promachos-mode): derives a thread's red lines from its whole projection and records them
 * when they changed. Every thread has them; clients show them only in Promachos mode, and never
 * derive them from the history they happened to load.
 */
export const refreshPromachosFailureLines = Effect.fn("PromachosFailureLines.refresh")(function* (
  threadId: ThreadId,
) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const thread = yield* projections.getThread(threadId);
  if (thread.deletedAt !== null) return;
  const projection = yield* projections.getThreadProjection(threadId);
  const lines = promachosFailureLines(projection);
  const known = projection.thread.promachosFailureLines;
  // Write even an empty list the first time, so the thread counts as computed.
  if (known !== undefined && sameLines(lines, known)) return;
  const ids = yield* IdAllocator.IdAllocatorV2;
  yield* (yield* EventSinkV2).write({
    events: [
      {
        id: yield* ids.allocate.event({ threadId }),
        type: "thread.promachos-failure-lines-updated",
        threadId,
        occurredAt: yield* DateTime.now,
        payload: { lines },
      },
    ],
  });
});

const backoffMillis = (attempt: number) => Math.min(60_000, 1_000 * 2 ** attempt);

/**
 * Fork (promachos-mode): keeps every thread's red lines, and its forks', current as events touch
 * them. Refreshes and the follower retry with backoff; the follower resumes from its cursor.
 */
export const followPromachosFailureLines = Effect.fnUntraced(function* <E, R>(input: {
  readonly loadCursor: Effect.Effect<number | null, E, R>;
  readonly saveCursor: (sequence: number) => Effect.Effect<void, E, R>;
  readonly latestSequence: Effect.Effect<number, E, R>;
  /** The forks that inherit `threadId`'s rows, read fresh each time so a new fork is seen. */
  readonly forksOf: (threadId: ThreadId) => Effect.Effect<ReadonlyArray<ThreadId>, E, R>;
  /** Whether a thread's lines were ever derived. */
  readonly computed: (threadId: ThreadId) => Effect.Effect<boolean, E, R>;
  readonly events: (afterSequence: number) => Stream.Stream<OrchestrationV2StoredEvent, E, R>;
  /** Test hooks: each thread once its lines are current, each refresh that will retry, and each
   * follower restart. */
  readonly refreshed?: Queue.Queue<ThreadId>;
  readonly retrying?: Queue.Queue<ThreadId>;
  readonly restarted?: Queue.Queue<void>;
}) {
  const services = yield* Effect.context<
    ProjectionStore.ProjectionStoreV2 | EventSinkV2 | IdAllocator.IdAllocatorV2 | R
  >();
  // `viaSource`: queued only because a thread it inherits from changed, so its own forks were
  // already queued with it.
  const pending = new Map<
    ThreadId,
    { readonly attempt: number; readonly dueAt: number; readonly viaSource: boolean }
  >();
  // Refreshes made before the follower has a cursor may miss writes before it; redo them then.
  const provisional = new Set<ThreadId>();
  const wake = yield* Queue.unbounded<void>();
  let cursor: number | null = null;
  let savedCursor: number | null = null;

  // A fresh event never brings a thread's retry forward past its backoff.
  const markDirty = Effect.fnUntraced(function* (threadId: ThreadId, viaSource = false) {
    const now = yield* Clock.currentTimeMillis;
    const existing = pending.get(threadId);
    pending.set(threadId, {
      attempt: existing?.attempt ?? 0,
      dueAt: Math.max(existing?.dueAt ?? now, now),
      viaSource: viaSource && (existing?.viaSource ?? true),
    });
    yield* Queue.offer(wake, undefined);
  });
  const followOnce = Effect.gen(function* () {
    if (cursor === null) {
      // With no cursor yet, start from now: older threads get their lines when first opened.
      cursor = (yield* input.loadCursor) ?? (yield* input.latestSequence);
      for (const threadId of provisional) yield* markDirty(threadId);
      provisional.clear();
    }
    yield* Stream.runForEach(input.events(cursor), (stored) =>
      Effect.gen(function* () {
        if (changesFailureLines(stored.event)) yield* markDirty(stored.event.threadId);
        cursor = stored.sequence;
      }),
    );
  });
  const supervise = Effect.gen(function* () {
    let attempt = 0;
    while (true) {
      const before = cursor;
      const exit = yield* Effect.exit(followOnce);
      if (cursor !== before) attempt = 0;
      yield* Effect.logWarning("Promachos failure lines follower stopped; restarting", {
        cause: Exit.isFailure(exit) ? exit.cause : "the event stream ended",
      });
      if (input.restarted !== undefined) yield* Queue.offer(input.restarted, undefined);
      yield* Effect.sleep(backoffMillis(attempt));
      attempt += 1;
    }
  });

  const refreshDue = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    for (const [threadId, entry] of Array.from(pending)) {
      if (entry.dueAt > now) continue;
      pending.delete(threadId);
      const hadCursor = cursor !== null;
      // The thread, then every fork inheriting its rows, which reads them live from it.
      const exit = yield* Effect.exit(
        Effect.andThen(
          refreshPromachosFailureLines(threadId),
          entry.viaSource ? Effect.succeed([]) : input.forksOf(threadId),
        ).pipe(Effect.provide(services)),
      );
      if (Exit.isSuccess(exit)) {
        if (!hadCursor) provisional.add(threadId);
        for (const fork of exit.value) yield* markDirty(fork, true);
        if (input.refreshed !== undefined) yield* Queue.offer(input.refreshed, threadId);
        continue;
      }
      yield* Effect.logWarning("Promachos failure lines refresh failed; retrying", {
        threadId,
        cause: exit.cause,
      });
      const again = pending.get(threadId);
      pending.set(threadId, {
        viaSource: entry.viaSource && (again?.viaSource ?? true),
        attempt: entry.attempt + 1,
        dueAt: Math.max(
          again?.dueAt ?? 0,
          (yield* Clock.currentTimeMillis) + backoffMillis(entry.attempt),
        ),
      });
      if (input.retrying !== undefined) yield* Queue.offer(input.retrying, threadId);
    }
    // Every thread the events up to the cursor touched is current: later starts begin there.
    if (pending.size === 0 && cursor !== null && cursor !== savedCursor) {
      const sequence = cursor;
      const saved = yield* Effect.exit(input.saveCursor(sequence).pipe(Effect.provide(services)));
      if (Exit.isSuccess(saved)) savedCursor = sequence;
    }
  });
  const waitForWork = Effect.gen(function* () {
    // Take every wake token at once, so a burst of events wakes the loop once.
    const dueAts = [...pending.values()].map((entry) => entry.dueAt);
    if (dueAts.length === 0) return yield* Queue.takeAll(wake);
    const delay = Math.max(0, Math.min(...dueAts) - (yield* Clock.currentTimeMillis));
    yield* Queue.takeAll(wake).pipe(
      Effect.timeoutOrElse({ duration: delay, orElse: () => Effect.void }),
    );
  });

  yield* supervise.pipe(Effect.provide(services), Effect.forkScoped);
  yield* Effect.andThen(refreshDue, waitForWork).pipe(Effect.forever, Effect.forkScoped);
  /** Queues a thread whose lines were never derived; a client is about to read it. */
  const ensure = (threadId: ThreadId) =>
    input.computed(threadId).pipe(
      Effect.flatMap((known) => (known ? Effect.void : markDirty(threadId))),
      Effect.provide(services),
      Effect.catchCause((cause) =>
        Effect.logWarning("Promachos failure lines could not check a thread", { threadId, cause }),
      ),
    );
  return { ensure };
});

/** Fork (promachos-mode): asks for a thread's red lines when none were ever computed for it. */
export class PromachosFailureLines extends Context.Service<
  PromachosFailureLines,
  { readonly ensure: (threadId: ThreadId) => Effect.Effect<void> }
>()("t3/promachos/failureLines/PromachosFailureLines") {}

const CURSOR = "promachos-failure-lines";

/** The follower's inputs over the server's store. */
export const storeInputs = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const eventSink = yield* EventSinkV2;
  return {
    loadCursor: sql<{ readonly last_sequence: number }>`
      SELECT last_sequence FROM orchestration_v2_projection_metadata
      WHERE projection_name = ${CURSOR}
    `.pipe(Effect.map((rows) => rows[0]?.last_sequence ?? null)),
    saveCursor: Effect.fnUntraced(function* (sequence: number) {
      const now = DateTime.formatIso(yield* DateTime.now);
      yield* sql`
        INSERT INTO orchestration_v2_projection_metadata
          (projection_name, schema_version, last_sequence, updated_at)
        VALUES (${CURSOR}, 1, ${sequence}, ${now})
        ON CONFLICT(projection_name) DO UPDATE SET
          last_sequence = excluded.last_sequence, updated_at = excluded.updated_at
      `;
    }),
    latestSequence: eventSink.latestSequence(),
    // Every fork inheriting the thread's rows, along the indexed fork-source link (see
    // forkFailureLinesSchema.ts). Deleted forks in between still pass rows on, so the walk goes
    // through them; only live forks are refreshed.
    forksOf: Effect.fnUntraced(function* (threadId: ThreadId) {
      const rows = yield* sql<{ readonly thread_id: ThreadId }>`
        WITH RECURSIVE descendants(thread_id, deleted_at) AS (
          SELECT thread_id, deleted_at FROM orchestration_v2_projection_threads
          WHERE CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.forkedFrom.threadId') END = ${threadId}
            AND json_extract(payload_json, '$.forkedFrom.type') = 'run'
            AND json_extract(payload_json, '$.lineage.sideChat') IS NOT 1
          UNION
          SELECT fork.thread_id, fork.deleted_at
          FROM descendants
          JOIN orchestration_v2_projection_threads AS fork
            ON CASE WHEN json_valid(fork.payload_json) THEN json_extract(fork.payload_json, '$.forkedFrom.threadId') END = descendants.thread_id
          WHERE json_extract(fork.payload_json, '$.forkedFrom.type') = 'run'
            AND json_extract(fork.payload_json, '$.lineage.sideChat') IS NOT 1
        )
        SELECT thread_id FROM descendants WHERE deleted_at IS NULL
      `;
      return rows.map((row) => row.thread_id);
    }),
    computed: (threadId: ThreadId) =>
      sql<{ readonly known: number }>`
        SELECT json_type(payload_json, '$.promachosFailureLines') IS NOT NULL AS known
        FROM orchestration_v2_projection_threads WHERE thread_id = ${threadId}
      `.pipe(Effect.map((rows) => rows[0] === undefined || rows[0].known === 1)),
    events: (afterSequence: number) => eventSink.stream({ afterSequence }),
  };
});

export const layer = Layer.effect(
  PromachosFailureLines,
  Effect.gen(function* () {
    const follower = yield* followPromachosFailureLines<
      SqlError.SqlError | EventSinkV2Error,
      never
    >(yield* storeInputs);
    return PromachosFailureLines.of({ ensure: follower.ensure });
  }),
);

/** Fork (promachos-mode): a thread a client reads gets its red lines if it never had them. */
export const ensureForReader = (threadId: ThreadId) =>
  Effect.serviceOption(PromachosFailureLines).pipe(
    Effect.flatMap((service) =>
      service._tag === "Some" ? service.value.ensure(threadId) : Effect.void,
    ),
  );
