import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2StoredEvent,
  type ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { promachosFailureLines } from "@t3tools/shared/promachosFailures";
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
    case "turn-item.updated":
      return (
        ["command_execution", "dynamic_tool", "assistant_message", "subagent"].includes(
          event.payload.type,
        ) && !isOrchestrationV2WorkActive(event.payload.status)
      );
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

/** The thread a fork inherits rows from, if it does. */
function inheritedSource(event: OrchestrationV2DomainEvent): ThreadId | null {
  if (event.type !== "thread.created") return null;
  const { forkedFrom, lineage } = event.payload;
  return forkedFrom?.type === "run" && lineage.sideChat !== true ? forkedFrom.threadId : null;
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
  /** Every fork that inherits rows, with the thread it inherits them from. */
  readonly forks: Effect.Effect<
    ReadonlyArray<{ readonly threadId: ThreadId; readonly sourceThreadId: ThreadId }>,
    E,
    R
  >;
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
  const pending = new Map<ThreadId, { readonly attempt: number; readonly dueAt: number }>();
  const forksOf = new Map<ThreadId, Set<ThreadId>>();
  const wake = yield* Queue.unbounded<void>();
  let cursor: number | null = null;
  let savedCursor: number | null = null;

  // A fresh event never brings a thread's retry forward past its backoff.
  const markDirty = Effect.fnUntraced(function* (threadId: ThreadId) {
    const now = yield* Clock.currentTimeMillis;
    const existing = pending.get(threadId);
    pending.set(threadId, {
      attempt: existing?.attempt ?? 0,
      dueAt: Math.max(existing?.dueAt ?? now, now),
    });
    yield* Queue.offer(wake, undefined);
  });
  const markWithForks = Effect.fnUntraced(function* (threadId: ThreadId) {
    const seen = new Set<ThreadId>();
    const queue = [threadId];
    while (queue.length > 0) {
      const next = queue.pop()!;
      if (seen.has(next)) continue;
      seen.add(next);
      yield* markDirty(next);
      queue.push(...(forksOf.get(next) ?? []));
    }
  });
  const addFork = (threadId: ThreadId, sourceThreadId: ThreadId) => {
    const forks = forksOf.get(sourceThreadId) ?? new Set<ThreadId>();
    forks.add(threadId);
    forksOf.set(sourceThreadId, forks);
  };

  const followOnce = Effect.gen(function* () {
    forksOf.clear();
    for (const fork of yield* input.forks) addFork(fork.threadId, fork.sourceThreadId);
    if (cursor === null) cursor = yield* input.loadCursor;
    // With no cursor yet, start from now: older threads get their lines when first opened.
    if (cursor === null) cursor = yield* input.latestSequence;
    yield* Stream.runForEach(input.events(cursor), (stored) =>
      Effect.gen(function* () {
        const source = inheritedSource(stored.event);
        if (source !== null) addFork(stored.event.threadId, source);
        if (changesFailureLines(stored.event)) yield* markWithForks(stored.event.threadId);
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
      const exit = yield* Effect.exit(
        refreshPromachosFailureLines(threadId).pipe(Effect.provide(services)),
      );
      if (Exit.isSuccess(exit)) {
        if (input.refreshed !== undefined) yield* Queue.offer(input.refreshed, threadId);
        continue;
      }
      yield* Effect.logWarning("Promachos failure lines refresh failed; retrying", {
        threadId,
        cause: exit.cause,
      });
      const again = pending.get(threadId);
      pending.set(threadId, {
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
  return { ensure: markWithForks };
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
    forks: sql<{ readonly thread_id: ThreadId; readonly source_thread_id: ThreadId }>`
      SELECT thread_id, json_extract(payload_json, '$.forkedFrom.threadId') AS source_thread_id
      FROM orchestration_v2_projection_threads
      WHERE deleted_at IS NULL
        AND json_extract(payload_json, '$.forkedFrom.type') = 'run'
        AND json_extract(payload_json, '$.lineage.sideChat') IS NOT 1
    `.pipe(
      Effect.map((rows) =>
        rows.map((row) => ({ threadId: row.thread_id, sourceThreadId: row.source_thread_id })),
      ),
    ),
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
