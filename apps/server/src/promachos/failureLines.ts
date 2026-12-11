import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2DomainEvent,
  type ScopedProjectRef,
  type ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { promachosFailureLines } from "@t3tools/shared/promachosFailures";
import { isInPromachosHome } from "@t3tools/shared/promachosHome";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";

import { ServerEnvironment } from "../environment/ServerEnvironment.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ServerSettings from "../serverSettings.ts";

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

function sameLines(left: unknown, right: unknown): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

/** Where the Promachos home is, as this server names it. */
interface PromachosHome {
  readonly environmentId: ScopedProjectRef["environmentId"];
  readonly homeRefs: ReadonlyArray<ScopedProjectRef>;
}

/**
 * Fork (promachos-mode): derives a thread's red lines from its whole projection, when the thread
 * shows as a Promachos chat, and records them when they changed. Clients render these lines and
 * never derive them from the history they happened to load.
 */
export const refreshPromachosFailureLines = Effect.fn("PromachosFailureLines.refresh")(function* (
  threadId: ThreadId,
  home: PromachosHome,
) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const thread = yield* projections.getThread(threadId);
  if (
    thread.deletedAt !== null ||
    !isInPromachosHome(
      { environmentId: home.environmentId, projectId: thread.projectId },
      home.homeRefs,
    )
  ) {
    return;
  }
  const projection = yield* projections.getThreadProjection(threadId);
  const lines = promachosFailureLines(projection);
  if (sameLines(lines, projection.thread.promachosFailureLines ?? [])) return;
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
 * Fork (promachos-mode): keeps the red lines of every Promachos chat current. Startup refreshes
 * the home's threads, then each thread an event can change, a thread at a time. A refresh that
 * fails stays pending and retries with backoff until it succeeds.
 */
export const followPromachosFailureLines = Effect.fnUntraced(function* <E, R, HomeError>(input: {
  /** Events after the sequence read before `initial`, so no write between them is missed. */
  readonly events: Stream.Stream<OrchestrationV2DomainEvent, E, R>;
  readonly initial: ReadonlyArray<ThreadId>;
  readonly home: Effect.Effect<PromachosHome, HomeError>;
  /** Hears each thread once its lines are current, and each refresh that will retry. */
  readonly refreshed?: Queue.Queue<ThreadId>;
  readonly retrying?: Queue.Queue<ThreadId>;
}) {
  const services = yield* Effect.context<
    ProjectionStore.ProjectionStoreV2 | EventSinkV2 | IdAllocator.IdAllocatorV2
  >();
  const pending = new Map<ThreadId, { readonly attempt: number; readonly dueAt: number }>();
  const wake = yield* Queue.unbounded<void>();
  const markDirty = Effect.fnUntraced(function* (threadId: ThreadId) {
    const now = yield* Clock.currentTimeMillis;
    pending.set(threadId, { attempt: pending.get(threadId)?.attempt ?? 0, dueAt: now });
    yield* Queue.offer(wake, undefined);
  });
  const refreshDue = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    for (const [threadId, entry] of Array.from(pending)) {
      if (entry.dueAt > now) continue;
      pending.delete(threadId);
      const exit = yield* Effect.exit(
        input.home.pipe(
          Effect.flatMap((home) => refreshPromachosFailureLines(threadId, home)),
          Effect.provide(services),
        ),
      );
      if (Exit.isSuccess(exit)) {
        if (input.refreshed !== undefined) yield* Queue.offer(input.refreshed, threadId);
        continue;
      }
      yield* Effect.logWarning("Promachos failure lines refresh failed; retrying", {
        threadId,
        cause: exit.cause,
      });
      pending.set(threadId, {
        attempt: entry.attempt + 1,
        dueAt: (yield* Clock.currentTimeMillis) + backoffMillis(entry.attempt),
      });
      if (input.retrying !== undefined) yield* Queue.offer(input.retrying, threadId);
    }
  });
  const waitForWork = Effect.gen(function* () {
    const dueAts = [...pending.values()].map((entry) => entry.dueAt);
    if (dueAts.length === 0) return yield* Queue.take(wake);
    const delay = Math.max(0, Math.min(...dueAts) - (yield* Clock.currentTimeMillis));
    yield* Queue.take(wake).pipe(
      Effect.timeoutOrElse({ duration: delay, orElse: () => Effect.void }),
    );
  });
  for (const threadId of input.initial) yield* markDirty(threadId);
  yield* Stream.runForEach(input.events, (event) =>
    changesFailureLines(event) ? markDirty(event.threadId) : Effect.void,
  ).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("Promachos failure lines stopped following events", { cause }),
    ),
    Effect.forkScoped,
  );
  yield* Effect.andThen(refreshDue, waitForWork).pipe(Effect.forever, Effect.forkScoped);
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const settings = yield* ServerSettings.ServerSettingsService;
    const environment = yield* ServerEnvironment;
    const sql = yield* SqlClient.SqlClient;
    const home = Effect.gen(function* () {
      const environmentId = yield* environment.getEnvironmentId;
      const { promachosHome } = yield* settings.getSettings;
      return {
        environmentId,
        homeRefs: promachosHome === null ? [] : [{ environmentId, projectId: promachosHome }],
      };
    });
    // Read the sequence before the scan, then follow events after it: a write between the two
    // is both scanned or replayed, never neither.
    const afterSequence = yield* (yield* EventSinkV2).latestSequence();
    const { homeRefs } = yield* home;
    const initial =
      homeRefs.length === 0
        ? []
        : yield* sql<{ readonly thread_id: ThreadId }>`
            SELECT thread_id FROM orchestration_v2_projection_threads
            WHERE project_id = ${homeRefs[0]!.projectId} AND deleted_at IS NULL
          `.pipe(Effect.map((rows) => rows.map((row) => row.thread_id)));
    yield* followPromachosFailureLines({
      events: orchestrator.streamDomainEventsFrom(afterSequence),
      initial,
      home,
    });
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("Promachos failure lines did not start", { cause }),
    ),
  ),
);
