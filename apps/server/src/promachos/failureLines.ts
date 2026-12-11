import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2DomainEvent,
  type ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { promachosFailureLines } from "@t3tools/shared/promachosFailures";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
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

function sameLines(left: unknown, right: unknown): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

/**
 * Fork (promachos-mode): derives a Promachos thread's red lines from its whole projection and
 * records them when they changed. Clients render these lines and never derive them from the
 * history they happened to load.
 */
export const refreshPromachosFailureLines = Effect.fn("PromachosFailureLines.refresh")(function* (
  threadId: ThreadId,
) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const thread = yield* projections.getThread(threadId);
  if (thread.prismRole !== "promachos" || thread.deletedAt !== null) return;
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

/** Refreshes each thread whose events can change its red lines, a thread at a time, in order. */
export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const services = yield* Effect.context<
      ProjectionStore.ProjectionStoreV2 | EventSinkV2 | IdAllocator.IdAllocatorV2
    >();
    const pending = yield* Queue.unbounded<ThreadId>();
    // Events that landed before this subscription started would otherwise go unseen.
    const sql = yield* SqlClient.SqlClient;
    const promachosThreads = yield* sql<{ readonly thread_id: ThreadId }>`
      SELECT thread_id FROM orchestration_v2_projection_threads
      WHERE json_extract(payload_json, '$.prismRole') = 'promachos' AND deleted_at IS NULL
    `.pipe(Effect.orElseSucceed(() => []));
    yield* Queue.offerAll(
      pending,
      promachosThreads.map((row) => row.thread_id),
    );
    yield* Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
      changesFailureLines(event) ? Queue.offer(pending, event.threadId) : Effect.void,
    ).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("Promachos failure lines stopped following events", { cause }),
      ),
      Effect.forkScoped,
    );
    yield* Effect.gen(function* () {
      for (const threadId of new Set(yield* Queue.takeAll(pending))) {
        yield* refreshPromachosFailureLines(threadId).pipe(
          Effect.provide(services),
          Effect.catchCause((cause) =>
            Effect.logWarning("Promachos failure lines refresh failed", { threadId, cause }),
          ),
        );
      }
    }).pipe(Effect.forever, Effect.forkScoped);
  }),
);
