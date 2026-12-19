import type { RunAttemptId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import type { IdAllocatorV2 } from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import { ProviderUpdateWaitEnded } from "../provider/ProviderInstallationGate.ts";
import type { EventSinkV2Shape } from "./EventSink.ts";

export function makeTurnInstallationWait(
  run: OrchestrationV2Run,
  attemptId: RunAttemptId,
  eventSink: EventSinkV2Shape,
  idAllocator: IdAllocatorV2["Service"],
) {
  const { threadId, id: runId } = run;
  return Effect.fn("turnInstallationWait")(function* (
    permit: Effect.Effect<void, ProviderUpdateWaitEnded>,
  ) {
    const publish = Effect.fn("turnInstallationWait.publish")(function* (waiting: boolean) {
      const written = yield* eventSink.writeIfRunCurrent({
        threadId,
        runId,
        activeAttemptId: attemptId,
        expectedStatus: run.status,
        unlessInterruptRequested: {
          requestId: idAllocator.derive.runSignalTurnItem({
            runId,
            signal: "interrupt-request",
          }),
          resultId: idAllocator.derive.runSignalTurnItem({
            runId,
            signal: "interrupt-result",
          }),
        },
        events: [
          {
            id: yield* idAllocator.allocate.event({ threadId }),
            type: "run.updated",
            threadId,
            runId,
            ...(run.rootNodeId === null ? {} : { nodeId: run.rootNodeId }),
            providerInstanceId: run.providerInstanceId,
            occurredAt: yield* DateTime.now,
            payload: {
              ...run,
              waitingForProviderUpdate: waiting ? attemptId : undefined,
            },
          },
        ],
      });
      if (!written.committed) return yield* new ProviderUpdateWaitEnded({ reason: "stopped" });
      return written.storedEvents[0]!.sequence;
    });
    const afterSequence = yield* publish(true);
    const stopped = eventSink.stream({ threadId, afterSequence }).pipe(
      Stream.filter(
        ({ event }) =>
          event.type === "thread.archived" ||
          event.type === "thread.deleted" ||
          (event.runId === runId &&
            ((event.type === "run.updated" &&
              (event.payload.status !== run.status ||
                event.payload.activeAttemptId !== attemptId)) ||
              (event.type === "turn-item.updated" &&
                event.payload.type === "run_interrupt_request"))),
      ),
      Stream.runHead,
      Effect.andThen(Effect.fail(new ProviderUpdateWaitEnded({ reason: "stopped" }))),
    );
    yield* Effect.raceFirst(permit, stopped);
    yield* publish(false);
  });
}
