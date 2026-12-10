import {
  isOrchestrationV2WorkActive,
  type DeviceServiceState,
  type OrchestrationV2DomainEvent,
  type ThreadId,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import {
  backgroundWorkHoldsCompletion,
  turnItemUpdateCanEndBackgroundWork,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { forkParked } from "../serverActivation.ts";
import * as DeviceService from "./DeviceService.ts";

const TERMINAL_RUN_STATUSES = new Set([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
  "rolled_back",
]);

export class DeviceMirrorLifecycleReactor extends Context.Service<
  DeviceMirrorLifecycleReactor,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    readonly handle: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
    readonly handleDeviceState: (state: DeviceServiceState) => Effect.Effect<void>;
  }
>()("t3/device/DeviceMirrorLifecycleReactor") {}

const targetThreadForEvent = (event: OrchestrationV2DomainEvent): ThreadId | null => {
  switch (event.type) {
    case "run.updated":
      return TERMINAL_RUN_STATUSES.has(event.payload.status) ? event.threadId : null;
    case "run.background-work-cancelled":
    case "provider-session.detached":
    case "thread.archived":
    case "thread.deleted":
    case "thread.settled":
      return event.threadId;
    case "subagent.updated":
      return isOrchestrationV2WorkActive(event.payload.status) ? null : event.payload.threadId;
    case "provider-thread.updated":
      return backgroundWorkHoldsCompletion(event.payload.pendingBackgroundTasks ?? [])
        ? null
        : event.threadId;
    case "turn-item.updated":
      return turnItemUpdateCanEndBackgroundWork(event.payload) ? event.threadId : null;
    case "provider-session.updated":
      return event.payload.status !== "starting" && event.payload.status !== "running"
        ? event.threadId
        : null;
    default:
      return null;
  }
};

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const devices = yield* DeviceService.DeviceService;

  const isThreadIdle = (threadId: ThreadId) =>
    projections.getThreadShell(threadId).pipe(
      Effect.option,
      Effect.map((shell) => {
        if (Option.isNone(shell)) return false;
        const thread = shell.value;
        if (thread === null || thread.archivedAt !== null) return true;
        return (
          thread.activeRunId === null &&
          thread.activityRunStatus === null &&
          thread.status !== "queued" &&
          !backgroundWorkHoldsCompletion(thread.pendingBackgroundTasks ?? [])
        );
      }),
    );

  const retireIdleThread = Effect.fnUntraced(
    function* (threadId: ThreadId) {
      const result = yield* devices.closeIdleAgentSessions(threadId, isThreadIdle(threadId));
      if (result.closedSessions.length > 0 || result.stoppedMirrors.length > 0) {
        yield* Effect.logInfo("Retired idle agent device sessions after run/thread ended", {
          threadId,
          closedSessions: result.closedSessions.length,
          stoppedMirrors: result.stoppedMirrors.length,
        });
      }
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("retiring idle agent device sessions failed", {
            threadId,
            cause,
          }),
        ),
      ),
  );

  // Runs for every domain event; returns before any DB lookup unless the thread holds agent sessions.
  const handle: DeviceMirrorLifecycleReactor["Service"]["handle"] = Effect.fnUntraced(
    function* (event) {
      const threadId = targetThreadForEvent(event);
      if (threadId === null) return;
      yield* retireIdleThread(threadId);
    },
  );

  // Retries cleanup for idle threads whose Android session remained pending during an SSH
  // disconnect or transient inspection failure, plus any explicit-close mirrors awaiting retry.
  const processReadyHosts = Effect.fnUntraced(function* (
    state: DeviceServiceState,
    runForThread: (threadId: ThreadId, effect: Effect.Effect<void>) => Effect.Effect<void>,
  ) {
    const candidateThreads = new Set<ThreadId>();
    const readyHosts = new Set<DeviceServiceState["hosts"][number]["id"]>();
    for (const host of state.hosts) {
      const hostStatus = state.hostStatuses[host.id]?.status;
      if (hostStatus === undefined || hostStatus === "ready") {
        readyHosts.add(host.id);
      }
    }
    for (const session of state.sessions) {
      if (session.platform !== "android") continue;
      const hostStatus = state.hostStatuses[session.hostId]?.status;
      if (hostStatus !== undefined && hostStatus !== "ready") continue;
      candidateThreads.add(session.threadId);
    }
    for (const threadId of candidateThreads) {
      yield* runForThread(threadId, retireIdleThread(threadId));
    }
    for (const hostId of readyHosts) {
      yield* devices.retryPendingAndroidMirrors(hostId).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("retrying pending Android mirror cleanup failed", {
            hostId,
            cause,
          }),
        ),
      );
    }
  });

  const handleDeviceState: DeviceMirrorLifecycleReactor["Service"]["handleDeviceState"] =
    Effect.fnUntraced(function* (state) {
      yield* processReadyHosts(state, (_threadId, effect) => effect);
    });

  const start: DeviceMirrorLifecycleReactor["Service"]["start"] = Effect.fn(
    "DeviceMirrorLifecycleReactor.start",
  )(function* () {
    const threadReactions = yield* KeyedLock.makeRunner<ThreadId>();
    const deviceStates = yield* devices.subscribe;
    yield* forkParked(
      Stream.runForEach(engine.streamDomainEvents, (event) => {
        const threadId = targetThreadForEvent(event);
        return threadId === null ? Effect.void : threadReactions.run(threadId, handle(event));
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("device mirror lifecycle event stream failed", { cause }),
        ),
      ),
    );
    yield* forkParked(
      Effect.forever(
        PubSub.take(deviceStates).pipe(
          Effect.flatMap((state) =>
            processReadyHosts(state, (threadId, effect) => threadReactions.run(threadId, effect)),
          ),
        ),
      ).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("device mirror lifecycle state subscription failed", { cause }),
        ),
      ),
    );
  });

  return DeviceMirrorLifecycleReactor.of({ start, handle, handleDeviceState });
});

export const layer = Layer.effect(DeviceMirrorLifecycleReactor, make);
