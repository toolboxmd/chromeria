import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { DeviceHostId, DeviceServiceState } from "@t3tools/contracts/device";
import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import {
  backgroundWorkHoldsCompletion,
  turnItemUpdateCanEndBackgroundWork,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Scope from "effect/Scope";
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

// Bounded quiet-host retries cover transient Wi-Fi adb timeouts and serve-emu cold startup completion.
const QUIET_HOST_RETRY_DELAYS = [
  Duration.seconds(5),
  Duration.seconds(15),
  Duration.seconds(30),
  Duration.seconds(60),
  Duration.seconds(60),
  Duration.seconds(60),
] as const;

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

const readyAndroidThreadsForHost = (
  state: DeviceServiceState,
  hostId?: DeviceHostId,
): ReadonlySet<ThreadId> => {
  const threads = new Set<ThreadId>();
  for (const session of state.sessions) {
    if (session.platform !== "android") continue;
    if (hostId !== undefined && session.hostId !== hostId) continue;
    const hostStatus = state.hostStatuses[session.hostId]?.status;
    if (hostStatus !== undefined && hostStatus !== "ready") continue;
    threads.add(session.threadId);
  }
  return threads;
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

  const processReadyHosts = Effect.fnUntraced(function* (
    state: DeviceServiceState,
    runForThread: (threadId: ThreadId, effect: Effect.Effect<void>) => Effect.Effect<void>,
    onHostProcessed?: (hostId: DeviceHostId) => Effect.Effect<void>,
  ) {
    for (const host of state.hosts) {
      const hostStatus = state.hostStatuses[host.id]?.status;
      if (hostStatus !== undefined && hostStatus !== "ready") continue;
      for (const threadId of readyAndroidThreadsForHost(state, host.id)) {
        yield* runForThread(
          threadId,
          retireIdleThread(threadId).pipe(
            Effect.andThen(onHostProcessed === undefined ? Effect.void : onHostProcessed(host.id)),
          ),
        );
      }
      if (onHostProcessed !== undefined) yield* onHostProcessed(host.id);
    }
  });

  // Retries idle Android session cleanup when a disconnected SSH host transitions back to ready.
  const handleDeviceState: DeviceMirrorLifecycleReactor["Service"]["handleDeviceState"] =
    Effect.fnUntraced(function* (state) {
      yield* processReadyHosts(state, (_threadId, effect) => effect);
    });

  const start: DeviceMirrorLifecycleReactor["Service"]["start"] = Effect.fn(
    "DeviceMirrorLifecycleReactor.start",
  )(function* () {
    const scope = yield* Scope.Scope;
    const threadLock = yield* KeyedLock.make<ThreadId>();
    const threadFibers = yield* FiberSet.make<void, never>();
    const runForThreadAsync = (threadId: ThreadId, effect: Effect.Effect<void>) =>
      FiberSet.run(threadFibers, threadLock.withLock(threadId, effect), {
        startImmediately: true,
      }).pipe(Effect.asVoid);
    const runForThreadSync = (threadId: ThreadId, effect: Effect.Effect<void>) =>
      threadLock.withLock(threadId, effect);
    const deviceStates = yield* devices.subscribe;
    const hostRetryEpoch = new Map<DeviceHostId, number>();

    const scheduleHostRetry = Effect.fnUntraced(function* (hostId: DeviceHostId) {
      if (!(yield* devices.hasPendingAndroidMirrorCleanup(hostId))) return;
      const pending = hostRetryEpoch.get(hostId);
      hostRetryEpoch.set(hostId, (pending ?? 0) + 1);
      if (pending !== undefined) return;
      yield* forkParked(
        Effect.gen(function* () {
          let epoch = hostRetryEpoch.get(hostId) ?? 0;
          while (true) {
            for (const delay of QUIET_HOST_RETRY_DELAYS) {
              yield* Effect.sleep(delay);
              if (!(yield* devices.hasPendingAndroidMirrorCleanup(hostId))) return;
              const current = yield* devices.state;
              if (!current.hosts.some((host) => host.id === hostId)) return;
              const hostStatus = current.hostStatuses[hostId]?.status;
              if (hostStatus !== undefined && hostStatus !== "ready") return;
              for (const threadId of readyAndroidThreadsForHost(current, hostId)) {
                yield* runForThreadSync(threadId, retireIdleThread(threadId));
              }
              yield* devices.retryPendingAndroidMirrors(hostId).pipe(
                Effect.catchCause((cause) =>
                  Effect.logWarning("retrying pending Android mirror cleanup failed", {
                    hostId,
                    cause,
                  }),
                ),
              );
              if (!(yield* devices.hasPendingAndroidMirrorCleanup(hostId))) return;
            }
            const latestEpoch = hostRetryEpoch.get(hostId) ?? 0;
            if (latestEpoch === epoch) return;
            epoch = latestEpoch;
          }
        }).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("scheduled Android mirror cleanup retry failed", {
              hostId,
              cause,
            }),
          ),
          Effect.ensuring(
            Effect.sync(() => {
              hostRetryEpoch.delete(hostId);
            }),
          ),
        ),
      ).pipe(Effect.provideService(Scope.Scope, scope));
    });

    yield* forkParked(
      Stream.runForEach(engine.streamDomainEvents, (event) => {
        const threadId = targetThreadForEvent(event);
        return threadId === null
          ? Effect.void
          : runForThreadAsync(
              threadId,
              handle(event).pipe(
                Effect.andThen(devices.sessionsForThread(threadId)),
                Effect.flatMap((sessions) =>
                  Effect.forEach(
                    new Set(
                      sessions
                        .filter((session) => session.platform === "android")
                        .map((session) => session.hostId),
                    ),
                    scheduleHostRetry,
                    { discard: true },
                  ),
                ),
              ),
            );
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("device mirror lifecycle event stream failed", { cause }),
        ),
      ),
    );
    yield* forkParked(
      Effect.forever(
        PubSub.take(deviceStates).pipe(
          Effect.flatMap((state) => processReadyHosts(state, runForThreadAsync, scheduleHostRetry)),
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
