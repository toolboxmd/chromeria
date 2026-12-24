import { describe, expect, it } from "@effect/vitest";
import { EventId, NodeId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  DeviceHostId,
  DeviceId,
  LOCAL_DEVICE_HOST_ID,
  type DeviceSummary,
} from "@t3tools/contracts/device";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as DeviceHost from "./DeviceHost.ts";
import * as DeviceMirrorLifecycleReactor from "./DeviceMirrorLifecycleReactor.ts";
import * as DeviceService from "./DeviceService.ts";

const TV_SERIAL = DeviceId.make("192.168.1.50:5555");
const NOW = DateTime.makeUnsafe("2026-12-10T01:00:00.000Z");

const makeRunEndedEvent = (
  threadId: ThreadId,
  status: "completed" | "failed" | "cancelled" | "interrupted",
): OrchestrationV2DomainEvent =>
  ({
    id: EventId.make(`event:run:${threadId}:${status}`),
    type: "run.updated",
    threadId,
    runId: RunId.make(`run:${threadId}`),
    occurredAt: NOW,
    payload: {
      id: RunId.make(`run:${threadId}`),
      threadId,
      status,
      completedAt: NOW,
    },
  }) as unknown as OrchestrationV2DomainEvent;

const makeSubagentCompletedEvent = (parentThreadId: ThreadId): OrchestrationV2DomainEvent =>
  ({
    id: EventId.make(`event:subagent:${parentThreadId}`),
    type: "subagent.updated",
    threadId: parentThreadId,
    occurredAt: NOW,
    payload: {
      id: "subagent-1",
      threadId: parentThreadId,
      runId: RunId.make(`run:${parentThreadId}`),
      nodeId: NodeId.make("node-1"),
      status: "completed",
    },
  }) as unknown as OrchestrationV2DomainEvent;

const makeProviderThreadUpdatedEvent = (threadId: ThreadId): OrchestrationV2DomainEvent =>
  ({
    id: EventId.make(`event:provider-thread:${threadId}`),
    type: "provider-thread.updated",
    threadId,
    occurredAt: NOW,
    payload: {
      threadId,
      pendingBackgroundTasks: [],
    },
  }) as unknown as OrchestrationV2DomainEvent;

const makeTerminalTurnItemEvent = (threadId: ThreadId): OrchestrationV2DomainEvent =>
  ({
    id: EventId.make(`event:turn-item:${threadId}`),
    type: "turn-item.updated",
    threadId,
    occurredAt: NOW,
    payload: {
      id: "item-1",
      threadId,
      type: "command_execution",
      status: "completed",
      input: "sleep 1",
    },
  }) as unknown as OrchestrationV2DomainEvent;

const makeHarness = Effect.fn("makeHarness")(function* (
  shells: Map<ThreadId, OrchestrationV2ThreadShell | null>,
  options?: {
    readonly hostId?: DeviceHostId;
    readonly hostKind?: "local" | "ssh";
    readonly isConnected?: () => boolean;
    readonly failDeviceInspection?: () => boolean;
    readonly onDeviceInspection?: () => void;
    readonly events?: Stream.Stream<OrchestrationV2DomainEvent>;
    readonly onScreenshot?: Effect.Effect<Uint8Array>;
    readonly onBoot?: () => Effect.Effect<string>;
    readonly devicesList?: () => ReadonlyArray<Omit<DeviceSummary, "hostId">>;
    readonly initialHostProcesses?: ReadonlyArray<readonly [number, string]>;
    readonly initialDeviceProcesses?: ReadonlyArray<readonly [number, string]>;
  },
) {
  const hostId = options?.hostId ?? LOCAL_DEVICE_HOST_ID;
  const hostKind = options?.hostKind ?? "local";
  const hostProcesses = new Map<number, string>(
    options?.initialHostProcesses ?? [
      [
        7101,
        `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60`,
      ],
    ],
  );
  const deviceProcesses = new Map<number, string>(
    options?.initialDeviceProcesses ?? [
      [
        9101,
        "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60",
      ],
    ],
  );
  const releasedSessions: Array<{ session: string; deviceId: string }> = [];

  const tv: Omit<DeviceSummary, "hostId"> = {
    id: TV_SERIAL,
    name: "TCL Smart TV Pro",
    platform: "android",
    version: "Android 14",
    booted: true,
    physical: true,
  };

  const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
    Effect.sync(() => {
      if ((command === process.execPath || command === "node") && args[0] === "-e") {
        return { code: 0, stdout: " V..... libx264 H.264", stderr: "" };
      }
      if (command === "ps") {
        const lines = [...hostProcesses.entries()].map(
          ([pid, cmd]) => `${String(pid).padStart(5)} ${cmd}`,
        );
        return { code: 0, stdout: lines.join("\n"), stderr: "" };
      }
      if (command === "kill") {
        for (const pid of args.filter((arg) => /^\d+$/.test(arg)).map(Number)) {
          hostProcesses.delete(pid);
        }
        return { code: 0, stdout: "", stderr: "" };
      }
      if (command === "adb" && args[0] === "-s" && args[2] === "shell") {
        if (options?.failDeviceInspection?.() === true) {
          options?.onDeviceInspection?.();
          return { code: 124, stdout: "", stderr: "adb shell timed out" };
        }
        if (args[3] === "kill") {
          for (const pid of args
            .slice(4)
            .filter((arg) => /^\d+$/.test(arg))
            .map(Number)) {
            deviceProcesses.delete(pid);
          }
          return { code: 0, stdout: "", stderr: "" };
        }
        if (args[3] === "rm") return { code: 0, stdout: "", stderr: "" };
        const lines = [...deviceProcesses.entries()].map(([pid, cmd]) => `${pid} ${cmd}`);
        return { code: 0, stdout: lines.join("\n"), stderr: "" };
      }
      return { code: 0, stdout: "", stderr: "" };
    });

  const ready: DeviceHost.DeviceHostReady = {
    nodePath: process.execPath,
    hub: { origin: "http://hub.test" },
    releaseAgentSession: (session, deviceId) =>
      Effect.sync(() => {
        releasedSessions.push({ session, deviceId });
      }),
    devices: {
      list: Effect.sync(() => ({
        devices: options?.devicesList ? options.devicesList() : [tv],
        detail: undefined,
      })),
      boot: (device) => (options?.onBoot ? options.onBoot() : Effect.succeed(device.id)),
      attach: () => Effect.void,
      shutdown: () => Effect.void,
      screenshot: () => options?.onScreenshot ?? Effect.succeed(new Uint8Array()),
    },
    run,
    helpers: { serveSimAxSettings: null, serveSimCli: null },
  };

  const host: DeviceHost.DeviceHost["Service"] = {
    id: hostId,
    label: hostKind === "ssh" ? "Remote SSH" : "This machine",
    summary: Effect.succeed({
      id: hostId,
      kind: hostKind,
      label: hostKind === "ssh" ? "Remote SSH" : "This machine",
      platforms: [{ platform: "android", available: true }],
      hubInstalled: true,
      agentDeviceInstalled: true,
    }),
    platformAvailability: () => Effect.succeed({ platform: "android", available: true }),
    ensureReady: () => Effect.succeed(ready),
    ensureAgentReady: () => Effect.succeed({ ...ready, agentDevice: null }),
    current: Effect.sync(() => (options?.isConnected?.() === false ? null : ready)),
    stopAgent: Effect.void,
    stop: Effect.void,
  };

  const settingsLayer = ServerSettings.layerTest({
    enableDeviceSupport: true,
    enableAgentDeviceAccess: true,
  });

  const devices = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
    Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
  );

  const reactor = yield* DeviceMirrorLifecycleReactor.DeviceMirrorLifecycleReactor.pipe(
    Effect.provide(
      DeviceMirrorLifecycleReactor.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.succeed(DeviceService.DeviceService, devices),
            Layer.mock(Orchestrator.OrchestratorV2)({
              streamDomainEvents: options?.events ?? Stream.empty,
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getThreadShell: (id) => Effect.succeed(shells.get(id) ?? null),
            }),
          ),
        ),
      ),
    ),
  );

  return { devices, reactor, hostProcesses, deviceProcesses, releasedSessions };
});

const idleShell = (
  threadId: ThreadId,
  overrides: Partial<OrchestrationV2ThreadShell> = {},
): OrchestrationV2ThreadShell => ({
  ...McpToolAccessTestkit.liveThreadShell(threadId),
  activeRunId: null,
  activityRunStatus: null,
  status: "completed",
  pendingBackgroundTasks: [],
  ...overrides,
});

describe("DeviceMirrorLifecycleReactor (Issue #1231)", () => {
  it.effect(
    "closes an agent-opened device session and stops its scrcpy mirror when the opening run finishes",
    () =>
      Effect.gen(function* () {
        const threadA = ThreadId.make("thread-velvet-worker");
        const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
          [threadA, idleShell(threadA)],
        ]);
        const { devices, reactor, hostProcesses, deviceProcesses, releasedSessions } =
          yield* makeHarness(shells);

        yield* devices.open(
          {
            threadId: threadA,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );

        yield* reactor.handle(makeRunEndedEvent(threadA, "completed"));

        expect(yield* devices.sessionsForThread(threadA)).toEqual([]);
        expect(releasedSessions).toHaveLength(1);
        expect(hostProcesses.size).toBe(0);
        expect(deviceProcesses.size).toBe(0);
      }),
  );

  it.effect(
    "keeps the mirror alive while completion-holding background work is pending, then stops it once that work ends",
    () =>
      Effect.gen(function* () {
        const threadA = ThreadId.make("thread-parent");
        const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
          [
            threadA,
            idleShell(threadA, {
              pendingBackgroundTasks: [{ kind: "subagent" as const, taskId: "task-1" }],
            }),
          ],
        ]);
        const { devices, reactor, hostProcesses, deviceProcesses } = yield* makeHarness(shells);

        yield* devices.open(
          {
            threadId: threadA,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );

        yield* reactor.handle(makeRunEndedEvent(threadA, "completed"));
        expect(yield* devices.sessionsForThread(threadA)).toHaveLength(1);
        expect(hostProcesses.size).toBe(1);
        expect(deviceProcesses.size).toBe(1);

        shells.set(threadA, idleShell(threadA, { pendingBackgroundTasks: [] }));
        yield* reactor.handle(makeSubagentCompletedEvent(threadA));

        expect(yield* devices.sessionsForThread(threadA)).toEqual([]);
        expect(hostProcesses.size).toBe(0);
        expect(deviceProcesses.size).toBe(0);
      }),
  );

  it.effect(
    "stops the mirror when provider-thread.updated or terminal turn-item.updated clears pending background work",
    () =>
      Effect.gen(function* () {
        for (const [suffix, clearingEvent] of [
          ["provider-thread", makeProviderThreadUpdatedEvent],
          ["turn-item", makeTerminalTurnItemEvent],
        ] as const) {
          const threadId = ThreadId.make(`thread-bg-${suffix}`);
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [
              threadId,
              idleShell(threadId, {
                pendingBackgroundTasks: [{ kind: "subagent" as const, taskId: "task-bg" }],
              }),
            ],
          ]);
          const { devices, reactor, hostProcesses, deviceProcesses } = yield* makeHarness(shells);

          yield* devices.open(
            {
              threadId,
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              platform: "android",
            },
            { openedByAgent: true },
          );

          yield* reactor.handle(makeRunEndedEvent(threadId, "completed"));
          expect(yield* devices.sessionsForThread(threadId)).toHaveLength(1);
          expect(hostProcesses.size).toBe(1);

          shells.set(threadId, idleShell(threadId, { pendingBackgroundTasks: [] }));
          yield* reactor.handle(clearingEvent(threadId));

          expect(yield* devices.sessionsForThread(threadId)).toEqual([]);
          expect(hostProcesses.size).toBe(0);
          expect(deviceProcesses.size).toBe(0);
        }
      }),
  );

  it.effect(
    "does not close a user-opened Device Panel session when a run finishes in that thread",
    () =>
      Effect.gen(function* () {
        const threadA = ThreadId.make("thread-user-panel");
        const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
          [threadA, idleShell(threadA)],
        ]);
        const { devices, reactor, hostProcesses, deviceProcesses } = yield* makeHarness(shells);

        yield* devices.open({
          threadId: threadA,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          platform: "android",
        });

        yield* reactor.handle(makeRunEndedEvent(threadA, "completed"));

        expect(yield* devices.sessionsForThread(threadA)).toHaveLength(1);
        expect(hostProcesses.size).toBe(1);
        expect(deviceProcesses.size).toBe(1);
      }),
  );

  it.effect(
    "closes Thread A's session on run end without stopping the mirror while Thread B still holds the device",
    () =>
      Effect.gen(function* () {
        const threadA = ThreadId.make("thread-a");
        const threadB = ThreadId.make("thread-b");
        const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
          [threadA, idleShell(threadA)],
          [threadB, McpToolAccessTestkit.liveThreadShell(threadB)],
        ]);
        const { devices, reactor, hostProcesses, deviceProcesses } = yield* makeHarness(shells);

        yield* devices.open(
          {
            threadId: threadA,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        yield* devices.open(
          {
            threadId: threadB,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );

        yield* reactor.handle(makeRunEndedEvent(threadA, "failed"));

        expect(yield* devices.sessionsForThread(threadA)).toEqual([]);
        expect(yield* devices.sessionsForThread(threadB)).toHaveLength(1);
        expect(hostProcesses.size).toBe(1);
        expect(deviceProcesses.size).toBe(1);

        shells.set(threadB, idleShell(threadB));
        yield* reactor.handle(makeRunEndedEvent(threadB, "completed"));

        expect(yield* devices.sessionsForThread(threadB)).toEqual([]);
        expect(hostProcesses.size).toBe(0);
        expect(deviceProcesses.size).toBe(0);
      }),
  );

  it.effect(
    "retries idle SSH mirror cleanup via live device subscription once the host reconnects after a transient disconnect",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sshHostId = DeviceHostId.make("ssh:remote-host");
          const threadA = ThreadId.make("thread-ssh-reconnect");
          let connected = true;
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [threadA, McpToolAccessTestkit.liveThreadShell(threadA)],
          ]);
          const { devices, reactor, hostProcesses, deviceProcesses } = yield* makeHarness(shells, {
            hostId: sshHostId,
            hostKind: "ssh",
            isConnected: () => connected,
          });

          yield* reactor.start();
          yield* devices.open(
            {
              threadId: threadA,
              hostId: sshHostId,
              deviceId: TV_SERIAL,
              platform: "android",
            },
            { openedByAgent: true },
          );

          // Run ends while SSH host is temporarily disconnected.
          shells.set(threadA, idleShell(threadA));
          connected = false;
          yield* reactor.handle(makeRunEndedEvent(threadA, "completed"));
          expect(yield* devices.sessionsForThread(threadA)).toHaveLength(1);
          expect(hostProcesses.size).toBe(1);

          // Watch device state updates, then reconnect SSH and publish ready via `devices.list`.
          const updates = yield* devices.subscribe;
          connected = true;
          yield* devices.list;
          let latest = yield* PubSub.take(updates);
          while (latest.sessions.length > 0) {
            latest = yield* PubSub.take(updates);
          }
          // Wait for the reactor's commandLock-guarded cleanup to finish committing stateRef.
          yield* devices.close({ threadId: ThreadId.make("thread-drain-lock") });

          expect(latest.sessions).toEqual([]);
          expect(yield* devices.sessionsForThread(threadA)).toEqual([]);
          expect(hostProcesses.size).toBe(0);
          expect(deviceProcesses.size).toBe(0);
        }),
      ),
  );

  it.effect(
    "automatically retries a transient Wi-Fi adb timeout on a quiet local host without further events",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const threadA = ThreadId.make("thread-quiet-adb-timeout");
          let deviceTimedOut = true;
          const retryScheduled = yield* Deferred.make<void>();
          const eventQueue = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [threadA, McpToolAccessTestkit.liveThreadShell(threadA)],
          ]);
          const { devices, reactor, deviceProcesses } = yield* makeHarness(shells, {
            initialHostProcesses: [],
            initialDeviceProcesses: [
              [
                9950,
                "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d",
              ],
            ],
            failDeviceInspection: () => deviceTimedOut,
            onDeviceInspection: () => {
              Deferred.doneUnsafe(retryScheduled, Exit.void);
            },
            events: Stream.fromQueue(eventQueue),
          });

          yield* reactor.start();
          yield* devices.open(
            {
              threadId: threadA,
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              platform: "android",
            },
            { openedByAgent: true },
          );

          // Run ends while Wi-Fi adb returns 124; no further domain or device-state events follow.
          shells.set(threadA, idleShell(threadA));
          yield* Queue.offer(eventQueue, makeRunEndedEvent(threadA, "completed"));
          yield* Deferred.await(retryScheduled);
          // Let the post-handle scheduleHostRetry park on its first 5s sleep without publishing state.
          yield* TestClock.adjust("1 seconds");
          expect(yield* devices.sessionsForThread(threadA)).toHaveLength(1);
          expect(yield* devices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
          expect(deviceProcesses.has(9950)).toBe(true);

          // Wi-Fi adb recovers on a quiet host; the remaining 4s completes the 5s backoff tick.
          deviceTimedOut = false;
          yield* TestClock.adjust("4 seconds");
          expect(yield* devices.sessionsForThread(threadA)).toEqual([]);
          expect(yield* devices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);
          expect(deviceProcesses.has(9950)).toBe(false);
        }),
      ),
  );

  it.effect("stops a delayed scrcpy mirror spawned after a cancelled cold screenshot", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const screenshotStarted = yield* Deferred.make<void>();
        const threadA = ThreadId.make("thread-delayed-cold-startup");
        const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
          [threadA, idleShell(threadA)],
        ]);
        const { devices, reactor, hostProcesses } = yield* makeHarness(shells, {
          initialHostProcesses: [],
          initialDeviceProcesses: [],
          onScreenshot: Deferred.succeed(screenshotStarted, undefined).pipe(
            Effect.andThen(Effect.never),
          ),
        });

        yield* reactor.start();
        yield* devices.open(
          {
            threadId: threadA,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );

        const shotFiber = yield* Effect.forkChild(
          devices.screenshot({ hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL }),
        );
        yield* Deferred.await(screenshotStarted);
        yield* devices.close({
          threadId: threadA,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });
        yield* Fiber.interrupt(shotFiber);
        yield* TestClock.adjust("1 millis");
        expect(yield* devices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);

        // Simulate serve-emu's uncancelled ensure() spawning adb after the immediate finalizer scan.
        hostProcesses.set(
          5952,
          `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
        );
        yield* TestClock.adjust("5 seconds");
        expect(hostProcesses.has(5952)).toBe(false);
        expect(yield* devices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);
      }),
    ),
  );

  it.effect(
    "stops a delayed scrcpy mirror spawned after a degraded boot succeeds and the run ends",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const threadA = ThreadId.make("thread-degraded-boot-success");
          const avdId = DeviceId.make("Pixel_9_Pro");
          const emuSerial = DeviceId.make("emulator-5554");
          let booted = false;
          const eventQueue = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [threadA, McpToolAccessTestkit.liveThreadShell(threadA)],
          ]);
          const { devices, reactor, hostProcesses } = yield* makeHarness(shells, {
            initialHostProcesses: [],
            initialDeviceProcesses: [],
            events: Stream.fromQueue(eventQueue),
            devicesList: () =>
              booted
                ? [
                    {
                      id: emuSerial,
                      name: "Pixel 9 Pro",
                      platform: "android",
                      version: "Android 15",
                      booted: true,
                      physical: false,
                    },
                  ]
                : [
                    {
                      id: avdId,
                      name: "Pixel 9 Pro",
                      platform: "android",
                      version: "Android 15",
                      booted: false,
                      physical: false,
                    },
                  ],
            onBoot: () =>
              Effect.sync(() => {
                // boot() returns even if warmAndroidStream timed out before scrcpy spawned.
                booted = true;
                return emuSerial;
              }),
          });

          yield* reactor.start();
          yield* devices.open(
            {
              threadId: threadA,
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: avdId,
              platform: "android",
            },
            { openedByAgent: true },
          );

          shells.set(threadA, idleShell(threadA));
          yield* Queue.offer(eventQueue, makeRunEndedEvent(threadA, "completed"));
          yield* TestClock.adjust("1 millis");
          expect(yield* devices.sessionsForThread(threadA)).toEqual([]);
          expect(yield* devices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);

          // Simulate warmAndroidStream's uncancelled ensure() spawning scrcpy after session retirement.
          hostProcesses.set(
            5953,
            `adb -s ${emuSerial} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-3e4f5a6b.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=3e4f5a6b`,
          );
          yield* TestClock.adjust("5 seconds");
          expect(hostProcesses.has(5953)).toBe(false);
          expect(yield* devices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);
        }),
      ),
  );

  it.effect(
    "stops a delayed scrcpy mirror spawned after an unconfirmed device-selected viewer stream ends on run end",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const threadA = ThreadId.make("thread-unconfirmed-viewer-stream");
          const streamConnected = yield* Deferred.make<void>();
          const eventQueue = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [threadA, McpToolAccessTestkit.liveThreadShell(threadA)],
          ]);
          const { devices, reactor, hostProcesses } = yield* makeHarness(shells, {
            initialHostProcesses: [],
            initialDeviceProcesses: [],
            events: Stream.fromQueue(eventQueue),
          });

          yield* reactor.start();
          yield* devices.open(
            {
              threadId: threadA,
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              platform: "android",
            },
            { openedByAgent: true },
          );

          // Viewer connects to /vendor/serve-emu/ws?device=TV_SERIAL, passes 101, and has not
          // received a frame (confirmStartup not called) when the agent's run ends.
          const streamFiber = yield* Effect.forkChild(
            devices.trackAndroidMirrorStream!(
              LOCAL_DEVICE_HOST_ID,
              TV_SERIAL,
              ({ sessionEnded, trackHandshake }) =>
                Effect.gen(function* () {
                  yield* trackHandshake(Deferred.succeed(streamConnected, undefined));
                  yield* sessionEnded;
                }),
            ),
          );
          yield* Deferred.await(streamConnected);

          shells.set(threadA, idleShell(threadA));
          yield* Queue.offer(eventQueue, makeRunEndedEvent(threadA, "completed"));
          yield* Fiber.join(streamFiber);
          yield* TestClock.adjust("1 millis");
          expect(yield* devices.sessionsForThread(threadA)).toEqual([]);
          expect(yield* devices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);

          // Simulate serve-emu's uncancelled ensure() spawning scrcpy after viewer disconnect.
          hostProcesses.set(
            5954,
            `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-4f5a6b7c.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=4f5a6b7c`,
          );
          yield* TestClock.adjust("5 seconds");
          expect(hostProcesses.has(5954)).toBe(false);
          expect(yield* devices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);
        }),
      ),
  );
});
