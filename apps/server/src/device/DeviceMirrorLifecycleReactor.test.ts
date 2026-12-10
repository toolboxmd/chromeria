import { describe, expect, it } from "@effect/vitest";
import {
  DeviceHostId,
  DeviceId,
  EventId,
  LOCAL_DEVICE_HOST_ID,
  NodeId,
  RunId,
  ThreadId,
  type DeviceSummary,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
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
    readonly failPs?: () => boolean;
    readonly onMirrorStopped?: () => void;
  },
) {
  const hostId = options?.hostId ?? LOCAL_DEVICE_HOST_ID;
  const hostKind = options?.hostKind ?? "local";
  const hostProcesses = new Map<number, string>([
    [
      7101,
      `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60`,
    ],
  ]);
  const deviceProcesses = new Map<number, string>([
    [
      9101,
      "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60",
    ],
  ]);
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
      if (command === "ps") {
        if (options?.failPs?.() === true) {
          return { code: 1, stdout: "", stderr: "transient ps failure" };
        }
        const lines = [...hostProcesses.entries()].map(
          ([pid, cmd]) => `${String(pid).padStart(5)} ${cmd}`,
        );
        return { code: 0, stdout: lines.join("\n"), stderr: "" };
      }
      if (command === "kill") {
        for (const pid of args.filter((arg) => /^\d+$/.test(arg)).map(Number)) {
          hostProcesses.delete(pid);
        }
        if (hostProcesses.size === 0 && deviceProcesses.size === 0) {
          options?.onMirrorStopped?.();
        }
        return { code: 0, stdout: "", stderr: "" };
      }
      if (command === "adb" && args[0] === "-s" && args[2] === "shell") {
        if (args[3] === "kill") {
          for (const pid of args
            .slice(4)
            .filter((arg) => /^\d+$/.test(arg))
            .map(Number)) {
            deviceProcesses.delete(pid);
          }
          if (hostProcesses.size === 0 && deviceProcesses.size === 0) {
            options?.onMirrorStopped?.();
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
      list: Effect.succeed({ devices: [tv], detail: undefined }),
      boot: (device) => Effect.succeed(device.id),
      attach: () => Effect.void,
      shutdown: () => Effect.void,
      screenshot: () => Effect.succeed(new Uint8Array()),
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
              streamDomainEvents: Stream.empty,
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
    "retries an explicit device_close mirror failure on a quiet host via the close publication",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const threadA = ThreadId.make("thread-quiet-host-retry");
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [threadA, McpToolAccessTestkit.liveThreadShell(threadA)],
          ]);
          let psAttempts = 0;
          const mirrorStopped = yield* Deferred.make<void>();
          const { devices, reactor, hostProcesses, deviceProcesses } = yield* makeHarness(shells, {
            failPs: () => {
              psAttempts++;
              return psAttempts === 1;
            },
            onMirrorStopped: () => {
              Deferred.doneUnsafe(mirrorStopped, Effect.void);
            },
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

          // First ps call fails inside close(), queuing a pending retry before publish() emits.
          const closed = yield* devices.close({
            threadId: threadA,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
          });
          expect(closed.closedSessions).toHaveLength(1);
          expect(closed.stoppedMirrors).toEqual([]);

          // Without any further host event, the reactor receives close()'s publication and retries.
          yield* Deferred.await(mirrorStopped);
          yield* devices.close({ threadId: ThreadId.make("thread-drain-quiet-retry") });
          expect(hostProcesses.size).toBe(0);
          expect(deviceProcesses.size).toBe(0);
        }),
      ),
  );

  it.effect(
    "retries on a bounded backoff schedule when both explicit close and its immediate retry fail on a quiet host",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const threadA = ThreadId.make("thread-quiet-host-backoff");
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [threadA, McpToolAccessTestkit.liveThreadShell(threadA)],
          ]);
          let psAttempts = 0;
          const secondAttemptFailed = yield* Deferred.make<void>();
          const mirrorStopped = yield* Deferred.make<void>();
          const { devices, reactor, hostProcesses, deviceProcesses } = yield* makeHarness(shells, {
            failPs: () => {
              psAttempts++;
              if (psAttempts === 2) {
                Deferred.doneUnsafe(secondAttemptFailed, Effect.void);
              }
              return psAttempts <= 2;
            },
            onMirrorStopped: () => {
              Deferred.doneUnsafe(mirrorStopped, Effect.void);
            },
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

          // Both call #1 (inside close) and call #2 (immediate retry from close's publication) fail.
          yield* devices.close({
            threadId: threadA,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
          });
          yield* Deferred.await(secondAttemptFailed);
          expect(hostProcesses.size).toBe(1);
          expect(deviceProcesses.size).toBe(1);

          // Advance the virtual clock to the first bounded backoff step with zero external events.
          yield* TestClock.adjust("5 seconds");
          yield* Deferred.await(mirrorStopped);
          yield* devices.close({ threadId: ThreadId.make("thread-drain-backoff-retry") });
          expect(hostProcesses.size).toBe(0);
          expect(deviceProcesses.size).toBe(0);
        }),
      ),
  );

  it.effect(
    "schedules bounded backoff retries when an SSH reconnect's idle cleanup fails inspection transiently",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sshHostId = DeviceHostId.make("ssh:reconnect-backoff");
          const threadA = ThreadId.make("thread-ssh-reconnect-backoff");
          let connected = true;
          let psAttempts = 0;
          const reconnectScanFailed = yield* Deferred.make<void>();
          const mirrorStopped = yield* Deferred.make<void>();
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [threadA, McpToolAccessTestkit.liveThreadShell(threadA)],
          ]);
          const { devices, reactor, hostProcesses, deviceProcesses } = yield* makeHarness(shells, {
            hostId: sshHostId,
            hostKind: "ssh",
            isConnected: () => connected,
            failPs: () => {
              psAttempts++;
              if (psAttempts === 1) {
                Deferred.doneUnsafe(reconnectScanFailed, Effect.void);
                return true;
              }
              return false;
            },
            onMirrorStopped: () => {
              Deferred.doneUnsafe(mirrorStopped, Effect.void);
            },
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

          // Run ends while SSH is disconnected, then SSH reconnects and its first ps inspection fails.
          shells.set(threadA, idleShell(threadA));
          connected = false;
          yield* reactor.handle(makeRunEndedEvent(threadA, "completed"));
          connected = true;
          yield* devices.list;
          yield* Deferred.await(reconnectScanFailed);
          expect(yield* devices.sessionsForThread(threadA)).toHaveLength(1);
          expect(hostProcesses.size).toBe(1);

          // Without any further host publication, the scheduled backoff retry completes SSH cleanup.
          yield* TestClock.adjust("5 seconds");
          yield* Deferred.await(mirrorStopped);
          yield* devices.close({ threadId: ThreadId.make("thread-drain-ssh-backoff") });
          expect(yield* devices.sessionsForThread(threadA)).toEqual([]);
          expect(hostProcesses.size).toBe(0);
          expect(deviceProcesses.size).toBe(0);
        }),
      ),
  );

  it.effect(
    "restarts the bounded retry schedule when a second device queues cleanup right before the first schedule's final attempt",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const deviceA = TV_SERIAL;
          const deviceB = DeviceId.make("emulator-5554");
          const threadA = ThreadId.make("thread-retry-epoch-a");
          const threadB = ThreadId.make("thread-retry-epoch-b");
          const hostProcesses = new Map<number, string>();
          const deviceProcesses = new Map<string, Map<number, string>>([
            [deviceA, new Map()],
            [deviceB, new Map()],
          ]);
          const bStopped = yield* Deferred.make<void>();
          const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
            Effect.sync(() => {
              if (args[0] === "-e" && args[1]?.includes("SERVE_EMU_FFMPEG")) {
                return { code: 0, stdout: " V..... libx264", stderr: "" };
              }
              if (command === "ps") {
                const lines = [...hostProcesses.entries()].map(
                  ([pid, cmd]) => `${String(pid).padStart(5)} ${cmd}`,
                );
                return { code: 0, stdout: lines.join("\n"), stderr: "" };
              }
              if (command === "kill") {
                for (const pid of args.filter((arg) => /^\d+$/.test(arg)).map(Number)) {
                  const cmd = hostProcesses.get(pid);
                  hostProcesses.delete(pid);
                  if (cmd?.includes(deviceB)) {
                    Deferred.doneUnsafe(bStopped, Effect.void);
                  }
                }
                return { code: 0, stdout: "", stderr: "" };
              }
              if (command === "adb" && args[0] === "forward" && args[1] === "--list") {
                return { code: 0, stdout: "", stderr: "" };
              }
              if (command === "adb" && args[0] === "-s" && args[2] === "shell") {
                const serial = args[1]!;
                const procs = deviceProcesses.get(serial) ?? new Map<number, string>();
                if (args[3] === "kill" || args[3] === "rm") {
                  return { code: 0, stdout: "", stderr: "" };
                }
                const lines = [...procs.entries()].map(([pid, cmd]) => `${pid} ${cmd}`);
                return { code: 0, stdout: lines.join("\n"), stderr: "" };
              }
              return { code: 0, stdout: "", stderr: "" };
            });

          const ready: DeviceHost.DeviceHostReady = {
            nodePath: process.execPath,
            hub: { origin: "http://hub.test" },
            devices: {
              list: Effect.succeed({
                devices: [
                  {
                    id: deviceA,
                    name: "TCL TV",
                    platform: "android",
                    version: "14",
                    booted: true,
                    physical: true,
                  },
                  {
                    id: deviceB,
                    name: "Pixel_8",
                    platform: "android",
                    version: "15",
                    booted: true,
                    physical: false,
                  },
                ],
                detail: undefined,
              }),
              boot: (device) => Effect.succeed(device.id),
              attach: () => Effect.void,
              shutdown: () => Effect.void,
              screenshot: () => Effect.succeed(new Uint8Array()),
            },
            run,
            helpers: { serveSimAxSettings: null, serveSimCli: null },
          };
          const host: DeviceHost.DeviceHost["Service"] = {
            id: LOCAL_DEVICE_HOST_ID,
            label: "This machine",
            summary: Effect.succeed({
              id: LOCAL_DEVICE_HOST_ID,
              kind: "local",
              label: "This machine",
              platforms: [{ platform: "android", available: true }],
              hubInstalled: true,
              agentDeviceInstalled: true,
            }),
            platformAvailability: () => Effect.succeed({ platform: "android", available: true }),
            ensureReady: () => Effect.succeed(ready),
            ensureAgentReady: () => Effect.succeed({ ...ready, agentDevice: null }),
            current: Effect.succeed(ready),
            stopAgent: Effect.void,
            stop: Effect.void,
          };
          const settingsLayer = ServerSettings.layerTest({
            enableDeviceSupport: true,
            enableAgentDeviceAccess: true,
          });
          const rawDevices = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
            Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
          );
          let pendingTrueChecks = 0;
          const pendingCheckWaiters: Array<{
            readonly target: number;
            readonly deferred: Deferred.Deferred<void>;
          }> = [];
          const waitForPendingCheckCount = (target: number) =>
            Effect.gen(function* () {
              if (pendingTrueChecks >= target) return;
              const deferred = yield* Deferred.make<void>();
              pendingCheckWaiters.push({ target, deferred });
              yield* Deferred.await(deferred);
            });
          const devices: DeviceService.DeviceService["Service"] = {
            ...rawDevices,
            hasPendingAndroidMirrorCleanup: (hostId) =>
              rawDevices.hasPendingAndroidMirrorCleanup(hostId).pipe(
                Effect.tap((pending) =>
                  Effect.sync(() => {
                    if (!pending) return;
                    pendingTrueChecks++;
                    for (let i = pendingCheckWaiters.length - 1; i >= 0; i--) {
                      if (pendingTrueChecks >= pendingCheckWaiters[i]!.target) {
                        const waiter = pendingCheckWaiters.splice(i, 1)[0]!;
                        Deferred.doneUnsafe(waiter.deferred, Effect.void);
                      }
                    }
                  }),
                ),
              ),
          };
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [threadA, idleShell(threadA)],
            [threadB, McpToolAccessTestkit.liveThreadShell(threadB)],
          ]);
          const reactor = yield* DeviceMirrorLifecycleReactor.DeviceMirrorLifecycleReactor.pipe(
            Effect.provide(
              DeviceMirrorLifecycleReactor.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(
                    Layer.succeed(DeviceService.DeviceService, devices),
                    Layer.mock(Orchestrator.OrchestratorV2)({
                      streamDomainEvents: Stream.empty,
                    }),
                    Layer.mock(ProjectionStore.ProjectionStoreV2)({
                      getThreadShell: (id) => Effect.succeed(shells.get(id) ?? null),
                    }),
                  ),
                ),
              ),
            ),
          );

          yield* reactor.start();
          yield* devices.open(
            {
              threadId: threadA,
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: deviceA,
              platform: "android",
            },
            { openedByAgent: true },
          );
          yield* devices.open(
            {
              threadId: threadB,
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: deviceB,
              platform: "android",
            },
            { openedByAgent: true },
          );

          // Queue A's deferred cleanup at t=0 via an unconfirmed WS stream teardown.
          // scheduleHostRetry performs 1 pending-true check before forking the timer fiber.
          const streamAReady = yield* Deferred.make<void>();
          const streamAFiber = yield* Effect.forkChild(
            devices.trackAndroidMirrorStream!(LOCAL_DEVICE_HOST_ID, deviceA, ({ sessionEnded }) =>
              Deferred.succeed(streamAReady, undefined).pipe(Effect.andThen(sessionEnded)),
            ),
          );
          yield* Deferred.await(streamAReady);
          yield* reactor.handle(makeRunEndedEvent(threadA, "completed"));
          yield* Fiber.join(streamAFiber);
          yield* waitForPendingCheckCount(1);

          // Each scheduled attempt performs 2 pending-true checks (before and after processHost).
          // Advance through attempts 1..5 (5s, 20s, 50s, 110s, 170s).
          const scheduledDelays = [
            "5 seconds",
            "15 seconds",
            "30 seconds",
            "60 seconds",
            "60 seconds",
          ] as const;
          for (const [index, step] of scheduledDelays.entries()) {
            yield* TestClock.adjust(step);
            yield* waitForPendingCheckCount(1 + (index + 1) * 2);
          }
          // Advance 59s into the 6th and final 60s sleep (now t=229s, 1s before final attempt).
          yield* TestClock.adjust("59 seconds");

          // Queue B's deferred cleanup at t=229s (first eligible at t=234s).
          // Wait for scheduleHostRetry to run on B's publication and bump hostRetryEpoch.
          const checksBeforeB = pendingTrueChecks;
          const streamBReady = yield* Deferred.make<void>();
          const streamBFiber = yield* Effect.forkChild(
            devices.trackAndroidMirrorStream!(LOCAL_DEVICE_HOST_ID, deviceB, ({ sessionEnded }) =>
              Deferred.succeed(streamBReady, undefined).pipe(Effect.andThen(sessionEnded)),
            ),
          );
          yield* Deferred.await(streamBReady);
          shells.set(threadB, idleShell(threadB));
          yield* reactor.handle(makeRunEndedEvent(threadB, "completed"));
          yield* Fiber.join(streamBFiber);
          yield* waitForPendingCheckCount(checksBeforeB + 1);

          // At t=230s A's final attempt runs and skips B (230s < 234s), performing 2 more checks
          // before restarting a fresh bounded pass for the bumped epoch. Spawn B's late mirror.
          const checksBeforeFinalA = pendingTrueChecks;
          yield* TestClock.adjust("1 seconds");
          yield* waitForPendingCheckCount(checksBeforeFinalA + 2);
          hostProcesses.set(
            7702,
            `adb -s ${deviceB} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-77027702.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=77027702`,
          );

          // Because hostRetryEpoch bumped when B was queued, the host timer starts a fresh pass
          // and stops B's late mirror at t=235s with zero external events.
          yield* TestClock.adjust("5 seconds");
          yield* Deferred.await(bStopped);
          expect(hostProcesses.has(7702)).toBe(false);
          expect(yield* rawDevices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
          for (const delay of [
            "15 seconds",
            "30 seconds",
            "60 seconds",
            "60 seconds",
            "60 seconds",
          ] as const) {
            yield* TestClock.adjust(delay);
          }
          expect(yield* rawDevices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(
            false,
          );
        }),
      ),
  );

  it.effect(
    "stops a staged replacement mirror that starts after an interrupted stream-mode switch and old PID cleanup",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const threadA = ThreadId.make("thread-replacement-mirror");
          const oldPid = 7801;
          const replacementPid = 7802;
          const hostProcesses = new Map<number, string>([
            [
              oldPid,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-78017801.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=78017801`,
            ],
          ]);
          const replacementStopped = yield* Deferred.make<void>();
          const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
            Effect.sync(() => {
              if (command === "ps") {
                const lines = [...hostProcesses.entries()].map(
                  ([pid, cmd]) => `${String(pid).padStart(5)} ${cmd}`,
                );
                return { code: 0, stdout: lines.join("\n"), stderr: "" };
              }
              if (command === "kill") {
                for (const pid of args.filter((arg) => /^\d+$/.test(arg)).map(Number)) {
                  hostProcesses.delete(pid);
                  if (pid === replacementPid) {
                    Deferred.doneUnsafe(replacementStopped, Effect.void);
                  }
                }
                return { code: 0, stdout: "", stderr: "" };
              }
              if (command === "adb" && args[0] === "forward" && args[1] === "--list") {
                return { code: 0, stdout: "", stderr: "" };
              }
              if (command === "adb" && args[0] === "-s" && args[2] === "shell") {
                return { code: 0, stdout: "", stderr: "" };
              }
              return { code: 0, stdout: "", stderr: "" };
            });

          const ready: DeviceHost.DeviceHostReady = {
            nodePath: process.execPath,
            hub: { origin: "http://hub.test" },
            devices: {
              list: Effect.succeed({
                devices: [
                  {
                    id: TV_SERIAL,
                    name: "TCL Smart TV Pro",
                    platform: "android",
                    version: "14",
                    booted: true,
                    physical: true,
                  },
                ],
                detail: undefined,
              }),
              boot: (device) => Effect.succeed(device.id),
              attach: () => Effect.void,
              shutdown: () => Effect.void,
              screenshot: () => Effect.succeed(new Uint8Array()),
            },
            run,
            helpers: { serveSimAxSettings: null, serveSimCli: null },
          };
          const host: DeviceHost.DeviceHost["Service"] = {
            id: LOCAL_DEVICE_HOST_ID,
            label: "This machine",
            summary: Effect.succeed({
              id: LOCAL_DEVICE_HOST_ID,
              kind: "local",
              label: "This machine",
              platforms: [{ platform: "android", available: true }],
              hubInstalled: true,
              agentDeviceInstalled: true,
            }),
            platformAvailability: () => Effect.succeed({ platform: "android", available: true }),
            ensureReady: () => Effect.succeed(ready),
            ensureAgentReady: () => Effect.succeed({ ...ready, agentDevice: null }),
            current: Effect.succeed(ready),
            stopAgent: Effect.void,
            stop: Effect.void,
          };
          const settingsLayer = ServerSettings.layerTest({
            enableDeviceSupport: true,
            enableAgentDeviceAccess: true,
          });
          const rawDevices = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
            Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
          );
          const scheduled = yield* Deferred.make<void>();
          const devices: DeviceService.DeviceService["Service"] = {
            ...rawDevices,
            hasPendingAndroidMirrorCleanup: (hostId) =>
              rawDevices
                .hasPendingAndroidMirrorCleanup(hostId)
                .pipe(
                  Effect.tap((pending) =>
                    pending ? Deferred.succeed(scheduled, undefined) : Effect.void,
                  ),
                ),
          };
          const shells = new Map<ThreadId, OrchestrationV2ThreadShell | null>([
            [threadA, McpToolAccessTestkit.liveThreadShell(threadA)],
          ]);
          const reactor = yield* DeviceMirrorLifecycleReactor.DeviceMirrorLifecycleReactor.pipe(
            Effect.provide(
              DeviceMirrorLifecycleReactor.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(
                    Layer.succeed(DeviceService.DeviceService, devices),
                    Layer.mock(Orchestrator.OrchestratorV2)({
                      streamDomainEvents: Stream.empty,
                    }),
                    Layer.mock(ProjectionStore.ProjectionStoreV2)({
                      getThreadShell: (id) => Effect.succeed(shells.get(id) ?? null),
                    }),
                  ),
                ),
              ),
            ),
          );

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

          // Active WebSocket stream already receiving frames from old PID 7801.
          const streamReady = yield* Deferred.make<void>();
          const sendOldFrame = yield* Deferred.make<void>();
          const oldFrameDelivered = yield* Deferred.make<void>();
          const streamFiber = yield* Effect.forkChild(
            devices.trackAndroidMirrorStream!(
              LOCAL_DEVICE_HOST_ID,
              TV_SERIAL,
              ({ sessionEnded, confirmStartup }) =>
                Effect.gen(function* () {
                  confirmStartup();
                  yield* Deferred.succeed(streamReady, undefined);
                  yield* Deferred.await(sendOldFrame);
                  confirmStartup();
                  yield* Deferred.succeed(oldFrameDelivered, undefined);
                  yield* sessionEnded;
                }),
            ),
          );
          yield* Deferred.await(streamReady);

          // Simulate an interrupted PUT /vendor/serve-emu/api/stream-mode staging a replacement.
          const switchStarted = yield* Deferred.make<void>();
          const switchFiber = yield* Effect.forkChild(
            devices.trackAndroidMirrorActivity!(
              LOCAL_DEVICE_HOST_ID,
              TV_SERIAL,
              Deferred.succeed(switchStarted, undefined).pipe(Effect.andThen(Effect.never)),
            ),
          );
          yield* Deferred.await(switchStarted);
          yield* Fiber.interrupt(switchFiber);

          // A frame from the old stream after the interrupted switch must not clear the 180s deadline.
          yield* Deferred.succeed(sendOldFrame, undefined);
          yield* Deferred.await(oldFrameDelivered);

          // Retire the session: old PID 7801 stops immediately, while the 180s startup window stays
          // queued so the staged replacement cannot survive retirement.
          shells.set(threadA, idleShell(threadA));
          yield* reactor.handle(makeRunEndedEvent(threadA, "completed"));
          yield* Fiber.await(streamFiber);
          yield* Deferred.await(scheduled);
          expect(hostProcesses.has(oldPid)).toBe(false);
          expect(yield* rawDevices.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);

          // Staged replacement scrcpy spawns after old PID exited; reactor stops it with no external event.
          hostProcesses.set(
            replacementPid,
            `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-78027802.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=78027802`,
          );
          yield* TestClock.adjust("5 seconds");
          yield* Deferred.await(replacementStopped);
          expect(hostProcesses.has(replacementPid)).toBe(false);
        }),
      ),
  );
});
