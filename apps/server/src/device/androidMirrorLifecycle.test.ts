import { describe, expect, it } from "@effect/vitest";
import {
  DeviceId,
  EnvironmentId,
  LOCAL_DEVICE_HOST_ID,
  ProviderInstanceId,
  ThreadId,
  type DeviceSummary,
} from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import { McpSchema, McpServer } from "effect/ai";

import * as ServerConfig from "../config.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as DeviceHost from "./DeviceHost.ts";
import * as DeviceService from "./DeviceService.ts";
import {
  parseDeviceScrcpyProcesses,
  parseHostScrcpyProcesses,
  parseScrcpyForwardPorts,
  stopAndroidMirror,
} from "./androidMirrorLifecycle.ts";

const TV_SERIAL = DeviceId.make("192.168.1.50:5555");
const OTHER_SERIAL = DeviceId.make("emulator-5554");

interface FakeMirrorHostState {
  readonly hostProcesses: Map<number, string>;
  readonly deviceProcesses: Map<string, Map<number, string>>;
  readonly forwards: Array<string>;
  readonly removedJars: Array<string>;
  readonly commands: Array<{ command: string; args: ReadonlyArray<string> }>;
}

const makeFakeAndroidHost = (initial: {
  readonly hostProcesses?: ReadonlyArray<readonly [number, string]>;
  readonly deviceProcesses?: ReadonlyArray<
    readonly [string, ReadonlyArray<readonly [number, string]>]
  >;
  readonly forwards?: ReadonlyArray<string>;
  readonly ignoreSigtermHostPids?: ReadonlySet<number>;
  readonly ignoreSigtermDevicePids?: ReadonlySet<number>;
  readonly hasUpstream?: boolean;
}) => {
  const mirrorState: FakeMirrorHostState = {
    hostProcesses: new Map(initial.hostProcesses ?? []),
    deviceProcesses: new Map(
      (initial.deviceProcesses ?? []).map(([serial, entries]) => [serial, new Map(entries)]),
    ),
    forwards: [...(initial.forwards ?? [])],
    removedJars: [],
    commands: [],
  };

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
      mirrorState.commands.push({ command, args });
      if (command === "ps") {
        const lines = [...mirrorState.hostProcesses.entries()].map(
          ([pid, cmd]) => `${String(pid).padStart(5)} ${cmd}`,
        );
        return { code: 0, stdout: lines.join("\n"), stderr: "" };
      }
      if (command === "kill") {
        const isKill = args.includes("-KILL");
        const pids = args.filter((arg) => /^\d+$/.test(arg)).map(Number);
        for (const pid of pids) {
          if (isKill || !initial.ignoreSigtermHostPids?.has(pid)) {
            mirrorState.hostProcesses.delete(pid);
          }
        }
        return { code: 0, stdout: "", stderr: "" };
      }
      if (command === "adb" && args[0] === "-s" && args[2] === "shell") {
        const serial = args[1]!;
        const deviceProcs = mirrorState.deviceProcesses.get(serial) ?? new Map<number, string>();
        if (args[3] === "kill") {
          const isKill = args.includes("-KILL");
          const pids = args
            .slice(4)
            .filter((arg) => /^\d+$/.test(arg))
            .map(Number);
          for (const pid of pids) {
            if (isKill || !initial.ignoreSigtermDevicePids?.has(pid)) {
              deviceProcs.delete(pid);
            }
          }
          return { code: 0, stdout: "", stderr: "" };
        }
        if (args[3] === "rm") {
          mirrorState.removedJars.push(...args.slice(5));
          return { code: 0, stdout: "", stderr: "" };
        }
        const lines = [...deviceProcs.entries()].map(([pid, cmd]) => `${pid} ${cmd}`);
        return { code: 0, stdout: lines.join("\n"), stderr: "" };
      }
      if (command === "adb" && args[2] === "forward" && args[3] === "--list") {
        return { code: 0, stdout: mirrorState.forwards.join("\n"), stderr: "" };
      }
      if (command === "adb" && args[2] === "forward" && args[3] === "--remove") {
        const spec = args[4]!;
        const idx = mirrorState.forwards.findIndex((line) => line.includes(spec));
        if (idx >= 0) mirrorState.forwards.splice(idx, 1);
        return { code: 0, stdout: "", stderr: "" };
      }
      return { code: 0, stdout: "", stderr: "" };
    });

  const ready: DeviceHost.DeviceHostReady = {
    nodePath: process.execPath,
    hub: { origin: "http://hub.test" },
    devices: {
      list: Effect.succeed({ devices: [tv], detail: undefined }),
      boot: (device) => Effect.succeed(device.id),
      attach: () => Effect.void,
      shutdown: () => Effect.void,
      screenshot: () => Effect.succeed(new Uint8Array()),
    },
    run,
    helpers: { serveSimAxSettings: null, serveSimCli: null },
    ...(initial.hasUpstream ? { upstream: () => Effect.succeed(null) } : {}),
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
    platformAvailability: (platform) =>
      Effect.succeed(
        platform === "android"
          ? { platform, available: true }
          : { platform, available: false, reason: "No iOS" },
      ),
    ensureReady: () => Effect.succeed(ready),
    ensureAgentReady: () => Effect.succeed({ ...ready, agentDevice: null }),
    current: Effect.succeed(ready),
    stopAgent: Effect.void,
    stop: Effect.void,
  };

  return { host, ready, mirrorState };
};

const makeSettingsLayer = Effect.succeed(
  ServerSettings.layerTest({
    enableDeviceSupport: true,
    enableAgentDeviceAccess: true,
  }),
);

describe("androidMirrorLifecycle parsers", () => {
  it("matches only adb processes targeting the exact serial and scrcpy server class", () => {
    const psOutput = [
      " 4201 /Users/rocky/Library/Android/sdk/platform-tools/adb -s 192.168.1.50:5555 shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60",
      " 4202 adb -s 192.168.1.50:55550 shell app_process / com.genymobile.scrcpy.Server 4.0 scid=aaaaaaaa",
      " 4203 adb -s emulator-5554 shell app_process / com.genymobile.scrcpy.Server 4.0 scid=bbbbbbbb",
      " 4204 rg -l com.genymobile.scrcpy.Server -s 192.168.1.50:5555",
      " 4205 adb -s 192.168.1.50:5555 logcat",
    ].join("\n");

    expect(parseHostScrcpyProcesses(psOutput, TV_SERIAL)).toEqual([
      { pid: 4201, scid: "1d08dd3d" },
    ]);
  });

  it("matches only on-device app_process invocations running scrcpy server", () => {
    const output = [
      "7701 /system/bin/app_process64 / com.genymobile.scrcpy.Server 4.0 scid=1D08DD3D max_fps=60",
      "7702 /system/bin/sh -c for p in /proc/*; do echo com.genymobile.scrcpy.Server; done",
      "7703 app_process / com.example.OtherServer",
    ].join("\n");

    expect(parseDeviceScrcpyProcesses(output)).toEqual([{ pid: 7701, scid: "1d08dd3d" }]);
  });

  it("matches only adb forwards for the exact serial and observed scids", () => {
    const forwards = [
      `${TV_SERIAL} tcp:27255 localabstract:scrcpy_1d08dd3d`,
      `${TV_SERIAL} tcp:27256 localabstract:scrcpy_99999999`,
      `${OTHER_SERIAL} tcp:27257 localabstract:scrcpy_1d08dd3d`,
    ].join("\n");

    expect(parseScrcpyForwardPorts(forwards, TV_SERIAL, new Set(["1d08dd3d"]))).toEqual([
      "tcp:27255",
    ]);
  });
});

describe("stopAndroidMirror", () => {
  it.effect("escalates to SIGKILL when host or device scrcpy ignores SIGTERM", () =>
    Effect.gen(function* () {
      const { ready, mirrorState } = makeFakeAndroidHost({
        hostProcesses: [
          [
            6001,
            `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60`,
          ],
        ],
        deviceProcesses: [
          [
            TV_SERIAL,
            [[8001, "app_process64 / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60"]],
          ],
        ],
        ignoreSigtermHostPids: new Set([6001]),
        ignoreSigtermDevicePids: new Set([8001]),
      });

      const fiber = yield* Effect.forkChild(stopAndroidMirror(ready.run, TV_SERIAL));
      yield* TestClock.adjust("250 millis");
      yield* TestClock.adjust("250 millis");
      const summary = yield* Fiber.join(fiber);

      expect(summary).toEqual({ hostPids: [6001], devicePids: [8001] });
      expect(mirrorState.hostProcesses.size).toBe(0);
      expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.size).toBe(0);
      expect(
        mirrorState.commands.some(
          (entry) => entry.command === "kill" && entry.args.includes("-KILL"),
        ),
      ).toBe(true);
      expect(
        mirrorState.commands.some(
          (entry) => entry.command === "adb" && entry.args.includes("-KILL"),
        ),
      ).toBe(true);
    }),
  );

  it.effect("stops an orphaned on-device scrcpy server when no host adb process remains", () =>
    Effect.gen(function* () {
      const { ready, mirrorState } = makeFakeAndroidHost({
        hostProcesses: [],
        deviceProcesses: [
          [
            TV_SERIAL,
            [[8101, "app_process / com.genymobile.scrcpy.Server 4.0 scid=2a2a2a2a max_fps=60"]],
          ],
        ],
        forwards: [`${TV_SERIAL} tcp:27280 localabstract:scrcpy_2a2a2a2a`],
      });

      const summary = yield* stopAndroidMirror(ready.run, TV_SERIAL);

      expect(summary).toEqual({ hostPids: [], devicePids: [8101] });
      expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.size).toBe(0);
      expect(mirrorState.forwards).toEqual([]);
      expect(mirrorState.removedJars).toEqual(["/data/local/tmp/serve-emu-scrcpy-2a2a2a2a.jar"]);
    }),
  );
});

describe("Android scrcpy mirror lifecycle (Issue #1231)", () => {
  it.effect(
    "stops the host adb scrcpy process and device server on close and reports what it stopped",
    () =>
      Effect.gen(function* () {
        const { host, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [
            [
              4201,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d log_level=info audio=false tunnel_forward=true max_size=1280 max_fps=60`,
            ],
            [
              9999,
              `adb -s ${OTHER_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-abcdef01.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=abcdef01 log_level=info`,
            ],
          ],
          deviceProcesses: [
            [
              TV_SERIAL,
              [[7701, "app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60"]],
            ],
          ],
          forwards: [`${TV_SERIAL} tcp:27255 localabstract:scrcpy_1d08dd3d`],
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );

        const threadA = ThreadId.make("thread-velvet-a");
        yield* service.open({
          threadId: threadA,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          platform: "android",
        });

        const result = yield* service.close({
          threadId: threadA,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });

        expect(mirrorState.hostProcesses.has(4201)).toBe(false);
        expect(mirrorState.hostProcesses.has(9999)).toBe(true);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(7701)).toBe(false);
        expect(mirrorState.forwards).toEqual([]);
        expect(result).toEqual({
          closedSessions: [
            {
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              platform: "android",
              shutdown: false,
            },
          ],
          stoppedMirrors: [
            {
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              hostPids: [4201],
              devicePids: [7701],
            },
          ],
        });
      }),
  );

  it.effect(
    "stops an orphaned mirror when a later thread calls close without an open session",
    () =>
      Effect.gen(function* () {
        const { host, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [
            [
              5102,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60`,
            ],
          ],
          deviceProcesses: [
            [
              TV_SERIAL,
              [[8802, "app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60"]],
            ],
          ],
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );

        const laterThread = ThreadId.make("thread-later-b");
        const result = yield* service.close({
          threadId: laterThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });

        expect(mirrorState.hostProcesses.has(5102)).toBe(false);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8802)).toBe(false);
        expect(result).toEqual({
          closedSessions: [],
          stoppedMirrors: [
            {
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              hostPids: [5102],
              devicePids: [8802],
            },
          ],
        });
      }),
  );

  it.effect(
    "leaves the mirror running when another active thread still holds a session, and stops it when that holder is idle",
    () =>
      Effect.gen(function* () {
        const { host, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [
            [
              5201,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60`,
            ],
          ],
          deviceProcesses: [
            [
              TV_SERIAL,
              [[8901, "app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60"]],
            ],
          ],
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );

        const activeHolder = ThreadId.make("thread-active-holder");
        const laterThread = ThreadId.make("thread-later-caller");
        yield* service.open({
          threadId: activeHolder,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          platform: "android",
        });

        const whileActive = yield* service.close(
          { threadId: laterThread, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL },
          { isSessionIdle: () => Effect.succeed(false) },
        );
        expect(whileActive).toEqual({ closedSessions: [], stoppedMirrors: [] });
        expect(mirrorState.hostProcesses.has(5201)).toBe(true);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8901)).toBe(true);

        const onceIdle = yield* service.close(
          { threadId: laterThread, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL },
          { isSessionIdle: () => Effect.succeed(true) },
        );
        expect(mirrorState.hostProcesses.has(5201)).toBe(false);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8901)).toBe(false);
        expect(onceIdle).toEqual({
          closedSessions: [
            {
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              platform: "android",
              shutdown: false,
            },
          ],
          stoppedMirrors: [
            {
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              hostPids: [5201],
              devicePids: [8901],
            },
          ],
        });
      }),
  );

  it.effect("MCP device_close stops the orphaned mirror and reports stopped PIDs", () =>
    Effect.gen(function* () {
      const { host, mirrorState } = makeFakeAndroidHost({
        hostProcesses: [
          [
            5301,
            `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60`,
          ],
        ],
        deviceProcesses: [
          [
            TV_SERIAL,
            [[8951, "app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60"]],
          ],
        ],
      });

      const settingsLayer = yield* makeSettingsLayer;
      const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
        Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
      );
      const threadId = ThreadId.make("thread-mcp-closer");
      const client = McpSchema.McpServerClient.of({
        clientId: 1,
        clientCapabilities: {},
        clientInfo: { name: "mcp-test", version: "1.0.0" },
        protocolVersion: "2025-06-18",
        initializePayload: {
          protocolVersion: "2025-06-18",
          capabilities: {},
          clientInfo: { name: "mcp-test", version: "1.0.0" },
        },
        getClient: Effect.die("unused"),
      });

      const response = yield* McpServer.McpServer.pipe(
        Effect.flatMap((server) =>
          server.callTool({
            name: "device_close",
            arguments: { hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL },
          }),
        ),
        Effect.provideService(McpInvocationContext.McpInvocationContext, {
          environmentId: EnvironmentId.make("environment-mirror-test"),
          requestNamespace: "provider-session-mirror-test",
          thread: {
            threadId,
            providerSessionId: "provider-session-mirror-test",
            providerInstanceId: ProviderInstanceId.make("codex"),
          },
          client: undefined,
          capabilities: new Set<McpInvocationContext.McpCapability>(["device"]),
          issuedAt: 1,
        }),
        Effect.provideService(McpSchema.McpServerClient, client),
        Effect.scoped,
        Effect.provide(
          McpHttpServer.layerDeviceToolkit.pipe(
            Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
            Layer.provide(settingsLayer),
            Layer.provideMerge(McpToolAccessTestkit.liveThreadsLayer),
            Layer.provideMerge(Layer.succeed(DeviceService.DeviceService, service)),
            Layer.provide(
              Layer.mock(ProjectService.ProjectService)({
                getById: () => Effect.succeedNone,
              }),
            ),
            Layer.provide(
              Layer.mock(ThreadManagementService.ThreadManagementService)({
                getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id)),
              }),
            ),
            Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mirror-mcp-test-" })),
            Layer.provide(NodeServices.layer),
          ),
        ),
      );

      expect(response.isError).toBe(false);
      expect(mirrorState.hostProcesses.has(5301)).toBe(false);
      expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8951)).toBe(false);
      expect(response.structuredContent).toEqual({
        closedSessions: [],
        stoppedMirrors: [
          {
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            hostPids: [5301],
            devicePids: [8951],
          },
        ],
      });
    }),
  );
});
