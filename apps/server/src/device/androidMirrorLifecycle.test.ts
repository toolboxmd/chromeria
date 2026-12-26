import { describe, expect, it } from "@effect/vitest";
import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import { AuthSessionId, EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  DeviceHostId,
  DeviceId,
  LOCAL_DEVICE_HOST_ID,
  type DeviceSummary,
} from "@t3tools/contracts/device";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeWS from "@effect/platform-node/NodeWS";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerConfig from "../config.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as DeviceHost from "./DeviceHost.ts";
import * as DeviceHubProxy from "./DeviceHubProxy.ts";
import * as DeviceService from "./DeviceService.ts";
import {
  makeLocalMirrorRunner,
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
  readonly shutdowns: Array<{ id: string; platform: string }>;
}

const makeFakeAndroidHost = (initial: {
  readonly id?: DeviceHostId;
  readonly kind?: "local" | "ssh" | "eas" | "simlock";
  readonly label?: string;
  readonly hostProcesses?: ReadonlyArray<readonly [number, string]>;
  readonly deviceProcesses?: ReadonlyArray<
    readonly [string, ReadonlyArray<readonly [number, string]>]
  >;
  readonly forwards?: ReadonlyArray<string>;
  readonly ignoreSigtermHostPids?: ReadonlySet<number>;
  readonly ignoreSigtermDevicePids?: ReadonlySet<number>;
  readonly hasUpstream?: boolean;
  readonly onBoot?: (device: {
    readonly id: DeviceId;
    readonly name: string;
  }) => Effect.Effect<string>;
  readonly onAttach?: Effect.Effect<void>;
  readonly onShutdown?: () => void;
  readonly onScreenshot?: Effect.Effect<Uint8Array>;
  readonly devicesList?: () => ReadonlyArray<Omit<DeviceSummary, "hostId">>;
  readonly failProcessInspection?: () => boolean;
  readonly failDeviceInspection?: () => boolean;
}) => {
  const hostId = initial.id ?? LOCAL_DEVICE_HOST_ID;
  const hostKind = initial.kind ?? "local";
  const hostLabel = initial.label ?? "This machine";
  const mirrorState: FakeMirrorHostState = {
    hostProcesses: new Map(initial.hostProcesses ?? []),
    deviceProcesses: new Map(
      (initial.deviceProcesses ?? []).map(([serial, entries]) => [serial, new Map(entries)]),
    ),
    forwards: [...(initial.forwards ?? [])],
    removedJars: [],
    commands: [],
    shutdowns: [],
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
      if (
        initial.failProcessInspection?.() === true &&
        (command === "ps" || (command === "adb" && args[2] === "shell"))
      ) {
        return { code: 1, stdout: "", stderr: "transient inspection failure" };
      }
      if (initial.failDeviceInspection?.() === true && command === "adb" && args[2] === "shell") {
        return { code: 124, stdout: "", stderr: "adb shell timed out" };
      }
      if (args[0] === "-e" && args[1]?.includes("SERVE_EMU_FFMPEG")) {
        return { code: 0, stdout: " V..... libx264", stderr: "" };
      }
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
      list: Effect.sync(() => ({
        devices: initial.devicesList ? initial.devicesList() : [tv],
        detail: undefined,
      })),
      boot: (device) => (initial.onBoot ? initial.onBoot(device) : Effect.succeed(device.id)),
      attach: () => initial.onAttach ?? Effect.void,
      shutdown: (device) =>
        Effect.sync(() => {
          mirrorState.shutdowns.push({ id: device.id, platform: device.platform });
          initial.onShutdown?.();
        }),
      screenshot: () => initial.onScreenshot ?? Effect.succeed(new Uint8Array()),
    },
    run,
    helpers: { serveSimAxSettings: null, serveSimCli: null },
    ...(initial.hasUpstream ? { upstream: () => Effect.succeed(null) } : {}),
  };

  const host: DeviceHost.DeviceHost["Service"] = {
    id: hostId,
    label: hostLabel,
    summary: Effect.succeed({
      id: hostId,
      kind: hostKind,
      label: hostLabel,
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
  it("matches only hub-owned adb scrcpy processes for the exact serial and ignores standalone scrcpy or wrappers", () => {
    const psOutput = [
      ' 4201 "C:\\Program Files\\Android\\platform-tools\\adb.exe" -s 192.168.1.50:5555 shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60',
      " 4202 adb -s 192.168.1.50:55550 shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-aaaaaaaa.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=aaaaaaaa",
      " 4203 adb -s emulator-5554 shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-bbbbbbbb.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=bbbbbbbb",
      " 4204 rg -l com.genymobile.scrcpy.Server -s 192.168.1.50:5555",
      " 4205 adb -s 192.168.1.50:5555 logcat",
      " 4206 adb -s 192.168.1.50:5555 shell CLASSPATH=/data/local/tmp/scrcpy-server.jar app_process / com.genymobile.scrcpy.Server 3.1 scid=cccccccc max_fps=60",
      " 4207 python3 wrapper.py /usr/local/bin/adb -s 192.168.1.50:5555 shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-dddddddd.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=dddddddd",
      " 4208 /usr/bin/env adb -s 192.168.1.50:5555 shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-eeeeeeee.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=eeeeeeee",
    ].join("\n");

    expect(parseHostScrcpyProcesses(psOutput, TV_SERIAL)).toEqual([
      { pid: 4201, scid: "1d08dd3d" },
    ]);
  });

  it("matches only hub-owned on-device app_process invocations and ignores standalone scrcpy", () => {
    const output = [
      "7701 CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar /system/bin/app_process64 / com.genymobile.scrcpy.Server 4.0 scid=1D08DD3D max_fps=60",
      "7702 /system/bin/app_process64 / com.genymobile.scrcpy.Server 3.1 scid=cccccccc max_fps=60",
      "7703 /system/bin/sh -c for p in /proc/*; do echo com.genymobile.scrcpy.Server; done",
      "7704 app_process / com.example.OtherServer",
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
            [
              [
                8001,
                "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process64 / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60",
              ],
            ],
          ],
        ],
        ignoreSigtermHostPids: new Set([6001]),
        ignoreSigtermDevicePids: new Set([8001]),
      });

      const fiber = yield* Effect.forkChild(stopAndroidMirror(ready.run, TV_SERIAL));
      yield* TestClock.adjust("250 millis");
      yield* TestClock.adjust("250 millis");
      const summary = yield* Fiber.join(fiber);

      expect(summary).toEqual({ hostPids: [6001], devicePids: [8001], verified: true });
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

  it.effect(
    "stops an orphaned hub-owned device scrcpy server when no host adb process remains while leaving standalone scrcpy untouched",
    () =>
      Effect.gen(function* () {
        const { ready, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [
            [
              6050,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/scrcpy-server.jar app_process / com.genymobile.scrcpy.Server 3.1 scid=deadbeef max_fps=60`,
            ],
          ],
          deviceProcesses: [
            [
              TV_SERIAL,
              [
                [
                  8101,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-2a2a2a2a.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=2a2a2a2a max_fps=60",
                ],
                [8102, "app_process / com.genymobile.scrcpy.Server 3.1 scid=deadbeef max_fps=60"],
              ],
            ],
          ],
          forwards: [
            `${TV_SERIAL} tcp:27280 localabstract:scrcpy_2a2a2a2a`,
            `${TV_SERIAL} tcp:27281 localabstract:scrcpy_deadbeef`,
          ],
        });

        const summary = yield* stopAndroidMirror(ready.run, TV_SERIAL);

        expect(summary).toEqual({ hostPids: [], devicePids: [8101], verified: true });
        expect(mirrorState.hostProcesses.has(6050)).toBe(true);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8101)).toBe(false);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8102)).toBe(true);
        expect(mirrorState.forwards).toEqual([
          `${TV_SERIAL} tcp:27281 localabstract:scrcpy_deadbeef`,
        ]);
        expect(mirrorState.removedJars).toEqual(["/data/local/tmp/serve-emu-scrcpy-2a2a2a2a.jar"]);
      }),
  );

  it.effect(
    "does not report a PID as stopped when follow-up process inspection fails or the device goes offline",
    () =>
      Effect.gen(function* () {
        let psCalls = 0;
        let deviceListCalls = 0;
        const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
          Effect.sync(() => {
            if (command === "ps") {
              psCalls++;
              if (psCalls === 1) {
                return {
                  code: 0,
                  stdout: `  121 adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
                  stderr: "",
                };
              }
              return { code: 1, stdout: "", stderr: "ps failed" };
            }
            if (command === "kill") {
              return { code: 1, stdout: "", stderr: "operation not permitted" };
            }
            if (command === "adb" && args[2] === "shell" && args[3] !== "kill") {
              deviceListCalls++;
              if (deviceListCalls === 1) {
                return {
                  code: 0,
                  stdout:
                    "9001 CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d",
                  stderr: "",
                };
              }
              return { code: 1, stdout: "", stderr: "error: device offline" };
            }
            return { code: 1, stdout: "", stderr: "unexpected" };
          });

        const summary = yield* stopAndroidMirror(run, TV_SERIAL);
        expect(summary).toEqual({ hostPids: [], devicePids: [], verified: false });
      }),
  );

  it.effect(
    "uses Windows CIM inspection, taskkill, and LOCALAPPDATA/USERPROFILE SDK paths on win32 hosts",
    () =>
      Effect.gen(function* () {
        const winProcs = new Map<number, string>([
          [
            4101,
            `"C:\\Program Files\\Android\\platform-tools\\adb.exe" -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-3c3c3c3c.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=3c3c3c3c max_fps=60`,
          ],
        ]);
        const deviceProcs = new Map<number, string>([
          [
            8201,
            "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-3c3c3c3c.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=3c3c3c3c max_fps=60",
          ],
        ]);
        const commands: Array<{ command: string; args: ReadonlyArray<string> }> = [];
        const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
          Effect.sync(() => {
            commands.push({ command, args });
            if (command === "powershell.exe") {
              return {
                code: 0,
                stdout: [...winProcs.entries()].map(([pid, cmd]) => `${pid} ${cmd}`).join("\n"),
                stderr: "",
              };
            }
            if (command === "taskkill") {
              for (let i = 0; i < args.length; i++) {
                if (args[i] === "/PID" && args[i + 1]) {
                  winProcs.delete(Number(args[i + 1]));
                }
              }
              return { code: 0, stdout: "", stderr: "" };
            }
            if (command === "adb" && args[2] === "shell") {
              if (args[3] === "kill") {
                for (const pid of args
                  .slice(4)
                  .filter((arg) => /^\d+$/.test(arg))
                  .map(Number)) {
                  deviceProcs.delete(pid);
                }
                return { code: 0, stdout: "", stderr: "" };
              }
              if (args[3] === "rm") return { code: 0, stdout: "", stderr: "" };
              return {
                code: 0,
                stdout: [...deviceProcs.entries()].map(([pid, cmd]) => `${pid} ${cmd}`).join("\n"),
                stderr: "",
              };
            }
            return { code: 0, stdout: "", stderr: "" };
          });

        const summary = yield* stopAndroidMirror(run, TV_SERIAL, { hostPlatform: "win32" });
        expect(summary).toEqual({ hostPids: [4101], devicePids: [8201], verified: true });
        expect(winProcs.size).toBe(0);
        expect(deviceProcs.size).toBe(0);
        expect(commands.some((entry) => entry.command === "ps")).toBe(false);
        expect(commands.some((entry) => entry.command === "kill")).toBe(false);

        const seenEnvs: Array<NodeJS.ProcessEnv | undefined> = [];
        const runner = ProcessRunner.ProcessRunner.of({
          run: (input) =>
            Effect.sync(() => {
              seenEnvs.push(input.env);
              return {
                code: 0 as never,
                stdout: "",
                stderr: "",
                timedOut: false,
                stdoutTruncated: false,
                stderrTruncated: false,
                stdoutInvalidUtf8: false,
                stderrInvalidUtf8: false,
              };
            }),
        });
        const runWithLocalAppData = makeLocalMirrorRunner(runner, "win32", {
          LOCALAPPDATA: "C:\\Users\\alice\\AppData\\Local",
          Path: "C:\\Windows\\System32",
        });
        yield* runWithLocalAppData("adb", ["devices"]);
        expect(seenEnvs[0]?.PATH).toContain(
          "C:\\Users\\alice\\AppData\\Local\\Android\\Sdk\\platform-tools",
        );
        expect(seenEnvs[0]?.Path).toContain(
          "C:\\Users\\alice\\AppData\\Local\\Android\\Sdk\\platform-tools",
        );

        const runWithUserProfile = makeLocalMirrorRunner(runner, "win32", {
          USERPROFILE: "C:\\Users\\bob",
          PATH: "C:\\Windows\\System32",
        });
        yield* runWithUserProfile("adb", ["devices"]);
        expect(seenEnvs[1]?.PATH).toContain(
          "C:\\Users\\bob\\AppData\\Local\\Android\\Sdk\\platform-tools",
        );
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
              [
                [
                  7701,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60",
                ],
              ],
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
              [
                [
                  8802,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60",
                ],
              ],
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
    "preserves user-opened Device Panel sessions across idle close, agent reopen, and cross-thread shutdown",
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
              [
                [
                  8901,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60",
                ],
              ],
            ],
          ],
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );

        const userThread = ThreadId.make("thread-user-panel");
        const agentThread = ThreadId.make("thread-agent-holder");
        const laterThread = ThreadId.make("thread-later-caller");

        // User-opened Device Panel session stays user-owned even if an agent reopens in that thread.
        yield* service.open({
          threadId: userThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          platform: "android",
        });
        yield* service.open(
          {
            threadId: userThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        expect(yield* service.closeIdleAgentSessions(userThread, Effect.succeed(true))).toEqual({
          closedSessions: [],
          stoppedMirrors: [],
        });

        // Cross-thread idle close and cross-thread shutdown must not close or power off the user panel.
        yield* service.open(
          {
            threadId: agentThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const crossThreadShutdown = yield* service
          .close(
            {
              threadId: laterThread,
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              shutdown: true,
            },
            { isSessionIdle: () => Effect.succeed(true) },
          )
          .pipe(Effect.flip);
        expect(crossThreadShutdown.message).toContain("no shutdown was attempted");
        expect(mirrorState.shutdowns).toEqual([]);
        expect(yield* service.sessionsForThread(userThread)).toHaveLength(1);
        expect(mirrorState.hostProcesses.has(5201)).toBe(true);

        // Once the user closes their panel session, an agent-opened session is protected while active
        // and retired when idle.
        yield* service.close({
          threadId: userThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });
        expect(mirrorState.hostProcesses.has(5201)).toBe(true);

        const whileAgentActive = yield* service.close(
          { threadId: laterThread, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL },
          { isSessionIdle: () => Effect.succeed(false) },
        );
        expect(whileAgentActive).toEqual({ closedSessions: [], stoppedMirrors: [] });
        expect(mirrorState.hostProcesses.has(5201)).toBe(true);

        const onceAgentIdle = yield* service.close(
          { threadId: laterThread, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL },
          { isSessionIdle: () => Effect.succeed(true) },
        );
        expect(mirrorState.hostProcesses.has(5201)).toBe(false);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8901)).toBe(false);
        expect(onceAgentIdle).toEqual({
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

  it.effect(
    "serializes closeIdleAgentSessions behind an in-flight agent open so the last run-end event is not lost",
    () =>
      Effect.gen(function* () {
        const attachStarted = yield* Deferred.make<void>();
        const allowAttachFinish = yield* Deferred.make<void>();
        const { host, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [
            [
              5401,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60`,
            ],
          ],
          deviceProcesses: [
            [
              TV_SERIAL,
              [
                [
                  9401,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60",
                ],
              ],
            ],
          ],
          onAttach: Deferred.succeed(attachStarted, undefined).pipe(
            Effect.andThen(Deferred.await(allowAttachFinish)),
          ),
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );

        const threadId = ThreadId.make("thread-racing-open");
        const openFiber = yield* Effect.forkChild(
          service.open(
            {
              threadId,
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              platform: "android",
            },
            { openedByAgent: true },
          ),
        );
        yield* Deferred.await(attachStarted);

        const cleanupFiber = yield* Effect.forkChild(
          service.closeIdleAgentSessions(threadId, Effect.succeed(true)),
        );
        yield* Deferred.succeed(allowAttachFinish, undefined);
        yield* Fiber.join(openFiber);
        const result = yield* Fiber.join(cleanupFiber);

        expect(yield* service.sessionsForThread(threadId)).toEqual([]);
        expect(mirrorState.hostProcesses.has(5401)).toBe(false);
        expect(result.closedSessions).toHaveLength(1);
        expect(result.stoppedMirrors).toEqual([
          {
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            hostPids: [5401],
            devicePids: [9401],
          },
        ]);
      }),
  );

  it.effect(
    "does not automatically retire upstream cloud leases on run end so explicit shutdown still stops them",
    () =>
      Effect.gen(function* () {
        const easHostId = DeviceHostId.make("eas:test-project");
        const { host, mirrorState } = makeFakeAndroidHost({
          id: easHostId,
          kind: "eas",
          label: "Expo Simulators",
          hasUpstream: true,
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );

        const threadId = ThreadId.make("thread-eas-lease");
        yield* service.open(
          {
            threadId,
            hostId: easHostId,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );

        const autoClose = yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        expect(autoClose).toEqual({ closedSessions: [], stoppedMirrors: [] });
        expect(yield* service.sessionsForThread(threadId)).toHaveLength(1);

        const otherThread = ThreadId.make("thread-other-eas-closer");
        const crossThreadShutdown = yield* service
          .close(
            {
              threadId: otherThread,
              hostId: easHostId,
              deviceId: TV_SERIAL,
              shutdown: true,
            },
            { isSessionIdle: () => Effect.succeed(true) },
          )
          .pipe(Effect.flip);
        expect(crossThreadShutdown.message).toContain("no shutdown was attempted");
        expect(mirrorState.shutdowns).toEqual([]);
        expect(yield* service.sessionsForThread(threadId)).toHaveLength(1);

        const explicitShutdown = yield* service.close({
          threadId,
          hostId: easHostId,
          deviceId: TV_SERIAL,
          shutdown: true,
        });
        expect(explicitShutdown.closedSessions).toHaveLength(1);
        expect(mirrorState.shutdowns).toEqual([{ id: TV_SERIAL, platform: "android" }]);
      }),
  );

  it.effect("stops mirrors before emulator shutdown while the device is still online", () =>
    Effect.gen(function* () {
      let poweredOff = false;
      const { host } = makeFakeAndroidHost({
        hostProcesses: [
          [
            5830,
            `adb -s ${OTHER_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
          ],
        ],
        deviceProcesses: [
          [
            OTHER_SERIAL,
            [
              [
                9830,
                "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d",
              ],
            ],
          ],
        ],
        devicesList: () => [
          {
            id: OTHER_SERIAL,
            name: "Pixel Emulator",
            platform: "android",
            version: "Android 15",
            booted: !poweredOff,
            physical: false,
          },
        ],
        onShutdown: () => {
          poweredOff = true;
        },
        failProcessInspection: () => poweredOff,
      });

      const settingsLayer = yield* makeSettingsLayer;
      const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
        Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
      );

      const threadId = ThreadId.make("thread-shutdown-stops-before-poweroff");
      yield* service.open(
        {
          threadId,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: OTHER_SERIAL,
          platform: "android",
        },
        { openedByAgent: true },
      );
      const closed = yield* service.close({
        threadId,
        hostId: LOCAL_DEVICE_HOST_ID,
        deviceId: OTHER_SERIAL,
        shutdown: true,
      });
      expect(poweredOff).toBe(true);
      expect(closed.stoppedMirrors).toEqual([
        {
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: OTHER_SERIAL,
          hostPids: [5830],
          devicePids: [9830],
        },
      ]);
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
            [
              [
                8951,
                "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d max_fps=60",
              ],
            ],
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

  it.effect(
    "MCP device_close rejects an ambiguous deviceId across hosts without stopping either mirror",
    () =>
      Effect.gen(function* () {
        const sshHostId = DeviceHostId.make("ssh:remote-mac");
        const local = makeFakeAndroidHost({
          id: LOCAL_DEVICE_HOST_ID,
          kind: "local",
          label: "Local Mac",
          hostProcesses: [
            [
              5501,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
            ],
          ],
        });
        const remote = makeFakeAndroidHost({
          id: sshHostId,
          kind: "ssh",
          label: "Remote Mac",
          hostProcesses: [
            [
              5502,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-2d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=2d08dd3d`,
            ],
          ],
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(
          new Map([
            [local.host.id, local.host],
            [remote.host.id, remote.host],
          ]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));
        yield* service.list;

        const threadId = ThreadId.make("thread-mcp-ambiguous");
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
              arguments: { deviceId: TV_SERIAL },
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
              Layer.provide(
                ServerConfig.layerTest(process.cwd(), { prefix: "t3-mirror-ambiguous-test-" }),
              ),
              Layer.provide(NodeServices.layer),
            ),
          ),
        );

        expect(response.isError).toBe(true);
        expect(local.mirrorState.hostProcesses.has(5501)).toBe(true);
        expect(remote.mirrorState.hostProcesses.has(5502)).toBe(true);
      }),
  );

  it.effect(
    "stops a mirror lazily started by an in-flight screenshot that finishes after close returns",
    () =>
      Effect.gen(function* () {
        const screenshotStarted = yield* Deferred.make<void>();
        const finishScreenshot = yield* Deferred.make<void>();
        const minimalPng = new Uint8Array([
          0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44,
          0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1f,
          0x15, 0xc4, 0x89, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
        ]);
        const { host, mirrorState } = makeFakeAndroidHost({
          onScreenshot: Deferred.succeed(screenshotStarted, undefined).pipe(
            Effect.andThen(Deferred.await(finishScreenshot)),
            Effect.tap(() =>
              Effect.sync(() => {
                mirrorState.hostProcesses.set(
                  5950,
                  `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
                );
              }),
            ),
            Effect.as(minimalPng),
          ),
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );
        const threadId = ThreadId.make("thread-cold-screenshot");
        yield* service.open(
          { threadId, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL, platform: "android" },
          { openedByAgent: true },
        );

        const shotFiber = yield* Effect.forkChild(
          service.screenshot({ hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL }),
        );
        yield* Deferred.await(screenshotStarted);

        yield* service.close({ threadId, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL });
        yield* Deferred.succeed(finishScreenshot, undefined);
        yield* Fiber.join(shotFiber);

        expect(yield* service.sessionsForThread(threadId)).toEqual([]);
        expect(mirrorState.hostProcesses.has(5950)).toBe(false);
      }),
  );

  it.effect(
    "stops an Android mirror warmed during boot when open is interrupted before session publication",
    () =>
      Effect.gen(function* () {
        const warmupStarted = yield* Deferred.make<void>();
        const avdId = DeviceId.make("Pixel_9_Pro");
        let booted = false;
        const { host, mirrorState } = makeFakeAndroidHost({
          devicesList: () => [
            {
              id: booted ? OTHER_SERIAL : avdId,
              name: "Pixel 9 Pro",
              platform: "android",
              version: "Android 15",
              booted,
              physical: false,
            },
          ],
          onBoot: () =>
            Effect.sync(() => {
              booted = true;
              mirrorState.hostProcesses.set(
                5951,
                `adb -s ${OTHER_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
              );
            }).pipe(
              Effect.andThen(Deferred.succeed(warmupStarted, undefined)),
              Effect.andThen(Effect.never),
            ),
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );
        const threadId = ThreadId.make("thread-interrupted-boot");
        const openFiber = yield* Effect.forkChild(
          service.open(
            { threadId, hostId: LOCAL_DEVICE_HOST_ID, deviceId: avdId, platform: "android" },
            { openedByAgent: true },
          ),
        );
        yield* Deferred.await(warmupStarted);
        yield* Fiber.interrupt(openFiber);

        expect(yield* service.sessionsForThread(threadId)).toEqual([]);
        expect(mirrorState.hostProcesses.has(5951)).toBe(false);
      }),
  );

  it.effect(
    "retains an idle agent session when Wi-Fi adb inspection times out so a later retry stops the orphaned server",
    () =>
      Effect.gen(function* () {
        let deviceTimedOut = true;
        const { host, mirrorState } = makeFakeAndroidHost({
          deviceProcesses: [
            [
              TV_SERIAL,
              [
                [
                  9950,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d",
                ],
              ],
            ],
          ],
          failDeviceInspection: () => deviceTimedOut,
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );
        const threadId = ThreadId.make("thread-adb-timeout");
        yield* service.open(
          { threadId, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL, platform: "android" },
          { openedByAgent: true },
        );

        const first = yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        expect(first).toEqual({ closedSessions: [], stoppedMirrors: [] });
        expect(yield* service.sessionsForThread(threadId)).toHaveLength(1);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(9950)).toBe(true);

        deviceTimedOut = false;
        const retried = yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        expect(yield* service.sessionsForThread(threadId)).toEqual([]);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(9950)).toBe(false);
        expect(retried).toEqual({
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
              hostPids: [],
              devicePids: [9950],
            },
          ],
        });
      }),
  );

  it.effect(
    "defers idle retirement while an Android viewer stream handshake is in flight and stops its mirror once connected",
    () =>
      Effect.gen(function* () {
        const settingsLayer = yield* makeSettingsLayer;
        const streamHost = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [[TV_SERIAL, []]],
        });
        const streamService = yield* DeviceService.makeWithHosts(
          new Map([[streamHost.host.id, streamHost.host]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));
        const streamThread = ThreadId.make("thread-panel-stream-race");
        yield* streamService.open(
          {
            threadId: streamThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const handshakeStarted = yield* Deferred.make<void>();
        const releaseHandshake = yield* Deferred.make<void>();
        const handshakeDone = yield* Deferred.make<void>();
        const streamFiber = yield* Effect.forkChild(
          streamService.trackAndroidMirrorStream!(
            LOCAL_DEVICE_HOST_ID,
            TV_SERIAL,
            ({ sessionEnded, trackHandshake, confirmStartup }) =>
              Effect.gen(function* () {
                yield* trackHandshake(
                  Deferred.succeed(handshakeStarted, undefined).pipe(
                    Effect.andThen(Deferred.await(releaseHandshake)),
                    Effect.andThen(
                      Effect.sync(() => {
                        streamHost.mirrorState.hostProcesses.set(
                          85,
                          `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-85858585.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=85858585`,
                        );
                      }),
                    ),
                  ),
                );
                confirmStartup();
                yield* Deferred.succeed(handshakeDone, undefined);
                yield* sessionEnded;
              }),
          ),
        );
        yield* Deferred.await(handshakeStarted);
        const deferredIdle = yield* streamService.closeIdleAgentSessions(
          streamThread,
          Effect.succeed(true),
        );
        expect(deferredIdle.closedSessions).toEqual([]);
        expect(yield* streamService.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(
          true,
        );
        yield* Deferred.succeed(releaseHandshake, undefined);
        yield* Deferred.await(handshakeDone);
        const retiredAfterHandshake = yield* streamService.closeIdleAgentSessions(
          streamThread,
          Effect.succeed(true),
        );
        yield* Fiber.join(streamFiber);
        expect(retiredAfterHandshake.closedSessions).toHaveLength(1);
        expect(streamHost.mirrorState.hostProcesses.has(85)).toBe(false);
        expect(yield* streamService.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(
          false,
        );
      }),
  );

  it.effect(
    "DeviceHubProxy closes rawUpstream before trackAndroidMirrorStream releases and tracks confirmStartup accurately",
    () =>
      Effect.gen(function* () {
        let sendInitialFrame = true;
        const confirmedStates: boolean[] = [];
        const hubConnected = Promise.withResolvers<void>();
        let currentSessionEnded = yield* Deferred.make<void>();
        let currentUpstreamClosed = Promise.withResolvers<void>();
        let currentCleanupDone = yield* Deferred.make<void>();

        const hub = yield* Effect.acquireRelease(
          Effect.sync(() => new NodeWS.WebSocketServer({ host: "127.0.0.1", port: 0 })),
          (server) =>
            Effect.promise(
              () =>
                new Promise<void>((resolve) => {
                  for (const client of server.clients) client.terminate();
                  server.close(() => resolve());
                }),
            ),
        );
        if (!hub.address()) {
          yield* Effect.promise(
            () => new Promise<void>((resolve) => hub.once("listening", resolve)),
          );
        }
        const address = hub.address();
        if (typeof address !== "object" || !address) throw new Error("Missing hub port");
        let secondConnected = Promise.withResolvers<void>();
        let connectionCount = 0;
        hub.on("connection", (socket) => {
          connectionCount++;
          const closed = currentUpstreamClosed;
          socket.once("close", closed.resolve);
          if (sendInitialFrame) {
            socket.send(Uint8Array.of(0x01, 0x02));
          }
          if (connectionCount === 1) {
            hubConnected.resolve();
          } else {
            secondConnected.resolve();
          }
        });

        const services = yield* Layer.build(
          HttpRouter.serve(DeviceHubProxy.layer, { disableListenLog: true }).pipe(
            Layer.provideMerge(NodeHttpServer.layerTest),
            Layer.provide(
              Layer.mock(SessionStore.SessionStore, {
                cookieName: "test",
                legacyCookieName: undefined,
                awaitInvalidation: () => Effect.never,
              }),
            ),
            Layer.provide(
              Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
                authenticateWebSocketUpgrade: () =>
                  Effect.succeed({
                    sessionId: AuthSessionId.make("test"),
                    subject: "test",
                    method: "bearer-access-token",
                    scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
                  }),
              } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
            ),
            Layer.provide(
              Layer.mock(DeviceService.DeviceService)({
                currentReadiness: () =>
                  Effect.succeed({
                    hostId: LOCAL_DEVICE_HOST_ID,
                    hub: { origin: `http://127.0.0.1:${address.port}` },
                  } as DeviceService.DeviceReadiness),
                trackAndroidMirrorStream: (_hostId, _deviceId, run) => {
                  let confirmed = false;
                  const ended = currentSessionEnded;
                  const upstreamClosed = currentUpstreamClosed.promise;
                  const cleanupDone = currentCleanupDone;
                  return Effect.acquireUseRelease(
                    Effect.void,
                    () =>
                      run({
                        sessionEnded: Deferred.await(ended),
                        trackHandshake: (effect) => effect,
                        confirmStartup: () => {
                          confirmed = true;
                        },
                      }),
                    // Awaiting upstreamClosed INSIDE trackAndroidMirrorStream's release proves
                    // rawUpstream is closed before release runs (outer-scope release would deadlock).
                    () =>
                      Effect.promise(() => upstreamClosed).pipe(
                        Effect.andThen(
                          Effect.sync(() => {
                            confirmedStates.push(confirmed);
                          }),
                        ),
                        Effect.andThen(Deferred.succeed(cleanupDone, undefined)),
                      ),
                  );
                },
              }),
            ),
          ),
        );
        const origin = HttpServer.formatAddress(
          Context.get(services, HttpServer.HttpServer).address,
        ).replace(/^http/, "ws");

        // Subcase A: hub sends a frame after 101 -> confirmStartup called, and rawUpstream closes before cleanup.
        const firstFrame = Promise.withResolvers<void>();
        const client1 = yield* Effect.acquireRelease(
          Effect.sync(
            () =>
              new WebSocket(
                `${origin}/api/device-hub/vendor/serve-emu/ws?device=${encodeURIComponent(OTHER_SERIAL)}&wsTicket=test`,
              ),
          ),
          (socket) => Effect.sync(() => socket.close()),
        );
        client1.addEventListener("message", () => firstFrame.resolve(), { once: true });
        yield* Effect.promise(() => hubConnected.promise);
        yield* Effect.promise(() => firstFrame.promise);
        yield* Deferred.succeed(currentSessionEnded, undefined);
        yield* Deferred.await(currentCleanupDone);
        expect(confirmedStates).toEqual([true]);

        // Subcase B: hub accepts 101 but router.ensure never sends a frame before sessionEnded ->
        // confirmStartup stays false and rawUpstream still closes before cleanup.
        sendInitialFrame = false;
        currentSessionEnded = yield* Deferred.make<void>();
        currentUpstreamClosed = Promise.withResolvers<void>();
        currentCleanupDone = yield* Deferred.make<void>();
        secondConnected = Promise.withResolvers<void>();
        const client2Opened = Promise.withResolvers<void>();
        const client2 = yield* Effect.acquireRelease(
          Effect.sync(
            () =>
              new WebSocket(
                `${origin}/api/device-hub/vendor/serve-emu/ws?device=${encodeURIComponent(OTHER_SERIAL)}&wsTicket=test`,
              ),
          ),
          (socket) => Effect.sync(() => socket.close()),
        );
        client2.addEventListener("open", () => client2Opened.resolve(), { once: true });
        yield* Effect.promise(() => secondConnected.promise);
        yield* Effect.promise(() => client2Opened.promise);
        yield* Deferred.succeed(currentSessionEnded, undefined);
        yield* Deferred.await(currentCleanupDone);
        expect(confirmedStates).toEqual([true, false]);
      }),
  );
});
