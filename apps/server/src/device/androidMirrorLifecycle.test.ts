import { describe, expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSessionId,
  DeviceHostId,
  DeviceId,
  DeviceOperationError,
  EnvironmentId,
  LOCAL_DEVICE_HOST_ID,
  ProviderInstanceId,
  ThreadId,
  type DeviceSummary,
} from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeWS from "@effect/platform-node/NodeWS";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import { HttpClient, HttpClientResponse, HttpRouter, HttpServer } from "effect/http";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as TestClock from "effect/testing/TestClock";
import { McpSchema, McpServer } from "effect/ai";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerConfig from "../config.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpRequestReceipts from "../mcp/McpRequestReceipts.ts";
import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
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
  readonly onAttach?: Effect.Effect<void>;
  readonly onShutdown?: () => void;
  readonly onScreenshot?: Effect.Effect<Uint8Array>;
  readonly hubOrigin?: string;
  readonly devicesList?: () => ReadonlyArray<Omit<DeviceSummary, "hostId">>;
  readonly failProcessInspection?: () => boolean;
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
    hub: { origin: initial.hubOrigin ?? "http://hub.test" },
    devices: {
      list: Effect.sync(() => ({
        devices: initial.devicesList ? initial.devicesList() : [tv],
        detail: undefined,
      })),
      boot: (device) => Effect.succeed(device.id),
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
      " 4209 1 /usr/bin/python3 scripts/fake/adb -s 192.168.1.50:5555 shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-ffffffff.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=ffffffff",
    ].join("\n");

    expect(parseHostScrcpyProcesses(psOutput, TV_SERIAL)).toEqual([
      { pid: 4201, scid: "1d08dd3d" },
    ]);
  });

  it("excludes serve-emu mirrors owned by another live expo-device-hub environment", () => {
    const psOutput = [
      " 1000 1 node /t3/tools/expo-device-hub/0.26.1/node_modules/expo-device-hub/dist/server/cli.mjs --port 4100",
      " 2000 1 node /t3/tools/expo-device-hub/0.26.1/node_modules/expo-device-hub/dist/server/cli.mjs --port 4200",
      ` 4101 1000 adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-11111111.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=11111111`,
      ` 4201 2000 adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-22222222.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=22222222`,
    ].join("\n");

    expect(parseHostScrcpyProcesses(psOutput, TV_SERIAL, { ownerHubPort: 4100 })).toEqual([
      { pid: 4101, scid: "11111111" },
    ]);
  });

  it("matches only hub-owned on-device app_process invocations and ignores standalone scrcpy", () => {
    const output = [
      "7701 CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar /system/bin/app_process64 / com.genymobile.scrcpy.Server 4.0 scid=1D08DD3D max_fps=60",
      "7702 /system/bin/app_process64 / com.genymobile.scrcpy.Server 4.0 scid=2b2b2b2b max_fps=60",
      "7703 /system/bin/app_process64 / com.genymobile.scrcpy.Server 3.1 scid=cccccccc max_fps=60",
      "7704 /system/bin/sh -c for p in /proc/*; do echo com.genymobile.scrcpy.Server; done",
      "7705 app_process / com.example.OtherServer",
    ].join("\n");

    expect(parseDeviceScrcpyProcesses(output)).toEqual([{ pid: 7701, scid: "1d08dd3d" }]);
    expect(
      parseDeviceScrcpyProcesses(output, {
        allowedHostScids: new Set(["2b2b2b2b"]),
        allowedForwardScids: new Set(["1d08dd3d"]),
      }),
    ).toEqual([
      { pid: 7701, scid: "1d08dd3d" },
      { pid: 7702, scid: "2b2b2b2b" },
    ]);
    // Another computer's serve-emu mirror (neither in this host's ps nor adb forward --list) is skipped.
    expect(
      parseDeviceScrcpyProcesses(output, {
        allowedHostScids: new Set(),
        allowedForwardScids: new Set(),
      }),
    ).toEqual([]);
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
    "stops an orphaned hub-owned device scrcpy server tied to this host while leaving standalone and another computer's Wi-Fi serve-emu mirrors untouched",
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
                [
                  8103,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-bbbbbbbb.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=bbbbbbbb max_fps=60",
                ],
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
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8103)).toBe(true);
        expect(mirrorState.forwards).toEqual([
          `${TV_SERIAL} tcp:27281 localabstract:scrcpy_deadbeef`,
        ]);
        expect(mirrorState.removedJars).toEqual(["/data/local/tmp/serve-emu-scrcpy-2a2a2a2a.jar"]);

        // A remaining standalone forward checks the device without touching standalone or another
        // computer's Wi-Fi serve-emu mirror; once no local forwards remain, no adb shell scan runs.
        const withStandaloneForward = yield* stopAndroidMirror(ready.run, TV_SERIAL);
        expect(withStandaloneForward).toEqual({ hostPids: [], devicePids: [], verified: true });
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8102)).toBe(true);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8103)).toBe(true);

        mirrorState.forwards.length = 0;
        const commandsBefore = mirrorState.commands.length;
        const withoutLocalForwards = yield* stopAndroidMirror(ready.run, TV_SERIAL);
        expect(withoutLocalForwards).toEqual({ hostPids: [], devicePids: [], verified: true });
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8103)).toBe(true);
        expect(
          mirrorState.commands
            .slice(commandsBefore)
            .some((entry) => entry.command === "adb" && entry.args[2] === "shell"),
        ).toBe(false);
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
        expect(summary).toEqual({
          hostPids: [],
          devicePids: [],
          verified: false,
          unconfirmedScids: ["1d08dd3d"],
        });
      }),
  );

  it.effect(
    "stops only this hub's mirror when two environments share a host and Android device",
    () =>
      Effect.gen(function* () {
        const hostLines = new Map<number, { ppid: number; cmd: string }>([
          [
            1000,
            {
              ppid: 1,
              cmd: "node /t3/tools/expo-device-hub/0.26.1/node_modules/expo-device-hub/dist/server/cli.mjs --port 4100",
            },
          ],
          [
            2000,
            {
              ppid: 1,
              cmd: "node /t3/tools/expo-device-hub/0.26.1/node_modules/expo-device-hub/dist/server/cli.mjs --port 4200",
            },
          ],
          [
            4101,
            {
              ppid: 1000,
              cmd: `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-11111111.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=11111111`,
            },
          ],
          [
            4201,
            {
              ppid: 2000,
              cmd: `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-22222222.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=22222222`,
            },
          ],
        ]);
        const deviceProcs = new Map<number, string>([
          [
            9101,
            "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-11111111.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=11111111",
          ],
          [
            9201,
            "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-22222222.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=22222222",
          ],
        ]);
        const forwards = [
          `${TV_SERIAL} tcp:27251 localabstract:scrcpy_11111111`,
          `${TV_SERIAL} tcp:27252 localabstract:scrcpy_22222222`,
        ];
        const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
          Effect.sync(() => {
            if (command === "ps") {
              return {
                code: 0,
                stdout: [...hostLines.entries()]
                  .map(([pid, entry]) => `${pid} ${entry.ppid} ${entry.cmd}`)
                  .join("\n"),
                stderr: "",
              };
            }
            if (command === "kill") {
              for (const pid of args.filter((arg) => /^\d+$/.test(arg)).map(Number)) {
                hostLines.delete(pid);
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
            if (command === "adb" && args[2] === "forward" && args[3] === "--list") {
              return { code: 0, stdout: forwards.join("\n"), stderr: "" };
            }
            if (command === "adb" && args[2] === "forward" && args[3] === "--remove") {
              const idx = forwards.findIndex((line) => line.includes(args[4]!));
              if (idx >= 0) forwards.splice(idx, 1);
              return { code: 0, stdout: "", stderr: "" };
            }
            return { code: 0, stdout: "", stderr: "" };
          });

        const summary = yield* stopAndroidMirror(run, TV_SERIAL, { ownerHubPort: 4100 });
        expect(summary).toEqual({ hostPids: [4101], devicePids: [9101], verified: true });
        expect(hostLines.has(4101)).toBe(false);
        expect(hostLines.has(4201)).toBe(true);
        expect(deviceProcs.has(9101)).toBe(false);
        expect(deviceProcs.has(9201)).toBe(true);
        expect(forwards).toEqual([`${TV_SERIAL} tcp:27252 localabstract:scrcpy_22222222`]);

        // Without a known owner hub PID/port, a remaining live hub's mirror is neither killed nor marked verified.
        const unresolved = yield* stopAndroidMirror(run, TV_SERIAL);
        expect(unresolved).toEqual({ hostPids: [], devicePids: [], verified: false });
        expect(hostLines.has(4201)).toBe(true);
        expect(deviceProcs.has(9201)).toBe(true);
      }),
  );

  it.effect(
    "does not kill another live hub's mirror started between host snapshot and forward or device scan",
    () =>
      Effect.gen(function* () {
        // Case 1: other hub starts mirror (forward + adb + device PID 900) between listHost #1 and listForwards.
        let psCalls = 0;
        const hostLines = new Map<number, { ppid: number; cmd: string }>([
          [
            1000,
            {
              ppid: 1,
              cmd: "node /t3/tools/expo-device-hub/0.26.1/node_modules/expo-device-hub/dist/server/cli.mjs --port 4100",
            },
          ],
          [
            2000,
            {
              ppid: 1,
              cmd: "node /t3/tools/expo-device-hub/0.26.1/node_modules/expo-device-hub/dist/server/cli.mjs --port 4200",
            },
          ],
        ]);
        const deviceProcs = new Map<number, string>();
        const forwards: Array<string> = [];
        const killedDevicePids: Array<number> = [];

        const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
          Effect.sync(() => {
            if (command === "ps") {
              psCalls++;
              return {
                code: 0,
                stdout: [...hostLines.entries()]
                  .map(([pid, entry]) => `${pid} ${entry.ppid} ${entry.cmd}`)
                  .join("\n"),
                stderr: "",
              };
            }
            if (command === "adb" && args[2] === "forward" && args[3] === "--list") {
              if (psCalls === 1 && !hostLines.has(4299)) {
                hostLines.set(4299, {
                  ppid: 2000,
                  cmd: `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-99999999.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=99999999`,
                });
                deviceProcs.set(
                  900,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-99999999.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=99999999",
                );
                forwards.push(`${TV_SERIAL} tcp:27299 localabstract:scrcpy_99999999`);
              }
              return { code: 0, stdout: forwards.join("\n"), stderr: "" };
            }
            if (command === "adb" && args[2] === "shell") {
              if (args[3] === "kill") {
                for (const pid of args
                  .slice(4)
                  .filter((arg) => /^\d+$/.test(arg))
                  .map(Number)) {
                  killedDevicePids.push(pid);
                  deviceProcs.delete(pid);
                }
                return { code: 0, stdout: "", stderr: "" };
              }
              return {
                code: 0,
                stdout: [...deviceProcs.entries()].map(([pid, cmd]) => `${pid} ${cmd}`).join("\n"),
                stderr: "",
              };
            }
            return { code: 0, stdout: "", stderr: "" };
          });

        const summary = yield* stopAndroidMirror(run, TV_SERIAL, { ownerHubPort: 4100 });
        expect(summary).toEqual({ hostPids: [], devicePids: [], verified: true });
        expect(killedDevicePids).toEqual([]);
        expect(deviceProcs.has(900)).toBe(true);

        // Case 2: other hub creates forward first, then spawns adb + device PID 901 before device kill.
        hostLines.delete(4299);
        deviceProcs.clear();
        forwards.length = 0;
        forwards.push(`${TV_SERIAL} tcp:27300 localabstract:scrcpy_88888888`);
        let deviceScans = 0;
        const runDelayedAdb: DeviceHost.DeviceHostReady["run"] = (command, args) =>
          Effect.sync(() => {
            if (command === "ps") {
              return {
                code: 0,
                stdout: [...hostLines.entries()]
                  .map(([pid, entry]) => `${pid} ${entry.ppid} ${entry.cmd}`)
                  .join("\n"),
                stderr: "",
              };
            }
            if (command === "adb" && args[2] === "forward" && args[3] === "--list") {
              return { code: 0, stdout: forwards.join("\n"), stderr: "" };
            }
            if (command === "adb" && args[2] === "shell") {
              if (args[3] === "kill") {
                for (const pid of args
                  .slice(4)
                  .filter((arg) => /^\d+$/.test(arg))
                  .map(Number)) {
                  killedDevicePids.push(pid);
                  deviceProcs.delete(pid);
                }
                return { code: 0, stdout: "", stderr: "" };
              }
              deviceScans++;
              if (deviceScans === 1) {
                hostLines.set(4300, {
                  ppid: 2000,
                  cmd: `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-88888888.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=88888888`,
                });
                deviceProcs.set(
                  901,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-88888888.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=88888888",
                );
              }
              return {
                code: 0,
                stdout: [...deviceProcs.entries()].map(([pid, cmd]) => `${pid} ${cmd}`).join("\n"),
                stderr: "",
              };
            }
            return { code: 0, stdout: "", stderr: "" };
          });

        const delayedSummary = yield* stopAndroidMirror(runDelayedAdb, TV_SERIAL, {
          ownerHubPort: 4100,
        });
        expect(delayedSummary).toEqual({ hostPids: [], devicePids: [], verified: true });
        expect(killedDevicePids).toEqual([]);
        expect(deviceProcs.has(901)).toBe(true);
      }),
  );

  it.effect(
    "makeLocalMirrorRunner includes Windows LOCALAPPDATA and USERPROFILE Android SDK platform-tools",
    () =>
      Effect.gen(function* () {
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

  it.effect("refuses to signal any on-device mirror when initial host inspection fails", () =>
    Effect.gen(function* () {
      const commands: Array<{ command: string; args: ReadonlyArray<string> }> = [];
      const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
        Effect.sync(() => {
          commands.push({ command, args });
          if (command === "ps") {
            return { code: 1, stdout: "", stderr: "ps unavailable" };
          }
          return {
            code: 0,
            stdout:
              "9201 CLASSPATH=/data/local/tmp/serve-emu-scrcpy-22222222.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=22222222",
            stderr: "",
          };
        });

      const summary = yield* stopAndroidMirror(run, TV_SERIAL);
      expect(summary).toEqual({ hostPids: [], devicePids: [], verified: false });
      expect(commands.some((entry) => entry.command === "adb")).toBe(false);
    }),
  );

  it.effect(
    "uses Windows CIM inspection and taskkill on win32 hosts without touching foreign mirrors or POSIX commands",
    () =>
      Effect.gen(function* () {
        const winProcs = new Map<number, { ppid: number; cmd: string }>([
          [
            1000,
            {
              ppid: 1,
              cmd: '"C:\\Users\\alice\\AppData\\Local\\Programs\\Chromeria\\Chromeria.exe" C:\\t3\\expo-device-hub\\dist\\server\\cli.mjs --port 4100',
            },
          ],
          [
            2000,
            {
              ppid: 1,
              cmd: '"C:\\Program Files\\nodejs\\node.exe" C:\\t3\\expo-device-hub\\dist\\server\\cli.mjs --port 4200',
            },
          ],
          [
            4101,
            {
              ppid: 1000,
              cmd: `"C:\\Program Files\\Android\\platform-tools\\adb.exe" -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-3c3c3c3c.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=3c3c3c3c max_fps=60`,
            },
          ],
          [
            4201,
            {
              ppid: 2000,
              cmd: `"C:\\Program Files\\Android\\platform-tools\\adb.exe" -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-4d4d4d4d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=4d4d4d4d max_fps=60`,
            },
          ],
          [
            // Orphaned adb.exe whose old hub PID (777) exited without reparenting to PID 1 on Windows.
            4301,
            {
              ppid: 777,
              cmd: `"C:\\Program Files\\Android\\platform-tools\\adb.exe" -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-5e5e5e5e.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=5e5e5e5e max_fps=60`,
            },
          ],
          [
            // Live non-node parent process (e.g. pwsh.exe) present in full Win32_Process snapshot.
            3000,
            {
              ppid: 1,
              cmd: "pwsh.exe",
            },
          ],
          [
            4401,
            {
              ppid: 3000,
              cmd: `"C:\\Program Files\\Android\\platform-tools\\adb.exe" -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-6f6f6f6f.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=6f6f6f6f max_fps=60`,
            },
          ],
        ]);
        const deviceProcs = new Map<number, string>([
          [
            8201,
            "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-3c3c3c3c.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=3c3c3c3c max_fps=60",
          ],
          [
            8202,
            "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-4d4d4d4d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=4d4d4d4d max_fps=60",
          ],
          [
            8203,
            "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-5e5e5e5e.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=5e5e5e5e max_fps=60",
          ],
          [
            8204,
            "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-6f6f6f6f.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=6f6f6f6f max_fps=60",
          ],
        ]);
        const commands: Array<{ command: string; args: ReadonlyArray<string> }> = [];
        const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
          Effect.sync(() => {
            commands.push({ command, args });
            if (command === "powershell.exe") {
              return {
                code: 0,
                stdout: [...winProcs.entries()]
                  .map(([pid, entry]) => `${pid} ${entry.ppid} ${entry.cmd}`)
                  .join("\n"),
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

        const summary = yield* stopAndroidMirror(run, TV_SERIAL, {
          hostPlatform: "win32",
          ownerHubPort: 4100,
        });
        expect(summary).toEqual({
          hostPids: [4101, 4301],
          devicePids: [8201, 8203],
          verified: true,
        });
        expect(winProcs.has(4101)).toBe(false);
        expect(winProcs.has(4301)).toBe(false);
        expect(winProcs.has(4201)).toBe(true);
        expect(winProcs.has(4401)).toBe(true);
        expect(deviceProcs.has(8201)).toBe(false);
        expect(deviceProcs.has(8203)).toBe(false);
        expect(deviceProcs.has(8202)).toBe(true);
        expect(deviceProcs.has(8204)).toBe(true);
        expect(commands.some((entry) => entry.command === "ps")).toBe(false);
        expect(commands.some((entry) => entry.command === "kill")).toBe(false);
        expect(
          commands.some(
            (entry) =>
              entry.command === "powershell.exe" &&
              entry.args.some((arg) => arg.includes("*expo-device-hub*")),
          ),
        ).toBe(true);

        // Cold local hub (no ownerHubPort/ownerHubPid): still skips live non-hub parent (pwsh.exe PID 3000)
        // while stopping an orphan whose parent PID (778) is dead.
        winProcs.set(4501, {
          ppid: 778,
          cmd: `"C:\\Program Files\\Android\\platform-tools\\adb.exe" -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-7a7a7a7a.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=7a7a7a7a max_fps=60`,
        });
        deviceProcs.set(
          8205,
          "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-7a7a7a7a.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=7a7a7a7a max_fps=60",
        );
        // Remove the live hub (2000) and its child (4201) so only pwsh.exe's child (4401) and orphan (4501) remain.
        winProcs.delete(1000);
        winProcs.delete(2000);
        winProcs.delete(4201);
        deviceProcs.delete(8202);
        const coldSummary = yield* stopAndroidMirror(run, TV_SERIAL, { hostPlatform: "win32" });
        expect(coldSummary).toEqual({ hostPids: [4501], devicePids: [8205], verified: true });
        expect(winProcs.has(4501)).toBe(false);
        expect(winProcs.has(4401)).toBe(true);
        expect(deviceProcs.has(8205)).toBe(false);
        expect(deviceProcs.has(8204)).toBe(true);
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
    "preserves user-opened Device Panel sessions on another idle thread while closing idle agent-opened sessions",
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

        // User-opened Device Panel session on an idle thread must never be retired by another thread.
        yield* service.open({
          threadId: userThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          platform: "android",
        });
        const whileUserHolds = yield* service.close(
          { threadId: laterThread, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL },
          { isSessionIdle: () => Effect.succeed(true) },
        );
        expect(whileUserHolds).toEqual({ closedSessions: [], stoppedMirrors: [] });
        expect(yield* service.sessionsForThread(userThread)).toHaveLength(1);
        expect(mirrorState.hostProcesses.has(5201)).toBe(true);

        // Once the user closes their panel session, an agent-opened session is protected while active
        // and retired when idle.
        yield* service.open(
          {
            threadId: agentThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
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

        // A different thread calling close({ shutdown: true }) must never shut down an idle thread's billed lease.
        const otherThread = ThreadId.make("thread-other-eas-closer");
        const crossThreadShutdown = yield* service.close(
          {
            threadId: otherThread,
            hostId: easHostId,
            deviceId: TV_SERIAL,
            shutdown: true,
          },
          { isSessionIdle: () => Effect.succeed(true) },
        );
        expect(crossThreadShutdown).toEqual({ closedSessions: [], stoppedMirrors: [] });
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
    "does not let a delayed agentLauncher claim a user's replacement session or let cross-thread shutdown close a user panel",
    () =>
      Effect.gen(function* () {
        const { host, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [
            [
              5701,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
            ],
          ],
        });
        const settingsLayer = yield* makeSettingsLayer;
        const bound = new Set<string>();
        const prunedLiveSets: Array<ReadonlySet<string>> = [];
        let lastBoundSessionName: string | undefined;
        const service = yield* DeviceService.makeWithHosts(
          new Map([[host.id, host]]),
          undefined,
          undefined,
          undefined,
          {
            prune: (live) =>
              Effect.sync(() => {
                prunedLiveSets.push(new Set(live));
              }),
            bind: ({ session }) =>
              Effect.sync(() => {
                lastBoundSessionName = session;
                const launcher = `/tmp/launcher-${session}`;
                bound.add(launcher);
                return launcher;
              }),
            release: (launcher) =>
              Effect.sync(() => {
                bound.delete(launcher);
              }),
          },
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));

        const userThread = ThreadId.make("thread-user-reopen");
        const idleAgentThread = ThreadId.make("thread-idle-agent");
        const thirdThread = ThreadId.make("thread-third-shutdown");

        // Agent opens, then user reopens on the same thread before the delayed launcher binds.
        const agentOpening = yield* service.open(
          {
            threadId: userThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        yield* service.open({
          threadId: userThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          platform: "android",
        });

        const delayed = yield* service.agentLauncher({
          threadId: userThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          toolSessionId: agentOpening.toolSessionId,
          targetArgs: [],
        });
        expect(delayed).toEqual(Option.none());
        expect(
          yield* service.agentClaims({
            threadId: thirdThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
          }),
        ).toEqual([]);

        // Opposite ordering: agent opens and binds its launcher BEFORE the user reopens on the same thread.
        const boundAgentOpening = yield* service.open(
          {
            threadId: userThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const boundLauncher = yield* service.agentLauncher({
          threadId: userThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          toolSessionId: boundAgentOpening.toolSessionId,
          targetArgs: [],
        });
        expect(Option.isSome(boundLauncher)).toBe(true);
        yield* service.open({
          threadId: userThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          platform: "android",
        });
        expect(bound.size).toBe(0);
        expect(lastBoundSessionName).toBeDefined();
        expect(prunedLiveSets.at(-1)?.has(lastBoundSessionName!)).toBe(false);
        expect(
          yield* service.agentClaims({
            threadId: thirdThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
          }),
        ).toEqual([]);

        // Another thread also holds an idle agent session on the same device.
        yield* service.open(
          {
            threadId: idleAgentThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );

        // A third thread calling close({ shutdown: true }) must not shut down or remove the user's panel.
        const blocked = yield* service.close(
          {
            threadId: thirdThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            shutdown: true,
          },
          { isSessionIdle: () => Effect.succeed(true) },
        );
        expect(blocked).toEqual({ closedSessions: [], stoppedMirrors: [] });
        expect(mirrorState.shutdowns).toEqual([]);
        expect(yield* service.sessionsForThread(userThread)).toHaveLength(1);
        expect(mirrorState.hostProcesses.has(5701)).toBe(true);

        // If an agent reopens a device that the user already opened in the same thread's panel,
        // the session keeps user ownership: neither idle cleanup nor another thread's
        // agentClaims/releaseIdleClaim can retire the user's Device Panel session.
        const reopenedOverUser = yield* service.open(
          {
            threadId: userThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const userPanelLauncher = yield* service.agentLauncher({
          threadId: userThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          toolSessionId: reopenedOverUser.toolSessionId,
          targetArgs: [],
        });
        expect(Option.isSome(userPanelLauncher)).toBe(true);
        const afterAgentReopen = yield* service.closeIdleAgentSessions(
          userThread,
          Effect.succeed(true),
        );
        expect(afterAgentReopen).toEqual({ closedSessions: [], stoppedMirrors: [] });
        expect(yield* service.sessionsForThread(userThread)).toHaveLength(1);
        expect(mirrorState.hostProcesses.has(5701)).toBe(true);

        const claimsForThird = yield* service.agentClaims({
          threadId: thirdThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });
        expect(claimsForThird).toHaveLength(1);
        expect(yield* service.releaseIdleClaim(claimsForThird[0]!, Effect.succeed(true))).toBe(
          true,
        );
        expect(bound.size).toBe(0);
        expect(
          yield* service.agentClaims({
            threadId: thirdThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
          }),
        ).toEqual([]);
        expect(yield* service.sessionsForThread(userThread)).toHaveLength(1);
        expect(mirrorState.hostProcesses.has(5701)).toBe(true);
      }),
  );

  it.effect(
    "retains an idle agent session when mirror inspection fails transiently so a later retry stops it",
    () =>
      Effect.gen(function* () {
        let failing = true;
        const { host, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [
            [
              5801,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
            ],
          ],
          failProcessInspection: () => failing,
        });
        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );

        const threadId = ThreadId.make("thread-transient-inspection");
        yield* service.open(
          {
            threadId,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );

        const firstAttempt = yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        expect(firstAttempt).toEqual({ closedSessions: [], stoppedMirrors: [] });
        expect(yield* service.sessionsForThread(threadId)).toHaveLength(1);
        expect(mirrorState.hostProcesses.has(5801)).toBe(true);

        failing = false;
        const retryAttempt = yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        expect(yield* service.sessionsForThread(threadId)).toEqual([]);
        expect(mirrorState.hostProcesses.has(5801)).toBe(false);
        expect(retryAttempt.stoppedMirrors).toEqual([
          {
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            hostPids: [5801],
            devicePids: [],
          },
        ]);
      }),
  );

  it.effect(
    "queues explicit device_close mirror retry when inspection fails transiently and stops it on retry",
    () =>
      Effect.gen(function* () {
        let failing = true;
        const { host, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [
            [
              5811,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
            ],
          ],
          failProcessInspection: () => failing,
        });
        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );

        const threadId = ThreadId.make("thread-explicit-close-retry");
        yield* service.open(
          {
            threadId,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );

        const closed = yield* service.close({
          threadId,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });
        expect(closed.closedSessions).toHaveLength(1);
        expect(closed.stoppedMirrors).toEqual([]);
        expect(mirrorState.hostProcesses.has(5811)).toBe(true);

        failing = false;
        const retried = yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID);
        expect(mirrorState.hostProcesses.has(5811)).toBe(false);
        expect(retried).toEqual([
          {
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            hostPids: [5811],
            devicePids: [],
          },
        ]);
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
      }),
  );

  it.effect(
    "preserves forward and known scid when host adb exits before device inspection times out, so retry kills the surviving device server",
    () =>
      Effect.gen(function* () {
        let deviceShellFails = true;
        const {
          host,
          ready: baseReady,
          mirrorState,
        } = makeFakeAndroidHost({
          hostProcesses: [
            [
              5815,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
            ],
          ],
          deviceProcesses: [
            [
              TV_SERIAL,
              [
                [
                  8888,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d",
                ],
              ],
            ],
          ],
          forwards: [`${TV_SERIAL} tcp:27299 localabstract:scrcpy_1d08dd3d`],
        });
        const wrappedReady: DeviceHost.DeviceHostReady = {
          ...baseReady,
          run: (command, args, options) =>
            deviceShellFails && command === "adb" && args[2] === "shell"
              ? Effect.succeed({ code: 124, stdout: "", stderr: "adb shell timed out" })
              : baseReady.run(command, args, options),
        };
        const wrappedHost: DeviceHost.DeviceHost["Service"] = {
          ...host,
          ensureReady: () => Effect.succeed(wrappedReady),
          ensureAgentReady: () => Effect.succeed({ ...wrappedReady, agentDevice: null }),
          current: Effect.succeed(wrappedReady),
        };

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(
          new Map([[wrappedHost.id, wrappedHost]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));

        const threadId = ThreadId.make("thread-device-timeout-retry");
        yield* service.open(
          { threadId, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL, platform: "android" },
          { openedByAgent: true },
        );

        // Attempt 1 kills host adb (5815) while device shell times out: forward stays intact and retry is queued.
        const firstClose = yield* service.close({
          threadId,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });
        expect(firstClose.stoppedMirrors).toEqual([
          {
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            hostPids: [5815],
            devicePids: [],
          },
        ]);
        expect(mirrorState.hostProcesses.has(5815)).toBe(false);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8888)).toBe(true);
        expect(mirrorState.forwards).toEqual([
          `${TV_SERIAL} tcp:27299 localabstract:scrcpy_1d08dd3d`,
        ]);

        // Even if the forward disappears and the device is reopened before closing again,
        // the remembered scid stays preserved until verified clean so the second close stops 8888.
        mirrorState.forwards.length = 0;
        deviceShellFails = false;
        const reopenThread = ThreadId.make("thread-reopen-after-timeout");
        yield* service.open(
          {
            threadId: reopenThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const secondClose = yield* service.close({
          threadId: reopenThread,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });
        expect(secondClose.stoppedMirrors).toEqual([
          {
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            hostPids: [],
            devicePids: [8888],
          },
        ]);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8888)).toBe(false);
        expect(mirrorState.removedJars).toEqual(["/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar"]);
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
      }),
  );

  it.effect(
    "preserves forward-only orphan scids across a device timeout even if the forward vanishes before retry",
    () =>
      Effect.gen(function* () {
        let deviceShellFails = true;
        const {
          host,
          ready: baseReady,
          mirrorState,
        } = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [
            [
              TV_SERIAL,
              [
                [
                  8891,
                  "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-2a2a2a2a.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=2a2a2a2a",
                ],
                [8892, "app_process / com.genymobile.scrcpy.Server 3.1 scid=deadbeef"],
              ],
            ],
          ],
          forwards: [
            `${TV_SERIAL} tcp:27300 localabstract:scrcpy_2a2a2a2a`,
            `${TV_SERIAL} tcp:27301 localabstract:scrcpy_deadbeef`,
          ],
        });
        const wrappedReady: DeviceHost.DeviceHostReady = {
          ...baseReady,
          run: (command, args, options) =>
            deviceShellFails && command === "adb" && args[2] === "shell"
              ? Effect.succeed({ code: 124, stdout: "", stderr: "adb shell timed out" })
              : baseReady.run(command, args, options),
        };
        const wrappedHost: DeviceHost.DeviceHost["Service"] = {
          ...host,
          ensureReady: () => Effect.succeed(wrappedReady),
          ensureAgentReady: () => Effect.succeed({ ...wrappedReady, agentDevice: null }),
          current: Effect.succeed(wrappedReady),
        };
        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(
          new Map([[wrappedHost.id, wrappedHost]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));

        // Close an orphaned mirror with no host adb process while device shell times out.
        yield* service.close({
          threadId: ThreadId.make("thread-forward-only-timeout"),
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8891)).toBe(true);

        // Both forwards disappear externally before retry: retry still stops serve-emu 8891 and skips standalone 8892.
        mirrorState.forwards.length = 0;
        deviceShellFails = false;
        const retried = yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID);
        expect(retried).toEqual([
          {
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            hostPids: [],
            devicePids: [8891],
          },
        ]);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8891)).toBe(false);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(8892)).toBe(true);
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
      }),
  );

  it.effect(
    "stops a mirror lazily started by an in-flight screenshot that finishes after close returns",
    () =>
      Effect.gen(function* () {
        const screenshotStarted = yield* Deferred.make<void>();
        const releaseScreenshot = yield* Deferred.make<void>();
        const minimalPng = new Uint8Array([
          0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
          0x44, 0xae, 0x42, 0x60, 0x82,
        ]);
        const { host, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [[TV_SERIAL, []]],
          onScreenshot: Effect.gen(function* () {
            yield* Deferred.succeed(screenshotStarted, undefined);
            yield* Deferred.await(releaseScreenshot);
            mirrorState.hostProcesses.set(
              5950,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-9e9e9e9e.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=9e9e9e9e`,
            );
            mirrorState.deviceProcesses
              .get(TV_SERIAL)!
              .set(
                9950,
                "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-9e9e9e9e.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=9e9e9e9e",
              );
            return minimalPng;
          }),
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );

        const threadId = ThreadId.make("thread-screenshot-race");
        yield* service.open(
          { threadId, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL, platform: "android" },
          { openedByAgent: true },
        );

        const shotFiber = yield* Effect.forkChild(
          service.screenshot({ hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL }),
        );
        yield* Deferred.await(screenshotStarted);

        // Close runs while screenshot is still starting scrcpy on the cold hub.
        const closed = yield* service.close({
          threadId,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
        });
        expect(closed.closedSessions).toHaveLength(1);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);

        // Once the screenshot finishes and spawns scrcpy, its release immediately stops the mirror.
        yield* Deferred.succeed(releaseScreenshot, undefined);
        yield* Fiber.join(shotFiber);
        expect(mirrorState.hostProcesses.has(5950)).toBe(false);
        expect(mirrorState.deviceProcesses.get(TV_SERIAL)?.has(9950)).toBe(false);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);
      }),
  );

  it.effect(
    "re-scans when a screenshot finishes mid-close and isolates cleanup when an SSH host is replaced",
    () =>
      Effect.gen(function* () {
        const minimalPng = new Uint8Array([
          0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
          0x44, 0xae, 0x42, 0x60, 0x82,
        ]);

        // Case 1: screenshot finishes during stopAndroidMirror's initial ps snapshot, spawning PID 84.
        const shotStarted = yield* Deferred.make<void>();
        const releaseShot = yield* Deferred.make<void>();
        const shotSpawnedMirror = yield* Deferred.make<void>();
        const firstPsHit = yield* Deferred.make<void>();
        const allowPsReturn = yield* Deferred.make<void>();
        let psCalls = 0;
        const midClose = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [[TV_SERIAL, []]],
          onScreenshot: Effect.gen(function* () {
            yield* Deferred.succeed(shotStarted, undefined);
            yield* Deferred.await(releaseShot);
            midClose.mirrorState.hostProcesses.set(
              84,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-84848484.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=84848484`,
            );
            yield* Deferred.succeed(shotSpawnedMirror, undefined);
            return minimalPng;
          }),
        });
        const wrappedMidReady: DeviceHost.DeviceHostReady = {
          ...midClose.ready,
          run: (command, args, options) => {
            if (command === "ps" && psCalls === 0) {
              psCalls++;
              return Effect.gen(function* () {
                const emptySnapshot = yield* midClose.ready.run(command, args, options);
                yield* Deferred.succeed(firstPsHit, undefined);
                yield* Deferred.await(allowPsReturn);
                return emptySnapshot;
              });
            }
            return midClose.ready.run(command, args, options);
          },
        };
        const wrappedMidHost: DeviceHost.DeviceHost["Service"] = {
          ...midClose.host,
          ensureReady: () => Effect.succeed(wrappedMidReady),
          ensureAgentReady: () => Effect.succeed({ ...wrappedMidReady, agentDevice: null }),
          current: Effect.succeed(wrappedMidReady),
        };
        const settingsLayer = yield* makeSettingsLayer;
        const midService = yield* DeviceService.makeWithHosts(
          new Map([[wrappedMidHost.id, wrappedMidHost]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));

        const midThread = ThreadId.make("thread-mid-close-shot");
        yield* midService.open(
          {
            threadId: midThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const midShotFiber = yield* Effect.forkChild(
          midService.screenshot({ hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL }),
        );
        yield* Deferred.await(shotStarted);
        const midCloseFiber = yield* Effect.forkChild(
          midService.close({
            threadId: midThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
          }),
        );
        yield* Deferred.await(firstPsHit);
        // Complete the screenshot while close is paused after taking its empty ps snapshot.
        yield* Deferred.succeed(releaseShot, undefined);
        yield* Deferred.await(shotSpawnedMirror);
        yield* Deferred.succeed(allowPsReturn, undefined);
        const closedMid = yield* Fiber.join(midCloseFiber);
        yield* Fiber.join(midShotFiber);
        expect(midClose.mirrorState.hostProcesses.has(84)).toBe(false);
        expect(closedMid.closedSessions).toHaveLength(1);
        expect(yield* midService.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);

        // Case 2: an old SSH host's screenshot finishing after host replacement never touches the new host.
        const sshHostId = DeviceHostId.make("ssh:screenshot-replaced");
        const oldShotStarted = yield* Deferred.make<void>();
        const releaseOldShot = yield* Deferred.make<void>();
        const oldHost = makeFakeAndroidHost({
          id: sshHostId,
          kind: "ssh",
          label: "Old SSH",
          hostProcesses: [],
          deviceProcesses: [[TV_SERIAL, []]],
          onScreenshot: Effect.gen(function* () {
            yield* Deferred.succeed(oldShotStarted, undefined);
            yield* Deferred.await(releaseOldShot);
            return minimalPng;
          }),
        });
        const replacementHost = makeFakeAndroidHost({
          id: sshHostId,
          kind: "ssh",
          label: "Replacement SSH",
          hostProcesses: [
            [
              81,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-81818181.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=81818181`,
            ],
          ],
        });
        const hostMap = new Map([[sshHostId, oldHost.host]]);
        const sshService = yield* DeviceService.makeWithHosts(hostMap).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );
        const sshThread = ThreadId.make("thread-old-ssh-shot");
        yield* sshService.open(
          { threadId: sshThread, hostId: sshHostId, deviceId: TV_SERIAL, platform: "android" },
          { openedByAgent: true },
        );
        const oldShotFiber = yield* Effect.forkChild(
          sshService.screenshot({ hostId: sshHostId, deviceId: TV_SERIAL }),
        );
        yield* Deferred.await(oldShotStarted);
        yield* sshService.close({ threadId: sshThread, hostId: sshHostId, deviceId: TV_SERIAL });

        hostMap.set(sshHostId, replacementHost.host);
        yield* Deferred.succeed(releaseOldShot, undefined);
        yield* Fiber.join(oldShotFiber);
        expect(replacementHost.mirrorState.hostProcesses.has(81)).toBe(true);
        expect(replacementHost.mirrorState.commands).toEqual([]);

        // Case 3: queued screenshot waiting behind close's lifecycle lock retires after close and still stops PID 84.
        const closeEnteredPs = yield* Deferred.make<void>();
        const releaseClosePs = yield* Deferred.make<void>();
        let gatedClosePs = false;
        const queuedBase = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [[TV_SERIAL, []]],
          onScreenshot: Effect.sync(() => {
            queuedBase.mirrorState.hostProcesses.set(
              84,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-84848485.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=84848485`,
            );
            return minimalPng;
          }),
        });
        const queuedReady: DeviceHost.DeviceHostReady = {
          ...queuedBase.ready,
          run: (command, args, options) => {
            if (command === "ps" && gatedClosePs) {
              gatedClosePs = false;
              return Deferred.succeed(closeEnteredPs, undefined).pipe(
                Effect.andThen(Deferred.await(releaseClosePs)),
                Effect.andThen(queuedBase.ready.run(command, args, options)),
              );
            }
            return queuedBase.ready.run(command, args, options);
          },
        };
        const queuedHost: DeviceHost.DeviceHost["Service"] = {
          ...queuedBase.host,
          ensureReady: () => Effect.succeed(queuedReady),
          ensureAgentReady: () => Effect.succeed({ ...queuedReady, agentDevice: null }),
          current: Effect.succeed(queuedReady),
        };
        const queuedService = yield* DeviceService.makeWithHosts(
          new Map([[queuedHost.id, queuedHost]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));
        const queuedThread = ThreadId.make("thread-queued-shot");
        yield* queuedService.open(
          {
            threadId: queuedThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        gatedClosePs = true;
        const queuedCloseFiber = yield* Effect.forkChild(
          queuedService.close({
            threadId: queuedThread,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
          }),
        );
        yield* Deferred.await(closeEnteredPs);
        // Screenshot queues on readiness's lifecycleLock while close is running, then runs after close retires the session.
        const queuedShotFiber = yield* Effect.forkChild(
          queuedService.screenshot({ hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL }),
        );
        yield* Deferred.succeed(releaseClosePs, undefined);
        yield* Fiber.join(queuedCloseFiber);
        yield* Fiber.join(queuedShotFiber);
        expect(queuedBase.mirrorState.hostProcesses.has(84)).toBe(false);
        expect(yield* queuedService.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(
          false,
        );

        // Case 4: replacing the SSH host during readiness aborts the old screenshot without touching the new host.
        const swapHostId = DeviceHostId.make("ssh:swap-during-resolve");
        const swapOld = makeFakeAndroidHost({
          id: swapHostId,
          kind: "ssh",
          label: "Swap Old",
          onScreenshot: Effect.succeed(minimalPng),
        });
        const swapReplacement = makeFakeAndroidHost({
          id: swapHostId,
          kind: "ssh",
          label: "Swap New",
          hostProcesses: [
            [
              81,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-81818182.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=81818182`,
            ],
          ],
        });
        const swapMap = new Map<DeviceHostId, DeviceHost.DeviceHost["Service"]>();
        let swapOnReady = false;
        const swapOldWrapped: DeviceHost.DeviceHost["Service"] = {
          ...swapOld.host,
          current: Effect.sync(() => (swapOnReady ? null : swapOld.ready)),
          ensureReady: () =>
            Effect.sync(() => {
              if (swapOnReady) swapMap.set(swapHostId, swapReplacement.host);
              return swapOld.ready;
            }),
        };
        swapMap.set(swapHostId, swapOldWrapped);
        const swapService = yield* DeviceService.makeWithHosts(swapMap).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );
        yield* swapService.list;
        swapOnReady = true;
        const swapFailure = yield* swapService
          .screenshot({ hostId: swapHostId, deviceId: TV_SERIAL })
          .pipe(Effect.flip);
        expect(swapFailure._tag).toBe("DeviceHostUnavailableError");
        expect(swapReplacement.mirrorState.hostProcesses.has(81)).toBe(true);
        expect(swapReplacement.mirrorState.commands).toEqual([]);

        // Case 5: proxied Android panel stream handshake paused across closeIdleAgentSessions
        // defers retirement until startup finishes, then ends the stream and stops PID 85.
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
    "defers idle session retirement when releaseAgentSession fails transiently and retries once it recovers",
    () =>
      Effect.gen(function* () {
        let releaseFails = true;
        let releaseAttempts = 0;
        const base = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [[TV_SERIAL, []]],
        });
        const readyWithRelease: DeviceHost.DeviceHostReady = {
          ...base.ready,
          releaseAgentSession: () =>
            Effect.suspend(() => {
              releaseAttempts++;
              return releaseFails
                ? Effect.fail(
                    new DeviceOperationError({
                      operation: "release agent session",
                      reason: "command_failed",
                      cause: "agent-device daemon unavailable",
                    }),
                  )
                : Effect.void;
            }),
        };
        const hostWithRelease: DeviceHost.DeviceHost["Service"] = {
          ...base.host,
          ensureReady: () => Effect.succeed(readyWithRelease),
          ensureAgentReady: () => Effect.succeed({ ...readyWithRelease, agentDevice: null }),
          current: Effect.succeed(readyWithRelease),
        };
        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(
          new Map([[hostWithRelease.id, hostWithRelease]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));

        const threadId = ThreadId.make("thread-release-agent-retry");
        yield* service.open(
          { threadId, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL, platform: "android" },
          { openedByAgent: true },
        );

        const failedAttempt = yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        expect(failedAttempt.closedSessions).toEqual([]);
        expect(releaseAttempts).toBe(1);
        expect(yield* service.sessionsForThread(threadId)).toHaveLength(1);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);

        releaseFails = false;
        const recovered = yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        expect(recovered.closedSessions).toHaveLength(1);
        expect(releaseAttempts).toBe(2);
        expect(yield* service.sessionsForThread(threadId)).toEqual([]);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);
      }),
  );

  it.effect("drops queued mirror retries when a host is replaced under the same hostId", () =>
    Effect.gen(function* () {
      const sshHostId = DeviceHostId.make("ssh:replaced-host");
      const oldHost = makeFakeAndroidHost({
        id: sshHostId,
        kind: "ssh",
        label: "Old SSH",
        hostProcesses: [
          [
            5821,
            `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
          ],
        ],
        failProcessInspection: () => true,
      });
      const replacementHost = makeFakeAndroidHost({
        id: sshHostId,
        kind: "ssh",
        label: "Replacement SSH",
        hostProcesses: [
          [
            5822,
            `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-2d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=2d08dd3d`,
          ],
        ],
      });
      const hostMap = new Map([[sshHostId, oldHost.host]]);
      const settingsLayer = yield* makeSettingsLayer;
      const service = yield* DeviceService.makeWithHosts(hostMap).pipe(
        Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
      );

      const threadId = ThreadId.make("thread-replaced-host-retry");
      yield* service.open(
        { threadId, hostId: sshHostId, deviceId: TV_SERIAL, platform: "android" },
        { openedByAgent: true },
      );
      yield* service.close({ threadId, hostId: sshHostId, deviceId: TV_SERIAL });

      // Replace the host instance under the same hostId before retry runs.
      hostMap.set(sshHostId, replacementHost.host);
      const retried = yield* service.retryPendingAndroidMirrors(sshHostId);
      expect(retried).toEqual([]);
      expect(replacementHost.mirrorState.commands).toEqual([]);
      expect(replacementHost.mirrorState.hostProcesses.has(5822)).toBe(true);
    }),
  );

  it.effect(
    "stops mirrors before emulator shutdown and clears pending retries once shutdown succeeds",
    () =>
      Effect.gen(function* () {
        // Case 1: mirror is inspected and stopped BEFORE shutdown takes the emulator offline.
        let poweredOff = false;
        const onlineCase = makeFakeAndroidHost({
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
        const onlineService = yield* DeviceService.makeWithHosts(
          new Map([[onlineCase.host.id, onlineCase.host]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));

        const thread1 = ThreadId.make("thread-shutdown-stops-before-poweroff");
        yield* onlineService.open(
          {
            threadId: thread1,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: OTHER_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const closedOnline = yield* onlineService.close({
          threadId: thread1,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: OTHER_SERIAL,
          shutdown: true,
        });
        expect(poweredOff).toBe(true);
        expect(closedOnline.stoppedMirrors).toEqual([
          {
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: OTHER_SERIAL,
            hostPids: [5830],
            devicePids: [9830],
          },
        ]);
        const onlineCommandsAfterClose = onlineCase.mirrorState.commands.length;
        expect(yield* onlineService.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
        expect(onlineCase.mirrorState.commands.length).toBe(onlineCommandsAfterClose);

        // Case 2: even when pre-shutdown inspection fails, successful shutdown clears the retry.
        let inspectionFails = true;
        const failingCase = makeFakeAndroidHost({
          hostProcesses: [
            [
              5831,
              `adb -s ${OTHER_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
            ],
          ],
          devicesList: () => [
            {
              id: OTHER_SERIAL,
              name: "Pixel Emulator",
              platform: "android",
              version: "Android 15",
              booted: true,
              physical: false,
            },
          ],
          failProcessInspection: () => inspectionFails,
        });

        const failingService = yield* DeviceService.makeWithHosts(
          new Map([[failingCase.host.id, failingCase.host]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));

        const thread2 = ThreadId.make("thread-shutdown-clears-retry");
        yield* failingService.open(
          {
            threadId: thread2,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: OTHER_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const closedFailing = yield* failingService.close({
          threadId: thread2,
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: OTHER_SERIAL,
          shutdown: true,
        });
        inspectionFails = false;

        expect(closedFailing.closedSessions).toEqual([
          {
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: OTHER_SERIAL,
            platform: "android",
            shutdown: true,
          },
        ]);
        expect(failingCase.mirrorState.shutdowns).toEqual([
          { id: OTHER_SERIAL, platform: "android" },
        ]);

        const commandsAfterClose = failingCase.mirrorState.commands.length;
        expect(yield* failingService.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
        expect(failingCase.mirrorState.commands.length).toBe(commandsAfterClose);
      }),
  );

  it.effect(
    "resolves SSH hub PID from ~/.t3/device/hosts/<owner>/hub.json, retries after transient failure, and leaves other hubs untouched",
    () =>
      Effect.gen(function* () {
        const sshHostId = DeviceHostId.make("ssh:remote-multi-hub");
        let probeSucceeds = false;
        const probedScripts: Array<string> = [];
        const hostLines = new Map<number, { ppid: number; cmd: string }>([
          [
            3000,
            {
              ppid: 1,
              cmd: "node /remote/.t3/device/tools/expo-device-hub@0.26.1/node_modules/expo-device-hub/dist/server/cli.mjs --port 4300",
            },
          ],
          [
            4000,
            {
              ppid: 1,
              cmd: "node /remote/.t3/device/tools/expo-device-hub@0.26.1/node_modules/expo-device-hub/dist/server/cli.mjs --port 4400",
            },
          ],
          [
            3101,
            {
              ppid: 3000,
              cmd: `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-33333333.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=33333333`,
            },
          ],
          [
            4101,
            {
              ppid: 4000,
              cmd: `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-44444444.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=44444444`,
            },
          ],
        ]);
        const deviceProcs = new Map<number, string>([
          [
            9301,
            "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-33333333.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=33333333",
          ],
          [
            9401,
            "CLASSPATH=/data/local/tmp/serve-emu-scrcpy-44444444.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=44444444",
          ],
        ]);
        const run: DeviceHost.DeviceHostReady["run"] = (command, args) =>
          Effect.sync(() => {
            if (args[0] === "-e" && typeof args[1] === "string") {
              probedScripts.push(args[1]);
              if (args[1].includes('".t3", "device", "hosts"') && probeSucceeds) {
                return { code: 0, stdout: "3000", stderr: "" };
              }
              return { code: 1, stdout: "", stderr: "transient ssh probe failure" };
            }
            if (command === "ps") {
              return {
                code: 0,
                stdout: [...hostLines.entries()]
                  .map(([pid, entry]) => `${pid} ${entry.ppid} ${entry.cmd}`)
                  .join("\n"),
                stderr: "",
              };
            }
            if (command === "kill") {
              for (const pid of args.filter((arg) => /^\d+$/.test(arg)).map(Number)) {
                hostLines.delete(pid);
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

        const tv: Omit<DeviceSummary, "hostId"> = {
          id: TV_SERIAL,
          name: "TCL Smart TV Pro",
          platform: "android",
          version: "Android 14",
          booted: true,
          physical: true,
        };
        const ready: DeviceHost.DeviceHostReady = {
          nodePath: process.execPath,
          hub: { origin: "http://127.0.0.1:59999" },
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
        const sshHost: DeviceHost.DeviceHost["Service"] = {
          id: sshHostId,
          label: "Remote Mac",
          summary: Effect.succeed({
            id: sshHostId,
            kind: "ssh",
            label: "Remote Mac",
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

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[sshHost.id, sshHost]])).pipe(
          Effect.provide(
            Layer.mergeAll(
              settingsLayer,
              NodeCrypto.layer,
              ServerConfig.layerTest(process.cwd(), { prefix: "t3-ssh-hub-pid-" }),
            ).pipe(Layer.provideMerge(NodeServices.layer)),
          ),
        );

        const threadId = ThreadId.make("thread-ssh-hub-pid");
        yield* service.open(
          { threadId, hostId: sshHostId, deviceId: TV_SERIAL, platform: "android" },
          { openedByAgent: true },
        );

        // First attempt fails hub.json probe transiently: session is retained, neither hub touched.
        const failedProbe = yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        expect(failedProbe).toEqual({ closedSessions: [], stoppedMirrors: [] });
        expect(yield* service.sessionsForThread(threadId)).toHaveLength(1);
        expect(hostLines.has(3101)).toBe(true);
        expect(hostLines.has(4101)).toBe(true);
        expect(probedScripts.some((s) => s.includes('".t3", "device", "hosts"'))).toBe(true);

        // Once hub.json probe succeeds (not poisoned by cached failure), only our hub's mirror stops.
        probeSucceeds = true;
        const recovered = yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        expect(yield* service.sessionsForThread(threadId)).toEqual([]);
        expect(hostLines.has(3101)).toBe(false);
        expect(hostLines.has(4101)).toBe(true);
        expect(deviceProcs.has(9301)).toBe(false);
        expect(deviceProcs.has(9401)).toBe(true);
        expect(recovered.stoppedMirrors).toEqual([
          {
            hostId: sshHostId,
            deviceId: TV_SERIAL,
            hostPids: [3101],
            devicePids: [9301],
          },
        ]);
      }),
  );

  it.effect(
    "MCP device_close rejects ambiguity when discovery lists a serial on local while SSH retains an open session",
    () =>
      Effect.gen(function* () {
        const sshHostId = DeviceHostId.make("ssh:remote-retained");
        let sshListsDevice = true;
        const local = makeFakeAndroidHost({
          id: LOCAL_DEVICE_HOST_ID,
          kind: "local",
          label: "Local Mac",
          hostProcesses: [
            [
              5901,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
            ],
          ],
        });
        const remote = makeFakeAndroidHost({
          id: sshHostId,
          kind: "ssh",
          label: "Remote Mac",
          devicesList: () =>
            sshListsDevice
              ? [
                  {
                    id: TV_SERIAL,
                    name: "TCL Smart TV Pro",
                    platform: "android",
                    version: "Android 14",
                    booted: true,
                    physical: true,
                  },
                ]
              : [],
        });

        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(
          new Map([
            [local.host.id, local.host],
            [remote.host.id, remote.host],
          ]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));

        // Open on SSH, then SSH misses the serial in a subsequent refresh while retaining the session.
        yield* service.open(
          {
            threadId: ThreadId.make("thread-ssh-holder"),
            hostId: sshHostId,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        sshListsDevice = false;
        yield* service.list;

        const callerThread = ThreadId.make("thread-disagree-caller");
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
              threadId: callerThread,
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
                ServerConfig.layerTest(process.cwd(), { prefix: "t3-mirror-disagree-test-" }),
              ),
              Layer.provide(NodeServices.layer),
            ),
          ),
        );

        expect(response.isError).toBe(true);
        expect(local.mirrorState.hostProcesses.has(5901)).toBe(true);
      }),
  );

  it.effect("MCP device_close replays a legacy void receipt cleanly without re-running close", () =>
    Effect.gen(function* () {
      const { host, mirrorState } = makeFakeAndroidHost({
        hostProcesses: [
          [
            5601,
            `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-1d08dd3d.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=1d08dd3d`,
          ],
        ],
      });

      const settingsLayer = yield* makeSettingsLayer;
      const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
        Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
      );
      const threadId = ThreadId.make("thread-mcp-legacy-replay");
      const scope: McpInvocationContext.McpInvocationScope = {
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
      };
      const closeArgs = {
        hostId: LOCAL_DEVICE_HOST_ID,
        deviceId: TV_SERIAL,
        clientRequestId: "close-legacy-1",
      };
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

      const receiptsLayer = McpRequestReceipts.layer.pipe(
        Layer.provide(Sqlite.layerMemory),
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mirror-replay-db-" })),
        Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
      );

      const response = yield* Effect.gen(function* () {
        // Record a real pre-PR void receipt (`{}`) before replaying through MCP device_close.
        const receipts = yield* McpRequestReceipts.McpRequestReceipts;
        const identity = yield* receipts.identify(
          scope,
          "device_close",
          closeArgs,
          closeArgs.clientRequestId,
        );
        yield* receipts.external(identity, Effect.void);

        const server = yield* McpServer.McpServer;
        return yield* server.callTool({
          name: "device_close",
          arguments: closeArgs,
        });
      }).pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
        Effect.scoped,
        Effect.provide(
          McpHttpServer.layerDeviceToolkit.pipe(
            Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
            Layer.provide(settingsLayer),
            Layer.provideMerge(McpToolAccessTestkit.liveThreadsLayer),
            Layer.provideMerge(Layer.succeed(DeviceService.DeviceService, service)),
            Layer.provideMerge(receiptsLayer),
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
              ServerConfig.layerTest(process.cwd(), { prefix: "t3-mirror-replay-test-" }),
            ),
            Layer.provide(NodeServices.layer),
          ),
        ),
      );

      expect(response.isError).toBe(false);
      expect(response.structuredContent).toEqual({
        closedSessions: [],
        stoppedMirrors: [],
      });
      expect(mirrorState.hostProcesses.has(5601)).toBe(true);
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

  it.effect(
    "DeviceHubProxy wraps every device-scoped serve-emu HTTP route in trackAndroidMirrorActivity and skips fleet listing",
    () =>
      Effect.gen(function* () {
        const tracked: Array<{ readonly hostId: string; readonly deviceId: string | undefined }> =
          [];
        const unexpectedOperation = Effect.die("Unexpected device operation");
        const client = HttpClient.make((request) =>
          Effect.succeed(HttpClientResponse.fromWeb(request, new Response("ok", { status: 200 }))),
        );
        const { handler, dispose } = HttpRouter.toWebHandler(
          DeviceHubProxy.layer.pipe(
            Layer.provideMerge(
              Layer.mock(EnvironmentAuth.EnvironmentAuth)({
                authenticateWebSocketUpgrade: () =>
                  Effect.succeed({
                    sessionId: AuthSessionId.make("test"),
                    subject: "test",
                    method: "bearer-access-token",
                    scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
                  }),
              }),
            ),
            Layer.provideMerge(
              Layer.mock(DeviceService.DeviceService)({
                currentReadiness: () =>
                  Effect.succeed({
                    hostId: LOCAL_DEVICE_HOST_ID,
                    nodePath: "node",
                    hub: { origin: "http://hub.test", token: "hub-token" },
                    devices: {
                      list: unexpectedOperation,
                      boot: () => unexpectedOperation,
                      attach: () => unexpectedOperation,
                      shutdown: () => unexpectedOperation,
                      screenshot: () => unexpectedOperation,
                    },
                    run: () => unexpectedOperation,
                    helpers: { serveSimAxSettings: null, serveSimCli: null },
                  }),
                trackAndroidMirrorActivity: (hostId, deviceId, effect) =>
                  Effect.sync(() => {
                    tracked.push({ hostId, deviceId });
                  }).pipe(Effect.andThen(effect)),
                screenshot: () => Effect.die("Unexpected screenshot call for invalid selector"),
              }),
            ),
            Layer.provideMerge(Layer.succeed(HttpClient.HttpClient, client)),
            Layer.provideMerge(
              Layer.mock(SessionStore.SessionStore, {
                cookieName: "test",
                legacyCookieName: undefined,
                awaitInvalidation: () => Effect.never,
              }),
            ),
          ),
          { disableLogger: true },
        );
        yield* Effect.ensuring(
          Effect.promise(async () => {
            const apiRes = await handler(
              new Request(
                `http://proxy.test/api/device-hub/vendor/serve-emu/api?device=${encodeURIComponent(OTHER_SERIAL)}`,
                { method: "GET" },
              ),
            );
            expect(apiRes.status).toBe(200);
            const closeRes = await handler(
              new Request(
                `http://proxy.test/api/device-hub/vendor/serve-emu/webrtc/close?device=${encodeURIComponent(OTHER_SERIAL)}`,
                { method: "POST" },
              ),
            );
            expect(closeRes.status).toBe(200);
            const offerRes = await handler(
              new Request(
                `http://proxy.test/api/device-hub/vendor/serve-emu/webrtc/offer?device=${encodeURIComponent(OTHER_SERIAL)}`,
                { method: "POST" },
              ),
            );
            expect(offerRes.status).toBe(200);
            const healthRes = await handler(
              new Request("http://proxy.test/api/device-hub/vendor/serve-emu/health", {
                method: "GET",
              }),
            );
            expect(healthRes.status).toBe(200);
            const fleetRes = await handler(
              new Request("http://proxy.test/api/device-hub/vendor/serve-emu/api/devices", {
                method: "GET",
              }),
            );
            expect(fleetRes.status).toBe(200);
            const overlongRes = await handler(
              new Request(
                `http://proxy.test/api/device-hub/vendor/serve-emu/api?device=${"a".repeat(257)}`,
                { method: "GET" },
              ),
            );
            expect(overlongRes.status).toBe(400);
            const overlongScreenshotRes = await handler(
              new Request(
                `http://proxy.test/api/device-hub/vendor/serve-emu/api/screenshot?device=${"a".repeat(257)}`,
                { method: "POST" },
              ),
            );
            expect(overlongScreenshotRes.status).toBe(400);
          }),
          Effect.promise(dispose),
        );
        expect(tracked).toEqual([
          { hostId: LOCAL_DEVICE_HOST_ID, deviceId: OTHER_SERIAL },
          { hostId: LOCAL_DEVICE_HOST_ID, deviceId: OTHER_SERIAL },
          { hostId: LOCAL_DEVICE_HOST_ID, deviceId: OTHER_SERIAL },
          { hostId: LOCAL_DEVICE_HOST_ID, deviceId: undefined },
        ]);
      }),
  );

  it.effect(
    "queues a deferred re-check when an unconfirmed Android WS stream aborts during router.ensure and stops the delayed mirror",
    () =>
      Effect.gen(function* () {
        const { host, mirrorState } = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [[TV_SERIAL, []]],
        });
        const settingsLayer = yield* makeSettingsLayer;
        const service = yield* DeviceService.makeWithHosts(new Map([[host.id, host]])).pipe(
          Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)),
        );
        const threadId = ThreadId.make("thread-unconfirmed-ws-ensure");
        yield* service.open(
          { threadId, hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL, platform: "android" },
          { openedByAgent: true },
        );

        // Stream exits on sessionEnded without confirmStartup (simulating hub still in router.ensure).
        const streamReady = yield* Deferred.make<void>();
        const streamFiber = yield* Effect.forkChild(
          service.trackAndroidMirrorStream!(LOCAL_DEVICE_HOST_ID, TV_SERIAL, ({ sessionEnded }) =>
            Deferred.succeed(streamReady, undefined).pipe(Effect.andThen(sessionEnded)),
          ),
        );
        yield* Deferred.await(streamReady);
        yield* service.closeIdleAgentSessions(threadId, Effect.succeed(true));
        yield* Fiber.join(streamFiber);

        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        // An immediate reactor wakeup at t=0 must NOT clear the deferred check prematurely.
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);

        // Hub's router.ensure finishes after a 25s cold-start JAR push and spawns scrcpy PID 91.
        yield* TestClock.adjust("5 seconds");
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        yield* TestClock.adjust("15 seconds");
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        mirrorState.hostProcesses.set(
          91,
          `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-91919191.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=91919191`,
        );
        yield* TestClock.adjust("30 seconds");
        const stopped = yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID);
        expect(stopped).toEqual([
          { hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL, hostPids: [91], devicePids: [] },
        ]);
        expect(mirrorState.hostProcesses.has(91)).toBe(false);
        // Remains active through the 180s unconfirmed window in case a replacement mirror spawns,
        // then clears cleanly once the window expires.
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        yield* TestClock.adjust("130 seconds");
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);

        // Clean expiry when no delayed mirror ever spawns: clears after the 180s cold-start window.
        const thread2 = ThreadId.make("thread-unconfirmed-ws-expiry");
        yield* service.open(
          {
            threadId: thread2,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const streamReady2 = yield* Deferred.make<void>();
        const streamFiber2 = yield* Effect.forkChild(
          service.trackAndroidMirrorStream!(LOCAL_DEVICE_HOST_ID, TV_SERIAL, ({ sessionEnded }) =>
            Deferred.succeed(streamReady2, undefined).pipe(Effect.andThen(sessionEnded)),
          ),
        );
        yield* Deferred.await(streamReady2);
        yield* service.closeIdleAgentSessions(thread2, Effect.succeed(true));
        yield* Fiber.join(streamFiber2);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        for (const delay of [
          "5 seconds",
          "15 seconds",
          "30 seconds",
          "60 seconds",
          "60 seconds",
        ] as const) {
          yield* TestClock.adjust(delay);
          expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
          expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        }
        yield* TestClock.adjust("60 seconds");
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);

        // Interrupted device-scoped HTTP request while session is open still keeps deferred cleanup
        // even if the session retires 125s later (within serve-emu's 180s worst-case pre-spawn budget).
        const thread3 = ThreadId.make("thread-interrupted-http-device");
        yield* service.open(
          {
            threadId: thread3,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const httpStarted = yield* Deferred.make<void>();
        const httpFiber = yield* Effect.forkChild(
          service.trackAndroidMirrorActivity!(
            LOCAL_DEVICE_HOST_ID,
            TV_SERIAL,
            Deferred.succeed(httpStarted, undefined).pipe(Effect.andThen(Effect.never)),
          ),
        );
        yield* Deferred.await(httpStarted);
        yield* Fiber.interrupt(httpFiber);
        yield* TestClock.adjust("125 seconds");
        const retiredAfterHttp = yield* service.closeIdleAgentSessions(
          thread3,
          Effect.succeed(true),
        );
        expect(retiredAfterHttp.closedSessions).toHaveLength(1);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        mirrorState.hostProcesses.set(
          95,
          `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-95959595.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=95959595`,
        );
        yield* TestClock.adjust("5 seconds");
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([
          { hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL, hostPids: [95], devicePids: [] },
        ]);
        expect(mirrorState.hostProcesses.has(95)).toBe(false);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        yield* TestClock.adjust("50 seconds");
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);

        // Interrupted selectorless /vendor/serve-emu/health while session is open also retains
        // deferred cleanup after retirement and stops the late mirror.
        const thread4 = ThreadId.make("thread-interrupted-http-selectorless");
        yield* service.open(
          {
            threadId: thread4,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const healthStarted = yield* Deferred.make<void>();
        const healthFiber = yield* Effect.forkChild(
          service.trackAndroidMirrorActivity!(
            LOCAL_DEVICE_HOST_ID,
            undefined,
            Deferred.succeed(healthStarted, undefined).pipe(Effect.andThen(Effect.never)),
          ),
        );
        yield* Deferred.await(healthStarted);
        yield* Fiber.interrupt(healthFiber);
        const retiredAfterHealth = yield* service.closeIdleAgentSessions(
          thread4,
          Effect.succeed(true),
        );
        expect(retiredAfterHealth.closedSessions).toHaveLength(1);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        mirrorState.hostProcesses.set(
          96,
          `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-96969696.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=96969696`,
        );
        yield* TestClock.adjust("5 seconds");
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([
          { hostId: LOCAL_DEVICE_HOST_ID, deviceId: TV_SERIAL, hostPids: [96], devicePids: [] },
        ]);
        expect(mirrorState.hostProcesses.has(96)).toBe(false);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(true);
        yield* TestClock.adjust("175 seconds");
        expect(yield* service.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID)).toEqual([]);
        expect(yield* service.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID)).toBe(false);

        // Two open Android devices + selectorless WS through DeviceHubProxy:
        // Proxy resolves serve-emu's defaultSerial (Device B) and pins ?device=B on the upstream WS.
        // Retiring Device A stops A's mirror while Device B's live viewer keeps receiving frames;
        // retiring Device B then closes the viewer and stops B's mirror.
        const wsHub = yield* Effect.acquireRelease(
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
        if (!wsHub.address()) {
          yield* Effect.promise(
            () => new Promise<void>((resolve) => wsHub.once("listening", resolve)),
          );
        }
        const wsHubAddress = wsHub.address();
        if (typeof wsHubAddress !== "object" || !wsHubAddress) throw new Error("Missing hub port");
        const hubOrigin = `http://127.0.0.1:${wsHubAddress.port}`;
        let pinnedUpstreamDevice: string | null = null;
        let hubServerSocket: NodeWS.WebSocket | undefined;
        const hubSocketReady = Promise.withResolvers<void>();
        const hubSocketClosed = Promise.withResolvers<void>();
        wsHub.on("connection", (socket, req) => {
          pinnedUpstreamDevice = new URL(req.url ?? "/", hubOrigin).searchParams.get("device");
          hubServerSocket = socket;
          socket.once("close", hubSocketClosed.resolve);
          socket.send(Uint8Array.of(0x11));
          hubSocketReady.resolve();
        });

        const twoDeviceHost = makeFakeAndroidHost({
          hubOrigin,
          hostProcesses: [
            [
              98,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-98989898.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=98989898`,
            ],
            [
              99,
              `adb -s ${OTHER_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-99999999.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=99999999`,
            ],
          ],
          deviceProcesses: [
            [TV_SERIAL, []],
            [OTHER_SERIAL, []],
          ],
          devicesList: () => [
            {
              id: TV_SERIAL,
              platform: "android",
              name: "TCL TV",
              version: "14",
              booted: true,
              physical: true,
            },
            {
              id: OTHER_SERIAL,
              platform: "android",
              name: "Pixel_8",
              version: "15",
              booted: true,
              physical: false,
            },
          ],
        });
        const twoDeviceService = yield* DeviceService.makeWithHosts(
          new Map([[twoDeviceHost.host.id, twoDeviceHost.host]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));
        const threadA = ThreadId.make("thread-selectorless-ws-a");
        const threadB = ThreadId.make("thread-selectorless-ws-b");
        yield* twoDeviceService.open(
          {
            threadId: threadA,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: TV_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        yield* twoDeviceService.open(
          {
            threadId: threadB,
            hostId: LOCAL_DEVICE_HOST_ID,
            deviceId: OTHER_SERIAL,
            platform: "android",
          },
          { openedByAgent: true },
        );
        const defaultSerialClient = HttpClient.make((request) =>
          Effect.succeed(
            HttpClientResponse.fromWeb(
              request,
              Response.json({ ok: true, defaultSerial: OTHER_SERIAL }),
            ),
          ),
        );
        const proxyServices = yield* Layer.build(
          HttpRouter.serve(
            DeviceHubProxy.layer.pipe(
              Layer.provide(Layer.succeed(HttpClient.HttpClient, defaultSerialClient)),
            ),
            { disableListenLog: true },
          ).pipe(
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
            Layer.provide(Layer.succeed(DeviceService.DeviceService, twoDeviceService)),
          ),
        );
        const proxyWsOrigin = HttpServer.formatAddress(
          Context.get(proxyServices, HttpServer.HttpServer).address,
        ).replace(/^http/, "ws");
        const receivedFrames: number[][] = [];
        const firstViewerFrame = Promise.withResolvers<void>();
        const secondViewerFrame = Promise.withResolvers<void>();
        const viewerClosed = Promise.withResolvers<void>();
        const viewer = yield* Effect.acquireRelease(
          Effect.sync(
            () =>
              new WebSocket(`${proxyWsOrigin}/api/device-hub/vendor/serve-emu/ws?wsTicket=test`),
          ),
          (socket) => Effect.sync(() => socket.close()),
        );
        viewer.binaryType = "arraybuffer";
        viewer.addEventListener(
          "error",
          () => firstViewerFrame.reject(new Error("Selectorless WebSocket upgrade failed")),
          { once: true },
        );
        viewer.addEventListener("close", () => viewerClosed.resolve(), { once: true });
        viewer.addEventListener("message", ({ data }) => {
          receivedFrames.push(Array.from(new Uint8Array(data as ArrayBuffer)));
          if (receivedFrames.length === 1) firstViewerFrame.resolve();
          else if (receivedFrames.length === 2) secondViewerFrame.resolve();
        });
        yield* Effect.promise(() =>
          Promise.all([hubSocketReady.promise, firstViewerFrame.promise]),
        );
        expect(pinnedUpstreamDevice).toBe(OTHER_SERIAL);

        // Retiring Device A stops A's mirror while Device B's viewer stays open and receives frames.
        yield* twoDeviceService.closeIdleAgentSessions(threadA, Effect.succeed(true));
        expect(twoDeviceHost.mirrorState.hostProcesses.has(98)).toBe(false);
        expect(twoDeviceHost.mirrorState.hostProcesses.has(99)).toBe(true);
        hubServerSocket!.send(Uint8Array.of(0x22));
        yield* Effect.promise(() => secondViewerFrame.promise);
        expect(receivedFrames).toEqual([[0x11], [0x22]]);

        // Retiring Device B closes B's viewer and stops B's mirror.
        yield* twoDeviceService.closeIdleAgentSessions(threadB, Effect.succeed(true));
        yield* Effect.promise(() => Promise.all([viewerClosed.promise, hubSocketClosed.promise]));
        expect(twoDeviceHost.mirrorState.hostProcesses.has(99)).toBe(false);

        // Settled bogus/historical device selectors are pruned and never re-scanned on later
        // selectorless requests.
        for (const ghost of ["ghost-1", "ghost-2", "ghost-3"]) {
          yield* service.trackAndroidMirrorActivity!(
            LOCAL_DEVICE_HOST_ID,
            DeviceId.make(ghost),
            Effect.void,
          );
        }
        mirrorState.commands.length = 0;
        yield* service.trackAndroidMirrorActivity!(LOCAL_DEVICE_HOST_ID, undefined, Effect.void);
        const scannedGhostArgs = mirrorState.commands.filter((cmd) =>
          cmd.args.some((arg) => arg.startsWith("ghost-")),
        );
        expect(scannedGhostArgs).toEqual([]);
      }),
  );

  it.effect(
    "stops an Android mirror warmed by boot or attach when open fails or is interrupted before session publication",
    () =>
      Effect.gen(function* () {
        const settingsLayer = yield* makeSettingsLayer;

        // Subcase A: boot warms emulator-5554 and spawns scrcpy PID 92, then post-boot refresh fails.
        let listCalls = 0;
        const avdId = DeviceId.make("Pixel_8");
        const bootFailHost = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [[OTHER_SERIAL, []]],
          devicesList: () => [
            {
              id: avdId,
              platform: "android",
              name: "Pixel_8",
              version: "15",
              booted: false,
              physical: false,
            },
          ],
        });
        const bootFailReady: DeviceHost.DeviceHostReady = {
          ...bootFailHost.ready,
          run: (command, args, options) =>
            command === "node" && args[0] === "-e"
              ? Effect.succeed({ code: 0, stdout: " V..... libx264 H.264", stderr: "" })
              : bootFailHost.ready.run(command, args, options),
          devices: {
            ...bootFailHost.ready.devices,
            list: Effect.suspend(() => {
              listCalls++;
              if (listCalls >= 2) {
                return Effect.fail(
                  new DeviceOperationError({
                    operation: "list devices",
                    reason: "command_failed",
                    cause: "adb listing failed after boot",
                  }),
                );
              }
              return bootFailHost.ready.devices.list;
            }),
            boot: () =>
              Effect.sync(() => {
                bootFailHost.mirrorState.hostProcesses.set(
                  92,
                  `adb -s ${OTHER_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-92929292.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=92929292`,
                );
                return OTHER_SERIAL;
              }),
          },
        };
        const wrappedBootFailHost: DeviceHost.DeviceHost["Service"] = {
          ...bootFailHost.host,
          ensureReady: () => Effect.succeed(bootFailReady),
          ensureAgentReady: () => Effect.succeed({ ...bootFailReady, agentDevice: null }),
          current: Effect.succeed(bootFailReady),
        };
        const bootFailService = yield* DeviceService.makeWithHosts(
          new Map([[wrappedBootFailHost.id, wrappedBootFailHost]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));
        const failedOpen = yield* bootFailService
          .open(
            {
              threadId: ThreadId.make("thread-boot-refresh-fail"),
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: avdId,
              platform: "android",
            },
            { openedByAgent: true },
          )
          .pipe(Effect.flip);
        expect(failedOpen._tag).toBe("DeviceOperationError");
        expect(bootFailHost.mirrorState.hostProcesses.has(92)).toBe(false);

        // Subcase B: open is interrupted mid-boot after the AVD booted & spawned scrcpy PID 93.
        const bootStarted = yield* Deferred.make<void>();
        let avdBooted = false;
        const interruptHost = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [[OTHER_SERIAL, []]],
          devicesList: () => [
            {
              id: avdId,
              platform: "android",
              name: "Pixel_8",
              version: "15",
              booted: false,
              physical: false,
            },
          ],
        });
        const interruptReady: DeviceHost.DeviceHostReady = {
          ...interruptHost.ready,
          run: (command, args, options) =>
            command === "node" && args[0] === "-e"
              ? Effect.succeed({ code: 0, stdout: " V..... libx264 H.264", stderr: "" })
              : interruptHost.ready.run(command, args, options),
          devices: {
            ...interruptHost.ready.devices,
            list: Effect.sync(() => ({
              devices: avdBooted
                ? [
                    {
                      id: OTHER_SERIAL,
                      platform: "android" as const,
                      name: "Pixel_8",
                      version: "15",
                      booted: true,
                      physical: false,
                    },
                  ]
                : [
                    {
                      id: avdId,
                      platform: "android" as const,
                      name: "Pixel_8",
                      version: "15",
                      booted: false,
                      physical: false,
                    },
                  ],
              detail: undefined,
            })),
            boot: () =>
              Effect.sync(() => {
                avdBooted = true;
                interruptHost.mirrorState.hostProcesses.set(
                  93,
                  `adb -s ${OTHER_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-93939393.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=93939393`,
                );
              }).pipe(
                Effect.andThen(Deferred.succeed(bootStarted, undefined)),
                Effect.andThen(Effect.never),
              ),
          },
        };
        const wrappedInterruptHost: DeviceHost.DeviceHost["Service"] = {
          ...interruptHost.host,
          ensureReady: () => Effect.succeed(interruptReady),
          ensureAgentReady: () => Effect.succeed({ ...interruptReady, agentDevice: null }),
          current: Effect.succeed(interruptReady),
        };
        const interruptService = yield* DeviceService.makeWithHosts(
          new Map([[wrappedInterruptHost.id, wrappedInterruptHost]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));
        const openFiber = yield* Effect.forkChild(
          interruptService.open(
            {
              threadId: ThreadId.make("thread-boot-interrupted"),
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: avdId,
              platform: "android",
            },
            { openedByAgent: true },
          ),
        );
        yield* Deferred.await(bootStarted);
        yield* Fiber.interrupt(openFiber);
        expect(interruptHost.mirrorState.hostProcesses.has(93)).toBe(false);

        // Subcase C: failed attach on a device held by an active user session leaves its mirror running.
        let failAttach = false;
        const activeHost = makeFakeAndroidHost({
          hostProcesses: [
            [
              94,
              `adb -s ${TV_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-94949494.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=94949494`,
            ],
          ],
          deviceProcesses: [[TV_SERIAL, []]],
        });
        const activeReady: DeviceHost.DeviceHostReady = {
          ...activeHost.ready,
          devices: {
            ...activeHost.ready.devices,
            attach: () =>
              failAttach
                ? Effect.fail(
                    new DeviceOperationError({
                      operation: "attach",
                      reason: "command_failed",
                      cause: "attach failed",
                    }),
                  )
                : Effect.void,
          },
        };
        const wrappedActiveHost: DeviceHost.DeviceHost["Service"] = {
          ...activeHost.host,
          ensureReady: () => Effect.succeed(activeReady),
          ensureAgentReady: () => Effect.succeed({ ...activeReady, agentDevice: null }),
          current: Effect.succeed(activeReady),
        };
        const activeService = yield* DeviceService.makeWithHosts(
          new Map([[wrappedActiveHost.id, wrappedActiveHost]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));
        yield* activeService.open({
          threadId: ThreadId.make("thread-user-panel-active"),
          hostId: LOCAL_DEVICE_HOST_ID,
          deviceId: TV_SERIAL,
          platform: "android",
        });
        failAttach = true;
        const failedAttach = yield* activeService
          .open(
            {
              threadId: ThreadId.make("thread-agent-attach-fail"),
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: TV_SERIAL,
              platform: "android",
            },
            { openedByAgent: true },
          )
          .pipe(Effect.flip);
        expect(failedAttach._tag).toBe("DeviceOperationError");
        expect(activeHost.mirrorState.hostProcesses.has(94)).toBe(true);

        // Subcase D: boot() returns after a warmAndroidStream timeout (no scrcpy spawned yet),
        // then post-boot refresh fails -> deferred cleanup stays queued and stops a late mirror at 25s.
        let timeoutListCalls = 0;
        const warmupTimeoutHost = makeFakeAndroidHost({
          hostProcesses: [],
          deviceProcesses: [[OTHER_SERIAL, []]],
          devicesList: () => [
            {
              id: avdId,
              platform: "android",
              name: "Pixel_8",
              version: "15",
              booted: false,
              physical: false,
            },
          ],
        });
        const warmupTimeoutReady: DeviceHost.DeviceHostReady = {
          ...warmupTimeoutHost.ready,
          run: (command, args, options) =>
            command === "node" && args[0] === "-e"
              ? Effect.succeed({ code: 0, stdout: " V..... libx264 H.264", stderr: "" })
              : warmupTimeoutHost.ready.run(command, args, options),
          devices: {
            ...warmupTimeoutHost.ready.devices,
            list: Effect.suspend(() => {
              timeoutListCalls++;
              return timeoutListCalls >= 2
                ? Effect.fail(
                    new DeviceOperationError({
                      operation: "list devices",
                      reason: "command_failed",
                      cause: "adb listing failed after warmup timeout",
                    }),
                  )
                : warmupTimeoutHost.ready.devices.list;
            }),
            boot: () => Effect.succeed(OTHER_SERIAL),
          },
        };
        const wrappedWarmupTimeoutHost: DeviceHost.DeviceHost["Service"] = {
          ...warmupTimeoutHost.host,
          ensureReady: () => Effect.succeed(warmupTimeoutReady),
          ensureAgentReady: () => Effect.succeed({ ...warmupTimeoutReady, agentDevice: null }),
          current: Effect.succeed(warmupTimeoutReady),
        };
        const warmupTimeoutService = yield* DeviceService.makeWithHosts(
          new Map([[wrappedWarmupTimeoutHost.id, wrappedWarmupTimeoutHost]]),
        ).pipe(Effect.provide(Layer.mergeAll(settingsLayer, NodeCrypto.layer)));
        const failedAfterTimeout = yield* warmupTimeoutService
          .open(
            {
              threadId: ThreadId.make("thread-boot-warmup-timeout"),
              hostId: LOCAL_DEVICE_HOST_ID,
              deviceId: avdId,
              platform: "android",
            },
            { openedByAgent: true },
          )
          .pipe(Effect.flip);
        expect(failedAfterTimeout._tag).toBe("DeviceOperationError");
        expect(
          yield* warmupTimeoutService.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID),
        ).toBe(true);
        yield* TestClock.adjust("5 seconds");
        expect(
          yield* warmupTimeoutService.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID),
        ).toEqual([]);
        yield* TestClock.adjust("15 seconds");
        expect(
          yield* warmupTimeoutService.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID),
        ).toEqual([]);
        warmupTimeoutHost.mirrorState.hostProcesses.set(
          97,
          `adb -s ${OTHER_SERIAL} shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-97979797.jar app_process / com.genymobile.scrcpy.Server 4.0 scid=97979797`,
        );
        yield* TestClock.adjust("30 seconds");
        expect(
          yield* warmupTimeoutService.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID),
        ).toEqual([
          { hostId: LOCAL_DEVICE_HOST_ID, deviceId: OTHER_SERIAL, hostPids: [97], devicePids: [] },
        ]);
        expect(warmupTimeoutHost.mirrorState.hostProcesses.has(97)).toBe(false);
        expect(
          yield* warmupTimeoutService.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID),
        ).toBe(true);
        yield* TestClock.adjust("130 seconds");
        expect(
          yield* warmupTimeoutService.retryPendingAndroidMirrors(LOCAL_DEVICE_HOST_ID),
        ).toEqual([]);
        expect(
          yield* warmupTimeoutService.hasPendingAndroidMirrorCleanup(LOCAL_DEVICE_HOST_ID),
        ).toBe(false);
      }),
  );

  it.effect(
    "DeviceHubProxy preserves upstream EAS preview URL and auth for a single-session selectorless Android WebSocket without querying api.expo.dev",
    () =>
      Effect.gen(function* () {
        const previewHub = yield* Effect.acquireRelease(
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
        if (!previewHub.address()) {
          yield* Effect.promise(
            () => new Promise<void>((resolve) => previewHub.once("listening", resolve)),
          );
        }
        const previewAddress = previewHub.address();
        if (typeof previewAddress !== "object" || !previewAddress) {
          throw new Error("Missing preview hub port");
        }
        const seenProtocol = Promise.withResolvers<string | undefined>();
        const seenUrl = Promise.withResolvers<string | undefined>();
        previewHub.on("connection", (socket, req) => {
          seenProtocol.resolve(req.headers["sec-websocket-protocol"]);
          seenUrl.resolve(req.url);
          socket.send(Uint8Array.of(0x42));
        });

        const forbiddenApiClient = HttpClient.make((request) =>
          Effect.die(`Unexpected HTTP request to ${request.url}`),
        );
        const easHostId = DeviceHostId.make("eas");
        const services = yield* Layer.build(
          HttpRouter.serve(
            DeviceHubProxy.layer.pipe(
              Layer.provide(Layer.succeed(HttpClient.HttpClient, forbiddenApiClient)),
            ),
            { disableListenLog: true },
          ).pipe(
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
                    hostId: easHostId,
                    hub: { origin: "https://api.expo.dev" },
                    upstream: (hubPath: string) =>
                      Effect.succeed({
                        url: `http://127.0.0.1:${previewAddress.port}${hubPath}`,
                        headers: { authorization: "Bearer eas-preview-secret" },
                        protocols: ["serve-emu.token.eas-preview-secret"],
                      }),
                  } as unknown as DeviceService.DeviceReadiness),
                trackAndroidMirrorStream: () =>
                  Effect.die("Upstream cloud host must skip local serve-emu mirror tracking"),
                trackAndroidMirrorActivity: () =>
                  Effect.die("Upstream cloud host must skip local serve-emu mirror activity"),
              }),
            ),
          ),
        );
        const proxyOrigin = HttpServer.formatAddress(
          Context.get(services, HttpServer.HttpServer).address,
        ).replace(/^http/, "ws");
        const receivedFrame = Promise.withResolvers<number[]>();
        const client = yield* Effect.acquireRelease(
          Effect.sync(
            () =>
              new WebSocket(
                `${proxyOrigin}/api/device-hub/vendor/serve-emu/ws?hostId=eas&wsTicket=test`,
              ),
          ),
          (socket) => Effect.sync(() => socket.close()),
        );
        client.binaryType = "arraybuffer";
        client.addEventListener("error", () => receivedFrame.reject(new Error("EAS WS failed")), {
          once: true,
        });
        client.addEventListener(
          "message",
          ({ data }) => receivedFrame.resolve(Array.from(new Uint8Array(data as ArrayBuffer))),
          { once: true },
        );
        const [protocol, url, frame] = yield* Effect.promise(() =>
          Promise.all([seenProtocol.promise, seenUrl.promise, receivedFrame.promise]),
        );
        expect(protocol).toBe("serve-emu.token.eas-preview-secret");
        expect(url).toBe("/vendor/serve-emu/ws");
        expect(frame).toEqual([0x42]);
      }),
  );
});
