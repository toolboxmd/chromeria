import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";

import type * as ProcessRunner from "../processRunner.ts";
import type * as DeviceHost from "./DeviceHost.ts";

const COMMAND_TIMEOUT_MS = 5_000;
const TERM_GRACE_PERIOD = Duration.millis(250);
const SCRCPY_MAIN_CLASS = "com.genymobile.scrcpy.Server";
const ADB_EXECUTABLE = /(?:^|[\\/])adb(?:\.exe)?$/i;
const APP_PROCESS_EXECUTABLE = /(?:^|\/)app_process(?:32|64)?$/;
const SCID_TOKEN = /^scid=([0-9a-fA-F]{1,16})$/;
const FORWARD_LINE = /^(\S+)\s+(tcp:\d+)\s+localabstract:scrcpy_([0-9a-fA-F]{1,16})$/;

// Inspects /proc directly so older and newer Android shells return full cmdlines without ps truncation.
const DEVICE_LIST_SCRCPY_SCRIPT =
  'for p in /proc/[0-9]*; do pid=${p##*/}; [ "$pid" = "$$" ] && continue; [ -r "$p/cmdline" ] || continue; cmd=$(tr \'\\0\' \' \' < "$p/cmdline" 2>/dev/null); case "$cmd" in *com.genymobile.scrcpy.Server*) printf \'%s %s\\n\' "$pid" "$cmd" ;; esac; done';

export interface ScrcpyProcessInfo {
  readonly pid: number;
  readonly scid?: string;
}

export interface AndroidMirrorStopSummary {
  readonly hostPids: ReadonlyArray<number>;
  readonly devicePids: ReadonlyArray<number>;
}

const extractScid = (tokens: ReadonlyArray<string>): string | undefined => {
  for (const token of tokens) {
    const match = SCID_TOKEN.exec(token);
    if (match?.[1]) return match[1].toLowerCase();
  }
  return undefined;
};

const targetsSerial = (tokens: ReadonlyArray<string>, serial: string): boolean => {
  for (let i = 1; i < tokens.length; i++) {
    const token = tokens[i];
    if (token === "-s" && tokens[i + 1] === serial) return true;
    if (token === `-s${serial}`) return true;
  }
  return false;
};

/** Parses `ps -ww -eo pid=,command=` lines for host `adb -s <serial> ... com.genymobile.scrcpy.Server` processes. */
export const parseHostScrcpyProcesses = (
  psOutput: string,
  serial: string,
): ReadonlyArray<ScrcpyProcessInfo> => {
  const results: Array<ScrcpyProcessInfo> = [];
  for (const line of psOutput.split(/\r?\n/)) {
    const match = /^\s*(\d+)\s+(.+)$/.exec(line);
    if (!match) continue;
    const pid = Number(match[1]);
    if (!Number.isSafeInteger(pid) || pid <= 0) continue;
    const tokens = match[2]!.trim().split(/\s+/);
    if (tokens.length < 4) continue;
    if (!ADB_EXECUTABLE.test(tokens[0] ?? "")) continue;
    if (!targetsSerial(tokens, serial)) continue;
    if (!tokens.includes(SCRCPY_MAIN_CLASS)) continue;
    const scid = extractScid(tokens);
    results.push(scid === undefined ? { pid } : { pid, scid });
  }
  return results;
};

/** Parses `<pid> <cmdline>` lines for on-device `app_process ... com.genymobile.scrcpy.Server` processes. */
export const parseDeviceScrcpyProcesses = (output: string): ReadonlyArray<ScrcpyProcessInfo> => {
  const results: Array<ScrcpyProcessInfo> = [];
  for (const line of output.split(/\r?\n/)) {
    const match = /^\s*(\d+)\s+(.+)$/.exec(line);
    if (!match) continue;
    const pid = Number(match[1]);
    if (!Number.isSafeInteger(pid) || pid <= 0) continue;
    const tokens = match[2]!.trim().split(/\s+/);
    if (tokens.length < 2) continue;
    if (!APP_PROCESS_EXECUTABLE.test(tokens[0] ?? "")) continue;
    if (!tokens.includes(SCRCPY_MAIN_CLASS)) continue;
    const scid = extractScid(tokens);
    results.push(scid === undefined ? { pid } : { pid, scid });
  }
  return results;
};

/** Parses `adb forward --list` lines matching `serial` and any observed `scid`s. */
export const parseScrcpyForwardPorts = (
  forwardListOutput: string,
  serial: string,
  scids: ReadonlySet<string>,
): ReadonlyArray<string> => {
  if (scids.size === 0) return [];
  const ports: Array<string> = [];
  for (const line of forwardListOutput.split(/\r?\n/)) {
    const match = FORWARD_LINE.exec(line.trim());
    if (!match) continue;
    if (match[1] !== serial) continue;
    if (!scids.has(match[3]!.toLowerCase())) continue;
    ports.push(match[2]!);
  }
  return ports;
};

/**
 * Stops any host `adb` scrcpy client and on-device `com.genymobile.scrcpy.Server`
 * process for `serial`, cleans up lingering scrcpy forwards/jars for observed scids,
 * and reports the confirmed stopped host and device PIDs.
 */
export const stopAndroidMirror = Effect.fn("androidMirrorLifecycle.stopAndroidMirror")(function* (
  run: DeviceHost.DeviceHostReady["run"],
  serial: string,
): Effect.fn.Return<AndroidMirrorStopSummary> {
  const listHost = () =>
    run("ps", ["-ww", "-eo", "pid=,command="], { timeoutMs: COMMAND_TIMEOUT_MS }).pipe(
      Effect.map((result) =>
        result.code === 0 ? parseHostScrcpyProcesses(result.stdout, serial) : [],
      ),
    );

  const listDevice = () =>
    run("adb", ["-s", serial, "shell", DEVICE_LIST_SCRCPY_SCRIPT], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    }).pipe(
      Effect.map((result) => (result.code === 0 ? parseDeviceScrcpyProcesses(result.stdout) : [])),
    );

  const initialHost = yield* listHost();
  const initialDevice = yield* listDevice();
  if (initialHost.length === 0 && initialDevice.length === 0) {
    return { hostPids: [], devicePids: [] };
  }

  const scids = new Set<string>();
  for (const proc of [...initialHost, ...initialDevice]) {
    if (proc.scid !== undefined) scids.add(proc.scid);
  }

  const initialHostPids = [...new Set(initialHost.map((proc) => proc.pid))];
  const observedDevicePids = new Set(initialDevice.map((proc) => proc.pid));

  let survivingHostPids = new Set<number>();
  if (initialHostPids.length > 0) {
    yield* run("kill", ["-TERM", ...initialHostPids.map(String)], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    });
    const initialHostSet = new Set(initialHostPids);
    let afterTerm = (yield* listHost()).filter((proc) => initialHostSet.has(proc.pid));
    if (afterTerm.length > 0) {
      yield* Effect.sleep(TERM_GRACE_PERIOD);
      afterTerm = (yield* listHost()).filter((proc) => initialHostSet.has(proc.pid));
    }
    if (afterTerm.length > 0) {
      yield* run("kill", ["-KILL", ...afterTerm.map((proc) => String(proc.pid))], {
        timeoutMs: COMMAND_TIMEOUT_MS,
      });
      const afterKill = (yield* listHost()).filter((proc) => initialHostSet.has(proc.pid));
      survivingHostPids = new Set(afterKill.map((proc) => proc.pid));
    }
  }

  // Re-check the device after host termination: adbd often tears down app_process on its own,
  // while orphaned or Wi-Fi adb sessions can leave com.genymobile.scrcpy.Server running.
  let remainingDevice = yield* listDevice();
  for (const proc of remainingDevice) {
    observedDevicePids.add(proc.pid);
    if (proc.scid !== undefined) scids.add(proc.scid);
  }

  let survivingDevicePids = new Set<number>();
  if (remainingDevice.length > 0) {
    const targetDevicePids = [...new Set(remainingDevice.map((proc) => proc.pid))];
    const targetDeviceSet = new Set(targetDevicePids);
    yield* run("adb", ["-s", serial, "shell", "kill", "-TERM", ...targetDevicePids.map(String)], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    });
    remainingDevice = (yield* listDevice()).filter((proc) => targetDeviceSet.has(proc.pid));
    if (remainingDevice.length > 0) {
      yield* Effect.sleep(TERM_GRACE_PERIOD);
      remainingDevice = (yield* listDevice()).filter((proc) => targetDeviceSet.has(proc.pid));
    }
    if (remainingDevice.length > 0) {
      yield* run(
        "adb",
        [
          "-s",
          serial,
          "shell",
          "kill",
          "-KILL",
          ...remainingDevice.map((proc) => String(proc.pid)),
        ],
        { timeoutMs: COMMAND_TIMEOUT_MS },
      );
      const afterKill = (yield* listDevice()).filter((proc) => targetDeviceSet.has(proc.pid));
      survivingDevicePids = new Set(afterKill.map((proc) => proc.pid));
    }
  }

  const hostPids = initialHostPids.filter((pid) => !survivingHostPids.has(pid));
  const devicePids = [...observedDevicePids].filter((pid) => !survivingDevicePids.has(pid));

  if ((hostPids.length > 0 || devicePids.length > 0) && scids.size > 0) {
    const listedForwards = yield* run("adb", ["-s", serial, "forward", "--list"], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    });
    if (listedForwards.code === 0) {
      for (const spec of parseScrcpyForwardPorts(listedForwards.stdout, serial, scids)) {
        yield* run("adb", ["-s", serial, "forward", "--remove", spec], {
          timeoutMs: COMMAND_TIMEOUT_MS,
        });
      }
    }
    const workingJars = [...scids].map((scid) => `/data/local/tmp/serve-emu-scrcpy-${scid}.jar`);
    yield* run("adb", ["-s", serial, "shell", "rm", "-f", ...workingJars], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    });
  }

  return { hostPids, devicePids };
});

/** Runs mirror cleanup commands locally when the local device hub has not started yet. */
export const makeLocalMirrorRunner = (
  runner: ProcessRunner.ProcessRunner["Service"],
  hostPlatform: NodeJS.Platform,
  environment: NodeJS.ProcessEnv,
): DeviceHost.DeviceHostReady["run"] => {
  const sdkRoot = environment.ANDROID_HOME?.trim() || environment.ANDROID_SDK_ROOT?.trim();
  const pathSep = hostPlatform === "win32" ? ";" : ":";
  const currentPath = environment.PATH ?? environment.Path ?? "";
  const extraPaths = [
    ...(sdkRoot ? [`${sdkRoot}/platform-tools`] : []),
    ...(environment.HOME
      ? [
          `${environment.HOME}/Library/Android/sdk/platform-tools`,
          `${environment.HOME}/Android/Sdk/platform-tools`,
        ]
      : []),
  ];
  const env: NodeJS.ProcessEnv = {
    ...environment,
    PATH: [...extraPaths, currentPath].filter(Boolean).join(pathSep),
  };
  return (command, args, options) =>
    runner
      .run({
        command,
        args,
        env,
        timeout: Duration.millis(options?.timeoutMs ?? COMMAND_TIMEOUT_MS),
        timeoutBehavior: "timedOutResult",
        ...(options?.stdin === undefined ? {} : { stdin: options.stdin }),
        ...(options?.maxOutputBytes === undefined
          ? {}
          : { maxOutputBytes: options.maxOutputBytes }),
      })
      .pipe(
        Effect.map((result) => ({
          stdout: result.stdout,
          stderr: result.stderr,
          code: result.timedOut ? 124 : Number(result.code ?? 127),
        })),
        Effect.catch((cause) => Effect.succeed({ stdout: "", stderr: String(cause), code: 127 })),
      );
};
