import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";

import type * as ProcessRunner from "../processRunner.ts";
import type * as DeviceHost from "./DeviceHost.ts";

const COMMAND_TIMEOUT_MS = 5_000;
const TERM_GRACE_PERIOD = Duration.millis(250);
const SCRCPY_MAIN_CLASS = "com.genymobile.scrcpy.Server";
const ADB_EXECUTABLE = /(?:^|[\\/])adb(?:\.exe)?$/i;
const APP_PROCESS_EXECUTABLE = /(?:^|\/)app_process(?:32|64)?$/;
const SERVE_EMU_CLASSPATH_TOKEN =
  /^CLASSPATH=\/data\/local\/tmp\/serve-emu-scrcpy-([0-9a-fA-F]{1,16})\.jar$/;
const SCID_TOKEN = /^scid=([0-9a-fA-F]{1,16})$/;
const FORWARD_LINE = /^(\S+)\s+(tcp:\d+)\s+localabstract:scrcpy_([0-9a-fA-F]{1,16})$/;
const WINDOWS_LIST_ADB_SCRIPT =
  'Get-CimInstance Win32_Process -Filter "Name=\'adb.exe\'" | ForEach-Object { "$($_.ProcessId) $($_.CommandLine)" }';

// Inspects /proc directly so older and newer Android shells return full cmdlines without ps truncation,
// and emits the serve-emu CLASSPATH from /proc/<pid>/environ so standalone scrcpy sessions are skipped.
const DEVICE_LIST_SCRCPY_SCRIPT =
  'for p in /proc/[0-9]*; do pid=${p##*/}; [ "$pid" = "$$" ] && continue; [ -r "$p/cmdline" ] || continue; cmd=$(tr \'\\0\' \' \' < "$p/cmdline" 2>/dev/null); case "$cmd" in *com.genymobile.scrcpy.Server*) cp=""; if [ -r "$p/environ" ]; then for kv in $(tr \'\\0\' \'\\n\' < "$p/environ" 2>/dev/null); do case "$kv" in CLASSPATH=/data/local/tmp/serve-emu-scrcpy-*.jar) cp="$kv"; break ;; esac; done; fi; if [ -n "$cp" ]; then printf \'%s %s %s\\n\' "$pid" "$cp" "$cmd"; else printf \'%s %s\\n\' "$pid" "$cmd"; fi ;; esac; done';

export interface ScrcpyProcessInfo {
  readonly pid: number;
  readonly scid?: string;
}

export interface AndroidMirrorStopSummary {
  readonly hostPids: ReadonlyArray<number>;
  readonly devicePids: ReadonlyArray<number>;
  readonly verified: boolean;
}

type ProcessListResult =
  | { readonly ok: true; readonly processes: ReadonlyArray<ScrcpyProcessInfo> }
  | { readonly ok: false };

const extractScid = (tokens: ReadonlyArray<string>): string | undefined => {
  for (const token of tokens) {
    const match = SCID_TOKEN.exec(token);
    if (match?.[1]) return match[1].toLowerCase();
  }
  return undefined;
};

const extractServeEmuClasspathScid = (tokens: ReadonlyArray<string>): string | undefined => {
  for (const token of tokens) {
    const match = SERVE_EMU_CLASSPATH_TOKEN.exec(token);
    if (match?.[1]) return match[1].toLowerCase();
  }
  return undefined;
};

const targetsSerial = (tokens: ReadonlyArray<string>, serial: string): boolean => {
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i];
    if (token === "-s" && tokens[i + 1] === serial) return true;
    if (token === `-s${serial}`) return true;
  }
  return false;
};

/**
 * Splits a process command line into its executable token and argument tokens,
 * supporting quoted executable paths (e.g. Windows `"C:\Program Files\...\adb.exe" -s ...`).
 */
const splitExecutableAndArgs = (
  command: string,
): { readonly executable: string; readonly args: ReadonlyArray<string> } | undefined => {
  const trimmed = command.trim();
  if (trimmed.length === 0) return undefined;
  if (trimmed.startsWith('"')) {
    const closingQuote = trimmed.indexOf('"', 1);
    if (closingQuote <= 1) return undefined;
    const executable = trimmed.slice(1, closingQuote);
    const rest = trimmed.slice(closingQuote + 1).trim();
    return { executable, args: rest.length === 0 ? [] : rest.split(/\s+/) };
  }
  const tokens = trimmed.split(/\s+/);
  return { executable: tokens[0]!, args: tokens.slice(1) };
};

/**
 * Parses `ps -ww -eo pid=,command=` (or Windows CIM `pid command`) lines for hub-owned host
 * `adb -s <serial> shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-<scid>.jar ...` processes.
 */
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
    const parsed = splitExecutableAndArgs(match[2]!);
    if (!parsed) continue;
    if (!ADB_EXECUTABLE.test(parsed.executable)) continue;
    const shellIndex = parsed.args.indexOf("shell");
    if (shellIndex < 1) continue;
    const beforeShell = parsed.args.slice(0, shellIndex);
    const afterShell = parsed.args.slice(shellIndex + 1);
    if (!beforeShell[0]?.startsWith("-")) continue;
    if (!targetsSerial(beforeShell, serial)) continue;
    if (!afterShell.includes(SCRCPY_MAIN_CLASS)) continue;
    const jarScid = extractServeEmuClasspathScid(afterShell);
    if (jarScid === undefined) continue;
    const argScid = extractScid(afterShell);
    if (argScid !== undefined && argScid !== jarScid) continue;
    results.push({ pid, scid: argScid ?? jarScid });
  }
  return results;
};

/** Parses `<pid> CLASSPATH=/data/local/tmp/serve-emu-scrcpy-<scid>.jar <cmdline>` lines for hub-owned on-device scrcpy processes. */
export const parseDeviceScrcpyProcesses = (output: string): ReadonlyArray<ScrcpyProcessInfo> => {
  const results: Array<ScrcpyProcessInfo> = [];
  for (const line of output.split(/\r?\n/)) {
    const match = /^\s*(\d+)\s+(.+)$/.exec(line);
    if (!match) continue;
    const pid = Number(match[1]);
    if (!Number.isSafeInteger(pid) || pid <= 0) continue;
    const tokens = match[2]!.trim().split(/\s+/);
    const classpathMatch = SERVE_EMU_CLASSPATH_TOKEN.exec(tokens[0] ?? "");
    const jarScid = classpathMatch?.[1]?.toLowerCase();
    if (jarScid === undefined) continue;
    const cmdTokens = tokens.slice(1);
    if (cmdTokens.length < 2) continue;
    if (!APP_PROCESS_EXECUTABLE.test(cmdTokens[0] ?? "")) continue;
    if (!cmdTokens.includes(SCRCPY_MAIN_CLASS)) continue;
    const argScid = extractScid(cmdTokens);
    if (argScid !== undefined && argScid !== jarScid) continue;
    results.push({ pid, scid: argScid ?? jarScid });
  }
  return results;
};

/** Parses `adb forward --list` lines matching `serial` and any observed hub-owned `scid`s. */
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

const confirmGone = (unconfirmed: Set<number>, live: ReadonlyArray<ScrcpyProcessInfo>): void => {
  const liveSet = new Set(live.map((proc) => proc.pid));
  for (const pid of unconfirmed) {
    if (!liveSet.has(pid)) unconfirmed.delete(pid);
  }
};

/**
 * Stops hub-owned host `adb` and on-device `com.genymobile.scrcpy.Server` processes for `serial`,
 * cleans up lingering scrcpy forwards/jars for observed scids, and reports only confirmed stopped PIDs.
 */
export const stopAndroidMirror = Effect.fn("androidMirrorLifecycle.stopAndroidMirror")(function* (
  run: DeviceHost.DeviceHostReady["run"],
  serial: string,
  options?: { readonly hostPlatform?: NodeJS.Platform },
): Effect.fn.Return<AndroidMirrorStopSummary> {
  const isWindowsHost = options?.hostPlatform === "win32";

  const listHost = (): Effect.Effect<ProcessListResult> =>
    (isWindowsHost
      ? run("powershell.exe", ["-NoProfile", "-Command", WINDOWS_LIST_ADB_SCRIPT], {
          timeoutMs: COMMAND_TIMEOUT_MS,
        })
      : run("ps", ["-ww", "-eo", "pid=,command="], { timeoutMs: COMMAND_TIMEOUT_MS })
    ).pipe(
      Effect.map((result): ProcessListResult =>
        result.code === 0
          ? { ok: true, processes: parseHostScrcpyProcesses(result.stdout, serial) }
          : { ok: false },
      ),
    );

  const signalHostPids = (pids: ReadonlyArray<number>, force: boolean) =>
    isWindowsHost
      ? run(
          "taskkill",
          [...(force ? ["/F"] : []), ...pids.flatMap((pid) => ["/PID", String(pid)])],
          { timeoutMs: COMMAND_TIMEOUT_MS },
        )
      : run("kill", [force ? "-KILL" : "-TERM", ...pids.map(String)], {
          timeoutMs: COMMAND_TIMEOUT_MS,
        });

  const listDevice = (): Effect.Effect<ProcessListResult> =>
    run("adb", ["-s", serial, "shell", DEVICE_LIST_SCRCPY_SCRIPT], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    }).pipe(
      Effect.map((result): ProcessListResult =>
        result.code === 0
          ? { ok: true, processes: parseDeviceScrcpyProcesses(result.stdout) }
          : { ok: false },
      ),
    );

  const initialHost = yield* listHost();
  const initialDevice = yield* listDevice();
  const initialHostProcesses = initialHost.ok ? initialHost.processes : [];
  const initialDeviceProcesses = initialDevice.ok ? initialDevice.processes : [];

  const scids = new Set<string>();
  for (const proc of initialHostProcesses) {
    if (proc.scid !== undefined) scids.add(proc.scid);
  }
  for (const proc of initialDeviceProcesses) {
    if (proc.scid !== undefined) scids.add(proc.scid);
  }

  if (initialHostProcesses.length === 0 && initialDeviceProcesses.length === 0) {
    return { hostPids: [], devicePids: [], verified: initialHost.ok && initialDevice.ok };
  }

  const initialHostPids = [...new Set(initialHostProcesses.map((proc) => proc.pid))];
  const unconfirmedHostPids = new Set(initialHostPids);
  let hostVerified = initialHost.ok;

  if (initialHostPids.length > 0) {
    yield* signalHostPids(initialHostPids, false);
    const afterTerm = yield* listHost();
    if (!afterTerm.ok) {
      hostVerified = false;
    } else {
      confirmGone(unconfirmedHostPids, afterTerm.processes);
      if (unconfirmedHostPids.size > 0) {
        yield* Effect.sleep(TERM_GRACE_PERIOD);
        const afterGrace = yield* listHost();
        if (!afterGrace.ok) {
          hostVerified = false;
        } else {
          confirmGone(unconfirmedHostPids, afterGrace.processes);
          if (unconfirmedHostPids.size > 0) {
            yield* signalHostPids([...unconfirmedHostPids], true);
            const afterKill = yield* listHost();
            if (!afterKill.ok) {
              hostVerified = false;
            } else {
              confirmGone(unconfirmedHostPids, afterKill.processes);
            }
          }
        }
      }
    }
  }

  const observedDevicePids = new Set(initialDeviceProcesses.map((proc) => proc.pid));
  const unconfirmedDevicePids = new Set(observedDevicePids);
  let deviceVerified = initialDevice.ok;

  // Re-check the device after host termination: adbd often tears down app_process on its own,
  // while orphaned or Wi-Fi adb sessions can leave com.genymobile.scrcpy.Server running.
  const deviceAfterHost = initialHostPids.length > 0 ? yield* listDevice() : initialDevice;
  let remainingDeviceProcesses: ReadonlyArray<ScrcpyProcessInfo> = [];
  if (!deviceAfterHost.ok) {
    deviceVerified = false;
  } else {
    deviceVerified = true;
    for (const proc of deviceAfterHost.processes) {
      if (!observedDevicePids.has(proc.pid)) {
        observedDevicePids.add(proc.pid);
        unconfirmedDevicePids.add(proc.pid);
      }
      if (proc.scid !== undefined) scids.add(proc.scid);
    }
    confirmGone(unconfirmedDevicePids, deviceAfterHost.processes);
    remainingDeviceProcesses = deviceAfterHost.processes;
  }

  if (remainingDeviceProcesses.length > 0) {
    const targetDevicePids = [...new Set(remainingDeviceProcesses.map((proc) => proc.pid))];
    yield* run("adb", ["-s", serial, "shell", "kill", "-TERM", ...targetDevicePids.map(String)], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    });
    const afterTerm = yield* listDevice();
    if (!afterTerm.ok) {
      deviceVerified = false;
    } else {
      confirmGone(unconfirmedDevicePids, afterTerm.processes);
      let stillAlive = targetDevicePids.filter((pid) => unconfirmedDevicePids.has(pid));
      if (stillAlive.length > 0) {
        yield* Effect.sleep(TERM_GRACE_PERIOD);
        const afterGrace = yield* listDevice();
        if (!afterGrace.ok) {
          deviceVerified = false;
        } else {
          confirmGone(unconfirmedDevicePids, afterGrace.processes);
          stillAlive = targetDevicePids.filter((pid) => unconfirmedDevicePids.has(pid));
          if (stillAlive.length > 0) {
            yield* run("adb", ["-s", serial, "shell", "kill", "-KILL", ...stillAlive.map(String)], {
              timeoutMs: COMMAND_TIMEOUT_MS,
            });
            const afterKill = yield* listDevice();
            if (!afterKill.ok) {
              deviceVerified = false;
            } else {
              confirmGone(unconfirmedDevicePids, afterKill.processes);
            }
          }
        }
      }
    }
  }

  const hostPids = initialHostPids.filter((pid) => !unconfirmedHostPids.has(pid));
  const devicePids = [...observedDevicePids].filter((pid) => !unconfirmedDevicePids.has(pid));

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

  const verified =
    hostVerified &&
    deviceVerified &&
    unconfirmedHostPids.size === 0 &&
    unconfirmedDevicePids.size === 0;

  return { hostPids, devicePids, verified };
});

/** Runs mirror cleanup commands locally when the local device hub has not started yet. */
export const makeLocalMirrorRunner = (
  runner: ProcessRunner.ProcessRunner["Service"],
  hostPlatform: NodeJS.Platform,
  environment: NodeJS.ProcessEnv,
): DeviceHost.DeviceHostReady["run"] => {
  const isWindows = hostPlatform === "win32";
  const sep = isWindows ? "\\" : "/";
  const joinPath = (base: string, ...parts: ReadonlyArray<string>) =>
    [base.replace(/[\\/]+$/, ""), ...parts].join(sep);
  const pathSep = isWindows ? ";" : ":";
  const sdkRoot = environment.ANDROID_HOME?.trim() || environment.ANDROID_SDK_ROOT?.trim();
  const home = environment.HOME?.trim() || environment.USERPROFILE?.trim() || "";
  const localAppData =
    environment.LOCALAPPDATA?.trim() || (home ? joinPath(home, "AppData", "Local") : "");
  const currentPath = environment.PATH ?? environment.Path ?? "";
  const extraPaths = [
    ...(sdkRoot ? [joinPath(sdkRoot, "platform-tools")] : []),
    ...(home
      ? [
          joinPath(home, "Library", "Android", "sdk", "platform-tools"),
          joinPath(home, "Android", "Sdk", "platform-tools"),
        ]
      : []),
    ...(isWindows && localAppData
      ? [joinPath(localAppData, "Android", "Sdk", "platform-tools")]
      : []),
  ];
  const mergedPath = [...extraPaths, currentPath].filter(Boolean).join(pathSep);
  const env: NodeJS.ProcessEnv = {
    ...environment,
    PATH: mergedPath,
    ...(isWindows && "Path" in environment ? { Path: mergedPath } : {}),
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
