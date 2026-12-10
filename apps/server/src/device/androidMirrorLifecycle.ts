import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";

import type * as ProcessRunner from "../processRunner.ts";
import type * as DeviceHost from "./DeviceHost.ts";

const COMMAND_TIMEOUT_MS = 5_000;
const TERM_GRACE_PERIOD = Duration.millis(250);
const SCRCPY_MAIN_CLASS = "com.genymobile.scrcpy.Server";
const ADB_EXECUTABLE = /(?:^|[\\/])adb(?:\.exe)?$/i;
const ADB_PATH_WITH_SEPARATOR = /[\\/]adb(?:\.exe)?$/i;
const ABSOLUTE_PATH_PREFIX = /^(?:\/|[A-Za-z]:[\\/])/;
const APP_PROCESS_EXECUTABLE = /(?:^|\/)app_process(?:32|64)?$/;
const SERVE_EMU_CLASSPATH_TOKEN =
  /^CLASSPATH=\/data\/local\/tmp\/serve-emu-scrcpy-([0-9a-fA-F]{1,16})\.jar$/;
const SCID_TOKEN = /^scid=([0-9a-fA-F]{1,16})$/;
const FORWARD_LINE = /^(\S+)\s+(tcp:\d+)\s+localabstract:scrcpy_([0-9a-fA-F]{1,16})$/;
const HUB_PROCESS_MARKER = /(?:^|[\\/])expo-device-hub(?:[\\/]|$)/;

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

export interface HostMirrorFilterOptions {
  readonly ownerHubPid?: number;
  readonly ownerHubPort?: number;
}

export interface StopAndroidMirrorOptions extends HostMirrorFilterOptions {
  readonly hostPlatform?: NodeJS.Platform;
}

export interface HostProcessInspection {
  readonly owned: ReadonlyArray<ScrcpyProcessInfo>;
  readonly excludedScids: ReadonlySet<string>;
}

type HostListResult =
  | { readonly ok: true; readonly inspection: HostProcessInspection }
  | { readonly ok: false };

type DeviceListResult =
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

const isAdbCommandPrefix = (tokensBeforeFlags: ReadonlyArray<string>): boolean => {
  if (tokensBeforeFlags.length === 0) return false;
  if (tokensBeforeFlags.length === 1) {
    return ADB_EXECUTABLE.test(tokensBeforeFlags[0]!);
  }
  // Multi-token prefixes are accepted only when they form one absolute path with spaces
  // (e.g. `/Users/my user/.../adb`), rejecting wrappers like `python3 ... /path/adb` or `/usr/bin/env adb`.
  if (!ABSOLUTE_PATH_PREFIX.test(tokensBeforeFlags[0]!)) return false;
  for (let i = 1; i < tokensBeforeFlags.length; i++) {
    if (ABSOLUTE_PATH_PREFIX.test(tokensBeforeFlags[i]!)) return false;
  }
  return ADB_PATH_WITH_SEPARATOR.test(tokensBeforeFlags[tokensBeforeFlags.length - 1]!);
};

const extractHubPort = (tokens: ReadonlyArray<string>): number | undefined => {
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i]!;
    if (token === "--port" && tokens[i + 1] !== undefined) {
      const port = Number(tokens[i + 1]);
      if (Number.isSafeInteger(port) && port > 0 && port <= 65535) return port;
    }
    if (token.startsWith("--port=")) {
      const port = Number(token.slice("--port=".length));
      if (Number.isSafeInteger(port) && port > 0 && port <= 65535) return port;
    }
  }
  return undefined;
};

interface ParsedPsEntry {
  readonly pid: number;
  readonly ppid?: number;
  readonly command: string;
}

const parsePsLines = (psOutput: string): ReadonlyArray<ParsedPsEntry> => {
  const entries: Array<ParsedPsEntry> = [];
  for (const line of psOutput.split(/\r?\n/)) {
    const withPpid = /^\s*(\d+)\s+(\d+)\s+(.+)$/.exec(line);
    if (withPpid) {
      const pid = Number(withPpid[1]);
      const ppid = Number(withPpid[2]);
      if (!Number.isSafeInteger(pid) || pid <= 0 || !Number.isSafeInteger(ppid) || ppid < 0) {
        continue;
      }
      entries.push({ pid, ppid, command: withPpid[3]!.trim() });
      continue;
    }
    const withoutPpid = /^\s*(\d+)\s+(.+)$/.exec(line);
    if (!withoutPpid) continue;
    const pid = Number(withoutPpid[1]);
    if (!Number.isSafeInteger(pid) || pid <= 0) continue;
    entries.push({ pid, command: withoutPpid[2]!.trim() });
  }
  return entries;
};

/**
 * Inspects `ps -ww -eo pid=,ppid=,command=` output for hub-owned host `adb -s <serial> shell
 * CLASSPATH=/data/local/tmp/serve-emu-scrcpy-<scid>.jar ... com.genymobile.scrcpy.Server` processes,
 * excluding mirrors owned by another live `expo-device-hub` environment on the same host.
 */
export const inspectHostScrcpyProcesses = (
  psOutput: string,
  serial: string,
  options?: HostMirrorFilterOptions,
): HostProcessInspection => {
  const entries = parsePsLines(psOutput);
  const liveHubs = new Map<number, number | undefined>();
  for (const entry of entries) {
    const tokens = entry.command.split(/\s+/);
    if (tokens.some((token) => HUB_PROCESS_MARKER.test(token))) {
      liveHubs.set(entry.pid, extractHubPort(tokens));
    }
  }

  let resolvedOwnerHubPid = options?.ownerHubPid;
  if (resolvedOwnerHubPid === undefined && options?.ownerHubPort !== undefined) {
    for (const [pid, port] of liveHubs) {
      if (port === options.ownerHubPort) {
        resolvedOwnerHubPid = pid;
        break;
      }
    }
  }

  const owned: Array<ScrcpyProcessInfo> = [];
  const excludedScids = new Set<string>();

  for (const entry of entries) {
    const tokens = entry.command.split(/\s+/);
    const shellIndex = tokens.indexOf("shell");
    if (shellIndex < 2) continue;
    const beforeShell = tokens.slice(0, shellIndex);
    const afterShell = tokens.slice(shellIndex + 1);
    const firstFlagIndex = beforeShell.findIndex((token) => token.startsWith("-"));
    if (firstFlagIndex < 1) continue;
    if (!isAdbCommandPrefix(beforeShell.slice(0, firstFlagIndex))) continue;
    if (!targetsSerial(beforeShell.slice(firstFlagIndex), serial)) continue;
    if (!afterShell.includes(SCRCPY_MAIN_CLASS)) continue;
    const jarScid = extractServeEmuClasspathScid(afterShell);
    if (jarScid === undefined) continue;
    const argScid = extractScid(afterShell);
    if (argScid !== undefined && argScid !== jarScid) continue;
    const scid = argScid ?? jarScid;

    if (entry.ppid !== undefined) {
      if (resolvedOwnerHubPid !== undefined) {
        if (entry.ppid !== resolvedOwnerHubPid && entry.ppid !== 1) {
          excludedScids.add(scid);
          continue;
        }
      } else if (liveHubs.has(entry.ppid)) {
        // Another live hub owns this mirror and we cannot prove it belongs to our environment.
        excludedScids.add(scid);
        continue;
      }
    }

    owned.push({ pid: entry.pid, scid });
  }

  return { owned, excludedScids };
};

/**
 * Parses `ps -ww -eo pid=,ppid=,command=` (or `pid=,command=`) lines for hub-owned host
 * `adb -s <serial> shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-<scid>.jar ...` processes.
 */
export const parseHostScrcpyProcesses = (
  psOutput: string,
  serial: string,
  options?: HostMirrorFilterOptions,
): ReadonlyArray<ScrcpyProcessInfo> => inspectHostScrcpyProcesses(psOutput, serial, options).owned;

/**
 * Parses `<pid> [CLASSPATH=/data/local/tmp/serve-emu-scrcpy-<scid>.jar] <cmdline>` lines for
 * hub-owned on-device `app_process ... com.genymobile.scrcpy.Server` processes, skipping any
 * `scid` owned by another live environment on the host.
 */
export const parseDeviceScrcpyProcesses = (
  output: string,
  allowedScids?: ReadonlySet<string>,
  excludedScids?: ReadonlySet<string>,
): ReadonlyArray<ScrcpyProcessInfo> => {
  const results: Array<ScrcpyProcessInfo> = [];
  for (const line of output.split(/\r?\n/)) {
    const match = /^\s*(\d+)\s+(.+)$/.exec(line);
    if (!match) continue;
    const pid = Number(match[1]);
    if (!Number.isSafeInteger(pid) || pid <= 0) continue;
    const tokens = match[2]!.trim().split(/\s+/);
    const classpathMatch = SERVE_EMU_CLASSPATH_TOKEN.exec(tokens[0] ?? "");
    const jarScid = classpathMatch?.[1]?.toLowerCase();
    const cmdTokens = jarScid === undefined ? tokens : tokens.slice(1);
    if (cmdTokens.length < 2) continue;
    if (!APP_PROCESS_EXECUTABLE.test(cmdTokens[0] ?? "")) continue;
    if (!cmdTokens.includes(SCRCPY_MAIN_CLASS)) continue;
    const argScid = extractScid(cmdTokens);
    const ownedByClasspath =
      jarScid !== undefined && (argScid === undefined || argScid === jarScid);
    const ownedByScid =
      allowedScids !== undefined && argScid !== undefined && allowedScids.has(argScid);
    if (!ownedByClasspath && !ownedByScid) continue;
    const scid = argScid ?? jarScid;
    if (scid !== undefined && excludedScids?.has(scid)) continue;
    results.push(scid === undefined ? { pid } : { pid, scid });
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
 * Stops any hub-owned host `adb` scrcpy client and on-device `com.genymobile.scrcpy.Server`
 * process for `serial`, cleans up lingering scrcpy forwards/jars for observed hub scids,
 * reports only PIDs confirmed to have exited by a successful follow-up inspection, and sets
 * `verified` to true only when host and device inspections succeeded with no unconfirmed PIDs.
 */
export const stopAndroidMirror = Effect.fn("androidMirrorLifecycle.stopAndroidMirror")(function* (
  run: DeviceHost.DeviceHostReady["run"],
  serial: string,
  options?: StopAndroidMirrorOptions,
): Effect.fn.Return<AndroidMirrorStopSummary> {
  const isWindowsHost = options?.hostPlatform === "win32";
  const hostFilter: HostMirrorFilterOptions | undefined =
    options?.ownerHubPid === undefined && options?.ownerHubPort === undefined
      ? undefined
      : {
          ...(options.ownerHubPid === undefined ? {} : { ownerHubPid: options.ownerHubPid }),
          ...(options.ownerHubPort === undefined ? {} : { ownerHubPort: options.ownerHubPort }),
        };

  const listHost = (): Effect.Effect<HostListResult> =>
    isWindowsHost
      ? Effect.succeed({ ok: true, inspection: { owned: [], excludedScids: new Set() } })
      : run("ps", ["-ww", "-eo", "pid=,ppid=,command="], { timeoutMs: COMMAND_TIMEOUT_MS }).pipe(
          Effect.map((result): HostListResult =>
            result.code === 0
              ? {
                  ok: true,
                  inspection: inspectHostScrcpyProcesses(result.stdout, serial, hostFilter),
                }
              : { ok: false },
          ),
        );

  const listDevice = (
    allowedScids: ReadonlySet<string>,
    excludedScids: ReadonlySet<string>,
  ): Effect.Effect<DeviceListResult> =>
    run("adb", ["-s", serial, "shell", DEVICE_LIST_SCRCPY_SCRIPT], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    }).pipe(
      Effect.map((result): DeviceListResult =>
        result.code === 0
          ? {
              ok: true,
              processes: parseDeviceScrcpyProcesses(result.stdout, allowedScids, excludedScids),
            }
          : { ok: false },
      ),
    );

  const initialHost = yield* listHost();
  const scids = new Set<string>();
  const excludedScids = new Set<string>();
  const initialHostProcesses = initialHost.ok ? initialHost.inspection.owned : [];
  if (initialHost.ok) {
    for (const scid of initialHost.inspection.excludedScids) excludedScids.add(scid);
  }
  for (const proc of initialHostProcesses) {
    if (proc.scid !== undefined) scids.add(proc.scid);
  }

  const initialDevice = yield* listDevice(scids, excludedScids);
  const initialDeviceProcesses = initialDevice.ok ? initialDevice.processes : [];
  for (const proc of initialDeviceProcesses) {
    if (proc.scid !== undefined) scids.add(proc.scid);
  }

  if (initialHostProcesses.length === 0 && initialDeviceProcesses.length === 0) {
    return {
      hostPids: [],
      devicePids: [],
      verified: initialHost.ok && initialDevice.ok,
    };
  }

  const initialHostPids = [...new Set(initialHostProcesses.map((proc) => proc.pid))];
  const unconfirmedHostPids = new Set(initialHostPids);
  let hostVerified = initialHost.ok;

  if (initialHostPids.length > 0) {
    yield* run("kill", ["-TERM", ...initialHostPids.map(String)], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    });
    const afterTerm = yield* listHost();
    if (!afterTerm.ok) {
      hostVerified = false;
    } else {
      for (const scid of afterTerm.inspection.excludedScids) excludedScids.add(scid);
      confirmGone(unconfirmedHostPids, afterTerm.inspection.owned);
      if (unconfirmedHostPids.size > 0) {
        yield* Effect.sleep(TERM_GRACE_PERIOD);
        const afterGrace = yield* listHost();
        if (!afterGrace.ok) {
          hostVerified = false;
        } else {
          for (const scid of afterGrace.inspection.excludedScids) excludedScids.add(scid);
          confirmGone(unconfirmedHostPids, afterGrace.inspection.owned);
          if (unconfirmedHostPids.size > 0) {
            yield* run("kill", ["-KILL", ...[...unconfirmedHostPids].map(String)], {
              timeoutMs: COMMAND_TIMEOUT_MS,
            });
            const afterKill = yield* listHost();
            if (!afterKill.ok) {
              hostVerified = false;
            } else {
              for (const scid of afterKill.inspection.excludedScids) excludedScids.add(scid);
              confirmGone(unconfirmedHostPids, afterKill.inspection.owned);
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
  const deviceAfterHost =
    initialHostPids.length > 0 ? yield* listDevice(scids, excludedScids) : initialDevice;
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
    const afterTerm = yield* listDevice(scids, excludedScids);
    if (!afterTerm.ok) {
      deviceVerified = false;
    } else {
      confirmGone(unconfirmedDevicePids, afterTerm.processes);
      let stillAlive = targetDevicePids.filter((pid) => unconfirmedDevicePids.has(pid));
      if (stillAlive.length > 0) {
        yield* Effect.sleep(TERM_GRACE_PERIOD);
        const afterGrace = yield* listDevice(scids, excludedScids);
        if (!afterGrace.ok) {
          deviceVerified = false;
        } else {
          confirmGone(unconfirmedDevicePids, afterGrace.processes);
          stillAlive = targetDevicePids.filter((pid) => unconfirmedDevicePids.has(pid));
          if (stillAlive.length > 0) {
            yield* run("adb", ["-s", serial, "shell", "kill", "-KILL", ...stillAlive.map(String)], {
              timeoutMs: COMMAND_TIMEOUT_MS,
            });
            const afterKill = yield* listDevice(scids, excludedScids);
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

  return {
    hostPids,
    devicePids,
    verified:
      hostVerified &&
      deviceVerified &&
      unconfirmedHostPids.size === 0 &&
      unconfirmedDevicePids.size === 0,
  };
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
