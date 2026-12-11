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
const HUB_PROCESS_MARKER = /(?:^|[\\/])expo-device-hub(?:[\\/"]|$)/;
const WINDOWS_LIST_PROCESSES_SCRIPT =
  "Get-CimInstance Win32_Process | ForEach-Object { \"$($_.ProcessId) $($_.ParentProcessId) $(if ($_.Name -eq 'adb.exe' -or $_.CommandLine -like '*expo-device-hub*') { $_.CommandLine } else { $_.Name })\" }";

// Inspects /proc directly so older and newer Android shells return full cmdlines without ps truncation,
// and emits the serve-emu CLASSPATH from /proc/<pid>/environ so standalone scrcpy sessions are skipped.
const DEVICE_LIST_SCRCPY_SCRIPT =
  'for p in /proc/[0-9]*; do pid=${p##*/}; [ "$pid" = "$$" ] && continue; [ -r "$p/cmdline" ] || continue; cmd=$(tr \'\\0\' \' \' < "$p/cmdline" 2>/dev/null); case "$cmd" in *com.genymobile.scrcpy.Server*) cp=""; if [ -r "$p/environ" ]; then for kv in $(tr \'\\0\' \'\\n\' < "$p/environ" 2>/dev/null); do case "$kv" in CLASSPATH=/data/local/tmp/serve-emu-scrcpy-*.jar) cp="$kv"; break ;; esac; done; fi; if [ -n "$cp" ]; then printf \'%s %s %s\\n\' "$pid" "$cp" "$cmd"; else printf \'%s %s\\n\' "$pid" "$cmd"; fi ;; esac; done';

export interface ScrcpyProcessInfo {
  readonly pid: number;
  readonly scid?: string;
}

interface AndroidMirrorStopSummary {
  readonly hostPids: ReadonlyArray<number>;
  readonly devicePids: ReadonlyArray<number>;
  readonly verified: boolean;
  readonly unconfirmedScids?: ReadonlyArray<string>;
  readonly unconfirmedForwardScids?: ReadonlyArray<string>;
}

interface HostMirrorFilterOptions {
  readonly ownerHubPid?: number;
  readonly ownerHubPort?: number;
}

interface StopAndroidMirrorOptions extends HostMirrorFilterOptions {
  readonly hostPlatform?: NodeJS.Platform;
  readonly knownScids?: ReadonlySet<string>;
  readonly knownForwardScids?: ReadonlySet<string>;
}

interface HostProcessInspection {
  readonly owned: ReadonlyArray<ScrcpyProcessInfo>;
  readonly excludedScids: ReadonlySet<string>;
  readonly hasUnresolvedLiveHubs: boolean;
}

interface DeviceProcessFilterOptions {
  readonly allowedHostScids?: ReadonlySet<string>;
  readonly allowedForwardScids?: ReadonlySet<string>;
  readonly excludedScids?: ReadonlySet<string>;
}

type HostListResult =
  | { readonly ok: true; readonly inspection: HostProcessInspection }
  | { readonly ok: false };

type DeviceListResult =
  | { readonly ok: true; readonly processes: ReadonlyArray<ScrcpyProcessInfo> }
  | { readonly ok: false };

type ForwardListResult =
  | { readonly ok: true; readonly scids: ReadonlySet<string>; readonly raw: string }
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
 * Splits a process command line into its executable token and argument tokens.
 * Supports quoted executable paths (e.g. Windows `"C:\Program Files\...\adb.exe" -s ...`),
 * while never guessing across unquoted whitespace so interpreter wrappers cannot match `adb`.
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
 * Inspects `ps -ww -eo pid=,ppid=,command=` (or Windows CIM `pid ppid command`) output for
 * hub-owned host `adb -s <serial> shell CLASSPATH=/data/local/tmp/serve-emu-scrcpy-<scid>.jar ...
 * com.genymobile.scrcpy.Server` processes, excluding mirrors owned by another live
 * `expo-device-hub` environment on the same host.
 */
const inspectHostScrcpyProcesses = (
  psOutput: string,
  serial: string,
  options?: HostMirrorFilterOptions,
): HostProcessInspection => {
  const entries = parsePsLines(psOutput);
  const allListedPids = new Set<number>(entries.map((entry) => entry.pid));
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
  let hasUnresolvedLiveHubs = false;

  for (const entry of entries) {
    const parsed = splitExecutableAndArgs(entry.command);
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
    const scid = argScid ?? jarScid;

    if (entry.ppid !== undefined) {
      if (resolvedOwnerHubPid !== undefined) {
        // On Windows, exiting parents do not reparent children to PID 1; treat a dead parent PID
        // absent from the live process snapshot as an orphaned mirror rather than another live hub.
        if (
          entry.ppid !== resolvedOwnerHubPid &&
          (liveHubs.has(entry.ppid) || (entry.ppid !== 1 && allListedPids.has(entry.ppid)))
        ) {
          excludedScids.add(scid);
          continue;
        }
      } else if (liveHubs.has(entry.ppid)) {
        // A live hub owns this mirror and we cannot prove whether it belongs to our environment.
        excludedScids.add(scid);
        hasUnresolvedLiveHubs = true;
        continue;
      } else if (entry.ppid !== 1 && allListedPids.has(entry.ppid)) {
        // Another live non-hub parent process owns this mirror; do not treat it as an orphan.
        excludedScids.add(scid);
        continue;
      }
    }

    owned.push({ pid: entry.pid, scid });
  }

  return { owned, excludedScids, hasUnresolvedLiveHubs };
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
 * Parses on-device `app_process ... com.genymobile.scrcpy.Server` lines; when host evidence is
 * supplied, matches only scids tied to this host's `adb` process or `adb forward` table.
 */
export const parseDeviceScrcpyProcesses = (
  output: string,
  options?: DeviceProcessFilterOptions,
): ReadonlyArray<ScrcpyProcessInfo> => {
  const allowedHostScids = options?.allowedHostScids;
  const allowedForwardScids = options?.allowedForwardScids;
  const excludedScids = options?.excludedScids;
  const restrictToHostEvidence =
    allowedHostScids !== undefined || allowedForwardScids !== undefined;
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
    const scid = argScid ?? jarScid;
    if (scid !== undefined && excludedScids?.has(scid)) continue;
    const ownedByHost =
      allowedHostScids !== undefined && argScid !== undefined && allowedHostScids.has(argScid);
    const ownedByHostForward =
      ownedByClasspath &&
      allowedForwardScids !== undefined &&
      scid !== undefined &&
      allowedForwardScids.has(scid);
    if (restrictToHostEvidence) {
      if (!ownedByHost && !ownedByHostForward) continue;
    } else if (!ownedByClasspath) {
      continue;
    }
    results.push(scid === undefined ? { pid } : { pid, scid });
  }
  return results;
};

const parseScrcpyForwardScids = (
  forwardListOutput: string,
  serial: string,
): ReadonlySet<string> => {
  const scids = new Set<string>();
  for (const line of forwardListOutput.split(/\r?\n/)) {
    const match = FORWARD_LINE.exec(line.trim());
    if (!match) continue;
    if (match[1] !== serial) continue;
    scids.add(match[3]!.toLowerCase());
  }
  return scids;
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
 * Stops hub-owned host `adb` and on-device `scrcpy.Server` processes for `serial`, cleans up
 * matching forwards/jars, and sets `verified` only when inspections confirm no mirror remains.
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
    (isWindowsHost
      ? run("powershell.exe", ["-NoProfile", "-Command", WINDOWS_LIST_PROCESSES_SCRIPT], {
          timeoutMs: COMMAND_TIMEOUT_MS,
        })
      : run("ps", ["-ww", "-eo", "pid=,ppid=,command="], { timeoutMs: COMMAND_TIMEOUT_MS })
    ).pipe(
      Effect.map((result): HostListResult =>
        result.code === 0
          ? {
              ok: true,
              inspection: inspectHostScrcpyProcesses(result.stdout, serial, hostFilter),
            }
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

  const listForwards = (): Effect.Effect<ForwardListResult> =>
    run("adb", ["-s", serial, "forward", "--list"], { timeoutMs: COMMAND_TIMEOUT_MS }).pipe(
      Effect.map((result): ForwardListResult =>
        result.code === 0
          ? {
              ok: true,
              scids: parseScrcpyForwardScids(result.stdout, serial),
              raw: result.stdout,
            }
          : { ok: false },
      ),
    );

  const listDevice = (
    allowedHostScids: ReadonlySet<string>,
    allowedForwardScids: ReadonlySet<string>,
    excludedScids: ReadonlySet<string>,
  ): Effect.Effect<DeviceListResult> =>
    run("adb", ["-s", serial, "shell", DEVICE_LIST_SCRCPY_SCRIPT], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    }).pipe(
      Effect.map((result): DeviceListResult =>
        result.code === 0
          ? {
              ok: true,
              processes: parseDeviceScrcpyProcesses(result.stdout, {
                allowedHostScids,
                allowedForwardScids,
                excludedScids,
              }),
            }
          : { ok: false },
      ),
    );

  const initialHost = yield* listHost();
  // Without a successful host inspection we cannot tell our hub's on-device mirror from another
  // environment's live hub, so refuse to signal any on-device process and defer for retry.
  if (!initialHost.ok) {
    const carried =
      options?.knownScids === undefined
        ? []
        : [...options.knownScids].map((scid) => scid.toLowerCase());
    const carriedForwards =
      options?.knownForwardScids === undefined
        ? []
        : [...options.knownForwardScids].map((scid) => scid.toLowerCase());
    return {
      hostPids: [],
      devicePids: [],
      verified: false,
      ...(carried.length > 0 ? { unconfirmedScids: carried } : {}),
      ...(carriedForwards.length > 0 ? { unconfirmedForwardScids: carriedForwards } : {}),
    };
  }

  const ownedHostScids = new Set<string>();
  const scids = new Set<string>();
  const excludedScids = new Set<string>(initialHost.inspection.excludedScids);
  if (options?.knownScids !== undefined) {
    for (const scid of options.knownScids) {
      const normalized = scid.toLowerCase();
      if (!excludedScids.has(normalized)) {
        ownedHostScids.add(normalized);
        scids.add(normalized);
      }
    }
  }
  const initialHostProcesses = initialHost.inspection.owned;
  for (const proc of initialHostProcesses) {
    if (proc.scid !== undefined) {
      ownedHostScids.add(proc.scid);
      scids.add(proc.scid);
    }
  }

  let hostVerified = !initialHost.inspection.hasUnresolvedLiveHubs;

  // Query this host's adb forward table to identify any orphaned mirror started by this host whose
  // host adb process already exited, without touching another computer's Wi-Fi serve-emu mirror.
  const initialForwards = yield* listForwards();
  const forwardsVerified = initialForwards.ok;
  const hostForwardScids = new Set<string>();
  if (options?.knownForwardScids !== undefined) {
    for (const scid of options.knownForwardScids) {
      const normalized = scid.toLowerCase();
      if (!excludedScids.has(normalized)) hostForwardScids.add(normalized);
    }
  }
  if (initialForwards.ok) {
    for (const scid of initialForwards.scids) {
      if (!excludedScids.has(scid)) hostForwardScids.add(scid);
    }
  }

  // Re-check host processes when forward-only scids appear so a mirror started by another live
  // hub between listHost and listForwards is excluded before we inspect or signal the device.
  const hasUnverifiedForwardScids = [...hostForwardScids].some((scid) => !ownedHostScids.has(scid));
  if (hasUnverifiedForwardScids) {
    const confirmHost = yield* listHost();
    if (!confirmHost.ok) {
      const carried = [...scids].filter((scid) => !excludedScids.has(scid));
      const carriedForwards = [...hostForwardScids].filter(
        (scid) => !excludedScids.has(scid) && !scids.has(scid),
      );
      return {
        hostPids: [],
        devicePids: [],
        verified: false,
        ...(carried.length > 0 ? { unconfirmedScids: carried } : {}),
        ...(carriedForwards.length > 0 ? { unconfirmedForwardScids: carriedForwards } : {}),
      };
    }
    if (confirmHost.inspection.hasUnresolvedLiveHubs) hostVerified = false;
    for (const scid of confirmHost.inspection.excludedScids) {
      excludedScids.add(scid);
      hostForwardScids.delete(scid);
      ownedHostScids.delete(scid);
      scids.delete(scid);
    }
  }

  if (
    initialHostProcesses.length === 0 &&
    hostForwardScids.size === 0 &&
    ownedHostScids.size === 0
  ) {
    return {
      hostPids: [],
      devicePids: [],
      verified: hostVerified && forwardsVerified,
    };
  }

  const initialDevice = yield* listDevice(ownedHostScids, hostForwardScids, excludedScids);
  const initialDeviceProcesses = initialDevice.ok ? initialDevice.processes : [];
  for (const proc of initialDeviceProcesses) {
    if (proc.scid !== undefined) scids.add(proc.scid);
  }

  if (initialHostProcesses.length === 0 && initialDeviceProcesses.length === 0) {
    const verified = hostVerified && forwardsVerified && initialDevice.ok;
    const unconfirmedScids =
      !initialDevice.ok && scids.size > 0
        ? [...scids].filter((scid) => !excludedScids.has(scid))
        : [];
    const unconfirmedForwardScids =
      !initialDevice.ok && hostForwardScids.size > 0
        ? [...hostForwardScids].filter((scid) => !excludedScids.has(scid) && !scids.has(scid))
        : [];
    if (initialDevice.ok && (options?.knownScids?.size ?? 0) > 0 && scids.size > 0) {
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
      hostPids: [],
      devicePids: [],
      verified,
      ...(unconfirmedScids.length > 0 ? { unconfirmedScids } : {}),
      ...(unconfirmedForwardScids.length > 0 ? { unconfirmedForwardScids } : {}),
    };
  }

  const initialHostPids = [...new Set(initialHostProcesses.map((proc) => proc.pid))];
  const unconfirmedHostPids = new Set(initialHostPids);

  if (initialHostPids.length > 0) {
    yield* signalHostPids(initialHostPids, false);
    const afterTerm = yield* listHost();
    if (!afterTerm.ok) {
      hostVerified = false;
    } else {
      if (afterTerm.inspection.hasUnresolvedLiveHubs) hostVerified = false;
      for (const scid of afterTerm.inspection.excludedScids) excludedScids.add(scid);
      confirmGone(unconfirmedHostPids, afterTerm.inspection.owned);
      if (unconfirmedHostPids.size > 0) {
        yield* Effect.sleep(TERM_GRACE_PERIOD);
        const afterGrace = yield* listHost();
        if (!afterGrace.ok) {
          hostVerified = false;
        } else {
          if (afterGrace.inspection.hasUnresolvedLiveHubs) hostVerified = false;
          for (const scid of afterGrace.inspection.excludedScids) excludedScids.add(scid);
          confirmGone(unconfirmedHostPids, afterGrace.inspection.owned);
          if (unconfirmedHostPids.size > 0) {
            yield* signalHostPids([...unconfirmedHostPids], true);
            const afterKill = yield* listHost();
            if (!afterKill.ok) {
              hostVerified = false;
            } else {
              if (afterKill.inspection.hasUnresolvedLiveHubs) hostVerified = false;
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
    initialHostPids.length > 0
      ? yield* listDevice(ownedHostScids, hostForwardScids, excludedScids)
      : initialDevice;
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
    // Re-check host processes immediately before signaling on-device PIDs so a mirror launched by
    // another live hub right after its adb forward was listed is never killed.
    const preKillHost = yield* listHost();
    if (!preKillHost.ok) {
      hostVerified = false;
      remainingDeviceProcesses = [];
    } else {
      if (preKillHost.inspection.hasUnresolvedLiveHubs) hostVerified = false;
      for (const scid of preKillHost.inspection.excludedScids) {
        excludedScids.add(scid);
        hostForwardScids.delete(scid);
        ownedHostScids.delete(scid);
        scids.delete(scid);
      }
      remainingDeviceProcesses = remainingDeviceProcesses.filter((proc) => {
        if (proc.scid !== undefined && excludedScids.has(proc.scid)) {
          observedDevicePids.delete(proc.pid);
          unconfirmedDevicePids.delete(proc.pid);
          return false;
        }
        return true;
      });
    }
  }

  if (remainingDeviceProcesses.length > 0) {
    const targetDevicePids = [...new Set(remainingDeviceProcesses.map((proc) => proc.pid))];
    yield* run("adb", ["-s", serial, "shell", "kill", "-TERM", ...targetDevicePids.map(String)], {
      timeoutMs: COMMAND_TIMEOUT_MS,
    });
    const afterTerm = yield* listDevice(ownedHostScids, hostForwardScids, excludedScids);
    if (!afterTerm.ok) {
      deviceVerified = false;
    } else {
      confirmGone(unconfirmedDevicePids, afterTerm.processes);
      let stillAlive = targetDevicePids.filter((pid) => unconfirmedDevicePids.has(pid));
      if (stillAlive.length > 0) {
        yield* Effect.sleep(TERM_GRACE_PERIOD);
        const afterGrace = yield* listDevice(ownedHostScids, hostForwardScids, excludedScids);
        if (!afterGrace.ok) {
          deviceVerified = false;
        } else {
          confirmGone(unconfirmedDevicePids, afterGrace.processes);
          stillAlive = targetDevicePids.filter((pid) => unconfirmedDevicePids.has(pid));
          if (stillAlive.length > 0) {
            yield* run("adb", ["-s", serial, "shell", "kill", "-KILL", ...stillAlive.map(String)], {
              timeoutMs: COMMAND_TIMEOUT_MS,
            });
            const afterKill = yield* listDevice(ownedHostScids, hostForwardScids, excludedScids);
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
  const deviceFullyVerified = deviceVerified && unconfirmedDevicePids.size === 0;

  // Only remove forwards and working jars once device-side termination is confirmed, so a retry
  // after a device inspection timeout never loses ownership evidence while scrcpy.Server is alive.
  if (
    deviceFullyVerified &&
    unconfirmedHostPids.size === 0 &&
    (hostPids.length > 0 || devicePids.length > 0 || (options?.knownScids?.size ?? 0) > 0) &&
    scids.size > 0
  ) {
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
    hostVerified && forwardsVerified && deviceFullyVerified && unconfirmedHostPids.size === 0;
  const unconfirmedScids =
    !deviceFullyVerified && scids.size > 0
      ? [...scids].filter((scid) => !excludedScids.has(scid))
      : [];
  const unconfirmedForwardScids =
    !deviceFullyVerified && hostForwardScids.size > 0
      ? [...hostForwardScids].filter((scid) => !excludedScids.has(scid) && !scids.has(scid))
      : [];

  return {
    hostPids,
    devicePids,
    verified,
    ...(unconfirmedScids.length > 0 ? { unconfirmedScids } : {}),
    ...(unconfirmedForwardScids.length > 0 ? { unconfirmedForwardScids } : {}),
  };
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
