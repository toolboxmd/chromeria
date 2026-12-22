import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";
import type { PromachosVoiceTranscriptEntry } from "@t3tools/contracts/promachosVoice";
import * as Clock from "effect/Clock";
import type * as Scope from "effect/Scope";
import * as Digest from "effect/crypto/Digest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Random from "effect/Random";
import * as Path from "effect/Path";

import * as Cue from "../../contextmd/Cue.ts";
import { goalPlusLatest, messageText } from "../../contextmd/KnowledgeQueryText.ts";
import { admitted, type Stage1 } from "../../contextmd/Stage1.ts";
import { isHoldout } from "../../contextmd/ServingState.ts";
import * as Matcher from "../../contextmd/Matcher.ts";
import * as Select from "../../contextmd/Select.ts";
import type { Profile } from "../../contextmd/Selection.ts";
import * as Store from "../../contextmd/Store.ts";

const DENY_HEAD =
  "ContextMD, the user's own rule store, stopped this call: follow this rule from the user, then run the same call again.";
const CONTEXT_HEAD = "ContextMD, the user's own rule store, applies this rule from the user here:";

const CUE_HEAD = `[ContextMD]\n${CONTEXT_HEAD}`;
const MAX_CUE_INJECTION_BYTES = 3_000;
const CUE_TIMEOUT_MS = 1_500;
const VOICE_ENTRY_LIMIT_BYTES = 3_000;

const VOICE_CONTEXTMD_PROFILE: Profile = {
  harness: "promachos-voice",
  delivering: ["user_message", "pre_tool", "tool_result", "tool_failure"],
  carry_to: null,
  limit_bytes: MAX_CUE_INJECTION_BYTES,
  settle_within_ms: 0,
  session_start_limit_bytes: VOICE_ENTRY_LIMIT_BYTES,
  new_epoch_sources: [],
  templates: { context: null, deny: null },
  heads: { deny: DENY_HEAD, context: CUE_HEAD },
  deny_evidence: "none",
};

export interface PromachosVoiceContextmdPreToolResult {
  readonly blocked: boolean;
  readonly blockMessage?: string | undefined;
  readonly blockedEntryIds: ReadonlyArray<string>;
  readonly advisoryText?: string | undefined;
}

export interface PromachosVoiceContextmdServedEntry {
  readonly id: string;
  readonly version: string;
  readonly pointerOnly: boolean;
}

export interface PromachosVoiceContextmdCueItem extends PromachosVoiceContextmdServedEntry {
  readonly readPath: string;
  readonly text: string;
}

export interface PromachosVoiceContextmdCueMatch {
  readonly obs_id?: string;
  readonly items: ReadonlyArray<PromachosVoiceContextmdCueItem>;
  readonly entryIds: ReadonlyArray<string>;
  readonly text: string;
}

export interface PromachosVoiceContextmdFormattedCue {
  readonly entries: ReadonlyArray<PromachosVoiceContextmdServedEntry>;
  readonly entryIds: ReadonlyArray<string>;
  readonly text: string;
}

export interface PromachosVoiceContextmdSession {
  readonly checkPreTool: (input: {
    readonly tool: "run_command" | "read_file";
    readonly toolInput: Readonly<Record<string, unknown>>;
    readonly cwd: string;
    readonly resolvedReadPath?: string | undefined;
  }) => Effect.Effect<PromachosVoiceContextmdPreToolResult>;
  readonly recordFileRead: (resolvedPath: string) => Effect.Effect<void>;
  readonly recordFileReadRange: (input: {
    readonly resolvedPath: string;
    readonly startByte: number;
    readonly endByte: number;
    readonly totalBytes: number;
  }) => Effect.Effect<boolean>;
  readonly checkCommandFailure: (input: {
    readonly command: string;
    readonly cwd: string;
    readonly output: string;
  }) => Effect.Effect<string | null>;
  readonly scoreUserSpeech: (input: {
    readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
    readonly latestUserText: string;
    readonly entryId?: string;
    readonly boundary?: number;
  }) => Effect.Effect<PromachosVoiceContextmdCueMatch | null>;
  readonly formatUnservedCueItems: (
    items: ReadonlyArray<PromachosVoiceContextmdCueItem>,
  ) => Effect.Effect<PromachosVoiceContextmdFormattedCue | null>;
  readonly expirePending: () => Effect.Effect<void>;
  readonly markEntriesServed: (
    obsId: string | undefined,
    entries: ReadonlyArray<PromachosVoiceContextmdServedEntry>,
  ) => Effect.Effect<void>;
}

function pointerForEntry(entry: Store.Entry): string {
  return entry.target ? `${entry.self} and ${entry.target}` : entry.self;
}

function formatAdvisoryEntry(entry: Store.Entry): string {
  const full = entry.text + (entry.target ? ` Read ${entry.target} in full.` : "");
  return !entry.long && Buffer.byteLength(full, "utf8") <= VOICE_ENTRY_LIMIT_BYTES
    ? full
    : `Read ${pointerForEntry(entry)} in full.`;
}

function formatBlockEntry(entry: Store.Entry): string {
  const full = entry.target
    ? `Read ${entry.target} in full, then run the same call again.\n${entry.text}`
    : entry.text;
  if (entry.long || (!entry.target && Buffer.byteLength(full, "utf8") > VOICE_ENTRY_LIMIT_BYTES)) {
    return `Read ${pointerForEntry(entry)} in full, then run the same call again.`;
  }
  if (entry.target) {
    return Buffer.byteLength(full, "utf8") <= VOICE_ENTRY_LIMIT_BYTES
      ? full
      : `Read ${entry.target} and ${entry.self} in full, then run the same call again.`;
  }
  return full;
}

export const createPromachosVoiceContextmdSession = Effect.fn(
  "PromachosVoiceContextmd.createSession",
)(function* (options: {
  readonly workspaceRoot: string | null;
  readonly stage1?: Stage1 | null | undefined;
  readonly callId?: string;
  readonly callScope?: Scope.Scope;
  readonly configPath?: string | undefined;
  readonly cueTransportFactory?: ((baseUrl: string) => Cue.Transport) | undefined;
}): Effect.fn.Return<PromachosVoiceContextmdSession, never, FileSystem.FileSystem | Path.Path> {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* HostProcess.HomeDirectory;
  const digestOpt = yield* Effect.serviceOption(Digest.Digest);

  const stage1 = options.stage1;
  const pendingVoice = new Set<string>();
  const parseCache: Store.ParseCache = new Map();
  const servedEntries = new Map<string, string>();
  const servedPointers = new Map<string, string>();
  const readFiles = new Set<string>();
  const needsCue = (id: string, version: string, readPath: string) =>
    !readFiles.has(readPath) &&
    servedEntries.get(id) !== version &&
    servedPointers.get(id) !== version;
  const readFileCoverage = new Map<
    string,
    { readonly totalBytes: number; readonly ranges: Array<readonly [number, number]> }
  >();
  const cueClients = new Map<string, Cue.CueClient>();

  const mergeByteInterval = (
    existing: ReadonlyArray<readonly [number, number]>,
    start: number,
    end: number,
  ): Array<readonly [number, number]> => {
    const combined = [...existing, [start, end] as const].toSorted((a, b) => a[0] - b[0]);
    const merged: Array<readonly [number, number]> = [];
    for (const [s, e] of combined) {
      const last = merged.at(-1);
      if (last === undefined || s > last[1]) {
        merged.push([s, e]);
      } else if (e > last[1]) {
        merged[merged.length - 1] = [last[0], e];
      }
    }
    return merged;
  };

  const canonicalizePath = (filePath: string) => {
    const resolved = path.resolve(expandHomePath(filePath, home));
    return fileSystem.realPath(resolved).pipe(Effect.orElseSucceed(() => resolved));
  };

  const repoRelative = Effect.fnUntraced(function* (filePath: string, cwd: string) {
    const absolute = path.resolve(cwd, expandHomePath(filePath, home));
    let dir = path.dirname(absolute);
    while (true) {
      const hasGit = yield* fileSystem
        .exists(path.join(dir, ".git"))
        .pipe(Effect.orElseSucceed(() => false));
      if (hasGit) {
        return path.relative(dir, absolute);
      }
      const parent = path.dirname(dir);
      if (parent === dir) return absolute;
      dir = parent;
    }
  });

  const loadConfigAndLibrary = Effect.fnUntraced(function* () {
    if (Option.isNone(digestOpt)) return null;
    const configPath = options.configPath ?? (yield* Select.configFile);
    const config = yield* Select.loadConfig(configPath).pipe(
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.provideService(HostProcess.HomeDirectory, home),
      Effect.orElseSucceed(() => null),
    );
    if (config === null) return null;

    const projectLibrary =
      options.workspaceRoot === null
        ? null
        : yield* Store.libraryDir(options.workspaceRoot).pipe(
            Effect.provideService(FileSystem.FileSystem, fileSystem),
            Effect.provideService(Path.Path, path),
            Effect.provideService(HostProcess.HomeDirectory, home),
            Effect.orElseSucceed(() => null),
          );

    const sources: Array<Store.Source> = [
      ...(projectLibrary === null ? [] : [{ directory: projectLibrary, registered: false }]),
      ...config.exactKeys.map((directory) => ({ directory, registered: true, exactOnly: true })),
      ...config.cue.map((directory) => ({ directory, registered: true })),
    ];
    if (sources.length === 0) return { config, library: null, projectLibrary };

    const library = yield* Store.load(sources, parseCache).pipe(
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.provideService(Path.Path, path),
      Effect.provideService(HostProcess.HomeDirectory, home),
      Effect.provideService(Digest.Digest, digestOpt.value),
      Effect.orElseSucceed(() => null),
    );
    return { config, library, projectLibrary };
  });

  const isTargetRead = Effect.fnUntraced(function* (targetPath: string) {
    const resolved = path.resolve(expandHomePath(targetPath, home));
    if (readFiles.has(resolved)) return true;
    const real = yield* canonicalizePath(resolved);
    return readFiles.has(real);
  });

  const isSameFile = Effect.fnUntraced(function* (a: string, b: string) {
    const resolvedA = path.resolve(expandHomePath(a, home));
    const resolvedB = path.resolve(expandHomePath(b, home));
    if (resolvedA === resolvedB) return true;
    const [realA, realB] = yield* Effect.all([
      canonicalizePath(resolvedA),
      canonicalizePath(resolvedB),
    ]);
    return realA === realB;
  });

  const checkPreTool: PromachosVoiceContextmdSession["checkPreTool"] = Effect.fn(
    "PromachosVoiceContextmd.checkPreTool",
  )(function* (input) {
    const loaded = yield* loadConfigAndLibrary();
    if (loaded === null || loaded.library === null || loaded.library.entries.length === 0) {
      return { blocked: false, blockedEntryIds: [] };
    }

    const shellTools = input.tool === "run_command" ? ["run_command"] : [];
    const keys = yield* Effect.try({
      try: () => Matcher.extract(input.tool, input.toolInput, null, shellTools),
      catch: () => null,
    }).pipe(Effect.orElseSucceed(() => null));
    if (keys === null) {
      return { blocked: false, blockedEntryIds: [] };
    }

    const relativePaths = yield* Effect.forEach(keys.paths, (p) => repoRelative(p, input.cwd));
    const blockedParts: string[] = [];
    const blockedEntryIds: string[] = [];
    const advisoryParts: string[] = [];

    for (const entry of loaded.library.entries) {
      const matchedKey = Matcher.firstMatch(entry, keys, relativePaths);
      if (matchedKey === null) continue;

      if (!entry.mustKnowBefore) {
        if (servedEntries.get(entry.id) !== entry.version) {
          servedEntries.set(entry.id, entry.version);
          advisoryParts.push(formatAdvisoryEntry(entry));
        }
        continue;
      }

      // Never block read_file from reading the rule entry itself or its target file,
      // otherwise the model could deadlock trying to satisfy a must-know-before pointer rule.
      if (input.tool === "read_file" && input.resolvedReadPath !== undefined) {
        const readingSelf = yield* isSameFile(input.resolvedReadPath, entry.self);
        const readingTarget =
          entry.target !== null && (yield* isSameFile(input.resolvedReadPath, entry.target));
        if (readingSelf || readingTarget) {
          continue;
        }
      }

      const requiresTargetRead = entry.target !== null;
      const requiresEntryRead =
        entry.long ||
        (!entry.target && Buffer.byteLength(entry.text, "utf8") > VOICE_ENTRY_LIMIT_BYTES);

      if (requiresTargetRead || requiresEntryRead) {
        const targetSatisfied = !requiresTargetRead || (yield* isTargetRead(entry.target!));
        const entrySatisfied = !requiresEntryRead || (yield* isTargetRead(entry.self));
        if (targetSatisfied && entrySatisfied) {
          servedEntries.set(entry.id, entry.version);
          continue;
        }
        blockedEntryIds.push(entry.id);
        blockedParts.push(formatBlockEntry(entry));
        continue;
      }

      // Inline must-know-before rule: intercept once, serve body, then lift for this call.
      if (servedEntries.get(entry.id) === entry.version) {
        continue;
      }
      servedEntries.set(entry.id, entry.version);
      blockedEntryIds.push(entry.id);
      blockedParts.push(formatBlockEntry(entry));
    }

    if (blockedParts.length > 0) {
      return {
        blocked: true,
        blockMessage: `${DENY_HEAD}\n\n${blockedParts.join("\n\n")}`,
        blockedEntryIds,
        ...(advisoryParts.length > 0
          ? { advisoryText: `${CONTEXT_HEAD}\n\n${advisoryParts.join("\n\n")}` }
          : {}),
      };
    }

    return {
      blocked: false,
      blockedEntryIds: [],
      ...(advisoryParts.length > 0
        ? { advisoryText: `${CONTEXT_HEAD}\n\n${advisoryParts.join("\n\n")}` }
        : {}),
    };
  });

  const recordFileRead: PromachosVoiceContextmdSession["recordFileRead"] = Effect.fn(
    "PromachosVoiceContextmd.recordFileRead",
  )(function* (resolvedPath) {
    const lexical = path.resolve(expandHomePath(resolvedPath, home));
    readFiles.add(lexical);
    const real = yield* canonicalizePath(lexical);
    readFiles.add(real);
    readFileCoverage.delete(real);
  });

  const recordFileReadRange: PromachosVoiceContextmdSession["recordFileReadRange"] = Effect.fn(
    "PromachosVoiceContextmd.recordFileReadRange",
  )(function* (input) {
    const lexical = path.resolve(expandHomePath(input.resolvedPath, home));
    const real = yield* canonicalizePath(lexical);
    const totalBytes = Math.max(0, Math.floor(input.totalBytes));
    const clampedStart = Math.max(0, Math.min(totalBytes, Math.floor(input.startByte)));
    const clampedEnd = Math.max(clampedStart, Math.min(totalBytes, Math.floor(input.endByte)));

    if (totalBytes === 0 || (clampedStart === 0 && clampedEnd >= totalBytes)) {
      readFiles.add(lexical);
      readFiles.add(real);
      readFileCoverage.delete(real);
      return true;
    }

    if (clampedEnd <= clampedStart) {
      return readFiles.has(real) || readFiles.has(lexical);
    }

    const prev = readFileCoverage.get(real);
    const baseRanges = prev !== undefined && prev.totalBytes === totalBytes ? prev.ranges : [];
    const merged = mergeByteInterval(baseRanges, clampedStart, clampedEnd);
    const complete = merged.length === 1 && merged[0]![0] === 0 && merged[0]![1] >= totalBytes;
    if (complete) {
      readFiles.add(lexical);
      readFiles.add(real);
      readFileCoverage.delete(real);
      return true;
    }

    readFileCoverage.set(real, { totalBytes, ranges: merged });
    return false;
  });

  const checkCommandFailure: PromachosVoiceContextmdSession["checkCommandFailure"] = Effect.fn(
    "PromachosVoiceContextmd.checkCommandFailure",
  )(function* (input) {
    const loaded = yield* loadConfigAndLibrary();
    if (loaded === null || loaded.library === null || loaded.library.entries.length === 0) {
      return null;
    }

    const keys = yield* Effect.try({
      try: () =>
        Matcher.extract("run_command", { command: input.command }, input.output, ["run_command"]),
      catch: () => null,
    }).pipe(Effect.orElseSucceed(() => null));
    if (keys === null || keys.error === null) {
      return null;
    }

    const relativePaths = yield* Effect.forEach(keys.paths, (p) => repoRelative(p, input.cwd));
    const matchedParts: string[] = [];

    for (const entry of loaded.library.entries) {
      const matchedKey = Matcher.firstMatch(entry, keys, relativePaths);
      if (matchedKey === null) continue;
      if (servedEntries.get(entry.id) === entry.version) continue;
      servedEntries.set(entry.id, entry.version);
      matchedParts.push(formatAdvisoryEntry(entry));
    }

    if (matchedParts.length === 0) return null;
    return `${CONTEXT_HEAD}\n\n${matchedParts.join("\n\n")}`;
  });

  const getCueClient = (cueUrl: string, shadow = false): Cue.CueClient => {
    const key = shadow ? "shadow:" + cueUrl : cueUrl;
    let client = cueClients.get(key);
    if (client === undefined) {
      const transport = options.cueTransportFactory
        ? options.cueTransportFactory(cueUrl)
        : Cue.httpTransport(cueUrl);
      client = new Cue.CueClient(transport);
      cueClients.set(key, client);
    }
    return client;
  };

  const scoreUserSpeech: PromachosVoiceContextmdSession["scoreUserSpeech"] = Effect.fn(
    "PromachosVoiceContextmd.scoreUserSpeech",
  )(function* (input) {
    const trimmed = input.latestUserText.trim();
    if (trimmed.length === 0) return null;

    const loaded = yield* loadConfigAndLibrary();
    if (
      loaded === null ||
      loaded.library === null ||
      loaded.config.cueUrl === null ||
      (loaded.library.cue.length === 0 && !stage1)
    ) {
      return null;
    }

    const client = getCueClient(loaded.config.cueUrl);
    if (!client.isAvailable()) {
      return null;
    }

    const pins = stage1?.procedures(loaded.library);
    if (!pins && loaded.library.cue.length === 0) return null;
    const serving = !!pins && stage1?.config.mode === "serve";
    const now = (yield* Clock.currentTimeMillis) / 1000;
    const window = pins ? voiceWindow(input.entries, input.entryId, input.boundary) : null;
    const session = options.callId;
    if (pins && !window) stage1?.obs.count("no_window");
    const holdout = session !== undefined && isHoldout(VOICE_CONTEXTMD_PROFILE.harness, session);
    const plan =
      pins && stage1 && window && session
        ? stage1.plan({
            position: {
              ...window,
              session,
              kind: "voice",
              cutoff_source: "voice",
              harness: VOICE_CONTEXTMD_PROFILE.harness,
              epoch: input.boundary ?? 0,
              receivedAt: now,
              holdout,
            },
            pins,
            project: loaded.projectLibrary,
            libraryMinScore: loaded.config.libraryMinScore,
          })
        : null;
    if (serving && !plan) return null;
    const recentItems: Array<readonly ["user" | "asst" | "tool", string]> = (
      serving && window ? window.entries : input.entries
    )
      .slice(-12)
      .map((entry) => [entry.speaker === "user" ? "user" : "asst", entry.text.trim()] as const)
      .filter(([, text]) => text.length > 0);
    const lastItem = recentItems.at(-1);
    if (!serving && (lastItem === undefined || lastItem[0] !== "user" || lastItem[1] !== trimmed)) {
      recentItems.push(["user", trimmed]);
    }

    const request: Cue.CueRequest = {
      items: recentItems,
      moment: { kind: "user_message" },
      entries: loaded.library.cue.map(Cue.scoreEntry),
    };

    const replyOpt = yield* Effect.promise((signal) =>
      serving && plan
        ? plan.score(request, client, CUE_TIMEOUT_MS, signal)
        : client.score(request, CUE_TIMEOUT_MS),
    ).pipe(
      Effect.timeoutOption(Duration.millis(CUE_TIMEOUT_MS + 250)),
      Effect.orElseSucceed(() => Option.none<Cue.CueReply>()),
    );
    if (plan && stage1?.config.mode === "log" && options.callScope) {
      const shadow =
        (yield* Random.next) < stage1.config.telemetry.log_stage2_sample
          ? getCueClient(loaded.config.cueUrl, true)
          : null;
      yield* Effect.forkIn(
        Effect.promise((signal) => plan.score(request, shadow, CUE_TIMEOUT_MS, signal)),
        options.callScope,
      );
    }
    if (Option.isNone(replyOpt) || (serving && holdout)) return null;
    const reply = replyOpt.value;
    if (reply.status !== "ok" || reply.scores === undefined || reply.threshold === undefined) {
      return null;
    }

    const threshold = reply.threshold;
    const scores = reply.scores;
    const obsId = reply.snapshot?.obsId;
    const cueSet = serving ? admitted(reply.snapshot?.cueSet ?? [], reply) : loaded.library.cue;
    const at = (yield* Clock.currentTimeMillis) / 1000;
    const hits = cueSet
      .filter((entry) => {
        if (serving && reply.scoredIds && !reply.scoredIds.includes(entry.id)) return false;
        const score = scores[entry.id];
        if (
          score === undefined ||
          !Number.isFinite(score) ||
          score < Cue.fireThreshold(entry.id, threshold, loaded.config.libraryMinScore)
        )
          return false;
        const target = entry.target ?? entry.self;
        if (needsCue(entry.id, entry.version, target)) return true;
        if (obsId)
          stage1?.obs.delivery(
            obsId,
            entry.id,
            readFiles.has(target) ? "suppressed_read" : "deduped",
            at,
          );
        return false;
      })
      .map((entry) => ({ entry, score: scores[entry.id]! }))
      .toSorted((a, b) => b.score - a.score);

    if (hits.length === 0) return null;

    const chosenItems: Array<PromachosVoiceContextmdCueItem> = [];
    let text = CUE_HEAD;

    for (const { entry, score } of hits) {
      const candidate = Select.cueCandidate(
        entry,
        VOICE_CONTEXTMD_PROFILE,
        score,
        loaded.config.libraryInlineMinScore,
      );
      const next = `${text}\n\n${candidate.text}`;
      if (Buffer.byteLength(next, "utf8") > MAX_CUE_INJECTION_BYTES) {
        if (obsId) stage1?.obs.delivery(obsId, entry.id, "cut_budget", at);
        continue;
      }
      if (obsId)
        stage1?.obs.delivery(obsId, entry.id, candidate.pointerOnly ? "pointer" : "inline", at);
      chosenItems.push({
        id: entry.id,
        version: entry.version,
        readPath: entry.target ?? entry.self,
        pointerOnly: candidate.pointerOnly === true,
        text: candidate.text,
      });
      text = next;
    }

    if (chosenItems.length === 0) return null;
    if (obsId) pendingVoice.add(obsId);
    return {
      ...(obsId ? { obs_id: obsId } : {}),
      items: chosenItems,
      entryIds: chosenItems.map((item) => item.id),
      text,
    };
  });

  const formatUnservedCueItems: PromachosVoiceContextmdSession["formatUnservedCueItems"] = (
    items,
  ) =>
    Effect.sync(() => {
      const unseen = items.filter((item) => needsCue(item.id, item.version, item.readPath));
      if (unseen.length === 0) return null;
      return {
        entries: unseen,
        entryIds: unseen.map((item) => item.id),
        text: [CUE_HEAD, ...unseen.map((item) => item.text)].join("\n\n"),
      };
    });

  const markEntriesServed: PromachosVoiceContextmdSession["markEntriesServed"] = Effect.fn(
    "PromachosVoiceContextmd.markEntriesServed",
  )(function* (obsId, entries) {
    const now = (yield* Clock.currentTimeMillis) / 1000;
    if (obsId && pendingVoice.delete(obsId))
      stage1?.obs.voice(
        obsId,
        entries.map((e) => e.id),
        now,
      );
    for (const entry of entries) {
      const served = entry.pointerOnly ? servedPointers : servedEntries;
      served.set(entry.id, entry.version);
    }
  });

  return {
    checkPreTool,
    recordFileRead,
    recordFileReadRange,
    checkCommandFailure,
    scoreUserSpeech,
    formatUnservedCueItems,
    markEntriesServed,
    expirePending: Effect.fn("PromachosVoiceContextmd.expirePending")(function* () {
      const now = (yield* Clock.currentTimeMillis) / 1000;
      for (const obsId of pendingVoice) stage1?.obs.voice(obsId, [], now, true);
      pendingVoice.clear();
    }),
  } satisfies PromachosVoiceContextmdSession;
});

export function voiceWindow(
  entries: readonly PromachosVoiceTranscriptEntry[],
  entryId: string | undefined,
  boundary = 0,
) {
  const current = entries.findIndex((e) => e.id === entryId);
  if (
    current < 0 ||
    entries[current]?.speaker !== "user" ||
    current !== entries.findLastIndex((e) => e.id === entryId)
  )
    return null;
  const rows = entries
    .slice(0, current + 1)
    .map((entry, index) => ({ entry, ordinal: index + 1, ts: Date.parse(entry.timestamp) }))
    .filter(({ entry }) => (entry.freshContextOrdinal ?? 0) >= boundary);
  if (rows.at(-1)?.entry.id !== entryId || rows.some((r) => !Number.isFinite(r.ts))) return null;
  const max = rows.reduce((n, r) => Math.max(n, r.ts), -Infinity);
  return {
    entries: rows.map((r) => r.entry),
    c: { ts_ms: max + 1, ordinal: current + 2, ref: entryId ?? null },
    build() {
      const messages = rows
        .map((r) => ({ ...r, text: messageText(r.entry.text) }))
        .filter((r) => r.text)
        .toSorted((a, b) => a.ts - b.ts || a.ordinal - b.ordinal);
      const first = messages.find((m) => m.entry.speaker === "user");
      if (!first) return { query_status: "no_window", query: null } as const;
      const seq = messages.filter((m) => m.ts >= first.ts).map((m) => m.text);
      return { query_status: "ok", query: goalPlusLatest(seq[0]!, seq) } as const;
    },
  };
}
