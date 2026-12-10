// @effect-diagnostics nodeBuiltinImport:off
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import {
  CommandId,
  MessageId,
  NodeId,
  type OrchestrationV2ThreadShell,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import type * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import type * as EventSink from "../orchestration-v2/EventSink.ts";
import type * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import {
  compileRegenerablePatterns,
  matchesCompiledRegenerablePath,
} from "./regenerableIgnoredPaths.ts";

const UNSAVED_WAKE_INTERVAL_MS = 86_400_000;
const UNSAVED_WAKE_MAX_ATTEMPTS = 3;
const MAX_FINGERPRINT_ENTRIES = 5_000;
const MAX_FINGERPRINT_DEPTH = 16;
const MAX_CONTENT_HASH_FILE_BYTES = 64 * 1024;
const MAX_CONTENT_HASH_TOTAL_BYTES = 4 * 1024 * 1024;
const MAX_LISTED_PATHS = 20;

export const WorktreeUnsavedWakeRecord = Schema.Struct({
  threadId: ThreadId,
  fingerprint: Schema.String,
  wakeCount: Schema.Number,
  lastWakeAtMs: Schema.Number,
  escalatedAtMs: Schema.NullOr(Schema.Number),
  cycle: Schema.Number.pipe(Schema.withDecodingDefault(Effect.succeed(1))),
});
export type WorktreeUnsavedWakeRecord = typeof WorktreeUnsavedWakeRecord.Type;

const WorktreeUnsavedWakeState = Schema.Record(Schema.String, WorktreeUnsavedWakeRecord);
export type WorktreeUnsavedWakeState = Record<string, WorktreeUnsavedWakeRecord>;

const decodeWakeState = Schema.decodeUnknownEffect(Schema.fromJsonString(WorktreeUnsavedWakeState));
const encodeWakeState = Schema.encodeEffect(Schema.fromJsonString(WorktreeUnsavedWakeState));

export function unsavedWakesFilePath(path: Path.Path, stateDir: string): string {
  return path.join(stateDir, "storage-cleanup-unsaved-wakes.json");
}

export const readUnsavedWakeState = Effect.fn("WorktreeUnsavedWake.readState")(function* (
  fs: FileSystem.FileSystem,
  filePath: string,
) {
  const raw = yield* fs
    .readFileString(filePath)
    .pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed("{}")));
  const decoded = yield* decodeWakeState(raw).pipe(
    Effect.catch((error) =>
      Effect.logWarning("storage cleanup could not decode unsaved-file wake state", {
        filePath,
        error,
      }).pipe(Effect.as({} as WorktreeUnsavedWakeState)),
    ),
  );
  return { ...decoded } as WorktreeUnsavedWakeState;
});

export const writeUnsavedWakeState = Effect.fn("WorktreeUnsavedWake.writeState")(function* (
  fs: FileSystem.FileSystem,
  filePath: string,
  state: WorktreeUnsavedWakeState,
) {
  if (Object.keys(state).length === 0) {
    yield* fs.remove(filePath, { force: true }).pipe(Effect.ignore);
    return;
  }
  const encoded = yield* encodeWakeState(state);
  yield* writeFileStringAtomically({
    filePath,
    contents: `${encoded}\n`,
  }).pipe(Effect.provideService(FileSystem.FileSystem, fs));
});

function formatWakePathList(paths: ReadonlyArray<string>): string {
  const shown = paths.slice(0, MAX_LISTED_PATHS);
  const lines = shown.map((entry) => `- ${entry}`);
  if (paths.length > MAX_LISTED_PATHS) {
    lines.push(`- ...and ${paths.length - MAX_LISTED_PATHS} more`);
  }
  return lines.join("\n");
}

function formatPathSummary(paths: ReadonlyArray<string>): string {
  if (paths.length === 0) return "unsaved files";
  if (paths.length <= 3) return paths.join(", ");
  return `${paths.slice(0, 3).join(", ")} (+${paths.length - 3} more)`;
}

function buildUnsavedWakeMessage(worktreePath: string, paths: ReadonlyArray<string>): string {
  return [
    `Storage cleanup kept this thread's worktree (${worktreePath}) because it still has unsaved files:`,
    formatWakePathList(paths),
    "",
    "Please inspect them and do one of the following:",
    "1. Save them durably (commit, open a PR, or move them outside the worktree).",
    "2. Resume and finish the unfinished work they belong to.",
    "3. Delete them if they are disposable.",
    "",
    "The next cleanup sweep that finds the worktree clean will remove it automatically.",
  ].join("\n");
}

function buildEscalationQuestion(worktreePath: string, paths: ReadonlyArray<string>): string {
  return [
    `Worktree cleanup kept ${worktreePath} after ${UNSAVED_WAKE_MAX_ATTEMPTS} wakes with no change to these unsaved files: ${formatPathSummary(paths)}.`,
    "",
    formatWakePathList(paths),
    "",
    "What should happen to these files?",
  ].join("\n");
}

export interface FingerprintEntry {
  readonly worktreePath: string;
  readonly paths: ReadonlyArray<string>;
  readonly statusDigest: string;
}

const computeUnsavedFilesFingerprint = Effect.fn("WorktreeUnsavedWake.fingerprint")(function* (
  targets: ReadonlyArray<FingerprintEntry>,
  extraRegenerablePatterns?: ReadonlyArray<string>,
) {
  const compiledRegenerable = compileRegenerablePatterns(extraRegenerablePatterns);
  const hash = NodeCrypto.createHash("sha256");
  let count = 0;
  let contentBytesRead = 0;
  let complete = true;

  const visit = async (root: string, rel: string, depth: number): Promise<void> => {
    if (!complete) return;
    if (depth > MAX_FINGERPRINT_DEPTH || count >= MAX_FINGERPRINT_ENTRIES) {
      complete = false;
      return;
    }
    const normalizedRel = rel.replace(/\/+$/, "");
    const fullPath = `${root}/${normalizedRel}`;
    let stat: Awaited<ReturnType<typeof NodeFSP.lstat>>;
    try {
      stat = await NodeFSP.lstat(fullPath);
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code === "ENOENT") {
        count++;
        hash.update(`missing\0${normalizedRel}\n`);
        return;
      }
      complete = false;
      return;
    }
    if (stat.isSymbolicLink()) {
      count++;
      let linkTarget: string;
      try {
        linkTarget = await NodeFSP.readlink(fullPath);
      } catch {
        complete = false;
        return;
      }
      hash.update(`symlink\0${normalizedRel}\0${linkTarget}\0${stat.mtimeMs}\0${stat.ctimeMs}\n`);
      return;
    }
    if (stat.isDirectory()) {
      if (depth > 0 && matchesCompiledRegenerablePath(`${normalizedRel}/`, compiledRegenerable)) {
        return;
      }
      count++;
      hash.update(`dir\0${normalizedRel}\n`);
      let names: string[];
      try {
        names = (await NodeFSP.readdir(fullPath)).toSorted();
      } catch {
        complete = false;
        return;
      }
      for (const name of names) {
        await visit(root, `${normalizedRel}/${name}`, depth + 1);
        if (!complete) return;
      }
      return;
    }
    count++;
    hash.update(`file\0${normalizedRel}\0${stat.size}\0${stat.mtimeMs}\0${stat.ctimeMs}\n`);
    if (
      stat.isFile() &&
      stat.size <= MAX_CONTENT_HASH_FILE_BYTES &&
      contentBytesRead + stat.size <= MAX_CONTENT_HASH_TOTAL_BYTES
    ) {
      try {
        const content = await NodeFSP.readFile(fullPath);
        contentBytesRead += content.byteLength;
        hash.update(content);
        hash.update("\0");
      } catch {
        complete = false;
      }
    }
  };

  yield* Effect.tryPromise({
    try: async () => {
      const sortedTargets = [...targets].toSorted((a, b) =>
        a.worktreePath.localeCompare(b.worktreePath),
      );
      for (const target of sortedTargets) {
        hash.update(`root\0${target.worktreePath}\0status\0${target.statusDigest}\n`);
        const sortedPaths = [...new Set(target.paths)].toSorted();
        for (const rel of sortedPaths) {
          await visit(target.worktreePath, rel, 0);
          if (!complete) return;
        }
      }
    },
    catch: () => {
      complete = false;
    },
  }).pipe(Effect.ignore);

  return {
    fingerprint: hash.digest("hex"),
    complete,
  };
});

export interface HandleUnsavedWorktreeWakeInput {
  readonly state: WorktreeUnsavedWakeState;
  readonly worktreeKey: string;
  readonly worktreePath: string;
  readonly threadId: ThreadId;
  readonly paths: ReadonlyArray<string>;
  readonly targets: ReadonlyArray<FingerprintEntry>;
  readonly inspectionComplete?: boolean;
  readonly regenerableIgnoredPaths?: ReadonlyArray<string>;
  readonly now: DateTime.Utc;
  readonly verifyIdleForDispatch: Effect.Effect<Pick<
    OrchestrationV2ThreadShell,
    "latestRunId" | "updatedAt" | "providerInstanceId" | "settledOverride" | "settledAt"
  > | null>;
  readonly engine: Orchestrator.OrchestratorV2["Service"];
  readonly eventSink: EventSink.EventSinkV2["Service"];
  readonly ids: IdAllocator.IdAllocatorV2["Service"];
}

export type UnsavedWakeOutcome =
  | "woke"
  | "escalated"
  | "files_changed"
  | "rate_limited"
  | "already_escalated"
  | "incomplete"
  | "dispatch_skipped";

export const handleUnsavedWorktreeWake = Effect.fn("WorktreeUnsavedWake.handle")(function* (
  input: HandleUnsavedWorktreeWakeInput,
): Effect.fn.Return<{ readonly outcome: UnsavedWakeOutcome; readonly dirty: boolean }> {
  const {
    state,
    worktreeKey,
    worktreePath,
    threadId,
    paths,
    targets,
    inspectionComplete = true,
    regenerableIgnoredPaths,
    now,
    verifyIdleForDispatch,
    engine,
    eventSink,
    ids,
  } = input;
  const fp = yield* computeUnsavedFilesFingerprint(targets, regenerableIgnoredPaths);
  const fingerprintComplete = inspectionComplete && fp.complete;
  const nowMs = DateTime.toEpochMillis(now);
  const prior = state[worktreeKey];

  if (!fingerprintComplete) {
    // We cannot prove whether deeper files changed, so never re-wake or escalate blindly,
    // but still send Wake #1 when the owner has never been notified yet.
    if (prior !== undefined && prior.threadId === threadId) {
      return { outcome: "incomplete", dirty: false };
    }
  }
  const effectiveFingerprint = fingerprintComplete ? fp.fingerprint : "";

  if (
    fingerprintComplete &&
    prior !== undefined &&
    prior.threadId === threadId &&
    prior.fingerprint !== effectiveFingerprint
  ) {
    state[worktreeKey] = {
      threadId,
      fingerprint: effectiveFingerprint,
      wakeCount: 0,
      lastWakeAtMs: nowMs,
      escalatedAtMs: null,
      cycle: prior.cycle + 1,
    };
    return { outcome: "files_changed", dirty: true };
  }

  if (prior !== undefined && prior.threadId === threadId) {
    if (prior.escalatedAtMs !== null) {
      return { outcome: "already_escalated", dirty: false };
    }
    if (nowMs - prior.lastWakeAtMs < UNSAVED_WAKE_INTERVAL_MS) {
      return { outcome: "rate_limited", dirty: false };
    }
    if (prior.wakeCount >= UNSAVED_WAKE_MAX_ATTEMPTS) {
      const idleShell = yield* verifyIdleForDispatch;
      if (idleShell === null) {
        return { outcome: "dispatch_skipped", dirty: false };
      }
      const key = `storage-cleanup-unsaved-escalate:${threadId}:c${prior.cycle}:${fp.fingerprint.slice(0, 12)}`;
      // Surface the escalation in Active before recording the pending user-input request so a
      // failed unsettle leaves the cycle retryable on the next sweep.
      if (idleShell.settledOverride === "settled" || idleShell.settledAt !== null) {
        const unsettled = yield* engine
          .dispatch({
            type: "thread.unsettle",
            commandId: CommandId.make(`unsettle:${key}`),
            threadId,
            reason: "user",
          })
          .pipe(
            Effect.as(true),
            Effect.catch((error) =>
              Effect.logWarning("storage cleanup could not unsettle thread for escalation", {
                threadId,
                worktreePath,
                error,
              }).pipe(Effect.as(false)),
            ),
          );
        if (!unsettled) {
          return { outcome: "dispatch_skipped", dirty: false };
        }
      }
      const commandId = CommandId.make(key);
      const requestId = RuntimeRequestId.make(`request:${key}`);
      const nodeId = NodeId.make(`node:${key}`);
      const turnItemId = TurnItemId.make(`item:${key}`);
      const question = buildEscalationQuestion(worktreePath, paths);
      const written = yield* Effect.gen(function* () {
        const requestEventId = yield* ids.allocate.event({ threadId, commandId });
        const nodeEventId = yield* ids.allocate.event({ threadId, commandId });
        const itemEventId = yield* ids.allocate.event({ threadId, commandId });
        yield* eventSink.write({
          events: [
            {
              id: requestEventId,
              type: "runtime-request.updated",
              threadId,
              occurredAt: now,
              payload: {
                id: requestId,
                nodeId,
                providerTurnId: null,
                nativeRequestRef: null,
                kind: "user_input",
                status: "pending",
                responseCapability: { type: "message" },
                createdAt: now,
                resolvedAt: null,
              },
            },
            {
              id: nodeEventId,
              type: "node.updated",
              threadId,
              occurredAt: now,
              payload: {
                id: nodeId,
                threadId,
                runId: null,
                parentNodeId: null,
                rootNodeId: nodeId,
                kind: "user_input_request",
                status: "waiting",
                countsForRun: false,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                runtimeRequestId: requestId,
                checkpointScopeId: null,
                startedAt: now,
                completedAt: null,
              },
            },
            {
              id: itemEventId,
              type: "turn-item.updated",
              threadId,
              occurredAt: now,
              payload: {
                id: turnItemId,
                threadId,
                runId: null,
                nodeId,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 0,
                status: "waiting",
                title: "Unsaved worktree files need your decision",
                startedAt: now,
                completedAt: null,
                updatedAt: now,
                type: "user_input_request",
                requestId,
                questions: [
                  {
                    id: "unsaved-worktree-files",
                    header: "Unsaved worktree files",
                    question,
                    options: [
                      {
                        label: "Save durably",
                        description: "Commit, open a PR, or move the files outside the worktree.",
                      },
                      {
                        label: "Resume unfinished work",
                        description: "Continue the work these files belong to.",
                      },
                      {
                        label: "Delete as disposable",
                        description: "Remove the unsaved files so cleanup can delete the worktree.",
                      },
                    ],
                  },
                ],
              },
            },
          ],
        });
      }).pipe(
        Effect.as(true),
        Effect.catch((error) =>
          Effect.logWarning("storage cleanup could not escalate unsaved worktree files", {
            threadId,
            worktreePath,
            error,
          }).pipe(Effect.as(false)),
        ),
      );
      if (!written) {
        return { outcome: "dispatch_skipped", dirty: false };
      }
      state[worktreeKey] = {
        ...prior,
        escalatedAtMs: nowMs,
      };
      return { outcome: "escalated", dirty: true };
    }
  }

  const idleShell = yield* verifyIdleForDispatch;
  if (idleShell === null) {
    return { outcome: "dispatch_skipped", dirty: false };
  }
  const cycle = prior !== undefined && prior.threadId === threadId ? prior.cycle : 1;
  const nextWake = prior !== undefined && prior.threadId === threadId ? prior.wakeCount + 1 : 1;
  const key = `storage-cleanup-unsaved-wake:${threadId}:c${cycle}:${nextWake}:${(effectiveFingerprint || fp.fingerprint).slice(0, 12)}`;
  const text = buildUnsavedWakeMessage(worktreePath, paths);
  const dispatched = yield* engine
    .dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(key),
      messageId: MessageId.make(key),
      threadId,
      text,
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      idleAdmission: {
        mode: "storageCleanup",
        latestRunId: idleShell.latestRunId,
        updatedAt: DateTime.toEpochMillis(idleShell.updatedAt),
        providerInstanceId: idleShell.providerInstanceId,
        enabledAt: DateTime.formatIso(now),
      },
      createdBy: "agent",
      creationSource: "server",
    })
    .pipe(
      Effect.as(true),
      Effect.catch((error) =>
        Effect.logWarning("storage cleanup could not wake owning thread for unsaved files", {
          threadId,
          worktreePath,
          error,
        }).pipe(Effect.as(false)),
      ),
    );
  if (!dispatched) {
    return { outcome: "dispatch_skipped", dirty: false };
  }
  state[worktreeKey] = {
    threadId,
    fingerprint: effectiveFingerprint,
    wakeCount: nextWake,
    lastWakeAtMs: nowMs,
    escalatedAtMs: null,
    cycle,
  };
  return { outcome: "woke", dirty: true };
});
