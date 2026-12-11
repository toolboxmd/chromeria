// oxlint-disable effecttsgo/node-builtin-import -- readdir withFileTypes returns Dirents, which Effect's readDirectory does not
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import {
  CheckpointScopeId,
  GitCommandError,
  OrchestrationV2AppThreadJson,
  OrchestrationV2ProviderSessionJson,
  StorageCleanupReportEntry,
  trimAsciiWhitespace,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type {
  OrchestrationV2ThreadShell,
  ProjectId,
  ServerSettings,
  ServerSettingsError,
  WorktreeCleanupRules,
  StorageCleanupReport,
  TaskFolder,
  ThreadId,
} from "@t3tools/contracts";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import { resolveWorktreeCleanup } from "@t3tools/shared/projectSettings";
import { resolveWorktreeT3Home } from "@t3tools/shared/devHome";
import { makeDrainableWorker } from "@t3tools/shared/DrainableWorker";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Layer from "effect/Layer";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import type { PlatformError } from "effect/PlatformError";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { parse as parseYaml } from "yaml";

import * as ServerConfig from "./config.ts";
import {
  compileRegenerablePatterns,
  formatIgnoredFilesReason,
  inspectIgnoredDirectoryPruned,
  matchesCompiledRegenerablePath,
  mayContainRegenerableChild,
} from "./fork/regenerableIgnoredPaths.ts";
import { closedPullRequestEligible, stackedPullRequestMerged } from "./fork/stackedMergeCleanup.ts";
import {
  type FingerprintEntry,
  handleUnsavedWorktreeWake,
  readUnsavedWakeState,
  unsavedWakesFilePath,
  writeUnsavedWakeState,
} from "./fork/worktreeUnsavedWake.ts";
import * as EventSink from "./orchestration-v2/EventSink.ts";
import * as GitManager from "./git/GitManager.ts";
import * as GitWorkflowService from "./git/GitWorkflowService.ts";
import * as ProjectStore from "./orchestration-v2/ProjectStore.ts";
import { scratchFolderRoot } from "./project/ManagedProjectFolders.ts";
import * as Orchestrator from "./orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "./orchestration-v2/ProjectionStore.ts";
import * as ProviderSessionManager from "./orchestration-v2/ProviderSessionManager.ts";
import { checkpointRefForScopeOrdinal } from "./orchestration-v2/CheckpointService.ts";
import { providerThreadLogPath } from "./provider/EventNdjsonLogger.ts";
import * as PendingSettleScripts from "./orchestration-v2/PendingSettleScripts.ts";
import { threadHasQueuedTurnStart } from "./orchestration-v2/ThreadSettlementService.ts";
import { MAX_OVERDUE_ARM_MS } from "./orchestration-v2/UsageLimitRecoveryWorker.ts";
import * as WorktreeBranchSync from "./orchestration-v2/WorktreeBranchSync.ts";
import { forkParked } from "./serverActivation.ts";
import * as Settings from "./serverSettings.ts";
import * as TerminalManager from "./terminal/Manager.ts";
import { isFilesystemRoot, managedWorktreesDirectories } from "./worktreesDirectory.ts";
import * as CheckpointCaptureIndex from "./vcs/checkpointCaptureIndex.ts";
import * as GitVcsDriver from "./vcs/GitVcsDriver.ts";
import { isNonRepositoryGitStderr } from "./vcs/GitVcsDriverCore.ts";
import { isLinkedWorktree, removeLinkedWorktree } from "./vcs/worktreeRemoval.ts";
import * as TaskFolders from "./workspace/TaskFolders.ts";
import { withWorkspaceLease } from "./workspace/workspaceLease.ts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { isNetworkPath, isWslSharePath } from "@t3tools/shared/path";

const decodeCleanupThread = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2AppThreadJson),
);
const decodeCleanupSession = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2ProviderSessionJson),
);
const decodeWorktreeLeftovers = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Array(Schema.Struct({ adminDir: Schema.String, entry: StorageCleanupReportEntry })),
  ),
);
// pnpm 11 writes this file as JSON, older versions as YAML.
const decodePnpmModulesManifest = Schema.decodeUnknownEffect(
  Schema.Struct({
    storeDir: Schema.String,
    virtualStoreDir: Schema.optional(Schema.String),
  }),
);

class PnpmModulesManifestParseError extends Schema.TaggedError<PnpmModulesManifestParseError>()(
  "PnpmModulesManifestParseError",
  { cause: Schema.Defect() },
) {
  override get message(): string {
    return "Could not parse the pnpm modules manifest.";
  }
}

class WorktreeDirectoryReadError extends Schema.TaggedError<WorktreeDirectoryReadError>()(
  "WorktreeDirectoryReadError",
  { cause: Schema.Defect() },
) {
  override get message(): string {
    return "Could not read a worktree directory.";
  }
}

const DAY_MS = 86_400_000;
const formatDays = (count: number | null) => (count === 1 ? "1 day" : `${count} days`);
// Give settle scripts time to open terminals that protect the worktree.
const SETTLE_SCRIPT_GRACE_MS = 60_000;
// Worktree creation can precede its thread row, including review-guide checkouts.
const ORPHAN_WORKTREE_GRACE_MS = 60 * 60 * 1_000;

const sentence = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);
const REPORT_ENTRY_LIMIT = 200;
const isGitCommandError = Schema.is(GitCommandError);
const errorCode = (error: PlatformError) =>
  error.cause instanceof Error && "code" in error.cause ? error.cause.code : undefined;

function cleanupFailureReason(error: { readonly message: string }) {
  return isGitCommandError(error)
    ? `${error.command}: ${error.detail.split(/\r?\n/)[0]}${error.reason ? ` (${error.reason})` : ""}`
    : (error.message.split(/\r?\n/)[0] ?? error.message);
}

const worktreeCleanupEnabled = (rules: WorktreeCleanupRules) =>
  rules.worktreeAfterDays !== null ||
  rules.worktreeSettledAfterDays !== null ||
  rules.worktreeOnMerge ||
  rules.worktreeOnDelete ||
  rules.worktreeUnchanged;

function anyWorktreePolicy(
  settings: ServerSettings,
  predicate: (rules: WorktreeCleanupRules) => boolean,
): boolean {
  return (
    predicate(resolveWorktreeCleanup(settings, null)) ||
    Object.keys(settings.projectSettingsOverrides).some((projectId) =>
      predicate(resolveWorktreeCleanup(settings, projectId as ProjectId)),
    )
  );
}

function sameProjectWorktreePolicies(left: ServerSettings, right: ServerSettings): boolean {
  return [
    ...new Set([
      ...Object.keys(left.projectSettingsOverrides),
      ...Object.keys(right.projectSettingsOverrides),
    ]),
  ].every((projectId) =>
    Equal.equals(
      left.projectSettingsOverrides[projectId as ProjectId]?.worktreeCleanup,
      right.projectSettingsOverrides[projectId as ProjectId]?.worktreeCleanup,
    ),
  );
}

type LimitRecoverySettings = Pick<
  ServerSettings,
  "autoResumeLimitedThreads" | "snoozeLimitedThreads"
>;

export function storageCleanupThreadIdle(
  thread: OrchestrationV2ThreadShell,
  now: number,
  settings: LimitRecoverySettings,
): boolean {
  return thread.worktreePath !== null && threadIdle(thread, now, settings);
}

function threadIdle(
  thread: OrchestrationV2ThreadShell,
  now: number,
  settings: LimitRecoverySettings,
): boolean {
  return (
    thread.activeRunId === null &&
    (thread.status === "idle" ||
      thread.status === "completed" ||
      thread.status === "interrupted" ||
      thread.status === "failed" ||
      thread.status === "cancelled" ||
      thread.status === "rolled_back") &&
    (thread.pendingBackgroundTasks?.length ?? 0) === 0 &&
    thread.pendingRuntimeRequest === null &&
    !threadHasQueuedTurnStart(thread, now) &&
    !heldForLimitRecovery(thread, now, settings)
  );
}

// A run held for its usage-limit reset has its work still ahead of it, and a
// fresh worktree would otherwise look unchanged and be removed before it runs.
function heldForLimitRecovery(
  thread: OrchestrationV2ThreadShell,
  now: number,
  settings: LimitRecoverySettings,
): boolean {
  if (
    thread.status !== "failed" ||
    thread.lastErrorClass !== "usage_limit" ||
    !thread.usageLimitResetAt ||
    thread.archivedAt !== null ||
    thread.settledOverride === "settled"
  )
    return false;
  const resetMs = Date.parse(thread.usageLimitResetAt);
  const recovery = thread.limitRecovery;
  if (recovery?.runId === thread.latestRunId && recovery.resetAt === thread.usageLimitResetAt)
    // An auto-resume holds until its continuation replaces the failed run.
    return recovery.autoResume || (recovery.snooze === true && resetMs > now);
  // The recovery worker arms this failure on a later tick; hold it until then.
  // Like the worker, skip a reset that had already passed when the run ended
  // or that is too overdue to arm.
  if (
    !Number.isFinite(resetMs) ||
    resetMs <= DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt) ||
    now - resetMs > MAX_OVERDUE_ARM_MS
  )
    return false;
  return settings.autoResumeLimitedThreads || (settings.snoozeLimitedThreads && resetMs > now);
}

/** PR metadata refreshes must not reset the inactivity clock. */
function storageCleanupActivityAt(thread: OrchestrationV2ThreadShell): number {
  return Math.max(
    ...[
      thread.createdAt,
      thread.latestUserMessageAt,
      thread.latestRunRequestedAt,
      thread.latestRunStartedAt,
      thread.latestRunCompletedAt,
    ].flatMap((value) => (value == null ? [] : [DateTime.toEpochMillis(value)])),
  );
}

/** Only a complete subagent or side chat chain within this worktree shares ownership. */
function worktreeOwner<T extends Pick<OrchestrationV2ThreadShell, "id" | "lineage">>(
  threads: ReadonlyArray<T>,
) {
  if (threads.length === 1) return threads[0];
  const byId = new Map(threads.map((thread) => [thread.id, thread]));
  const tops = threads.filter((thread) => !byId.has(thread.lineage.parentThreadId!));
  if (tops.length !== 1) return undefined;
  const owner = tops[0]!;
  for (const thread of threads) {
    let current = thread;
    const seen = new Set<string>();
    while (current.id !== owner.id) {
      if (
        seen.has(current.id) ||
        (current.lineage.relationshipToParent !== "subagent" &&
          current.lineage.sideChat !== true) ||
        current.lineage.rootThreadId !== owner.lineage.rootThreadId
      )
        return undefined;
      seen.add(current.id);
      const parent = byId.get(current.lineage.parentThreadId!);
      if (parent === undefined) return undefined;
      current = parent;
    }
  }
  return owner;
}

function worktreeSettlementChain(
  thread: OrchestrationV2ThreadShell,
  byId: ReadonlyMap<ThreadId, OrchestrationV2ThreadShell>,
  now: number,
  settings: LimitRecoverySettings,
) {
  const chain = [thread];
  let current = thread;
  while (current.settledAt === null) {
    if (
      current.lineage.relationshipToParent !== "subagent" ||
      current.settledOverride === "active" ||
      current.pinnedAt != null
    )
      return [];
    const parent = byId.get(current.lineage.parentThreadId!);
    if (
      parent === undefined ||
      chain.some((member) => member.id === parent.id) ||
      parent.projectId !== thread.projectId ||
      parent.lineage.rootThreadId !== thread.lineage.rootThreadId ||
      !threadIdle(parent, now, settings)
    )
      return [];
    chain.push(parent);
    current = parent;
  }
  return chain;
}

/** Squash/rebase merges require the merged PR to name this exact head commit. */
export function storageCleanupPullRequestMerged(
  pullRequest: Pick<
    GitManager.GitBranchPullRequest,
    "state" | "headRef" | "baseRef" | "headSha"
  > | null,
  worktree: {
    readonly branch: string;
    readonly defaultBranch: string;
    readonly headSha: string;
    readonly integrated: boolean;
    /** T3 checked this pull request out onto the branch, under a fork-safe name. */
    readonly checkedOut?: boolean;
  },
): boolean {
  return (
    pullRequest?.state === "merged" &&
    (worktree.integrated ||
      ((pullRequest.headRef === worktree.branch || worktree.checkedOut === true) &&
        pullRequest.baseRef === worktree.defaultBranch &&
        pullRequest.headSha === worktree.headSha))
  );
}

export class StorageCleanup extends Context.Service<
  StorageCleanup,
  {
    readonly runNow: Effect.Effect<StorageCleanupReport, ServerSettingsError>;
    readonly latestReport: Effect.Effect<StorageCleanupReport | null>;
    readonly reports: Stream.Stream<StorageCleanupReport | null>;
    readonly drain: Effect.Effect<void>;
  }
>()("t3/storageCleanup") {}

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const settingsService = yield* Settings.ServerSettingsService;
  const projectStore = yield* ProjectStore.ProjectStoreV2;
  const engine = yield* Orchestrator.OrchestratorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const sql = yield* SqlClient.SqlClient;
  const git = yield* GitVcsDriver.GitVcsDriver;
  const gitManager = yield* GitManager.GitManager;
  const gitWorkflow = yield* GitWorkflowService.GitWorkflowService;
  const reconcileBranch = yield* WorktreeBranchSync.makeReconcile;
  const terminals = yield* TerminalManager.TerminalManager;
  const pendingSettleScripts = yield* PendingSettleScripts.PendingSettleScripts;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const taskFolders = yield* TaskFolders.TaskFolders;
  const orphanSizes = new Map<string, number | null>();

  const isWindows = yield* HostProcess.isWindows;
  const pathKey = (target: string) => {
    const resolved = path.resolve(target);
    return isWindows ? resolved.toLowerCase() : resolved;
  };
  const inside = (root: string, target: string) => {
    const relative = path.relative(pathKey(root), pathKey(target));
    return (
      relative !== "" &&
      relative !== ".." &&
      !relative.startsWith(`..${path.sep}`) &&
      !path.isAbsolute(relative)
    );
  };
  // pnpm imports packages by clone or reflink when its store shares a device
  // with the worktree. Those files have one link but share blocks with the
  // store, so removing them frees almost nothing. A store on another device
  // forces real copies, which still count.
  const sharedPnpmVirtualStore = Effect.fnUntraced(
    function* (root: string) {
      const nodeModules = path.join(root, "node_modules");
      const text = yield* fs.readFileString(path.join(nodeModules, ".modules.yaml"));
      const manifest = yield* decodePnpmModulesManifest(
        yield* Effect.try({
          try: () => parseYaml(text),
          catch: (cause) => new PnpmModulesManifestParseError({ cause }),
        }),
      );
      // An agent can write this manifest, and statting a network path makes
      // Windows sign in to its host with the user's NTLM credentials.
      if (isNetworkPath(manifest.storeDir) || isNetworkPath(manifest.virtualStoreDir ?? "")) {
        return null;
      }
      const virtualStore = path.resolve(nodeModules, manifest.virtualStoreDir ?? ".pnpm");
      const [store, virtual] = yield* Effect.all([
        fs.stat(manifest.storeDir),
        fs.stat(virtualStore),
      ]);
      return store.dev === virtual.dev ? virtualStore : null;
    },
    Effect.orElseSucceed(() => null),
  );

  const measureWorktree = Effect.fn("storageCleanup.measureWorktree")(
    function* (
      worktreePath: string,
      inspectRepositories: boolean | "plain-folder" = false,
      /** Relative paths of checkouts inspected and measured on their own; the walk skips them. */
      nestedCheckouts: ReadonlySet<string> = new Set(),
    ) {
      const root = yield* fs.realPath(worktreePath);
      const skipped = yield* sharedPnpmVirtualStore(root);
      const incomplete = { bytes: null, reason: "worktree could not be fully inspected" };
      // A plain folder is not a checkout, so a repository at its root counts like one below it.
      const repositories = new Set(inspectRepositories === "plain-folder" ? [] : [pathKey(root)]);
      const ownCheckouts = new Set(
        Array.from(nestedCheckouts, (checkout) => pathKey(path.join(root, checkout))),
      );
      const moduleStores: string[] = [];
      if (inspectRepositories === true && (yield* fs.exists(path.join(root, ".gitmodules")))) {
        const submodules = yield* git.execute({
          operation: "StorageCleanup.nestedRepositories",
          cwd: root,
          args: [
            "submodule",
            "foreach",
            "--recursive",
            "--quiet",
            'printf "%s\\0" "$toplevel/$sm_path"',
          ],
          maxOutputBytes: 64 * 1024,
        });
        if (submodules.stdoutTruncated || submodules.stderrTruncated) return incomplete;
        for (const submodule of submodules.stdout.split("\0").filter(Boolean)) {
          repositories.add(pathKey(path.resolve(submodule)));
          repositories.add(pathKey(path.resolve(submodule, ".git")));
          moduleStores.push(pathKey(path.resolve(submodule, ".git", "modules")));
        }
      }
      // Git status omits ignored repositories, and worktree remove deletes them.
      // Registered submodules have their own recursive safety checks.
      const isNestedRepository = (target: string, names: ReadonlyArray<string>) => {
        const key = pathKey(target);
        if (
          repositories.has(key) ||
          moduleStores.some((store) => key === store || inside(store, key))
        )
          return false;
        const markers = new Set(names.map((name) => name.toLowerCase()));
        return (
          markers.has(".git") ||
          (markers.has("head") && markers.has("objects") && markers.has("refs"))
        );
      };
      // A gitfile whose target is missing holds no repository data. An unreadable one counts.
      // Parsed and joined as Git does: only trailing CR/LF is stripped, and `..` is left to the
      // kernel so a symlinked parent resolves the same way.
      const isDanglingGitfile = Effect.fn("storageCleanup.isDanglingGitfile")(
        function* (directory: string, name: string) {
          const gitPath = path.join(directory, name);
          if ((yield* fs.lstat(gitPath)).type !== "File") return false;
          const contents = (yield* fs.readFileString(gitPath)).replace(/[\r\n]+$/u, "");
          if (!contents.startsWith("gitdir: ") || contents.length === 8) return false;
          const gitDir = contents.slice(8);
          // Statting a network path makes Windows sign in to its host with the user's credentials.
          if (isNetworkPath(gitDir)) return false;
          return !(yield* fs.exists(path.isAbsolute(gitDir) ? gitDir : `${directory}/${gitDir}`));
        },
        Effect.orElseSucceed(() => false),
      );
      const pending = [root];
      let entries = 1;
      let bytes = 0;
      while (pending.length > 0) {
        const inspected = yield* Effect.forEach(
          pending.splice(-8),
          // Untraced: this runs once per entry, and a worktree can hold millions.
          Effect.fnUntraced(function* (target) {
            const empty = { target, bytes: 0, names: [], children: [] };
            const inStore = skipped !== null && (target === skipped || inside(skipped, target));
            if (inStore && !inspectRepositories) return empty;
            const stat = yield* fs.lstat(target);
            if (stat.type === "SymbolicLink") return empty;
            if ((yield* fs.realPath(target)) !== target) return null;
            if (stat.type === "Directory") {
              if (!inStore) {
                const names = yield* fs.readDirectory(target);
                return { target, bytes: 0, names, children: names };
              }
              // The store is excluded from reclaimed bytes; only walk its directories.
              const dirents = yield* Effect.tryPromise({
                try: () => NodeFSP.readdir(target, { withFileTypes: true }),
                catch: (cause) => new WorktreeDirectoryReadError({ cause }),
              });
              return {
                target,
                bytes: 0,
                names: dirents.map((entry) => entry.name),
                children: dirents.filter((entry) => entry.isDirectory()).map((entry) => entry.name),
              };
            }
            // Removing a shared hardlink leaves its blocks allocated.
            if (stat.type !== "File" || Option.getOrElse(stat.nlink, () => 1n) !== 1n) return empty;
            const bytes = Option.match(stat.blocks, {
              onNone: () => Number(stat.size),
              onSome: (blocks) => Number(blocks * 512n),
            });
            return { ...empty, bytes };
          }),
          { concurrency: "unbounded" },
        );
        for (const result of inspected) {
          if (result === null) return incomplete;
          if (inspectRepositories && isNestedRepository(result.target, result.names)) {
            const names = yield* Effect.filter(result.names, (name) =>
              name.toLowerCase() === ".git"
                ? Effect.map(isDanglingGitfile(result.target, name), (dangling) => !dangling)
                : Effect.succeed(true),
            );
            if (isNestedRepository(result.target, names))
              return { bytes: null, reason: "contains a nested Git repository" };
          }
          bytes += result.bytes;
          entries += result.names.length;
          if (entries > 2_000_000) return incomplete;
          for (const name of result.children) {
            const child = path.join(result.target, name);
            if (!inside(root, child)) return incomplete;
            if (ownCheckouts.size === 0 || !ownCheckouts.has(pathKey(child))) pending.push(child);
          }
        }
      }
      return { bytes, reason: null };
    },
    // No time limit: the entry cap bounds the walk, and a removal that timed out would
    // repeat the whole walk on every sweep without ever deleting the worktree.
    Effect.orElseSucceed(() => ({ bytes: null, reason: "worktree could not be fully inspected" })),
  );
  // For walks under a workspace lease, which provider startup waits on, or repeated under one.
  const measureWorktreeBounded = (...args: Parameters<typeof measureWorktree>) =>
    measureWorktree(...args).pipe(
      Effect.timeoutOrElse({
        duration: "30 seconds",
        orElse: () =>
          Effect.succeed({ bytes: null, reason: "worktree could not be fully inspected" }),
      }),
    );

  // Large snapshots take seconds; use the reader worker instead of blocking the event loop.
  const readThreads = Effect.fn("StorageCleanup.readThreads")(function* () {
    const snapshot = yield* projections.getShellSnapshot().pipe(NodeSqliteClient.readOnly);
    const projects = yield* projectStore.listShells();
    return { projects, threads: [...snapshot.threads, ...snapshot.archivedThreads] };
  });

  const containsProjectRoot = Effect.fn("StorageCleanup.containsProjectRoot")(function* (
    worktreePaths: ReadonlyArray<string>,
    projects: ReadonlyArray<{ readonly workspaceRoot: string }>,
  ) {
    const contains = (projectPath: string) =>
      worktreePaths.some(
        (worktreePath) =>
          pathKey(projectPath) === pathKey(worktreePath) || inside(worktreePath, projectPath),
      );
    for (const project of projects) {
      const projectPath = path.resolve(project.workspaceRoot);
      if (contains(projectPath)) return true;
      // Touching a WSL share from Windows goes through WSL, and opens its install prompt once WSL is removed.
      if (isWslSharePath(project.workspaceRoot)) continue;
      const realPath = yield* fs
        .realPath(projectPath)
        .pipe(Effect.orElseSucceed(() => projectPath));
      if (contains(realPath)) return true;
    }
    return false;
  });

  const reportOrphanWorktrees = Effect.fn("StorageCleanup.reportOrphanWorktrees")(function* (
    roots: ReadonlyArray<string>,
    projects: ReadonlyArray<{ readonly workspaceRoot: string }>,
    entries: StorageCleanupReportEntry[],
    scratchRoot: string | null,
    trigger: StorageCleanupReport["trigger"],
  ) {
    // Matches orchestration_v2_projection_threads_worktree_path_idx (migration 089).
    const rows = yield* sql<{ worktreePath: string }>`
      SELECT DISTINCT
        CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.worktreePath') END
          AS "worktreePath"
      FROM orchestration_v2_projection_threads
      WHERE CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.worktreePath') END
        IS NOT NULL
    `.pipe(NodeSqliteClient.readOnly);
    const referenced = new Set<string>();
    for (const row of rows) {
      const resolved = path.resolve(row.worktreePath);
      referenced.add(pathKey(resolved));
      if (isWslSharePath(row.worktreePath)) continue;
      referenced.add(
        pathKey(yield* fs.realPath(resolved).pipe(Effect.orElseSucceed(() => resolved))),
      );
    }
    const referencedAncestors = new Set<string>();
    for (let ancestor of referenced) {
      while (roots.some((root) => inside(root, ancestor))) {
        ancestor = pathKey(path.dirname(ancestor));
        referencedAncestors.add(ancestor);
      }
    }
    const resolvedProjects = yield* Effect.forEach(
      yield* Effect.filter(
        projects.filter((project) => !isWslSharePath(project.workspaceRoot)),
        (project) =>
          fs.exists(path.resolve(project.workspaceRoot)).pipe(Effect.orElseSucceed(() => true)),
      ),
      (project) => {
        const resolved = path.resolve(project.workspaceRoot);
        return fs.realPath(resolved).pipe(
          Effect.orElseSucceed(() => resolved),
          Effect.map((realPath) => ({ resolved, realPath })),
        );
      },
    );
    const projectRoots = resolvedProjects.flatMap(({ resolved, realPath }) => [resolved, realPath]);
    const inProject = (target: string, managedRoot: string) =>
      projectRoots.some(
        (root) =>
          !inside(root, managedRoot) && (pathKey(root) === pathKey(target) || inside(root, target)),
      );
    // The scratch root is itself a project, so its folders skip the project check.
    const directories = Effect.fnUntraced(function* (parent: string, managedRoot: string | null) {
      const skipped = (target: string) => managedRoot !== null && inProject(target, managedRoot);
      if (skipped(parent)) return [];
      const result: string[] = [];
      for (const name of yield* fs.readDirectory(parent).pipe(Effect.orElseSucceed(() => []))) {
        const target = path.join(parent, name);
        if (!inside(parent, target) || skipped(target)) continue;
        const directory = yield* Effect.gen(function* () {
          if (pathKey(yield* fs.realPath(target)) !== pathKey(target)) return false;
          return (yield* fs.stat(target)).type === "Directory";
        }).pipe(Effect.orElseSucceed(() => false));
        if (directory) result.push(target);
      }
      return result;
    });
    const now = yield* Clock.currentTimeMillis;
    const reported = new Map<string, { path: string; reason: string }>();
    const report = Effect.fnUntraced(
      function* (worktreePath: string, scratch = false) {
        const key = pathKey(worktreePath);
        if (
          reported.has(key) ||
          referenced.has(key) ||
          referencedAncestors.has(key) ||
          projectRoots.some((root) => pathKey(root) === key || inside(worktreePath, root))
        )
          return;
        const modified = Option.getOrNull((yield* fs.stat(worktreePath)).mtime);
        if (modified !== null && modified.getTime() > now - ORPHAN_WORKTREE_GRACE_MS) return;
        const gitPath = path.join(worktreePath, ".git");
        const linked = (yield* fs.exists(gitPath)) && (yield* isLinkedWorktree(worktreePath));
        reported.set(key, {
          path: worktreePath,
          reason: linked
            ? "No thread uses this worktree"
            : scratch
              ? "No thread uses this folder"
              : "No thread uses this folder, and it isn't a git worktree",
        });
      },
      Effect.orElseSucceed(() => undefined),
    );
    // Git runs with safe.bareRepository=explicit, so a project without a `.git` entry at its
    // root or any ancestor cannot list worktrees and only records not_a_repository failures.
    const gitRepositoryRoot = Effect.fnUntraced(function* (root: string) {
      let current = path.resolve(root);
      while (true) {
        if (yield* fs.exists(path.join(current, ".git")).pipe(Effect.orElseSucceed(() => false))) {
          return current;
        }
        const parent = path.dirname(current);
        if (parent === current) return null;
        current = parent;
      }
    });
    // Linked worktrees can sit deeper inside a plain folder, like <repository>/replay/<n>. Ask
    // the projects' Git for them rather than walking folders that may hold large non-git trees.
    let registered: ReadonlyArray<string> | undefined;
    const nestedWorktrees = Effect.fnUntraced(function* (folder: string, managedRoot: string) {
      if (yield* fs.exists(path.join(folder, ".git"))) return [];
      if (registered === undefined) {
        const gitRoots = new Map<string, string>();
        for (const { realPath } of resolvedProjects) {
          const gitRoot = yield* gitRepositoryRoot(realPath);
          if (gitRoot === null) continue;
          const key = pathKey(gitRoot);
          if (!gitRoots.has(key)) gitRoots.set(key, realPath);
        }
        registered = (yield* Effect.forEach(gitRoots.values(), (root) =>
          git.listWorktreePaths(root).pipe(Effect.orElseSucceed((): string[] => [])),
        )).flat();
      }
      // Locked registrations outlive their directory, whose path may since hold something else.
      return yield* Effect.filter(
        registered.filter(
          (worktree) => inside(folder, worktree) && !inProject(worktree, managedRoot),
        ),
        (worktree) =>
          Effect.gen(function* () {
            if (pathKey(yield* fs.realPath(worktree)) !== pathKey(worktree)) return false;
            return yield* isLinkedWorktree(worktree);
          }).pipe(Effect.orElseSucceed(() => false)),
      );
    });
    for (const root of roots) {
      // Worktrees can be <root>/<repository>/<branch> or explicitly <root>/<name>.
      for (const projectDirectory of yield* directories(root, root)) {
        yield* Effect.gen(function* () {
          if (referenced.has(pathKey(projectDirectory))) return;
          const gitPath = path.join(projectDirectory, ".git");
          if (yield* fs.exists(gitPath)) {
            if (yield* isLinkedWorktree(projectDirectory)) yield* report(projectDirectory);
            return;
          }
          for (const worktreePath of yield* directories(projectDirectory, root)) {
            const nested = yield* nestedWorktrees(worktreePath, root);
            for (const target of nested.length > 0 ? nested : [worktreePath]) yield* report(target);
          }
        }).pipe(Effect.orElseSucceed(() => undefined));
      }
    }
    if (scratchRoot !== null)
      for (const folder of yield* directories(scratchRoot, null)) yield* report(folder, true);

    // Discovery runs git probes, so the measurement budget starts after it.
    const measurementDeadline = (yield* Clock.currentTimeMillis) + 30_000;
    // Give the first new folder a full walk so every sweep can make progress.
    let firstMeasurement = true;
    const refresh = trigger === "manual" ? [...orphanSizes] : [];
    for (const [key, { path }] of reported) {
      if (orphanSizes.has(key)) continue;
      const remaining = measurementDeadline - (yield* Clock.currentTimeMillis);
      if (!firstMeasurement && remaining <= 0) break;
      const measured = yield* firstMeasurement
        ? measureWorktreeBounded(path).pipe(Effect.asSome)
        : measureWorktree(path).pipe(Effect.timeoutOption(remaining));
      firstMeasurement = false;
      if (Option.isSome(measured)) orphanSizes.set(key, measured.value.bytes);
    }
    for (const [key, bytes] of refresh) {
      const orphan = reported.get(key);
      if (orphan === undefined || bytes === null) continue;
      const remaining = measurementDeadline - (yield* Clock.currentTimeMillis);
      if (remaining <= 0) break;
      const measured = yield* measureWorktree(orphan.path).pipe(Effect.timeoutOption(remaining));
      // A slow or failed refresh moves to the end too, so it cannot starve the next orphan.
      orphanSizes.delete(key);
      orphanSizes.set(key, Option.getOrUndefined(measured)?.bytes ?? bytes);
    }
    for (const [key, orphan] of reported) {
      entries.push({
        ...orphan,
        kind: "worktree",
        outcome: "kept",
        projectPath: null,
        threadId: null,
        threadTitle: null,
        bytes: orphanSizes.get(key) ?? null,
        files: null,
      });
    }
    for (const key of orphanSizes.keys()) {
      if (!reported.has(key)) orphanSizes.delete(key);
    }
  });

  // Use two small Git reads: statusDetailsLocal also diffs and counts for every worktree.
  // Task-folder checkouts pass undefined to accept any branch: no thread branch follows them,
  // and removal keeps branches. "detached" is a detached HEAD on no branch, which only a merged
  // pull request can hold: `mergedHead` is the commit one was found to hold.
  const readSymbolicBranch = Effect.fn("StorageCleanup.readSymbolicBranch")(function* (
    cwd: string,
  ) {
    const symref = yield* git.execute({
      operation: "StorageCleanup.headBranch",
      cwd,
      args: ["symbolic-ref", "--quiet", "HEAD"],
      env: { GIT_DIR: path.join(cwd, ".git"), GIT_WORK_TREE: cwd },
      allowNonZeroExit: true,
    });
    if (symref.exitCode !== 0) return null;
    const ref = trimAsciiWhitespace(symref.stdout);
    return ref.startsWith("refs/heads/") ? ref.slice("refs/heads/".length) : null;
  });

  const isCheckedOutOnBranch = Effect.fn("StorageCleanup.isCheckedOutOnBranch")(function* (
    cwd: string,
    branch: string,
  ) {
    return (yield* readSymbolicBranch(cwd)) === branch;
  });

  const branchChanged = Effect.fn("StorageCleanup.branchChanged")(function* (
    cwd: string,
    branch: string | null | undefined,
    mergedHead?: string,
  ) {
    const failure = (detail: string) =>
      new GitCommandError({
        operation: "StorageCleanup.branchChanged",
        command: "git",
        cwd,
        detail,
      });
    // Return null for missing/non-repository cwd; force untranslated git diagnostics for matching.
    const read = Effect.fnUntraced(function* (args: string[], allowedExitCode?: number) {
      const result = yield* git
        .execute({
          operation: "StorageCleanup.branchChanged",
          cwd,
          args,
          env: { LC_ALL: "C" },
          allowNonZeroExit: true,
        })
        .pipe(
          Effect.catch((error) =>
            Effect.flatMap(fs.exists(cwd), (exists) =>
              exists ? Effect.fail(error) : Effect.succeed(null),
            ),
          ),
        );
      if (result === null) return null;
      if (result.exitCode === 0 || result.exitCode === allowedExitCode) return result;
      if (isNonRepositoryGitStderr(result.stderr)) return null;
      return yield* failure(
        result.stderr.trim().split(/\r?\n/)[0]?.slice(0, 1000) || "command failed",
      );
    });
    const index = yield* read(["rev-parse", "--git-path", "index"]);
    if (index === null) return true;
    if (yield* fs.exists(`${path.resolve(cwd, index.stdout.trim())}.lock`))
      return yield* failure(
        "Git index is locked. Status will resume when the index lock is removed.",
      );
    // Detached HEAD exits 1; full refs avoid shortening when a tag shares the branch name.
    const head = yield* read(["symbolic-ref", "--quiet", "HEAD"], 1);
    if (head === null) return true;
    // Removal keeps branches but drops a detached HEAD, so only commits held elsewhere are safe.
    if (head.exitCode !== 0) {
      // A paused rebase, merge or bisect would lose its progress (and any autostash) on removal.
      const operations = yield* read([
        "rev-parse",
        "--git-path",
        "rebase-merge",
        "--git-path",
        "rebase-apply",
        "--git-path",
        "MERGE_HEAD",
        "--git-path",
        "MERGE_AUTOSTASH",
        "--git-path",
        "BISECT_LOG",
      ]);
      if (operations === null) return true;
      for (const state of operations.stdout.trim().split(/\r?\n/)) {
        if (yield* fs.exists(path.resolve(cwd, state))) return true;
      }
      const unreachable = yield* read([
        "rev-list",
        "--max-count=1",
        "HEAD",
        "--not",
        "--branches",
        "--remotes",
      ]);
      if (unreachable === null) return true;
      // The first commit listed is HEAD itself: a reachable HEAD has no unreachable ancestor.
      const detachedHead = unreachable.stdout.trim();
      return detachedHead !== "" && detachedHead !== mergedHead && "detached";
    }
    const ref = trimAsciiWhitespace(head.stdout);
    const name = ref.startsWith("refs/heads/") ? ref.slice("refs/heads/".length) : null;
    return branch !== undefined && name !== branch;
  });

  // Nothing watches an idle worktree, so its threads still record the branch it left.
  // Record the checked-out one so the next sweep can apply the rules to it.
  const followBranch = Effect.fn("StorageCleanup.followBranch")(
    function* (worktreePath: string) {
      const cwd = yield* fs.realPath(worktreePath);
      yield* reconcileBranch({ cwd, refName: yield* gitWorkflow.currentBranch(cwd) });
    },
    (effect, worktreePath) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Failed to reconcile worktree branch", { cwd: worktreePath, cause }),
        ),
      ),
  );

  // Git status and non-forced worktree removal both skip assume-unchanged and skip-worktree files.
  const hiddenTrackedChange = Effect.fn("StorageCleanup.hiddenTrackedChange")(function* (
    cwd: string,
  ) {
    const boundEnv = { GIT_DIR: path.join(cwd, ".git"), GIT_WORK_TREE: cwd };
    const inspect = (args: string[], stdin?: string) =>
      git.execute({
        operation: "StorageCleanup.hiddenTrackedChanges",
        cwd,
        args,
        env: boundEnv,
        ...(stdin === undefined ? {} : { stdin }),
        maxOutputBytes: 1024 * 1024,
      });
    const sparse = yield* inspect([
      "config",
      "--type=bool",
      "--default=false",
      "core.sparseCheckout",
    ]);
    // Sparse checkouts flag every file outside the cone; Git 2.37+ unflags those it finds on disk.
    const hiddenTag = sparse.stdout.trim() === "true" ? /^[a-z]$/ : /^(?:S|[a-z])$/;
    const flagged: Array<{ readonly mode: string; readonly id: string; readonly file: string }> =
      [];
    let overflow = false;
    yield* git.execute({
      operation: "StorageCleanup.hiddenTrackedChanges",
      cwd,
      args: ["-c", "core.quotePath=false", "ls-files", "-s", "-v"],
      env: boundEnv,
      maxOutputBytes: 64 * 1024,
      appendTruncationMarker: true,
      keepLineCallbacksAfterTruncation: true,
      progress: {
        onStdoutLine: (line) =>
          Effect.sync(() => {
            const match = /^(\S) (\d+) ([0-9a-f]+) \d\t(.*)$/s.exec(line);
            if (match === null || !hiddenTag.test(match[1]!) || match[2] === "160000") return;
            if (flagged.length < 10_000)
              flagged.push({ mode: match[2]!, id: match[3]!, file: match[4]! });
            else overflow = true;
          }),
      },
    });
    if (overflow)
      return {
        reason: "hidden tracked files exceed the inspection limit",
        paths: [] as ReadonlyArray<string>,
        complete: false,
      };
    const reason = (file: string) => `has uncommitted changes hidden from git status (${file})`;
    // Quoted names (control characters, quotes, backslashes) and names that are not valid UTF-8
    // decode to text that is not the path on disk.
    const unreadable = flagged.find(({ file }) => file.startsWith('"') || file.includes("\uFFFD"));
    if (unreadable !== undefined)
      return {
        reason: reason(unreadable.file),
        paths: [] as ReadonlyArray<string>,
        complete: false,
      };
    const onDisk = yield* Effect.forEach(
      flagged,
      (entry) => {
        const file = path.join(cwd, entry.file);
        return fs.readLink(file).pipe(
          Effect.map((target) => ({ ...entry, type: "SymbolicLink", target })),
          Effect.catchIf(
            (error) => errorCode(error) === "EINVAL",
            () => fs.stat(file).pipe(Effect.map((info) => ({ ...entry, type: info.type }))),
          ),
          Effect.catchIf(
            (error) => errorCode(error) === "ENOENT" || errorCode(error) === "ENOTDIR",
            () => Effect.succeed(null),
          ),
        );
      },
      { concurrency: 16 },
    );
    const files: Array<{ readonly id: string; readonly file: string }> = [];
    // Without core.symlinks a tracked link is a regular file holding its target, compared unfiltered.
    const linkFiles: typeof files = [];
    const changedHidden: string[] = [];
    for (const entry of onDisk) {
      if (entry === null) continue;
      if (entry.type === "File") (entry.mode === "120000" ? linkFiles : files).push(entry);
      else if (!("target" in entry) || entry.mode !== "120000") changedHidden.push(entry.file);
      // Hashing a link's path would hash the file it points to.
      else if (
        (yield* inspect(["hash-object", "--stdin"], entry.target)).stdout.trim() !== entry.id
      )
        changedHidden.push(entry.file);
    }
    const hashPaths = (entries: ReadonlyArray<{ readonly file: string }>, flags: string[]) =>
      entries.length === 0
        ? Effect.succeed([])
        : inspect(
            ["hash-object", ...flags, "--stdin-paths"],
            entries.map(({ file }) => `${file}\n`).join(""),
          ).pipe(Effect.map((result) => result.stdout.split("\n")));
    const worktreeIds = yield* hashPaths(files, []);
    const linkIds = yield* hashPaths(linkFiles, ["--no-filters"]);
    for (let i = 0; i < files.length; i++) {
      if (worktreeIds[i] !== files[i]!.id) changedHidden.push(files[i]!.file);
    }
    for (let i = 0; i < linkFiles.length; i++) {
      if (linkIds[i] !== linkFiles[i]!.id) changedHidden.push(linkFiles[i]!.file);
    }
    return changedHidden.length === 0
      ? null
      : { reason: reason(changedHidden[0]!), paths: changedHidden, complete: true };
  });

  // A worktree can outlive its project moving to another clone. Git removes a
  // worktree through the repository that registered it, not through the
  // project's current checkout, so resolve the owning repository first.
  const worktreeRepository = Effect.fn("StorageCleanup.worktreeRepository")(function* (
    worktreePath: string,
  ) {
    const commonDir = yield* git.execute({
      operation: "StorageCleanup.worktreeRepository",
      cwd: worktreePath,
      args: ["rev-parse", "--git-common-dir"],
    });
    const resolved = path.resolve(worktreePath, commonDir.stdout.trim());
    return path.basename(resolved) === ".git" ? path.dirname(resolved) : resolved;
  });

  const inspectLocalChanges = Effect.fn("StorageCleanup.inspectLocalChanges")(function* (
    cwd: string,
    rules: WorktreeCleanupRules,
    /** Paths of checkouts inspected on their own; a gitlink there may differ only on disk. */
    nestedCheckouts: ReadonlySet<string> = new Set(),
    /** Relative prefix from the worktree root when inspecting a submodule, so anchored patterns stay root-relative. */
    pathPrefix = "",
  ) {
    // Bind git-dir and work-tree to cwd so core.worktree cannot redirect inspection elsewhere.
    const boundEnv = { GIT_DIR: path.join(cwd, ".git"), GIT_WORK_TREE: cwd };
    const status = yield* git.execute({
      operation: "StorageCleanup.localChanges",
      cwd,
      args: [
        "status",
        "--porcelain=v1",
        "-z",
        "--ignore-submodules=none",
        rules.worktreeKeepWhen === "tracked-changes"
          ? "--untracked-files=no"
          : "--untracked-files=all",
      ],
      env: boundEnv,
      maxOutputBytes: 64 * 1024,
      appendTruncationMarker: true,
    });
    const statusHash = NodeCrypto.createHash("sha256").update(status.stdout);
    let complete = !status.stdoutTruncated;
    const rawRecords = status.stdout.split("\0");
    // Drop the trailing partial record when stdout was truncated mid-entry.
    const records = (status.stdoutTruncated ? rawRecords.slice(0, -1) : rawRecords).filter(Boolean);
    const uncommittedPaths: string[] = [];
    for (let i = 0; i < records.length; i++) {
      const record = records[i]!;
      const filePath = record.slice(3);
      if (record[0] === " " && nestedCheckouts.has(filePath)) continue;
      uncommittedPaths.push(filePath);
      if (/^[RC]|^.[RC]/.test(record)) i++;
    }
    if (uncommittedPaths.length > 0) {
      // Include staged index blob hashes so partial-staging edits (`MM`) change the fingerprint.
      const staged = yield* git
        .execute({
          operation: "StorageCleanup.stagedChanges",
          cwd,
          args: ["diff", "--cached", "--raw", "-z"],
          env: boundEnv,
          maxOutputBytes: 64 * 1024,
          appendTruncationMarker: true,
        })
        .pipe(Effect.orElseSucceed(() => ({ stdout: "", stdoutTruncated: true })));
      if (staged.stdoutTruncated) complete = false;
      statusHash.update("\0staged\0").update(staged.stdout);
    }
    const statusDigest = statusHash.digest("hex");
    const hidden = yield* hiddenTrackedChange(cwd);
    if (hidden !== null && !hidden.complete) complete = false;
    const hiddenPaths = hidden?.paths ?? [];
    const ignoredPaths: string[] = [];
    if (rules.worktreeKeepWhen === "any-local-files") {
      const ignored = yield* git.execute({
        operation: "StorageCleanup.ignoredFiles",
        cwd,
        args: [
          "ls-files",
          "--others",
          "--ignored",
          "--exclude-standard",
          "--directory",
          "--no-empty-directory",
          "-z",
        ],
        env: boundEnv,
        maxOutputBytes: 16 * 1024 * 1024,
        appendTruncationMarker: true,
      });
      if (ignored.stdoutTruncated) {
        complete = false;
      }
      const patterns = compileRegenerablePatterns(rules.regenerableIgnoredPaths);
      const seenIgnored = new Set<string>();
      const matchEntry = (entry: string) => (pathPrefix !== "" ? `${pathPrefix}/${entry}` : entry);
      const rawEntries = ignored.stdout.split("\0");
      // Drop the trailing partial record when stdout was truncated mid-entry.
      const entriesToParse = ignored.stdoutTruncated ? rawEntries.slice(0, -1) : rawEntries;
      for (const entry of entriesToParse) {
        if (entry === "") continue;
        const matchPath = matchEntry(entry);
        if (matchesCompiledRegenerablePath(matchPath, patterns)) continue;
        if (entry.endsWith("/") && mayContainRegenerableChild(matchPath, patterns)) {
          const pruned = yield* inspectIgnoredDirectoryPruned(cwd, entry, patterns, pathPrefix);
          if (!pruned.complete) complete = false;
          for (const item of pruned.paths) {
            if (!seenIgnored.has(item)) {
              seenIgnored.add(item);
              ignoredPaths.push(item);
            }
          }
          if (ignored.stdoutTruncated && ignoredPaths.length >= 25) break;
          continue;
        }
        if (!seenIgnored.has(entry)) {
          seenIgnored.add(entry);
          ignoredPaths.push(entry);
          if (ignored.stdoutTruncated && ignoredPaths.length >= 25) break;
        }
      }
    }
    if (uncommittedPaths.length === 0 && hidden === null && ignoredPaths.length === 0 && complete) {
      return null;
    }
    const ignoredReason = ignoredPaths.length > 0 ? formatIgnoredFilesReason(ignoredPaths) : null;
    const baseReason = status.stdoutTruncated
      ? "local changes exceed the inspection limit"
      : uncommittedPaths.length > 0
        ? `has uncommitted changes (${uncommittedPaths.length} ${uncommittedPaths.length === 1 ? "file" : "files"})`
        : hidden !== null
          ? hidden.reason
          : ignoredPaths.length > 0
            ? formatIgnoredFilesReason(ignoredPaths)
            : "ignored files exceed the inspection limit";
    const reason =
      (status.stdoutTruncated || uncommittedPaths.length > 0 || hidden !== null) &&
      ignoredReason !== null
        ? `${baseReason} and ${ignoredReason.replace(/^has /, "")}`
        : baseReason;
    return {
      reason,
      paths: [...uncommittedPaths, ...hiddenPaths, ...ignoredPaths],
      complete,
      statusDigest,
    };
  });

  // Git removes a worktree whose nested checkout's gitlink is gone only with force. Force only
  // then: status cannot see files inside any other gitlink directory.
  const nestedGitlinksOnly = Effect.fn("StorageCleanup.nestedGitlinksOnly")(function* (
    cwd: string,
    nestedCheckouts: ReadonlySet<string>,
  ) {
    if (nestedCheckouts.size === 0) return false;
    const index = yield* git.execute({
      operation: "StorageCleanup.nestedGitlinks",
      cwd,
      args: ["ls-files", "--stage", "-z"],
      maxOutputBytes: 16 * 1024 * 1024,
    });
    if (index.stdoutTruncated) return false;
    let nested = false;
    for (const entry of index.stdout.split("\0")) {
      if (!entry.startsWith("160000 ")) continue;
      const file = entry.slice(entry.indexOf("\t") + 1);
      if (nestedCheckouts.has(file)) nested = true;
      else if (yield* fs.exists(path.join(cwd, file))) return false;
    }
    return nested;
  });

  const submoduleRemoval = Effect.fn("StorageCleanup.submoduleRemoval")(
    function* (cwd: string, rules: WorktreeCleanupRules, nestedCheckouts?: ReadonlySet<string>) {
      const inspect = (args: string[], maxOutputBytes = 64 * 1024) =>
        git.execute({
          operation: "StorageCleanup.submodules",
          cwd,
          args,
          maxOutputBytes,
        });
      const admin = yield* inspect(["rev-parse", "--absolute-git-dir"]);
      if (admin.stdoutTruncated || admin.stderrTruncated)
        return { force: false, reason: "submodule inspection exceeded the limit" };
      const adminDir = admin.stdout.replace(/\n$/, "");
      const modules = path.join(adminDir, "modules");
      const stored = yield* fs.exists(modules);
      const hasGitmodules = yield* fs.exists(path.join(cwd, ".gitmodules"));
      let paths: string[] = [];
      const repoGitDirs = new Map<string, string>();
      if (stored || hasGitmodules) {
        const populated = yield* inspect([
          "submodule",
          "foreach",
          "--recursive",
          "--quiet",
          'printf "%s\\0" "$toplevel/$sm_path"',
        ]);
        if (populated.stdoutTruncated || populated.stderrTruncated)
          return { force: false, reason: "submodule inspection exceeded the limit" };
        paths = populated.stdout.split("\0").filter(Boolean);
        const pending = [modules];
        for (const submodule of paths) {
          const directory = yield* inspect(["-C", submodule, "rev-parse", "--absolute-git-dir"]);
          if (directory.stdoutTruncated || directory.stderrTruncated)
            return { force: false, reason: "submodule inspection exceeded the limit" };
          const subGitDir = directory.stdout.replace(/\n$/, "");
          repoGitDirs.set(submodule, subGitDir);
          pending.push(subGitDir);
        }
        const visited = new Set<string>();
        while (pending.length > 0) {
          const directory = pending.pop()!;
          if (!(yield* fs.exists(directory))) continue;
          const canonical = yield* fs.realPath(directory);
          if (visited.has(canonical)) continue;
          visited.add(canonical);
          if (visited.size > 10_000)
            return { force: false, reason: "submodule inspection exceeded the limit" };
          if ((yield* fs.stat(directory)).type !== "Directory")
            return { force: false, reason: "submodule repository could not be inspected" };
          if (yield* fs.exists(path.join(directory, "HEAD"))) {
            const unpushed = yield* inspect([
              "--git-dir",
              directory,
              "--work-tree",
              cwd,
              "rev-list",
              "--max-count=1",
              "HEAD",
              // Checkpoint refs hold workspace snapshots, not commits a user could lose.
              "--exclude=refs/t3/*",
              "--all",
              "--reflog",
              "--not",
              "--remotes",
            ]);
            if (unpushed.stdoutTruncated || unpushed.stderrTruncated)
              return { force: false, reason: "submodule inspection exceeded the limit" };
            if (unpushed.stdout.trim() !== "")
              return { force: false, reason: "submodule has commits not on a remote-tracking ref" };
            pending.push(path.join(directory, "modules"));
          } else {
            for (const name of yield* fs.readDirectory(directory))
              pending.push(path.join(directory, name));
          }
        }
      } else if (rules.worktreeKeepWhen === "tracked-changes") {
        return { force: false, reason: null };
      }
      // Check files after walking stored history to shorten the gap before forced removal.
      const rootForRel = yield* fs.realPath(cwd);
      const subPaths: string[] = [];
      let subComplete = true;
      let firstSubReason: string | null = null;
      const subDigest = NodeCrypto.createHash("sha256");
      for (const submodule of paths) {
        const relSub = path.relative(rootForRel, submodule).split(path.sep).join("/");
        const changes = yield* inspectLocalChanges(submodule, rules, undefined, relSub);
        if (changes !== null) {
          if (firstSubReason === null) firstSubReason = `submodule ${changes.reason}`;
          if (!changes.complete) subComplete = false;
          subDigest.update(`${relSub}\0${changes.statusDigest}\0`);
          for (const item of changes.paths) {
            subPaths.push(relSub ? `${relSub}/${item}` : item);
          }
        }
      }
      const force = stored || paths.length > 0;
      if (rules.worktreeKeepWhen !== "tracked-changes") {
        const root = rootForRel;
        repoGitDirs.set(root, adminDir);
        // Git status and foreach omit files inside uninitialized or deinitialized gitlink directories.
        const populatedPaths = new Set(paths.map(pathKey));
        const unchecked: Array<{
          subRoot: string;
          target: string;
          storedGitDir: string | null;
          gitlinkSha: string;
          insideNestedGitlink: boolean;
        }> = [];
        for (const repository of [root, ...paths]) {
          const index = yield* inspect(
            ["-C", repository, "ls-files", "--stage", "-z"],
            16 * 1024 * 1024,
          );
          if (index.stdoutTruncated || index.stderrTruncated)
            return { force: false, reason: "submodule inspection exceeded the limit" };
          const parentGitDir = repoGitDirs.get(repository) ?? null;
          const submoduleNamesByPath = new Map<string, string>();
          const gitmodulesFile = path.join(repository, ".gitmodules");
          if (parentGitDir !== null && (yield* fs.exists(gitmodulesFile))) {
            const parsed = yield* git
              .execute({
                operation: "StorageCleanup.submoduleNames",
                cwd: repository,
                args: [
                  "config",
                  "--file",
                  gitmodulesFile,
                  "--null",
                  "--get-regexp",
                  "^submodule\\..*\\.path$",
                ],
                allowNonZeroExit: true,
                maxOutputBytes: 1024 * 1024,
              })
              .pipe(
                Effect.orElseSucceed(() => ({ exitCode: 1, stdout: "", stdoutTruncated: false })),
              );
            if (parsed.exitCode === 0 && !parsed.stdoutTruncated) {
              for (const raw of parsed.stdout.split("\0")) {
                const nl = raw.indexOf("\n");
                if (nl === -1) continue;
                const key = raw.slice(0, nl);
                const val = raw.slice(nl + 1).replace(/\/+$/, "");
                if (key.startsWith("submodule.") && key.endsWith(".path") && val !== "") {
                  const subName = key.slice("submodule.".length, -".path".length);
                  submoduleNamesByPath.set(val, subName);
                }
              }
            }
          }
          for (const entry of index.stdout.split("\0")) {
            if (!entry.startsWith("160000 ")) continue;
            const tabIdx = entry.indexOf("\t");
            if (tabIdx === -1) continue;
            const gitlinkSha = entry.slice(7, entry.indexOf(" ", 7));
            const relEntry = entry.slice(tabIdx + 1);
            if (repository === root && nestedCheckouts?.has(relEntry)) continue;
            const submodule = path.resolve(repository, relEntry);
            if (!inside(root, submodule))
              return { force: false, reason: "submodules could not be inspected" };
            if (!populatedPaths.has(pathKey(submodule)) && (yield* fs.exists(submodule))) {
              const modulesBase = parentGitDir !== null ? path.join(parentGitDir, "modules") : null;
              const subName = submoduleNamesByPath.get(relEntry);
              const candidate =
                modulesBase !== null ? path.resolve(modulesBase, subName ?? relEntry) : null;
              const storedGitDir =
                modulesBase !== null &&
                candidate !== null &&
                inside(modulesBase, candidate) &&
                (yield* fs.exists(path.join(candidate, "HEAD")))
                  ? candidate
                  : null;
              unchecked.push({
                subRoot: submodule,
                target: submodule,
                storedGitDir,
                gitlinkSha,
                insideNestedGitlink: false,
              });
            }
          }
        }
        const compiledRegenerable =
          rules.worktreeKeepWhen === "any-local-files"
            ? compileRegenerablePatterns(rules.regenerableIgnoredPaths)
            : null;
        let inspected = unchecked.length;
        const deinitPaths: string[] = [];
        let foundDeinitFile = false;
        const limitExceeded = yield* Effect.scoped(
          Effect.gen(function* () {
            interface StoredSubmoduleIgnoreContext {
              readonly trackedFiles: ReadonlySet<string>;
              readonly trackedDirPrefixes: ReadonlySet<string>;
              readonly trackedFileInodes: ReadonlySet<string>;
              readonly trackedDirInodes: ReadonlySet<string>;
              readonly nestedGitlinks: ReadonlySet<string>;
              readonly nestedGitlinkInodes: ReadonlySet<string>;
              readonly workTree: string;
            }
            const ignoreContexts = new Map<string, StoredSubmoduleIgnoreContext | null>();
            const loadIgnoreContext = Effect.fnUntraced(function* (
              storedGitDir: string,
              gitlinkSha: string,
              subRoot: string,
            ) {
              const cacheKey = `${storedGitDir}\0${gitlinkSha}\0${subRoot}`;
              const cached = ignoreContexts.get(cacheKey);
              if (cached !== undefined) return cached;
              if (!/^[0-9a-f]{40,64}$/i.test(gitlinkSha)) {
                ignoreContexts.set(cacheKey, null);
                return null;
              }
              const tree = yield* git
                .execute({
                  operation: "StorageCleanup.submoduleHeadTree",
                  cwd: root,
                  args: ["--git-dir", storedGitDir, "ls-tree", "-r", "-z", gitlinkSha],
                  allowNonZeroExit: true,
                  maxOutputBytes: 16 * 1024 * 1024,
                })
                .pipe(
                  Effect.orElseSucceed(() => ({
                    exitCode: 1,
                    stdout: "",
                    stdoutTruncated: true,
                  })),
                );
              if (tree.exitCode !== 0 || tree.stdoutTruncated) {
                ignoreContexts.set(cacheKey, null);
                return null;
              }
              const trackedFiles = new Set<string>();
              const trackedDirPrefixes = new Set<string>();
              const trackedRawFiles: string[] = [];
              const trackedRawDirs = new Set<string>();
              const nestedGitlinks = new Set<string>();
              const nestedRawGitlinks: string[] = [];
              const gitignorePaths: string[] = [];
              for (const line of tree.stdout.split("\0")) {
                if (line === "") continue;
                const tab = line.indexOf("\t");
                if (tab === -1) {
                  ignoreContexts.set(cacheKey, null);
                  return null;
                }
                const mode = line.slice(0, line.indexOf(" "));
                const raw = line.slice(tab + 1);
                trackedRawFiles.push(raw);
                const normalizedRaw = raw.normalize("NFC").toLowerCase();
                trackedFiles.add(normalizedRaw);
                if (mode === "160000") {
                  nestedGitlinks.add(normalizedRaw);
                  nestedRawGitlinks.push(raw);
                }
                let slash = normalizedRaw.indexOf("/");
                while (slash !== -1) {
                  trackedDirPrefixes.add(normalizedRaw.slice(0, slash));
                  slash = normalizedRaw.indexOf("/", slash + 1);
                }
                let rawSlash = raw.indexOf("/");
                while (rawSlash !== -1) {
                  trackedRawDirs.add(raw.slice(0, rawSlash));
                  rawSlash = raw.indexOf("/", rawSlash + 1);
                }
                if (raw === ".gitignore" || raw.endsWith("/.gitignore")) {
                  // Never materialize a symlink .gitignore target as literal ignore rules.
                  if (mode !== "100644" && mode !== "100755") {
                    ignoreContexts.set(cacheKey, null);
                    return null;
                  }
                  gitignorePaths.push(raw);
                }
              }
              // Resolve on-disk inodes for tracked directories and files so filesystem-level
              // aliases (case-folding, APFS NFC/NFD, Greek Σ/ς, etc.) always match tracked paths.
              const trackedDirInodes = new Set<string>();
              const existingTrackedDirs = new Set<string>();
              const trackedFileInodes = new Set<string>();
              const nestedGitlinkInodes = new Set<string>();
              const inodeScanOk = yield* Effect.tryPromise({
                try: async () => {
                  for (const dir of trackedRawDirs) {
                    try {
                      const st = await NodeFSP.lstat(path.join(subRoot, dir));
                      existingTrackedDirs.add(dir);
                      trackedDirInodes.add(`${st.dev}:${st.ino}`);
                    } catch (error) {
                      const code = (error as NodeJS.ErrnoException).code;
                      if (code !== "ENOENT" && code !== "ENOTDIR") throw error;
                    }
                  }
                  for (const gitlink of nestedRawGitlinks) {
                    try {
                      const st = await NodeFSP.lstat(path.join(subRoot, gitlink));
                      nestedGitlinkInodes.add(`${st.dev}:${st.ino}`);
                    } catch (error) {
                      const code = (error as NodeJS.ErrnoException).code;
                      if (code !== "ENOENT" && code !== "ENOTDIR") throw error;
                    }
                  }
                  for (const file of trackedRawFiles) {
                    const lastSlash = file.lastIndexOf("/");
                    if (lastSlash !== -1 && !existingTrackedDirs.has(file.slice(0, lastSlash))) {
                      continue;
                    }
                    try {
                      const st = await NodeFSP.lstat(path.join(subRoot, file));
                      trackedFileInodes.add(`${st.dev}:${st.ino}`);
                    } catch (error) {
                      const code = (error as NodeJS.ErrnoException).code;
                      if (code !== "ENOENT" && code !== "ENOTDIR") throw error;
                    }
                  }
                  return true;
                },
                catch: () => false,
              }).pipe(Effect.orElseSucceed(() => false));
              if (!inodeScanOk) {
                ignoreContexts.set(cacheKey, null);
                return null;
              }
              // Materialize only the gitlink commit's regular .gitignore files in a temp worktree
              // so Git evaluates .gitignore > info/exclude > global excludes in exact native
              // precedence without touching the user's worktree.
              const tempWorkTree = yield* fs.makeTempDirectoryScoped({
                prefix: "cleanup-sm-ignore-",
              });
              for (const ignorePath of gitignorePaths) {
                const shown = yield* git
                  .execute({
                    operation: "StorageCleanup.submoduleHeadGitignore",
                    cwd: root,
                    args: ["--git-dir", storedGitDir, "show", `${gitlinkSha}:${ignorePath}`],
                    allowNonZeroExit: true,
                    maxOutputBytes: 256 * 1024,
                  })
                  .pipe(
                    Effect.orElseSucceed(() => ({
                      exitCode: 1,
                      stdout: "",
                      stdoutTruncated: true,
                    })),
                  );
                if (shown.exitCode !== 0 || shown.stdoutTruncated) {
                  ignoreContexts.set(cacheKey, null);
                  return null;
                }
                const dest = path.join(tempWorkTree, ignorePath);
                if (!inside(tempWorkTree, dest)) {
                  ignoreContexts.set(cacheKey, null);
                  return null;
                }
                yield* fs.makeDirectory(path.dirname(dest), { recursive: true });
                yield* fs.writeFileString(dest, shown.stdout);
              }
              const ctx: StoredSubmoduleIgnoreContext = {
                trackedFiles,
                trackedDirPrefixes,
                trackedFileInodes,
                trackedDirInodes,
                nestedGitlinks,
                nestedGitlinkInodes,
                workTree: tempWorkTree,
              };
              ignoreContexts.set(cacheKey, ctx);
              return ctx;
            });
            const isNestedGitlinkDir = Effect.fnUntraced(function* (
              storedGitDir: string | null,
              gitlinkSha: string,
              subRoot: string,
              target: string,
              relInSub: string,
            ) {
              if (storedGitDir === null || relInSub === "") return false;
              const ctx = yield* loadIgnoreContext(storedGitDir, gitlinkSha, subRoot);
              if (ctx === null) return true;
              const cleanRel = relInSub.replace(/\/+$/, "").normalize("NFC").toLowerCase();
              if (ctx.nestedGitlinks.has(cleanRel)) return true;
              const targetInode = yield* Effect.tryPromise({
                try: async () => {
                  const st = await NodeFSP.lstat(target);
                  return `${st.dev}:${st.ino}`;
                },
                catch: () => null,
              }).pipe(Effect.orElseSucceed(() => null));
              if (targetInode === null) return true;
              return ctx.nestedGitlinkInodes.has(targetInode);
            });
            const isIgnoredInStoredSubmodule = Effect.fnUntraced(function* (
              storedGitDir: string | null,
              gitlinkSha: string,
              subRoot: string,
              target: string,
              relInSub: string,
            ) {
              if (storedGitDir === null) return false;
              const ctx = yield* loadIgnoreContext(storedGitDir, gitlinkSha, subRoot);
              if (ctx === null) return false;
              const cleanRel = relInSub.replace(/\/+$/, "").normalize("NFC").toLowerCase();
              if (ctx.trackedFiles.has(cleanRel)) return false;
              if (relInSub.endsWith("/") && ctx.trackedDirPrefixes.has(cleanRel)) return false;
              const targetInode = yield* Effect.tryPromise({
                try: async () => {
                  const st = await NodeFSP.lstat(target);
                  return `${st.dev}:${st.ino}`;
                },
                catch: () => null,
              }).pipe(Effect.orElseSucceed(() => null));
              if (targetInode === null) return false;
              if (relInSub.endsWith("/")) {
                if (ctx.trackedDirInodes.has(targetInode)) return false;
              } else if (ctx.trackedFileInodes.has(targetInode)) {
                return false;
              }
              const check = yield* git
                .execute({
                  operation: "StorageCleanup.submoduleCheckIgnore",
                  cwd: ctx.workTree,
                  args: [
                    "--git-dir",
                    storedGitDir,
                    "--work-tree",
                    ctx.workTree,
                    "check-ignore",
                    "--no-index",
                    "--",
                    relInSub,
                  ],
                  allowNonZeroExit: true,
                })
                .pipe(Effect.orElseSucceed(() => ({ exitCode: 1 })));
              return check.exitCode === 0;
            });
            while (unchecked.length > 0) {
              if (inspected > 10_000) return true;
              const { subRoot, target, storedGitDir, gitlinkSha, insideNestedGitlink } =
                unchecked.pop()!;
              const relInSub = path.relative(subRoot, target).split(path.sep).join("/");
              const relFromRoot = path.relative(root, target).split(path.sep).join("/");
              const isDir =
                (yield* fs.realPath(target)) === path.resolve(target) &&
                (yield* fs.stat(target)).type === "Directory";
              if (!isDir) {
                if (
                  !insideNestedGitlink &&
                  compiledRegenerable !== null &&
                  relInSub !== "" &&
                  matchesCompiledRegenerablePath(relFromRoot, compiledRegenerable) &&
                  (yield* isIgnoredInStoredSubmodule(
                    storedGitDir,
                    gitlinkSha,
                    subRoot,
                    target,
                    relInSub,
                  ))
                ) {
                  continue;
                }
                foundDeinitFile = true;
                if (relFromRoot) deinitPaths.push(relFromRoot);
                continue;
              }
              const childInsideNestedGitlink =
                insideNestedGitlink ||
                (compiledRegenerable !== null &&
                  relInSub !== "" &&
                  (yield* isNestedGitlinkDir(storedGitDir, gitlinkSha, subRoot, target, relInSub)));
              if (relInSub !== "") {
                if (
                  compiledRegenerable !== null
                    ? !childInsideNestedGitlink &&
                      matchesCompiledRegenerablePath(`${relFromRoot}/`, compiledRegenerable) &&
                      (yield* isIgnoredInStoredSubmodule(
                        storedGitDir,
                        gitlinkSha,
                        subRoot,
                        target,
                        `${relInSub}/`,
                      ))
                    : path.basename(target) === "node_modules"
                ) {
                  continue;
                }
              }
              const names = yield* fs.readDirectory(target);
              inspected += names.length;
              for (const name of names)
                unchecked.push({
                  subRoot,
                  target: path.join(target, name),
                  storedGitDir,
                  gitlinkSha,
                  insideNestedGitlink: childInsideNestedGitlink,
                });
            }
            return false;
          }),
        );
        if (limitExceeded)
          return { force: false, reason: "submodule inspection exceeded the limit" };
        if (foundDeinitFile) {
          deinitPaths.sort();
          if (firstSubReason === null) {
            const shown = deinitPaths.slice(0, 3);
            const suffix =
              shown.length === 0
                ? ""
                : deinitPaths.length > shown.length
                  ? ` (${shown.join(", ")}, +${deinitPaths.length - shown.length} more)`
                  : ` (${shown.join(", ")})`;
            firstSubReason = `submodule has local files${suffix}`;
          }
          subDigest.update("deinitialized-submodule\0");
          for (const relFile of deinitPaths) subPaths.push(relFile);
        }
      }
      if (firstSubReason !== null) {
        return {
          force: false,
          reason: firstSubReason,
          unsaved: {
            paths: subPaths,
            complete: subComplete,
            statusDigest: subDigest.digest("hex"),
          },
        };
      }
      return { force, reason: null };
    },
    Effect.orElseSucceed(() => ({
      force: false,
      reason: "submodules could not be inspected",
      unsaved: undefined,
    })),
  );

  const mergeWithSubmoduleUnsaved = Effect.fnUntraced(function* (
    checkoutPath: string,
    rules: WorktreeCleanupRules,
    parent: {
      readonly reason: string;
      readonly paths: readonly string[];
      readonly complete: boolean;
      readonly statusDigest: string;
    },
    nestedCheckouts?: ReadonlySet<string>,
  ) {
    const submodules = yield* submoduleRemoval(checkoutPath, rules, nestedCheckouts);
    if (submodules.unsaved === undefined) return parent;
    const subPaths = submodules.unsaved.paths;
    const filteredParentPaths = parent.paths.filter((item) => {
      const prefix = `${item.replace(/\/+$/, "")}/`;
      return !subPaths.some((subItem) => subItem.startsWith(prefix));
    });
    const mergedPaths = Array.from(new Set([...filteredParentPaths, ...subPaths]));
    const mergedDigest = NodeCrypto.createHash("sha256")
      .update(parent.statusDigest)
      .update("\0")
      .update(submodules.unsaved.statusDigest)
      .digest("hex");
    const extraSubPaths = subPaths.filter((item) => !parent.paths.includes(item));
    const shownSub = extraSubPaths.slice(0, 3);
    const reason =
      shownSub.length > 0
        ? `${parent.reason} and submodule files (${shownSub.join(", ")}${extraSubPaths.length > shownSub.length ? `, +${extraSubPaths.length - shownSub.length} more` : ""})`
        : parent.reason;
    return {
      reason,
      paths: mergedPaths,
      complete: parent.complete && submodules.unsaved.complete,
      statusDigest: mergedDigest,
    };
  });

  const cleanupGit = Effect.fn("StorageCleanup.cleanupGit")(function* (
    cwd: string,
    args: string[],
    command: string,
  ) {
    const result = yield* git.execute({
      operation: "StorageCleanup.cleanupGit",
      cwd,
      args,
      allowNonZeroExit: true,
      timeoutMs: 300_000,
    });
    if (result.exitCode !== 0)
      return yield* new GitCommandError({
        operation: "StorageCleanup.cleanupGit",
        command,
        cwd,
        detail: result.stderr.trim().split(/\r?\n/)[0]?.slice(0, 1000) || "command failed",
      });
  });

  // Git deletes a checkout before its metadata under `<repository>/.git/worktrees`. When the
  // metadata then cannot be deleted, no checkout is left for a sweep to find and Git may no longer
  // list the worktree, so the leftover is written down here and retried until it is gone.
  const leftoversPath = path.join(config.stateDir, "storage-cleanup-leftovers.json");
  // Only a missing file is empty: an unreadable one may hold records a write would replace.
  const readLeftovers = fs.readFileString(leftoversPath).pipe(
    Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed("[]")),
    Effect.flatMap(decodeWorktreeLeftovers),
  );
  const writeLeftovers = (
    leftovers: ReadonlyArray<{
      readonly adminDir: string;
      readonly entry: StorageCleanupReportEntry;
    }>,
  ) =>
    leftovers.length === 0
      ? fs.remove(leftoversPath, { force: true })
      : writeFileStringAtomically({
          filePath: leftoversPath,
          contents: `${JSON.stringify(leftovers, null, 2)}\n`,
        });
  const worktreeAdminDir = Effect.fn("StorageCleanup.worktreeAdminDir")(function* (
    worktreePath: string,
  ) {
    const gitDir = yield* git.execute({
      operation: "StorageCleanup.worktreeAdminDir",
      cwd: worktreePath,
      args: ["rev-parse", "--absolute-git-dir"],
    });
    return gitDir.stdout.trim();
  });
  const noteLeftover = Effect.fn("StorageCleanup.noteLeftover")(
    function* (adminDir: string, entry: StorageCleanupReportEntry) {
      if (entry.path === null || path.basename(path.dirname(adminDir)) !== "worktrees") return;
      // A removal Git refused keeps its checkout, and the next sweep looks at it again.
      if (yield* fs.exists(entry.path).pipe(Effect.orElseSucceed(() => true))) return;
      if (!(yield* fs.exists(adminDir).pipe(Effect.orElseSucceed(() => true)))) return;
      const others = (yield* readLeftovers).filter((leftover) => leftover.adminDir !== adminDir);
      yield* writeLeftovers([...others, { adminDir, entry }]);
    },
    Effect.catch((error) =>
      Effect.logWarning("storage cleanup could not record leftover git metadata", { error }),
    ),
  );
  const removeLeftover = Effect.fn("StorageCleanup.removeLeftover")(function* (adminDir: string) {
    // Pruning by hand frees the name, and a worktree recreated since may have taken it.
    const gitFile = yield* fs.readFileString(path.join(adminDir, "gitdir")).pipe(
      Effect.map((gitdir) => path.resolve(adminDir, gitdir.trim())),
      Effect.option,
    );
    if (Option.isSome(gitFile) && (yield* fs.exists(gitFile.value))) {
      const current = yield* worktreeAdminDir(path.dirname(gitFile.value));
      if ((yield* fs.realPath(current)) === (yield* fs.realPath(adminDir))) return false;
    }
    yield* fs.remove(adminDir, { recursive: true });
    return true;
  });
  const retryLeftovers = Effect.fn("StorageCleanup.retryLeftovers")(function* (
    entries: StorageCleanupReportEntry[],
  ) {
    const leftovers = yield* readLeftovers;
    const remaining: Array<(typeof leftovers)[number]> = [];
    for (const leftover of leftovers) {
      const { adminDir, entry } = leftover;
      if (!(yield* fs.exists(adminDir).pipe(Effect.orElseSucceed(() => true)))) continue;
      const failure = yield* removeLeftover(adminDir).pipe(
        Effect.map((removed) => {
          if (removed)
            entries.push({
              ...entry,
              outcome: "removed",
              reason: "Deleted git metadata an earlier cleanup left behind",
            });
          return null;
        }),
        Effect.catch((error) => Effect.succeed(error)),
      );
      if (failure === null) continue;
      remaining.push(leftover);
      entries.push({
        ...entry,
        outcome: "failed",
        reason: `Git metadata at ${adminDir} could not be deleted: ${cleanupFailureReason(failure)}`,
      });
      yield* Effect.logWarning("storage cleanup failed for leftover git metadata", {
        threadId: entry.threadId,
        error: failure,
      });
    }
    if (remaining.length !== leftovers.length)
      yield* writeLeftovers(remaining).pipe(
        Effect.catch((error) =>
          Effect.logWarning("storage cleanup could not update leftover git metadata", { error }),
        ),
      );
  });

  const cleanWorktrees = Effect.fn("StorageCleanup.cleanWorktrees")(function* (
    serverSettings: ServerSettings,
    now: number,
    entries: StorageCleanupReportEntry[],
    trigger: StorageCleanupReport["trigger"],
  ) {
    if (!anyWorktreePolicy(serverSettings, worktreeCleanupEnabled))
      return { waiting: false, kept: [] };
    let waiting = false;
    const kept: string[] = [];
    const roots: Array<string> = [];
    // A git worktree's dev home is seeded from real data, so its threads and any
    // copied settings can point at the developer's real worktrees.
    const isWorktreeDevHome =
      (yield* resolveWorktreeT3Home(config.baseDir)) === path.resolve(config.baseDir);
    for (const directory of isWorktreeDevHome
      ? [config.worktreesDir]
      : managedWorktreesDirectories(
          serverSettings,
          config.worktreesDir,
          path,
          yield* HostProcess.HomeDirectory,
        )) {
      const root = yield* fs.exists(directory).pipe(
        Effect.flatMap((exists) => (exists ? fs.realPath(directory) : Effect.succeed(null))),
        Effect.orElseSucceed(() => null),
      );
      if (root !== null && !isFilesystemRoot(root, path)) roots.push(root);
    }
    const scratchRoot = yield* fs
      .realPath(scratchFolderRoot(config.baseDir, path))
      .pipe(Effect.orElseSucceed(() => null));
    // Nothing can bring a scratch folder's files back, so these hold whatever the retention says.
    const scratchKeepReason = Effect.fn("StorageCleanup.scratchKeepReason")(function* (
      folder: string,
      threadIds: ReadonlyArray<string>,
      rules: WorktreeCleanupRules,
    ) {
      const realParent = yield* fs.realPath(path.dirname(folder));
      if ((yield* fs.realPath(folder)) !== path.join(realParent, path.basename(folder)))
        return "folder is a symbolic link";
      // Every file here is untracked, and only "tracked-changes" lets cleanup delete those.
      if (rules.worktreeKeepWhen !== "tracked-changes") {
        const file = (yield* fs.readDirectory(folder)).find((name) => name !== "node_modules");
        if (file !== undefined) return `has local files (${file})`;
      }
      // Each run of a scheduled task works on what its earlier runs left in the folder.
      const scheduled = yield* sql<{ threadId: string }>`
        SELECT thread_id AS "threadId" FROM scheduled_tasks
        WHERE enabled = 1 AND thread_id IS NOT NULL
      `.pipe(NodeSqliteClient.readOnly);
      if (scheduled.some((task) => threadIds.includes(task.threadId)))
        return "thread has a scheduled task";
      return null;
    });
    const worktreePathReason = Effect.fn("StorageCleanup.worktreePathReason")(function* (
      worktreePath: string,
    ) {
      // Allow symlinked parents, never a symlinked worktree directory.
      const realPath = yield* fs.realPath(worktreePath);
      const realParent = yield* fs.realPath(path.dirname(worktreePath));
      if (realPath !== path.join(realParent, path.basename(worktreePath)))
        return "worktree is a symbolic link";
      if (!roots.some((root) => inside(root, realPath)))
        return "outside the managed worktree folder";
      const linked = yield* isLinkedWorktree(worktreePath).pipe(
        Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(false)),
      );
      if (!linked) return "not a linked worktree";
      return null;
    });
    // The project checkout passed the rule at `projectHead`; any other checkout's commits must
    // be on a remote or on its repository's own branch, or removing it loses them.
    const unshippedReason = Effect.fn("StorageCleanup.unshippedReason")(function* (
      taskFolder: TaskFolder,
      checkout: { readonly worktreePath: string; readonly repositoryPath: string },
      projectHead: string,
    ) {
      const checkoutHead = (yield* git.resolveCommit({
        cwd: checkout.worktreePath,
        revision: "HEAD",
      })).commitSha;
      if (checkout.worktreePath === taskFolder.projectPath)
        return checkoutHead === projectHead ? null : "commit changed since check";
      const pushed = yield* git.execute({
        operation: "StorageCleanup.checkoutPushed",
        cwd: checkout.worktreePath,
        args: [
          "for-each-ref",
          "--count=1",
          "--format=%(refname)",
          "--contains",
          checkoutHead,
          "refs/remotes",
        ],
      });
      if (pushed.stdout.trim() !== "") return null;
      const merged = yield* git.execute({
        operation: "StorageCleanup.checkoutMerged",
        cwd: checkout.repositoryPath,
        args: ["merge-base", "--is-ancestor", checkoutHead, "HEAD"],
        allowNonZeroExit: true,
      });
      return merged.exitCode === 0 ? null : "has commits that are not merged or pushed";
    });
    // The checks a single worktree passes before removal, for one checkout of a task folder.
    const inspectCheckout = Effect.fn("StorageCleanup.inspectCheckout")(
      function* (
        checkoutPath: string,
        phase: "teardown" | "remove",
        rules: WorktreeCleanupRules,
        settingsChanged: Effect.Effect<boolean, ServerSettingsError>,
        /** Under the merge and unchanged rules, why this checkout's commits would be lost. */
        unshippedReason: Effect.Effect<string | null, GitCommandError>,
        nestedCheckouts: ReadonlySet<string> = new Set(),
        mergedHead?: string,
      ) {
        const pathReason = yield* worktreePathReason(checkoutPath);
        if (pathReason !== null)
          return { keep: pathReason, force: false, bytes: null, unsaved: null };
        if (yield* branchChanged(checkoutPath, undefined, mergedHead))
          return { keep: "repository or branch changed", force: false, bytes: null, unsaved: null };
        const localChanges = yield* inspectLocalChanges(checkoutPath, rules, nestedCheckouts);
        if (localChanges !== null) {
          const merged = yield* mergeWithSubmoduleUnsaved(
            checkoutPath,
            rules,
            localChanges,
            nestedCheckouts,
          );
          return { keep: merged.reason, force: false, bytes: null, unsaved: merged };
        }
        const unshipped = yield* unshippedReason;
        if (unshipped !== null)
          return { keep: unshipped, force: false, bytes: null, unsaved: null };
        const { bytes, reason: measureReason } = yield* measureWorktreeBounded(
          checkoutPath,
          true,
          phase === "teardown" ? nestedCheckouts : undefined,
        );
        if (measureReason !== null)
          return { keep: measureReason, force: false, bytes, unsaved: null };
        // Measuring takes time, and what follows deletes ignored files under these rules.
        if (yield* settingsChanged)
          return { keep: "settings changed since check", force: false, bytes, unsaved: null };
        // Before anything is deleted: a submodule may be the reason this checkout stays whole.
        const submodules = yield* submoduleRemoval(checkoutPath, rules, nestedCheckouts);
        if (submodules.reason !== null)
          return {
            keep: submodules.reason,
            force: submodules.force,
            bytes,
            unsaved: submodules.unsaved ?? null,
          };
        const force =
          submodules.force || (yield* nestedGitlinksOnly(checkoutPath, nestedCheckouts));
        const finalLocalChanges =
          force || rules.worktreeKeepWhen === "any-local-files"
            ? yield* inspectLocalChanges(checkoutPath, rules, nestedCheckouts)
            : null;
        return {
          keep: finalLocalChanges?.reason ?? null,
          force,
          bytes,
          unsaved: finalLocalChanges,
        };
      },
      Effect.catch((error) =>
        Effect.succeed({
          keep: cleanupFailureReason(error),
          force: false,
          bytes: null,
          unsaved: null,
        }),
      ),
    );
    // Threads may store one checkout through different symlinked spellings; compare real paths.
    // Keys are only compared, never opened, so they take pathKey's Windows case folding.
    const canonicalPaths = new Map<string, string>();
    const canonical = Effect.fnUntraced(function* (target: string) {
      if (isWslSharePath(target)) return pathKey(target);
      const resolved = path.resolve(target);
      const cached = canonicalPaths.get(resolved);
      if (cached !== undefined) return cached;
      const realPath = yield* fs.realPath(resolved).pipe(Effect.orElseSucceed(() => resolved));
      const key = pathKey(realPath);
      canonicalPaths.set(resolved, key);
      return key;
    });
    const deletedRows = yield* sql<{ payload_json: string; workspaceRoot: string }>`
          SELECT t.payload_json, p.workspace_root AS "workspaceRoot"
          FROM orchestration_v2_projection_threads t
          JOIN projection_projects p ON p.project_id = t.project_id
          WHERE t.deleted_at IS NOT NULL
        `.pipe(NodeSqliteClient.readOnly);
    // A deleted thread without a branch owns only a scratch folder; any other path is not its own.
    const deletedThreads = yield* Effect.filter(
      yield* Effect.forEach(deletedRows, (row) =>
        decodeCleanupThread(row.payload_json).pipe(
          Effect.map((thread) => ({ ...thread, workspaceRoot: row.workspaceRoot })),
        ),
      ),
      (thread) =>
        thread.worktreePath === null
          ? Effect.succeed(false)
          : thread.branch !== null
            ? Effect.succeed(true)
            : canonical(thread.worktreePath).pipe(
                Effect.map(
                  (key) =>
                    scratchRoot !== null && pathKey(path.dirname(key)) === pathKey(scratchRoot),
                ),
              ),
    );
    const snapshot = yield* readThreads();
    const threadsById = new Map(snapshot.threads.map((thread) => [thread.id, thread]));
    // Failures are cached too, so one broken repository costs one fetch per sweep.
    const refreshedDefaultRefs = new Map<string, Map<string, Exit.Exit<void, GitCommandError>>>();
    const defaultBranches = new Map<string, string | null>();
    // A cwd in a deleted folder cannot be resolved, so stored spellings are compared too.
    const occupies = Effect.fnUntraced(function* (
      worktreePaths: ReadonlyArray<string>,
      target: string,
    ) {
      const targets = [path.resolve(target), yield* canonical(target)];
      return worktreePaths.some((worktree) =>
        targets.some((cwd) => pathKey(cwd) === pathKey(worktree) || inside(worktree, cwd)),
      );
    });
    const hasTerminal = Effect.fnUntraced(function* (worktreePaths: ReadonlyArray<string>) {
      for (const terminal of yield* terminals.listMetadata) {
        if (terminal.status !== "starting" && terminal.status !== "running") continue;
        if (
          (terminal.worktreePath !== null &&
            (yield* occupies(worktreePaths, terminal.worktreePath))) ||
          (yield* occupies(worktreePaths, terminal.cwd))
        )
          return true;
      }
      return false;
    });
    const liveThreads = snapshot.threads.filter((thread) => thread.worktreePath !== null);
    const liveKeys = yield* Effect.forEach(liveThreads, (thread) =>
      canonical(thread.worktreePath!),
    );
    const groups = Map.groupBy(liveThreads, (_thread, index) => liveKeys[index]!);
    const deletedKeys = yield* Effect.forEach(deletedThreads, (thread) =>
      canonical(thread.worktreePath!),
    );
    const deletedByPath = Map.groupBy(deletedThreads, (_thread, index) => deletedKeys[index]!);
    const candidates = [
      ...[...groups].map(
        ([worktreeKey, group]) =>
          // A deleted thread still owns the worktree its remaining subagents share,
          // but only deletion cleanup acts on it; otherwise the live rules apply.
          deletedByPath
            .get(worktreeKey)
            ?.find(
              (deleted) =>
                resolveWorktreeCleanup(serverSettings, deleted.projectId).worktreeOnDelete &&
                worktreeOwner([deleted, ...group]) === deleted,
            ) ??
          worktreeOwner(group) ??
          group[0]!,
      ),
      ...deletedThreads.filter((_thread, index) => !groups.has(deletedKeys[index]!)),
    ];
    const wakesPath = unsavedWakesFilePath(path, config.stateDir);
    const wakeState = yield* readUnsavedWakeState(fs, wakesPath);
    let wakeStateDirty = false;
    const clearWake = (key: string) => {
      if (key in wakeState) {
        delete wakeState[key];
        wakeStateDirty = true;
      }
    };
    const hasLiveRuns = Effect.fnUntraced(function* (threadId: ThreadId) {
      const rows = yield* sql<{ readonly present: number }>`
        SELECT 1 AS "present" FROM orchestration_v2_projection_runs
        WHERE thread_id = ${threadId}
          AND status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
        LIMIT 1
      `.pipe(
        NodeSqliteClient.readOnly,
        // Fail closed so a SQL error never causes a wake on a potentially running thread.
        Effect.orElseSucceed(() => [{ present: 1 }] as ReadonlyArray<{ readonly present: number }>),
      );
      return rows.length > 0;
    });
    const maybeWakeForUnsaved = Effect.fnUntraced(function* (input: {
      readonly worktreeKey: string;
      readonly worktreePath: string;
      readonly thread: Pick<OrchestrationV2ThreadShell, "id" | "archivedAt" | "projectId">;
      readonly deleted: boolean;
      readonly checkBlocked: Effect.Effect<string | null>;
      readonly targets: ReadonlyArray<FingerprintEntry>;
      readonly paths: ReadonlyArray<string>;
      readonly complete: boolean;
    }) {
      if (input.deleted || input.thread.archivedAt !== null) {
        clearWake(input.worktreeKey);
        return;
      }
      if (input.paths.length === 0) return;
      const verifyIdleForDispatch = Effect.gen(function* () {
        const blocked = yield* input.checkBlocked;
        if (blocked !== null) return null;
        const latest = yield* projections
          .getThreadShell(input.thread.id)
          .pipe(Effect.orElseSucceed(() => null));
        if (
          latest === null ||
          latest.archivedAt !== null ||
          latest.pendingRuntimeRequest !== null ||
          !storageCleanupThreadIdle(latest, now, serverSettings) ||
          (yield* hasLiveRuns(input.thread.id))
        ) {
          return null;
        }
        return latest;
      });
      const result = yield* handleUnsavedWorktreeWake({
        state: wakeState,
        worktreeKey: input.worktreeKey,
        worktreePath: input.worktreePath,
        threadId: input.thread.id,
        paths: input.paths,
        targets: input.targets,
        inspectionComplete: input.complete,
        regenerableIgnoredPaths: resolveWorktreeCleanup(serverSettings, input.thread.projectId)
          .regenerableIgnoredPaths,
        now: DateTime.makeUnsafe(now),
        verifyIdleForDispatch,
        engine,
        eventSink,
        ids,
      });
      if (result.dirty) wakeStateDirty = true;
    });

    for (const thread of candidates) {
      const settings = resolveWorktreeCleanup(serverSettings, thread.projectId);
      if (!worktreeCleanupEnabled(settings) || isWslSharePath(thread.worktreePath!)) continue;
      const worktreePath = path.resolve(thread.worktreePath!);
      const worktreeKey = yield* canonical(worktreePath);
      const worktreePaths = [worktreePath, worktreeKey];
      const group = groups.get(worktreeKey) ?? [];
      // No project threads have no branch; their folders sit directly in the scratch root.
      const scratch =
        thread.branch === null &&
        scratchRoot !== null &&
        pathKey(path.dirname(worktreeKey)) === pathKey(scratchRoot);
      const activityAt = Math.max(...group.map(storageCleanupActivityAt));
      const deleted = "workspaceRoot" in thread;
      const settlementChain = deleted
        ? []
        : worktreeSettlementChain(thread, threadsById, now, serverSettings);
      const settledThread = settlementChain.at(-1);
      const members = deleted ? [thread, ...group] : group;
      const project = deleted
        ? { workspaceRoot: thread.workspaceRoot }
        : snapshot.projects.find((entry) => entry.id === thread.projectId);
      const entry: StorageCleanupReportEntry = {
        kind: "worktree",
        outcome: "kept",
        reason: "",
        path: worktreePath,
        projectPath: project?.workspaceRoot ?? null,
        threadId: thread.id,
        threadTitle: thread.title,
        bytes: null,
        files: null,
      };
      const keep = (reason: string) => {
        if (deleted && settings.worktreeOnDelete) kept.push(worktreePath);
        entries.push({ ...entry, reason: sentence(reason) });
      };
      // Reasons a provider session stop or finished deletion work can clear.
      const waitForStop = (reason: string) => {
        if (deleted && settings.worktreeOnDelete) waiting = true;
        return reason;
      };
      yield* Effect.gen(function* () {
        const taskFolder = yield* taskFolders.find(worktreePath);
        // Terminals, sessions and project folders anywhere in a task folder protect all of it.
        const guardedPath = taskFolder?.root ?? worktreePath;
        const guardedPaths =
          taskFolder === null ? worktreePaths : [guardedPath, yield* canonical(guardedPath)];
        const exists = yield* fs.exists(guardedPath).pipe(
          // A stored path under a regular file cannot exist, but access() fails with ENOTDIR.
          Effect.catchIf(
            (error) =>
              error.cause instanceof Error &&
              "code" in error.cause &&
              error.cause.code === "ENOTDIR",
            () => Effect.succeed(false),
          ),
        );
        // Threads bound to another checkout or a subdirectory inside the removed folder share it.
        const threadsElsewhereInFolder = (keys: ReadonlyArray<string>) =>
          Effect.filter(keys, (key) =>
            key === worktreeKey ? Effect.succeed(false) : occupies(guardedPaths, key),
          ).pipe(Effect.map((nested) => nested.length));
        if (!exists) {
          clearWake(worktreeKey);
          return;
        }
        if (deleted && !settings.worktreeOnDelete) return keep("no rules apply");
        const elsewhere = yield* threadsElsewhereInFolder(liveKeys);
        if (elsewhere > 0 || (members.length > 1 && worktreeOwner(members) === undefined))
          return keep(`shared by ${members.length + elsewhere} threads`);
        if (project === undefined) return keep("project is unavailable");
        if (!group.every((member) => storageCleanupThreadIdle(member, now, serverSettings)))
          return keep(waitForStop("thread is running or has pending work"));
        if (thread.branch === null && !scratch) return keep("thread has no branch");
        if (group.some((member) => member.branch !== thread.branch))
          return keep("a subagent thread's branch differs from this worktree's branch");
        if (yield* hasTerminal(guardedPaths)) return keep(waitForStop("open terminal"));
        if (members.some((member) => pendingSettleScripts.has(member.id)))
          return keep(waitForStop("settle script is queued"));
        if (
          [...group, ...settlementChain.slice(1)].some(
            (member) =>
              member.settledAt !== null &&
              now - Math.max(DateTime.toEpochMillis(member.updatedAt), activityAt) <
                SETTLE_SCRIPT_GRACE_MS,
          )
        )
          return keep(waitForStop("settled moments ago"));
        const old =
          !deleted &&
          settings.worktreeAfterDays !== null &&
          activityAt < now - settings.worktreeAfterDays * DAY_MS;
        const settledFor =
          settledThread?.settledAt == null
            ? null
            : now - Math.max(DateTime.toEpochMillis(settledThread.settledAt), activityAt);
        const settledDays = settledFor === null ? null : Math.floor(settledFor / DAY_MS);
        const settled =
          settledFor !== null &&
          settings.worktreeSettledAfterDays !== null &&
          settledFor >= settings.worktreeSettledAfterDays * DAY_MS;
        // A worktree is unchanged before its first commit, so only finished threads qualify.
        const unchangedApplies =
          settings.worktreeUnchanged && (settledThread !== undefined || thread.archivedAt !== null);
        let eligible = deleted || old || settled;
        let removalReason = deleted
          ? "thread was deleted"
          : old
            ? `inactive for ${formatDays(Math.floor((now - activityAt) / DAY_MS))}`
            : `settled for ${formatDays(settledDays)}`;
        const notDueReason =
          !deleted && settings.worktreeAfterDays !== null
            ? `inactive for ${Math.floor((now - activityAt) / DAY_MS)} of ${formatDays(settings.worktreeAfterDays)}`
            : settings.worktreeSettledAfterDays !== null
              ? settledFor === null
                ? "not settled"
                : `settled for ${settledDays} of ${formatDays(settings.worktreeSettledAfterDays)}`
              : settings.worktreeOnMerge
                ? "not merged"
                : unchangedApplies
                  ? "has commits beyond the default branch"
                  : settings.worktreeUnchanged
                    ? "not settled"
                    : "no rules apply";
        // The merge and unchanged rules read Git, which a scratch folder does not have.
        if (scratch && !eligible)
          return keep(
            settings.worktreeAfterDays !== null || settings.worktreeSettledAfterDays !== null
              ? notDueReason
              : "no rules apply",
          );
        const continuingUnsavedWake =
          !deleted &&
          !scratch &&
          thread.archivedAt === null &&
          wakeState[worktreeKey]?.threadId === thread.id &&
          wakeState[worktreeKey]?.escalatedAtMs === null;
        // Only Git-based rules can make a not-yet-due worktree eligible, so skip Git otherwise.
        if (!eligible && !unchangedApplies && !settings.worktreeOnMerge && !continuingUnsavedWake)
          return keep(notDueReason);
        // Re-read this path's threads and sessions so new activity cancels removal; full per-worktree snapshots take seconds.
        const blockedSinceCheck = Effect.fnUntraced(function* () {
          const latestProjects = yield* projectStore.listShells();
          if (yield* containsProjectRoot(guardedPaths, [project, ...latestProjects]))
            return "contains a project checkout";
          const bindings = yield* projections.getThreadWorktreePaths({ includeArchived: true });
          const bindingKeys = yield* Effect.forEach(bindings, (binding) =>
            canonical(binding.worktreePath),
          );
          const latest = bindings.filter((_binding, index) => bindingKeys[index] === worktreeKey);
          const latestElsewhere = yield* threadsElsewhereInFolder(bindingKeys);
          if (latestElsewhere > 0) return `shared by ${members.length + latestElsewhere} threads`;
          if (yield* hasTerminal(guardedPaths)) return waitForStop("open terminal");
          if (latest.some((binding) => pendingSettleScripts.has(binding.threadId)))
            return waitForStop("settle script is queued");
          if (deleted) {
            if (
              !resolveWorktreeCleanup(yield* settingsService.getSettings, thread.projectId)
                .worktreeOnDelete
            )
              return "thread or cleanup settings changed since check";
            // Durable deletion cleanup must succeed or be explicitly cancelled before removing its checkout.
            const pendingCleanup = yield* sql<{ status: string }>`
              SELECT status FROM orchestration_v2_effect_outbox
              WHERE thread_id = ${thread.id} AND status NOT IN ('succeeded', 'cancelled')
            `.pipe(NodeSqliteClient.readOnly);
            // Failed effects never retry, so only running work can finish and free the path.
            if (pendingCleanup.some((row) => row.status !== "failed"))
              return waitForStop("thread deletion is still pending");
            if (pendingCleanup.length > 0) return "thread deletion is still pending";
          }
          const latestShells = yield* Effect.forEach(latest, (entry) =>
            projections.getThreadShell(entry.threadId),
          );
          const latestGroup = latestShells.filter((shell) => shell !== null);
          const latestKeys = yield* Effect.forEach(latestGroup, (shell) =>
            shell.worktreePath === null ? Effect.succeed(null) : canonical(shell.worktreePath),
          );
          const latestOwner = worktreeOwner(deleted ? [thread, ...latestGroup] : latestGroup);
          if (
            latestGroup.length !== group.length ||
            latestOwner?.id !== thread.id ||
            latestOwner?.branch !== thread.branch ||
            latestGroup.some((shell, index) => {
              const previous = group.find((member) => member.id === shell.id);
              return (
                previous === undefined ||
                shell.branch !== thread.branch ||
                !Equal.equals(shell.settledAt, previous.settledAt) ||
                (shell.settledAt !== null && !Equal.equals(shell.updatedAt, previous.updatedAt)) ||
                !storageCleanupThreadIdle(shell, now, serverSettings) ||
                latestKeys[index] !== worktreeKey ||
                storageCleanupActivityAt(shell) !== storageCleanupActivityAt(previous)
              );
            })
          )
            return waitForStop("thread activity or shared worktree changed since check");
          if (settlementChain.length > 1) {
            const ancestors = yield* Effect.forEach(settlementChain.slice(1), (ancestor) =>
              projections.getThreadShell(ancestor.id),
            );
            const latestSettlement = worktreeSettlementChain(
              latestGroup.find((shell) => shell.id === thread.id)!,
              new Map(
                [...latestGroup, ...ancestors.filter((ancestor) => ancestor !== null)].map(
                  (ancestor) => [ancestor.id, ancestor],
                ),
              ),
              now,
              serverSettings,
            ).at(-1);
            if (
              latestSettlement?.id !== settledThread?.id ||
              !Equal.equals(latestSettlement?.settledAt, settledThread?.settledAt) ||
              !Equal.equals(latestSettlement?.updatedAt, settledThread?.updatedAt)
            )
              return "parent settlement changed since check";
          }
          // Sessions can outlive their run and can be shared across app threads.
          const sessionRows = yield* sql<{ payload_json: string }>`
            SELECT payload_json FROM orchestration_v2_projection_provider_sessions
            WHERE status != 'stopped'
          `.pipe(NodeSqliteClient.readOnly);
          const sessions = yield* Effect.forEach(sessionRows, (row) =>
            decodeCleanupSession(row.payload_json),
          );
          // Ready persisted sessions may have released their runtime; only live sessions protect the path.
          for (const session of sessions) {
            if (
              (yield* occupies(guardedPaths, session.cwd)) &&
              (yield* providerSessions.isLive(session.id))
            )
              return waitForStop("provider session is still open");
          }
          return null;
        });
        const settingsChangedSinceCheck = Effect.gen(function* () {
          const currentSettings = yield* settingsService.getSettings;
          const current = resolveWorktreeCleanup(currentSettings, thread.projectId);
          return (
            currentSettings.autoResumeLimitedThreads !== serverSettings.autoResumeLimitedThreads ||
            currentSettings.snoozeLimitedThreads !== serverSettings.snoozeLimitedThreads ||
            Object.keys(settings).some(
              (key) =>
                !Equal.equals(
                  current[key as keyof typeof settings],
                  settings[key as keyof typeof settings],
                ),
            )
          );
        });
        if (scratch) {
          const threadIds = group.map((member) => member.id);
          const blocked =
            (yield* scratchKeepReason(worktreePath, threadIds, settings)) ??
            (yield* blockedSinceCheck());
          if (blocked !== null) return keep(blocked);
          const inspection = yield* measureWorktreeBounded(worktreePath, "plain-folder");
          if (inspection.reason !== null) return keep(inspection.reason);
          return yield* withWorkspaceLease(
            worktreePath,
            Effect.gen(function* () {
              // Walked again under the lease: a repository deleted with the folder is gone for good.
              const finalInspection = yield* measureWorktreeBounded(worktreePath, "plain-folder");
              if (finalInspection.reason !== null) return keep(finalInspection.reason);
              // The walk takes time, so the cheap checks run last, right before removal.
              const blockedWhileMeasuring =
                (yield* scratchKeepReason(worktreePath, threadIds, settings)) ??
                (yield* blockedSinceCheck());
              if (blockedWhileMeasuring !== null) return keep(blockedWhileMeasuring);
              if (yield* settingsChangedSinceCheck) return keep("settings changed since check");
              yield* fs.remove(worktreePath, { recursive: true });
              entries.push({
                ...entry,
                outcome: "removed",
                reason: sentence(removalReason),
                bytes: inspection.bytes,
              });
              // The stored path stays so the next turn recreates the folder, empty.
              yield* Effect.logInfo("storage cleanup removed scratch folder", {
                threadId: thread.id,
              });
            }),
          );
        }
        type RemovalReasonKind = "merged-pr" | "closed-pr" | "other";
        const effectiveRulesFor = (reasonKind: RemovalReasonKind): WorktreeCleanupRules =>
          reasonKind === "merged-pr" || settings.worktreeKeepWhen === "any-local-files"
            ? settings
            : { ...settings, worktreeKeepWhen: "any-local-files" };
        const listPopulatedSubmodules = Effect.fnUntraced(function* (cwd: string) {
          const admin = yield* git.execute({
            operation: "StorageCleanup.gateSubmodules.gitDir",
            cwd,
            args: ["rev-parse", "--absolute-git-dir"],
            maxOutputBytes: 64 * 1024,
          });
          if (admin.stdoutTruncated || admin.stderrTruncated) {
            return yield* new GitCommandError({
              operation: "StorageCleanup.gateSubmodules.gitDir",
              command: "git rev-parse --absolute-git-dir",
              cwd,
              detail: "submodule inspection exceeded the limit",
            });
          }
          const adminDir = admin.stdout.replace(/\n$/, "");
          const stored = yield* fs.exists(path.join(adminDir, "modules"));
          const hasGitmodules = yield* fs.exists(path.join(cwd, ".gitmodules"));
          if (!stored && !hasGitmodules) return [] as ReadonlyArray<string>;
          const populated = yield* git.execute({
            operation: "StorageCleanup.gateSubmodules.foreach",
            cwd,
            args: [
              "submodule",
              "foreach",
              "--recursive",
              "--quiet",
              'printf "%s\\0" "$toplevel/$sm_path"',
            ],
            maxOutputBytes: 64 * 1024,
          });
          if (populated.stdoutTruncated || populated.stderrTruncated) {
            return yield* new GitCommandError({
              operation: "StorageCleanup.gateSubmodules.foreach",
              command: "git submodule foreach --recursive",
              cwd,
              detail: "submodule inspection exceeded the limit",
            });
          }
          return populated.stdout.split("\0").filter(Boolean);
        });
        const pushedHeadReason = Effect.fnUntraced(function* (input: {
          readonly cwd: string;
          readonly repositoryPath?: string | undefined;
          readonly currentHeadSha: string;
          readonly pr: GitManager.GitBranchPullRequest | null;
          readonly provenShippedHeadSha?: string | null | undefined;
        }) {
          if (
            input.provenShippedHeadSha !== null &&
            input.provenShippedHeadSha !== undefined &&
            input.currentHeadSha === input.provenShippedHeadSha
          ) {
            return null;
          }
          const remotes = yield* git.execute({
            operation: "StorageCleanup.gateRemotes",
            cwd: input.cwd,
            args: ["remote"],
          });
          if (remotes.stdout.trim() !== "") {
            if (
              (input.pr?.state === "merged" || input.pr?.state === "closed") &&
              input.pr.headSha === input.currentHeadSha
            ) {
              return null;
            }
            const pushed = yield* git.execute({
              operation: "StorageCleanup.gateHeadPushed",
              cwd: input.cwd,
              args: [
                "for-each-ref",
                "--count=1",
                "--format=%(refname)",
                "--contains",
                input.currentHeadSha,
                "refs/remotes",
              ],
            });
            return pushed.stdout.trim() !== "" ? null : "has commits that are not merged or pushed";
          }
          const repoCwd = input.repositoryPath ?? (yield* worktreeRepository(input.cwd));
          const merged = yield* git.execute({
            operation: "StorageCleanup.gateHeadMergedLocal",
            cwd: repoCwd,
            args: ["merge-base", "--is-ancestor", input.currentHeadSha, "HEAD"],
            allowNonZeroExit: true,
          });
          return merged.exitCode === 0 ? null : "has commits that are not merged or pushed";
        });
        const worktreeLockReason = Effect.fnUntraced(function* (checkoutPath: string) {
          const adminDir = yield* worktreeAdminDir(checkoutPath);
          const lockFile = path.join(adminDir, "locked");
          return yield* fs.stat(lockFile).pipe(
            Effect.as("worktree is locked" as string | null),
            Effect.catch((error) =>
              error.reason._tag === "NotFound"
                ? Effect.succeed(null)
                : Effect.succeed("worktree lock could not be inspected"),
            ),
          );
        });
        const preCleanRemovalPreconditionReason = Effect.fnUntraced(function* (
          checkoutPath: string,
        ) {
          const locked = yield* worktreeLockReason(checkoutPath);
          if (locked !== null) return locked;
          const adminDir = yield* worktreeAdminDir(checkoutPath);
          const commonDir = path.resolve(
            checkoutPath,
            (yield* git.execute({
              operation: "StorageCleanup.preClean.commonDir",
              cwd: checkoutPath,
              args: ["rev-parse", "--git-common-dir"],
            })).stdout.replace(/\n$/, ""),
          );
          const realAdminParent = yield* fs.realPath(path.dirname(adminDir));
          const realWorktreesDir = yield* fs.realPath(path.join(commonDir, "worktrees"));
          if (realAdminParent !== realWorktreesDir) return "not a linked worktree";
          const gitdir = (yield* fs.readFileString(path.join(adminDir, "gitdir"))).trim();
          const backlink = path.resolve(adminDir, gitdir);
          if (
            path.basename(backlink) !== ".git" ||
            (yield* fs.realPath(path.dirname(backlink))) !== (yield* fs.realPath(checkoutPath))
          ) {
            return "not a linked worktree";
          }
          const hasModules = yield* fs.stat(path.join(adminDir, "modules")).pipe(
            Effect.as(true),
            Effect.catch((error) =>
              error.reason._tag === "NotFound" ? Effect.succeed(false) : Effect.succeed(true),
            ),
          );
          if (hasModules) return "working tree contains submodules";
          return null;
        });
        const collectLeasePaths = Effect.fnUntraced(function* (targets: ReadonlyArray<string>) {
          const resolved: string[] = [];
          for (const target of targets) {
            const abs = path.resolve(target);
            resolved.push(abs);
            const real = yield* fs.realPath(abs).pipe(Effect.orElseSucceed(() => abs));
            if (real !== abs) resolved.push(real);
            const submodules = yield* listPopulatedSubmodules(abs).pipe(
              Effect.orElseSucceed(() => [] as ReadonlyArray<string>),
            );
            for (const sub of submodules) {
              const absSub = path.resolve(sub);
              resolved.push(absSub);
              const realSub = yield* fs.realPath(absSub).pipe(Effect.orElseSucceed(() => absSub));
              if (realSub !== absSub) resolved.push(realSub);
            }
          }
          return [...new Set(resolved)].toSorted((left, right) =>
            left < right ? -1 : left > right ? 1 : 0,
          );
        });
        const withWorkspaceLeases = <A, E, R>(
          paths: ReadonlyArray<string>,
          effect: Effect.Effect<A, E, R>,
        ): Effect.Effect<A, E, R> =>
          paths.reduceRight<Effect.Effect<A, E, R>>(
            (inner, leasePath) => withWorkspaceLease(leasePath, inner),
            effect,
          );
        const verifyGateHeadsUnchanged = Effect.fnUntraced(function* (
          verifiedHeads: ReadonlyMap<
            string,
            { readonly branch: string | null; readonly headSha: string }
          >,
          verifiedSubmoduleHeads: ReadonlyArray<{
            readonly submodulePath: string;
            readonly branch: string | null;
            readonly headSha: string;
          }>,
        ) {
          for (const [checkoutPath, expected] of verifiedHeads) {
            const postBranch = yield* readSymbolicBranch(checkoutPath);
            const postHeadSha = (yield* git.resolveCommit({
              cwd: checkoutPath,
              revision: "HEAD",
            })).commitSha;
            if (postHeadSha !== expected.headSha || postBranch !== expected.branch) {
              return "commit changed since check";
            }
          }
          for (const sub of verifiedSubmoduleHeads) {
            const postBranch = yield* readSymbolicBranch(sub.submodulePath);
            const postHeadSha = (yield* git.resolveCommit({
              cwd: sub.submodulePath,
              revision: "HEAD",
            })).commitSha;
            if (postHeadSha !== sub.headSha || postBranch !== sub.branch) {
              return "commit changed since check";
            }
          }
          return null;
        });
        const emptyVerifiedHeads = new Map<
          string,
          { readonly branch: string | null; readonly headSha: string }
        >();
        const emptyVerifiedSubmoduleHeads: ReadonlyArray<{
          readonly submodulePath: string;
          readonly branch: string | null;
          readonly headSha: string;
        }> = [];
        // Single fail-closed final gate executed inside withWorkspaceLeases immediately before
        // every destructive operation (git clean, layout teardown, git worktree remove).
        const finalRemovalGate = Effect.fnUntraced(function* (input: {
          readonly targets: ReadonlyArray<{
            readonly worktreePath: string;
            readonly repositoryPath?: string | undefined;
            readonly expectedBranch: string | null;
            readonly expectedHeadSha: string | null;
            readonly provenShippedHeadSha?: string | null | undefined;
            readonly isPrimary: boolean;
            readonly checkLocalFiles?: boolean | undefined;
            readonly nestedCheckouts?: ReadonlySet<string> | undefined;
          }>;
          readonly reasonKind: RemovalReasonKind;
          readonly effectiveRules: WorktreeCleanupRules;
          readonly detachedPrimary: boolean;
          readonly skipLocalFilesScan?: boolean;
        }) {
          return yield* Effect.gen(function* () {
            const inspectedTargets: Array<{
              readonly target: (typeof input.targets)[number];
              readonly currentBranch: string | null;
              readonly currentHeadSha: string;
            }> = [];
            const inspectedSubmodules: Array<{
              readonly submodulePath: string;
              readonly currentBranch: string | null;
              readonly currentHeadSha: string;
            }> = [];
            const seenCheckoutKeys = new Set<string>();
            // (a) Re-read local state now: symbolic HEAD and HEAD SHA for checkouts and initialized submodules.
            for (const target of input.targets) {
              if (!(yield* fs.exists(target.worktreePath))) continue;
              const targetKey = yield* canonical(target.worktreePath);
              if (seenCheckoutKeys.has(targetKey)) continue;
              seenCheckoutKeys.add(targetKey);
              const currentBranch = yield* readSymbolicBranch(target.worktreePath);
              const currentHeadSha = (yield* git.resolveCommit({
                cwd: target.worktreePath,
                revision: "HEAD",
              })).commitSha;
              if (target.expectedHeadSha !== null && currentHeadSha !== target.expectedHeadSha) {
                return {
                  keep: "commit changed since check",
                  unsaved: null,
                  targetPath: target.worktreePath,
                  verifiedHeads: emptyVerifiedHeads,
                  verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                };
              }
              if (
                target.isPrimary &&
                !input.detachedPrimary &&
                (input.reasonKind === "closed-pr" || input.reasonKind === "merged-pr") &&
                target.expectedBranch !== null &&
                currentBranch !== target.expectedBranch
              ) {
                return {
                  keep: "repository or branch changed since check",
                  unsaved: null,
                  targetPath: target.worktreePath,
                  verifiedHeads: emptyVerifiedHeads,
                  verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                };
              }
              inspectedTargets.push({ target, currentBranch, currentHeadSha });
              const populatedSubmodules = yield* listPopulatedSubmodules(target.worktreePath);
              for (const submodulePath of populatedSubmodules) {
                if (!(yield* fs.exists(submodulePath))) continue;
                const subKey = yield* canonical(submodulePath);
                if (seenCheckoutKeys.has(subKey)) continue;
                seenCheckoutKeys.add(subKey);
                const subBranch = yield* readSymbolicBranch(submodulePath);
                const subHeadSha = (yield* git.resolveCommit({
                  cwd: submodulePath,
                  revision: "HEAD",
                })).commitSha;
                inspectedSubmodules.push({
                  submodulePath,
                  currentBranch: subBranch,
                  currentHeadSha: subHeadSha,
                });
              }
            }
            // (b) Multi-remote open-PR check + closed-PR verification (all provider lookups).
            let primaryPr: GitManager.GitBranchPullRequest | null = null;
            let primaryEntry: (typeof inspectedTargets)[number] | undefined;
            const prByTargetPath = new Map<string, GitManager.GitBranchPullRequest | null>();
            for (const item of inspectedTargets) {
              if (item.target.isPrimary) primaryEntry = item;
              const branchToCheck =
                item.currentBranch ??
                (item.target.isPrimary && input.detachedPrimary
                  ? null
                  : item.target.expectedBranch);
              let pr: GitManager.GitBranchPullRequest | null = null;
              if (branchToCheck !== null) {
                pr = yield* gitManager.branchPullRequest(
                  { cwd: item.target.worktreePath, branch: branchToCheck },
                  {
                    refresh: true,
                    retryFailure: trigger === "manual",
                    includeHeadRepository: true,
                    includeAllHeadRepositoryStates: true,
                    headSha: item.currentHeadSha,
                  },
                );
                if (pr?.state === "open") {
                  return {
                    keep: "pull request is still open",
                    unsaved: null,
                    targetPath: item.target.worktreePath,
                    verifiedHeads: emptyVerifiedHeads,
                    verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                  };
                }
              }
              prByTargetPath.set(item.target.worktreePath, pr);
              if (item.target.isPrimary) primaryPr = pr;
            }
            for (const sub of inspectedSubmodules) {
              if (sub.currentBranch === null) continue;
              const subPr = yield* gitManager.branchPullRequest(
                { cwd: sub.submodulePath, branch: sub.currentBranch },
                {
                  refresh: true,
                  retryFailure: trigger === "manual",
                  includeHeadRepository: true,
                  includeAllHeadRepositoryStates: true,
                  headSha: sub.currentHeadSha,
                },
              );
              if (subPr?.state === "open") {
                return {
                  keep: "pull request is still open",
                  unsaved: null,
                  targetPath: sub.submodulePath,
                  verifiedHeads: emptyVerifiedHeads,
                  verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                };
              }
            }
            if (input.reasonKind === "closed-pr") {
              const primaryBranch = primaryEntry?.currentBranch ?? null;
              if (primaryEntry === undefined || primaryBranch === null) {
                return {
                  keep: "repository or branch changed since check",
                  unsaved: null,
                  targetPath: worktreePath,
                  verifiedHeads: emptyVerifiedHeads,
                  verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                };
              }
              const checkedOut =
                primaryPr?.state === "closed" &&
                primaryPr.headRef !== primaryBranch &&
                (yield* gitManager.checkedOutPullRequest({
                  cwd: primaryEntry.target.worktreePath,
                  branch: primaryBranch,
                  url: primaryPr.url,
                }));
              if (
                !closedPullRequestEligible(primaryPr, {
                  branch: primaryBranch,
                  headSha: primaryEntry.currentHeadSha,
                  checkedOut,
                })
              ) {
                return {
                  keep: "pull request state changed since check",
                  unsaved: null,
                  targetPath: primaryEntry.target.worktreePath,
                  verifiedHeads: emptyVerifiedHeads,
                  verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                };
              }
            }
            // (c) Local files scan AFTER all provider lookups so files written during lookups are caught.
            if (input.skipLocalFilesScan !== true) {
              for (const { target } of inspectedTargets) {
                if (target.checkLocalFiles === false) continue;
                const localChanges = yield* inspectLocalChanges(
                  target.worktreePath,
                  input.effectiveRules,
                  target.nestedCheckouts,
                );
                if (localChanges !== null) {
                  const merged = yield* mergeWithSubmoduleUnsaved(
                    target.worktreePath,
                    input.effectiveRules,
                    localChanges,
                    target.nestedCheckouts,
                  );
                  return {
                    keep: merged.reason,
                    unsaved: merged,
                    targetPath: target.worktreePath,
                    verifiedHeads: emptyVerifiedHeads,
                    verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                  };
                }
                const submodules = yield* submoduleRemoval(
                  target.worktreePath,
                  input.effectiveRules,
                  target.nestedCheckouts,
                );
                if (submodules.reason !== null) {
                  return {
                    keep: submodules.reason,
                    unsaved: submodules.unsaved ?? null,
                    targetPath: target.worktreePath,
                    verifiedHeads: emptyVerifiedHeads,
                    verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                  };
                }
              }
            }
            // (d) Pushed-HEAD proof for every checkout (after local-file and submodule inspection).
            for (const item of inspectedTargets) {
              const unpushed = yield* pushedHeadReason({
                cwd: item.target.worktreePath,
                repositoryPath: item.target.repositoryPath,
                currentHeadSha: item.currentHeadSha,
                pr: prByTargetPath.get(item.target.worktreePath) ?? null,
                provenShippedHeadSha: item.target.provenShippedHeadSha,
              });
              if (unpushed !== null) {
                return {
                  keep: unpushed,
                  unsaved: null,
                  targetPath: item.target.worktreePath,
                  verifiedHeads: emptyVerifiedHeads,
                  verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                };
              }
            }
            // (e) Final HEAD re-read after all provider lookups and file scans.
            const verifiedHeads = new Map<
              string,
              { readonly branch: string | null; readonly headSha: string }
            >();
            for (const { target, currentBranch, currentHeadSha } of inspectedTargets) {
              const postBranch = yield* readSymbolicBranch(target.worktreePath);
              const postHeadSha = (yield* git.resolveCommit({
                cwd: target.worktreePath,
                revision: "HEAD",
              })).commitSha;
              if (postHeadSha !== currentHeadSha || postBranch !== currentBranch) {
                return {
                  keep: "commit changed since check",
                  unsaved: null,
                  targetPath: target.worktreePath,
                  verifiedHeads: emptyVerifiedHeads,
                  verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                };
              }
              verifiedHeads.set(target.worktreePath, {
                branch: currentBranch,
                headSha: currentHeadSha,
              });
            }
            const verifiedSubmoduleHeads: Array<{
              readonly submodulePath: string;
              readonly branch: string | null;
              readonly headSha: string;
            }> = [];
            for (const sub of inspectedSubmodules) {
              const postBranch = yield* readSymbolicBranch(sub.submodulePath);
              const postHeadSha = (yield* git.resolveCommit({
                cwd: sub.submodulePath,
                revision: "HEAD",
              })).commitSha;
              if (postHeadSha !== sub.currentHeadSha || postBranch !== sub.currentBranch) {
                return {
                  keep: "commit changed since check",
                  unsaved: null,
                  targetPath: sub.submodulePath,
                  verifiedHeads: emptyVerifiedHeads,
                  verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
                };
              }
              verifiedSubmoduleHeads.push({
                submodulePath: sub.submodulePath,
                branch: sub.currentBranch,
                headSha: sub.currentHeadSha,
              });
            }
            return {
              keep: null as string | null,
              unsaved: null,
              targetPath: worktreePath,
              verifiedHeads,
              verifiedSubmoduleHeads,
            };
          }).pipe(
            Effect.catch((error) =>
              Effect.succeed({
                keep: cleanupFailureReason(error),
                unsaved: null,
                targetPath: worktreePath,
                verifiedHeads: emptyVerifiedHeads,
                verifiedSubmoduleHeads: emptyVerifiedSubmoduleHeads,
              }),
            ),
          );
        });
        // `projectHead` is the project checkout's commit the merge or unchanged rule passed; null
        // when age, settling or deletion removes the folder whatever its commits. `mergedHead` is
        // set when that commit is on no branch and a merged pull request holds it.
        const removeTaskFolder = Effect.fnUntraced(function* (
          taskFolder: TaskFolder,
          projectHead: string | null,
          mergedHead?: string,
          reasonKind: RemovalReasonKind = "other",
          provenShippedHeadSha: string | null = null,
        ) {
          const effectiveRules = effectiveRulesFor(reasonKind);
          const blockedTaskFolder = yield* blockedSinceCheck();
          if (blockedTaskFolder !== null) return keep(blockedTaskFolder);
          const leasePaths = yield* collectLeasePaths([
            worktreePath,
            taskFolder.root,
            taskFolder.projectPath,
            ...taskFolder.repositories.map((repo) => repo.worktreePath),
          ]);
          const leasedSet = new Set(leasePaths);
          return yield* withWorkspaceLeases(
            leasePaths,
            Effect.gen(function* () {
              const blockedSinceLease = yield* blockedSinceCheck();
              if (blockedSinceLease !== null) return keep(blockedSinceLease);
              if (yield* settingsChangedSinceCheck) return keep("settings changed since check");
              const currentTaskFolder = yield* taskFolders.find(taskFolder.root);
              if (
                currentTaskFolder === null ||
                currentTaskFolder.root !== taskFolder.root ||
                currentTaskFolder.projectPath !== taskFolder.projectPath ||
                currentTaskFolder.projectIsWorktree !== taskFolder.projectIsWorktree
              ) {
                return keep("task folder changed since lease");
              }
              const currentLeasePaths = yield* collectLeasePaths([
                worktreePath,
                currentTaskFolder.root,
                currentTaskFolder.projectPath,
                ...currentTaskFolder.repositories.map((repo) => repo.worktreePath),
              ]);
              if (currentLeasePaths.some((leasePath) => !leasedSet.has(leasePath))) {
                return keep("task folder checkouts changed since lease");
              }
              const checkoutBytes = new Map<string, number | null>();
              const adminDirs = new Map<string, string>();
              const unsavedByCheckout = new Map<
                string,
                {
                  readonly paths: ReadonlyArray<string>;
                  readonly complete: boolean;
                  readonly statusDigest: string;
                }
              >();
              const projectCheckoutEntry =
                currentTaskFolder.projectIsWorktree &&
                !currentTaskFolder.repositories.some(
                  (repo) => repo.worktreePath === currentTaskFolder.projectPath,
                )
                  ? {
                      worktreePath: currentTaskFolder.projectPath,
                      repositoryPath: currentTaskFolder.projectRoot,
                    }
                  : null;
              const taskFolderCheckouts: ReadonlyArray<{
                readonly worktreePath: string;
                readonly repositoryPath: string;
              }> = [
                ...currentTaskFolder.repositories,
                ...(projectCheckoutEntry !== null ? [projectCheckoutEntry] : []),
              ];
              const primaryCheckoutEntry = currentTaskFolder.projectIsWorktree
                ? (taskFolderCheckouts.find(
                    (checkout) => checkout.worktreePath === currentTaskFolder.projectPath,
                  ) ?? null)
                : null;
              const nestedCheckoutsFor = (checkoutPath: string) =>
                new Set(
                  taskFolderCheckouts
                    .filter((nested) => inside(checkoutPath, nested.worktreePath))
                    .map((nested) =>
                      path.relative(checkoutPath, nested.worktreePath).split(path.sep).join("/"),
                    ),
                );
              const targetForCheckout = (
                checkout: { readonly worktreePath: string; readonly repositoryPath: string },
                checkLocalFiles: boolean,
              ) => {
                const isPrimary =
                  currentTaskFolder.projectIsWorktree &&
                  checkout.worktreePath === currentTaskFolder.projectPath;
                return {
                  worktreePath: checkout.worktreePath,
                  repositoryPath: checkout.repositoryPath,
                  expectedBranch: isPrimary ? thread.branch : null,
                  expectedHeadSha: isPrimary ? projectHead : null,
                  provenShippedHeadSha: isPrimary ? provenShippedHeadSha : null,
                  isPrimary,
                  checkLocalFiles,
                  nestedCheckouts: nestedCheckoutsFor(checkout.worktreePath),
                };
              };
              // Each checkout passes the checks a single worktree does, or it stays.
              const result = yield* taskFolders.remove({
                root: currentTaskFolder.root,
                force: false,
                forget: deleted,
                projectCommands: TaskFolders.projectCommandsForLink(thread.linkOrigin),
                inspect: (checkout, phase) => {
                  const resolvedCheckoutPath = path.resolve(checkout.worktreePath);
                  if (!leasedSet.has(resolvedCheckoutPath)) {
                    return Effect.succeed({
                      keep: "task folder checkouts changed since lease",
                      force: false,
                      bytes: null,
                      unsaved: null,
                    });
                  }
                  const nestedCheckouts = nestedCheckoutsFor(checkout.worktreePath);
                  return worktreeAdminDir(checkout.worktreePath).pipe(
                    Effect.map((adminDir) => adminDirs.set(checkout.worktreePath, adminDir)),
                    Effect.ignore,
                    Effect.andThen(
                      inspectCheckout(
                        checkout.worktreePath,
                        phase,
                        effectiveRules,
                        settingsChangedSinceCheck,
                        projectHead === null
                          ? Effect.succeed(null)
                          : unshippedReason(currentTaskFolder, checkout, projectHead),
                        // Removed before the checkout holding them, which then sees their gitlinks gone.
                        nestedCheckouts,
                        checkout.worktreePath === currentTaskFolder.projectPath
                          ? mergedHead
                          : undefined,
                      ),
                    ),
                    Effect.flatMap((inspected) =>
                      Effect.gen(function* () {
                        let verifiedHeads: ReadonlyMap<
                          string,
                          { readonly branch: string | null; readonly headSha: string }
                        > = emptyVerifiedHeads;
                        let verifiedSubmoduleHeads: ReadonlyArray<{
                          readonly submodulePath: string;
                          readonly branch: string | null;
                          readonly headSha: string;
                        }> = emptyVerifiedSubmoduleHeads;
                        if (inspected.keep === null) {
                          // Never cache across checkouts or phases: evaluate immediately before
                          // teardown (all checkouts) or before this checkout's git clean/remove.
                          const gateTargets =
                            phase === "teardown"
                              ? taskFolderCheckouts.map((entry) => targetForCheckout(entry, true))
                              : [
                                  targetForCheckout(checkout, true),
                                  ...(primaryCheckoutEntry !== null &&
                                  primaryCheckoutEntry.worktreePath !== checkout.worktreePath
                                    ? [targetForCheckout(primaryCheckoutEntry, false)]
                                    : []),
                                ];
                          const gate = yield* finalRemovalGate({
                            targets: gateTargets,
                            reasonKind,
                            effectiveRules,
                            detachedPrimary: mergedHead !== undefined,
                          });
                          if (gate.keep !== null) {
                            if (gate.unsaved !== null) {
                              unsavedByCheckout.set(gate.targetPath, gate.unsaved);
                            }
                            return { ...inspected, keep: gate.keep };
                          }
                          verifiedHeads = gate.verifiedHeads;
                          verifiedSubmoduleHeads = gate.verifiedSubmoduleHeads;
                          if (phase === "teardown") {
                            for (const entry of taskFolderCheckouts) {
                              const lockReason = yield* Effect.gen(function* () {
                                if (!(yield* fs.exists(entry.worktreePath))) return null;
                                return yield* worktreeLockReason(entry.worktreePath);
                              }).pipe(
                                Effect.catch((error) =>
                                  Effect.succeed(cleanupFailureReason(error)),
                                ),
                              );
                              if (lockReason !== null) {
                                return { ...inspected, keep: lockReason };
                              }
                            }
                          }
                          if (
                            phase === "remove" &&
                            effectiveRules.worktreeKeepWhen === "tracked-changes" &&
                            !inspected.force
                          ) {
                            const precondition = yield* preCleanRemovalPreconditionReason(
                              checkout.worktreePath,
                            ).pipe(
                              Effect.catch((error) => Effect.succeed(cleanupFailureReason(error))),
                            );
                            if (precondition !== null) {
                              return { ...inspected, keep: precondition };
                            }
                            const cleanResult = yield* cleanupGit(
                              checkout.worktreePath,
                              [
                                `--git-dir=${path.join(checkout.worktreePath, ".git")}`,
                                `--work-tree=${checkout.worktreePath}`,
                                "clean",
                                "-ffdx",
                              ],
                              "git clean",
                            ).pipe(
                              Effect.as(null as string | null),
                              Effect.catch((error) => Effect.succeed(cleanupFailureReason(error))),
                            );
                            if (cleanResult !== null) {
                              return { ...inspected, keep: cleanResult };
                            }
                          }
                        }
                        return {
                          ...inspected,
                          ...(phase === "remove" && inspected.keep === null
                            ? {
                                beforeDelete: Effect.gen(function* () {
                                  if (effectiveRules.worktreeKeepWhen === "any-local-files") {
                                    const lateChanges = yield* inspectLocalChanges(
                                      checkout.worktreePath,
                                      effectiveRules,
                                      nestedCheckouts,
                                    );
                                    if (lateChanges !== null) {
                                      const merged = yield* mergeWithSubmoduleUnsaved(
                                        checkout.worktreePath,
                                        effectiveRules,
                                        lateChanges,
                                        nestedCheckouts,
                                      );
                                      unsavedByCheckout.set(checkout.worktreePath, merged);
                                      return yield* new GitCommandError({
                                        operation: "StorageCleanup.beforeDelete",
                                        command: "git status",
                                        cwd: checkout.worktreePath,
                                        detail: merged.reason,
                                      });
                                    }
                                    const lateSubmodules = yield* submoduleRemoval(
                                      checkout.worktreePath,
                                      effectiveRules,
                                      nestedCheckouts,
                                    );
                                    if (lateSubmodules.reason !== null) {
                                      if (lateSubmodules.unsaved !== undefined) {
                                        unsavedByCheckout.set(
                                          checkout.worktreePath,
                                          lateSubmodules.unsaved,
                                        );
                                      }
                                      return yield* new GitCommandError({
                                        operation: "StorageCleanup.beforeDelete",
                                        command: "git status",
                                        cwd: checkout.worktreePath,
                                        detail: lateSubmodules.reason,
                                      });
                                    }
                                  }
                                  const headChanged = yield* verifyGateHeadsUnchanged(
                                    verifiedHeads,
                                    verifiedSubmoduleHeads,
                                  );
                                  if (headChanged !== null) {
                                    return yield* new GitCommandError({
                                      operation: "StorageCleanup.beforeDelete",
                                      command: "git rev-parse",
                                      cwd: checkout.worktreePath,
                                      detail: headChanged,
                                    });
                                  }
                                }).pipe(
                                  Effect.mapError((error) =>
                                    isGitCommandError(error)
                                      ? error
                                      : new GitCommandError({
                                          operation: "StorageCleanup.beforeDelete",
                                          command: "git status",
                                          cwd: checkout.worktreePath,
                                          detail: cleanupFailureReason(error),
                                        }),
                                  ),
                                  Effect.provideService(FileSystem.FileSystem, fs),
                                  Effect.provideService(Path.Path, path),
                                ),
                              }
                            : {}),
                        };
                      }),
                    ),
                    Effect.tap(({ bytes, unsaved }) =>
                      Effect.sync(() => {
                        checkoutBytes.set(checkout.worktreePath, bytes);
                        if (unsaved !== null) {
                          unsavedByCheckout.set(checkout.worktreePath, unsaved);
                        } else {
                          unsavedByCheckout.delete(checkout.worktreePath);
                        }
                      }),
                    ),
                    Effect.provideService(FileSystem.FileSystem, fs),
                    Effect.provideService(Path.Path, path),
                  );
                },
              });
              for (const removedPath of result.removed)
                entries.push({
                  ...entry,
                  path: removedPath,
                  outcome: "removed",
                  reason: sentence(removalReason),
                  bytes: checkoutBytes.get(removedPath) ?? null,
                });
              for (const keptCheckout of result.kept) {
                entries.push({
                  ...entry,
                  path: keptCheckout.path,
                  reason: sentence(keptCheckout.reason),
                });
                const adminDir = adminDirs.get(keptCheckout.path);
                if (adminDir !== undefined)
                  yield* noteLeftover(adminDir, { ...entry, path: keptCheckout.path });
              }
              if (result.kept.length === 0) {
                clearWake(worktreeKey);
              } else if (unsavedByCheckout.size > 0) {
                const totalCheckouts =
                  taskFolder.repositories.length +
                  (taskFolder.projectIsWorktree &&
                  !taskFolder.repositories.some(
                    (repo) => repo.worktreePath === taskFolder.projectPath,
                  )
                    ? 1
                    : 0);
                const multiple = totalCheckouts > 1;
                const targets: FingerprintEntry[] = [];
                const aggregatedPaths: string[] = [];
                let allComplete = true;
                for (const [checkoutPath, unsaved] of unsavedByCheckout) {
                  if (!unsaved.complete) allComplete = false;
                  targets.push({
                    worktreePath: checkoutPath,
                    paths: unsaved.paths,
                    statusDigest: unsaved.statusDigest,
                  });
                  const relCheckout = multiple
                    ? path.relative(taskFolder.root, checkoutPath).split(path.sep).join("/")
                    : "";
                  for (const item of unsaved.paths) {
                    aggregatedPaths.push(relCheckout ? `${relCheckout}/${item}` : item);
                  }
                }
                yield* maybeWakeForUnsaved({
                  worktreeKey,
                  worktreePath,
                  thread,
                  deleted,
                  checkBlocked: blockedSinceCheck().pipe(Effect.orElseSucceed(() => "blocked")),
                  targets,
                  paths: aggregatedPaths,
                  complete: allComplete,
                });
              }
              if (result.kept.length > 0 && deleted && settings.worktreeOnDelete)
                kept.push(worktreePath);
              yield* gitManager.invalidateStatus(project.workspaceRoot);
              yield* Effect.logInfo("storage cleanup removed task folder", {
                threadId: thread.id,
                removed: result.removed.length,
                kept: result.kept.length,
              });
            }),
          );
        });
        const continueUnsavedWakeIfActive = Effect.gen(function* () {
          if (!continuingUnsavedWake) return;
          if (taskFolder !== null) {
            const checkouts = [
              ...taskFolder.repositories,
              ...(taskFolder.projectIsWorktree &&
              !taskFolder.repositories.some((repo) => repo.worktreePath === taskFolder.projectPath)
                ? [{ worktreePath: taskFolder.projectPath, repositoryPath: taskFolder.projectRoot }]
                : []),
            ];
            const multiple = checkouts.length > 1;
            const targets: FingerprintEntry[] = [];
            const aggregatedPaths: string[] = [];
            let allComplete = true;
            for (const checkout of checkouts) {
              if (!(yield* fs.exists(checkout.worktreePath))) continue;
              const nestedCheckouts = new Set(
                checkouts
                  .filter((nested) => inside(checkout.worktreePath, nested.worktreePath))
                  .map((nested) =>
                    path
                      .relative(checkout.worktreePath, nested.worktreePath)
                      .split(path.sep)
                      .join("/"),
                  ),
              );
              const changes = yield* inspectLocalChanges(
                checkout.worktreePath,
                settings,
                nestedCheckouts,
              );
              const unsaved =
                changes !== null
                  ? yield* mergeWithSubmoduleUnsaved(
                      checkout.worktreePath,
                      settings,
                      changes,
                      nestedCheckouts,
                    )
                  : (yield* submoduleRemoval(checkout.worktreePath, settings, nestedCheckouts))
                      .unsaved;
              if (unsaved === undefined) continue;
              if (!unsaved.complete) allComplete = false;
              targets.push({
                worktreePath: checkout.worktreePath,
                paths: unsaved.paths,
                statusDigest: unsaved.statusDigest,
              });
              const relCheckout = multiple
                ? path.relative(taskFolder.root, checkout.worktreePath).split(path.sep).join("/")
                : "";
              for (const item of unsaved.paths) {
                aggregatedPaths.push(relCheckout ? `${relCheckout}/${item}` : item);
              }
            }
            if (targets.length === 0) {
              clearWake(worktreeKey);
            } else {
              yield* maybeWakeForUnsaved({
                worktreeKey,
                worktreePath,
                thread,
                deleted,
                checkBlocked: blockedSinceCheck().pipe(Effect.orElseSucceed(() => "blocked")),
                targets,
                paths: aggregatedPaths,
                complete: allComplete,
              });
            }
            return;
          }
          const changes = yield* inspectLocalChanges(worktreePath, settings);
          const unsaved =
            changes !== null
              ? yield* mergeWithSubmoduleUnsaved(worktreePath, settings, changes)
              : (yield* submoduleRemoval(worktreePath, settings)).unsaved;
          if (unsaved === undefined) {
            clearWake(worktreeKey);
          } else {
            yield* maybeWakeForUnsaved({
              worktreeKey,
              worktreePath,
              thread,
              deleted,
              checkBlocked: blockedSinceCheck().pipe(Effect.orElseSucceed(() => "blocked")),
              targets: [{ worktreePath, paths: unsaved.paths, statusDigest: unsaved.statusDigest }],
              paths: unsaved.paths,
              complete: unsaved.complete,
            });
          }
        });
        if (taskFolder !== null && eligible)
          return yield* removeTaskFolder(taskFolder, null, undefined, "other");
        // The merge and unchanged rules read the thread's branch in the project checkout.
        if (taskFolder !== null && !taskFolder.projectIsWorktree) {
          yield* continueUnsavedWakeIfActive;
          return keep(notDueReason);
        }
        // Only the task folder's root was checked above; its checkout may already be gone.
        if (taskFolder !== null && !(yield* fs.exists(worktreePath))) return;
        const pathReason = yield* worktreePathReason(worktreePath);
        if (pathReason !== null) return keep(pathReason);
        if (yield* containsProjectRoot(worktreePaths, [project, ...snapshot.projects]))
          return keep("contains a project checkout");
        const changed = yield* branchChanged(worktreePath, thread.branch);
        // Only the merge rule can show that a detached commit on no branch survives removal.
        const detached = changed === "detached" && !eligible && settings.worktreeOnMerge;
        const keepChanged = Effect.gen(function* () {
          // A deleted owner cannot follow, so its remaining subagents stay on its branch.
          if (!deleted) yield* followBranch(worktreePath);
          return keep("repository or branch changed");
        });
        if (changed !== false && !detached) return yield* keepChanged;
        const keepNotDue = (reason: string) =>
          detached
            ? keepChanged
            : continueUnsavedWakeIfActive.pipe(Effect.andThen(Effect.sync(() => keep(reason))));
        const head = yield* git.resolveCommit({ cwd: worktreePath, revision: "HEAD" });
        let reasonKind: RemovalReasonKind = "other";
        let provenShippedHeadSha: string | null = null;
        if (!eligible && (unchangedApplies || settings.worktreeOnMerge)) {
          const repositoryCwd = path.resolve(project.workspaceRoot);
          const remotes = yield* git.execute({
            operation: "StorageCleanup.listRemotes",
            cwd: repositoryCwd,
            args: ["remote"],
          });
          const remote =
            remotes.stdout.trim() === ""
              ? null
              : yield* git.resolvePrimaryRemoteName(repositoryCwd);
          let branch: string | null | undefined;
          let defaultRef: string;
          if (remote === null) {
            if (!unchangedApplies)
              return yield* keepNotDue(
                settings.worktreeUnchanged
                  ? notDueReason
                  : "no remote is configured for merged-worktree cleanup",
              );
            const projectHead = yield* git.execute({
              operation: "StorageCleanup.resolveProjectBranch",
              cwd: repositoryCwd,
              args: ["symbolic-ref", "--quiet", "HEAD"],
              allowNonZeroExit: true,
            });
            if (projectHead.exitCode !== 0)
              return yield* keepNotDue("project branch is unavailable");
            defaultRef = trimAsciiWhitespace(projectHead.stdout);
            branch = defaultRef.slice("refs/heads/".length);
          } else {
            const defaultBranchKey = `${repositoryCwd}\0${remote}`;
            branch = defaultBranches.get(defaultBranchKey);
            if (branch === undefined) {
              branch = yield* git.resolveDefaultBranchName(repositoryCwd, remote);
              // Without a local HEAD ref, only the remote can identify its default;
              // a conventional name may be a feature branch.
              if (branch === null) {
                branch = yield* git
                  .execute({
                    operation: "StorageCleanup.resolveDefaultBranch",
                    cwd: repositoryCwd,
                    args: ["ls-remote", "--symref", "--", remote, "HEAD"],
                    timeoutMs: 20_000,
                  })
                  .pipe(
                    Effect.map(
                      (result) =>
                        /^ref: refs\/heads\/(.+)\tHEAD\r?$/m.exec(result.stdout)?.[1] ?? null,
                    ),
                    Effect.orElseSucceed(() => null),
                  );
              }
              defaultBranches.set(defaultBranchKey, branch);
            }
            if (branch === null) return yield* keepNotDue("default branch is unavailable");
            defaultRef = `refs/remotes/${remote}/${branch}`;
            const refreshed =
              refreshedDefaultRefs.get(repositoryCwd) ??
              new Map<string, Exit.Exit<void, GitCommandError>>();
            let refresh = refreshed.get(defaultRef);
            if (refresh === undefined) {
              refresh = yield* Effect.exit(
                git.fetchRemoteTrackingBranch({
                  cwd: repositoryCwd,
                  remoteName: remote,
                  remoteBranch: branch,
                }),
              );
              refreshed.set(defaultRef, refresh);
              refreshedDefaultRefs.set(repositoryCwd, refreshed);
            }
            yield* refresh;
          }
          const base = yield* git.resolveCommit({
            cwd: worktreePath,
            revision: defaultRef,
          });
          const ancestor = yield* git.execute({
            operation: "StorageCleanup.integratedBranch",
            cwd: worktreePath,
            args: ["merge-base", "--is-ancestor", head.commitSha, base.commitSha],
            allowNonZeroExit: true,
          });
          // A rebase or cherry-pick land rewrites SHAs; patch-equivalent commits still count.
          // Merge commits have no patch id, so `--cherry-pick` never drops them.
          const integrated =
            ancestor.exitCode === 0 ||
            (yield* git
              .execute({
                operation: "StorageCleanup.integratedPatches",
                cwd: worktreePath,
                args: [
                  "rev-list",
                  "--cherry-pick",
                  "--right-only",
                  `${base.commitSha}...${head.commitSha}`,
                ],
                allowNonZeroExit: true,
              })
              .pipe(
                Effect.map(
                  (result) => result.exitCode === 0 && trimAsciiWhitespace(result.stdout) === "",
                ),
              ));
          eligible = !detached && integrated && unchangedApplies;
          if (eligible) {
            provenShippedHeadSha = head.commitSha;
            removalReason =
              remote === null
                ? "no commits beyond the project branch"
                : "no commits beyond the default branch";
          }
          // A subagent's isolated branch ships through its parent's pull request or a direct
          // merge, never a pull request of its own, so a finished one counts once on the default.
          const subagentFinished =
            settings.worktreeOnMerge &&
            thread.lineage.relationshipToParent === "subagent" &&
            settledThread !== undefined;
          if (!eligible && !detached && integrated && remote !== null && subagentFinished) {
            eligible = true;
            provenShippedHeadSha = head.commitSha;
            removalReason = "work is on the default branch";
          }
          if (detached && remote !== null) {
            // A review checkout sits on the pull request's head, under a branch name of its own.
            // Closed-unmerged eligibility does not apply to detached checkouts because
            // commitPullRequest matches by SHA without branch ownership.
            const pullRequest = yield* gitManager.commitPullRequest({
              cwd: worktreePath,
              commit: head.commitSha,
            });
            eligible = storageCleanupPullRequestMerged(pullRequest, {
              branch: pullRequest?.headRef ?? "",
              defaultBranch: branch,
              headSha: head.commitSha,
              integrated: false,
            });
            if (eligible) {
              reasonKind = "merged-pr";
              provenShippedHeadSha = head.commitSha;
              removalReason = "pull request was merged";
            }
          } else if (
            !eligible &&
            remote !== null &&
            settings.worktreeOnMerge &&
            thread.branch !== null
          ) {
            const pullRequest = yield* gitManager.branchPullRequest(
              { cwd: worktreePath, branch: thread.branch },
              {
                refresh: true,
                retryFailure: trigger === "manual",
                includeHeadRepository: true,
                includeAllHeadRepositoryStates: true,
                headSha: head.commitSha,
              },
            );
            const checkedOut =
              (pullRequest?.state === "merged" || pullRequest?.state === "closed") &&
              pullRequest.headRef !== thread.branch &&
              (yield* gitManager.checkedOutPullRequest({
                cwd: worktreePath,
                branch: thread.branch,
                url: pullRequest.url,
              }));
            const mergedPr =
              storageCleanupPullRequestMerged(pullRequest, {
                branch: thread.branch,
                defaultBranch: branch,
                headSha: head.commitSha,
                integrated,
                checkedOut,
              }) ||
              stackedPullRequestMerged(pullRequest, {
                branch: thread.branch,
                headSha: head.commitSha,
              });
            const closedPr =
              !mergedPr &&
              closedPullRequestEligible(pullRequest, {
                branch: thread.branch,
                headSha: head.commitSha,
                checkedOut,
              }) &&
              (yield* isCheckedOutOnBranch(worktreePath, thread.branch));
            eligible = mergedPr || closedPr;
            if (mergedPr) {
              reasonKind = "merged-pr";
              provenShippedHeadSha = head.commitSha;
              removalReason = "pull request was merged";
            } else if (closedPr) {
              reasonKind = "closed-pr";
              removalReason = "pull request was closed";
            }
          }
          // Squash and rebase merges leave a subagent's commits off the default branch, so
          // its work counts as shipped when a parent's merged pull request head contains it.
          if (!eligible && !detached && subagentFinished && remote !== null) {
            const seen = new Set<string>([thread.id]);
            let child: Pick<OrchestrationV2ThreadShell, "lineage"> = thread;
            while (!eligible && child.lineage.relationshipToParent === "subagent") {
              const parent = threadsById.get(child.lineage.parentThreadId!);
              if (parent === undefined || seen.has(parent.id)) break;
              seen.add(parent.id);
              child = parent;
              if (parent.branch === null || parent.branch === thread.branch) continue;
              const pullRequest = yield* gitManager.branchPullRequest(
                { cwd: worktreePath, branch: parent.branch },
                { refresh: true, retryFailure: trigger === "manual", includeHeadRepository: true },
              );
              const headSha = pullRequest?.headSha;
              if (
                pullRequest?.state !== "merged" ||
                pullRequest.baseRef !== branch ||
                typeof headSha !== "string" ||
                !/^[0-9a-f]{40,64}$/i.test(headSha)
              )
                continue;
              const shipped = yield* git.execute({
                operation: "StorageCleanup.shippedThroughParent",
                cwd: worktreePath,
                args: ["merge-base", "--is-ancestor", head.commitSha, headSha],
                allowNonZeroExit: true,
              });
              eligible = shipped.exitCode === 0;
              if (eligible) {
                provenShippedHeadSha = head.commitSha;
                removalReason = "parent's pull request was merged";
              }
            }
          }
          if (!eligible && remote === null)
            return yield* keepNotDue(
              integrated ? notDueReason : "has commits beyond the project branch",
            );
        }
        if (!eligible) {
          return yield* keepNotDue(notDueReason);
        }
        const removalSettings = effectiveRulesFor(reasonKind);
        const mergedHead = detached ? head.commitSha : undefined;
        if (taskFolder !== null)
          return yield* removeTaskFolder(
            taskFolder,
            head.commitSha,
            mergedHead,
            reasonKind,
            provenShippedHeadSha,
          );
        // A full status walks the whole checkout, so only a removable worktree pays for it.
        const changes = yield* inspectLocalChanges(worktreePath, removalSettings);
        if (changes !== null) {
          const merged = yield* mergeWithSubmoduleUnsaved(worktreePath, removalSettings, changes);
          yield* maybeWakeForUnsaved({
            worktreeKey,
            worktreePath,
            thread,
            deleted,
            checkBlocked: blockedSinceCheck().pipe(Effect.orElseSucceed(() => "blocked")),
            targets: [{ worktreePath, paths: merged.paths, statusDigest: merged.statusDigest }],
            paths: merged.paths,
            complete: merged.complete,
          });
          return keep(merged.reason);
        }
        const blocked = yield* blockedSinceCheck();
        if (blocked !== null) return keep(blocked);
        // Inspect before the lease; provider startup must not wait for directory traversal.
        const inspection = yield* measureWorktree(worktreePath, true);
        if (inspection.reason !== null) return keep(inspection.reason);
        const bytes = inspection.bytes;
        const singleLeasePaths = yield* collectLeasePaths([worktreePath]);
        yield* withWorkspaceLeases(
          singleLeasePaths,
          Effect.gen(function* () {
            const pathReason = yield* worktreePathReason(worktreePath);
            if (pathReason !== null) return keep(pathReason);
            const blockedWhileMeasuring = yield* blockedSinceCheck();
            if (blockedWhileMeasuring !== null) return keep(blockedWhileMeasuring);
            if (yield* branchChanged(worktreePath, thread.branch, mergedHead))
              return keep("repository or branch changed since check");
            if (yield* settingsChangedSinceCheck) return keep("settings changed since check");
            const gate = yield* finalRemovalGate({
              targets: [
                {
                  worktreePath,
                  repositoryPath: path.resolve(project.workspaceRoot),
                  expectedBranch: thread.branch,
                  expectedHeadSha: head.commitSha,
                  provenShippedHeadSha,
                  isPrimary: true,
                },
              ],
              reasonKind,
              effectiveRules: removalSettings,
              detachedPrimary: detached,
            });
            if (gate.keep !== null) {
              if (gate.unsaved !== null) {
                yield* maybeWakeForUnsaved({
                  worktreeKey,
                  worktreePath,
                  thread,
                  deleted,
                  checkBlocked: blockedSinceCheck().pipe(Effect.orElseSucceed(() => "blocked")),
                  targets: [
                    {
                      worktreePath: gate.targetPath,
                      paths: gate.unsaved.paths,
                      statusDigest: gate.unsaved.statusDigest,
                    },
                  ],
                  paths: gate.unsaved.paths,
                  complete: gate.unsaved.complete,
                });
              }
              return keep(gate.keep);
            }
            const submodules = yield* submoduleRemoval(worktreePath, removalSettings);
            if (submodules.reason !== null) {
              if (submodules.unsaved !== undefined) {
                yield* maybeWakeForUnsaved({
                  worktreeKey,
                  worktreePath,
                  thread,
                  deleted,
                  checkBlocked: blockedSinceCheck().pipe(Effect.orElseSucceed(() => "blocked")),
                  targets: [
                    {
                      worktreePath,
                      paths: submodules.unsaved.paths,
                      statusDigest: submodules.unsaved.statusDigest,
                    },
                  ],
                  paths: submodules.unsaved.paths,
                  complete: submodules.unsaved.complete,
                });
              }
              return keep(submodules.reason);
            }
            if (submodules.force || removalSettings.worktreeKeepWhen === "any-local-files") {
              const forcedChanges = yield* inspectLocalChanges(worktreePath, removalSettings);
              if (forcedChanges !== null) {
                yield* maybeWakeForUnsaved({
                  worktreeKey,
                  worktreePath,
                  thread,
                  deleted,
                  checkBlocked: blockedSinceCheck().pipe(Effect.orElseSucceed(() => "blocked")),
                  targets: [
                    {
                      worktreePath,
                      paths: forcedChanges.paths,
                      statusDigest: forcedChanges.statusDigest,
                    },
                  ],
                  paths: forcedChanges.paths,
                  complete: forcedChanges.complete,
                });
                return keep(forcedChanges.reason);
              }
            }
            const repository = yield* worktreeRepository(worktreePath);
            // Forced removal already discards local files; do not widen its final-check window.
            if (removalSettings.worktreeKeepWhen === "tracked-changes" && !submodules.force) {
              const precondition = yield* preCleanRemovalPreconditionReason(worktreePath).pipe(
                Effect.catch((error) => Effect.succeed(cleanupFailureReason(error))),
              );
              if (precondition !== null) return keep(precondition);
              yield* cleanupGit(
                worktreePath,
                [
                  `--git-dir=${path.join(worktreePath, ".git")}`,
                  `--work-tree=${worktreePath}`,
                  "clean",
                  "-ffdx",
                ],
                "git clean",
              );
            }
            const adminDir = yield* worktreeAdminDir(worktreePath);
            const beforeDeleteResult: {
              reason: string | null;
              unsaved: {
                readonly reason: string;
                readonly paths: ReadonlyArray<string>;
                readonly complete: boolean;
                readonly statusDigest: string;
              } | null;
            } = { reason: null, unsaved: null };
            const beforeDeleteKept = yield* removeLinkedWorktree({
              operation: "StorageCleanup.cleanupGit",
              cwd: repository,
              worktreePath,
              // Git requires force for submodules; recursive checks above cannot make removal atomic.
              force: submodules.force,
              beforeDelete: Effect.gen(function* () {
                if (removalSettings.worktreeKeepWhen === "any-local-files") {
                  const lateChanges = yield* inspectLocalChanges(worktreePath, removalSettings);
                  if (lateChanges !== null) {
                    const merged = yield* mergeWithSubmoduleUnsaved(
                      worktreePath,
                      removalSettings,
                      lateChanges,
                    );
                    beforeDeleteResult.reason = merged.reason;
                    beforeDeleteResult.unsaved = merged;
                    return yield* new GitCommandError({
                      operation: "StorageCleanup.beforeDelete",
                      command: "git status",
                      cwd: worktreePath,
                      detail: merged.reason,
                    });
                  }
                  const lateSubmodules = yield* submoduleRemoval(worktreePath, removalSettings);
                  if (lateSubmodules.reason !== null) {
                    beforeDeleteResult.reason = lateSubmodules.reason;
                    if (lateSubmodules.unsaved !== undefined) {
                      beforeDeleteResult.unsaved = {
                        reason: lateSubmodules.reason,
                        ...lateSubmodules.unsaved,
                      };
                    }
                    return yield* new GitCommandError({
                      operation: "StorageCleanup.beforeDelete",
                      command: "git status",
                      cwd: worktreePath,
                      detail: lateSubmodules.reason,
                    });
                  }
                }
                const headChanged = yield* verifyGateHeadsUnchanged(
                  gate.verifiedHeads,
                  gate.verifiedSubmoduleHeads,
                );
                if (headChanged !== null) {
                  beforeDeleteResult.reason = headChanged;
                  return yield* new GitCommandError({
                    operation: "StorageCleanup.beforeDelete",
                    command: "git rev-parse",
                    cwd: worktreePath,
                    detail: headChanged,
                  });
                }
              }).pipe(
                Effect.mapError((error) =>
                  isGitCommandError(error)
                    ? error
                    : new GitCommandError({
                        operation: "StorageCleanup.beforeDelete",
                        command: "git status",
                        cwd: worktreePath,
                        detail: cleanupFailureReason(error),
                      }),
                ),
                Effect.provideService(FileSystem.FileSystem, fs),
                Effect.provideService(Path.Path, path),
              ),
              execute: git.execute,
              run: (args, cwd) => cleanupGit(cwd, [...args], "git worktree remove"),
            }).pipe(
              Effect.as(false),
              Effect.catch((error) =>
                beforeDeleteResult.reason !== null
                  ? Effect.succeed(true)
                  : noteLeftover(adminDir, entry).pipe(Effect.andThen(Effect.fail(error))),
              ),
            );
            if (beforeDeleteKept && beforeDeleteResult.reason !== null) {
              if (beforeDeleteResult.unsaved !== null) {
                const unsaved = beforeDeleteResult.unsaved;
                yield* maybeWakeForUnsaved({
                  worktreeKey,
                  worktreePath,
                  thread,
                  deleted,
                  checkBlocked: blockedSinceCheck().pipe(Effect.orElseSucceed(() => "blocked")),
                  targets: [
                    {
                      worktreePath,
                      paths: unsaved.paths,
                      statusDigest: unsaved.statusDigest,
                    },
                  ],
                  paths: unsaved.paths,
                  complete: unsaved.complete,
                });
              }
              return keep(beforeDeleteResult.reason);
            }
            clearWake(worktreeKey);
            entries.push({ ...entry, outcome: "removed", reason: sentence(removalReason), bytes });
            yield* gitManager.invalidateStatus(project.workspaceRoot);
            // Preserve branch/path so ProviderTurnStartService can recreate the checkout on resume.
            yield* Effect.logInfo("storage cleanup removed worktree", { threadId: thread.id });
          }),
        );
      }).pipe(
        Effect.catch((error) =>
          Effect.gen(function* () {
            entries.push({
              ...entry,
              outcome: "failed",
              reason: cleanupFailureReason(error),
            });
            if (deleted && settings.worktreeOnDelete) kept.push(worktreePath);
            yield* Effect.logWarning("storage cleanup failed for worktree", {
              threadId: thread.id,
              error,
            });
          }),
        ),
      );
    }
    for (const trackedKey of Object.keys(wakeState)) {
      if (!(yield* fs.exists(trackedKey).pipe(Effect.orElseSucceed(() => true)))) {
        clearWake(trackedKey);
      }
    }
    if (wakeStateDirty) {
      yield* writeUnsavedWakeState(fs, wakesPath, wakeState).pipe(
        Effect.catch((error) =>
          Effect.logWarning("storage cleanup could not save unsaved-file wake state", { error }),
        ),
      );
    }
    yield* reportOrphanWorktrees(
      roots,
      yield* projectStore.list({ includeDeleted: true }),
      entries,
      scratchRoot,
      trigger,
    );
    return { waiting, kept };
  });

  // A deleted thread's base provider log is never rotated, so only its tombstone marks it as expired.
  const deletedThreadProviderLogs = Effect.fn("StorageCleanup.deletedThreadProviderLogs")(
    function* (logsRoot: string) {
      const rows = yield* sql<{ threadId: string; deleted: number }>`
        SELECT thread_id AS "threadId", deleted_at IS NOT NULL AS deleted
        FROM orchestration_v2_projection_threads
      `.pipe(NodeSqliteClient.readOnly);
      const relative = (threadId: string) =>
        path.relative(logsRoot, providerThreadLogPath(config.providerEventLogPath, threadId));
      // Thread ids that normalize to the same file name keep it while any of them is live.
      const live = new Set(rows.filter((row) => !row.deleted).map((row) => relative(row.threadId)));
      return new Set(
        rows
          .filter((row) => row.deleted)
          .map((row) => relative(row.threadId))
          .filter((file) => !live.has(file)),
      );
    },
  );

  const cleanFiles = Effect.fn("StorageCleanup.cleanFiles")(function* (
    root: string,
    days: number | null,
    now: number,
    rotatedLogs: boolean,
    removed: { files: number; bytes: number },
  ) {
    if (days === null || !(yield* fs.exists(root))) return removed;
    const deletedThreadLogs = rotatedLogs ? yield* deletedThreadProviderLogs(root) : new Set();
    // A symlinked parent (a linked T3 home) is fine; a symlinked folder is not.
    const realRoot = yield* fs.realPath(root);
    const realParent = yield* fs.realPath(path.dirname(root));
    if (realRoot !== path.join(realParent, path.basename(root))) return removed;
    const visit = Effect.fn("StorageCleanup.visitFiles")(function* (
      directory: string,
    ): Effect.fn.Return<void, PlatformError | ServerSettingsError> {
      for (const name of yield* fs.readDirectory(directory)) {
        const target = path.join(directory, name);
        if (!inside(realRoot, target)) continue;
        const stat = yield* fs.lstat(target);
        if (stat.type === "SymbolicLink") continue;
        if ((yield* fs.realPath(target)) !== target) continue;
        if (stat.type === "Directory" && rotatedLogs) {
          yield* visit(target);
        } else if (
          stat.type === "File" &&
          (!rotatedLogs ||
            /\.(?:log|ndjson)\.\d+$/.test(name) ||
            deletedThreadLogs.has(path.relative(realRoot, target)))
        ) {
          const modified = Option.getOrNull(stat.mtime);
          if (modified !== null && modified.getTime() < now - days * DAY_MS) {
            const current = (yield* settingsService.getSettings).storageCleanup;
            if ((rotatedLogs ? current.logsAfterDays : current.browserArtifactsAfterDays) !== days)
              return;
            yield* fs.remove(target);
            removed.files++;
            removed.bytes += Number(stat.size);
          }
        }
      }
    });
    yield* visit(realRoot);
    return removed;
  });

  const reportRef = yield* SubscriptionRef.make<StorageCleanupReport | null>(null);
  const cleanCheckpointRefs = Effect.fn("StorageCleanup.cleanCheckpointRefs")(function* () {
    // Forks display their source history even after its thread is deleted. Keep
    // that ancestry, including deleted intermediate forks and archived children.
    const rows = yield* sql<{
      threadId: string;
      worktreePath: string | null;
      workspaceRoot: string | null;
      scopeId: string | null;
      cwd: string | null;
    }>`
      WITH RECURSIVE retained_checkpoint_threads(thread_id) AS (
        SELECT thread_id FROM orchestration_v2_projection_threads WHERE deleted_at IS NULL
        UNION
        SELECT json_extract(t.payload_json, '$.forkedFrom.threadId')
        FROM orchestration_v2_projection_threads t
        JOIN retained_checkpoint_threads retained ON retained.thread_id = t.thread_id
        WHERE json_extract(t.payload_json, '$.forkedFrom.type') = 'run'
      )
      SELECT t.thread_id AS "threadId",
        json_extract(t.payload_json, '$.worktreePath') AS "worktreePath",
        p.workspace_root AS "workspaceRoot", s.scope_id AS "scopeId",
        json_extract(s.payload_json, '$.cwd') AS cwd
      FROM orchestration_v2_projection_threads t
      LEFT JOIN projection_projects p ON p.project_id = t.project_id
      LEFT JOIN orchestration_v2_projection_checkpoint_scopes s ON s.thread_id = t.thread_id
      WHERE t.deleted_at IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM retained_checkpoint_threads WHERE thread_id = t.thread_id)
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_effect_outbox e
          WHERE e.thread_id = t.thread_id AND e.status IN ('pending', 'running')
        )
    `.pipe(NodeSqliteClient.readOnly);
    const targets = new Map<string, Set<string>>();
    for (const row of rows) {
      // Derive ownership from tombstones, never from absence in this database:
      // another T3 home can own refs in the same Git repository.
      const prefixes = [`refs/t3/checkpoints/${Base64Url.encode(row.threadId)}/turn/`];
      if (row.scopeId !== null) {
        prefixes.push(
          (yield* checkpointRefForScopeOrdinal({
            scopeId: CheckpointScopeId.make(row.scopeId),
            ordinalWithinScope: 0,
          })).slice(0, -1),
        );
      }
      // A worktree may already be gone; its refs live in the shared repository.
      for (const cwd of [row.cwd, row.worktreePath, row.workspaceRoot]) {
        if (cwd === null || isWslSharePath(cwd)) continue;
        const key = path.resolve(cwd);
        const owned = targets.get(key) ?? new Set<string>();
        for (const prefix of prefixes) owned.add(prefix);
        targets.set(key, owned);
      }
    }
    const repositories = new Map<string, { cwd: string; prefixes: Set<string> }>();
    for (const [cwd, prefixes] of targets) {
      yield* Effect.gen(function* () {
        if (!(yield* fs.exists(cwd))) return;
        const result = yield* git.execute({
          operation: "StorageCleanup.checkpointRepository",
          cwd,
          args: ["rev-parse", "--path-format=absolute", "--git-common-dir"],
          allowNonZeroExit: true,
        });
        if (result.exitCode !== 0) return;
        const commonDir = yield* fs.realPath(result.stdout.trim());
        const repository = repositories.get(commonDir) ?? { cwd, prefixes: new Set<string>() };
        for (const prefix of prefixes) repository.prefixes.add(prefix);
        repositories.set(commonDir, repository);
      }).pipe(
        Effect.catch((cause) =>
          Effect.logWarning("checkpoint repository inspection failed", { cause }),
        ),
      );
    }
    for (const [commonDir, { cwd, prefixes }] of repositories) {
      yield* Effect.gen(function* () {
        yield* CheckpointCaptureIndex.removeForScopes(fs, path, commonDir, prefixes);
        // Small sets of deleted scopes need not enumerate active threads' refs.
        // For large sets, retain the single broad query rather than spawning
        // multiple Git processes or building an unbounded command line.
        const patterns =
          prefixes.size <= 64
            ? [...prefixes].map((prefix) => prefix.slice(0, -1))
            : ["refs/t3/checkpoints/", "refs/t3/orchestration-v2/checkpoints/"];
        const result = yield* git.execute({
          operation: "StorageCleanup.listCheckpointRefs",
          cwd,
          args: ["for-each-ref", "--format=%(refname)", ...patterns],
          maxOutputBytes: 16 * 1024 * 1024,
        });
        const refs = result.stdout.split("\n").filter((ref) => {
          const ordinalStart = ref.lastIndexOf("/") + 1;
          return (
            prefixes.has(ref.slice(0, ordinalStart)) &&
            /^(0|[1-9]\d*)$/.test(ref.slice(ordinalStart))
          );
        });
        if (refs.length === 0) return;
        yield* git.execute({
          operation: "StorageCleanup.deleteCheckpointRefs",
          cwd,
          // Remove a symbolic checkpoint itself, never its branch/tag target.
          args: ["update-ref", "--no-deref", "-z", "--stdin"],
          stdin: refs.map((ref) => `delete ${ref}\0\0`).join(""),
        });
        yield* Effect.logInfo("storage cleanup removed checkpoint refs", { refCount: refs.length });
      }).pipe(
        Effect.catch((cause) => Effect.logWarning("checkpoint ref cleanup failed", { cause })),
      );
    }
  });
  // Only deleted threads' worktrees wait on session stops: any stop while one waits, or a stop inside one kept for another reason.
  // A deletion stays pending until a sweep that started after it finishes.
  let deletedWorktreeWaits = true;
  let keptDeletedWorktrees: ReadonlyArray<string> = [];
  let deletions = 0;
  let sweptDeletions = 0;
  const sweep = Effect.fn("StorageCleanup.sweep")(function* (
    trigger: StorageCleanupReport["trigger"],
  ) {
    const deletionsAtStart = deletions;
    const now = yield* Clock.currentTimeMillis;
    const serverSettings = yield* settingsService.getSettings;
    const settings = serverSettings.storageCleanup;
    const entries: StorageCleanupReportEntry[] = [];
    yield* cleanCheckpointRefs().pipe(
      Effect.catch((cause) => Effect.logWarning("checkpoint ref cleanup failed", { cause })),
    );
    yield* retryLeftovers(entries).pipe(
      Effect.catch((error) =>
        Effect.gen(function* () {
          entries.push({
            kind: "worktree",
            outcome: "failed",
            reason: `Could not read the record of leftover git metadata: ${cleanupFailureReason(error)}`,
            path: leftoversPath,
            projectPath: null,
            threadId: null,
            threadTitle: null,
            bytes: null,
            files: null,
          });
          yield* Effect.logWarning("storage cleanup could not read leftover git metadata", {
            error,
          });
        }),
      ),
    );
    const deletedWorktrees = yield* cleanWorktrees(serverSettings, now, entries, trigger).pipe(
      Effect.catch((error) =>
        Effect.gen(function* () {
          entries.push({
            kind: "worktree",
            outcome: "failed",
            reason: cleanupFailureReason(error),
            path: null,
            projectPath: null,
            threadId: null,
            threadTitle: null,
            bytes: null,
            files: null,
          });
          yield* Effect.logWarning("worktree cleanup failed", { error });
          return { waiting: true, kept: [] };
        }),
      ),
    );
    deletedWorktreeWaits = deletedWorktrees.waiting;
    keptDeletedWorktrees = deletedWorktrees.kept;
    sweptDeletions = deletionsAtStart;
    for (const category of [
      {
        kind: "browser-artifacts" as const,
        root: config.browserArtifactsDir,
        days: settings.browserArtifactsAfterDays,
        label: "browser artifacts",
        singularLabel: "browser artifact",
      },
      {
        kind: "logs" as const,
        root: config.logsDir,
        days: settings.logsAfterDays,
        label: "rotated logs",
        singularLabel: "rotated log",
      },
    ]) {
      if (category.days === null) continue;
      const removed = { files: 0, bytes: 0 };
      yield* cleanFiles(category.root, category.days, now, category.kind === "logs", removed).pipe(
        Effect.map(({ files, bytes }) =>
          entries.push({
            kind: category.kind,
            outcome: files > 0 ? "removed" : "kept",
            reason:
              files === 0
                ? "No expired files"
                : `Removed ${files} ${files === 1 ? category.singularLabel : category.label}`,
            path: null,
            projectPath: null,
            threadId: null,
            threadTitle: null,
            bytes: files > 0 ? bytes : null,
            files: files > 0 ? files : null,
          }),
        ),
        Effect.catch((error) =>
          Effect.gen(function* () {
            entries.push({
              kind: category.kind,
              outcome: "failed",
              reason: cleanupFailureReason(error),
              path: null,
              projectPath: null,
              threadId: null,
              threadTitle: null,
              bytes: removed.files > 0 ? removed.bytes : null,
              files: removed.files > 0 ? removed.files : null,
            });
            yield* Effect.logWarning("storage file cleanup failed", { kind: category.kind, error });
          }),
        ),
      );
    }
    const counts = { removed: 0, kept: 0, failed: 0 };
    let bytesFreed = 0;
    for (const entry of entries) {
      counts[entry.outcome]++;
      if (entry.outcome !== "kept") bytesFreed += entry.bytes ?? 0;
    }
    const priority = (entry: StorageCleanupReportEntry) =>
      entry.outcome === "failed"
        ? 0
        : entry.outcome === "removed"
          ? 1
          : entry.kind === "worktree" && entry.threadId === null
            ? 2
            : 3;
    const latestReport: StorageCleanupReport = {
      trigger,
      startedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
      finishedAt: DateTime.formatIso(yield* DateTime.now),
      entries: entries.sort((a, b) => priority(a) - priority(b)).slice(0, REPORT_ENTRY_LIMIT),
      counts,
      bytesFreed,
      omittedCount: Math.max(0, entries.length - REPORT_ENTRY_LIMIT),
    };
    yield* SubscriptionRef.set(reportRef, latestReport);
    return latestReport;
  });
  const automaticSweepQueued = yield* Ref.make(false);
  const worker = yield* makeDrainableWorker(
    (completion: Deferred.Deferred<StorageCleanupReport, ServerSettingsError> | undefined) =>
      (completion === undefined ? Ref.set(automaticSweepQueued, false) : Effect.void).pipe(
        Effect.andThen(sweep(completion === undefined ? "automatic" : "manual")),
        Effect.exit,
        Effect.flatMap((exit) =>
          completion === undefined
            ? exit.pipe(
                Effect.asVoid,
                Effect.catchCause((cause) =>
                  Effect.logWarning("storage cleanup failed", { cause }),
                ),
              )
            : Deferred.done(completion, exit).pipe(Effect.asVoid),
        ),
      ),
  );
  const requestSweep = Ref.getAndSet(automaticSweepQueued, true).pipe(
    Effect.flatMap((queued) => (queued ? Effect.void : worker.enqueue(undefined))),
  );
  const runNow = Effect.gen(function* () {
    const completion = yield* Deferred.make<StorageCleanupReport, ServerSettingsError>();
    yield* worker.enqueue(completion);
    return yield* Deferred.await(completion);
  });

  const start = Effect.fn("StorageCleanup.start")(function* () {
    const changes = yield* settingsService.subscribeChanges;
    const events = engine.streamDomainEvents;
    let lastSettings = yield* settingsService.getSettings.pipe(Effect.orDie);
    yield* forkParked(
      requestSweep.pipe(
        Effect.andThen(worker.drain),
        Effect.repeat(Schedule.spaced("1 hour")),
        Effect.asVoid,
      ),
    );
    yield* forkParked(
      Stream.runForEach(changes, (settings) => {
        if (
          Equal.equals(settings.storageCleanup, lastSettings.storageCleanup) &&
          Equal.equals(settings.worktreeCleanup, lastSettings.worktreeCleanup) &&
          sameProjectWorktreePolicies(settings, lastSettings)
        )
          return Effect.void;
        lastSettings = settings;
        return requestSweep;
      }),
    );
    yield* forkParked(
      Stream.runForEach(events, (event) => {
        if (event.type === "thread.deleted") deletions++;
        else if (
          event.type !== "provider-session.updated" ||
          (event.payload.status !== "stopped" && event.payload.status !== "error")
        )
          return Effect.void;
        else if (!deletedWorktreeWaits && deletions === sweptDeletions) {
          const cwd = pathKey(event.payload.cwd);
          if (
            !keptDeletedWorktrees.some(
              (worktreePath) => pathKey(worktreePath) === cwd || inside(worktreePath, cwd),
            )
          )
            return Effect.void;
        }
        if (event.type === "thread.deleted") return requestSweep;
        if (!anyWorktreePolicy(lastSettings, (rules) => rules.worktreeOnDelete)) return Effect.void;
        return event.type === "provider-session.updated" && event.payload.status === "error"
          ? providerSessions
              .isLive(event.payload.id)
              .pipe(Effect.flatMap((live) => (live ? Effect.void : requestSweep)))
          : requestSweep;
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Storage cleanup event stream failed", { cause }),
        ),
      ),
    );
  });
  yield* start();
  return StorageCleanup.of({
    runNow,
    latestReport: SubscriptionRef.get(reportRef),
    reports: SubscriptionRef.changes(reportRef),
    drain: worker.drain,
  });
});

export const layer = Layer.effect(StorageCleanup, make);
