// @effect-diagnostics nodeBuiltinImport:off
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Context from "effect/Context";
import type * as Digest from "effect/crypto/Digest";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { TestClock } from "effect/testing";
import * as SqlClient from "effect/sql/SqlClient";
import * as Sqlite from "./persistence/Sqlite.ts";
import { checkpointRefForScopeOrdinal } from "./orchestration-v2/CheckpointService.ts";
import {
  DEFAULT_SERVER_SETTINGS,
  type WorktreeKeepWhen,
  type StorageCleanupSettings,
  type TerminalSummary,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ServerConfig from "./config.ts";
import * as EventSink from "./orchestration-v2/EventSink.ts";
import * as StorageCleanup from "./storageCleanup.ts";
import * as CheckpointCaptureIndex from "./vcs/checkpointCaptureIndex.ts";
import * as GitVcsDriver from "./vcs/GitVcsDriver.ts";
import * as TaskFolders from "./workspace/TaskFolders.ts";
import { approveLayoutCommands, layerTaskFoldersWithGit } from "./workspace/TaskFolders.testkit.ts";
import * as GitManager from "./git/GitManager.ts";
import * as GitWorkflowService from "./git/GitWorkflowService.ts";
import * as Settings from "./serverSettings.ts";
import * as PendingSettleScripts from "./orchestration-v2/PendingSettleScripts.ts";
import * as ProjectionStore from "./orchestration-v2/ProjectionStore.ts";
import * as ProviderSessionManager from "./orchestration-v2/ProviderSessionManager.ts";
import * as ProjectStore from "./orchestration-v2/ProjectStore.ts";
import * as Orchestrator from "./orchestration-v2/Orchestrator.ts";
import * as ThreadManagement from "./orchestration-v2/ThreadManagementService.ts";
import * as TerminalManager from "./terminal/Manager.ts";
import { CodexProviderCapabilitiesV2 } from "./orchestration-v2/Adapters/CodexAdapterV2.ts";
import { ServerActivation } from "./serverActivation.ts";
import { withGitCheckoutLease, withWorkspaceLease } from "./workspace/workspaceLease.ts";
import { describe, expect, it } from "@effect/vitest";
import {
  CheckpointScopeId,
  EventId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { storageCleanupPullRequestMerged, storageCleanupThreadIdle } from "./storageCleanup.ts";

const NOW_MS = Date.parse("2026-06-10T12:00:00.000Z");
const DAY_MS = 24 * 60 * 60 * 1_000;

function at(offsetMs: number): DateTime.Utc {
  return DateTime.makeUnsafe(NOW_MS + offsetMs);
}

function shell(overrides: Partial<OrchestrationV2ThreadShell> = {}): OrchestrationV2ThreadShell {
  return {
    id: ThreadId.make("thread-1"),
    projectId: ProjectId.make("project-1"),
    title: "Thread",
    providerInstanceId: ProviderInstanceId.make("codex"),
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
    runtimeMode: "full-access",
    interactionMode: "default",
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: {
      rootThreadId: ThreadId.make("thread-1"),
      parentThreadId: null,
      relationshipToParent: null,
    },
    forkedFrom: null,
    createdBy: "user",
    creationSource: "web",
    activeRunId: null,
    latestVisibleMessage: null,
    hasActionableProposedPlan: false,
    itemCount: 0,
    visibleItemCount: 0,
    lastVisitedAt: null,
    deletedAt: null,
    branch: null,
    linkedPullRequest: null,
    status: "idle",
    activityRunStatus: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    latestRunId: null,
    latestRunRequestedAt: null,
    latestRunStartedAt: null,
    latestRunCompletedAt: null,
    latestUserMessageAt: null,
    createdAt: at(-30 * DAY_MS),
    updatedAt: at(-10 * DAY_MS),
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    snoozedUntil: null,
    snoozedAt: null,
    pinnedAt: null,
    ...overrides,
  };
}

describe("V2 storage cleanup eligibility", () => {
  const candidate = () => shell({ branch: "feature", worktreePath: "/worktrees/feature" });

  it("allows an idle worktree and rejects the project checkout", () => {
    expect(storageCleanupThreadIdle(candidate(), NOW_MS, DEFAULT_SERVER_SETTINGS)).toBe(true);
    expect(storageCleanupThreadIdle(shell(), NOW_MS, DEFAULT_SERVER_SETTINGS)).toBe(false);
  });

  it.each(["running"] as const)("retains a worktree while its thread is %s", (status) => {
    expect(
      storageCleanupThreadIdle(candidateWithStatus(status), NOW_MS, DEFAULT_SERVER_SETTINGS),
    ).toBe(false);
  });

  it.each(["completed"] as const)("retains %s while background work is pending", (status) => {
    expect(
      storageCleanupThreadIdle(
        {
          ...candidateWithStatus(status),
          pendingBackgroundTasks: [{ taskId: "task-1", kind: "command" }],
        },
        NOW_MS,
        DEFAULT_SERVER_SETTINGS,
      ),
    ).toBe(false);
  });

  it.each(["completed"] as const)("retains %s while a runtime request is pending", (status) => {
    expect(
      storageCleanupThreadIdle(
        {
          ...candidateWithStatus(status),
          pendingRuntimeRequest: {
            id: RuntimeRequestId.make("request-1"),
            kind: "command",
            createdAt: at(0),
          },
        },
        NOW_MS,
        DEFAULT_SERVER_SETTINGS,
      ),
    ).toBe(false);
  });

  it("retains an active run even if the shell status is idle", () => {
    expect(
      storageCleanupThreadIdle(
        { ...candidate(), activeRunId: RunId.make("run") },
        NOW_MS,
        DEFAULT_SERVER_SETTINGS,
      ),
    ).toBe(false);
  });

  it("retains a queued prompt before the new run has been projected", () => {
    expect(
      storageCleanupThreadIdle(
        { ...candidate(), latestUserMessageAt: at(-1_000) },
        NOW_MS,
        DEFAULT_SERVER_SETTINGS,
      ),
    ).toBe(false);
  });

  it.each([
    { name: "snoozed until a future reset", snooze: true, resetIn: DAY_MS, idle: false },
    { name: "set to auto-resume", autoResume: true, resetIn: DAY_MS, idle: false },
    { name: "with recovery turned off", resetIn: DAY_MS, idle: true },
    { name: "auto-resuming after the reset", autoResume: true, resetIn: -1_000, idle: false },
    { name: "snoozed past its reset", snooze: true, resetIn: -1_000, idle: true },
    {
      name: "settled with an auto-resume pending",
      autoResume: true,
      settled: true,
      resetIn: -1_000,
      idle: true,
    },
    { name: "not yet armed by the recovery worker", armed: false, resetIn: DAY_MS, idle: false },
    {
      name: "not yet armed, auto-resume after reset",
      armed: false,
      autoResumeSetting: true,
      resetIn: -1_000,
      idle: false,
    },
    {
      name: "never armed because its reset is days overdue",
      armed: false,
      autoResumeSetting: true,
      resetIn: -5 * DAY_MS,
      idle: true,
    },
    {
      name: "not armed with recovery settings off",
      armed: false,
      settingsOff: true,
      resetIn: DAY_MS,
      idle: true,
    },
  ])(
    "treats a usage-limited thread $name as idle: $idle",
    ({
      autoResume = false,
      snooze = false,
      armed = true,
      autoResumeSetting = false,
      settled,
      settingsOff,
      resetIn,
      idle,
    }) => {
      const runId = RunId.make("run-1");
      const resetAt = DateTime.formatIso(at(resetIn));
      expect(
        storageCleanupThreadIdle(
          {
            ...candidateWithStatus("failed"),
            latestRunId: runId,
            lastErrorClass: "usage_limit",
            usageLimitResetAt: resetAt,
            settledOverride: settled ? "settled" : null,
            limitRecovery: armed ? { runId, resetAt, autoResume, snooze } : null,
          },
          NOW_MS,
          { autoResumeLimitedThreads: autoResumeSetting, snoozeLimitedThreads: !settingsOff },
        ),
      ).toBe(idle);
    },
  );

  function candidateWithStatus(status: OrchestrationV2ThreadShell["status"]) {
    return { ...candidate(), status };
  }
});

describe("merged pull request cleanup", () => {
  const HEAD_SHA = "a".repeat(40);
  const integrated = {
    branch: "feature",
    defaultBranch: "main",
    headSha: HEAD_SHA,
    integrated: true,
  };
  const squashed = { ...integrated, integrated: false };
  const pullRequest = (
    overrides: Partial<NonNullable<Parameters<typeof storageCleanupPullRequestMerged>[0]>> = {},
  ) => ({
    state: "merged" as const,
    headRef: "feature",
    baseRef: "main",
    headSha: HEAD_SHA,
    ...overrides,
  });

  it("removes a worktree whose head reached the default branch through a merged pull request", () => {
    expect(storageCleanupPullRequestMerged(pullRequest({ headSha: null }), integrated)).toBe(true);
  });

  it("removes a squash-merged worktree when the pull request names its exact head", () => {
    expect(storageCleanupPullRequestMerged(pullRequest(), squashed)).toBe(true);
  });

  it("removes a squash-merged fork pull request T3 checked out under its own branch name", () => {
    expect(
      storageCleanupPullRequestMerged(pullRequest({ headRef: "contributor/fix" }), {
        ...squashed,
        branch: "t3code/pr-7/contributor/fix",
        checkedOut: true,
      }),
    ).toBe(true);
  });

  it.each([
    ["has a later commit than the merged head", { headSha: "c".repeat(40) }],
    ["was merged into a release branch", { baseRef: "release" }],
    ["belongs to a different branch", { headRef: "other" }],
    ["is still open", { state: "open" }],
  ] as const)("keeps a squash worktree whose pull request %s", (_name, overrides) => {
    expect(storageCleanupPullRequestMerged(pullRequest(overrides), squashed)).toBe(false);
  });

  it("keeps a worktree with no pull request, or one that is not merged", () => {
    expect(storageCleanupPullRequestMerged(null, squashed)).toBe(false);
    expect(storageCleanupPullRequestMerged(null, integrated)).toBe(false);
    expect(storageCleanupPullRequestMerged(pullRequest({ state: "open" }), integrated)).toBe(false);
  });
});

const allocatedBytes = (fs: FileSystem.FileSystem, file: string) =>
  fs.stat(file).pipe(
    Effect.map((stat) =>
      Option.getOrElse(
        Option.map(stat.blocks, (blocks) => Number(blocks) * 512),
        () => Number(stat.size),
      ),
    ),
  );

const cleanupFixture = (
  storageCleanup: StorageCleanupSettings = {
    ...DEFAULT_SERVER_SETTINGS.storageCleanup,
    worktreeAfterDays: 8,
    worktreeOnDelete: true,
  },
  sqlOverride?: SqlClient.SqlClient,
) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const config = yield* ServerConfig.ServerConfig;
    const git = yield* GitVcsDriver.GitVcsDriver;
    const repo = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-repo-" }));
    const command = (cwd: string, args: string[]) =>
      git.execute({ operation: "cleanup-test", cwd, args });
    yield* command(repo, ["init", "-b", "main"]);
    yield* command(repo, ["config", "user.email", "cleanup@example.test"]);
    yield* command(repo, ["config", "user.name", "Cleanup test"]);
    yield* fs.writeFileString(`${repo}/tracked.txt`, "original\n");
    yield* fs.writeFileString(`${repo}/.gitignore`, ".env\ndist/\nnode_modules/\n");
    yield* command(repo, ["add", "."]);
    yield* command(repo, ["commit", "-m", "initial"]);
    yield* fs.makeDirectory(config.worktreesDir, { recursive: true });
    const worktree = `${config.worktreesDir}/feature`;
    yield* command(repo, ["worktree", "add", "-b", "feature", worktree]);
    let settings: import("@t3tools/contracts").ServerSettings = {
      ...DEFAULT_SERVER_SETTINGS,
      storageCleanup,
    };
    let threads = [shell({ branch: "feature", worktreePath: worktree })];
    let deletedThreads: OrchestrationV2ThreadShell[] = [];
    let storedWorktreePaths: string[] = [worktree];
    let projectRoots = [repo];
    let editBeforeRemoval = false;
    let pendingSettleThreadIds: ReadonlyArray<string> = [];
    let openSessionCwd: string | null = null;
    let sessionLive = true;
    let sessionLiveChecks = 0;
    let onLiveCheck: Effect.Effect<void> = Effect.void;
    const dispatchedCommands: Array<OrchestrationV2ServerCommand> = [];
    const writtenEvents: Array<OrchestrationV2DomainEvent> = [];
    let liveRunThreadIds: ReadonlyArray<string> = [];
    let outboxStatus: string | null = null;
    let scheduledThreadIds: string[] = [];
    let branchPullRequests: Record<string, GitManager.GitBranchPullRequest> = {};
    let branchPullRequestResolver:
      | ((
          input: { readonly cwd: string; readonly branch: string },
          options?: {
            readonly refresh?: boolean;
            readonly retryFailure?: boolean;
            readonly includeHeadRepository?: boolean;
            readonly includeAllHeadRepositoryStates?: boolean;
            readonly headSha?: string;
          },
        ) => Effect.Effect<GitManager.GitBranchPullRequest | null>)
      | null = null;
    let fullStatusCalls = 0;
    let statusCommands = 0;
    let gitInspections = 0;
    const worktreeListCalls: Array<string> = [];
    let branchReadStderr: string | null = null;
    let pullRequest: Pick<
      GitManager.GitBranchPullRequest,
      "state" | "headRef" | "baseRef" | "headSha"
    > | null = null;
    let snapshotReads = 0;
    let terminals: TerminalSummary[] = [];
    let taskFolders: Pick<TaskFolders.TaskFolders["Service"], "find" | "remove"> = {
      find: () => Effect.succeed(null),
      remove: () => Effect.succeed({ removed: [], kept: [] }),
    };
    let events: Stream.Stream<OrchestrationV2DomainEvent> = Stream.empty;
    const activated = yield* Deferred.make<void>();
    const context = yield* Layer.build(StorageCleanup.layer).pipe(
      Effect.provideService(GitVcsDriver.GitVcsDriver, {
        ...git,
        execute: (input) =>
          Effect.gen(function* () {
            gitInspections++;
            if (input.args[0] === "status") statusCommands++;
            if (input.operation === "StorageCleanup.branchChanged" && branchReadStderr !== null)
              return { stdout: "", stderr: branchReadStderr, exitCode: 128 };
            // Before Git's own clean check: inside `git worktree remove`, or on
            // Windows the same status check the removal makes before deleting.
            if (
              editBeforeRemoval &&
              (input.args.includes("remove") || input.args.includes("--porcelain"))
            )
              yield* fs.writeFileString(`${worktree}/tracked.txt`, "late edit\n");
            return yield* git.execute(input);
          }),
        statusDetailsLocal: (...args) => {
          fullStatusCalls++;
          return git.statusDetailsLocal(...args);
        },
        listWorktreePaths: (cwd) => {
          worktreeListCalls.push(cwd);
          return git.listWorktreePaths(cwd);
        },
      }),
      Effect.provideService(Settings.ServerSettingsService, {
        getSettings: Effect.sync(() => settings),
        subscribeChanges: Effect.succeed(Stream.empty),
      } as unknown as Settings.ServerSettingsService["Service"]),
      Effect.provideService(ProjectStore.ProjectStoreV2, {
        list: () => Effect.sync(() => projectRoots.map((workspaceRoot) => ({ workspaceRoot }))),
        listShells: () =>
          Effect.sync(() =>
            projectRoots.map((workspaceRoot, index) => ({
              id: ProjectId.make(`project-${index + 1}`),
              workspaceRoot,
            })),
          ),
      } as unknown as ProjectStore.ProjectStoreV2["Service"]),
      Effect.provideService(ProjectionStore.ProjectionStoreV2, {
        getShellSnapshot: (input?: { location?: string }) =>
          Effect.sync(() => {
            snapshotReads++;
            const visible = threads.filter((thread) => thread.deletedAt === null);
            return {
              threads:
                input?.location === "archive"
                  ? []
                  : visible.filter((thread) => thread.archivedAt === null),
              archivedThreads:
                input?.location === "active"
                  ? []
                  : visible.filter((thread) => thread.archivedAt !== null),
            };
          }),
        getThreadWorktreePaths: (input?: { includeArchived?: boolean }) =>
          Effect.sync(() =>
            threads.flatMap((thread) =>
              thread.deletedAt === null &&
              (input?.includeArchived === true || thread.archivedAt === null) &&
              thread.worktreePath !== null
                ? [{ threadId: thread.id, worktreePath: thread.worktreePath }]
                : [],
            ),
          ),
        getThreadShell: (threadId: ThreadId) =>
          Effect.sync(() => threads.find((thread) => thread.id === threadId) ?? null),
      } as unknown as ProjectionStore.ProjectionStoreV2["Service"]),
      Effect.provideService(ThreadManagement.ThreadManagementService, {
        getShellSnapshot: (input?: { threadIds?: ReadonlyArray<ThreadId> }) =>
          Effect.sync(() => ({
            threads: threads.filter((thread) => input?.threadIds?.includes(thread.id) ?? true),
            archivedThreads: [],
          })),
        dispatch: (command: OrchestrationV2ServerCommand) =>
          Effect.sync(() => {
            if (command.type === "thread.metadata.update" && command.branch != null) {
              const branch = command.branch;
              threads = threads.map((thread) =>
                thread.id === command.threadId && thread.branch === command.expectedBranch
                  ? { ...thread, branch }
                  : thread,
              );
            }
            return { sequence: 0, storedEvents: [] };
          }),
      } as unknown as ThreadManagement.ThreadManagementService["Service"]),
      Effect.provideService(GitWorkflowService.GitWorkflowService, {
        currentBranch: (cwd: string) =>
          command(cwd, ["branch", "--show-current"]).pipe(
            Effect.map((result) => result.stdout.trim() || null),
          ),
      } as unknown as GitWorkflowService.GitWorkflowService["Service"]),
      Effect.provideService(ProviderSessionManager.ProviderSessionManagerV2, {
        isLive: () =>
          Effect.sync(() => {
            sessionLiveChecks++;
            return sessionLive;
          }).pipe(Effect.tap(() => Effect.suspend(() => onLiveCheck))),
      } as unknown as ProviderSessionManager.ProviderSessionManagerV2["Service"]),
      Effect.provideService(Orchestrator.OrchestratorV2, {
        streamDomainEvents: Stream.suspend(() => events),
        dispatch: (command: OrchestrationV2ServerCommand) =>
          Effect.sync(() => {
            dispatchedCommands.push(command);
            return {
              commandId: command.commandId,
              sequence: dispatchedCommands.length,
              replayed: false,
            };
          }),
      } as unknown as Orchestrator.OrchestratorV2["Service"]),
      Effect.provideService(EventSink.EventSinkV2, {
        write: (input: { readonly events: ReadonlyArray<OrchestrationV2DomainEvent> }) =>
          Effect.sync(() => {
            writtenEvents.push(...input.events);
            return { committed: [] };
          }),
      } as unknown as EventSink.EventSinkV2["Service"]),
      Effect.provide(IdAllocator.layer),
      Effect.provideService(
        SqlClient.SqlClient,
        sqlOverride ??
          (((strings: TemplateStringsArray) =>
            Effect.sync(() =>
              strings.join("").includes("retained_checkpoint_threads")
                ? []
                : openSessionCwd !== null &&
                    strings.join("").includes("projection_provider_sessions")
                  ? [
                      {
                        payload_json: JSON.stringify({
                          id: "session-1",
                          driver: "codex",
                          providerInstanceId: "codex",
                          status: "ready",
                          cwd: openSessionCwd,
                          model: null,
                          capabilities: CodexProviderCapabilitiesV2,
                          createdAt: "2026-06-01T12:00:00.000Z",
                          updatedAt: "2026-06-01T12:00:00.000Z",
                          lastError: null,
                        }),
                      },
                    ]
                  : outboxStatus !== null &&
                      strings.join("").includes("orchestration_v2_effect_outbox")
                    ? [{ status: outboxStatus }]
                    : strings.join("").includes("deleted_at IS NOT NULL")
                      ? deletedThreads.map((thread) => ({
                          payload_json: JSON.stringify(thread),
                          workspaceRoot: repo,
                        }))
                      : strings.join("").includes('AS "worktreePath"')
                        ? [
                            ...threads.flatMap((thread) => thread.worktreePath ?? []),
                            ...storedWorktreePaths,
                          ].map((worktreePath) => ({ worktreePath }))
                        : strings.join("").includes("scheduled_tasks")
                          ? scheduledThreadIds.map((threadId) => ({ threadId }))
                          : strings.join("").includes("orchestration_v2_projection_runs")
                            ? liveRunThreadIds.length > 0
                              ? [{ present: 1 }]
                              : []
                            : [],
            )) as unknown as SqlClient.SqlClient),
      ),
      Effect.provideService(GitManager.GitManager, {
        invalidateStatus: () => Effect.void,
        branchPullRequest: (
          input: { readonly cwd: string; readonly branch: string },
          options?: {
            readonly refresh?: boolean;
            readonly retryFailure?: boolean;
            readonly includeHeadRepository?: boolean;
            readonly includeAllHeadRepositoryStates?: boolean;
            readonly headSha?: string;
          },
        ) =>
          branchPullRequestResolver !== null
            ? branchPullRequestResolver(input, options)
            : Effect.sync(() => branchPullRequests[input.branch] ?? pullRequest),
        commitPullRequest: (input: { commit: string }) =>
          Effect.sync(
            () =>
              Object.values(branchPullRequests).find(
                (pullRequest) => pullRequest.headSha === input.commit,
              ) ?? null,
          ),
      } as unknown as GitManager.GitManager["Service"]),
      Effect.provideService(TerminalManager.TerminalManager, {
        listMetadata: Effect.sync(() => terminals),
      } as unknown as TerminalManager.TerminalManager["Service"]),
      Effect.provideService(PendingSettleScripts.PendingSettleScripts, {
        has: (threadId) => pendingSettleThreadIds.includes(threadId),
        track: () => (effect) => effect,
        unstarted: [],
        enqueue: () => Effect.void,
        settle: () => Effect.void,
      }),
      Effect.provideService(ServerActivation, Deferred.await(activated)),
      Effect.provideService(TaskFolders.TaskFolders, {
        find: (target: string) => taskFolders.find(target),
        remove: (input: Parameters<TaskFolders.TaskFolders["Service"]["remove"]>[0]) =>
          taskFolders.remove(input),
      } as unknown as TaskFolders.TaskFolders["Service"]),
    );
    return {
      service: Context.get(context, StorageCleanup.StorageCleanup),
      dispatchedCommands,
      writtenEvents,
      setLiveRunThreadIds: (next: ReadonlyArray<string>) => {
        liveRunThreadIds = next;
      },
      repo,
      setTaskFolders: (service: typeof taskFolders) => {
        taskFolders = service;
      },
      setTerminals: (next: TerminalSummary[]) =>
        Effect.sync(() => {
          terminals = next;
        }),
      editBeforeRemoval: () => {
        editBeforeRemoval = true;
      },
      setPendingSettleScripts: (threadIds: ReadonlyArray<string>) => {
        pendingSettleThreadIds = threadIds;
      },
      fs,
      worktree,
      config,
      command,
      enableFiles: () => {
        settings = {
          ...settings,
          storageCleanup: {
            ...settings.storageCleanup,
            browserArtifactsAfterDays: 8,
            logsAfterDays: 8,
          },
        };
      },
      setSettings: (next: Partial<typeof settings>) => {
        settings = { ...settings, ...next };
      },
      setPolicy: (worktreeKeepWhen: WorktreeKeepWhen) => {
        settings = {
          ...settings,
          storageCleanup: { ...settings.storageCleanup, worktreeKeepWhen },
        };
      },
      disable: () => {
        settings = {
          ...settings,
          storageCleanup: {
            ...settings.storageCleanup,
            worktreeAfterDays: null,
            worktreeOnDelete: false,
          },
        };
      },
      setThreads: (next: typeof threads) => {
        threads = next;
      },
      setBranchPullRequests: (next: typeof branchPullRequests) => {
        branchPullRequests = next;
      },
      setBranchPullRequestResolver: (next: typeof branchPullRequestResolver) => {
        branchPullRequestResolver = next;
      },
      threadBranches: () => threads.map((thread) => thread.branch),
      setOnLiveCheck: (hook: Effect.Effect<void>) => {
        onLiveCheck = hook;
      },
      setOutboxStatus: (status: string | null) => {
        outboxStatus = status;
      },
      setScheduledThreadIds: (next: string[]) => {
        scheduledThreadIds = next;
      },
      setDeletedThreads: (next: OrchestrationV2ThreadShell[]) => {
        deletedThreads = next;
      },
      setStoredWorktreePaths: (paths: string[]) => {
        storedWorktreePaths = paths;
      },
      setPullRequest: (next: typeof pullRequest) => {
        pullRequest = next;
      },
      setProjectRoots: (roots: string[]) => {
        projectRoots = roots;
      },
      setSessionLive: (live: boolean) => {
        sessionLive = live;
      },
      setOpenSessionCwd: (cwd: string | null) => {
        openSessionCwd = cwd;
      },
      openTerminal: (paths: { cwd: string; worktreePath: string | null }) =>
        Effect.sync(() => {
          const terminal: TerminalSummary = {
            threadId: "thread-1",
            terminalId: "terminal-1",
            status: "running",
            pid: 1,
            exitCode: null,
            exitSignal: null,
            hasRunningSubprocess: false,
            label: "Terminal",
            updatedAt: "2026-06-10T12:00:00.000Z",
            ...paths,
          };
          terminals = [
            ...terminals.filter(
              (entry) =>
                entry.threadId !== terminal.threadId || entry.terminalId !== terminal.terminalId,
            ),
            terminal,
          ];
        }),
      gitInspections: () => gitInspections,
      worktreeListCalls: () => [...worktreeListCalls],
      fullStatusCalls: () => fullStatusCalls,
      statusCommands: () => statusCommands,
      setBranchReadStderr: (stderr: string | null) => {
        branchReadStderr = stderr;
      },
      snapshotReads: () => snapshotReads,
      sessionLiveChecks: () => sessionLiveChecks,
      activate: (domainEvents: Stream.Stream<OrchestrationV2DomainEvent>) => {
        events = domainEvents;
        return Deferred.succeed(activated, undefined);
      },
    };
  });
const pausedMeasurementFixture = (storageCleanup?: StorageCleanupSettings) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const measuring = yield* Deferred.make<void>();
    const resume = yield* Deferred.make<void>();
    let measuredPath: string | undefined;
    const fixture = yield* cleanupFixture(storageCleanup).pipe(
      Effect.provideService(FileSystem.FileSystem, {
        ...fs,
        readDirectory: (directory, options) =>
          Effect.gen(function* () {
            if (directory === measuredPath) {
              yield* Deferred.succeed(measuring, undefined);
              yield* Deferred.await(resume);
            }
            return yield* fs.readDirectory(directory, options);
          }),
      }),
    );
    measuredPath = yield* fs.realPath(fixture.worktree);
    return { ...fixture, measuring, resume };
  });
const cleanupTestLayer = GitVcsDriver.layer.pipe(
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "storage-cleanup-" })),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);
const annexWorktree = Effect.fnUntraced(function* (
  fixture: Effect.Success<ReturnType<typeof cleanupFixture>>,
  worktree: string,
) {
  const adminDir = (yield* fixture.command(worktree, ["rev-parse", "--absolute-git-dir"])).stdout;
  yield* fixture.fs.remove(`${worktree}/.git`);
  yield* fixture.fs.symlink(adminDir.trim(), `${worktree}/.git`);
});

const runCleanupTest = <A, E>(
  effect: Effect.Effect<
    A,
    E,
    | FileSystem.FileSystem
    | Digest.Digest
    | ServerConfig.ServerConfig
    | GitVcsDriver.GitVcsDriver
    | Path.Path
    | ChildProcessSpawner.ChildProcessSpawner
    | Scope.Scope
  >,
) => effect.pipe(Effect.provide(cleanupTestLayer));

const legacyCheckpointRef = (threadId: string, turn: number) =>
  `refs/t3/checkpoints/${Base64Url.encode(threadId)}/turn/${turn}`;

const checkpointCleanupFixture = Effect.fn("test.checkpointCleanupFixture")(function* () {
  const sql = yield* SqlClient.SqlClient;
  const git = yield* GitVcsDriver.GitVcsDriver;
  const fixture = yield* cleanupFixture(DEFAULT_SERVER_SETTINGS.storageCleanup, sql);
  const { repo, worktree, command } = fixture;
  const timestamp = DateTime.formatIso(at(0));
  yield* sql`INSERT INTO projection_projects ${sql.insert({
    project_id: "project-1",
    title: "Checkpoint cleanup",
    workspace_root: repo,
    scripts_json: "[]",
    created_at: timestamp,
    updated_at: timestamp,
    deleted_at: timestamp,
  })}`;
  const addThread = Effect.fn("test.addCheckpointThread")(function* (
    id: string,
    options: { deleted?: boolean; archived?: boolean; source?: string; legacyOnly?: boolean } = {},
  ) {
    const scopeId = CheckpointScopeId.make(`scope:${id}`);
    yield* sql`INSERT INTO orchestration_v2_projection_threads ${sql.insert({
      thread_id: id,
      project_id: "project-1",
      title: id,
      default_provider: "codex",
      runtime_mode: "full-access",
      interaction_mode: "default",
      created_at: timestamp,
      updated_at: timestamp,
      archived_at: options.archived ? timestamp : null,
      deleted_at: options.deleted ? timestamp : null,
      payload_json: JSON.stringify({
        worktreePath: worktree,
        forkedFrom: options.source ? { type: "run", threadId: options.source } : null,
      }),
    })}`;
    if (!options.legacyOnly)
      yield* sql`INSERT INTO orchestration_v2_projection_checkpoint_scopes ${sql.insert({
        scope_id: scopeId,
        thread_id: id,
        node_id: `node:${id}`,
        kind: "root_run",
        ordinal_within_parent: 0,
        advances_app_run_count: 1,
        created_at: timestamp,
        payload_json: JSON.stringify({ cwd: worktree }),
      })}`;
    const refs: string[] = options.legacyOnly
      ? [legacyCheckpointRef(id, 0)]
      : [
          yield* checkpointRefForScopeOrdinal({ scopeId, ordinalWithinScope: 0 }),
          yield* checkpointRefForScopeOrdinal({ scopeId, ordinalWithinScope: 1 }),
          legacyCheckpointRef(id, 0),
        ];
    for (const ref of refs) yield* command(repo, ["update-ref", ref, "HEAD"]);
    return refs;
  });
  const listRefs = () =>
    git
      .execute({
        operation: "cleanup-test.list-checkpoints",
        cwd: repo,
        args: ["for-each-ref", "--format=%(refname)", "refs/t3/"],
        maxOutputBytes: 16 * 1024 * 1024,
      })
      .pipe(Effect.map(({ stdout }) => stdout.trim().split("\n").filter(Boolean).sort()));
  return { ...fixture, sql, addThread, listRefs };
});

describe("checkpoint ref cleanup", () => {
  it.live("prunes refs owned by deleted threads after their worktree is removed", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, repo, worktree, command, addThread, listRefs } =
          yield* checkpointCleanupFixture();
        const deleted = yield* addThread("deleted", { deleted: true });
        yield* addThread("imported-deleted", { deleted: true, legacyOnly: true });
        const active = yield* addThread("active");
        const retained = [
          ...active,
          ...(yield* addThread("archived", { archived: true })),
          legacyCheckpointRef("unknown-owner", 0),
        ];
        const fs = yield* FileSystem.FileSystem;
        const indexRoot = CheckpointCaptureIndex.storeRoot(yield* Path.Path, `${repo}/.git`);
        const captureIndexOf = (ref: string) =>
          `${indexRoot}/${CheckpointCaptureIndex.scopeDirectoryPrefix(ref.slice(0, ref.lastIndexOf("/") + 1))}cwd`;
        for (const ref of [deleted.at(-1)!, active.at(-1)!]) {
          yield* fs.makeDirectory(captureIndexOf(ref), { recursive: true });
        }
        yield* command(repo, ["update-ref", retained.at(-1)!, "HEAD"]);
        yield* command(repo, ["pack-refs", "--all"]);
        yield* command(repo, ["worktree", "remove", worktree]);
        yield* service.runNow;
        expect(yield* listRefs()).toEqual(retained.sort());
        // A deleted thread's capture index goes with its refs; a live thread keeps its own.
        expect(yield* fs.exists(captureIndexOf(deleted.at(-1)!))).toBe(false);
        expect(yield* fs.exists(captureIndexOf(active.at(-1)!))).toBe(true);
      }).pipe(Effect.provide(Sqlite.layerMemory)),
    ),
  );

  it.live("keeps deleted fork ancestry while a live or archived descendant needs it", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, sql, addThread, listRefs } = yield* checkpointCleanupFixture();
        const root = yield* addThread("root", { deleted: true });
        const intermediate = yield* addThread("intermediate", { deleted: true, source: "root" });
        const child = yield* addThread("child", { archived: true, source: "intermediate" });
        yield* service.runNow;
        expect(yield* listRefs()).toEqual([...root, ...intermediate, ...child].sort());
        yield* sql`UPDATE orchestration_v2_projection_threads SET deleted_at = 'deleted' WHERE thread_id = 'child'`;
        yield* service.runNow;
        expect(yield* listRefs()).toEqual([]);
      }).pipe(Effect.provide(Sqlite.layerMemory)),
    ),
  );

  it.live("cleans many deleted checkpoint scopes without removing live refs", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, addThread, listRefs } = yield* checkpointCleanupFixture();
        const retained = yield* addThread("active");
        // Each deleted thread has two owned ref prefixes; exceed the targeted query limit.
        for (let index = 0; index < 33; index++) {
          yield* addThread(`deleted-${index}`, { deleted: true });
        }
        yield* service.runNow;
        expect(yield* listRefs()).toEqual(retained.toSorted());
      }).pipe(Effect.provide(Sqlite.layerMemory)),
    ),
  );
});

it.live.each(["repository", "uppercase", "bare"] as const)(
  "keeps a worktree holding an ignored nested %s",
  (kind) =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, repo, worktree, command, setPolicy } = yield* cleanupFixture();
        setPolicy("tracked-changes");
        const nested = `${worktree}/dist/nested`;
        if (kind === "uppercase") {
          yield* command(repo, ["worktree", "add", "-b", "nested", nested]);
        } else {
          yield* command(repo, [
            "clone",
            "--no-hardlinks",
            ...(kind === "bare" ? ["--bare"] : []),
            repo,
            nested,
          ]);
        }
        if (kind === "uppercase") yield* fs.rename(`${nested}/.git`, `${nested}/.GIT`);
        yield* fs.writeFileString(`${nested}/uncommitted.txt`, "irreplaceable work\n");
        expect((yield* command(worktree, ["status", "--porcelain"])).stdout).toBe("");
        const report = yield* service.runNow;
        expect(report.entries.find((entry) => entry.path === worktree)).toMatchObject({
          outcome: "kept",
          reason: "Contains a nested Git repository",
        });
        expect(yield* fs.readFileString(`${nested}/uncommitted.txt`)).toBe("irreplaceable work\n");
        expect(
          (yield* command(nested, [
            ...(kind === "uppercase"
              ? [
                  `--git-dir=${(yield* fs.readFileString(`${nested}/.GIT`)).trim().slice(8)}`,
                  "--work-tree=.",
                ]
              : []),
            "-c",
            "safe.bareRepository=all",
            "rev-parse",
            "--is-bare-repository",
          ])).stdout.trim(),
        ).toBe(String(kind === "bare"));
      }),
    ),
);

const submoduleCleanupFixture = (storageCleanup?: Parameters<typeof cleanupFixture>[0]) =>
  Effect.gen(function* () {
    const fixture = yield* cleanupFixture(storageCleanup);
    const { command, repo, worktree } = fixture;
    const submodule = `${worktree}/module`;
    const child = `${submodule}/child`;
    for (const [cwd, name] of [
      [worktree, "module"],
      [submodule, "child"],
    ] as const) {
      yield* command(cwd, ["-c", "protocol.file.allow=always", "submodule", "add", repo, name]);
      yield* command(`${cwd}/${name}`, ["config", "user.name", "Cleanup test"]);
      yield* command(`${cwd}/${name}`, ["config", "user.email", "cleanup@example.test"]);
    }
    const recordSubmodules = () =>
      Effect.gen(function* () {
        yield* command(submodule, ["commit", "-am", "record child"]);
        yield* command(submodule, ["push", "origin", "HEAD:submodule"]);
        yield* command(worktree, ["commit", "-am", "record module"]);
      });
    yield* recordSubmodules();
    return { ...fixture, submodule, child, recordSubmodules };
  });

it.live("removes a task folder's clean worktrees and keeps the one with uncommitted work", () =>
  runCleanupTest(
    Effect.gen(function* () {
      const { service, fs, repo, command, setTaskFolders, setThreads } = yield* cleanupFixture();
      const trackedRepository = Effect.fnUntraced(function* (name: string) {
        const folder = `${repo}/dist/${name}`;
        yield* fs.makeDirectory(folder, { recursive: true });
        yield* command(folder, ["init", "-b", "main"]);
        yield* command(folder, ["config", "user.email", "cleanup@example.test"]);
        yield* command(folder, ["config", "user.name", "Cleanup test"]);
        yield* fs.writeFileString(`${folder}/tracked.txt`, "original\n");
        yield* command(folder, ["add", "."]);
        yield* command(folder, ["commit", "-m", "initial"]);
        return { name, path: folder };
      });
      const api = yield* trackedRepository("api");
      const web = yield* trackedRepository("web");
      const context = yield* Layer.build(
        layerTaskFoldersWithGit({
          workspaceRoot: repo,
          trackedFolders: [api, web],
          thread: null,
        }).pipe(Layer.provide(NodeCrypto.layer)),
      );
      const taskFolders = Context.get(context, TaskFolders.TaskFolders);
      const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
      const { taskFolder } = yield* taskFolders.create({
        plan: plan!,
        branch: "task",
        projectStart: { refName: "main", baseRefName: "main" },
        startFromOrigin: false,
        projectCommands: "permitted",
      });
      const root = taskFolder.root;
      setTaskFolders(taskFolders);
      setThreads([
        shell({ branch: "task", worktreePath: root }),
        shell({
          id: ThreadId.make("thread-recent-checkout"),
          branch: "task",
          worktreePath: `${root}/dist/api`,
          lineage: {
            rootThreadId: ThreadId.make("thread-recent-checkout"),
            parentThreadId: null,
            relationshipToParent: null,
          },
          createdAt: at(-DAY_MS),
          updatedAt: at(-DAY_MS),
        }),
      ]);
      const shared = yield* service.runNow;
      expect(shared.entries.find((entry) => entry.path === root)).toMatchObject({
        outcome: "kept",
        reason: "Shared by 2 threads",
      });
      expect(yield* fs.exists(`${root}/dist/api/tracked.txt`)).toBe(true);

      // A nested worktree's uncommitted work must survive its thread's cleanup.
      yield* fs.writeFileString(`${root}/dist/api/tracked.txt`, "uncommitted\n");
      setTaskFolders(taskFolders);
      setThreads([shell({ branch: "task", worktreePath: root })]);

      const report = yield* service.runNow;

      expect(
        report.entries
          .filter((entry) => entry.path?.startsWith(root))
          .map(({ path, outcome, reason }) => ({ path, outcome, reason }))
          .toSorted((left, right) => left.path!.localeCompare(right.path!)),
      ).toEqual([
        { path: root, outcome: "kept", reason: "Holds a repository that was kept" },
        {
          path: `${root}/dist/api`,
          outcome: "kept",
          reason: "Has uncommitted changes (1 file)",
        },
        { path: `${root}/dist/web`, outcome: "removed", reason: expect.any(String) },
      ]);
      expect(
        report.entries.find((entry) => entry.path === `${root}/dist/web`)?.bytes,
      ).toBeGreaterThan(0);
      expect(yield* fs.readFileString(`${root}/dist/api/tracked.txt`)).toBe("uncommitted\n");
      expect(yield* fs.exists(`${root}/dist/web`)).toBe(false);
      // The thread is alive, so the record keeps the whole layout for when it resumes.
      expect((yield* taskFolders.find(root))?.repositories).toHaveLength(2);

      yield* command(`${root}/dist/api`, ["checkout", "--", "tracked.txt"]);
      // Git deletes the checkout, then fails on metadata it cannot delete.
      const adminDir = (yield* command(`${root}/dist/api`, [
        "rev-parse",
        "--absolute-git-dir",
      ])).stdout.trim();
      const stuck = `${adminDir}/scratch`;
      yield* fs.makeDirectory(stuck);
      yield* fs.writeFileString(`${stuck}/f`, "x\n");
      yield* fs.chmod(stuck, 0o555);
      yield* Effect.addFinalizer(() => fs.chmod(stuck, 0o755).pipe(Effect.ignore));
      const second = yield* service.runNow;

      expect(second.entries.filter((entry) => entry.path?.startsWith(root))).toEqual(
        [`${root}/dist/api`, root].map((path) =>
          expect.objectContaining({ path, outcome: "kept" }),
        ),
      );
      expect(yield* fs.exists(`${root}/dist/api`)).toBe(false);
      // The checkout is gone, so the folder goes and only the record keeps the metadata in view.
      expect(
        (yield* service.runNow).entries.filter((entry) => entry.path?.startsWith(root)),
      ).toEqual(
        [
          { path: `${root}/dist/api`, outcome: "failed" },
          { path: root, outcome: "removed" },
        ].map((entry) => expect.objectContaining(entry)),
      );
      expect(yield* fs.exists(root)).toBe(false);
      yield* fs.chmod(stuck, 0o755);
      expect((yield* service.runNow).entries).toEqual([
        expect.objectContaining({ path: `${root}/dist/api`, outcome: "removed" }),
      ]);
      expect(yield* fs.exists(adminDir)).toBe(false);
      expect(yield* fs.readFileString(`${api.path}/tracked.txt`)).toBe("original\n");
    }),
  ),
);

it.live.each([
  {
    name: "removes a task folder whose thread's pull request was merged",
    trackedCommit: false,
    outcome: "removed",
  },
  {
    name: "keeps a merged task folder whose tracked checkout has an unpushed commit",
    trackedCommit: true,
    outcome: "kept",
  },
  {
    name: "removes a task folder detached at the head of a squash-merged pull request with its branch deleted",
    trackedCommit: false,
    detachedReview: true,
    outcome: "removed",
  },
] as const)("$name", ({ trackedCommit, outcome, ...row }) =>
  runCleanupTest(
    Effect.gen(function* () {
      const { service, fs, repo, command, setTaskFolders, setThreads, setBranchPullRequests } =
        yield* cleanupFixture({
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          worktreeOnMerge: true,
          worktreeOnDelete: true,
          worktreeAfterDays: null,
          worktreeSettledAfterDays: null,
        });
      const remote = yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-remote-" });
      yield* command(remote, ["init", "--bare", "-b", "main"]);
      yield* command(repo, ["remote", "add", "origin", remote]);
      yield* command(repo, ["push", "origin", "main"]);
      const folder = `${repo}/dist/api`;
      yield* fs.makeDirectory(folder, { recursive: true });
      yield* command(folder, ["init", "-b", "main"]);
      yield* command(folder, ["config", "user.email", "cleanup@example.test"]);
      yield* command(folder, ["config", "user.name", "Cleanup test"]);
      yield* fs.writeFileString(`${folder}/tracked.txt`, "original\n");
      yield* command(folder, ["add", "."]);
      yield* command(folder, ["commit", "-m", "initial"]);
      const context = yield* Layer.build(
        layerTaskFoldersWithGit({
          workspaceRoot: repo,
          trackedFolders: [{ name: "api", path: folder }],
          thread: null,
        }).pipe(Layer.provide(NodeCrypto.layer)),
      );
      const taskFolders = Context.get(context, TaskFolders.TaskFolders);
      const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
      const { taskFolder } = yield* taskFolders.create({
        plan: plan!,
        branch: "task",
        projectStart: { refName: "main", baseRefName: "main" },
        startFromOrigin: false,
        projectCommands: "permitted",
      });
      const root = taskFolder.root;
      const projectCheckout = taskFolder.projectPath;
      if (trackedCommit) {
        const trackedCheckout = taskFolder.repositories[0]!.worktreePath;
        yield* fs.writeFileString(`${trackedCheckout}/tracked.txt`, "unpushed\n");
        yield* command(trackedCheckout, ["commit", "-am", "unpushed"]);
      }
      // The project's branch was pushed, reviewed and merged.
      yield* fs.writeFileString(`${projectCheckout}/tracked.txt`, "shipped\n");
      yield* command(projectCheckout, ["commit", "-am", "ship"]);
      yield* command(projectCheckout, ["push", "origin", "task"]);
      const headSha = (yield* command(repo, ["rev-parse", "task"])).stdout.trim();
      const detachedReview = "detachedReview" in row;
      if (detachedReview) {
        yield* command(projectCheckout, ["checkout", "--detach"]);
        yield* command(repo, ["merge", "--squash", "task"]);
        yield* command(repo, ["commit", "-m", "squash pull request"]);
        yield* command(repo, ["branch", "-D", "task"]);
        yield* command(repo, ["push", "origin", "--delete", "task"]);
      } else {
        yield* command(repo, ["merge", "--no-ff", "-m", "merge pull request", "task"]);
      }
      yield* command(repo, ["push", "origin", "main"]);
      setBranchPullRequests({
        task: {
          number: 7,
          title: "Task",
          url: "https://github.com/example/repo/pull/7",
          baseRef: "main",
          headRef: "task",
          headSha,
          state: "merged",
          repositoryKey: null,
          updatedAt: "2026-06-08T12:00:00.000Z",
        } as GitManager.GitBranchPullRequest,
      });
      setTaskFolders(taskFolders);
      setThreads([
        shell({
          branch: detachedReview ? "t3/review-task" : "task",
          worktreePath: projectCheckout,
          status: "completed",
          createdAt: at(-3 * DAY_MS),
          latestRunCompletedAt: at(-2 * DAY_MS),
          updatedAt: at(-2 * DAY_MS),
        }),
      ]);

      const report = yield* service.runNow;

      expect(report.entries.find((entry) => entry.path === root)).toMatchObject({ outcome });
      expect(yield* fs.exists(root)).toBe(outcome === "kept");
    }),
  ),
);

const mergedTaskFolderWithNestedCheckout = (
  unregisteredGitlinkFiles: boolean,
  withTeardown?: "gitlink" | "ignored checkout",
  deleteWhileEdited = false,
) =>
  runCleanupTest(
    Effect.gen(function* () {
      const ignoredNestedCheckout = withTeardown === "ignored checkout";
      const {
        service,
        fs,
        repo,
        command,
        setTaskFolders,
        setThreads,
        setDeletedThreads,
        setBranchPullRequests,
      } = yield* cleanupFixture({
        ...DEFAULT_SERVER_SETTINGS.storageCleanup,
        ...(ignoredNestedCheckout ? { worktreeKeepWhen: "tracked-changes" } : {}),
        worktreeOnMerge: true,
        worktreeOnDelete: true,
        worktreeAfterDays: null,
        worktreeSettledAfterDays: null,
      });
      const remote = yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-remote-" });
      yield* command(remote, ["init", "--bare", "-b", "main"]);
      yield* command(repo, ["remote", "add", "origin", remote]);
      const folder = `${repo}/nested`;
      yield* fs.makeDirectory(folder, { recursive: true });
      yield* command(folder, ["init", "-b", "main"]);
      yield* command(folder, ["config", "user.email", "cleanup@example.test"]);
      yield* command(folder, ["config", "user.name", "Cleanup test"]);
      yield* fs.writeFileString(`${folder}/tracked.txt`, "original\n");
      if (ignoredNestedCheckout) yield* fs.writeFileString(`${folder}/.gitignore`, "/task-cache\n");
      yield* command(folder, ["add", "."]);
      yield* command(folder, ["commit", "-m", "initial"]);
      if (ignoredNestedCheckout) {
        yield* fs.writeFileString(`${repo}/.gitignore`, "/nested/\n");
        yield* command(repo, ["add", ".gitignore"]);
      } else {
        // An embedded repository added without a .gitmodules entry is recorded as a gitlink.
        yield* command(repo, ["add", "nested"]);
      }
      if (unregisteredGitlinkFiles) {
        const commit = (yield* command(folder, ["rev-parse", "HEAD"])).stdout.trim();
        yield* command(repo, ["update-index", "--add", "--cacheinfo", `160000,${commit},other`]);
      }
      if (withTeardown) {
        yield* fs.writeFileString(
          `${repo}/layout.cjs`,
          `const { execFileSync } = require("node:child_process");
const { statSync, unlinkSync, writeFileSync } = require("node:fs");
const { join } = require("node:path");
const { T3_WORKTREE_PROJECT_PATH: project, T3_WORKTREE_BRANCH: branch } = process.env;
const nested = join(project, "nested");
const [operation, requiredFile] = process.argv.slice(2);
if (operation === "create") {
  execFileSync("git", ["worktree", "add", "-b", branch, project, "main"]);
  execFileSync("git", ["-C", "nested", "worktree", "add", "-b", branch, nested, "main"]);
  writeFileSync("task-cache", "");
} else {
  statSync(join(nested, requiredFile));
  unlinkSync("task-cache");
}`,
        );
        yield* fs.writeFileString(
          `${repo}/t3.json`,
          JSON.stringify({
            worktreeLayout: {
              create: "node layout.cjs create",
              remove: `node layout.cjs remove ${ignoredNestedCheckout ? "task-cache" : "tracked.txt"}`,
            },
          }),
        );
        yield* command(repo, ["add", "t3.json", "layout.cjs"]);
      }
      yield* command(repo, ["commit", "-m", "configure nested checkout"]);
      yield* command(repo, ["push", "origin", "main"]);
      const context = yield* Layer.build(
        layerTaskFoldersWithGit({
          workspaceRoot: repo,
          trackedFolders: [{ name: "nested", path: folder }],
          thread: null,
        }).pipe(Layer.provide(NodeCrypto.layer)),
      );
      if (withTeardown) yield* Effect.provideContext(approveLayoutCommands, context);
      const taskFolders = Context.get(context, TaskFolders.TaskFolders);
      const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
      const { taskFolder } = yield* taskFolders.create({
        plan: plan!,
        branch: "task",
        projectStart: { refName: "main", baseRefName: "main" },
        startFromOrigin: false,
        projectCommands: "permitted",
      });
      const root = taskFolder.root;
      const projectCheckout = taskFolder.projectPath;
      if (withTeardown) expect(yield* fs.exists(`${repo}/task-cache`)).toBe(true);
      if (ignoredNestedCheckout)
        yield* fs.writeFileString(`${projectCheckout}/nested/task-cache`, "");
      // Git status cannot see files inside a gitlink directory without its own repository.
      if (unregisteredGitlinkFiles)
        yield* fs.writeFileString(`${projectCheckout}/other/precious.txt`, "local\n");
      if (deleteWhileEdited) {
        setTaskFolders(taskFolders);
        setThreads([]);
        setDeletedThreads([
          shell({ branch: "task", worktreePath: projectCheckout, deletedAt: at(-DAY_MS) }),
        ]);
        yield* fs.writeFileString(`${projectCheckout}/tracked.txt`, "uncommitted\n");
        yield* service.runNow;
        expect(yield* fs.readFileString(`${projectCheckout}/tracked.txt`)).toBe("uncommitted\n");
        expect(yield* fs.exists(`${projectCheckout}/nested`)).toBe(false);

        yield* command(projectCheckout, ["restore", "tracked.txt"]);
        yield* service.runNow;
        expect(yield* fs.exists(root)).toBe(false);
        return;
      }
      yield* fs.writeFileString(`${projectCheckout}/tracked.txt`, "shipped\n");
      yield* command(projectCheckout, ["commit", "-m", "ship", "--", "tracked.txt"]);
      yield* command(projectCheckout, ["push", "origin", "task"]);
      yield* command(repo, ["merge", "--no-ff", "-m", "merge pull request", "task"]);
      yield* command(repo, ["push", "origin", "main"]);
      setBranchPullRequests({
        task: {
          number: 7,
          title: "Task",
          url: "https://github.com/example/repo/pull/7",
          baseRef: "main",
          headRef: "task",
          headSha: (yield* command(repo, ["rev-parse", "task"])).stdout.trim(),
          state: "merged",
          repositoryKey: null,
          updatedAt: "2026-06-08T12:00:00.000Z",
        } as GitManager.GitBranchPullRequest,
      });
      setTaskFolders(taskFolders);
      setThreads([
        shell({
          branch: "task",
          worktreePath: projectCheckout,
          status: "completed",
          createdAt: at(-3 * DAY_MS),
          latestRunCompletedAt: at(-2 * DAY_MS),
          updatedAt: at(-2 * DAY_MS),
        }),
      ]);

      const report = yield* service.runNow;

      if (withTeardown) expect(yield* fs.exists(`${repo}/task-cache`)).toBe(false);
      if (unregisteredGitlinkFiles) {
        expect(report.entries.find((entry) => entry.path === root)).toMatchObject({
          outcome: "kept",
        });
        expect(yield* fs.exists(`${projectCheckout}/other/precious.txt`)).toBe(true);
        return;
      }
      expect(report.entries.find((entry) => entry.path === root)).toMatchObject({
        outcome: "removed",
      });
      expect(yield* fs.exists(root)).toBe(false);
    }),
  );

it.live(
  "removes a merged task folder whose outer repository records a tracked folder as a gitlink",
  () => mergedTaskFolderWithNestedCheckout(false),
);

it.live(
  "keeps a merged task folder whose checkout has files inside another repository's gitlink",
  () => mergedTaskFolderWithNestedCheckout(true),
);

it.live.each(["gitlink", "ignored checkout"] as const)(
  "runs the approved layout teardown before removing a merged nested checkout (%s)",
  (layout) => mergedTaskFolderWithNestedCheckout(false, layout),
);

it.live("finishes deleting a task folder after edits in the outer checkout are reverted", () =>
  mergedTaskFolderWithNestedCheckout(false, undefined, true),
);

it.live("removes clean submodules recursively, including deinitialized repositories", () =>
  runCleanupTest(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const git = yield* GitVcsDriver.GitVcsDriver;
      let editedDuringClean = false;
      const {
        service,
        repo,
        worktree,
        submodule,
        command,
        recordSubmodules,
        setPolicy,
        setBranchPullRequests,
      } = yield* submoduleCleanupFixture({
        ...DEFAULT_SERVER_SETTINGS.storageCleanup,
        worktreeAfterDays: null,
        worktreeOnMerge: true,
      }).pipe(
        Effect.provideService(GitVcsDriver.GitVcsDriver, {
          ...git,
          execute: (input) =>
            git.execute(input).pipe(
              Effect.tap(() => {
                if (input.args[0] !== "clean") return Effect.void;
                editedDuringClean = true;
                return fs.writeFileString(`${input.cwd}/tracked.txt`, "late edit\n");
              }),
            ),
        }),
      );
      const remote = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-sub-rem-" }),
      );
      yield* command(remote, ["init", "--bare", "-b", "main"]);
      yield* command(repo, ["remote", "add", "origin", remote]);
      yield* command(repo, ["push", "-u", "origin", "main"]);
      yield* command(repo, ["remote", "set-head", "origin", "main"]);
      setPolicy("tracked-changes");
      yield* fs.writeFileString(`${worktree}/notes.txt`, "untracked\n");
      yield* fs.writeFileString(`${worktree}/.env`, "ignored\n");
      yield* command(submodule, [
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "add",
        repo,
        "stored",
      ]);
      const legacy = `${worktree}/legacy`;
      yield* command(repo, ["clone", "--no-hardlinks", repo, legacy]);
      yield* command(worktree, ["submodule", "add", repo, "legacy"]);
      expect((yield* fs.stat(`${legacy}/.git`)).type).toBe("Directory");
      yield* command(legacy, [
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "add",
        repo,
        "child",
      ]);
      yield* command(legacy, [
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "add",
        repo,
        "stored",
      ]);
      yield* command(legacy, [
        "-c",
        "user.name=Cleanup test",
        "-c",
        "user.email=cleanup@example.test",
        "commit",
        "-am",
        "record legacy children",
      ]);
      yield* command(legacy, ["push", "origin", "HEAD:legacy"]);
      yield* command(legacy, ["submodule", "deinit", "stored"]);
      yield* recordSubmodules();
      yield* command(submodule, ["submodule", "deinit", "stored"]);
      const checkpoint = (yield* command(submodule, [
        "commit-tree",
        "HEAD^{tree}",
        "-p",
        "HEAD",
        "-m",
        "checkpoint",
      ])).stdout.trim();
      yield* command(submodule, [
        "update-ref",
        "refs/t3/orchestration-v2/checkpoints/test",
        checkpoint,
      ]);
      const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
      yield* command(repo, ["merge", "--ff-only", "feature"]);
      yield* command(repo, ["push", "origin", "main"]);
      setBranchPullRequests({
        feature: {
          number: 58,
          title: "Merged submodule PR",
          url: "https://github.com/acme/repo/pull/58",
          baseRef: "main",
          headRef: "feature",
          headSha,
          state: "merged",
          repositoryKey: null,
          mergedAt: "2026-06-09T12:00:00.000Z",
          updatedAt: "2026-06-09T12:00:00.000Z",
        },
      });
      const admin = (yield* command(worktree, ["rev-parse", "--absolute-git-dir"])).stdout.trim();
      const report = yield* service.runNow;
      expect(editedDuringClean).toBe(false);
      expect(report.entries.find((entry) => entry.path === worktree)).toMatchObject({
        outcome: "removed",
      });
      expect(report.counts).toEqual({ removed: 1, kept: 0, failed: 0 });
      expect(yield* fs.exists(worktree)).toBe(false);
      expect(yield* fs.exists(admin)).toBe(false);
    }),
  ),
);

it.live("keeps nested submodule files protected by the current keep rule", () =>
  runCleanupTest(
    Effect.gen(function* () {
      const { service, fs, worktree, submodule, child, command, setPolicy } =
        yield* submoduleCleanupFixture();
      setPolicy("tracked-changes");
      yield* fs.writeFileString(`${child}/tracked.txt`, "local edit\n");
      expect(
        (yield* service.runNow).entries.find((entry) => entry.path === worktree),
      ).toMatchObject({ outcome: "kept" });
      expect(yield* fs.readFileString(`${child}/tracked.txt`)).toBe("local edit\n");
      yield* fs.writeFileString(`${child}/tracked.txt`, "original\n");
      setPolicy("any-local-files");
      yield* fs.writeFileString(`${child}/.env`, "local secret\n");
      expect(
        (yield* service.runNow).entries.find((entry) => entry.path === worktree),
      ).toMatchObject({ outcome: "kept" });
      expect(yield* fs.readFileString(`${child}/.env`)).toBe("local secret\n");

      yield* fs.remove(`${child}/.env`);
      yield* command(submodule, ["submodule", "deinit", "child"]);
      yield* fs.writeFileString(`${child}/.env`, "secret after deinit\n");
      const report = yield* service.runNow;
      expect({
        outcome: report.entries.find((entry) => entry.path === worktree)?.outcome,
        contents: (yield* fs.exists(`${child}/.env`))
          ? yield* fs.readFileString(`${child}/.env`)
          : null,
      }).toEqual({ outcome: "kept", contents: "secret after deinit\n" });

      yield* fs.remove(`${child}/.env`);
      setPolicy("uncommitted-changes");
      yield* fs.writeFileString(`${child}/notes.txt`, "notes after deinit\n");
      const untrackedReport = yield* service.runNow;
      expect({
        outcome: untrackedReport.entries.find((entry) => entry.path === worktree)?.outcome,
        contents: (yield* fs.exists(`${child}/notes.txt`))
          ? yield* fs.readFileString(`${child}/notes.txt`)
          : null,
      }).toEqual({ outcome: "kept", contents: "notes after deinit\n" });
    }),
  ),
);

it.live("keeps unpushed submodule history after checkout and deinitialization", () =>
  runCleanupTest(
    Effect.gen(function* () {
      const { service, fs, worktree, submodule, child, command, recordSubmodules } =
        yield* submoduleCleanupFixture();
      yield* command(child, ["checkout", "-b", "local-only"]);
      yield* fs.writeFileString(`${child}/tracked.txt`, "unpublished work\n");
      yield* command(child, ["commit", "-am", "local work"]);
      const local = (yield* command(child, ["rev-parse", "HEAD"])).stdout.trim();
      yield* recordSubmodules();
      expect(
        (yield* service.runNow).entries.find((entry) => entry.path === worktree),
      ).toMatchObject({ outcome: "kept", reason: expect.stringContaining("remote-tracking") });
      expect(yield* fs.readFileString(`${child}/tracked.txt`)).toBe("unpublished work\n");

      yield* command(child, ["checkout", "main"]);
      yield* recordSubmodules();
      expect(
        (yield* service.runNow).entries.find((entry) => entry.path === worktree),
      ).toMatchObject({ outcome: "kept", reason: expect.stringContaining("remote-tracking") });
      const childGit = (yield* command(child, ["rev-parse", "--absolute-git-dir"])).stdout.trim();
      yield* command(submodule, ["submodule", "deinit", "child"]);
      expect(
        (yield* service.runNow).entries.find((entry) => entry.path === worktree),
      ).toMatchObject({ outcome: "kept", reason: expect.stringContaining("remote-tracking") });
      expect(
        (yield* command(worktree, [
          "--git-dir",
          childGit,
          "rev-parse",
          "refs/heads/local-only",
        ])).stdout.trim(),
      ).toBe(local);
      expect(
        (yield* command(worktree, ["--git-dir", childGit, "show", "local-only:tracked.txt"]))
          .stdout,
      ).toBe("unpublished work\n");
      yield* command(worktree, ["--git-dir", childGit, "branch", "-D", "local-only"]);
      expect(
        (yield* service.runNow).entries.find((entry) => entry.path === worktree),
      ).toMatchObject({ outcome: "kept", reason: expect.stringContaining("remote-tracking") });
      expect(
        (yield* command(worktree, ["--git-dir", childGit, "show", `${local}:tracked.txt`])).stdout,
      ).toBe("unpublished work\n");
    }),
  ),
);

describe("subagent worktree ownership", () => {
  it.effect.each([
    "child",
    "grandchild",
    "immediate",
    "active-parent",
    "recent-settle",
    "settle-grace",
    "recent-child-activity",
    "running-child",
    "pending-child",
    "running-parent",
    "pending-parent",
    "unsettled-child",
    "pinned-child",
    "fork",
    "missing-parent",
    "cycle",
  ] as const)("checks isolated subagent settlement (%s)", (scenario) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const fixture = yield* cleanupFixture({
        ...DEFAULT_SERVER_SETTINGS.storageCleanup,
        worktreeOnMerge: false,
        worktreeSettledAfterDays: scenario === "immediate" ? 0 : 8,
      });
      const root = shell({
        settledAt:
          scenario === "active-parent"
            ? null
            : scenario === "recent-settle" || scenario === "settle-grace"
              ? at(-30_000)
              : scenario === "immediate"
                ? at(-120_000)
                : at(-20 * DAY_MS),
        settledOverride: scenario === "active-parent" ? null : "settled",
        updatedAt: scenario === "settle-grace" ? at(-30_000) : at(-10 * DAY_MS),
      });
      const child = shell({
        id: ThreadId.make("child"),
        branch: "feature",
        worktreePath: fixture.worktree,
        lineage: {
          parentThreadId:
            scenario === "missing-parent"
              ? ThreadId.make("missing")
              : scenario === "cycle"
                ? ThreadId.make("child")
                : ["grandchild", "running-parent", "pending-parent"].includes(scenario)
                  ? ThreadId.make("middle")
                  : root.id,
          rootThreadId: root.id,
          relationshipToParent: scenario === "fork" ? "fork" : "subagent",
        },
        status: scenario === "running-child" ? "running" : "completed",
        pendingBackgroundTasks:
          scenario === "pending-child" ? [{ taskId: "task", kind: "command" }] : [],
        latestRunCompletedAt: scenario === "recent-child-activity" ? at(-2 * DAY_MS) : null,
        settledOverride: scenario === "unsettled-child" ? "active" : null,
        pinnedAt: scenario === "pinned-child" ? at(-DAY_MS) : null,
      });
      const middle = shell({
        id: ThreadId.make("middle"),
        status: scenario === "running-parent" ? "running" : "idle",
        pendingBackgroundTasks:
          scenario === "pending-parent" ? [{ taskId: "task", kind: "command" }] : [],
        lineage: {
          parentThreadId: root.id,
          rootThreadId: root.id,
          relationshipToParent: "subagent",
        },
      });
      fixture.setThreads([child, middle, root]);
      const report = yield* fixture.service.runNow;
      const removed = ["child", "grandchild", "immediate"].includes(scenario);
      expect(yield* fixture.fs.exists(fixture.worktree)).toBe(!removed);
      expect(report.entries[0]).toMatchObject({
        threadId: child.id,
        outcome: removed ? "removed" : "kept",
        reason: removed
          ? scenario === "immediate"
            ? "Settled for 0 days"
            : "Settled for 20 days"
          : scenario === "settle-grace"
            ? "Settled moments ago"
            : scenario === "recent-settle"
              ? "Settled for 0 of 8 days"
              : scenario === "recent-child-activity"
                ? "Settled for 2 of 8 days"
                : scenario === "running-child" || scenario === "pending-child"
                  ? "Thread is running or has pending work"
                  : "Not settled",
      });
    }).pipe(Effect.provide(cleanupTestLayer)),
  );

  it.effect.each(["merge", "squash"] as const)(
    "removes an isolated subagent worktree whose branch reached the default branch through its parent's merged pull request (%s)",
    (strategy) =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* cleanupFixture({
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          worktreeOnMerge: true,
          worktreeOnDelete: true,
          worktreeAfterDays: 30,
        });
        const { repo, worktree, command, fs } = fixture;
        const remote = yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-remote-" });
        yield* command(remote, ["init", "--bare", "-b", "main"]);
        yield* command(repo, ["remote", "add", "origin", remote]);
        yield* command(repo, ["push", "origin", "main"]);
        yield* fs.writeFileString(`${worktree}/tracked.txt`, "subagent work\n");
        yield* command(worktree, ["commit", "-am", "subagent work"]);
        // The parent merges the subagent's branch into its own and ships one pull request.
        yield* command(repo, ["branch", "parent-branch", "main"]);
        yield* command(repo, ["checkout", "parent-branch"]);
        yield* command(repo, ["merge", "--no-ff", "-m", "merge subagent", "feature"]);
        yield* command(repo, ["checkout", "main"]);
        if (strategy === "merge") {
          yield* command(repo, [
            "merge",
            "--no-ff",
            "-m",
            "merge parent pull request",
            "parent-branch",
          ]);
        } else {
          yield* command(repo, ["merge", "--squash", "parent-branch"]);
          yield* command(repo, ["commit", "-m", "squash parent pull request"]);
        }
        yield* command(repo, ["push", "origin", "main"]);
        const parentHead = (yield* command(repo, ["rev-parse", "parent-branch"])).stdout.trim();
        fixture.setBranchPullRequests({
          "parent-branch": {
            number: 7,
            title: "Parent work",
            url: "https://github.com/example/repo/pull/7",
            baseRef: "main",
            headRef: "parent-branch",
            headSha: parentHead,
            state: "merged",
            repositoryKey: null,
            updatedAt: "2026-06-08T12:00:00.000Z",
          } as GitManager.GitBranchPullRequest,
        });
        const parent = shell({
          branch: "parent-branch",
          status: "completed",
          settledAt: at(-DAY_MS),
          createdAt: at(-3 * DAY_MS),
          updatedAt: at(-DAY_MS),
        });
        const child = shell({
          id: ThreadId.make("child"),
          branch: "feature",
          worktreePath: worktree,
          status: "completed",
          createdAt: at(-3 * DAY_MS),
          latestRunCompletedAt: at(-2 * DAY_MS),
          updatedAt: at(-2 * DAY_MS),
          lineage: {
            parentThreadId: parent.id,
            rootThreadId: parent.id,
            relationshipToParent: "subagent",
          },
        });
        fixture.setThreads([child, parent]);

        const report = yield* fixture.service.runNow;
        expect(report.entries.find((entry) => entry.threadId === child.id)).toMatchObject({
          outcome: "removed",
        });
        expect(yield* fs.exists(worktree)).toBe(false);
      }).pipe(Effect.provide(cleanupTestLayer)),
  );

  it.effect(
    "removes a detached review worktree whose commit is the head of a squash-merged pull request with its branch deleted",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* cleanupFixture({
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          worktreeOnMerge: true,
          worktreeOnDelete: true,
          worktreeAfterDays: 30,
        });
        const { repo, worktree, command, fs } = fixture;
        const remote = yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-remote-" });
        yield* command(remote, ["init", "--bare", "-b", "main"]);
        yield* command(repo, ["remote", "add", "origin", remote]);
        yield* command(repo, ["push", "origin", "main"]);
        // Someone else's pull request branch, with two commits so the squash has its own patch id.
        yield* command(repo, ["branch", "pr-branch", "main"]);
        yield* command(repo, ["checkout", "pr-branch"]);
        yield* fs.writeFileString(`${repo}/tracked.txt`, "first\n");
        yield* command(repo, ["commit", "-am", "first"]);
        yield* fs.writeFileString(`${repo}/tracked.txt`, "second\n");
        yield* command(repo, ["commit", "-am", "second"]);
        yield* command(repo, ["push", "origin", "pr-branch"]);
        const prHead = (yield* command(repo, ["rev-parse", "pr-branch"])).stdout.trim();
        // The review worktree checks out the pull request head detached.
        yield* command(worktree, ["checkout", "--detach", prHead]);
        yield* command(repo, ["checkout", "main"]);
        yield* command(repo, ["branch", "-D", "feature"]);
        yield* command(repo, ["merge", "--squash", "pr-branch"]);
        yield* command(repo, ["commit", "-m", "squash pull request"]);
        yield* command(repo, ["push", "origin", "main"]);
        yield* command(repo, ["branch", "-D", "pr-branch"]);
        yield* command(repo, ["push", "origin", "--delete", "pr-branch"]);
        yield* command(repo, ["fetch", "--prune", "origin"]);
        fixture.setBranchPullRequests({
          "pr-branch": {
            number: 7,
            title: "Reviewed work",
            url: "https://github.com/example/repo/pull/7",
            baseRef: "main",
            headRef: "pr-branch",
            headSha: prHead,
            state: "merged",
            repositoryKey: null,
            updatedAt: "2026-06-08T12:00:00.000Z",
          } as GitManager.GitBranchPullRequest,
        });
        fixture.setThreads([
          shell({
            branch: "t3/review-pr-branch",
            worktreePath: worktree,
            status: "completed",
            settledAt: at(-DAY_MS),
            createdAt: at(-3 * DAY_MS),
            updatedAt: at(-DAY_MS),
          }),
        ]);

        const report = yield* fixture.service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome: "removed" });
        expect(yield* fs.exists(worktree)).toBe(false);
      }).pipe(Effect.provide(cleanupTestLayer)),
  );

  it.effect.each([
    "parent-unsettled",
    "parent-resettled",
    "child-unsettled",
    "intermediate-running",
    "intermediate-pending",
  ] as const)("cancels inherited settlement during measurement (%s)", (change) =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* pausedMeasurementFixture({
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          worktreeSettledAfterDays: 0,
        });
        const root = shell({ settledAt: at(-20 * DAY_MS), settledOverride: "settled" });
        const middle = shell({
          id: ThreadId.make("middle"),
          lineage: {
            parentThreadId: root.id,
            rootThreadId: root.id,
            relationshipToParent: "subagent",
          },
        });
        const child = shell({
          id: ThreadId.make("child"),
          branch: "feature",
          worktreePath: fixture.worktree,
          lineage: {
            parentThreadId: middle.id,
            rootThreadId: root.id,
            relationshipToParent: "subagent",
          },
        });
        fixture.setThreads([child, middle, root]);
        const run = yield* fixture.service.runNow.pipe(Effect.forkChild);
        yield* Deferred.await(fixture.measuring);
        fixture.setThreads([
          { ...child, settledOverride: change === "child-unsettled" ? "active" : null },
          {
            ...middle,
            status: change === "intermediate-running" ? "running" : "idle",
            pendingBackgroundTasks:
              change === "intermediate-pending" ? [{ taskId: "task", kind: "command" }] : [],
          },
          change === "child-unsettled" || change.startsWith("intermediate-")
            ? root
            : {
                ...root,
                settledAt: change === "parent-resettled" ? at(0) : null,
                settledOverride: change === "parent-resettled" ? "settled" : "active",
                updatedAt: at(0),
              },
        ]);
        yield* Deferred.succeed(fixture.resume, undefined);
        expect((yield* Fiber.join(run)).entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Parent settlement changed since check",
        });
        expect(yield* fixture.fs.exists(fixture.worktree)).toBe(true);
      }),
    ),
  );

  it.effect.each([
    "idle",
    "grandchild",
    "branchless",
    "branchless-running",
    "null-branch",
    "stale-branch",
    "isolated-owner",
    "fork-owner",
    "missing-parent",
    "cycle",
    "two-tops",
    "wrong-root",
    "running",
    "pending",
    "unrelated",
    "fork",
    "side-chat",
    "recent-activity",
    "recent-inactive",
    "recent-grace",
    "recent-settle",
    "child-settled-now",
    "child-settled-only",
  ] as const)("checks the whole owner group (%s)", (scenario) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const fixture = yield* cleanupFixture();
      fixture.setSettings({
        storageCleanup: {
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          worktreeOnMerge: false,
          worktreeSettledAfterDays: scenario === "recent-inactive" ? null : 8,
          worktreeAfterDays: scenario === "recent-inactive" ? 8 : null,
        },
      });
      const root = shell({
        branch: ["branchless", "branchless-running"].includes(scenario) ? null : "feature",
        worktreePath: fixture.worktree,
        settledAt: scenario === "child-settled-only" ? null : at(-20 * DAY_MS),
        ...(scenario === "isolated-owner" || scenario === "fork-owner"
          ? {
              lineage: {
                parentThreadId: ThreadId.make("ancestor"),
                rootThreadId: ThreadId.make("ancestor"),
                relationshipToParent:
                  scenario === "fork-owner" ? ("fork" as const) : ("subagent" as const),
              },
            }
          : {}),
      });
      const child = shell({
        id: ThreadId.make("child"),
        branch:
          scenario === "null-branch"
            ? null
            : scenario === "stale-branch"
              ? "t3/15a6e5ae"
              : "feature",
        worktreePath: fixture.worktree,
        lineage: {
          parentThreadId:
            scenario === "missing-parent"
              ? ThreadId.make("missing")
              : scenario === "cycle"
                ? ThreadId.make("child")
                : scenario === "two-tops"
                  ? null
                  : root.id,
          rootThreadId:
            scenario === "wrong-root" ? ThreadId.make("other-root") : root.lineage.rootThreadId,
          relationshipToParent:
            scenario === "fork" || scenario === "side-chat"
              ? "fork"
              : scenario === "unrelated"
                ? null
                : "subagent",
          ...(scenario === "side-chat" ? { sideChat: true } : {}),
        },
        status: ["running", "branchless-running"].includes(scenario) ? "running" : "completed",
        pendingBackgroundTasks: scenario === "pending" ? [{ taskId: "task", kind: "command" }] : [],
        latestRunCompletedAt:
          scenario === "recent-activity" || scenario === "recent-inactive"
            ? at(-2 * DAY_MS)
            : scenario === "recent-grace"
              ? at(-30_000)
              : null,
        settledAt: scenario === "child-settled-only" ? at(-20 * DAY_MS) : null,
      });
      const grandchild = {
        ...child,
        id: ThreadId.make("grandchild"),
        lineage: { ...child.lineage, parentThreadId: child.id },
      };
      fixture.setThreads(
        scenario === "grandchild"
          ? [grandchild, child, root]
          : scenario === "isolated-owner" || scenario === "fork-owner"
            ? [child, root, shell({ id: ThreadId.make("ancestor") })]
            : [child, root],
      );
      if (scenario === "recent-settle" || scenario === "child-settled-now")
        fixture.setThreads([
          {
            ...child,
            settledAt: scenario === "recent-settle" ? at(0) : at(-20 * DAY_MS),
            updatedAt: at(0),
          },
          root,
        ]);
      const report = yield* fixture.service.runNow;
      const removed = ["idle", "grandchild", "isolated-owner", "fork-owner", "side-chat"].includes(
        scenario,
      );
      const shared = [
        "unrelated",
        "fork",
        "missing-parent",
        "cycle",
        "two-tops",
        "wrong-root",
      ].includes(scenario);
      expect(yield* fixture.fs.exists(fixture.worktree)).toBe(!removed);
      expect(report.entries[0]).toMatchObject({
        threadId: shared ? child.id : root.id,
        outcome: removed ? "removed" : "kept",
        reason: removed
          ? "Settled for 20 days"
          : ["running", "pending", "branchless-running"].includes(scenario)
            ? "Thread is running or has pending work"
            : shared
              ? "Shared by 2 threads"
              : scenario === "null-branch" || scenario === "stale-branch"
                ? "A subagent thread's branch differs from this worktree's branch"
                : scenario === "recent-activity"
                  ? "Settled for 2 of 8 days"
                  : scenario === "recent-inactive"
                    ? "Inactive for 2 of 8 days"
                    : ["recent-grace", "recent-settle", "child-settled-now"].includes(scenario)
                      ? "Settled moments ago"
                      : scenario === "branchless"
                        ? "Thread has no branch"
                        : "Not settled",
      });
    }).pipe(Effect.provide(cleanupTestLayer)),
  );

  it.effect.each([
    "running",
    "pending",
    "activity",
    "unrelated",
    "settled",
    "resettled",
    "null-branch",
    "stale-branch",
  ] as const)("cancels removal when a child changes during measurement (%s)", (change) =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* pausedMeasurementFixture();
        const root = shell({ branch: "feature", worktreePath: fixture.worktree });
        const child = {
          ...root,
          id: ThreadId.make("child"),
          settledAt: change === "resettled" ? at(-20 * DAY_MS) : null,
          lineage: {
            parentThreadId: root.id,
            rootThreadId: root.id,
            relationshipToParent: "subagent" as const,
          },
        };
        fixture.setThreads([child, root]);
        const run = yield* fixture.service.runNow.pipe(Effect.forkChild);
        yield* Deferred.await(fixture.measuring);
        fixture.setThreads([
          root,
          {
            ...child,
            branch:
              change === "null-branch"
                ? null
                : change === "stale-branch"
                  ? "t3/15a6e5ae"
                  : child.branch,
            settledAt: change === "settled" ? at(-20 * DAY_MS) : child.settledAt,
            updatedAt: change === "settled" || change === "resettled" ? at(0) : child.updatedAt,
            status: change === "running" ? "running" : "idle",
            pendingBackgroundTasks:
              change === "pending" ? [{ taskId: "task", kind: "command" }] : [],
            latestRunCompletedAt: change === "activity" ? at(-DAY_MS) : null,
          },
          ...(change === "unrelated" ? [shell({ ...root, id: ThreadId.make("other") })] : []),
        ]);
        yield* Deferred.succeed(fixture.resume, undefined);
        expect((yield* Fiber.join(run)).entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Thread activity or shared worktree changed since check",
        });
        expect(yield* fixture.fs.exists(fixture.worktree)).toBe(true);
      }),
    ),
  );
});

describe("deleted thread worktrees", () => {
  const parent = (worktreePath: string) =>
    shell({ branch: "feature", worktreePath, deletedAt: at(-DAY_MS) });
  // Deleting the parent leaves its native subagent thread in the projection.
  const subagent = (
    owner: OrchestrationV2ThreadShell,
    overrides: Partial<OrchestrationV2ThreadShell> = {},
  ) =>
    shell({
      id: ThreadId.make("child"),
      title: "Subagent",
      branch: "feature",
      worktreePath: owner.worktreePath,
      status: "completed",
      createdBy: "agent",
      creationSource: "provider",
      lineage: {
        rootThreadId: owner.id,
        parentThreadId: owner.id,
        relationshipToParent: "subagent",
      },
      ...overrides,
    });

  it.effect.each(["no subagents", "native subagent", "a live thread in a subdirectory"] as const)(
    "cleans up a deleted thread's worktree with %s",
    (scenario) =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* cleanupFixture({
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          worktreeAfterDays: null,
          worktreeOnDelete: true,
        });
        const owner = parent(fixture.worktree);
        fixture.setDeletedThreads([owner]);
        const shared = scenario === "a live thread in a subdirectory";
        if (shared) {
          const checkoutPath = `${fixture.worktree}/packages/app`;
          yield* fixture.fs.makeDirectory(checkoutPath, { recursive: true });
          yield* fixture.fs.writeFileString(`${checkoutPath}/app.txt`, "app\n");
          yield* fixture.command(fixture.worktree, ["add", "packages/app"]);
          yield* fixture.command(fixture.worktree, ["commit", "-m", "add app"]);
          const id = ThreadId.make("subdirectory-thread");
          fixture.setThreads([
            shell({
              id,
              worktreePath: checkoutPath,
              lineage: { rootThreadId: id, parentThreadId: null, relationshipToParent: null },
            }),
          ]);
        } else {
          fixture.setThreads(scenario === "native subagent" ? [subagent(owner)] : []);
        }
        const report = yield* fixture.service.runNow;
        expect(report.entries.find((entry) => entry.threadId === owner.id)).toMatchObject({
          outcome: shared ? "kept" : "removed",
          reason: shared ? "Shared by 2 threads" : "Thread was deleted",
        });
        expect(yield* fixture.fs.exists(fixture.worktree)).toBe(shared);
      }).pipe(Effect.provide(cleanupTestLayer)),
  );

  // Releases one stopped-session event after the startup sweep and returns the snapshot reads it caused.
  const stopSessionAfterStartupSweep = (
    fixture: Effect.Success<ReturnType<typeof cleanupFixture>>,
    threadId: ThreadId,
    beforeStop: Effect.Effect<void> = Effect.void,
    cwd = fixture.worktree,
  ) =>
    Effect.gen(function* () {
      const startupSwept = yield* Deferred.make<void>();
      const delivered = yield* Deferred.make<void>();
      const stopped: OrchestrationV2DomainEvent = {
        id: EventId.make("event:session-stopped"),
        type: "provider-session.updated",
        threadId,
        occurredAt: at(0),
        payload: {
          id: ProviderSessionId.make("session-1"),
          driver: ProviderDriverKind.make("codex"),
          providerInstanceId: ProviderInstanceId.make("codex"),
          status: "stopped",
          cwd,
          model: null,
          capabilities: CodexProviderCapabilitiesV2,
          createdAt: at(-DAY_MS),
          updatedAt: at(0),
          lastError: null,
        },
      };
      yield* fixture.activate(
        Stream.fromEffect(Deferred.await(startupSwept)).pipe(
          Stream.flatMap(() => Stream.make(stopped)),
          Stream.concat(
            Stream.fromEffect(Deferred.succeed(delivered, undefined)).pipe(Stream.drain),
          ),
        ),
      );
      yield* fixture.service.reports.pipe(
        Stream.filter((report) => report !== null),
        Stream.take(1),
        Stream.runDrain,
      );
      yield* fixture.service.drain;
      yield* beforeStop;
      const readsBefore = fixture.snapshotReads();
      yield* Deferred.succeed(startupSwept, undefined);
      yield* Deferred.await(delivered);
      yield* fixture.service.drain;
      return fixture.snapshotReads() - readsBefore;
    });

  it.effect("does not sweep when a live thread's session stops and no deleted worktree waits", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const fixture = yield* cleanupFixture();
      const reads = yield* stopSessionAfterStartupSweep(fixture, ThreadId.make("thread-1"));
      expect(reads, "a live thread's stopped session re-read every thread").toBe(0);
    }).pipe(Effect.provide(cleanupTestLayer)),
  );

  it.effect("removes a deleted No project thread's scratch folder", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const fixture = yield* cleanupFixture({
        ...DEFAULT_SERVER_SETTINGS.storageCleanup,
        worktreeAfterDays: null,
        worktreeOnDelete: true,
        worktreeKeepWhen: "tracked-changes",
      });
      const scratchRoot = `${fixture.config.baseDir}/scratch`;
      const folder = `${scratchRoot}/quiet-otter`;
      yield* fixture.fs.makeDirectory(folder, { recursive: true });
      yield* fixture.fs.writeFileString(`${folder}/notes.md`, "scratch\n");
      fixture.setProjectRoots([scratchRoot]);
      fixture.setStoredWorktreePaths([]);
      fixture.setThreads([]);
      fixture.setDeletedThreads([
        shell({ worktreePath: folder, branch: null, deletedAt: at(-DAY_MS) }),
      ]);
      const report = yield* fixture.service.runNow;
      expect(report.entries).toEqual([
        expect.objectContaining({ path: folder, outcome: "removed" }),
      ]);
      expect(yield* fixture.fs.exists(folder)).toBe(false);
    }).pipe(Effect.provide(cleanupTestLayer)),
  );

  it.effect("removes a deleted thread's worktree once its session stops", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const fixture = yield* cleanupFixture({
        ...DEFAULT_SERVER_SETTINGS.storageCleanup,
        worktreeAfterDays: null,
        worktreeOnDelete: true,
      });
      const owner = parent(fixture.worktree);
      fixture.setDeletedThreads([owner]);
      fixture.setThreads([]);
      fixture.setOpenSessionCwd(fixture.worktree);
      const reads = yield* stopSessionAfterStartupSweep(
        fixture,
        owner.id,
        Effect.sync(() => fixture.setSessionLive(false)),
      );
      expect(reads).toBeGreaterThan(0);
      expect(yield* fixture.fs.exists(fixture.worktree)).toBe(false);
    }).pipe(Effect.provide(cleanupTestLayer)),
  );

  it.effect("waits out the settle grace of a subagent that just settled", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const fixture = yield* cleanupFixture({
        ...DEFAULT_SERVER_SETTINGS.storageCleanup,
        worktreeAfterDays: null,
        worktreeOnDelete: true,
      });
      const owner = parent(fixture.worktree);
      fixture.setDeletedThreads([owner]);
      fixture.setThreads([subagent(owner, { settledAt: at(0), updatedAt: at(0) })]);
      const report = yield* fixture.service.runNow;
      expect(report.entries[0]).toMatchObject({
        threadId: owner.id,
        outcome: "kept",
        reason: "Settled moments ago",
      });
      expect(yield* fixture.fs.exists(fixture.worktree)).toBe(true);
    }).pipe(Effect.provide(cleanupTestLayer)),
  );
});

describe("orphan worktree reports", () => {
  it.live.each(["nested", "direct", "annexed"] as const)(
    "reports a linked orphan's size without removing its files (%s)",
    (location) =>
      runCleanupTest(
        Effect.gen(function* () {
          const fixture = yield* cleanupFixture();
          fixture.setThreads([]);
          const orphan = `${fixture.config.worktreesDir}/${location === "nested" ? "repository/" : ""}orphan`;
          yield* fixture.command(fixture.repo, ["worktree", "add", "-b", "orphan", orphan]);
          if (location === "annexed") yield* annexWorktree(fixture, orphan);
          const sizes = yield* Effect.forEach(
            // Links are not measured, and the annexed `.git` is one.
            (yield* fixture.fs.readDirectory(orphan)).filter(
              (name) => location !== "annexed" || name !== ".git",
            ),
            (name) => allocatedBytes(fixture.fs, `${orphan}/${name}`),
          );
          const outside = yield* fixture.fs.makeTempDirectoryScoped();
          yield* fixture.fs.writeFileString(`${outside}/external`, "outside data");
          yield* fixture.fs.symlink(outside, `${orphan}/linked-directory`);
          yield* fixture.fs.symlink(`${outside}/missing`, `${orphan}/dangling-link`);
          yield* fixture.fs.utimes(orphan, 1, 1);
          const report = yield* fixture.service.runNow;
          expect(report.entries).toEqual([
            {
              kind: "worktree",
              outcome: "kept",
              reason: "No thread uses this worktree",
              path: orphan,
              projectPath: null,
              threadId: null,
              threadTitle: null,
              bytes: sizes.reduce((sum, size) => sum + size, 0),
              files: null,
            },
          ]);
          expect(report.bytesFreed).toBe(0);
          expect(yield* fixture.fs.readFileString(`${orphan}/tracked.txt`)).toBe("original\n");
          expect(yield* fixture.fs.readFileString(`${outside}/external`)).toBe("outside data");
          expect(
            (yield* fixture.command(orphan, ["rev-parse", "--is-inside-work-tree"])).stdout.trim(),
          ).toBe("true");
        }),
      ),
  );

  it.live("uses the worktree-path index and tolerates malformed payloads", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        let query = "";
        const fixture = yield* cleanupFixture(
          undefined,
          new Proxy(sql, {
            apply(target, thisArg, args) {
              const text = args[0].join("");
              if (text.includes("SELECT DISTINCT") && text.includes('AS "worktreePath"'))
                query = text;
              return Reflect.apply(target, thisArg, args);
            },
          }),
        );
        const timestamp = DateTime.formatIso(at(0));
        for (const [id, payload] of [
          ["referenced", JSON.stringify({ worktreePath: fixture.worktree })],
          ["malformed", "{not-json"],
        ] as const) {
          yield* sql`
            INSERT INTO orchestration_v2_projection_threads
              (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
               created_at, updated_at, archived_at, payload_json)
            VALUES (${id}, 'project-1', ${id}, 'codex', 'full-access', 'default',
                    ${timestamp}, ${timestamp}, ${timestamp}, ${payload})
          `;
        }
        fixture.setThreads([]);
        yield* fixture.fs.utimes(fixture.worktree, 1, 1);
        const orphan = `${fixture.config.worktreesDir}/repository/orphan`;
        yield* fixture.fs.makeDirectory(orphan, { recursive: true });
        yield* fixture.fs.utimes(orphan, 1, 1);
        const report = yield* fixture.service.runNow;
        expect(report.counts.failed).toBe(0);
        expect(
          report.entries
            .filter((entry) => entry.kind === "worktree" && entry.threadId === null)
            .map((entry) => entry.path),
        ).toEqual([orphan]);
        const plan = yield* sql.unsafe<{ detail: string }>(`EXPLAIN QUERY PLAN ${query}`);
        const details = plan.map((row) => row.detail).join("\n");
        expect(details).toContain(
          "USING COVERING INDEX orchestration_v2_projection_threads_worktree_path_idx",
        );
        expect(details).not.toContain("TEMP B-TREE");
      }).pipe(Effect.provide(Sqlite.layerMemory)),
    ),
  );

  it.live.each([
    { home: "an installed", worktreeHome: false, customFolderOutcome: "removed" },
    { home: "a git worktree's dev", worktreeHome: true, customFolderOutcome: "kept" },
  ] as const)(
    "on $home home, a custom worktrees folder ends $customFolderOutcome",
    ({ worktreeHome, customFolderOutcome }) =>
      runCleanupTest(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const config = yield* ServerConfig.ServerConfig;
          const checkout = yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-dev-checkout-" });
          yield* fs.writeFileString(`${checkout}/.git`, "gitdir: /repo/.git/worktrees/dev\n");
          const baseDir = worktreeHome ? `${checkout}/.t3` : config.baseDir;
          const fixture = yield* cleanupFixture().pipe(
            Effect.provideService(ServerConfig.ServerConfig, {
              ...config,
              baseDir,
              worktreesDir: `${baseDir}/worktrees`,
            }),
          );
          const customFolder = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-real-worktrees-" }),
          );
          const realWorktree = `${customFolder}/seeded`;
          yield* fixture.command(fixture.repo, ["worktree", "add", "-b", "seeded", realWorktree]);
          fixture.setSettings({ worktreesDirectory: customFolder });
          fixture.setThreads([
            shell({ branch: "feature", worktreePath: fixture.worktree }),
            shell({
              id: ThreadId.make("seeded"),
              lineage: {
                rootThreadId: ThreadId.make("seeded"),
                parentThreadId: null,
                relationshipToParent: null,
              },
              branch: "seeded",
              worktreePath: realWorktree,
            }),
          ]);

          const { entries } = yield* fixture.service.runNow;

          expect(entries.find((entry) => entry.path === realWorktree)?.outcome).toBe(
            customFolderOutcome,
          );
          expect(yield* fs.exists(realWorktree)).toBe(customFolderOutcome === "kept");
          expect(yield* fs.exists(fixture.worktree)).toBe(false);
        }),
      ),
  );

  it.live.each([["win32", "cwd"]] as const)(
    "matches a terminal at the worktree root with host casing rules (%s, %s)",
    ([platform, field]) =>
      runCleanupTest(
        Effect.gen(function* () {
          const fixture = yield* cleanupFixture().pipe(
            Effect.provideService(HostProcess.Platform, platform),
          );
          const upper = fixture.worktree.toUpperCase();
          yield* fixture.openTerminal(
            field === "cwd"
              ? { cwd: upper, worktreePath: null }
              : { cwd: fixture.repo, worktreePath: upper },
          );
          const report = yield* fixture.service.runNow;
          expect(report.entries[0]).toMatchObject(
            platform === "win32"
              ? { outcome: "kept", reason: "Open terminal" }
              : { outcome: "removed" },
          );
        }),
      ),
  );

  it.live("keeps a worktree while its thread's settle script is queued", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const fixture = yield* cleanupFixture();
        fixture.setPendingSettleScripts([shell().id]);
        expect((yield* fixture.service.runNow).entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Settle script is queued",
        });
        fixture.setPendingSettleScripts([]);
        expect((yield* fixture.service.runNow).entries[0]).toMatchObject({ outcome: "removed" });
      }),
    ),
  );
});

describe("storage cleanup reports and local file policies", () => {
  it.effect("automatically removes an eligible archived thread checkout", () =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* cleanupFixture();
        fixture.setThreads([
          shell({
            branch: "feature",
            worktreePath: fixture.worktree,
            archivedAt: at(-DAY_MS),
          }),
        ]);
        yield* fixture.activate(Stream.empty);
        const [report] = yield* fixture.service.reports.pipe(
          Stream.filter((report) => report !== null),
          Stream.take(1),
          Stream.runCollect,
        );
        yield* fixture.service.drain;
        expect(report).toMatchObject({
          trigger: "automatic",
          counts: { removed: 1, kept: 0, failed: 0 },
          entries: [
            {
              threadId: "thread-1",
              path: fixture.worktree,
              outcome: "removed",
              reason: "Inactive for 30 days",
            },
          ],
        });
        expect(yield* fixture.fs.exists(fixture.worktree)).toBe(false);
      }),
    ),
  );
  it.effect("removes an idle No project thread's scratch folder past the retention", () =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* cleanupFixture();
        const scratchRoot = `${fixture.config.baseDir}/scratch`;
        const folder = `${scratchRoot}/quiet-otter`;
        yield* fixture.fs.makeDirectory(folder, { recursive: true });
        yield* fixture.fs.writeFileString(`${folder}/notes.md`, "scratch\n");
        fixture.setProjectRoots([scratchRoot]);
        fixture.setStoredWorktreePaths([]);
        // Only this rule lets cleanup delete untracked files, which is all a scratch folder has.
        fixture.setPolicy("tracked-changes");
        fixture.setThreads([
          shell({ worktreePath: folder, settledAt: at(-20 * DAY_MS), status: "completed" }),
        ]);
        const report = yield* fixture.service.runNow;
        expect(report.entries).toEqual([
          expect.objectContaining({ path: folder, outcome: "removed" }),
        ]);
        expect(yield* fixture.fs.exists(folder)).toBe(false);
      }),
    ),
  );
  it.effect.each([
    {
      name: "a Git repository in a subfolder",
      policy: "tracked-changes",
      repository: "clone/.git",
      reason: "Contains a nested Git repository",
    },
    { name: "files under the default keep rule", reason: "Has local files (notes.md)" },
    {
      name: "a scheduled task",
      policy: "tracked-changes",
      scheduled: true,
      reason: "Thread has a scheduled task",
    },
  ] as const)(
    "keeps an idle No project thread's scratch folder with $name",
    ({
      policy,
      repository,
      scheduled,
      reason,
    }: {
      readonly policy?: WorktreeKeepWhen;
      readonly repository?: string;
      readonly scheduled?: boolean;
      readonly reason: string;
    }) =>
      runCleanupTest(
        Effect.gen(function* () {
          yield* TestClock.setTime(NOW_MS);
          const fixture = yield* cleanupFixture();
          const scratchRoot = `${fixture.config.baseDir}/scratch`;
          const folder = `${scratchRoot}/quiet-otter`;
          yield* fixture.fs.makeDirectory(
            repository === undefined ? folder : `${folder}/${repository}`,
            { recursive: true },
          );
          yield* fixture.fs.writeFileString(`${folder}/notes.md`, "scratch\n");
          // No thread owns this one, so it is listed and never removed.
          const leftover = `${scratchRoot}/leftover`;
          yield* fixture.fs.makeDirectory(leftover);
          yield* fixture.fs.utimes(leftover, 1, 1);
          fixture.setProjectRoots([scratchRoot]);
          fixture.setStoredWorktreePaths([]);
          if (policy !== undefined) fixture.setPolicy(policy);
          if (scheduled) fixture.setScheduledThreadIds(["thread-1"]);
          fixture.setThreads([
            shell({ worktreePath: folder, settledAt: at(-20 * DAY_MS), status: "completed" }),
          ]);
          const report = yield* fixture.service.runNow;
          expect(
            report.entries.map(({ path, outcome, reason }) => ({ path, outcome, reason })),
          ).toEqual([
            { path: leftover, outcome: "kept", reason: "No thread uses this folder" },
            { path: folder, outcome: "kept", reason },
          ]);
          expect(yield* fixture.fs.exists(`${folder}/notes.md`)).toBe(true);
        }),
      ),
  );
  it.effect("keeps a thread's worktree folder that lost its .git link", () =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* cleanupFixture();
        fixture.setThreads([
          shell({ branch: "feature", worktreePath: fixture.worktree, archivedAt: at(-DAY_MS) }),
        ]);
        yield* fixture.fs.remove(`${fixture.worktree}/.git`);
        yield* fixture.fs.makeDirectory(`${fixture.worktree}/node_modules`);
        const report = yield* fixture.service.runNow;
        expect(report.entries).toEqual([
          expect.objectContaining({ path: fixture.worktree, outcome: "kept" }),
        ]);
        expect(yield* fixture.fs.exists(`${fixture.worktree}/node_modules`)).toBe(true);
      }),
    ),
  );
  it.live.each([
    ["before-check", "stored"],
    ["while-measuring", "stored"],
    ["before-check", "symlinked parent"],
    ["while-measuring", "symlinked parent"],
  ] as const)(
    "keeps a worktree protected by a missing project root (%s, %s spelling)",
    ([timing, spelling]) =>
      runCleanupTest(
        Effect.gen(function* () {
          const fixture = yield* pausedMeasurementFixture();
          let worktree = fixture.worktree;
          if (spelling === "symlinked parent") {
            const linkedParent = `${yield* fixture.fs.makeTempDirectoryScoped({ prefix: "cleanup-link-" })}/worktrees`;
            yield* fixture.fs.symlink(fixture.config.worktreesDir, linkedParent);
            worktree = `${linkedParent}/feature`;
            fixture.setThreads([shell({ branch: "feature", worktreePath: worktree })]);
          }
          if (timing === "before-check")
            fixture.setProjectRoots([fixture.repo, `${worktree}/removed-checkout`]);
          const cleanup = yield* fixture.service.runNow.pipe(Effect.forkChild);
          if (timing === "while-measuring") {
            yield* Deferred.await(fixture.measuring);
            fixture.setProjectRoots([fixture.repo, `${worktree}/removed-checkout`]);
          }
          yield* Deferred.succeed(fixture.resume, undefined);
          const report = yield* Fiber.join(cleanup);
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Contains a project checkout",
          });
          expect(yield* fixture.fs.readFileString(`${fixture.worktree}/tracked.txt`)).toBe(
            "original\n",
          );
        }),
      ),
  );
  // An agent can write this manifest. Statting its store sent the Windows
  // user's NTLM credentials to attacker.test during a background sweep.
  it.live.each([
    { storeDir: "\\\\attacker.test\\s" },
    { storeDir: "/local/store", virtualStoreDir: "//attacker.test/s" },
  ])("never stats a network pnpm store %o", (manifest) =>
    runCleanupTest(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const statted: Array<string> = [];
        const { service, worktree, setPolicy } = yield* cleanupFixture().pipe(
          Effect.provideService(FileSystem.FileSystem, {
            ...fs,
            stat: (target) => {
              statted.push(target);
              return fs.stat(target);
            },
          }),
        );
        setPolicy("tracked-changes");
        yield* fs.makeDirectory(`${worktree}/node_modules`);
        yield* fs.writeFileString(
          `${worktree}/node_modules/.modules.yaml`,
          JSON.stringify(manifest),
        );
        expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "removed" });
        expect(statted.filter((target) => target.includes("attacker.test"))).toEqual([]);
      }),
    ),
  );
  it.live("never probes a WSL share", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const sql = yield* SqlClient.SqlClient;
        const wslRoot = "\\\\wsl.localhost\\Ubuntu\\home\\dev\\app";
        const probed: Array<string> = [];
        const probe = <A>(target: string, result: A) =>
          Effect.sync(() => {
            probed.push(target);
            return result;
          });
        const { service, repo, setProjectRoots } = yield* cleanupFixture(undefined, sql).pipe(
          Effect.provideService(FileSystem.FileSystem, {
            ...fs,
            exists: (target) =>
              target.includes("wsl.localhost") ? probe(target, false) : fs.exists(target),
            realPath: (target) =>
              target.includes("wsl.localhost") ? probe(target, target) : fs.realPath(target),
          }),
        );
        setProjectRoots([repo, wslRoot]);
        const timestamp = DateTime.formatIso(at(0));
        yield* sql`INSERT INTO projection_projects ${sql.insert({
          project_id: "project-wsl",
          title: "app",
          workspace_root: wslRoot,
          scripts_json: "[]",
          created_at: timestamp,
          updated_at: timestamp,
          deleted_at: timestamp,
        })}`;
        yield* sql`INSERT INTO orchestration_v2_projection_threads ${sql.insert({
          thread_id: "thread-wsl",
          project_id: "project-wsl",
          title: "app",
          default_provider: "codex",
          runtime_mode: "full-access",
          interaction_mode: "default",
          created_at: timestamp,
          updated_at: timestamp,
          deleted_at: timestamp,
          payload_json: JSON.stringify(
            shell({
              id: ThreadId.make("thread-wsl"),
              branch: "wsl-feature",
              worktreePath: `${wslRoot}-worktree`,
            }),
          ),
        })}`;
        yield* sql`INSERT INTO orchestration_v2_projection_provider_sessions ${sql.insert({
          provider_session_id: "session-wsl",
          provider: "codex",
          status: "error",
          updated_at: timestamp,
          payload_json: JSON.stringify({
            id: "session-wsl",
            driver: "codex",
            providerInstanceId: "codex",
            status: "error",
            cwd: wslRoot,
            model: null,
            capabilities: CodexProviderCapabilitiesV2,
            createdAt: timestamp,
            updatedAt: timestamp,
            lastError: null,
          }),
        })}`;
        expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "removed" });
        expect(probed).toEqual([]);
      }).pipe(Effect.provide(Sqlite.layerMemory)),
    ),
  );
  it.effect.each([
    { days: 8, reason: "Inactive for 1 of 8 days" },
    { days: 1, reason: "Inactive for 1 of 1 day" },
    { days: null, reason: "No rules apply" },
  ])("keeps an ineligible age/delete-only worktree without Git ($days)", ({ days, reason }) =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* cleanupFixture({
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          worktreeOnMerge: false,
          worktreeAfterDays: days,
          worktreeOnDelete: true,
        });
        fixture.setThreads([
          shell({
            branch: "feature",
            worktreePath: fixture.worktree,
            latestUserMessageAt: at(-DAY_MS),
          }),
        ]);
        yield* fixture.fs.writeFileString(`${fixture.worktree}/tracked.txt`, "local edit\n");
        const report = yield* fixture.service.runNow;
        expect(report.entries[0]).toMatchObject({
          outcome: "kept",
          reason,
          bytes: null,
        });
        expect(fixture.gitInspections()).toBe(0);
        expect(yield* fixture.fs.exists(fixture.worktree)).toBe(true);
      }),
    ),
  );
  it.live("lets a turn acquire the checkout during accounting and protects its new activity", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const fixture = yield* pausedMeasurementFixture();
        const cleanup = yield* fixture.service.runNow.pipe(Effect.forkChild);
        yield* Deferred.await(fixture.measuring);
        yield* withWorkspaceLease(
          fixture.worktree,
          Effect.sync(() => {
            fixture.setThreads([
              shell({
                branch: "feature",
                worktreePath: fixture.worktree,
                status: "running",
              }),
            ]);
          }),
        );
        yield* Deferred.succeed(fixture.resume, undefined);
        const report = yield* Fiber.join(cleanup);
        expect(report.entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Thread activity or shared worktree changed since check",
          bytes: null,
        });
        expect(yield* fixture.fs.exists(fixture.worktree)).toBe(true);
      }),
    ),
  );
  it.live("keeps a worktree when the inspection cannot read its directories", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { service, worktree } = yield* cleanupFixture().pipe(
          Effect.provideService(FileSystem.FileSystem, {
            ...fs,
            readDirectory: (directory) => fs.readDirectory(`${directory}/missing-directory`),
          }),
        );
        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Worktree could not be fully inspected",
          bytes: null,
          files: null,
        });
        expect(report.bytesFreed).toBe(0);
        expect(yield* fs.exists(worktree)).toBe(true);
      }),
    ),
  );
  it.effect("removes an eligible worktree whose ignored files take over 30 seconds to walk", () =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fs = yield* FileSystem.FileSystem;
        const walking = yield* Deferred.make<void>();
        let slowPath: string | undefined;
        // Stands in for a flat Bun or npm node_modules with hundreds of thousands of files.
        const fixture = yield* cleanupFixture().pipe(
          Effect.provideService(FileSystem.FileSystem, {
            ...fs,
            lstat: (target) =>
              Effect.gen(function* () {
                if (target === slowPath) {
                  yield* Deferred.succeed(walking, undefined);
                  yield* Effect.sleep("31 seconds");
                }
                return yield* fs.lstat(target);
              }),
          }),
        );
        yield* fs.makeDirectory(`${fixture.worktree}/node_modules/pkg`, { recursive: true });
        yield* fs.writeFileString(`${fixture.worktree}/node_modules/pkg/index.js`, "export {};\n");
        slowPath = `${yield* fs.realPath(fixture.worktree)}/node_modules`;
        const run = yield* fixture.service.runNow.pipe(Effect.forkChild);
        yield* Deferred.await(walking);
        yield* TestClock.adjust("31 seconds");
        expect((yield* Fiber.join(run)).entries[0]).toMatchObject({ outcome: "removed" });
        expect(yield* fs.exists(fixture.worktree)).toBe(false);
      }),
    ),
  );
  it.effect.each([
    [
      "another thread starts using it",
      (worktree: string) => [
        shell({ branch: "feature", worktreePath: worktree }),
        shell({ id: ThreadId.make("thread-2"), branch: "feature", worktreePath: worktree }),
      ],
    ],
  ] as const)("keeps a worktree when %s during size measurement", ([, threadsWhileMeasuring]) =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const fixture = yield* pausedMeasurementFixture();
        const { fs, worktree } = fixture;
        const cleanup = yield* fixture.service.runNow.pipe(Effect.forkChild);
        yield* Deferred.await(fixture.measuring);
        fixture.setThreads(threadsWhileMeasuring(worktree));
        yield* Deferred.succeed(fixture.resume, undefined);
        const report = yield* Fiber.join(cleanup);
        expect(report.entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Thread activity or shared worktree changed since check",
          bytes: null,
        });
        expect(report.bytesFreed).toBe(0);
        expect(yield* fs.exists(worktree)).toBe(true);
      }),
    ),
  );
  it.live("follows a branch switched while nothing watched the worktree", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, worktree, command, threadBranches } = yield* cleanupFixture();
        yield* command(worktree, ["switch", "-c", "renamed"]);
        expect((yield* service.runNow).entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Repository or branch changed",
        });
        expect(threadBranches()).toEqual(["renamed"]);
        expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "removed" });
      }),
    ),
  );
  it.live("does not measure a worktree kept for an open provider session", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const walked: Array<string> = [];
        const fixture = yield* cleanupFixture().pipe(
          Effect.provideService(FileSystem.FileSystem, {
            ...fs,
            readDirectory: (directory, options) => {
              walked.push(directory);
              return fs.readDirectory(directory, options);
            },
          }),
        );
        const root = yield* fs.realPath(fixture.worktree);
        fixture.setOpenSessionCwd(fixture.worktree);
        const kept = yield* fixture.service.runNow;
        expect(kept.entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Provider session is still open",
          bytes: null,
        });
        expect(walked.filter((directory) => directory.startsWith(root))).toEqual([]);
        fixture.setSessionLive(false);
        const removed = yield* fixture.service.runNow;
        expect(removed.entries[0]).toMatchObject({ outcome: "removed" });
        expect(removed.entries[0]?.bytes).toBeGreaterThan(0);
        expect(walked).toContain(root);
      }),
    ),
  );
  it.live("compares the checked-out branch without a full status", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const {
          service,
          fs,
          repo,
          worktree,
          command,
          fullStatusCalls,
          threadBranches,
          setBranchReadStderr,
        } = yield* cleanupFixture();
        const changed = { outcome: "kept", reason: "Repository or branch changed" };
        yield* command(worktree, ["switch", "--orphan", "other"]);
        expect((yield* service.runNow).entries[0]).toMatchObject(changed);
        yield* command(worktree, ["tag", "feature", "feature"]);
        // Newer Git refuses to create a tag named HEAD, but still reads one.
        yield* command(worktree, ["update-ref", "refs/tags/HEAD", "refs/heads/feature"]);
        yield* command(worktree, ["switch", "feature"]);
        expect((yield* service.runNow).entries[0]).toMatchObject(changed);
        expect(threadBranches()).toEqual(["feature"]);
        const index = (yield* command(worktree, ["rev-parse", "--git-path", "index"])).stdout;
        yield* fs.writeFileString(`${index.trim()}.lock`, "");
        const locked = (yield* service.runNow).entries[0];
        expect(locked).toMatchObject({
          outcome: "failed",
          projectPath: repo,
          path: worktree,
          threadId: "thread-1",
          threadTitle: "Thread",
        });
        expect(locked?.reason).toContain("Git index is locked");
        expect(yield* fs.readFileString(`${worktree}/tracked.txt`)).toBe("original\n");
        yield* fs.remove(`${index.trim()}.lock`);
        const gitFile = yield* fs.readFileString(`${worktree}/.git`);
        yield* fs.writeFileString(`${worktree}/.git`, "gitdir: /missing-git-directory\n");
        expect((yield* service.runNow).entries[0]).toMatchObject(changed);
        yield* fs.writeFileString(`${worktree}/.git`, gitFile);
        for (const stderr of [
          "fatal: not a git repository (or any of the parent directories): .git",
          `fatal: gitfile does not point to a valid repository: ${worktree}/.git`,
        ]) {
          setBranchReadStderr(stderr);
          expect((yield* service.runNow).entries[0]).toMatchObject(changed);
          expect(yield* fs.readFileString(`${worktree}/tracked.txt`)).toBe("original\n");
        }
        const stderr = "fatal: detected dubious ownership in repository";
        setBranchReadStderr(stderr);
        expect((yield* service.runNow).entries[0]).toMatchObject({
          outcome: "failed",
          reason: `git: ${stderr}`,
        });
        setBranchReadStderr(null);
        expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "removed" });
        expect(fullStatusCalls()).toBe(0);
      }),
    ),
  );
  it.live("removes a clean detached worktree only when every commit is on a branch", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree, command } = yield* cleanupFixture();
        yield* command(worktree, ["checkout", "--detach"]);
        yield* fs.writeFileString(`${worktree}/tracked.txt`, "unpushed\n");
        yield* command(worktree, ["commit", "-am", "unpushed"]);
        expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "kept" });
        yield* command(worktree, ["checkout", "--detach", "main"]);
        yield* command(worktree, ["-c", "sequence.editor=echo break >>", "rebase", "-i", "--root"]);
        expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "kept" });
        yield* command(worktree, ["rebase", "--abort"]);
        yield* command(worktree, ["checkout", "-b", "topic", "main"]);
        yield* command(worktree, ["commit", "--allow-empty", "-m", "topic"]);
        yield* command(worktree, ["checkout", "--detach", "main"]);
        yield* fs.writeFileString(`${worktree}/tracked.txt`, "autostashed\n");
        yield* command(worktree, ["merge", "--autostash", "--no-ff", "--no-commit", "topic"]);
        expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "kept" });
        yield* command(worktree, ["merge", "--abort"]);
        expect(yield* fs.readFileString(`${worktree}/tracked.txt`)).toBe("autostashed\n");
        yield* command(worktree, ["checkout", "--", "tracked.txt"]);
        yield* command(worktree, ["bisect", "start"]);
        expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "kept" });
        yield* command(worktree, ["bisect", "reset"]);
        expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "removed" });
      }),
    ),
  );
  it.live.each([
    ["any-local-files", ".env", "kept"],
    ["uncommitted-changes", ".env", "removed"],
    ["uncommitted-changes", "notes.txt", "kept"],
    ["tracked-changes", "notes.txt", "removed"],
    ["tracked-changes", "tracked.txt", "kept"],
  ] as const)("applies %j", ([policy, file, outcome]) =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, repo, worktree, command, setPolicy, setBranchPullRequests } =
          yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeAfterDays: null,
            worktreeOnMerge: true,
          });
        const remote = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-policy-rem-" }),
        );
        yield* command(remote, ["init", "--bare", "-b", "main"]);
        yield* command(repo, ["remote", "add", "origin", remote]);
        yield* command(repo, ["push", "-u", "origin", "main"]);
        yield* command(repo, ["remote", "set-head", "origin", "main"]);
        yield* fs.writeFileString(`${worktree}/tracked.txt`, "merged change\n");
        yield* command(worktree, ["commit", "-am", "merged change"]);
        const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
        yield* command(repo, ["merge", "--ff-only", "feature"]);
        yield* command(repo, ["push", "origin", "main"]);
        setBranchPullRequests({
          feature: {
            number: 55,
            title: "Merged PR",
            url: "https://github.com/acme/repo/pull/55",
            baseRef: "main",
            headRef: "feature",
            headSha,
            state: "merged",
            repositoryKey: null,
            mergedAt: "2026-06-09T12:00:00.000Z",
            updatedAt: "2026-06-09T12:00:00.000Z",
          },
        });
        setPolicy(policy);
        expect(yield* service.latestReport).toBeNull();
        yield* fs.writeFileString(`${worktree}/${file}`, "local data\n");
        const sizes = yield* Effect.forEach(yield* fs.readDirectory(worktree), (name) =>
          allocatedBytes(fs, `${worktree}/${name}`),
        );
        const bytes = sizes.reduce((sum, size) => sum + size, 0);
        const report = yield* service.runNow;
        yield* service.drain;
        expect(report.trigger).toBe("manual");
        expect(report.entries.filter((entry) => entry.kind === "worktree")).toMatchObject([
          {
            outcome,
            path: worktree,
            threadId: "thread-1",
            threadTitle: "Thread",
            bytes: outcome === "removed" ? bytes : null,
            files: null,
          },
        ]);
        expect(report.bytesFreed).toBe(outcome === "removed" ? bytes : 0);
        expect(yield* fs.exists(worktree)).toBe(outcome === "kept");
        expect(yield* service.latestReport).toEqual(report);
        if (outcome === "kept")
          expect(report.entries[0]?.reason).toContain(
            file === ".env" ? "ignored files (.env)" : "uncommitted changes (1 file)",
          );
      }),
    ),
  );
  it.effect.each([
    ["unchanged", "removed", "No commits beyond the project branch"],
    ["unmerged", "kept", "Has commits beyond the project branch"],
    ["detached", "kept", "Project branch is unavailable"],
    ["merged-only", "kept", "No remote is configured for merged-worktree cleanup"],
  ] as const)("cleans archived local-only worktrees: %s", ([state, outcome, reason]) =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const { service, fs, repo, worktree, command, setThreads, statusCommands } =
          yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeUnchanged: state !== "merged-only",
            worktreeOnMerge: true,
          });
        yield* command(repo, ["branch", "-m", "main", "trunk"]);
        setThreads([shell({ branch: "feature", worktreePath: worktree, archivedAt: at(-DAY_MS) })]);
        if (state === "unmerged") {
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "unmerged work\n");
          yield* command(worktree, ["commit", "-am", "unmerged work"]);
        }
        if (state === "detached") yield* command(repo, ["checkout", "--detach"]);

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome, reason });
        expect(yield* fs.exists(worktree)).toBe(outcome === "kept");
        // A full status walks the whole checkout; only a removable worktree pays for it.
        if (outcome === "kept") expect(statusCommands()).toBe(0);
        expect(
          (yield* command(repo, ["show-ref", "--verify", "refs/heads/feature"])).stdout,
        ).not.toBe("");
      }),
    ),
  );
  it.effect.each(["thread", "subagent"] as const)(
    "removes a settled %s worktree whose commits landed on the default branch by cherry-pick",
    (kind) =>
      runCleanupTest(
        Effect.gen(function* () {
          yield* TestClock.setTime(NOW_MS);
          const fixture = yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeOnMerge: true,
            worktreeUnchanged: true,
            worktreeAfterDays: null,
          });
          const { repo, worktree, command, fs } = fixture;
          const remote = yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-remote-" });
          yield* command(remote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", remote]);
          yield* fs.writeFileString(`${repo}/other.txt`, "someone else's work\n");
          yield* command(repo, ["add", "other.txt"]);
          yield* command(repo, ["commit", "-m", "other work"]);
          yield* command(repo, ["push", "origin", "main"]);
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "landed work\n");
          yield* command(worktree, ["commit", "-am", "landed work"]);
          yield* command(repo, ["cherry-pick", "feature"]);
          yield* command(repo, ["push", "origin", "main"]);
          expect((yield* command(worktree, ["cherry", "origin/main", "HEAD"])).stdout).toMatch(
            /^- /,
          );
          const parent = shell({
            branch: "parent-branch",
            status: "completed",
            settledAt: at(-DAY_MS),
          });
          const thread = shell({
            id: ThreadId.make("landed"),
            branch: "feature",
            worktreePath: worktree,
            status: "completed",
            settledAt: at(-DAY_MS),
            ...(kind === "subagent"
              ? {
                  lineage: {
                    parentThreadId: parent.id,
                    rootThreadId: parent.id,
                    relationshipToParent: "subagent" as const,
                  },
                }
              : {}),
          });
          fixture.setThreads(kind === "subagent" ? [thread, parent] : [thread]);

          const report = yield* fixture.service.runNow;
          expect(report.entries.find((entry) => entry.threadId === thread.id)).toMatchObject({
            outcome: "removed",
          });
          expect(yield* fs.exists(worktree)).toBe(false);
        }),
      ),
  );
  it.live("keeps an unsettled new thread's unchanged worktree after its first turn", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree, setThreads } = yield* cleanupFixture({
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          worktreeSettledAfterDays: 11,
          worktreeOnMerge: true,
          worktreeUnchanged: true,
        });
        const now = yield* DateTime.now;
        const minutesAgo = (minutes: number) => DateTime.subtract(now, { minutes });
        const thread = shell({
          branch: "feature",
          worktreePath: worktree,
          status: "completed",
          createdAt: minutesAgo(40),
          latestUserMessageAt: minutesAgo(40),
          latestRunRequestedAt: minutesAgo(40),
          latestRunStartedAt: minutesAgo(40),
          latestRunCompletedAt: minutesAgo(20),
          updatedAt: minutesAgo(20),
        });
        setThreads([thread]);

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome: "kept" });
        expect(yield* fs.exists(worktree)).toBe(true);

        setThreads([{ ...thread, settledAt: minutesAgo(10), updatedAt: minutesAgo(10) }]);
        const settled = yield* service.runNow;
        expect(settled.entries[0]).toMatchObject({
          outcome: "removed",
          reason: "No commits beyond the project branch",
        });
      }),
    ),
  );
  it.live("preserves tracked edits written after the final status check", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const fixture = yield* cleanupFixture({
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          worktreeAfterDays: null,
          worktreeOnMerge: true,
        });
        const remote = yield* fixture.fs.realPath(
          yield* fixture.fs.makeTempDirectoryScoped({ prefix: "cleanup-late-edit-rem-" }),
        );
        yield* fixture.command(remote, ["init", "--bare", "-b", "main"]);
        yield* fixture.command(fixture.repo, ["remote", "add", "origin", remote]);
        yield* fixture.command(fixture.repo, ["push", "-u", "origin", "main"]);
        yield* fixture.command(fixture.repo, ["remote", "set-head", "origin", "main"]);
        yield* fixture.fs.writeFileString(`${fixture.worktree}/tracked.txt`, "merged\n");
        yield* fixture.command(fixture.worktree, ["commit", "-am", "merged"]);
        const headSha = (yield* fixture.command(fixture.worktree, [
          "rev-parse",
          "HEAD",
        ])).stdout.trim();
        yield* fixture.command(fixture.repo, ["merge", "--ff-only", "feature"]);
        yield* fixture.command(fixture.repo, ["push", "origin", "main"]);
        fixture.setBranchPullRequests({
          feature: {
            number: 56,
            title: "Merged PR",
            url: "https://github.com/acme/repo/pull/56",
            baseRef: "main",
            headRef: "feature",
            headSha,
            state: "merged",
            repositoryKey: null,
            mergedAt: "2026-06-09T12:00:00.000Z",
            updatedAt: "2026-06-09T12:00:00.000Z",
          },
        });
        fixture.setPolicy("tracked-changes");
        fixture.editBeforeRemoval();
        yield* fixture.fs.writeFileString(`${fixture.worktree}/notes.txt`, "untracked\n");
        const report = yield* fixture.service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome: "failed", bytes: null, files: null });
        expect(report.bytesFreed).toBe(0);
        expect(report.entries[0]?.reason).toContain("contains modified or untracked files");
        expect(yield* fixture.fs.readFileString(`${fixture.worktree}/tracked.txt`)).toBe(
          "late edit\n",
        );
        expect(yield* fixture.fs.exists(`${fixture.worktree}/notes.txt`)).toBe(false);
      }),
    ),
  );
  it.live("keeps staged edits in tracked-only mode", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree, setPolicy, command } = yield* cleanupFixture();
        setPolicy("tracked-changes");
        yield* fs.writeFileString(`${worktree}/tracked.txt`, "staged\n");
        yield* command(worktree, ["add", "tracked.txt"]);
        expect((yield* service.runNow).entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Has uncommitted changes (1 file)",
        });
        expect(yield* fs.exists(worktree)).toBe(true);
      }),
    ),
  );
  it.live.each(["--assume-unchanged", "--skip-worktree"] as const)(
    "keeps tracked edits that git status hides (%s)",
    (flag) =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, worktree, command } = yield* cleanupFixture();
          yield* command(worktree, ["update-index", flag, "tracked.txt"]);
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "hidden edit\n");
          expect((yield* service.runNow).entries[0]).toMatchObject({ outcome: "kept" });
          expect(yield* fs.readFileString(`${worktree}/tracked.txt`)).toBe("hidden edit\n");
        }),
      ),
  );
  it.live("aggregates expired artifacts and rotated logs while retaining current logs", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, config, enableFiles, disable } = yield* cleanupFixture();
        disable();
        enableFiles();
        yield* fs.makeDirectory(config.browserArtifactsDir, { recursive: true });
        yield* fs.makeDirectory(config.logsDir, { recursive: true });
        for (const name of ["one.png", "two.webm"]) {
          const file = config.browserArtifactsDir + "/" + name;
          yield* fs.writeFileString(file, "capture");
          yield* fs.utimes(file, 1, 1);
        }
        for (const name of ["server.log.1", "server.log.2", "server.log"]) {
          const file = config.logsDir + "/" + name;
          yield* fs.writeFileString(file, "log");
          yield* fs.utimes(file, 1, 1);
        }
        const report = yield* service.runNow;
        expect(report.entries.filter((entry) => entry.kind !== "worktree")).toMatchObject([
          {
            kind: "browser-artifacts",
            outcome: "removed",
            reason: "Removed 2 browser artifacts",
            bytes: 14,
            files: 2,
          },
          {
            kind: "logs",
            outcome: "removed",
            reason: "Removed 2 rotated logs",
            bytes: 6,
            files: 2,
          },
        ]);
        expect(report.bytesFreed).toBe(20);
        expect(yield* fs.readDirectory(config.browserArtifactsDir)).toEqual([]);
        expect(yield* fs.exists(config.logsDir + "/server.log")).toBe(true);
        expect(yield* fs.exists(config.logsDir + "/server.log.1")).toBe(false);
        expect(yield* fs.exists(config.logsDir + "/server.log.2")).toBe(false);
      }),
    ),
  );
  it.live.each([
    { linked: "home", outcome: "removed", reason: "Removed 1 rotated log" },
    { linked: "logs folder", outcome: "kept", reason: "No expired files" },
  ] as const)(
    "rotated logs behind a symlinked $linked are $outcome",
    ({ linked, outcome, reason }) =>
      runCleanupTest(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const config = yield* ServerConfig.ServerConfig;
          const disk = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
          yield* fs.makeDirectory(`${disk}/real/logs`, { recursive: true });
          if (linked === "home") {
            yield* fs.symlink(`${disk}/real`, `${disk}/home`);
          } else {
            yield* fs.makeDirectory(`${disk}/home`);
            yield* fs.symlink(`${disk}/real/logs`, `${disk}/home/logs`);
          }
          yield* fs.writeFileString(`${disk}/real/logs/server.log.1`, "log");
          yield* fs.utimes(`${disk}/real/logs/server.log.1`, 1, 1);
          const { service, enableFiles, disable } = yield* cleanupFixture().pipe(
            Effect.provideService(ServerConfig.ServerConfig, {
              ...config,
              logsDir: `${disk}/home/logs`,
            }),
          );
          disable();
          enableFiles();
          const report = yield* service.runNow;
          expect(report.entries.filter((entry) => entry.kind === "logs")).toMatchObject([
            { outcome, reason },
          ]);
          expect(yield* fs.exists(`${disk}/real/logs/server.log.1`)).toBe(outcome === "kept");
        }),
      ),
  );
  it.live("reports git failures without aborting the remaining categories", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, worktree, command, enableFiles } = yield* cleanupFixture();
        enableFiles();
        yield* command(worktree, ["worktree", "lock", worktree]);
        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome: "failed" });
        expect(report.entries[0]?.reason).toContain("git worktree remove: fatal:");
        expect(report.entries.map((entry) => entry.kind)).toEqual([
          "worktree",
          "browser-artifacts",
          "logs",
        ]);
      }),
    ),
  );
});

describe("settled worktree rechecks", () => {
  it.effect.each(["autoResumeLimitedThreads"] as const)(
    "keeps a usage-limited checkout when %s is enabled during measurement",
    (preference) =>
      runCleanupTest(
        Effect.gen(function* () {
          yield* TestClock.setTime(NOW_MS);
          const fixture = yield* pausedMeasurementFixture();
          fixture.setSettings({ autoResumeLimitedThreads: false, snoozeLimitedThreads: false });
          fixture.setThreads([
            shell({
              branch: "feature",
              worktreePath: fixture.worktree,
              status: "failed",
              latestRunId: RunId.make("limited-run"),
              lastErrorClass: "usage_limit",
              usageLimitResetAt: DateTime.formatIso(at(DAY_MS)),
            }),
          ]);
          const run = yield* fixture.service.runNow.pipe(Effect.forkChild);
          yield* Deferred.await(fixture.measuring);
          fixture.setSettings({ [preference]: true });
          yield* Deferred.succeed(fixture.resume, undefined);
          const report = yield* Fiber.join(run);
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Settings changed since check",
          });
          expect(yield* fixture.fs.exists(fixture.worktree)).toBe(true);
        }),
      ),
  );
  it.effect.each([{ settledAt: null }])(
    "keeps a checkout changed during measurement (%j)",
    (change) =>
      runCleanupTest(
        Effect.gen(function* () {
          yield* TestClock.setTime(NOW_MS);
          const fixture = yield* pausedMeasurementFixture();
          const thread = shell({
            branch: "feature",
            worktreePath: fixture.worktree,
            settledAt: at(0),
          });
          fixture.setSettings({
            storageCleanup: {
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeSettledAfterDays: 0,
            },
          });
          fixture.setThreads([thread]);
          const run = yield* fixture.service.runNow.pipe(Effect.forkChild);
          yield* Deferred.await(fixture.measuring);
          fixture.setThreads([{ ...thread, ...change }]);
          yield* Deferred.succeed(fixture.resume, undefined);
          const report = yield* Fiber.join(run);
          expect(report.entries[0]?.reason).toBe(
            "Thread activity or shared worktree changed since check",
          );
          expect(yield* fixture.fs.exists(fixture.worktree)).toBe(true);
        }),
      ),
  );
});

describe("stacked pull request merge cleanup", () => {
  const stackedFixture = Effect.gen(function* () {
    const fixture = yield* cleanupFixture({
      ...DEFAULT_SERVER_SETTINGS.storageCleanup,
      worktreeOnMerge: true,
    });
    const { fs, repo, worktree, command } = fixture;
    const remote = yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-remote-" });
    yield* command(remote, ["init", "--bare", "-b", "main"]);
    yield* command(repo, ["remote", "add", "origin", remote]);
    yield* command(repo, ["push", "origin", "main"]);
    yield* fs.writeFileString(`${worktree}/tracked.txt`, "stacked work\n");
    yield* command(worktree, ["commit", "-am", "stacked work"]);
    yield* command(worktree, ["push", "origin", "feature"]);
    const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
    // A PR merged into its stack parent; its commits never reach main directly.
    fixture.setPullRequest({
      state: "merged",
      headRef: "feature",
      baseRef: "stack-parent",
      headSha,
    });
    return fixture;
  });

  it.live("removes a merged stacked worktree that holds only regenerable ignored files", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, repo, worktree, command } = yield* stackedFixture;
        yield* fs.writeFileString(`${repo}/.git/info/exclude`, ".vite-hooks/\n.t3/\n");
        for (const directory of ["node_modules/pkg", ".vite-hooks/_", ".t3/userdata"])
          yield* fs.makeDirectory(`${worktree}/${directory}`, { recursive: true });
        yield* fs.writeFileString(`${worktree}/node_modules/pkg/index.js`, "\n");
        yield* fs.writeFileString(`${worktree}/.vite-hooks/_/pre-commit`, "\n");
        yield* fs.writeFileString(`${worktree}/.t3/userdata/state.sqlite`, "\n");

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({
          outcome: "removed",
          reason: "Pull request was merged",
        });
        expect(yield* fs.exists(worktree)).toBe(false);
        expect(
          (yield* command(repo, ["show-ref", "--verify", "refs/heads/feature"])).stdout,
        ).not.toBe("");
      }),
    ),
  );

  it.live.each([
    ["a tracked edit", "tracked.txt", "Has uncommitted changes (1 file)"],
    ["an untracked file", "notes.txt", "Has uncommitted changes (1 file)"],
  ] as const)("keeps a merged stacked worktree with %s", ([_name, file, reason]) =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree } = yield* stackedFixture;
        yield* fs.writeFileString(`${worktree}/${file}`, "local work\n");

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome: "kept", reason });
        expect(yield* fs.readFileString(`${worktree}/${file}`)).toBe("local work\n");
      }),
    ),
  );

  it.live("keeps a merged stacked worktree with a commit the pull request does not name", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree, command } = yield* stackedFixture;
        yield* fs.writeFileString(`${worktree}/tracked.txt`, "unpushed work\n");
        yield* command(worktree, ["commit", "-am", "unpushed work"]);

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome: "kept", reason: "Not merged" });
        expect(yield* fs.readFileString(`${worktree}/tracked.txt`)).toBe("unpushed work\n");
      }),
    ),
  );
});

describe("unsaved ignored files and owning-thread wake (#1246)", () => {
  const mergedWorktreeFixture = Effect.gen(function* () {
    const fixture = yield* cleanupFixture({
      ...DEFAULT_SERVER_SETTINGS.storageCleanup,
      worktreeOnMerge: true,
    });
    const { fs, repo, worktree, command, setBranchPullRequests } = fixture;
    const remote = yield* fs.realPath(
      yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-rem-" }),
    );
    yield* command(remote, ["init", "--bare", "-b", "main"]);
    yield* command(repo, ["remote", "add", "origin", remote]);
    yield* command(repo, ["push", "-u", "origin", "main"]);
    yield* command(repo, ["remote", "set-head", "origin", "main"]);
    yield* fs.writeFileString(`${worktree}/tracked.txt`, "merged change\n");
    yield* command(worktree, ["commit", "-am", "merged change"]);
    const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
    yield* command(repo, ["merge", "--ff-only", "feature"]);
    yield* command(repo, ["push", "origin", "main"]);
    setBranchPullRequests({
      feature: {
        number: 74,
        title: "Merged PR",
        url: "https://github.com/acme/repo/pull/74",
        baseRef: "main",
        headRef: "feature",
        headSha,
        state: "merged",
        repositoryKey: null,
        mergedAt: "2026-06-09T12:00:00.000Z",
        updatedAt: "2026-06-09T12:00:00.000Z",
      },
    });
    return fixture;
  });

  it.live(
    "keeps a merged worktree with non-regenerable ignored files by default, names the path, and wakes the owner once with the three choices",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            worktree,
            command,
            setBranchPullRequests,
            dispatchedCommands,
          } = yield* mergedWorktreeFixture;
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, "_work/\n");
          yield* fs.makeDirectory(`${worktree}/sources/_work`, { recursive: true });
          yield* fs.writeFileString(`${worktree}/sources/README.md`, "tracked\n");
          yield* command(worktree, ["add", "sources/README.md"]);
          yield* command(worktree, ["commit", "-m", "add sources readme"]);
          const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
          yield* command(repo, ["merge", "--ff-only", "feature"]);
          yield* command(repo, ["push", "origin", "main"]);
          setBranchPullRequests({
            feature: {
              number: 74,
              title: "Merged PR",
              url: "https://github.com/acme/repo/pull/74",
              baseRef: "main",
              headRef: "feature",
              headSha,
              state: "merged",
              repositoryKey: null,
              mergedAt: "2026-06-09T12:00:00.000Z",
              updatedAt: "2026-06-09T12:00:00.000Z",
            },
          });
          yield* fs.writeFileString(`${worktree}/sources/_work/results.jsonl`, '{"ok":true}\n');

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Has ignored files (sources/_work/)",
          });
          expect(yield* fs.exists(`${worktree}/sources/_work/results.jsonl`)).toBe(true);
          expect(dispatchedCommands).toHaveLength(1);
          const wake = dispatchedCommands[0];
          expect(wake?.type).toBe("message.dispatch");
          if (wake?.type === "message.dispatch") {
            expect(wake.threadId).toBe("thread-1");
            expect(wake.dispatchMode).toEqual({ type: "start_immediately" });
            expect(wake.text).toContain("sources/_work/");
            expect(wake.text).toContain("Save them durably");
            expect(wake.text).toContain("Resume and finish");
            expect(wake.text).toContain("Delete them if they are disposable");
          }
        }),
      ),
  );

  it.live(
    "removes a merged worktree whose ignored files all match built-in regenerable patterns",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, repo, worktree, dispatchedCommands } = yield* mergedWorktreeFixture;
          yield* fs.writeFileString(
            `${repo}/.git/info/exclude`,
            ".gradle/\nbuild/\n.next/\n.turbo/\n.cache/\n__pycache__/\n.venv/\n.pytest_cache/\n.ruff_cache/\ntarget/\ncoverage/\n.vite-hooks/\n.t3/\n.expo/\n*.tsbuildinfo\n",
          );
          for (const dir of [
            "node_modules/pkg",
            ".gradle/caches",
            "apps/mobile/build",
            "dist",
            ".next/cache",
            ".turbo",
            ".cache",
            "__pycache__",
            ".venv/bin",
            ".pytest_cache/v",
            ".ruff_cache/0.1",
            "target/debug",
            "coverage",
            ".vite-hooks/_",
            ".t3/userdata",
            ".expo/web",
          ]) {
            yield* fs.makeDirectory(`${worktree}/${dir}`, { recursive: true });
            yield* fs.writeFileString(`${worktree}/${dir}/artifact`, "cached\n");
          }
          yield* fs.makeDirectory(`${worktree}/packages/shared`, { recursive: true });
          yield* fs.writeFileString(`${worktree}/packages/shared/tsconfig.tsbuildinfo`, "{}\n");

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "removed",
            reason: "Pull request was merged",
          });
          expect(yield* fs.exists(worktree)).toBe(false);
          expect(dispatchedCommands).toHaveLength(0);
        }),
      ),
  );

  it.live("removes a merged worktree when a project setting adds a regenerable pattern", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, repo, worktree, setSettings, dispatchedCommands } =
          yield* mergedWorktreeFixture;
        yield* fs.writeFileString(`${repo}/.git/info/exclude`, "_work/\n");
        yield* fs.makeDirectory(`${worktree}/sources/_work`, { recursive: true });
        yield* fs.writeFileString(`${worktree}/sources/_work/results.jsonl`, '{"ok":true}\n');
        setSettings({
          projectSettingsOverrides: {
            [ProjectId.make("project-1")]: {
              worktreeCleanup: {
                mode: "custom",
                rules: {
                  ...DEFAULT_SERVER_SETTINGS.storageCleanup,
                  worktreeOnMerge: true,
                  regenerableIgnoredPaths: ["_work/"],
                },
              },
            },
          },
        });

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({
          outcome: "removed",
          reason: "Pull request was merged",
        });
        expect(yield* fs.exists(worktree)).toBe(false);
        expect(dispatchedCommands).toHaveLength(0);
      }),
    ),
  );

  it.effect(
    "re-wakes at most daily while files are unchanged and escalates to user input after three wakes",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          yield* TestClock.setTime(Date.parse("2026-06-10T12:00:00.000Z"));
          const { service, fs, repo, worktree, dispatchedCommands, writtenEvents } =
            yield* mergedWorktreeFixture;
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, "_work/\n");
          yield* fs.makeDirectory(`${worktree}/_work`, { recursive: true });
          yield* fs.writeFileString(`${worktree}/_work/out.jsonl`, "row1\n");

          // Sweep 1: Wake #1
          yield* service.runNow;
          expect(dispatchedCommands).toHaveLength(1);
          expect(writtenEvents).toHaveLength(0);

          // Sweep 2 (12h later, unchanged): rate-limited, no second wake
          yield* TestClock.adjust("12 hours");
          yield* service.runNow;
          expect(dispatchedCommands).toHaveLength(1);

          // Sweep 3 (+12h = 24h later, unchanged): Wake #2
          yield* TestClock.adjust("12 hours");
          yield* service.runNow;
          expect(dispatchedCommands).toHaveLength(2);

          // Sweep 4 (+24h, unchanged): Wake #3
          yield* TestClock.adjust("24 hours");
          yield* service.runNow;
          expect(dispatchedCommands).toHaveLength(3);
          expect(writtenEvents).toHaveLength(0);

          // Sweep 5 (+24h, unchanged after 3 wakes): escalates to user input, no 4th wake
          yield* TestClock.adjust("24 hours");
          yield* service.runNow;
          expect(dispatchedCommands).toHaveLength(3);
          const requestEvent = writtenEvents.find(
            (event) => event.type === "runtime-request.updated",
          );
          const itemEvent = writtenEvents.find(
            (event) =>
              event.type === "turn-item.updated" && event.payload.type === "user_input_request",
          );
          expect(requestEvent?.type).toBe("runtime-request.updated");
          if (requestEvent?.type === "runtime-request.updated") {
            expect(requestEvent.payload.kind).toBe("user_input");
            expect(requestEvent.payload.status).toBe("pending");
            expect(requestEvent.payload.responseCapability).toEqual({ type: "message" });
          }
          expect(itemEvent?.type).toBe("turn-item.updated");
          if (
            itemEvent?.type === "turn-item.updated" &&
            itemEvent.payload.type === "user_input_request"
          ) {
            expect(itemEvent.payload.questions[0]?.question).toContain("_work/");
          }

          // Sweep 6 (+24h, already escalated): no more wakes or duplicate escalations
          const eventCountAfterEscalation = writtenEvents.length;
          yield* TestClock.adjust("24 hours");
          yield* service.runNow;
          expect(dispatchedCommands).toHaveLength(3);
          expect(writtenEvents).toHaveLength(eventCountAfterEscalation);
        }),
      ),
  );

  it.effect("does not wake when kept files changed since the last wake", () =>
    runCleanupTest(
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse("2026-06-10T12:00:00.000Z"));
        const { service, fs, repo, worktree, dispatchedCommands } = yield* mergedWorktreeFixture;
        yield* fs.writeFileString(`${repo}/.git/info/exclude`, "_work/\n");
        yield* fs.makeDirectory(`${worktree}/_work`, { recursive: true });
        yield* fs.writeFileString(`${worktree}/_work/out.jsonl`, "row1\n");

        // Sweep 1: Wake #1
        yield* service.runNow;
        expect(dispatchedCommands).toHaveLength(1);

        // Live job keeps writing to _work/out.jsonl before the next daily sweep.
        yield* TestClock.adjust("24 hours");
        yield* fs.writeFileString(`${worktree}/_work/out.jsonl`, "row1\nrow2-still-writing\n");
        yield* service.runNow;
        expect(dispatchedCommands).toHaveLength(1);

        // Same-size overwrite with preserved mtime must also be detected as a file change.
        const sameSizeFile = `${worktree}/_work/out.jsonl`;
        yield* fs.writeFileString(sameSizeFile, "1111");
        const fixedTime = DateTime.toDate(DateTime.makeUnsafe("2026-06-10T12:00:00.000Z"));
        yield* fs.utimes(sameSizeFile, fixedTime, fixedTime);
        yield* TestClock.adjust("24 hours");
        yield* service.runNow;
        // Now overwrite with same size and restore the exact same mtime.
        const wakesBefore = dispatchedCommands.length;
        yield* fs.writeFileString(sameSizeFile, "2222");
        yield* fs.utimes(sameSizeFile, fixedTime, fixedTime);
        yield* TestClock.adjust("24 hours");
        yield* service.runNow;
        expect(dispatchedCommands).toHaveLength(wakesBefore);

        // Retargeting an ignored symlink with preserved mtime must also suppress a re-wake.
        yield* fs.writeFileString(`${repo}/.git/info/exclude`, "_work/\n.env\n");
        const envLink = `${worktree}/.env`;
        yield* fs.symlink("config-a", envLink);
        yield* TestClock.adjust("24 hours");
        yield* service.runNow;
        const wakesBeforeRetarget = dispatchedCommands.length;
        yield* fs.remove(envLink);
        yield* fs.symlink("config-b", envLink);
        yield* TestClock.adjust("24 hours");
        yield* service.runNow;
        expect(dispatchedCommands).toHaveLength(wakesBeforeRetarget);
      }),
    ),
  );

  it.live("does not wake a running thread or a thread with live runs", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, repo, worktree, setLiveRunThreadIds, dispatchedCommands } =
          yield* mergedWorktreeFixture;
        yield* fs.writeFileString(`${repo}/.git/info/exclude`, "_work/\n");
        yield* fs.makeDirectory(`${worktree}/_work`, { recursive: true });
        yield* fs.writeFileString(`${worktree}/_work/out.jsonl`, "row1\n");
        setLiveRunThreadIds(["thread-1"]);

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Has ignored files (_work/)",
        });
        expect(dispatchedCommands).toHaveLength(0);
      }),
    ),
  );

  it.effect(
    "continues an age-triggered wake cycle in a local-only repo and unsettles a settled thread on escalation",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          yield* TestClock.setTime(Date.parse("2026-06-10T12:00:00.000Z"));
          const { service, fs, repo, worktree, setThreads, dispatchedCommands, writtenEvents } =
            yield* cleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeAfterDays: 8,
            });
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, "_work/\n");
          yield* fs.makeDirectory(`${worktree}/_work`, { recursive: true });
          yield* fs.writeFileString(`${worktree}/_work/out.jsonl`, "row1\n");

          // Sweep 1: age-eligible -> Wake #1
          yield* service.runNow;
          expect(dispatchedCommands).toHaveLength(1);

          // Simulate Wake #1 refreshing thread activity and later settling the thread (now not age-due).
          const recent = DateTime.makeUnsafe("2026-06-10T12:05:00.000Z");
          setThreads([
            shell({
              branch: "feature",
              worktreePath: worktree,
              updatedAt: recent,
              latestRunCompletedAt: recent,
              settledOverride: "settled",
              settledAt: recent,
            }),
          ]);

          // Sweeps 2 & 3 (+24h each): continue wake cycle even while not age-due in a local-only repo.
          yield* TestClock.adjust("24 hours");
          yield* service.runNow;
          expect(dispatchedCommands.filter((cmd) => cmd.type === "message.dispatch")).toHaveLength(
            2,
          );

          yield* TestClock.adjust("24 hours");
          yield* service.runNow;
          expect(dispatchedCommands.filter((cmd) => cmd.type === "message.dispatch")).toHaveLength(
            3,
          );

          // Sweep 4 (+24h): escalates to user_input and unsettles the settled thread.
          yield* TestClock.adjust("24 hours");
          yield* service.runNow;
          expect(dispatchedCommands.filter((cmd) => cmd.type === "message.dispatch")).toHaveLength(
            3,
          );
          expect(writtenEvents.some((event) => event.type === "runtime-request.updated")).toBe(
            true,
          );
          expect(dispatchedCommands.some((cmd) => cmd.type === "thread.unsettle")).toBe(true);
        }),
      ),
  );

  it.live("wakes the owning thread when a worktree is kept solely for a hidden tracked edit", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree, command, dispatchedCommands } = yield* mergedWorktreeFixture;
        yield* command(worktree, ["update-index", "--assume-unchanged", "tracked.txt"]);
        yield* fs.writeFileString(`${worktree}/tracked.txt`, "hidden local edit\n");

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Has uncommitted changes hidden from git status (tracked.txt)",
        });
        expect(dispatchedCommands).toHaveLength(1);
        const wake = dispatchedCommands[0];
        expect(wake?.type).toBe("message.dispatch");
        if (wake?.type === "message.dispatch") {
          expect(wake.text).toContain("tracked.txt");
        }
      }),
    ),
  );

  it.effect(
    "aggregates unsaved files across multiple submodules and continues their wake cycle",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          yield* TestClock.setTime(Date.parse("2026-07-10T12:00:00.000Z"));
          const {
            service,
            fs,
            worktree,
            submodule,
            child,
            command,
            setThreads,
            dispatchedCommands,
          } = yield* submoduleCleanupFixture();
          // Ignored files inside submodules are invisible to the parent checkout's git status,
          // so only submoduleRemoval detects them. Also verify parent + submodule unsaved files
          // are merged into the same wake and fingerprint.
          const subExclude = (yield* command(submodule, [
            "rev-parse",
            "--git-path",
            "info/exclude",
          ])).stdout.trim();
          const childExclude = (yield* command(child, [
            "rev-parse",
            "--git-path",
            "info/exclude",
          ])).stdout.trim();
          yield* fs.writeFileString(subExclude, "note1.txt\n");
          yield* fs.writeFileString(childExclude, "note2.txt\n");
          yield* fs.writeFileString(`${worktree}/.env`, "parent secret\n");
          yield* fs.writeFileString(`${submodule}/note1.txt`, "draft 1\n");
          yield* fs.writeFileString(`${child}/note2.txt`, "draft 2\n");

          // Sweep 1: age-eligible -> Wake #1 lists parent + both submodules' unsaved files.
          yield* service.runNow;
          expect(dispatchedCommands).toHaveLength(1);
          const wake1 = dispatchedCommands[0];
          expect(wake1?.type).toBe("message.dispatch");
          if (wake1?.type === "message.dispatch") {
            expect(wake1.text).toContain(".env");
            expect(wake1.text).toContain("module/note1.txt");
            expect(wake1.text).toContain("module/child/note2.txt");
          }

          // Simulate Wake #1 refreshing thread activity so the worktree is no longer age-due.
          const recent = DateTime.makeUnsafe("2026-07-10T12:05:00.000Z");
          setThreads([
            shell({
              branch: "feature",
              worktreePath: worktree,
              updatedAt: recent,
              latestRunCompletedAt: recent,
            }),
          ]);

          // Sweep 2 (+24h): continues the wake cycle when parent + submodule files are unchanged.
          yield* TestClock.adjust("24 hours");
          yield* service.runNow;
          expect(dispatchedCommands.filter((cmd) => cmd.type === "message.dispatch")).toHaveLength(
            2,
          );

          // Editing the 2nd submodule's file (with parent .env unchanged) changes the fingerprint
          // and suppresses Wake #3.
          yield* fs.writeFileString(`${child}/note2.txt`, "draft 2 updated\n");
          yield* TestClock.adjust("24 hours");
          yield* service.runNow;
          expect(dispatchedCommands.filter((cmd) => cmd.type === "message.dispatch")).toHaveLength(
            2,
          );
        }),
      ),
  );

  it.live(
    "protects local files in uninitialized gitlinks (with or without .gitmodules), names them in the report, wakes past deep node_modules, and removes deinitialized regenerable output",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            worktree,
            submodule,
            child,
            command,
            setThreads,
            dispatchedCommands,
          } = yield* submoduleCleanupFixture();
          // Deinitialize nested child with dist/ git-ignored and leave only dist/output inside it.
          const childGitDir = (yield* command(child, [
            "rev-parse",
            "--absolute-git-dir",
          ])).stdout.trim();
          yield* fs.writeFileString(`${childGitDir}/info/exclude`, "dist/\n");
          yield* command(submodule, ["submodule", "deinit", "child"]);
          yield* fs.makeDirectory(`${child}/dist`, { recursive: true });
          yield* fs.writeFileString(`${child}/dist/output`, "built artifact\n");

          // Create a worktree with a deinitialized submodule containing an UNTRACKED build/design.md
          // (not git-ignored); cleanup must keep it even though build/ is in the regenerable list.
          yield* command(repo, ["merge", "--ff-only", "feature"]);
          const deinitUntrackedWorktree = `${worktree}-deinit-untracked`;
          yield* command(repo, [
            "worktree",
            "add",
            "-b",
            "deinit-untracked",
            deinitUntrackedWorktree,
            "main",
          ]);
          yield* command(deinitUntrackedWorktree, [
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "update",
            "--init",
            "module",
          ]);
          yield* command(deinitUntrackedWorktree, ["submodule", "deinit", "module"]);
          yield* fs.makeDirectory(`${deinitUntrackedWorktree}/module/build`, { recursive: true });
          yield* fs.writeFileString(
            `${deinitUntrackedWorktree}/module/build/design.md`,
            "untracked design\n",
          );

          // Create a second worktree whose submodule has never been initialized (with .gitmodules).
          const uninitWorktree = `${worktree}-uninit`;
          yield* command(repo, ["worktree", "add", "-b", "uninit-sub", uninitWorktree, "main"]);
          yield* fs.writeFileString(`${uninitWorktree}/module/.env`, "only copy\n");

          // Create a third worktree with a gitlink in the index but NO .gitmodules and NO .git/modules.
          const orphanGitlinkWorktree = `${worktree}-gitlink`;
          yield* command(repo, [
            "worktree",
            "add",
            "-b",
            "orphan-gitlink",
            orphanGitlinkWorktree,
            "main",
          ]);
          yield* command(orphanGitlinkWorktree, ["rm", ".gitmodules"]);
          yield* command(orphanGitlinkWorktree, ["commit", "-m", "drop gitmodules"]);
          yield* command(repo, ["merge", "--ff-only", "orphan-gitlink"]);
          yield* fs.writeFileString(`${orphanGitlinkWorktree}/module/.env`, "gitlink secret\n");

          // Create a fourth worktree with a tracked edit in an initialized submodule plus a 17-level
          // ignored node_modules tree inside that submodule; wake must still fire (not incomplete).
          const deepSubWorktree = `${worktree}-deep-sub`;
          yield* command(repo, ["worktree", "add", "-b", "deep-sub", deepSubWorktree, "feature"]);
          yield* command(deepSubWorktree, [
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "update",
            "--init",
            "module",
          ]);
          const deepExclude = (yield* command(`${deepSubWorktree}/module`, [
            "rev-parse",
            "--git-path",
            "info/exclude",
          ])).stdout.trim();
          yield* fs.writeFileString(deepExclude, "node_modules/\n");
          const deepDir = `${deepSubWorktree}/module/node_modules/${Array.from({ length: 17 }, (_, i) => `d${i}`).join("/")}`;
          yield* fs.makeDirectory(deepDir, { recursive: true });
          yield* fs.writeFileString(`${deepDir}/pkg.json`, "{}\n");
          yield* fs.writeFileString(`${deepSubWorktree}/module/tracked.txt`, "edited source\n");

          setThreads([
            shell({ branch: "feature", worktreePath: worktree }),
            shell({
              id: ThreadId.make("t-deinit-untracked"),
              branch: "deinit-untracked",
              worktreePath: deinitUntrackedWorktree,
            }),
            shell({
              id: ThreadId.make("t-uninit"),
              branch: "uninit-sub",
              worktreePath: uninitWorktree,
            }),
            shell({
              id: ThreadId.make("t-gitlink"),
              branch: "orphan-gitlink",
              worktreePath: orphanGitlinkWorktree,
            }),
            shell({
              id: ThreadId.make("t-deep-sub"),
              branch: "deep-sub",
              worktreePath: deepSubWorktree,
            }),
          ]);

          const report = yield* service.runNow;
          // Worktree with only git-ignored regenerable dist/output inside deinitialized submodule is removed.
          expect(report.entries.find((entry) => entry.path === worktree)).toMatchObject({
            outcome: "removed",
          });
          // Worktree with untracked build/design.md inside deinitialized submodule is kept intact.
          expect(
            report.entries.find((entry) => entry.path === deinitUntrackedWorktree),
          ).toMatchObject({
            outcome: "kept",
            reason: "Submodule has local files (module/build/design.md)",
          });
          expect(
            yield* fs.readFileString(`${deinitUntrackedWorktree}/module/build/design.md`),
          ).toBe("untracked design\n");
          // Worktree with local file inside never-initialized submodule is kept and names the path.
          expect(report.entries.find((entry) => entry.path === uninitWorktree)).toMatchObject({
            outcome: "kept",
            reason: "Submodule has local files (module/.env)",
          });
          expect(yield* fs.readFileString(`${uninitWorktree}/module/.env`)).toBe("only copy\n");
          // Worktree with gitlink but no .gitmodules is also kept and names the path.
          expect(
            report.entries.find((entry) => entry.path === orphanGitlinkWorktree),
          ).toMatchObject({
            outcome: "kept",
            reason: "Submodule has local files (module/.env)",
          });
          expect(yield* fs.readFileString(`${orphanGitlinkWorktree}/module/.env`)).toBe(
            "gitlink secret\n",
          );
          // Deep ignored node_modules inside edited submodule does not suppress the wake.
          const deepWake = dispatchedCommands.find(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "t-deep-sub",
          );
          expect(deepWake?.type).toBe("message.dispatch");
          if (deepWake?.type === "message.dispatch") {
            expect(deepWake.text).toContain("module/tracked.txt");
          }
        }),
      ),
  );

  it.live(
    "keeps anchored project regenerable patterns root-relative for submodules and names ignored files alongside tracked edits",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, repo, worktree, submodule, command } =
            yield* submoduleCleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeAfterDays: 8,
              worktreeOnDelete: true,
              regenerableIgnoredPaths: ["/generated/"],
            });
          // Put an ignored file inside module/generated/; anchored /generated/ must NOT match it.
          const subExclude = (yield* command(submodule, [
            "rev-parse",
            "--git-path",
            "info/exclude",
          ])).stdout.trim();
          yield* fs.writeFileString(subExclude, "generated/\n");
          yield* fs.makeDirectory(`${submodule}/generated`, { recursive: true });
          yield* fs.writeFileString(`${submodule}/generated/result.txt`, "keep me\n");

          const subReport = yield* service.runNow;
          expect(subReport.entries.find((entry) => entry.path === worktree)).toMatchObject({
            outcome: "kept",
          });
          expect(yield* fs.readFileString(`${submodule}/generated/result.txt`)).toBe("keep me\n");

          // When both a tracked edit and an ignored .env exist, the report reason still names .env.
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, ".env\n");
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "edited\n");
          yield* fs.writeFileString(`${worktree}/.env`, "secret=1\n");
          const combinedReport = yield* service.runNow;
          const combinedEntry = combinedReport.entries.find((entry) => entry.path === worktree);
          expect(combinedEntry?.outcome).toBe("kept");
          expect(combinedEntry?.reason).toContain(".env");
          expect(combinedEntry?.reason).toContain("module/generated/");
        }),
      ),
  );

  it.effect(
    "respects .gitignore precedence and tracked files in deinitialized submodules, and still sends Wake #1 for deeply nested ignored drafts",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          yield* TestClock.setTime(Date.parse("2026-07-10T12:00:00.000Z"));
          const {
            service,
            fs,
            repo,
            worktree,
            submodule,
            command,
            setThreads,
            dispatchedCommands,
          } = yield* submoduleCleanupFixture();

          // 1) Committed .gitignore has !build/ while info/exclude has build/ (precedence test),
          //    and build/tracked-design.md is force-tracked in HEAD (tracked-path test).
          yield* fs.writeFileString(`${submodule}/.gitignore`, "!build/\n");
          yield* fs.makeDirectory(`${submodule}/build`, { recursive: true });
          yield* fs.writeFileString(`${submodule}/build/tracked-design.md`, "committed v1\n");
          yield* command(submodule, ["add", "-f", ".gitignore", "build/tracked-design.md"]);
          yield* command(submodule, ["commit", "-m", "add gitignore and tracked build file"]);
          yield* command(submodule, ["push", "origin", "HEAD:submodule-r9"]);
          yield* command(worktree, ["commit", "-am", "bump submodule"]);
          const subGitDir = (yield* command(submodule, [
            "rev-parse",
            "--absolute-git-dir",
          ])).stdout.trim();
          yield* fs.writeFileString(`${subGitDir}/info/exclude`, "build/\n");
          yield* command(worktree, ["submodule", "deinit", "module"]);
          yield* fs.makeDirectory(`${submodule}/build`, { recursive: true });
          yield* fs.writeFileString(`${submodule}/build/design.md`, "untracked draft\n");
          yield* fs.writeFileString(`${submodule}/build/tracked-design.md`, "local rewrite\n");

          // 2) Second worktree with an ignored _work/ draft nested 18 levels deep.
          yield* command(repo, ["merge", "--ff-only", "feature"]);
          const deepDraftWorktree = `${worktree}-deep-draft`;
          yield* command(repo, ["worktree", "add", "-b", "deep-draft", deepDraftWorktree, "main"]);
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, "_work/\n");
          const deepDir = `${deepDraftWorktree}/_work/${Array.from({ length: 18 }, (_, i) => `d${i}`).join("/")}`;
          yield* fs.makeDirectory(deepDir, { recursive: true });
          yield* fs.writeFileString(`${deepDir}/draft.md`, "deep draft\n");

          setThreads([
            shell({ branch: "feature", worktreePath: worktree }),
            shell({
              id: ThreadId.make("t-deep-draft"),
              branch: "deep-draft",
              worktreePath: deepDraftWorktree,
            }),
          ]);

          const report = yield* service.runNow;
          expect(report.entries.find((entry) => entry.path === worktree)).toMatchObject({
            outcome: "kept",
          });
          expect(yield* fs.readFileString(`${submodule}/build/design.md`)).toBe(
            "untracked draft\n",
          );
          expect(yield* fs.readFileString(`${submodule}/build/tracked-design.md`)).toBe(
            "local rewrite\n",
          );

          // Owner of the 18-level-deep _work/ draft still receives Wake #1 naming _work/.
          const deepWakes = () =>
            dispatchedCommands.filter(
              (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "t-deep-draft",
            );
          expect(deepWakes()).toHaveLength(1);
          const firstDeepWake = deepWakes()[0];
          if (firstDeepWake?.type === "message.dispatch") {
            expect(firstDeepWake.text).toContain("_work/");
          }

          // Subsequent sweep after 24h does not blindly re-wake while inspection is incomplete.
          yield* TestClock.adjust("24 hours");
          yield* service.runNow;
          expect(deepWakes()).toHaveLength(1);
        }),
      ),
  );

  it.live(
    "fails closed on symlink .gitignore in deinitialized submodules and still wakes on truncated ignored-file listings",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            worktree,
            submodule,
            command,
            setThreads,
            dispatchedCommands,
          } = yield* submoduleCleanupFixture();

          // 1) Committed .gitignore is a symlink pointing to "build"; must NOT treat "build" as
          //    an ignore rule and must keep untracked module/build/design.md.
          yield* fs.remove(`${submodule}/.gitignore`);
          yield* fs.symlink("build", `${submodule}/.gitignore`);
          yield* command(submodule, ["add", ".gitignore"]);
          yield* command(submodule, ["commit", "-m", "symlink gitignore"]);
          yield* command(submodule, ["push", "origin", "HEAD:submodule-symlink"]);
          yield* command(worktree, ["commit", "-am", "bump symlink submodule"]);
          yield* command(worktree, ["submodule", "deinit", "module"]);
          yield* fs.makeDirectory(`${submodule}/build`, { recursive: true });
          yield* fs.writeFileString(`${submodule}/build/design.md`, "preserve me\n");

          // 2) Second worktree with > 64 KiB of ignored build/ dirs plus zz_drafts/result.md;
          //    must remove regenerable-only builds and still find & wake for zz_drafts/.
          yield* command(repo, ["merge", "--ff-only", "feature"]);
          const hugeIgnoredWorktree = `${worktree}-huge-ignored`;
          yield* command(repo, [
            "worktree",
            "add",
            "-b",
            "huge-ignored",
            hugeIgnoredWorktree,
            "main",
          ]);
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, "build/\nzz_drafts/\n");
          const pad = "x".repeat(120);
          for (let i = 0; i < 600; i++) {
            const dir = `${hugeIgnoredWorktree}/${pad}-${i}/build`;
            yield* fs.makeDirectory(dir, { recursive: true });
            yield* fs.writeFileString(`${dir}/out.js`, "ok\n");
          }
          yield* fs.makeDirectory(`${hugeIgnoredWorktree}/zz_drafts`, { recursive: true });
          yield* fs.writeFileString(`${hugeIgnoredWorktree}/zz_drafts/result.md`, "draft\n");

          setThreads([
            shell({ branch: "feature", worktreePath: worktree }),
            shell({
              id: ThreadId.make("t-huge-ignored"),
              branch: "huge-ignored",
              worktreePath: hugeIgnoredWorktree,
            }),
          ]);

          const report = yield* service.runNow;
          expect(report.entries.find((entry) => entry.path === worktree)).toMatchObject({
            outcome: "kept",
          });
          expect(yield* fs.readFileString(`${submodule}/build/design.md`)).toBe("preserve me\n");

          const hugeEntry = report.entries.find((entry) => entry.path === hugeIgnoredWorktree);
          expect(hugeEntry?.outcome).toBe("kept");
          expect(hugeEntry?.reason).toContain("zz_drafts/");
          const hugeWakes = dispatchedCommands.filter(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "t-huge-ignored",
          );
          expect(hugeWakes).toHaveLength(1);
        }),
      ),
  );

  it.live(
    "uses parent gitlink SHA over stale stored HEAD, checks tracked paths case-insensitively, and wakes on truncated git status",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            worktree,
            submodule,
            command,
            setThreads,
            dispatchedCommands,
          } = yield* submoduleCleanupFixture();

          // 1) Parent gitlink points to commit B (still ignores build/ while tracking Build/design.md
          //    and composed-Unicode build/café.md, and stops ignoring dist/), while stored submodule
          //    HEAD is rolled back to A (ignored both).
          yield* fs.writeFileString(`${submodule}/.gitignore`, "build/\ndist/\n");
          yield* command(submodule, ["add", "-f", ".gitignore"]);
          yield* command(submodule, ["commit", "-m", "A ignores build and dist"]);
          const commitA = (yield* command(submodule, ["rev-parse", "HEAD"])).stdout.trim();

          const composedCafe = "Build/caf\u00e9.md";
          const decomposedCafe = "build/cafe\u0301.md";
          const upperSigma = "Build/\u03a3.md";
          const finalSigma = "build/\u03c2.md";
          yield* fs.writeFileString(`${submodule}/.gitignore`, "build/\n");
          yield* fs.makeDirectory(`${submodule}/Build`, { recursive: true });
          yield* fs.writeFileString(`${submodule}/Build/design.md`, "tracked v1\n");
          yield* fs.writeFileString(`${submodule}/${composedCafe}`, "tracked cafe v1\n");
          yield* fs.writeFileString(`${submodule}/${upperSigma}`, "tracked sigma v1\n");
          yield* command(submodule, [
            "add",
            "-f",
            ".gitignore",
            "Build/design.md",
            composedCafe,
            upperSigma,
          ]);
          yield* command(submodule, [
            "commit",
            "-m",
            "B stops ignoring dist and tracks Build/design.md, café.md, and Σ.md",
          ]);
          yield* command(submodule, ["push", "origin", "HEAD:submodule-gitlink-ahead"]);
          yield* command(worktree, ["commit", "-am", "record B"]);
          yield* command(submodule, ["checkout", "--detach", commitA]);
          yield* command(worktree, ["submodule", "deinit", "-f", "module"]);
          yield* fs.makeDirectory(`${submodule}/build`, { recursive: true });
          yield* fs.writeFileString(`${submodule}/build/design.md`, "local rewrite\n");
          yield* fs.writeFileString(`${submodule}/${decomposedCafe}`, "local cafe rewrite\n");
          yield* fs.writeFileString(`${submodule}/${finalSigma}`, "local sigma rewrite\n");
          yield* fs.makeDirectory(`${submodule}/dist`, { recursive: true });
          yield* fs.writeFileString(`${submodule}/dist/untracked.txt`, "not ignored in B\n");

          // 2) Second worktree with > 64 KiB of untracked files so git status truncates, plus
          //    an ignored _work/design.md; must still name _work/ and send Wake #1.
          yield* command(repo, ["merge", "--ff-only", "feature"]);
          const hugeStatusWorktree = `${worktree}-huge-status`;
          yield* command(repo, [
            "worktree",
            "add",
            "-b",
            "huge-status",
            hugeStatusWorktree,
            "main",
          ]);
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, "_work/\n");
          const pad = "u".repeat(120);
          for (let i = 0; i < 600; i++) {
            yield* fs.writeFileString(`${hugeStatusWorktree}/${pad}-${i}.txt`, "untracked\n");
          }
          yield* fs.makeDirectory(`${hugeStatusWorktree}/_work`, { recursive: true });
          yield* fs.writeFileString(`${hugeStatusWorktree}/_work/design.md`, "draft\n");

          setThreads([
            shell({ branch: "feature", worktreePath: worktree }),
            shell({
              id: ThreadId.make("t-huge-status"),
              branch: "huge-status",
              worktreePath: hugeStatusWorktree,
            }),
          ]);

          const sigmaAliasedOnHost = yield* fs.exists(`${submodule}/${upperSigma}`);
          const report = yield* service.runNow;
          const worktreeEntry = report.entries.find((entry) => entry.path === worktree);
          expect(worktreeEntry?.outcome).toBe("kept");
          expect(yield* fs.readFileString(`${submodule}/build/design.md`)).toBe("local rewrite\n");
          expect(yield* fs.readFileString(`${submodule}/${decomposedCafe}`)).toBe(
            "local cafe rewrite\n",
          );
          const worktreeWake = dispatchedCommands.find(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "thread-1",
          );
          expect(worktreeWake?.type).toBe("message.dispatch");
          if (worktreeWake?.type === "message.dispatch") {
            expect(worktreeWake.text).toContain("module/build/design.md");
            expect(worktreeWake.text.normalize("NFC")).toContain("module/build/caf\u00e9.md");
            expect(worktreeWake.text).toContain("module/dist/untracked.txt");
            if (sigmaAliasedOnHost) {
              expect(worktreeWake.text).toContain(`module/${finalSigma}`);
            }
          }

          const hugeStatusEntry = report.entries.find((entry) => entry.path === hugeStatusWorktree);
          expect(hugeStatusEntry?.outcome).toBe("kept");
          expect(hugeStatusEntry?.reason).toContain("_work/");
          const hugeStatusWakes = dispatchedCommands.filter(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "t-huge-status",
          );
          expect(hugeStatusWakes).toHaveLength(1);
        }),
      ),
  );

  it.live(
    "does not apply an outer deinitialized submodule's ignore rules inside a deinitialized nested child submodule",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, worktree, submodule, child, command, setThreads } =
            yield* submoduleCleanupFixture();
          // Outer module ignores build/, while nested child tracks build/design.md.
          yield* fs.makeDirectory(`${child}/build`, { recursive: true });
          yield* fs.writeFileString(`${child}/build/design.md`, "child tracked v1\n");
          yield* command(child, ["add", "-f", "build/design.md"]);
          yield* command(child, ["commit", "-m", "track build/design.md"]);
          yield* command(child, ["push", "origin", "HEAD:child-tracked-build"]);
          yield* fs.writeFileString(`${submodule}/.gitignore`, "build/\n");
          yield* command(submodule, ["add", "-f", ".gitignore", "child"]);
          yield* command(submodule, ["commit", "-m", "outer ignores build and bumps child"]);
          yield* command(submodule, ["push", "origin", "HEAD:outer-ignores-build"]);
          yield* command(worktree, ["commit", "-am", "bump outer"]);

          // Deinitialize BOTH child and outer module, then recreate module/child/build/design.md.
          yield* command(submodule, ["submodule", "deinit", "-f", "child"]);
          yield* command(worktree, ["submodule", "deinit", "-f", "module"]);
          yield* fs.makeDirectory(`${child}/build`, { recursive: true });
          yield* fs.writeFileString(`${child}/build/design.md`, "child local rewrite\n");

          setThreads([shell({ branch: "feature", worktreePath: worktree })]);
          const report = yield* service.runNow;
          const entry = report.entries.find((e) => e.path === worktree);
          expect(entry?.outcome).toBe("kept");
          expect(entry?.reason).toContain("module/child/build/design.md");
          expect(yield* fs.readFileString(`${child}/build/design.md`)).toBe(
            "child local rewrite\n",
          );
        }),
      ),
  );

  it.live(
    "keeps task-folder checkouts when non-regenerable ignored files are written during measurement or right before deletion",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const baseFs = yield* FileSystem.FileSystem;
          let measuredCheckout: string | undefined;
          let projectCheckoutPath: string | undefined;
          let projectAdminModules: string | undefined;
          let projectModulesChecks = 0;
          let injected = false;
          let injectedBeforeDelete = false;
          const hookedFs: FileSystem.FileSystem = {
            ...baseFs,
            readDirectory: (directory, options) =>
              Effect.gen(function* () {
                if (!injected && measuredCheckout !== undefined && directory === measuredCheckout) {
                  injected = true;
                  yield* baseFs.makeDirectory(`${measuredCheckout}/_work`, { recursive: true });
                  yield* baseFs.writeFileString(
                    `${measuredCheckout}/_work/results.jsonl`,
                    '{"ok":true}\n',
                  );
                }
                return yield* baseFs.readDirectory(directory, options);
              }),
            exists: (filePath) =>
              Effect.gen(function* () {
                if (
                  projectAdminModules !== undefined &&
                  projectCheckoutPath !== undefined &&
                  filePath === projectAdminModules
                ) {
                  projectModulesChecks += 1;
                  // 1st check is submoduleRemoval; 2nd is inside removeLinkedWorktree.
                  if (!injectedBeforeDelete && projectModulesChecks === 2) {
                    injectedBeforeDelete = true;
                    yield* baseFs.writeFileString(`${projectCheckoutPath}/.env.late`, "LATE=1\n");
                  }
                }
                return yield* baseFs.exists(filePath);
              }),
          };
          const { service, fs, repo, command, setTaskFolders, setThreads, dispatchedCommands } =
            yield* cleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeKeepWhen: "any-local-files",
              worktreeOnMerge: true,
              worktreeOnDelete: true,
              worktreeAfterDays: 1,
              worktreeSettledAfterDays: null,
            }).pipe(Effect.provideService(FileSystem.FileSystem, hookedFs));

          const apiFolder = `${repo}/dist/api`;
          yield* fs.makeDirectory(apiFolder, { recursive: true });
          yield* command(apiFolder, ["init", "-b", "main"]);
          yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "original\n");
          yield* fs.writeFileString(`${apiFolder}/.git/info/exclude`, "_work/\n");
          yield* command(apiFolder, ["add", "."]);
          yield* command(apiFolder, ["commit", "-m", "initial"]);

          const webFolder = `${repo}/dist/web`;
          yield* fs.makeDirectory(webFolder, { recursive: true });
          yield* command(webFolder, ["init", "-b", "main"]);
          yield* command(webFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(webFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${webFolder}/tracked.txt`, "original\n");
          yield* fs.writeFileString(`${webFolder}/.git/info/exclude`, ".env.late\n");
          yield* command(webFolder, ["add", "."]);
          yield* command(webFolder, ["commit", "-m", "initial"]);

          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [
                { name: "api", path: apiFolder },
                { name: "web", path: webFolder },
              ],
              thread: null,
            }).pipe(
              Layer.provide(
                Layer.fresh(GitVcsDriver.layer).pipe(
                  Layer.provide(Layer.succeed(FileSystem.FileSystem, hookedFs)),
                  Layer.provide(NodeServices.layer),
                ),
              ),
              Layer.provide(NodeCrypto.layer),
              Layer.provide(Layer.succeed(FileSystem.FileSystem, hookedFs)),
            ),
          );
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-mid-measure",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          const trackedCheckout = taskFolder.repositories.find(
            (r) => r.name === "api",
          )!.worktreePath;
          const webCheckout = taskFolder.repositories.find((r) => r.name === "web")!.worktreePath;
          measuredCheckout = yield* fs.realPath(trackedCheckout);
          projectCheckoutPath = webCheckout;
          const webAdminDir = (yield* command(webCheckout, [
            "rev-parse",
            "--absolute-git-dir",
          ])).stdout.trim();
          projectAdminModules = `${webAdminDir}/modules`;

          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-mid-measure",
              worktreePath: taskFolder.projectPath,
              status: "completed",
              createdAt: at(-3 * DAY_MS),
              latestRunCompletedAt: at(-2 * DAY_MS),
              updatedAt: at(-2 * DAY_MS),
            }),
          ]);

          const report = yield* service.runNow;
          expect(injected).toBe(true);
          expect(projectModulesChecks).toBeGreaterThanOrEqual(2);
          expect(injectedBeforeDelete).toBe(true);
          const keptTracked = report.entries.find((entry) => entry.path === trackedCheckout);
          expect(keptTracked?.outcome).toBe("kept");
          expect(keptTracked?.reason).toContain("_work/");
          expect(yield* fs.readFileString(`${trackedCheckout}/_work/results.jsonl`)).toBe(
            '{"ok":true}\n',
          );
          const keptWeb = report.entries.find((entry) => entry.path === webCheckout);
          expect(keptWeb?.outcome).toBe("kept");
          expect(keptWeb?.reason).toContain(".env.late");
          expect(yield* fs.readFileString(`${webCheckout}/.env.late`)).toBe("LATE=1\n");
          const wake = dispatchedCommands.find(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "thread-1",
          );
          expect(wake?.type).toBe("message.dispatch");
          if (wake?.type === "message.dispatch") {
            expect(wake.text).toContain("_work/");
            expect(wake.text).toContain(".env.late");
          }
        }),
      ),
  );

  it.live(
    "keeps an ordinary worktree when a non-regenerable ignored file is written during submodule inspection or right before deletion",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const baseFs = yield* FileSystem.FileSystem;
          let targetWorktree: string | undefined;
          let secondWorktreePath: string | undefined;
          let targetAdminModules: string | undefined;
          let gitmodulesChecks = 0;
          let modulesChecks = 0;
          let injectedDuringSubmodule = false;
          let injectedBeforeDelete = false;
          const { service, fs, repo, worktree, command, setThreads, dispatchedCommands } =
            yield* cleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeKeepWhen: "any-local-files",
              worktreeOnMerge: true,
              worktreeOnDelete: true,
              worktreeAfterDays: 1,
              worktreeSettledAfterDays: null,
            }).pipe(
              Effect.provideService(FileSystem.FileSystem, {
                ...baseFs,
                exists: (filePath) =>
                  Effect.gen(function* () {
                    if (
                      targetWorktree !== undefined &&
                      filePath === `${targetWorktree}/.gitmodules`
                    ) {
                      gitmodulesChecks += 1;
                      // 1st check is inside measureWorktree; 2nd check is inside submoduleRemoval.
                      if (!injectedDuringSubmodule && gitmodulesChecks === 2) {
                        injectedDuringSubmodule = true;
                        yield* baseFs.writeFileString(`${targetWorktree}/.env`, "SECRET=1\n");
                      }
                    }
                    if (
                      targetAdminModules !== undefined &&
                      secondWorktreePath !== undefined &&
                      filePath === targetAdminModules
                    ) {
                      modulesChecks += 1;
                      // 1st check is submoduleRemoval; 2nd is inside removeLinkedWorktree.
                      if (!injectedBeforeDelete && modulesChecks === 2) {
                        injectedBeforeDelete = true;
                        yield* baseFs.writeFileString(
                          `${secondWorktreePath}/.env.late`,
                          "LATE=1\n",
                        );
                      }
                    }
                    return yield* baseFs.exists(filePath);
                  }),
              }),
            );

          const secondWorktree = `${worktree}-before-delete`;
          yield* command(repo, [
            "worktree",
            "add",
            "-b",
            "feature-before-delete",
            secondWorktree,
            "main",
          ]);
          const secondAdminDir = (yield* command(secondWorktree, [
            "rev-parse",
            "--absolute-git-dir",
          ])).stdout.trim();
          targetWorktree = worktree;
          secondWorktreePath = secondWorktree;
          targetAdminModules = `${secondAdminDir}/modules`;
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, ".env\n.env.late\n");
          yield* command(repo, ["merge", "--ff-only", "feature"]);
          setThreads([
            shell({
              branch: "feature",
              worktreePath: worktree,
              status: "completed",
              createdAt: at(-3 * DAY_MS),
              latestRunCompletedAt: at(-2 * DAY_MS),
              updatedAt: at(-2 * DAY_MS),
            }),
            shell({
              id: ThreadId.make("thread-2"),
              branch: "feature-before-delete",
              worktreePath: secondWorktree,
              status: "completed",
              createdAt: at(-3 * DAY_MS),
              latestRunCompletedAt: at(-2 * DAY_MS),
              updatedAt: at(-2 * DAY_MS),
            }),
          ]);

          // Single sweep exercises both:
          // - thread-1: .env written during submoduleRemoval (2nd .gitmodules check)
          // - thread-2: .env.late written inside removeLinkedWorktree (2nd adminDir/modules check)
          const report = yield* service.runNow;
          expect(gitmodulesChecks).toBeGreaterThanOrEqual(2);
          expect(injectedDuringSubmodule).toBe(true);
          expect(modulesChecks).toBeGreaterThanOrEqual(2);
          expect(injectedBeforeDelete).toBe(true);

          const keptFirst = report.entries.find((entry) => entry.path === worktree);
          expect(keptFirst?.outcome).toBe("kept");
          expect(keptFirst?.reason).toContain(".env");
          expect(yield* fs.readFileString(`${worktree}/.env`)).toBe("SECRET=1\n");
          const firstWake = dispatchedCommands.find(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "thread-1",
          );
          expect(firstWake?.type).toBe("message.dispatch");
          if (firstWake?.type === "message.dispatch") {
            expect(firstWake.text).toContain(".env");
          }

          const keptSecond = report.entries.find((entry) => entry.path === secondWorktree);
          expect(keptSecond?.outcome).toBe("kept");
          expect(keptSecond?.reason).toContain(".env.late");
          expect(yield* fs.readFileString(`${secondWorktree}/.env.late`)).toBe("LATE=1\n");
          const secondWake = dispatchedCommands.find(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "thread-2",
          );
          expect(secondWake?.type).toBe("message.dispatch");
          if (secondWake?.type === "message.dispatch") {
            expect(secondWake.text).toContain(".env.late");
          }
        }),
      ),
  );

  it.live(
    "ignores core.worktree redirection, catches late submodule writes in beforeDelete, and never wipes late root files on rmdir",
    () =>
      Effect.gen(function* () {
        // 1) core.worktree pointing to another clean directory must not hide .env in the worktree.
        yield* runCleanupTest(
          Effect.gen(function* () {
            const decoy = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
              prefix: "cleanup-decoy-",
            });
            const {
              service,
              fs,
              repo,
              worktree,
              command,
              setSettings,
              setThreads,
              setBranchPullRequests,
              dispatchedCommands,
            } = yield* cleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeKeepWhen: "any-local-files",
              worktreeOnMerge: true,
              worktreeOnDelete: true,
              worktreeAfterDays: 1,
              worktreeSettledAfterDays: null,
            });
            yield* fs.writeFileString(`${repo}/.git/info/exclude`, ".env\n");
            yield* fs.writeFileString(`${worktree}/.env`, "CORE_WORKTREE_SECRET=1\n");
            yield* command(repo, ["merge", "--ff-only", "feature"]);
            yield* command(repo, ["config", "extensions.worktreeConfig", "true"]);
            yield* command(worktree, ["config", "--worktree", "core.worktree", decoy]);
            setThreads([
              shell({
                branch: "feature",
                worktreePath: worktree,
                status: "completed",
                createdAt: at(-3 * DAY_MS),
                latestRunCompletedAt: at(-2 * DAY_MS),
                updatedAt: at(-2 * DAY_MS),
              }),
            ]);

            const report = yield* service.runNow;
            const entry = report.entries.find((e) => e.path === worktree);
            expect(entry?.outcome).toBe("kept");
            expect(entry?.reason).toContain(".env");
            expect(yield* fs.readFileString(`${worktree}/.env`)).toBe("CORE_WORKTREE_SECRET=1\n");
            const wake = dispatchedCommands.find(
              (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "thread-1",
            );
            expect(wake?.type).toBe("message.dispatch");

            // Also verify tracked-changes mode on a merged PR binds git clean to the worktree and never wipes decoy.
            const remote = yield* fs.realPath(
              yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-decoy-rem-" }),
            );
            yield* command(remote, ["init", "--bare", "-b", "main"]);
            yield* command(repo, ["remote", "add", "origin", remote]);
            yield* command(repo, ["push", "-u", "origin", "main"]);
            yield* command(repo, ["remote", "set-head", "origin", "main"]);
            const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
            yield* command(repo, ["merge", "--ff-only", "feature"]);
            yield* command(repo, ["push", "origin", "main"]);
            setBranchPullRequests({
              feature: {
                number: 57,
                title: "Merged PR",
                url: "https://github.com/acme/repo/pull/57",
                baseRef: "main",
                headRef: "feature",
                headSha,
                state: "merged",
                repositoryKey: null,
                mergedAt: "2026-06-09T12:00:00.000Z",
                updatedAt: "2026-06-09T12:00:00.000Z",
              },
            });
            yield* fs.writeFileString(`${decoy}/unrelated.txt`, "keep me\n");
            setSettings({
              storageCleanup: {
                ...DEFAULT_SERVER_SETTINGS.storageCleanup,
                worktreeKeepWhen: "tracked-changes",
                worktreeOnMerge: true,
                worktreeOnDelete: false,
                worktreeAfterDays: null,
                worktreeSettledAfterDays: null,
              },
            });
            const cleaned = yield* service.runNow;
            expect(cleaned.entries.find((e) => e.path === worktree)?.outcome).toBe("removed");
            expect(yield* fs.readFileString(`${decoy}/unrelated.txt`)).toBe("keep me\n");
          }),
        );

        // 2) Populated submodule file written after first submoduleRemoval and before beforeDelete.
        yield* runCleanupTest(
          Effect.gen(function* () {
            const baseFs = yield* FileSystem.FileSystem;
            let subPath: string | undefined;
            let worktreeLockFile: string | undefined;
            let injectedSub = false;
            const hookedFs: FileSystem.FileSystem = {
              ...baseFs,
              stat: (filePath) =>
                Effect.gen(function* () {
                  if (
                    !injectedSub &&
                    subPath !== undefined &&
                    worktreeLockFile !== undefined &&
                    filePath === worktreeLockFile
                  ) {
                    // Runs inside removeLinkedWorktree (after first submoduleRemoval, before beforeDelete).
                    injectedSub = true;
                    yield* baseFs.writeFileString(`${subPath}/.env`, "SUB_LATE=1\n");
                  }
                  return yield* baseFs.stat(filePath);
                }),
            };
            const {
              service,
              fs,
              repo,
              worktree,
              submodule,
              command,
              setThreads,
              dispatchedCommands,
            } = yield* submoduleCleanupFixture().pipe(
              Effect.provideService(FileSystem.FileSystem, hookedFs),
            );
            yield* command(repo, ["merge", "--ff-only", "feature"]);
            const subGitDir = (yield* command(submodule, [
              "rev-parse",
              "--absolute-git-dir",
            ])).stdout.trim();
            const worktreeAdminDir = (yield* command(worktree, [
              "rev-parse",
              "--absolute-git-dir",
            ])).stdout.trim();
            yield* fs.writeFileString(`${subGitDir}/info/exclude`, ".env\n");
            subPath = submodule;
            worktreeLockFile = `${worktreeAdminDir}/locked`;
            setThreads([
              shell({
                branch: "feature",
                worktreePath: worktree,
                status: "completed",
                createdAt: at(-3 * DAY_MS),
                latestRunCompletedAt: at(-2 * DAY_MS),
                updatedAt: at(-2 * DAY_MS),
              }),
            ]);

            const report = yield* service.runNow;
            expect(injectedSub).toBe(true);
            const entry = report.entries.find((e) => e.path === worktree);
            expect(entry?.outcome).toBe("kept");
            expect(entry?.reason).toContain(".env");
            expect(yield* fs.readFileString(`${submodule}/.env`)).toBe("SUB_LATE=1\n");
            const wake = dispatchedCommands.find(
              (cmd) => cmd.type === "message.dispatch" && cmd.threadId === "thread-1",
            );
            expect(wake?.type).toBe("message.dispatch");
            if (wake?.type === "message.dispatch") {
              expect(wake.text).toContain("module/.env");
            }
          }),
        );

        // 3) Root file written after removeLinkedWorktree enumerates entries, right before .git removal.
        yield* runCleanupTest(
          Effect.gen(function* () {
            const baseFs = yield* FileSystem.FileSystem;
            let targetWorktree: string | undefined;
            let targetGitFile: string | undefined;
            let injectedBeforeGitRemove = false;
            const hookedFs: FileSystem.FileSystem = {
              ...baseFs,
              remove: (filePath, options) =>
                Effect.gen(function* () {
                  if (
                    !injectedBeforeGitRemove &&
                    targetWorktree !== undefined &&
                    targetGitFile !== undefined &&
                    filePath === targetGitFile
                  ) {
                    injectedBeforeGitRemove = true;
                    yield* baseFs.writeFileString(`${targetWorktree}/.env`, "RACE_ROOT=1\n");
                  }
                  return yield* baseFs.remove(filePath, options);
                }),
            };
            const { service, fs, repo, worktree, command, setThreads } = yield* cleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeKeepWhen: "any-local-files",
              worktreeOnMerge: true,
              worktreeOnDelete: true,
              worktreeAfterDays: 1,
              worktreeSettledAfterDays: null,
            }).pipe(Effect.provideService(FileSystem.FileSystem, hookedFs));
            yield* fs.writeFileString(`${repo}/.git/info/exclude`, ".env\n");
            yield* command(repo, ["merge", "--ff-only", "feature"]);
            targetWorktree = worktree;
            targetGitFile = `${worktree}/.git`;
            setThreads([
              shell({
                branch: "feature",
                worktreePath: worktree,
                status: "completed",
                createdAt: at(-3 * DAY_MS),
                latestRunCompletedAt: at(-2 * DAY_MS),
                updatedAt: at(-2 * DAY_MS),
              }),
            ]);

            const report = yield* service.runNow;
            expect(injectedBeforeGitRemove).toBe(true);
            const entry = report.entries.find((e) => e.path === worktree);
            expect(entry?.outcome).not.toBe("removed");
            expect(yield* fs.readFileString(`${worktree}/.env`)).toBe("RACE_ROOT=1\n");
            expect(yield* fs.exists(`${worktree}/.git`)).toBe(true);
          }),
        );

        // 4) Deinitialized submodule whose name ("engine") differs from its path ("vendor/lib")
        //    with only ignored build/ output must resolve modules/engine and be removed.
        yield* runCleanupTest(
          Effect.gen(function* () {
            const { service, fs, repo, worktree, command, setThreads, dispatchedCommands } =
              yield* cleanupFixture({
                ...DEFAULT_SERVER_SETTINGS.storageCleanup,
                worktreeKeepWhen: "any-local-files",
                worktreeOnMerge: true,
                worktreeOnDelete: true,
                worktreeAfterDays: 1,
                worktreeSettledAfterDays: null,
              });
            const subOrigin = yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-sub-named-" });
            yield* command(subOrigin, ["init", "-b", "main"]);
            yield* command(subOrigin, ["config", "user.email", "cleanup@example.test"]);
            yield* command(subOrigin, ["config", "user.name", "Cleanup test"]);
            yield* fs.writeFileString(`${subOrigin}/.gitignore`, "build/\n");
            yield* fs.writeFileString(`${subOrigin}/lib.txt`, "v1\n");
            yield* command(subOrigin, ["add", "."]);
            yield* command(subOrigin, ["commit", "-m", "initial"]);

            yield* command(worktree, [
              "-c",
              "protocol.file.allow=always",
              "submodule",
              "add",
              "--name",
              "engine",
              subOrigin,
              "vendor/lib",
            ]);
            yield* command(worktree, ["commit", "-am", "add named submodule"]);
            yield* command(repo, ["merge", "--ff-only", "feature"]);
            yield* command(worktree, ["submodule", "deinit", "-f", "vendor/lib"]);
            yield* fs.makeDirectory(`${worktree}/vendor/lib/build`, { recursive: true });
            yield* fs.writeFileString(`${worktree}/vendor/lib/build/out.js`, "compiled\n");

            setThreads([
              shell({
                branch: "feature",
                worktreePath: worktree,
                status: "completed",
                createdAt: at(-3 * DAY_MS),
                latestRunCompletedAt: at(-2 * DAY_MS),
                updatedAt: at(-2 * DAY_MS),
              }),
            ]);

            const report = yield* service.runNow;
            expect(report.entries.find((e) => e.path === worktree)?.outcome).toBe("removed");
            expect(yield* fs.exists(worktree)).toBe(false);
            expect(dispatchedCommands).toHaveLength(0);
          }),
        );

        // 5) When .gitmodules renames a deinitialized submodule and modules/<newName> is absent,
        //    do not fall back to a stale modules/<path> repo's info/exclude rules.
        yield* runCleanupTest(
          Effect.gen(function* () {
            const { service, fs, repo, worktree, command, setThreads } = yield* cleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeKeepWhen: "any-local-files",
              worktreeOnMerge: true,
              worktreeOnDelete: true,
              worktreeAfterDays: 1,
              worktreeSettledAfterDays: null,
            });
            const subOrigin = yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-sub-stale-" });
            yield* command(subOrigin, ["init", "-b", "main"]);
            yield* command(subOrigin, ["config", "user.email", "cleanup@example.test"]);
            yield* command(subOrigin, ["config", "user.name", "Cleanup test"]);
            yield* fs.writeFileString(`${subOrigin}/lib.txt`, "v1\n");
            yield* command(subOrigin, ["add", "."]);
            yield* command(subOrigin, ["commit", "-m", "initial"]);

            yield* command(worktree, [
              "-c",
              "protocol.file.allow=always",
              "submodule",
              "add",
              subOrigin,
              "vendor/lib",
            ]);
            const adminDir = (yield* command(worktree, [
              "rev-parse",
              "--absolute-git-dir",
            ])).stdout.trim();
            yield* fs.writeFileString(`${adminDir}/modules/vendor/lib/info/exclude`, "build/\n");
            yield* command(worktree, ["commit", "-am", "add submodule"]);
            yield* command(worktree, ["submodule", "deinit", "-f", "vendor/lib"]);
            // Rename submodule in .gitmodules without moving modules/vendor/lib -> modules/engine.
            yield* fs.writeFileString(
              `${worktree}/.gitmodules`,
              `[submodule "engine"]\n\tpath = vendor/lib\n\turl = ${subOrigin}\n`,
            );
            yield* command(worktree, ["commit", "-am", "rename submodule in .gitmodules"]);
            yield* command(repo, ["merge", "--ff-only", "feature"]);
            yield* fs.makeDirectory(`${worktree}/vendor/lib/build`, { recursive: true });
            yield* fs.writeFileString(`${worktree}/vendor/lib/build/out.js`, "not ignored\n");

            setThreads([
              shell({
                branch: "feature",
                worktreePath: worktree,
                status: "completed",
                createdAt: at(-3 * DAY_MS),
                latestRunCompletedAt: at(-2 * DAY_MS),
                updatedAt: at(-2 * DAY_MS),
              }),
            ]);

            const report = yield* service.runNow;
            expect(report.entries.find((e) => e.path === worktree)?.outcome).toBe("kept");
            expect(yield* fs.readFileString(`${worktree}/vendor/lib/build/out.js`)).toBe(
              "not ignored\n",
            );
          }),
        );
      }),
  );
});

describe("closed-unmerged pull request cleanup (#197)", () => {
  const pullRequestFixture = (state: "closed" | "open") =>
    Effect.gen(function* () {
      // Uses DEFAULT_SERVER_SETTINGS.storageCleanup directly to verify default-on cleanup.
      const fixture = yield* cleanupFixture(DEFAULT_SERVER_SETTINGS.storageCleanup);
      const { fs, repo, worktree, command, setBranchPullRequests } = fixture;
      const remote = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-closed-rem-" }),
      );
      yield* command(remote, ["init", "--bare", "-b", "main"]);
      yield* command(repo, ["remote", "add", "origin", remote]);
      yield* command(repo, ["push", "-u", "origin", "main"]);
      yield* command(repo, ["remote", "set-head", "origin", "main"]);
      yield* fs.writeFileString(`${worktree}/tracked.txt`, "pr commit\n");
      yield* command(worktree, ["commit", "-am", "pr commit"]);
      yield* command(worktree, ["push", "-u", "origin", "feature"]);
      const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
      setBranchPullRequests({
        feature: {
          number: 1201,
          title: state === "closed" ? "Closed PR" : "Open PR",
          url: "https://github.com/acme/repo/pull/1201",
          baseRef: "main",
          headRef: "feature",
          headSha,
          state,
          repositoryKey: null,
          closedAt: state === "closed" ? "2026-12-10T12:00:00.000Z" : null,
          mergedAt: null,
          updatedAt: "2026-12-10T12:00:00.000Z",
        },
      });
      return fixture;
    });

  it.live(
    "removes a clean pushed worktree whose PR was closed without merge under default settings, ignoring regenerable output and keeping the branch",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, repo, worktree, command } = yield* pullRequestFixture("closed");
          yield* fs.writeFileString(
            `${repo}/.git/info/exclude`,
            "node_modules/\n.venv/\n__pycache__/\n.vite-hooks/\n*.tsbuildinfo\n.pytest_cache/\n.ruff_cache/\n.t3/\ndist/\n.expo/\n",
          );
          for (const dir of [
            "node_modules/pkg",
            ".venv/bin",
            "__pycache__",
            ".vite-hooks/_",
            ".pytest_cache/v",
            ".ruff_cache/0.1",
            ".t3/userdata",
            "dist",
            ".expo/web",
          ]) {
            yield* fs.makeDirectory(`${worktree}/${dir}`, { recursive: true });
            yield* fs.writeFileString(`${worktree}/${dir}/cached`, "1\n");
          }
          yield* fs.writeFileString(`${worktree}/tsconfig.tsbuildinfo`, "{}\n");

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "removed",
            reason: "Pull request was closed",
          });
          expect(yield* fs.exists(worktree)).toBe(false);
          // Branch must never be deleted.
          expect(
            (yield* command(repo, ["show-ref", "--verify", "refs/heads/feature"])).stdout.trim(),
          ).not.toBe("");
        }),
      ),
  );

  it.live("keeps a closed-unmerged PR worktree that has an unpushed local commit", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree, command } = yield* pullRequestFixture("closed");
        yield* fs.writeFileString(`${worktree}/tracked.txt`, "unpushed follow-up\n");
        yield* command(worktree, ["commit", "-am", "unpushed follow-up"]);

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome: "kept", reason: "Not merged" });
        expect(yield* fs.exists(worktree)).toBe(true);
        expect(yield* fs.readFileString(`${worktree}/tracked.txt`)).toBe("unpushed follow-up\n");
      }),
    ),
  );

  it.live.each([
    ["a tracked edit", "tracked.txt", "Has uncommitted changes (1 file)"],
    ["an untracked file", "notes.txt", "Has uncommitted changes (1 file)"],
  ] as const)("keeps a closed-unmerged PR worktree with %s", ([_name, file, reason]) =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree } = yield* pullRequestFixture("closed");
        yield* fs.writeFileString(`${worktree}/${file}`, "dirty local work\n");

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome: "kept", reason });
        expect(yield* fs.readFileString(`${worktree}/${file}`)).toBe("dirty local work\n");
      }),
    ),
  );

  it.live("keeps a clean pushed worktree whose PR is still open", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree } = yield* pullRequestFixture("open");

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({ outcome: "kept", reason: "Not merged" });
        expect(yield* fs.exists(worktree)).toBe(true);
      }),
    ),
  );

  it.live(
    "keeps a closed-unmerged PR worktree with an untracked file even when worktreeKeepWhen is tracked-changes",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, worktree, setSettings } = yield* pullRequestFixture("closed");
          setSettings({
            storageCleanup: {
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeKeepWhen: "tracked-changes",
            },
          });
          yield* fs.writeFileString(`${worktree}/notes.txt`, "untracked local notes\n");

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Has uncommitted changes (1 file)",
          });
          expect(yield* fs.readFileString(`${worktree}/notes.txt`)).toBe("untracked local notes\n");
        }),
      ),
  );

  it.live("keeps a detached HEAD worktree even when commitPullRequest returns a closed PR", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, worktree, command, setBranchPullRequests } =
          yield* pullRequestFixture("closed");
        const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
        yield* command(worktree, ["checkout", "--detach", headSha]);
        yield* command(worktree, ["commit", "--allow-empty", "-m", "detached review head"]);
        const detachedSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
        setBranchPullRequests({
          feature: {
            number: 1201,
            title: "Closed PR",
            url: "https://github.com/acme/repo/pull/1201",
            baseRef: "main",
            headRef: "feature",
            headSha: detachedSha,
            state: "closed",
            repositoryKey: null,
            closedAt: "2026-12-10T12:00:00.000Z",
            mergedAt: null,
            updatedAt: "2026-12-10T12:00:00.000Z",
          },
        });

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Repository or branch changed",
        });
        expect(yield* fs.exists(worktree)).toBe(true);
      }),
    ),
  );

  it.live.each(["reopened", "force-pushed"] as const)(
    "keeps a closed-unmerged PR worktree when the PR is %s during measurement",
    (change) =>
      runCleanupTest(
        Effect.gen(function* () {
          const fixture = yield* pausedMeasurementFixture(DEFAULT_SERVER_SETTINGS.storageCleanup);
          const { fs, repo, worktree, command, setBranchPullRequests } = fixture;
          const remote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-closed-race-rem-" }),
          );
          yield* command(remote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", remote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "pr commit\n");
          yield* command(worktree, ["commit", "-am", "pr commit"]);
          yield* command(worktree, ["push", "-u", "origin", "feature"]);
          const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
          const closedPr = {
            number: 1201,
            title: "Closed PR",
            url: "https://github.com/acme/repo/pull/1201",
            baseRef: "main",
            headRef: "feature",
            headSha,
            state: "closed" as const,
            repositoryKey: null,
            closedAt: "2026-12-10T12:00:00.000Z",
            mergedAt: null,
            updatedAt: "2026-12-10T12:00:00.000Z",
          };
          setBranchPullRequests({ feature: closedPr });

          const run = yield* fixture.service.runNow.pipe(Effect.forkChild);
          yield* Deferred.await(fixture.measuring);
          setBranchPullRequests({
            feature:
              change === "reopened"
                ? { ...closedPr, state: "open", closedAt: null }
                : { ...closedPr, headSha: "0".repeat(40) },
          });
          yield* Deferred.succeed(fixture.resume, undefined);

          const report = yield* Fiber.join(run);
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason:
              change === "reopened"
                ? "Pull request is still open"
                : "Pull request state changed since check",
          });
          expect(yield* fs.exists(worktree)).toBe(true);
        }),
      ),
  );

  it.live(
    "keeps a closed-unmerged PR worktree with an ignored .env even when worktreeKeepWhen is uncommitted-changes",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, repo, worktree, setSettings } = yield* pullRequestFixture("closed");
          setSettings({
            storageCleanup: {
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeKeepWhen: "uncommitted-changes",
            },
          });
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, ".env\n");
          yield* fs.writeFileString(`${worktree}/.env`, "SECRET=keep\n");

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Has ignored files (.env)",
          });
          expect(yield* fs.readFileString(`${worktree}/.env`)).toBe("SECRET=keep\n");
        }),
      ),
  );

  it.live(
    "keeps a worktree on detached HEAD at a pushed commit even when the thread's recorded branch has a closed PR",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, worktree, command } = yield* pullRequestFixture("closed");
          const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
          // Detached HEAD at the pushed commit (feature and origin/feature still point here).
          yield* command(worktree, ["checkout", "--detach", headSha]);

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({ outcome: "kept", reason: "Not merged" });
          expect(yield* fs.exists(worktree)).toBe(true);
        }),
      ),
  );

  it.live(
    "keeps a settled subagent worktree whose own branch has an open PR even when its parent's work landed",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const fixture = yield* cleanupFixture(DEFAULT_SERVER_SETTINGS.storageCleanup);
          const { service, fs, repo, worktree, command, setBranchPullRequests, setThreads } =
            fixture;
          const remote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-subagent-open-rem-" }),
          );
          yield* command(remote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", remote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);
          // Subagent branch commits already landed on origin/main.
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "subagent commit\n");
          yield* command(worktree, ["commit", "-am", "subagent commit"]);
          yield* command(repo, ["merge", "--ff-only", "feature"]);
          yield* command(repo, ["push", "origin", "main"]);
          const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();

          const parent = shell({
            id: ThreadId.make("parent-1"),
            branch: "parent-feature",
            worktreePath: null,
            settledAt: at(-2 * DAY_MS),
            settledOverride: "settled",
          });
          const child = shell({
            id: ThreadId.make("child-1"),
            branch: "feature",
            worktreePath: worktree,
            settledAt: at(-2 * DAY_MS),
            settledOverride: "settled",
            lineage: {
              parentThreadId: parent.id,
              rootThreadId: parent.id,
              relationshipToParent: "subagent",
            },
          });
          setThreads([child, parent]);
          setBranchPullRequests({
            feature: {
              number: 999,
              title: "Child open PR",
              url: "https://github.com/acme/repo/pull/999",
              baseRef: "main",
              headRef: "feature",
              headSha,
              state: "open",
              repositoryKey: null,
              closedAt: null,
              mergedAt: null,
              updatedAt: "2026-12-10T12:00:00.000Z",
            },
          });

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Pull request is still open",
          });
          expect(yield* fs.exists(worktree)).toBe(true);
        }),
      ),
  );

  it.live(
    "keeps a task-folder closed-unmerged PR checkout when the PR is reopened during nested measurement",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const baseFs = yield* FileSystem.FileSystem;
          let nestedCheckoutPath: string | undefined;
          let reopened = false;
          let reopenHook: (() => void) | undefined;
          const hookedFs: FileSystem.FileSystem = {
            ...baseFs,
            readDirectory: (directory, options) =>
              Effect.gen(function* () {
                if (
                  !reopened &&
                  nestedCheckoutPath !== undefined &&
                  directory === nestedCheckoutPath
                ) {
                  reopened = true;
                  reopenHook?.();
                }
                return yield* baseFs.readDirectory(directory, options);
              }),
          };
          const { service, fs, repo, command, setTaskFolders, setThreads, setBranchPullRequests } =
            yield* cleanupFixture(DEFAULT_SERVER_SETTINGS.storageCleanup).pipe(
              Effect.provideService(FileSystem.FileSystem, hookedFs),
            );

          const remote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-tf-closed-rem-" }),
          );
          yield* command(remote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", remote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);

          const apiFolder = `${repo}/dist/api`;
          yield* fs.makeDirectory(apiFolder, { recursive: true });
          yield* command(apiFolder, ["init", "-b", "main"]);
          yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "api\n");
          yield* command(apiFolder, ["add", "."]);
          yield* command(apiFolder, ["commit", "-m", "initial"]);

          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [{ name: "api", path: apiFolder }],
              thread: null,
            }).pipe(
              Layer.provide(
                Layer.fresh(GitVcsDriver.layer).pipe(
                  Layer.provide(Layer.succeed(FileSystem.FileSystem, hookedFs)),
                  Layer.provide(NodeServices.layer),
                ),
              ),
              Layer.provide(NodeCrypto.layer),
              Layer.provide(Layer.succeed(FileSystem.FileSystem, hookedFs)),
            ),
          );
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-closed",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          const projectWorktree = taskFolder.projectPath;
          const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
          yield* fs.writeFileString(`${projectWorktree}/tracked.txt`, "closed pr commit\n");
          yield* command(projectWorktree, ["commit", "-am", "closed pr commit"]);
          yield* command(projectWorktree, ["push", "-u", "origin", "task-closed"]);
          const headSha = (yield* command(projectWorktree, ["rev-parse", "HEAD"])).stdout.trim();
          nestedCheckoutPath = yield* fs.realPath(apiWorktree);

          const closedPr = {
            number: 1205,
            title: "Closed task-folder PR",
            url: "https://github.com/acme/repo/pull/1205",
            baseRef: "main",
            headRef: "task-closed",
            headSha,
            state: "closed" as const,
            repositoryKey: null,
            closedAt: "2026-12-10T12:00:00.000Z",
            mergedAt: null,
            updatedAt: "2026-12-10T12:00:00.000Z",
          };
          setBranchPullRequests({ "task-closed": closedPr });
          reopenHook = () => {
            setBranchPullRequests({
              "task-closed": { ...closedPr, state: "open", closedAt: null },
            });
          };
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-closed",
              worktreePath: projectWorktree,
              status: "completed",
            }),
          ]);

          const report = yield* service.runNow;
          expect(reopened).toBe(true);
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Pull request is still open",
          });
          expect(yield* fs.exists(projectWorktree)).toBe(true);
          expect(yield* fs.exists(apiWorktree)).toBe(true);
        }),
      ),
  );

  it.live(
    "keeps an age-eligible worktree with an ignored .env even when worktreeKeepWhen is uncommitted-changes",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, repo, worktree } = yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeAfterDays: 8,
            worktreeOnMerge: false,
            worktreeKeepWhen: "uncommitted-changes",
          });
          yield* fs.writeFileString(`${repo}/.git/info/exclude`, ".env\n");
          yield* fs.writeFileString(`${worktree}/.env`, "AGE_SECRET=keep\n");

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Has ignored files (.env)",
          });
          expect(yield* fs.readFileString(`${worktree}/.env`)).toBe("AGE_SECRET=keep\n");
        }),
      ),
  );

  it.live("keeps an age-eligible task folder when its project branch has an open PR", () =>
    runCleanupTest(
      Effect.gen(function* () {
        const { service, fs, repo, command, setTaskFolders, setThreads, setBranchPullRequests } =
          yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeAfterDays: 1,
            worktreeOnMerge: false,
          });
        const apiFolder = `${repo}/dist/api`;
        yield* fs.makeDirectory(apiFolder, { recursive: true });
        yield* command(apiFolder, ["init", "-b", "main"]);
        yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
        yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
        yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "api\n");
        yield* command(apiFolder, ["add", "."]);
        yield* command(apiFolder, ["commit", "-m", "initial"]);

        const context = yield* Layer.build(
          layerTaskFoldersWithGit({
            workspaceRoot: repo,
            trackedFolders: [{ name: "api", path: apiFolder }],
            thread: null,
          }).pipe(
            Layer.provide(Layer.fresh(GitVcsDriver.layer).pipe(Layer.provide(NodeServices.layer))),
            Layer.provide(NodeCrypto.layer),
          ),
        );
        const taskFolders = Context.get(context, TaskFolders.TaskFolders);
        const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
        const { taskFolder } = yield* taskFolders.create({
          plan: plan!,
          branch: "task-age-open",
          projectStart: { refName: "main", baseRefName: "main" },
          startFromOrigin: false,
          projectCommands: "permitted",
        });
        const headSha = (yield* command(taskFolder.projectPath, [
          "rev-parse",
          "HEAD",
        ])).stdout.trim();
        setBranchPullRequests({
          "task-age-open": {
            number: 1301,
            title: "Open PR on aged task folder",
            url: "https://github.com/acme/repo/pull/1301",
            baseRef: "main",
            headRef: "task-age-open",
            headSha,
            state: "open",
            repositoryKey: null,
            closedAt: null,
            mergedAt: null,
            updatedAt: "2026-12-10T12:00:00.000Z",
          },
        });
        setTaskFolders(taskFolders);
        setThreads([
          shell({
            branch: "task-age-open",
            worktreePath: taskFolder.projectPath,
            status: "completed",
            createdAt: at(-3 * DAY_MS),
            latestRunCompletedAt: at(-2 * DAY_MS),
            updatedAt: at(-2 * DAY_MS),
          }),
        ]);

        const report = yield* service.runNow;
        expect(report.entries[0]).toMatchObject({
          outcome: "kept",
          reason: "Pull request is still open",
        });
        expect(yield* fs.exists(taskFolder.projectPath)).toBe(true);
      }),
    ),
  );

  it.live(
    "keeps a task folder with a closed project PR when a nested checkout branch has an open PR",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, repo, command, setTaskFolders, setThreads, setBranchPullRequests } =
            yield* cleanupFixture(DEFAULT_SERVER_SETTINGS.storageCleanup);
          const remote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-tf-nested-open-rem-" }),
          );
          yield* command(remote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", remote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);

          const apiFolder = `${repo}/dist/api`;
          yield* fs.makeDirectory(apiFolder, { recursive: true });
          yield* command(apiFolder, ["init", "-b", "main"]);
          yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "api\n");
          yield* command(apiFolder, ["add", "."]);
          yield* command(apiFolder, ["commit", "-m", "initial"]);

          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [{ name: "api", path: apiFolder }],
              thread: null,
            }).pipe(
              Layer.provide(
                Layer.fresh(GitVcsDriver.layer).pipe(Layer.provide(NodeServices.layer)),
              ),
              Layer.provide(NodeCrypto.layer),
            ),
          );
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-closed-parent",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          const projectWorktree = taskFolder.projectPath;
          const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
          yield* fs.writeFileString(`${projectWorktree}/tracked.txt`, "closed project commit\n");
          yield* command(projectWorktree, ["commit", "-am", "closed project commit"]);
          yield* command(projectWorktree, ["push", "-u", "origin", "task-closed-parent"]);
          const projectHeadSha = (yield* command(projectWorktree, [
            "rev-parse",
            "HEAD",
          ])).stdout.trim();
          // Nested checkout is on its own branch with an open PR.
          yield* command(apiWorktree, ["checkout", "-b", "api-open-branch"]);
          const apiHeadSha = (yield* command(apiWorktree, ["rev-parse", "HEAD"])).stdout.trim();

          setBranchPullRequests({
            "task-closed-parent": {
              number: 1302,
              title: "Closed project PR",
              url: "https://github.com/acme/repo/pull/1302",
              baseRef: "main",
              headRef: "task-closed-parent",
              headSha: projectHeadSha,
              state: "closed",
              repositoryKey: null,
              closedAt: "2026-12-10T12:00:00.000Z",
              mergedAt: null,
              updatedAt: "2026-12-10T12:00:00.000Z",
            },
            "api-open-branch": {
              number: 1303,
              title: "Open nested api PR",
              url: "https://github.com/acme/api/pull/1303",
              baseRef: "main",
              headRef: "api-open-branch",
              headSha: apiHeadSha,
              state: "open",
              repositoryKey: null,
              closedAt: null,
              mergedAt: null,
              updatedAt: "2026-12-10T12:00:00.000Z",
            },
          });
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-closed-parent",
              worktreePath: projectWorktree,
              status: "completed",
            }),
          ]);

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Pull request is still open",
          });
          expect(yield* fs.exists(projectWorktree)).toBe(true);
          expect(yield* fs.exists(apiWorktree)).toBe(true);
        }),
      ),
  );

  it.live(
    "keeps a merged-PR worktree when a new PR is opened on the branch during measurement",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const fixture = yield* pausedMeasurementFixture(DEFAULT_SERVER_SETTINGS.storageCleanup);
          const { fs, repo, worktree, command, setBranchPullRequests } = fixture;
          const remote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-merged-newpr-rem-" }),
          );
          yield* command(remote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", remote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "merged commit\n");
          yield* command(worktree, ["commit", "-am", "merged commit"]);
          const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
          yield* command(repo, ["merge", "--ff-only", "feature"]);
          yield* command(repo, ["push", "origin", "main"]);
          setBranchPullRequests({
            feature: {
              number: 1304,
              title: "Merged PR",
              url: "https://github.com/acme/repo/pull/1304",
              baseRef: "main",
              headRef: "feature",
              headSha,
              state: "merged",
              repositoryKey: null,
              closedAt: null,
              mergedAt: "2026-12-10T12:00:00.000Z",
              updatedAt: "2026-12-10T12:00:00.000Z",
            },
          });

          const run = yield* fixture.service.runNow.pipe(Effect.forkChild);
          yield* Deferred.await(fixture.measuring);
          setBranchPullRequests({
            feature: {
              number: 1305,
              title: "New open PR on reused branch",
              url: "https://github.com/acme/repo/pull/1305",
              baseRef: "main",
              headRef: "feature",
              headSha,
              state: "open",
              repositoryKey: null,
              closedAt: null,
              mergedAt: null,
              updatedAt: "2026-12-11T12:00:00.000Z",
            },
          });
          yield* Deferred.succeed(fixture.resume, undefined);

          const report = yield* Fiber.join(run);
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Pull request is still open",
          });
          expect(yield* fs.exists(worktree)).toBe(true);
        }),
      ),
  );

  it.live(
    "keeps a closed-unmerged PR worktree if a local commit is created during the final provider lookup",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, repo, worktree, command, setBranchPullRequests } =
            yield* cleanupFixture(DEFAULT_SERVER_SETTINGS.storageCleanup);
          const remote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-commit-during-lookup-rem-" }),
          );
          yield* command(remote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", remote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "pr commit\n");
          yield* command(worktree, ["commit", "-am", "pr commit"]);
          yield* command(worktree, ["push", "-u", "origin", "feature"]);
          const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
          const closedPrResponse: GitManager.GitBranchPullRequest = {
            number: 1306,
            title: "Closed PR",
            url: "https://github.com/acme/repo/pull/1306",
            baseRef: "main",
            headRef: "feature",
            headSha,
            state: "closed",
            repositoryKey: null,
            closedAt: "2026-12-10T12:00:00.000Z",
            mergedAt: null,
            updatedAt: "2026-12-10T12:00:00.000Z",
          };
          let prLookupCount = 0;
          const prs: Record<string, GitManager.GitBranchPullRequest> = {};
          Object.defineProperty(prs, "feature", {
            enumerable: true,
            get() {
              prLookupCount += 1;
              // 1st call is eligibility check; 2nd call is inside finalRemovalGate.
              if (prLookupCount === 2) {
                NodeFS.writeFileSync(`${worktree}/tracked.txt`, "unpushed commit during lookup\n");
                NodeChildProcess.execFileSync(
                  "git",
                  ["commit", "-am", "unpushed commit during lookup"],
                  {
                    cwd: worktree,
                  },
                );
              }
              return closedPrResponse;
            },
          });
          setBranchPullRequests(prs);

          const report = yield* service.runNow;
          expect(prLookupCount).toBe(2);
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Commit changed since check",
          });
          expect(yield* fs.readFileString(`${worktree}/tracked.txt`)).toBe(
            "unpushed commit during lookup\n",
          );
        }),
      ),
  );

  // Round 4 real-git regressions: real worktrees, bare remotes, and repo-owner+branch keyed PRs.
  const makeOwnerBranchPrResolver = (
    remoteToOwnerRepo: ReadonlyMap<string, string>,
    getPrs: () => Readonly<Record<string, GitManager.GitBranchPullRequest>>,
  ) => {
    return (input: { readonly cwd: string; readonly branch: string }) =>
      Effect.sync(() => {
        const remoteRes = NodeChildProcess.spawnSync("git", ["remote", "get-url", "origin"], {
          cwd: input.cwd,
          encoding: "utf8",
        });
        if (remoteRes.status !== 0) return null;
        const remoteUrl = remoteRes.stdout.trim();
        const ownerRepo = remoteToOwnerRepo.get(remoteUrl) ?? remoteUrl;
        return getPrs()[`${ownerRepo}:${input.branch}`] ?? null;
      });
  };

  it.live(
    "keeps an age-eligible task folder when its project checkout has an open PR while a nested repo is on another branch (owner+branch keyed)",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            command,
            setTaskFolders,
            setThreads,
            setBranchPullRequestResolver,
          } = yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeAfterDays: 1,
            worktreeOnMerge: false,
            worktreeOnDelete: false,
          });
          const projectRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-proj-rem-" }),
          );
          yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", projectRemote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);

          const apiRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-api-rem-" }),
          );
          yield* command(apiRemote, ["init", "--bare", "-b", "main"]);
          const apiFolder = `${repo}/dist/api`;
          yield* fs.makeDirectory(apiFolder, { recursive: true });
          yield* command(apiFolder, ["init", "-b", "main"]);
          yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "api\n");
          yield* command(apiFolder, ["add", "."]);
          yield* command(apiFolder, ["commit", "-m", "initial"]);
          yield* command(apiFolder, ["remote", "add", "origin", apiRemote]);
          yield* command(apiFolder, ["push", "-u", "origin", "main"]);

          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [{ name: "api", path: apiFolder }],
              thread: null,
            }).pipe(
              Layer.provide(
                Layer.fresh(GitVcsDriver.layer).pipe(Layer.provide(NodeServices.layer)),
              ),
              Layer.provide(NodeCrypto.layer),
            ),
          );
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-r4-proj-open",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          const projectWorktree = taskFolder.projectPath;
          const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
          yield* command(projectWorktree, ["push", "-u", "origin", "task-r4-proj-open"]);
          // Nested repo is on a DIFFERENT branch with no open PR.
          yield* command(apiWorktree, ["checkout", "-b", "api-other-branch"]);
          yield* command(apiWorktree, ["push", "-u", "origin", "api-other-branch"]);
          const projectHeadSha = (yield* command(projectWorktree, [
            "rev-parse",
            "HEAD",
          ])).stdout.trim();

          const ownerMap = new Map([
            [projectRemote, "acme/project"],
            [apiRemote, "acme/api"],
          ]);
          setBranchPullRequestResolver(
            makeOwnerBranchPrResolver(ownerMap, () => ({
              "acme/project:task-r4-proj-open": {
                number: 1401,
                title: "Open project PR",
                url: "https://github.com/acme/project/pull/1401",
                baseRef: "main",
                headRef: "task-r4-proj-open",
                headSha: projectHeadSha,
                state: "open",
                repositoryKey: "github.com/acme/project",
                closedAt: null,
                mergedAt: null,
                updatedAt: "2026-12-10T12:00:00.000Z",
              },
            })),
          );
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-r4-proj-open",
              worktreePath: projectWorktree,
              status: "completed",
              createdAt: at(-3 * DAY_MS),
              latestRunCompletedAt: at(-2 * DAY_MS),
              updatedAt: at(-2 * DAY_MS),
            }),
          ]);

          const report = yield* service.runNow;
          expect(report.entries.some((e) => e.outcome === "removed")).toBe(false);
          expect(yield* fs.exists(projectWorktree)).toBe(true);
          expect(yield* fs.exists(apiWorktree)).toBe(true);
        }),
      ),
  );

  it.live(
    "removes a clean pushed task folder whose project PR was closed without merge (owner+branch keyed)",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            command,
            setTaskFolders,
            setThreads,
            setBranchPullRequestResolver,
          } = yield* cleanupFixture(DEFAULT_SERVER_SETTINGS.storageCleanup);
          const projectRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-closed-proj-rem-" }),
          );
          yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", projectRemote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);

          const apiRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-closed-api-rem-" }),
          );
          yield* command(apiRemote, ["init", "--bare", "-b", "main"]);
          const apiFolder = `${repo}/dist/api`;
          yield* fs.makeDirectory(apiFolder, { recursive: true });
          yield* command(apiFolder, ["init", "-b", "main"]);
          yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "api\n");
          yield* command(apiFolder, ["add", "."]);
          yield* command(apiFolder, ["commit", "-m", "initial"]);
          yield* command(apiFolder, ["remote", "add", "origin", apiRemote]);
          yield* command(apiFolder, ["push", "-u", "origin", "main"]);

          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [{ name: "api", path: apiFolder }],
              thread: null,
            }).pipe(
              Layer.provide(
                Layer.fresh(GitVcsDriver.layer).pipe(Layer.provide(NodeServices.layer)),
              ),
              Layer.provide(NodeCrypto.layer),
            ),
          );
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-r4-closed-ok",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          const projectWorktree = taskFolder.projectPath;
          const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
          yield* fs.writeFileString(`${projectWorktree}/tracked.txt`, "closed pr work\n");
          yield* command(projectWorktree, ["commit", "-am", "closed pr work"]);
          yield* command(projectWorktree, ["push", "-u", "origin", "task-r4-closed-ok"]);
          yield* command(apiWorktree, ["push", "-u", "origin", "task-r4-closed-ok"]);
          const projectHeadSha = (yield* command(projectWorktree, [
            "rev-parse",
            "HEAD",
          ])).stdout.trim();

          const ownerMap = new Map([
            [projectRemote, "acme/project"],
            [apiRemote, "acme/api"],
          ]);
          setBranchPullRequestResolver(
            makeOwnerBranchPrResolver(ownerMap, () => ({
              "acme/project:task-r4-closed-ok": {
                number: 1402,
                title: "Closed project PR",
                url: "https://github.com/acme/project/pull/1402",
                baseRef: "main",
                headRef: "task-r4-closed-ok",
                headSha: projectHeadSha,
                state: "closed",
                repositoryKey: "github.com/acme/project",
                closedAt: "2026-12-10T12:00:00.000Z",
                mergedAt: null,
                updatedAt: "2026-12-10T12:00:00.000Z",
              },
            })),
          );
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-r4-closed-ok",
              worktreePath: projectWorktree,
              status: "completed",
            }),
          ]);

          const report = yield* service.runNow;
          expect(report.entries.some((e) => e.outcome === "kept")).toBe(false);
          expect(yield* fs.exists(projectWorktree)).toBe(false);
          expect(yield* fs.exists(apiWorktree)).toBe(false);
          expect(
            (yield* command(repo, [
              "show-ref",
              "--verify",
              "refs/heads/task-r4-closed-ok",
            ])).stdout.trim(),
          ).not.toBe("");
        }),
      ),
  );

  it.live(
    "does not run git clean -ffdx before finalRemovalGate refuses a task-folder checkout under tracked-changes",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            command,
            setTaskFolders,
            setThreads,
            setBranchPullRequestResolver,
          } = yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeKeepWhen: "tracked-changes",
            worktreeOnMerge: true,
            worktreeAfterDays: null,
            worktreeOnDelete: false,
          });
          const projectRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-clean-proj-rem-" }),
          );
          yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", projectRemote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);

          const apiRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-clean-api-rem-" }),
          );
          yield* command(apiRemote, ["init", "--bare", "-b", "main"]);
          const apiFolder = `${repo}/dist/api`;
          yield* fs.makeDirectory(apiFolder, { recursive: true });
          yield* command(apiFolder, ["init", "-b", "main"]);
          yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "api\n");
          yield* fs.writeFileString(`${apiFolder}/.gitignore`, ".env\n");
          yield* command(apiFolder, ["add", "."]);
          yield* command(apiFolder, ["commit", "-m", "initial"]);
          yield* command(apiFolder, ["remote", "add", "origin", apiRemote]);
          yield* command(apiFolder, ["push", "-u", "origin", "main"]);

          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [{ name: "api", path: apiFolder }],
              thread: null,
            }).pipe(
              Layer.provide(
                Layer.fresh(GitVcsDriver.layer).pipe(Layer.provide(NodeServices.layer)),
              ),
              Layer.provide(NodeCrypto.layer),
            ),
          );
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-r4-clean-gate",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          const projectWorktree = taskFolder.projectPath;
          const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
          yield* fs.writeFileString(`${projectWorktree}/tracked.txt`, "merged work\n");
          yield* command(projectWorktree, ["commit", "-am", "merged work"]);
          yield* command(projectWorktree, ["push", "-u", "origin", "task-r4-clean-gate"]);
          const projectHeadSha = (yield* command(projectWorktree, [
            "rev-parse",
            "HEAD",
          ])).stdout.trim();
          yield* command(repo, ["merge", "--ff-only", "task-r4-clean-gate"]);
          yield* command(repo, ["push", "origin", "main"]);

          yield* command(apiWorktree, ["push", "-u", "origin", "task-r4-clean-gate"]);
          const apiHeadSha = (yield* command(apiWorktree, ["rev-parse", "HEAD"])).stdout.trim();
          // Ignored .env and untracked notes.txt in apiWorktree must NOT be wiped by git clean -ffdx!
          yield* fs.writeFileString(`${apiWorktree}/.env`, "SECRET=must-survive\n");
          yield* fs.writeFileString(`${apiWorktree}/notes.txt`, "untracked must survive\n");

          const ownerMap = new Map([
            [projectRemote, "acme/project"],
            [apiRemote, "acme/api"],
          ]);
          setBranchPullRequestResolver(
            makeOwnerBranchPrResolver(ownerMap, () => ({
              "acme/project:task-r4-clean-gate": {
                number: 1403,
                title: "Merged project PR",
                url: "https://github.com/acme/project/pull/1403",
                baseRef: "main",
                headRef: "task-r4-clean-gate",
                headSha: projectHeadSha,
                state: "merged",
                repositoryKey: "github.com/acme/project",
                closedAt: null,
                mergedAt: "2026-12-10T12:00:00.000Z",
                updatedAt: "2026-12-10T12:00:00.000Z",
              },
              "acme/api:task-r4-clean-gate": {
                number: 1404,
                title: "Open api PR",
                url: "https://github.com/acme/api/pull/1404",
                baseRef: "main",
                headRef: "task-r4-clean-gate",
                headSha: apiHeadSha,
                state: "open",
                repositoryKey: "github.com/acme/api",
                closedAt: null,
                mergedAt: null,
                updatedAt: "2026-12-10T12:00:00.000Z",
              },
            })),
          );
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-r4-clean-gate",
              worktreePath: projectWorktree,
              status: "completed",
            }),
          ]);

          const report = yield* service.runNow;
          expect(report.entries.some((e) => e.outcome === "removed")).toBe(false);
          expect(yield* fs.readFileString(`${apiWorktree}/.env`)).toBe("SECRET=must-survive\n");
          expect(yield* fs.readFileString(`${apiWorktree}/notes.txt`)).toBe(
            "untracked must survive\n",
          );
        }),
      ),
  );

  it.live(
    "does not run approved worktreeLayout.remove teardown when finalRemovalGate refuses due to an open PR",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            command,
            setTaskFolders,
            setThreads,
            setBranchPullRequestResolver,
          } = yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeAfterDays: 1,
            worktreeOnMerge: false,
            worktreeOnDelete: false,
          });
          const projectRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-td-proj-rem-" }),
          );
          yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", projectRemote]);

          const apiRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-td-api-rem-" }),
          );
          yield* command(apiRemote, ["init", "--bare", "-b", "main"]);
          const nestedFolder = `${repo}/nested`;
          yield* fs.makeDirectory(nestedFolder, { recursive: true });
          yield* command(nestedFolder, ["init", "-b", "main"]);
          yield* command(nestedFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(nestedFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${nestedFolder}/tracked.txt`, "original\n");
          yield* command(nestedFolder, ["add", "."]);
          yield* command(nestedFolder, ["commit", "-m", "initial"]);
          yield* command(nestedFolder, ["remote", "add", "origin", apiRemote]);
          yield* command(nestedFolder, ["push", "-u", "origin", "main"]);

          yield* command(repo, ["add", "nested"]);
          yield* fs.writeFileString(
            `${repo}/layout.cjs`,
            `const { execFileSync } = require("node:child_process");
const { unlinkSync, writeFileSync } = require("node:fs");
const { join } = require("node:path");
const { T3_WORKTREE_PROJECT_PATH: project, T3_WORKTREE_BRANCH: branch } = process.env;
const nested = join(project, "nested");
const [operation] = process.argv.slice(2);
if (operation === "create") {
  execFileSync("git", ["worktree", "add", "-b", branch, project, "main"]);
  execFileSync("git", ["-C", "nested", "worktree", "add", "-b", branch, nested, "main"]);
  writeFileSync("teardown-sentinel", "intact");
} else {
  unlinkSync("teardown-sentinel");
}`,
          );
          yield* fs.writeFileString(
            `${repo}/t3.json`,
            JSON.stringify({
              worktreeLayout: {
                create: "node layout.cjs create",
                remove: "node layout.cjs remove",
              },
            }),
          );
          yield* command(repo, ["add", "t3.json", "layout.cjs"]);
          yield* command(repo, ["commit", "-m", "configure layout teardown"]);
          yield* command(repo, ["push", "-u", "origin", "main"]);

          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [{ name: "nested", path: nestedFolder }],
              thread: null,
            }).pipe(Layer.provide(NodeCrypto.layer)),
          );
          yield* Effect.provideContext(approveLayoutCommands, context);
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-r4-teardown",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          expect(yield* fs.exists(`${repo}/teardown-sentinel`)).toBe(true);
          const projectWorktree = taskFolder.projectPath;
          const nestedWorktree = taskFolder.repositories.find(
            (r) => r.name === "nested",
          )!.worktreePath;
          yield* command(projectWorktree, ["push", "-u", "origin", "task-r4-teardown"]);
          yield* command(nestedWorktree, ["push", "-u", "origin", "task-r4-teardown"]);
          const nestedHeadSha = (yield* command(nestedWorktree, [
            "rev-parse",
            "HEAD",
          ])).stdout.trim();

          const ownerMap = new Map([
            [projectRemote, "acme/project"],
            [apiRemote, "acme/nested"],
          ]);
          setBranchPullRequestResolver(
            makeOwnerBranchPrResolver(ownerMap, () => ({
              "acme/nested:task-r4-teardown": {
                number: 1405,
                title: "Open nested PR blocks teardown",
                url: "https://github.com/acme/nested/pull/1405",
                baseRef: "main",
                headRef: "task-r4-teardown",
                headSha: nestedHeadSha,
                state: "open",
                repositoryKey: "github.com/acme/nested",
                closedAt: null,
                mergedAt: null,
                updatedAt: "2026-12-10T12:00:00.000Z",
              },
            })),
          );
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-r4-teardown",
              worktreePath: projectWorktree,
              status: "completed",
              createdAt: at(-3 * DAY_MS),
              latestRunCompletedAt: at(-2 * DAY_MS),
              updatedAt: at(-2 * DAY_MS),
            }),
          ]);

          const report = yield* service.runNow;
          expect(report.entries.some((e) => e.outcome === "removed")).toBe(false);
          expect(yield* fs.exists(`${repo}/teardown-sentinel`)).toBe(true);
          expect(yield* fs.exists(projectWorktree)).toBe(true);
          expect(yield* fs.exists(nestedWorktree)).toBe(true);
        }),
      ),
  );

  it.live(
    "re-evaluates finalRemovalGate per checkout so a sibling PR opened after removing the first checkout keeps the sibling",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            command,
            setTaskFolders,
            setThreads,
            setBranchPullRequestResolver,
          } = yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeAfterDays: 1,
            worktreeOnMerge: false,
            worktreeOnDelete: false,
          });
          const projectRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-sib-proj-rem-" }),
          );
          yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", projectRemote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);

          const makeTrackedRepo = (name: string) =>
            Effect.gen(function* () {
              const rem = yield* fs.realPath(
                yield* fs.makeTempDirectoryScoped({ prefix: `cleanup-r4-sib-${name}-rem-` }),
              );
              yield* command(rem, ["init", "--bare", "-b", "main"]);
              const folder = `${repo}/dist/${name}`;
              yield* fs.makeDirectory(folder, { recursive: true });
              yield* command(folder, ["init", "-b", "main"]);
              yield* command(folder, ["config", "user.email", "cleanup@example.test"]);
              yield* command(folder, ["config", "user.name", "Cleanup test"]);
              yield* fs.writeFileString(`${folder}/tracked.txt`, `${name}\n`);
              yield* command(folder, ["add", "."]);
              yield* command(folder, ["commit", "-m", "initial"]);
              yield* command(folder, ["remote", "add", "origin", rem]);
              yield* command(folder, ["push", "-u", "origin", "main"]);
              return { name, path: folder, remote: rem };
            });
          const api = yield* makeTrackedRepo("api");
          const web = yield* makeTrackedRepo("web");

          const baseGit = yield* GitVcsDriver.GitVcsDriver;
          let onWorktreeRemoved: ((removedPath: string) => void) | undefined;
          const hookedGit: GitVcsDriver.GitVcsDriver["Service"] = {
            ...baseGit,
            removeWorktree: (input) =>
              baseGit
                .removeWorktree(input)
                .pipe(Effect.tap(() => Effect.sync(() => onWorktreeRemoved?.(input.path)))),
          };
          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [
                { name: api.name, path: api.path },
                { name: web.name, path: web.path },
              ],
              thread: null,
            }).pipe(
              Layer.provide(Layer.succeed(GitVcsDriver.GitVcsDriver, hookedGit)),
              Layer.provide(NodeCrypto.layer),
            ),
          );
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-r4-sibling",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          const projectWorktree = taskFolder.projectPath;
          const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
          const webWorktree = taskFolder.repositories.find((r) => r.name === "web")!.worktreePath;
          yield* command(projectWorktree, ["push", "-u", "origin", "task-r4-sibling"]);
          yield* command(apiWorktree, ["push", "-u", "origin", "task-r4-sibling"]);
          yield* command(webWorktree, ["push", "-u", "origin", "task-r4-sibling"]);
          const apiHeadSha = (yield* command(apiWorktree, ["rev-parse", "HEAD"])).stdout.trim();
          const webHeadSha = (yield* command(webWorktree, ["rev-parse", "HEAD"])).stdout.trim();

          const ownerMap = new Map([
            [projectRemote, "acme/project"],
            [api.remote, "acme/api"],
            [web.remote, "acme/web"],
          ]);
          let currentPrs: Record<string, GitManager.GitBranchPullRequest> = {};
          let openedSiblingPrFor: string | null = null;
          setBranchPullRequestResolver(makeOwnerBranchPrResolver(ownerMap, () => currentPrs));
          onWorktreeRemoved = (removedPath) => {
            if (openedSiblingPrFor !== null) return;
            if (removedPath === apiWorktree) {
              openedSiblingPrFor = webWorktree;
              currentPrs = {
                "acme/web:task-r4-sibling": {
                  number: 1406,
                  title: "Late open PR on web sibling",
                  url: "https://github.com/acme/web/pull/1406",
                  baseRef: "main",
                  headRef: "task-r4-sibling",
                  headSha: webHeadSha,
                  state: "open",
                  repositoryKey: "github.com/acme/web",
                  closedAt: null,
                  mergedAt: null,
                  updatedAt: "2026-12-10T12:00:00.000Z",
                },
              };
            } else if (removedPath === webWorktree) {
              openedSiblingPrFor = apiWorktree;
              currentPrs = {
                "acme/api:task-r4-sibling": {
                  number: 1406,
                  title: "Late open PR on api sibling",
                  url: "https://github.com/acme/api/pull/1406",
                  baseRef: "main",
                  headRef: "task-r4-sibling",
                  headSha: apiHeadSha,
                  state: "open",
                  repositoryKey: "github.com/acme/api",
                  closedAt: null,
                  mergedAt: null,
                  updatedAt: "2026-12-10T12:00:00.000Z",
                },
              };
            }
          };
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-r4-sibling",
              worktreePath: projectWorktree,
              status: "completed",
              createdAt: at(-3 * DAY_MS),
              latestRunCompletedAt: at(-2 * DAY_MS),
              updatedAt: at(-2 * DAY_MS),
            }),
          ]);

          const report = yield* service.runNow;
          expect(openedSiblingPrFor).not.toBeNull();
          expect(yield* fs.exists(openedSiblingPrFor!)).toBe(true);
          expect(yield* fs.exists(projectWorktree)).toBe(true);
          expect(report.entries.find((e) => e.path === openedSiblingPrFor)).toMatchObject({
            outcome: "kept",
            reason: "Pull request is still open",
          });
        }),
      ),
  );

  it.live(
    "keeps a worktree and its initialized submodule when the submodule's checked-out branch has an open PR",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, repo, worktree, command, setBranchPullRequestResolver } =
            yield* cleanupFixture(DEFAULT_SERVER_SETTINGS.storageCleanup);
          const projectRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-sub-proj-rem-" }),
          );
          yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", projectRemote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);

          const subRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-sub-rem-" }),
          );
          yield* command(subRemote, ["init", "--bare", "-b", "main"]);
          const subSeed = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r4-sub-seed-" }),
          );
          yield* command(subSeed, ["init", "-b", "main"]);
          yield* command(subSeed, ["config", "user.email", "cleanup@example.test"]);
          yield* command(subSeed, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${subSeed}/lib.txt`, "v1\n");
          yield* command(subSeed, ["add", "."]);
          yield* command(subSeed, ["commit", "-m", "initial sub"]);
          yield* command(subSeed, ["remote", "add", "origin", subRemote]);
          yield* command(subSeed, ["push", "-u", "origin", "main"]);

          yield* command(worktree, [
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            subRemote,
            "module",
          ]);
          const subWorktree = `${worktree}/module`;
          yield* command(subWorktree, ["config", "user.email", "cleanup@example.test"]);
          yield* command(subWorktree, ["config", "user.name", "Cleanup test"]);
          yield* command(subWorktree, ["checkout", "-b", "sub-open-feature"]);
          yield* fs.writeFileString(`${subWorktree}/lib.txt`, "sub pr work\n");
          yield* command(subWorktree, ["commit", "-am", "sub pr work"]);
          yield* command(subWorktree, ["push", "-u", "origin", "sub-open-feature"]);
          const subHeadSha = (yield* command(subWorktree, ["rev-parse", "HEAD"])).stdout.trim();

          yield* command(worktree, ["commit", "-am", "record submodule"]);
          yield* command(worktree, ["push", "-u", "origin", "feature"]);
          const parentHeadSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
          yield* command(repo, ["merge", "--ff-only", "feature"]);
          yield* command(repo, ["push", "origin", "main"]);

          const ownerMap = new Map([
            [projectRemote, "acme/project"],
            [subRemote, "acme/sub"],
          ]);
          setBranchPullRequestResolver(
            makeOwnerBranchPrResolver(ownerMap, () => ({
              "acme/project:feature": {
                number: 1407,
                title: "Merged parent PR",
                url: "https://github.com/acme/project/pull/1407",
                baseRef: "main",
                headRef: "feature",
                headSha: parentHeadSha,
                state: "merged",
                repositoryKey: "github.com/acme/project",
                closedAt: null,
                mergedAt: "2026-12-10T12:00:00.000Z",
                updatedAt: "2026-12-10T12:00:00.000Z",
              },
              "acme/sub:sub-open-feature": {
                number: 1408,
                title: "Open submodule PR",
                url: "https://github.com/acme/sub/pull/1408",
                baseRef: "main",
                headRef: "sub-open-feature",
                headSha: subHeadSha,
                state: "open",
                repositoryKey: "github.com/acme/sub",
                closedAt: null,
                mergedAt: null,
                updatedAt: "2026-12-10T12:00:00.000Z",
              },
            })),
          );

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Pull request is still open",
          });
          expect(yield* fs.exists(worktree)).toBe(true);
          expect(yield* fs.exists(subWorktree)).toBe(true);
        }),
      ),
  );

  it.live.each(["age", "settled", "deleted"] as const)(
    "keeps a clean worktree one local commit ahead of its published branch under %s rule",
    (rule) =>
      runCleanupTest(
        Effect.gen(function* () {
          const { service, fs, repo, worktree, command, setThreads, setDeletedThreads } =
            yield* cleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeOnMerge: false,
              worktreeAfterDays: rule === "age" ? 1 : null,
              worktreeSettledAfterDays: rule === "settled" ? 1 : null,
              worktreeOnDelete: rule === "deleted",
            });
          const remote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: `cleanup-r4-unpushed-${rule}-rem-` }),
          );
          yield* command(remote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", remote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);
          yield* command(repo, ["remote", "set-head", "origin", "main"]);

          // Push commit A, then make unpushed local commit B (clean working tree, 1 ahead).
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "pushed commit A\n");
          yield* command(worktree, ["commit", "-am", "commit A"]);
          yield* command(worktree, ["push", "-u", "origin", "feature"]);
          yield* fs.writeFileString(`${worktree}/tracked.txt`, "local unpushed commit B\n");
          yield* command(worktree, ["commit", "-am", "commit B"]);

          if (rule === "deleted") {
            setThreads([]);
            setDeletedThreads([
              shell({
                branch: "feature",
                worktreePath: worktree,
                deletedAt: at(-2 * DAY_MS),
              }),
            ]);
          } else {
            setThreads([
              shell({
                branch: "feature",
                worktreePath: worktree,
                status: "completed",
                createdAt: at(-5 * DAY_MS),
                latestRunCompletedAt: at(-3 * DAY_MS),
                updatedAt: at(-3 * DAY_MS),
                ...(rule === "settled"
                  ? { settledAt: at(-3 * DAY_MS), settledOverride: "settled" as const }
                  : {}),
              }),
            ]);
          }

          const report = yield* service.runNow;
          expect(report.entries[0]).toMatchObject({
            outcome: "kept",
            reason: "Has commits that are not merged or pushed",
          });
          expect(yield* fs.exists(worktree)).toBe(true);
          expect(yield* fs.readFileString(`${worktree}/tracked.txt`)).toBe(
            "local unpushed commit B\n",
          );
        }),
      ),
  );

  // Round 5 real-git regressions: beforeDelete HEAD re-read, locked worktree pre-clean check,
  // nested checkout workspace leases, and local-files scan after provider lookups in finalRemovalGate.
  it.live(
    "keeps a single worktree and a task-folder checkout if HEAD switches to detached and commits right before beforeDelete",
    () =>
      Effect.gen(function* () {
        // 1a) Single worktree: detach + unpushed commit during removeLinkedWorktree's lock check.
        yield* runCleanupTest(
          Effect.gen(function* () {
            const baseFs = yield* FileSystem.FileSystem;
            let worktreeLockFile: string | undefined;
            let targetWorktree: string | undefined;
            let detachedDuringRemoval = false;
            const hookedFs: FileSystem.FileSystem = {
              ...baseFs,
              stat: (filePath) =>
                Effect.gen(function* () {
                  if (
                    !detachedDuringRemoval &&
                    worktreeLockFile !== undefined &&
                    targetWorktree !== undefined &&
                    filePath === worktreeLockFile
                  ) {
                    detachedDuringRemoval = true;
                    NodeChildProcess.execFileSync("git", ["checkout", "--detach", "HEAD"], {
                      cwd: targetWorktree,
                    });
                    NodeFS.writeFileSync(
                      `${targetWorktree}/tracked.txt`,
                      "late detached unpushed commit\n",
                    );
                    NodeChildProcess.execFileSync(
                      "git",
                      ["commit", "-am", "late detached unpushed commit"],
                      { cwd: targetWorktree },
                    );
                  }
                  return yield* baseFs.stat(filePath);
                }),
            };
            const { service, fs, repo, worktree, command, setBranchPullRequestResolver } =
              yield* cleanupFixture(DEFAULT_SERVER_SETTINGS.storageCleanup).pipe(
                Effect.provideService(FileSystem.FileSystem, hookedFs),
              );
            const remote = yield* fs.realPath(
              yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-head-rem-" }),
            );
            yield* command(remote, ["init", "--bare", "-b", "main"]);
            yield* command(repo, ["remote", "add", "origin", remote]);
            yield* command(repo, ["push", "-u", "origin", "main"]);
            yield* command(repo, ["remote", "set-head", "origin", "main"]);
            yield* fs.writeFileString(`${worktree}/tracked.txt`, "merged commit\n");
            yield* command(worktree, ["commit", "-am", "merged commit"]);
            yield* command(worktree, ["push", "-u", "origin", "feature"]);
            const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
            yield* command(repo, ["merge", "--ff-only", "feature"]);
            yield* command(repo, ["push", "origin", "main"]);

            const adminDir = (yield* command(worktree, [
              "rev-parse",
              "--absolute-git-dir",
            ])).stdout.trim();
            targetWorktree = worktree;
            worktreeLockFile = `${adminDir}/locked`;

            const ownerMap = new Map([[remote, "acme/project"]]);
            setBranchPullRequestResolver(
              makeOwnerBranchPrResolver(ownerMap, () => ({
                "acme/project:feature": {
                  number: 1501,
                  title: "Merged PR",
                  url: "https://github.com/acme/project/pull/1501",
                  baseRef: "main",
                  headRef: "feature",
                  headSha,
                  state: "merged",
                  repositoryKey: "github.com/acme/project",
                  closedAt: null,
                  mergedAt: "2026-12-10T12:00:00.000Z",
                  updatedAt: "2026-12-10T12:00:00.000Z",
                },
              })),
            );

            const report = yield* service.runNow;
            expect(detachedDuringRemoval).toBe(true);
            expect(report.entries[0]).toMatchObject({
              outcome: "kept",
              reason: "Commit changed since check",
            });
            expect(yield* fs.exists(worktree)).toBe(true);
            expect(yield* fs.readFileString(`${worktree}/tracked.txt`)).toBe(
              "late detached unpushed commit\n",
            );
          }),
        );

        // 1b) Task folder checkout: detach + unpushed commit during removeLinkedWorktree's lock check.
        yield* runCleanupTest(
          Effect.gen(function* () {
            const baseFs = yield* FileSystem.FileSystem;
            let apiLockFile: string | undefined;
            let targetApiWorktree: string | undefined;
            let detachedApiDuringRemoval = false;
            const hookedFs: FileSystem.FileSystem = {
              ...baseFs,
              stat: (filePath) =>
                Effect.gen(function* () {
                  if (
                    !detachedApiDuringRemoval &&
                    apiLockFile !== undefined &&
                    targetApiWorktree !== undefined &&
                    filePath === apiLockFile
                  ) {
                    detachedApiDuringRemoval = true;
                    NodeChildProcess.execFileSync("git", ["checkout", "--detach", "HEAD"], {
                      cwd: targetApiWorktree,
                    });
                    NodeFS.writeFileSync(
                      `${targetApiWorktree}/tracked.txt`,
                      "late detached api commit\n",
                    );
                    NodeChildProcess.execFileSync(
                      "git",
                      ["commit", "-am", "late detached api commit"],
                      { cwd: targetApiWorktree },
                    );
                  }
                  return yield* baseFs.stat(filePath);
                }),
            };
            const {
              service,
              fs,
              repo,
              command,
              setTaskFolders,
              setThreads,
              setBranchPullRequestResolver,
            } = yield* cleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeAfterDays: 1,
              worktreeOnMerge: false,
              worktreeOnDelete: false,
            }).pipe(Effect.provideService(FileSystem.FileSystem, hookedFs));
            const projectRemote = yield* fs.realPath(
              yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-tf-head-proj-rem-" }),
            );
            yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
            yield* command(repo, ["remote", "add", "origin", projectRemote]);
            yield* command(repo, ["push", "-u", "origin", "main"]);

            const apiRemote = yield* fs.realPath(
              yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-tf-head-api-rem-" }),
            );
            yield* command(apiRemote, ["init", "--bare", "-b", "main"]);
            const apiFolder = `${repo}/dist/api`;
            yield* fs.makeDirectory(apiFolder, { recursive: true });
            yield* command(apiFolder, ["init", "-b", "main"]);
            yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
            yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
            yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "api\n");
            yield* command(apiFolder, ["add", "."]);
            yield* command(apiFolder, ["commit", "-m", "initial"]);
            yield* command(apiFolder, ["remote", "add", "origin", apiRemote]);
            yield* command(apiFolder, ["push", "-u", "origin", "main"]);

            const context = yield* Layer.build(
              layerTaskFoldersWithGit({
                workspaceRoot: repo,
                trackedFolders: [{ name: "api", path: apiFolder }],
                thread: null,
              }).pipe(
                Layer.provide(
                  Layer.fresh(GitVcsDriver.layer).pipe(
                    Layer.provide(Layer.succeed(FileSystem.FileSystem, hookedFs)),
                    Layer.provide(NodeServices.layer),
                  ),
                ),
                Layer.provide(NodeCrypto.layer),
                Layer.provide(Layer.succeed(FileSystem.FileSystem, hookedFs)),
              ),
            );
            const taskFolders = Context.get(context, TaskFolders.TaskFolders);
            const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
            const { taskFolder } = yield* taskFolders.create({
              plan: plan!,
              branch: "task-r5-head",
              projectStart: { refName: "main", baseRefName: "main" },
              startFromOrigin: false,
              projectCommands: "permitted",
            });
            const projectWorktree = taskFolder.projectPath;
            const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
            yield* command(projectWorktree, ["push", "-u", "origin", "task-r5-head"]);
            yield* command(apiWorktree, ["push", "-u", "origin", "task-r5-head"]);

            const apiAdminDir = (yield* command(apiWorktree, [
              "rev-parse",
              "--absolute-git-dir",
            ])).stdout.trim();
            targetApiWorktree = apiWorktree;
            apiLockFile = `${apiAdminDir}/locked`;

            const ownerMap = new Map([
              [projectRemote, "acme/project"],
              [apiRemote, "acme/api"],
            ]);
            setBranchPullRequestResolver(makeOwnerBranchPrResolver(ownerMap, () => ({})));
            setTaskFolders(taskFolders);
            setThreads([
              shell({
                branch: "task-r5-head",
                worktreePath: projectWorktree,
                status: "completed",
                createdAt: at(-3 * DAY_MS),
                latestRunCompletedAt: at(-2 * DAY_MS),
                updatedAt: at(-2 * DAY_MS),
              }),
            ]);

            const report = yield* service.runNow;
            expect(detachedApiDuringRemoval).toBe(true);
            expect(report.entries.find((e) => e.path === apiWorktree)?.outcome).toBe("kept");
            expect(yield* fs.exists(apiWorktree)).toBe(true);
            expect(yield* fs.readFileString(`${apiWorktree}/tracked.txt`)).toBe(
              "late detached api commit\n",
            );
          }),
        );
      }),
  );

  it.live(
    "does not run git clean -ffdx on a locked worktree under tracked-changes (single worktree and task folder)",
    () =>
      Effect.gen(function* () {
        // 2a) Single locked worktree under tracked-changes keeps notes.txt and .env.
        yield* runCleanupTest(
          Effect.gen(function* () {
            const { service, fs, repo, worktree, command, setBranchPullRequestResolver } =
              yield* cleanupFixture({
                ...DEFAULT_SERVER_SETTINGS.storageCleanup,
                worktreeKeepWhen: "tracked-changes",
                worktreeOnMerge: true,
                worktreeAfterDays: null,
                worktreeOnDelete: false,
              });
            const remote = yield* fs.realPath(
              yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-lock-rem-" }),
            );
            yield* command(remote, ["init", "--bare", "-b", "main"]);
            yield* command(repo, ["remote", "add", "origin", remote]);
            yield* command(repo, ["push", "-u", "origin", "main"]);
            yield* command(repo, ["remote", "set-head", "origin", "main"]);
            yield* fs.writeFileString(`${worktree}/tracked.txt`, "merged\n");
            yield* command(worktree, ["commit", "-am", "merged"]);
            yield* command(worktree, ["push", "-u", "origin", "feature"]);
            const headSha = (yield* command(worktree, ["rev-parse", "HEAD"])).stdout.trim();
            yield* command(repo, ["merge", "--ff-only", "feature"]);
            yield* command(repo, ["push", "origin", "main"]);

            yield* fs.writeFileString(`${worktree}/notes.txt`, "keep untracked\n");
            yield* fs.writeFileString(`${worktree}/.env`, "SECRET=keep\n");
            yield* command(repo, ["worktree", "lock", worktree]);

            const ownerMap = new Map([[remote, "acme/project"]]);
            setBranchPullRequestResolver(
              makeOwnerBranchPrResolver(ownerMap, () => ({
                "acme/project:feature": {
                  number: 1502,
                  title: "Merged PR",
                  url: "https://github.com/acme/project/pull/1502",
                  baseRef: "main",
                  headRef: "feature",
                  headSha,
                  state: "merged",
                  repositoryKey: "github.com/acme/project",
                  closedAt: null,
                  mergedAt: "2026-12-10T12:00:00.000Z",
                  updatedAt: "2026-12-10T12:00:00.000Z",
                },
              })),
            );

            const report = yield* service.runNow;
            expect(report.entries[0]).toMatchObject({ outcome: "kept" });
            expect(yield* fs.readFileString(`${worktree}/notes.txt`)).toBe("keep untracked\n");
            expect(yield* fs.readFileString(`${worktree}/.env`)).toBe("SECRET=keep\n");
          }),
        );

        // 2b) Locked task-folder nested checkout under tracked-changes keeps notes.txt and .env.
        yield* runCleanupTest(
          Effect.gen(function* () {
            const {
              service,
              fs,
              repo,
              command,
              setTaskFolders,
              setThreads,
              setBranchPullRequestResolver,
            } = yield* cleanupFixture({
              ...DEFAULT_SERVER_SETTINGS.storageCleanup,
              worktreeKeepWhen: "tracked-changes",
              worktreeOnMerge: true,
              worktreeAfterDays: null,
              worktreeOnDelete: false,
            });
            const projectRemote = yield* fs.realPath(
              yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-tflock-proj-rem-" }),
            );
            yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
            yield* command(repo, ["remote", "add", "origin", projectRemote]);
            yield* command(repo, ["push", "-u", "origin", "main"]);
            yield* command(repo, ["remote", "set-head", "origin", "main"]);

            const apiRemote = yield* fs.realPath(
              yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-tflock-api-rem-" }),
            );
            yield* command(apiRemote, ["init", "--bare", "-b", "main"]);
            const apiFolder = `${repo}/dist/api`;
            yield* fs.makeDirectory(apiFolder, { recursive: true });
            yield* command(apiFolder, ["init", "-b", "main"]);
            yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
            yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
            yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "api\n");
            yield* fs.writeFileString(`${apiFolder}/.gitignore`, ".env\n");
            yield* command(apiFolder, ["add", "."]);
            yield* command(apiFolder, ["commit", "-m", "initial"]);
            yield* command(apiFolder, ["remote", "add", "origin", apiRemote]);
            yield* command(apiFolder, ["push", "-u", "origin", "main"]);

            const context = yield* Layer.build(
              layerTaskFoldersWithGit({
                workspaceRoot: repo,
                trackedFolders: [{ name: "api", path: apiFolder }],
                thread: null,
              }).pipe(
                Layer.provide(
                  Layer.fresh(GitVcsDriver.layer).pipe(Layer.provide(NodeServices.layer)),
                ),
                Layer.provide(NodeCrypto.layer),
              ),
            );
            const taskFolders = Context.get(context, TaskFolders.TaskFolders);
            const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
            const { taskFolder } = yield* taskFolders.create({
              plan: plan!,
              branch: "task-r5-locked",
              projectStart: { refName: "main", baseRefName: "main" },
              startFromOrigin: false,
              projectCommands: "permitted",
            });
            const projectWorktree = taskFolder.projectPath;
            const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
            yield* fs.writeFileString(`${projectWorktree}/tracked.txt`, "merged\n");
            yield* command(projectWorktree, ["commit", "-am", "merged"]);
            yield* command(projectWorktree, ["push", "-u", "origin", "task-r5-locked"]);
            const projectHeadSha = (yield* command(projectWorktree, [
              "rev-parse",
              "HEAD",
            ])).stdout.trim();
            yield* command(repo, ["merge", "--ff-only", "task-r5-locked"]);
            yield* command(repo, ["push", "origin", "main"]);

            yield* command(apiWorktree, ["push", "-u", "origin", "task-r5-locked"]);
            yield* fs.writeFileString(`${apiWorktree}/notes.txt`, "keep api untracked\n");
            yield* fs.writeFileString(`${apiWorktree}/.env`, "API_SECRET=keep\n");
            yield* command(apiFolder, ["worktree", "lock", apiWorktree]);

            const ownerMap = new Map([
              [projectRemote, "acme/project"],
              [apiRemote, "acme/api"],
            ]);
            setBranchPullRequestResolver(
              makeOwnerBranchPrResolver(ownerMap, () => ({
                "acme/project:task-r5-locked": {
                  number: 1503,
                  title: "Merged task-folder PR",
                  url: "https://github.com/acme/project/pull/1503",
                  baseRef: "main",
                  headRef: "task-r5-locked",
                  headSha: projectHeadSha,
                  state: "merged",
                  repositoryKey: "github.com/acme/project",
                  closedAt: null,
                  mergedAt: "2026-12-10T12:00:00.000Z",
                  updatedAt: "2026-12-10T12:00:00.000Z",
                },
              })),
            );
            setTaskFolders(taskFolders);
            setThreads([
              shell({
                branch: "task-r5-locked",
                worktreePath: projectWorktree,
                status: "completed",
              }),
            ]);

            const report = yield* service.runNow;
            expect(report.entries.find((e) => e.path === apiWorktree)?.outcome).toBe("kept");
            expect(yield* fs.readFileString(`${apiWorktree}/notes.txt`)).toBe(
              "keep api untracked\n",
            );
            expect(yield* fs.readFileString(`${apiWorktree}/.env`)).toBe("API_SECRET=keep\n");
          }),
        );
      }),
  );

  it.live(
    "acquires workspace leases for every nested task-folder checkout so concurrent nested git work is excluded",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            command,
            setTaskFolders,
            setThreads,
            setBranchPullRequestResolver,
          } = yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeAfterDays: 1,
            worktreeOnMerge: false,
            worktreeOnDelete: false,
          });
          const projectRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-lease-proj-rem-" }),
          );
          yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", projectRemote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);

          const apiRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-lease-api-rem-" }),
          );
          yield* command(apiRemote, ["init", "--bare", "-b", "main"]);
          const apiFolder = `${repo}/dist/api`;
          yield* fs.makeDirectory(apiFolder, { recursive: true });
          yield* command(apiFolder, ["init", "-b", "main"]);
          yield* command(apiFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(apiFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${apiFolder}/tracked.txt`, "api\n");
          yield* command(apiFolder, ["add", "."]);
          yield* command(apiFolder, ["commit", "-m", "initial"]);
          yield* command(apiFolder, ["remote", "add", "origin", apiRemote]);
          yield* command(apiFolder, ["push", "-u", "origin", "main"]);

          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [{ name: "api", path: apiFolder }],
              thread: null,
            }).pipe(
              Layer.provide(
                Layer.fresh(GitVcsDriver.layer).pipe(Layer.provide(NodeServices.layer)),
              ),
              Layer.provide(NodeCrypto.layer),
            ),
          );
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-r5-lease",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          const projectWorktree = taskFolder.projectPath;
          const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
          yield* command(projectWorktree, ["push", "-u", "origin", "task-r5-lease"]);
          yield* command(apiWorktree, ["push", "-u", "origin", "task-r5-lease"]);

          const insideGate = yield* Deferred.make<void>();
          const resumeGate = yield* Deferred.make<void>();
          let pausedOnce = false;
          setBranchPullRequestResolver((input) =>
            Effect.gen(function* () {
              if (!pausedOnce && input.cwd === apiWorktree) {
                pausedOnce = true;
                yield* Deferred.succeed(insideGate, undefined);
                yield* Deferred.await(resumeGate);
              }
              return null;
            }),
          );
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-r5-lease",
              worktreePath: projectWorktree,
              status: "completed",
              createdAt: at(-3 * DAY_MS),
              latestRunCompletedAt: at(-2 * DAY_MS),
              updatedAt: at(-2 * DAY_MS),
            }),
          ]);

          // Pause cleanup inside removeTaskFolder's lease scope, then verify a concurrent git
          // lease on the nested apiWorktree cannot enter until cleanup releases its leases.
          const cleanupFiber = yield* service.runNow.pipe(Effect.forkChild);
          yield* Deferred.await(insideGate);
          const nestedLeaseEntered = yield* Deferred.make<void>();
          const nestedOp = yield* withGitCheckoutLease(
            apiWorktree,
            Deferred.succeed(nestedLeaseEntered, undefined),
          ).pipe(Effect.forkChild({ startImmediately: true }));
          expect(yield* Deferred.isDone(nestedLeaseEntered)).toBe(false);

          yield* Deferred.succeed(resumeGate, undefined);
          yield* Fiber.join(cleanupFiber);
          yield* Fiber.join(nestedOp);
          expect(yield* Deferred.isDone(nestedLeaseEntered)).toBe(true);
        }),
      ),
  );

  it.live(
    "runs finalRemovalGate local-files scan after provider lookups so a .env written during the last lookup stops approved teardown",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            command,
            setTaskFolders,
            setThreads,
            setBranchPullRequestResolver,
          } = yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeAfterDays: 1,
            worktreeOnMerge: false,
            worktreeOnDelete: false,
          });
          const projectRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-order-proj-rem-" }),
          );
          yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", projectRemote]);

          const nestedRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r5-order-nested-rem-" }),
          );
          yield* command(nestedRemote, ["init", "--bare", "-b", "main"]);
          const nestedFolder = `${repo}/nested`;
          yield* fs.makeDirectory(nestedFolder, { recursive: true });
          yield* command(nestedFolder, ["init", "-b", "main"]);
          yield* command(nestedFolder, ["config", "user.email", "cleanup@example.test"]);
          yield* command(nestedFolder, ["config", "user.name", "Cleanup test"]);
          yield* fs.writeFileString(`${nestedFolder}/tracked.txt`, "original\n");
          yield* fs.writeFileString(`${nestedFolder}/.gitignore`, ".env\n");
          yield* command(nestedFolder, ["add", "."]);
          yield* command(nestedFolder, ["commit", "-m", "initial"]);
          yield* command(nestedFolder, ["remote", "add", "origin", nestedRemote]);
          yield* command(nestedFolder, ["push", "-u", "origin", "main"]);

          yield* command(repo, ["add", "nested"]);
          yield* fs.writeFileString(
            `${repo}/layout.cjs`,
            `const { execFileSync } = require("node:child_process");
const { unlinkSync, writeFileSync } = require("node:fs");
const { join } = require("node:path");
const { T3_WORKTREE_PROJECT_PATH: project, T3_WORKTREE_BRANCH: branch } = process.env;
const nested = join(project, "nested");
const [operation] = process.argv.slice(2);
if (operation === "create") {
  execFileSync("git", ["worktree", "add", "-b", branch, project, "main"]);
  execFileSync("git", ["-C", "nested", "worktree", "add", "-b", branch, nested, "main"]);
  writeFileSync("teardown-sentinel", "intact");
} else {
  unlinkSync("teardown-sentinel");
}`,
          );
          yield* fs.writeFileString(
            `${repo}/t3.json`,
            JSON.stringify({
              worktreeLayout: {
                create: "node layout.cjs create",
                remove: "node layout.cjs remove",
              },
            }),
          );
          yield* command(repo, ["add", "t3.json", "layout.cjs"]);
          yield* command(repo, ["commit", "-m", "configure layout teardown"]);
          yield* command(repo, ["push", "-u", "origin", "main"]);

          const context = yield* Layer.build(
            layerTaskFoldersWithGit({
              workspaceRoot: repo,
              trackedFolders: [{ name: "nested", path: nestedFolder }],
              thread: null,
            }).pipe(Layer.provide(NodeCrypto.layer)),
          );
          yield* Effect.provideContext(approveLayoutCommands, context);
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({ projectId: ProjectId.make("project-1") });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-r5-order",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          expect(yield* fs.exists(`${repo}/teardown-sentinel`)).toBe(true);
          const projectWorktree = taskFolder.projectPath;
          const nestedWorktree = taskFolder.repositories.find(
            (r) => r.name === "nested",
          )!.worktreePath;
          yield* command(projectWorktree, ["push", "-u", "origin", "task-r5-order"]);
          yield* command(nestedWorktree, ["push", "-u", "origin", "task-r5-order"]);

          // TaskFolders runs allGo twice (before and inside runLayoutCommand), checking 2 checkouts
          // each with 2 gate targets (8 lookups total). Write an ignored .env during the 8th
          // (final) provider lookup right before worktreeLayout.remove executes.
          let lookupCount = 0;
          let wroteEnvDuringLookup = false;
          setBranchPullRequestResolver((input) =>
            Effect.sync(() => {
              lookupCount += 1;
              if (!wroteEnvDuringLookup && lookupCount === 8 && input.cwd === projectWorktree) {
                wroteEnvDuringLookup = true;
                NodeFS.writeFileSync(`${nestedWorktree}/.env`, "SECRET=during-last-lookup\n");
              }
              return null;
            }),
          );
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-r5-order",
              worktreePath: projectWorktree,
              status: "completed",
              createdAt: at(-3 * DAY_MS),
              latestRunCompletedAt: at(-2 * DAY_MS),
              updatedAt: at(-2 * DAY_MS),
            }),
          ]);

          const report = yield* service.runNow;
          expect(lookupCount).toBeGreaterThanOrEqual(2);
          expect(wroteEnvDuringLookup).toBe(true);
          expect(report.entries.some((e) => e.outcome === "removed")).toBe(false);
          expect(yield* fs.exists(`${repo}/teardown-sentinel`)).toBe(true);
          expect(yield* fs.readFileString(`${nestedWorktree}/.env`)).toBe(
            "SECRET=during-last-lookup\n",
          );
        }),
      ),
  );

  it.live(
    "keeps a task folder when a checkout is added after the initial snapshot so it is not removed without its lease",
    () =>
      runCleanupTest(
        Effect.gen(function* () {
          const {
            service,
            fs,
            repo,
            command,
            setTaskFolders,
            setThreads,
            setBranchPullRequestResolver,
          } = yield* cleanupFixture({
            ...DEFAULT_SERVER_SETTINGS.storageCleanup,
            worktreeOnMerge: true,
            worktreeOnDelete: false,
            worktreeAfterDays: null,
          });
          const projectRemote = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "cleanup-r6-proj-rem-" }),
          );
          yield* command(projectRemote, ["init", "--bare", "-b", "main"]);
          yield* command(repo, ["remote", "add", "origin", projectRemote]);
          yield* command(repo, ["push", "-u", "origin", "main"]);

          const makeNestedRepo = (name: string) =>
            Effect.gen(function* () {
              const remote = yield* fs.realPath(
                yield* fs.makeTempDirectoryScoped({ prefix: `cleanup-r6-${name}-rem-` }),
              );
              yield* command(remote, ["init", "--bare", "-b", "main"]);
              const folder = `${repo}/dist/${name}`;
              yield* fs.makeDirectory(folder, { recursive: true });
              yield* command(folder, ["init", "-b", "main"]);
              yield* command(folder, ["config", "user.email", "cleanup@example.test"]);
              yield* command(folder, ["config", "user.name", "Cleanup test"]);
              yield* fs.writeFileString(`${folder}/tracked.txt`, `${name}\n`);
              yield* command(folder, ["add", "."]);
              yield* command(folder, ["commit", "-m", "initial"]);
              yield* command(folder, ["remote", "add", "origin", remote]);
              yield* command(folder, ["push", "-u", "origin", "main"]);
              return folder;
            });
          const apiFolder = yield* makeNestedRepo("api");
          const webFolder = yield* makeNestedRepo("web");

          const taskFolderState: {
            workspaceRoot: string;
            trackedFolders: ReadonlyArray<{ readonly name: string; readonly path: string }>;
            thread: { worktreePath: string | null; branch: string | null } | null;
          } = {
            workspaceRoot: repo,
            trackedFolders: [
              { name: "api", path: apiFolder },
              { name: "web", path: webFolder },
            ],
            thread: null,
          };
          const context = yield* Layer.build(
            layerTaskFoldersWithGit(taskFolderState).pipe(
              Layer.provide(
                Layer.fresh(GitVcsDriver.layer).pipe(Layer.provide(NodeServices.layer)),
              ),
              Layer.provide(NodeCrypto.layer),
            ),
          );
          const taskFolders = Context.get(context, TaskFolders.TaskFolders);
          const plan = yield* taskFolders.plan({
            projectId: ProjectId.make("project-1"),
            repositories: [{ path: apiFolder }],
          });
          const { taskFolder } = yield* taskFolders.create({
            plan: plan!,
            branch: "task-r6-added-repo",
            projectStart: { refName: "main", baseRefName: "main" },
            startFromOrigin: false,
            projectCommands: "permitted",
          });
          const projectWorktree = taskFolder.projectPath;
          const apiWorktree = taskFolder.repositories.find((r) => r.name === "api")!.worktreePath;
          taskFolderState.thread = {
            worktreePath: projectWorktree,
            branch: "task-r6-added-repo",
          };
          yield* fs.writeFileString(`${projectWorktree}/feature.txt`, "shipped\n");
          yield* command(projectWorktree, ["add", "feature.txt"]);
          yield* command(projectWorktree, ["commit", "-m", "feature commit"]);
          yield* command(projectWorktree, ["push", "-u", "origin", "task-r6-added-repo"]);
          yield* command(apiWorktree, ["push", "-u", "origin", "task-r6-added-repo"]);
          const projectHeadSha = (yield* command(projectWorktree, [
            "rev-parse",
            "HEAD",
          ])).stdout.trim();

          let addedWeb = false;
          let webWorktree: string | null = null;
          const webLeaseHeld = yield* Deferred.make<void>();
          const releaseWebLease = yield* Deferred.make<void>();
          let webLeaseFiber: Fiber.Fiber<void, never> | null = null;

          // After cleanup reads its initial task-folder snapshot (only api), add the web checkout
          // during the pre-lease eligibility lookup and hold its git checkout lease concurrently.
          setBranchPullRequestResolver((input) =>
            Effect.gen(function* () {
              if (!addedWeb && input.cwd === projectWorktree) {
                addedWeb = true;
                const updated = yield* taskFolders
                  .addRepository({
                    threadId: ThreadId.make("thread-1"),
                    repositoryPath: webFolder,
                  })
                  .pipe(Effect.orDie);
                webWorktree = updated.repositories.find((r) => r.name === "web")!.worktreePath;
                yield* command(webWorktree, ["push", "-u", "origin", "task-r6-added-repo"]).pipe(
                  Effect.orDie,
                );
                const leasedWebPath = webWorktree;
                webLeaseFiber = yield* withGitCheckoutLease(
                  leasedWebPath,
                  Deferred.succeed(webLeaseHeld, undefined).pipe(
                    Effect.andThen(Deferred.await(releaseWebLease)),
                  ),
                ).pipe(Effect.forkDetach({ startImmediately: true }));
                yield* Deferred.await(webLeaseHeld);
              }
              if (input.cwd === projectWorktree && input.branch === "task-r6-added-repo") {
                return {
                  number: 601,
                  title: "Merged task-r6-added-repo",
                  url: "https://github.com/example/project/pull/601",
                  baseRef: "main",
                  headRef: "task-r6-added-repo",
                  state: "merged" as const,
                  headSha: projectHeadSha,
                  repositoryKey: "example/project",
                  mergedAt: "2026-12-10T12:00:00.000Z",
                  updatedAt: "2026-12-10T12:00:00.000Z",
                };
              }
              return null;
            }),
          );
          setTaskFolders(taskFolders);
          setThreads([
            shell({
              branch: "task-r6-added-repo",
              worktreePath: projectWorktree,
              status: "completed",
              createdAt: at(-3 * DAY_MS),
              latestRunCompletedAt: at(-2 * DAY_MS),
              updatedAt: at(-2 * DAY_MS),
            }),
          ]);

          const report = yield* service.runNow.pipe(
            Effect.ensuring(
              Effect.suspend(() =>
                Deferred.succeed(releaseWebLease, undefined).pipe(
                  Effect.andThen(webLeaseFiber === null ? Effect.void : Fiber.join(webLeaseFiber)),
                  Effect.ignore,
                ),
              ),
            ),
          );

          expect(addedWeb).toBe(true);
          expect(webWorktree).not.toBeNull();
          expect(report.entries.some((e) => e.outcome === "removed")).toBe(false);
          expect(yield* fs.exists(webWorktree!)).toBe(true);
          expect(yield* fs.exists(apiWorktree)).toBe(true);
          expect(yield* fs.exists(projectWorktree)).toBe(true);
          expect(
            report.entries.some(
              (e) => e.outcome === "kept" && e.reason.toLowerCase().includes("lease"),
            ),
          ).toBe(true);
        }),
      ),
  );
});
