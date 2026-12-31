import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  ProjectId,
  ThreadId,
  RunId,
  MessageId,
} from "@t3tools/contracts/baseSchemas";
import type { ExecutionPurposeScope } from "@t3tools/contracts/executionPurpose";
import type { Project as ProjectRecord } from "@t3tools/contracts/project";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { BareLaunchError } from "@t3tools/provider-core/server/bareLaunch";
import * as Effect from "effect/Effect";
import * as ServerConfig from "../../../config.ts";
import * as ThreadLaunch from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as Project from "../../../project/ProjectService.ts";
import { idleThreadProjection, liveThreadShell } from "../../McpToolAccess.testkit.ts";
import { clientLaunchHarness, providersForLaunch as providers } from "./handlers.testkit.ts";

it.effect.each(["full-access", "approval-required"] as const)(
  "bare launch reads under the %s caller grant even when the child is restricted in another project",
  (runtimeMode) =>
    Effect.gen(function* () {
      const caller = {
        ...liveThreadShell(ThreadId.make("bare-caller"), { runtimeMode }),
        worktreePath: "/caller",
      };

      const launched: ThreadLaunch.ThreadLaunchInput[] = [];
      const { projectId, call } = yield* clientLaunchHarness({
        runtimeModeCeiling: runtimeMode,
        launched,
        callerThread: caller,
      });
      yield* call("t3_thread_launch", {
        projectId,
        title: "Bare",
        bare: {},
        runtimeMode: "approval-required",
        message: "Only task text",
        modelSelection: caller.modelSelection,
      });
      expect(launched[0]?.runtimeMode).toBe("approval-required");
      expect(launched[0]?.bareReadGrant).toEqual(
        runtimeMode === "full-access" ? { type: "all" } : { type: "roots", roots: ["/caller"] },
      );
      expect(launched[0]?.initialMessage?.text).toBe("Only task text");
    }),
);

it.effect("attributes a launched thread's first message to the calling thread", () =>
  Effect.gen(function* () {
    const sourceThreadId = ThreadId.make("source-thread");
    const projectId = ProjectId.make("project");

    const callerThread = { ...liveThreadShell(sourceThreadId), projectId, owner: "Pauli" };
    const launched: ThreadLaunch.ThreadLaunchInput[] = [];
    const { call } = yield* clientLaunchHarness({
      projectId,
      runtimeModeCeiling: "full-access",
      callerThread,
      launched,
    });
    const result = yield* call("t3_thread_launch", {
      title: "Audit",
      message: "Review the change",
      prismRole: "promachos",
    });
    expect(result.at(-1)?.result).toMatchObject({
      projectId,
      modelSelection: callerThread.modelSelection,
    });
    expect(launched[0]?.initialMessage?.senderThreadId).toBe(sourceThreadId);
    expect(launched[0]?.owner).toBe("Pauli");
    expect(launched[0]?.prismRole).toBeUndefined();
    expect(launched[0]?.defaultKeepWarm).toBe(true);
  }),
);

it.effect(
  "an agent's launch takes a configured Fast tier only from its own inherited selection",
  () =>
    Effect.gen(function* () {
      const codex = ProviderInstanceId.make("codex");
      const backup = ProviderInstanceId.make("codex-backup");
      const fast = { instanceId: codex, model: "config-fast" };
      const launchAs = (
        callerSelection: ModelSelection,
        plannerModels?: ReadonlyArray<ModelSelection>,
        outOfUsage = false,
      ) =>
        Effect.gen(function* () {
          const launched: ThreadLaunch.ThreadLaunchInput[] = [];
          const { projectId, call } = yield* clientLaunchHarness({
            runtimeModeCeiling: "full-access",
            launched,
            callerThread: {
              ...liveThreadShell(ThreadId.make("tier-caller")),
              modelSelection: callerSelection,
            },
            ...(plannerModels === undefined ? {} : { plannerModels }),
            instanceFallbacks: { [codex]: [backup] },
            providers: [...providers, { ...providers[0]!, instanceId: backup }].map((provider) =>
              provider.instanceId === codex || provider.instanceId === backup
                ? {
                    ...provider,
                    ...(outOfUsage && provider.instanceId === codex
                      ? {
                          usageLimits: {
                            checkedAt: "2026-01-01T00:00:00.000Z",
                            windows: [
                              {
                                id: "weekly",
                                kind: "weekly" as const,
                                label: "Weekly",
                                usedPercent: 100,
                                resetsAt: "2099-01-01T00:00:00.000Z",
                              },
                            ],
                          },
                        }
                      : {}),
                    models: [
                      ...provider.models,
                      {
                        slug: "config-fast",
                        name: "config-fast",
                        isCustom: false,
                        capabilities: {
                          optionDescriptors: [
                            {
                              id: "serviceTier",
                              label: "Service Tier",
                              type: "select" as const,
                              options: [
                                { id: "default", label: "Standard" },
                                { id: "priority", label: "Fast", isDefault: true },
                              ],
                              currentValue: "priority",
                            },
                          ],
                        },
                      },
                    ],
                  }
                : provider,
            ),
          });
          yield* call("t3_thread_launch", { projectId, title: "Fix", message: "Fix the bug" });
          return launched.map((launch) => launch.modelSelection);
        });

      expect(yield* launchAs({ instanceId: codex, model: "gpt-5" }, [fast])).toEqual([
        { ...fast, options: [{ id: "serviceTier", value: "default" }] },
      ]);
      // The caller's own model is still Prism's pick when a Color names it.
      expect(yield* launchAs(fast, [fast])).toEqual([
        { ...fast, options: [{ id: "serviceTier", value: "default" }] },
      ]);
      expect(yield* launchAs(fast)).toEqual([fast]);
      // A backup instance is Prism's pick, but it keeps a tier the caller saved.
      expect(yield* launchAs(fast, undefined, true)).toEqual([
        { ...fast, instanceId: backup, options: [{ id: "serviceTier", value: "default" }] },
      ]);
      const saved = { ...fast, options: [{ id: "serviceTier", value: "priority" }] };
      expect(yield* launchAs(saved, undefined, true)).toEqual([{ ...saved, instanceId: backup }]);
    }),
);

it.effect("launches a scratch thread into the Scratch project", () =>
  Effect.gen(function* () {
    const sourceThreadId = ThreadId.make("source-thread");
    const scratchProjectId = ProjectId.make("project:scratch");

    const caller = liveThreadShell(sourceThreadId);
    const launched: ThreadLaunch.ThreadLaunchInput[] = [];
    const { call } = yield* clientLaunchHarness({
      projectId: scratchProjectId,
      runtimeModeCeiling: "full-access",
      callerThread: caller,
      launched,
      folders: { ensureScratchProject: Effect.succeed({ projectId: scratchProjectId }) },
    });

    const result = yield* call("t3_thread_launch", {
      title: "Notes",
      scratch: true,
      message: "Draft a list",
    });
    expect(result.at(-1)?.result).toMatchObject({ projectId: scratchProjectId });
    expect(launched.map((input) => [input.projectId, input.workspaceStrategy])).toEqual([
      [scratchProjectId, { type: "root" }],
    ]);

    const rejected = yield* call("t3_thread_launch", {
      title: "Notes",
      scratch: true,
      projectId: caller.projectId,
    });
    expect(rejected.at(-1)?.result).toMatchObject({ code: "invalid_request" });
    expect(launched).toHaveLength(1);
  }),
);

it.effect("starts a project from just a title when workspaceRoot is omitted", () =>
  Effect.gen(function* () {
    const sourceThreadId = ThreadId.make("source-thread");
    const createdProjectId = ProjectId.make("project:named");
    const providerInstanceId = ProviderInstanceId.make("codex");

    const named: string[] = [];
    const registered: string[] = [];
    const { call } = yield* clientLaunchHarness({
      projectId: createdProjectId,
      workspaceRoot: "/projects/pinball-stats",
      runtimeModeCeiling: "full-access",
      callerThread: liveThreadShell(sourceThreadId),
      launched: [],
      folders: {
        createNamedProject: ({ name }) =>
          Effect.sync(() => {
            named.push(name);
            return {
              projectId: createdProjectId,
              workspaceRoot: "/projects/pinball-stats",
              commitError: "Git has no name or email on this machine.",
            };
          }),
      },
      projects: {
        create: (input) =>
          Effect.sync(() => {
            registered.push(input.workspaceRoot);
            return { ...record(input.projectId, input.workspaceRoot), title: input.title };
          }),
      },
    });
    const result = yield* call("t3_project_create", { title: "Pinball Stats" });
    expect(result.at(-1)?.result).toMatchObject({
      id: createdProjectId,
      workspaceRoot: "/projects/pinball-stats",
      commitError: "Git has no name or email on this machine.",
    });
    expect(named).toEqual(["Pinball Stats"]);

    yield* call("t3_project_create", { title: "Existing", workspaceRoot: "/work/existing" });
    expect(registered).toEqual(["/work/existing"]);

    for (const extra of [
      // An empty list is accepted; a non-empty one would be dropped.
      { trackedFolders: [{ path: "/repos/api", name: "api" }] },
      { defaultModelSelection: { instanceId: providerInstanceId, model: "gpt-5" } },
    ]) {
      const rejected = yield* call("t3_project_create", { title: "Configured", ...extra });
      expect(rejected.at(-1)?.result).toMatchObject({ code: "invalid_request" });
    }
    expect(named).toEqual(["Pinball Stats"]);
  }),
);

it.effect("an outside full-access client forwards bare and private HTTP MCP configuration", () =>
  Effect.gen(function* () {
    const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];
    const { projectId, call } = yield* clientLaunchHarness({
      runtimeModeCeiling: "full-access",
      launched,
    });
    const tools = {
      allow: ["mcp:outreach:read_venue", "mcp:outreach:submit_result"],
      mcpServers: {
        outreach: {
          type: "http" as const,
          url: "http://localhost/mcp",
          headers: { Authorization: "test-only-generation-token" },
        },
      },
    };
    yield* call("t3_thread_launch", { title: "Restricted venue", projectId, bare: {}, tools });
    expect(launched[0]?.bare).toEqual({});
    expect(launched[0]?.tools).toEqual(tools);
    expect(launched[0]?.initialMessage?.text).toBeUndefined();

    expect(launched[0]?.runtimeMode).toBe("full-access");
  }),
);

const record = (projectId: ProjectId, workspaceRoot: string): ProjectRecord => ({
  id: projectId,
  title: projectId,
  workspaceRoot,
  repositoryIdentity: null,
  faviconPath: null,
  defaultModelSelection: null,
  defaultThreadEnvMode: null,
  autoPull: false,
  projectIcon: null,
  scripts: [],
  createdAt: "2026-01-01T00:00:00.000Z",
  updatedAt: "2026-01-01T00:00:00.000Z",
  deletedAt: null,
});

it.effect(
  "an agent never deletes the No project, even when the scratch probe failed, and names itself to the cascade",
  () =>
    Effect.gen(function* () {
      const callerId = ThreadId.make("thread:caller");
      const scratchId = ProjectId.make("project:scratch");
      const unprobedScratchId = ProjectId.make("project:unprobed-scratch");
      const ownId = ProjectId.make("project:own");
      const sharedId = ProjectId.make("project:shared");
      const roots: Record<string, string> = {
        [ownId]: "/projects/own",
        [sharedId]: "/projects/shared",
      };
      const requests: Array<Project.ProjectDeleteInput> = [];
      const discarded: Array<ProjectId> = [];

      const { call, built } = yield* clientLaunchHarness({
        runtimeModeCeiling: "full-access",
        launched: [],
        callerThread: liveThreadShell(callerId),
        isScratchProject: (id) => id === scratchId,
        projects: {
          getById: (projectId) => Effect.succeedSome(record(projectId, roots[projectId] ?? "")),
          delete: (input) =>
            Effect.suspend(() => {
              requests.push(input);
              return input.projectId === sharedId
                ? Effect.fail(
                    new Project.ProjectHasOtherThreadsError({
                      projectId: sharedId,
                      threadCount: 1,
                    }),
                  )
                : Effect.succeed({
                    ...record(input.projectId, roots[input.projectId] ?? ""),
                    deletedAt: "2026-01-01T00:00:00.000Z",
                  });
            }),
        },
        discard: (projectId) => Effect.sync(() => void discarded.push(projectId)),
      });
      const { baseDir } = yield* ServerConfig.ServerConfig.pipe(Effect.provideContext(built));
      // The probe reports no scratch folder, but this project still lives there.
      roots[unprobedScratchId] = `${baseDir}/scratch`;
      const remove = (projectId: ProjectId) =>
        call("t3_project_delete", { projectId, force: true });
      for (const projectId of [scratchId, unprobedScratchId]) {
        expect((yield* remove(projectId)).at(-1)?.result).toMatchObject({
          code: "invalid_request",
          message: expect.stringContaining("shared No project"),
        });
      }
      expect((yield* remove(sharedId)).at(-1)?.result).toMatchObject({
        code: "invalid_request",
        message: expect.stringContaining("t3_thread_organize"),
      });
      expect((yield* remove(ownId)).at(-1)?.result).toMatchObject({ id: ownId });
      expect(requests.map((request) => [request.projectId, request.requester])).toEqual([
        [sharedId, { kind: "agent", threadId: callerId }],
        [ownId, { kind: "agent", threadId: callerId }],
      ]);
      expect(discarded).toEqual([ownId]);
    }),
);

const codex = ProviderInstanceId.make("codex");
const claude = ProviderInstanceId.make("claude");
const plannerModels = [
  { instanceId: codex, model: "gpt-5" },
  { instanceId: claude, model: "claude-opus", effort: "high" },
];

it.effect(
  "launch falls through an advertised provider without an adapter, but explicit selection refuses",
  () =>
    Effect.gen(function* () {
      const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];
      const validated: string[] = [];
      const { projectId, call } = yield* clientLaunchHarness({
        runtimeModeCeiling: "auto-accept-edits",
        launched,
        plannerModels,
        listAdapters: () =>
          Effect.sync(() => {
            validated.push("lookup");
            return [claude];
          }),
      });
      const result = yield* call("t3_thread_launch", {
        title: "Fix",
        projectId,
        message: "Fix the bug",
      });
      expect(result.at(-1)?.result).toMatchObject({
        projectId,
        modelSelection: {
          instanceId: claude,
          model: "claude-opus",
          options: [{ id: "effort", value: "high" }],
        },
      });
      expect(launched).toHaveLength(1);
      expect(launched[0]?.runtimeMode).toBe("auto-accept-edits");
      expect(validated.length).toBeGreaterThan(0);
      const refused = yield* call("t3_thread_launch", {
        title: "Explicit",
        projectId,
        modelSelection: { instanceId: codex, model: "gpt-5" },
      });
      expect(refused.at(-1)?.result).toMatchObject({ code: "provider_unavailable" });
      expect(launched).toHaveLength(1);
    }),
);

it.effect.each(["unavailable", "missing-model", "recovered"] as const)(
  "launch rechecks a registered stale provider before selection: %s",
  (outcome) =>
    Effect.gen(function* () {
      const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];
      const stale = providers.map((provider) =>
        provider.instanceId === codex
          ? { ...provider, availability: "unavailable" as const, models: [] }
          : provider,
      );
      const refreshed = providers.map((provider) =>
        provider.instanceId === codex
          ? outcome === "unavailable"
            ? stale[0]!
            : outcome === "missing-model"
              ? { ...provider, models: [{ ...provider.models[0]!, slug: "different-model" }] }
              : provider
          : provider,
      );
      const probes: string[] = [];
      const { projectId, call } = yield* clientLaunchHarness({
        runtimeModeCeiling: "auto-accept-edits",
        launched,
        plannerModels,
        providers: stale,
        // A workspace scan after the probe sees the refreshed catalog.
        workspaceProviders: refreshed,
        refreshInstance: (instanceId) =>
          Effect.sync(() => {
            probes.push(instanceId);
            return refreshed;
          }),
      });
      const result = yield* call("t3_thread_launch", {
        title: "Fix",
        projectId,
        message: "Fix the bug",
      });
      expect(probes).toEqual([codex]);
      expect(result.at(-1)?.result).toMatchObject({
        modelSelection:
          outcome === "recovered"
            ? { instanceId: codex, model: "gpt-5" }
            : {
                instanceId: claude,
                model: "claude-opus",
                options: [{ id: "effort", value: "high" }],
              },
      });
      expect(launched).toHaveLength(1);
      expect(launched[0]?.runtimeMode).toBe("auto-accept-edits");
      if (outcome !== "recovered") {
        const refused = yield* call("t3_thread_launch", {
          title: "Explicit",
          projectId,
          modelSelection: { instanceId: codex, model: "gpt-5" },
        });
        expect(refused.at(-1)?.result).toMatchObject({
          code: outcome === "unavailable" ? "provider_unavailable" : "model_unavailable",
        });
        expect(launched).toHaveLength(1);
        expect(probes).toEqual([codex, codex]);
      }
    }),
);

it.effect(
  "reports a rejected bare addition with its reason instead of a generic orchestration error",
  () =>
    Effect.gen(function* () {
      const { projectId, call } = yield* clientLaunchHarness({
        runtimeModeCeiling: "full-access",
        launched: [],

        launch: (input) =>
          Effect.fail(
            new ThreadLaunch.ThreadLaunchError({
              operation: "provision-worktree",
              commandId: input.commandId,
              projectId: input.projectId,
              cause: new BareLaunchError({ reason: "Bare addition MCP other is not supported." }),
            }),
          ),
      });
      const result = yield* call("t3_thread_launch", {
        title: "Invalid bare",
        projectId,
        bare: { additions: [{ type: "mcp", server: "other" }] },
      });
      expect(result[0]?.encodedResult).toMatchObject({
        code: "invalid_request",
        message: "Bare addition MCP other is not supported.",
      });
    }),
);

it.effect("t3_thread_launch refuses a worker run without an Issue or PR reference", () =>
  Effect.gen(function* () {
    const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];
    const { projectId, call } = yield* clientLaunchHarness({
      runtimeModeCeiling: "full-access",
      launched,
    });
    const refused = yield* call("t3_thread_launch", {
      title: "Worker without issue",
      projectId,
      prismRole: "worker",
      message: "Implement the fix.",
    });
    expect(refused[0]?.encodedResult).toMatchObject({
      code: "invalid_request",
      message: expect.stringContaining("purposeIntent"),
    });
    expect(launched).toHaveLength(0);

    // Non-linked callers cannot bypass the worker-reference check by supplying delegatedFrom.
    const forgedDelegatedFrom = yield* call("t3_thread_launch", {
      title: "Worker with forged delegatedFrom",
      projectId,
      prismRole: "worker",
      message: "Implement the fix.",
      delegatedFrom: {
        environmentId: EnvironmentId.make("env:forged"),
        threadId: ThreadId.make("thread:forged"),
        title: "Forged",
      },
    });
    expect(forgedDelegatedFrom[0]?.encodedResult).toMatchObject({
      code: "invalid_request",
      message: expect.stringContaining("purposeIntent"),
    });
    expect(launched).toHaveLength(0);

    const accepted = yield* call("t3_thread_launch", {
      title: "Worker with issue",
      projectId,
      prismRole: "worker",
      message: "Implement the fix.",
      purposeIntent: {
        version: 1,
        intent: {
          type: "reference",
          reference: {
            host: "github.com",
            repository: "example/repo",
            kind: "issue",
            number: 1200,
          },
        },
      },
    });
    expect(accepted.at(-1)?.isFailure).toBe(false);
    expect(launched).toHaveLength(1);
  }),
);

it.effect(
  "t3_thread_launch auto-inherits a scoped caller run for worker, refuses unadmitted partial retries when unscoped, and rejects spoofed delegatedFrom",
  () =>
    Effect.gen(function* () {
      const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];
      const callerId = ThreadId.make("thread:scoped-caller");

      const callerRunId = RunId.make("run:scoped-caller");
      let callerScope: ExecutionPurposeScope = {
        type: "single",
        reference: {
          host: "github.com",
          repository: "example/repo",
          kind: "issue",
          number: 1200,
        },
      };

      const callerThread = {
        ...liveThreadShell(callerId, { activeRunId: callerRunId }),
        latestRunId: callerRunId,
      };
      const { projectId, call } = yield* clientLaunchHarness({
        projectId: callerThread.projectId,
        runtimeModeCeiling: "full-access",
        launched,
        callerThread,
        threads: {
          getThreadShell: (id) =>
            Effect.succeed(
              id === callerId ? callerThread : liveThreadShell(id, { activeRunId: null }),
            ),
          getThreadRecords: (id) =>
            Effect.succeed({
              ...idleThreadProjection(id === callerId ? callerThread : liveThreadShell(id)),
              runs:
                id === callerId
                  ? [
                      {
                        id: callerRunId,
                        threadId: callerId,
                        ordinal: 1,
                        providerInstanceId: callerThread.providerInstanceId,
                        modelSelection: callerThread.modelSelection,
                        providerThreadId: null,
                        userMessageId: MessageId.make("msg:caller"),
                        rootNodeId: null,
                        activeAttemptId: null,
                        status: "running" as const,
                        requestedAt: callerThread.createdAt,
                        startedAt: null,
                        completedAt: null,
                        checkpointId: null,
                        contextHandoffId: null,
                        purpose: {
                          version: 1 as const,
                          scope: callerScope,
                          provenance: { type: "declared" as const },
                        },
                      },
                    ]
                  : [],
            }),
          hasReceipt: () => Effect.succeed(false),
        },
      });
      const inherited = yield* call("t3_thread_launch", {
        title: "Scoped worker omitting purposeIntent",
        projectId,
        prismRole: "worker",
        message: "Implement the fix.",
      });
      expect(inherited.at(-1)?.isFailure).toBe(false);
      expect(launched).toHaveLength(1);
      expect(launched[0]?.purposeIntent).toEqual({ version: 1, intent: { type: "inherit" } });

      // Partial launch retry (existing shell without an admitted initial run) from an unscoped run is refused.
      callerScope = { type: "unscoped", reason: "deliberate" };
      const refusedPartialRetry = yield* call("t3_thread_launch", {
        title: "Partial retry from unscoped run",
        projectId,
        prismRole: "worker",
        message: "Implement the fix.",
        purposeIntent: { version: 1, intent: { type: "inherit" } },
        clientRequestId: "partial-launch-retry",
      });
      expect(refusedPartialRetry[0]?.encodedResult).toMatchObject({
        code: "invalid_request",
        message: expect.stringContaining("purposeIntent"),
      });
      expect(launched).toHaveLength(1);

      // A local thread caller (not an authenticated linked peer) cannot spoof delegatedFrom.purposeLaunch.
      const refusedSpoofedLaunch = yield* call("t3_thread_launch", {
        title: "Spoofed delegatedFrom from local thread",
        projectId,
        prismRole: "worker",
        message: "Implement the fix.",
        delegatedFrom: {
          environmentId: EnvironmentId.make("env:other"),
          threadId: ThreadId.make("thread:other"),
          title: "Spoofed",
          purposeLaunch: {
            environmentId: EnvironmentId.make("env:other"),
            threadId: ThreadId.make("thread:other"),
            runId: RunId.make("run:other"),
            launchId: "launch:other",
            purpose: {
              version: 1,
              scope: {
                type: "single",
                reference: {
                  host: "github.com",
                  repository: "example/repo",
                  kind: "issue",
                  number: 1200,
                },
              },
              provenance: { type: "declared" },
            },
          },
        },
      });
      expect(refusedSpoofedLaunch[0]?.encodedResult).toMatchObject({
        code: "invalid_request",
        message: expect.stringContaining("purposeIntent"),
      });
      expect(launched).toHaveLength(1);
    }),
);
