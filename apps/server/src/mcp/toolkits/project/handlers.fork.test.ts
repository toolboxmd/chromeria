import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  ProjectId,
  ThreadId,
  RunId,
  MessageId,
} from "@t3tools/contracts/baseSchemas";
import type { ExecutionPurposeScope } from "@t3tools/contracts/executionPurpose";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { Project as ProjectRecord } from "@t3tools/contracts/project";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { BareLaunchError } from "@t3tools/provider-core/server/bareLaunch";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as McpToolkitSupport from "../../../../testkit/McpToolkitSupport.ts";
import * as ServerConfig from "../../../config.ts";
import { CodexProviderCapabilities } from "../../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EventSink from "../../../orchestration-v2/EventSink.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadLaunch from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as Project from "../../../project/ProjectService.ts";
import * as DocumentText from "../../../provider/DocumentText.ts";
import * as ProviderRegistryMock from "../../../provider/testUtils/providerRegistryMock.ts";
import * as LaunchNotices from "../../LaunchNotices.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { idleThreadProjection, liveThreadShell } from "../../McpToolAccess.testkit.ts";
import * as ProjectHandlers from "./handlers.ts";
import { ProjectToolkit } from "./tools.ts";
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

const linkedLaunchHarness = (options: {
  readonly threadGroups?: boolean;
  readonly failLaunch?: boolean;
  readonly waitGate?: Deferred.Deferred<void>;
  readonly noticeDeleted?: Deferred.Deferred<void>;
}) =>
  Effect.gen(function* () {
    const hereEnv = EnvironmentId.make("env:here");
    const peerEnv = EnvironmentId.make("env:peer");
    const callerId = ThreadId.make("thread:linked-launch-caller");
    const remoteThreadId = ThreadId.make("thread:remote-launched");
    const remoteProjectId = ProjectId.make("project:remote");
    const remoteRunId = RunId.make("run:remote-launched");
    const forwardedCalls: Array<{
      readonly tool: string;
      readonly environmentId: EnvironmentId;
      readonly args: unknown;
    }> = [];
    let waitCalls = 0;

    const baseLayer = McpToolkitSupport.makeMcpTestBaseLayer({
      prefix: "t3-linked-launch-",
      name: "linked-launch-notices",
      environmentDescriptor: {
        environmentId: hereEnv,
        label: "Here",
        platform: { os: "linux", arch: "x64" },
        serverVersion: "0.0.0",
        capabilities: { repositoryIdentity: false },
      },
      settings: {
        threadGroupsEnabled: options.threadGroups ?? false,
      },
      adapterRegistry: ProviderAdapterRegistry.layerSingle(
        McpToolkitSupport.makeScriptedProviderAdapter({
          instanceId: ProviderInstanceId.make("codex"),
          driver: ProviderDriverKind.make("codex"),
          model: "gpt-5",
          cwd: process.cwd(),
          capabilities: CodexProviderCapabilities,
          turns: [],
        }),
      ),
    });

    const peerForwardingLayer = Layer.effect(
      PeerForwarding.PeerForwarding,
      Effect.map(PeerForwarding.PeerForwarding, (real) =>
        PeerForwarding.PeerForwarding.of({
          ...real,
          call: (_scope, tool, environmentId, args) =>
            Effect.gen(function* () {
              forwardedCalls.push({ tool: tool.name, environmentId, args });
              if (tool.name === "t3_thread_launch") {
                if (options.failLaunch) {
                  return yield* new OrchestratorMcpFailure({
                    code: "orchestration_error",
                    message: "Remote launch failed.",
                  });
                }
                return {
                  threadId: remoteThreadId,
                  projectId: remoteProjectId,
                  modelSelection: {
                    instanceId: ProviderInstanceId.make("codex"),
                    model: "gpt-5",
                  },
                  runId: remoteRunId,
                  status: "starting",
                } as never;
              }
              if (tool.name === "t3_thread_group") {
                return {
                  threadId: remoteThreadId,
                  group: (args as { readonly group?: unknown }).group ?? null,
                } as never;
              }
              return yield* Effect.die(`Unexpected forwarded tool: ${tool.name}`);
            }),
          waitForThread: (_scope, _environmentId, input) =>
            Effect.gen(function* () {
              waitCalls += 1;
              if (options.waitGate !== undefined) yield* Deferred.await(options.waitGate);
              return {
                threadId: input.threadId,
                runId: input.runId ?? remoteRunId,
                status: "completed" as const,
                timedOut: false,
              };
            }),
        }),
      ),
    ).pipe(Layer.provide(baseLayer));

    const launchNoticesSqlLayer =
      options.noticeDeleted === undefined
        ? Layer.empty
        : Layer.effect(
            SqlClient.SqlClient,
            Effect.map(
              SqlClient.SqlClient,
              (realSql) =>
                new Proxy(realSql, {
                  apply: (target, thisArg, args) => {
                    const query = Array.isArray(args[0]) ? args[0].join("") : "";
                    const result = Reflect.apply(target, thisArg, args);
                    return query.includes("DELETE FROM launch_notices")
                      ? result.pipe(
                          Effect.tap(() => Deferred.succeed(options.noticeDeleted!, undefined)),
                        )
                      : result;
                  },
                }),
            ),
          ).pipe(Layer.provide(baseLayer));

    const launchNoticesLayer = Layer.fresh(LaunchNotices.layer).pipe(
      Layer.provide(peerForwardingLayer),
      Layer.provide(launchNoticesSqlLayer),
      Layer.provide(baseLayer),
    );

    const dependencies = Layer.mergeAll(
      baseLayer,
      peerForwardingLayer,
      launchNoticesLayer,
      ProviderRegistryMock.layer(providers),
      DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer)),
      Layer.succeed(McpInvocationContext.McpInvocationContext, {
        environmentId: hereEnv,
        requestNamespace: "provider-session:linked-launch",
        thread: {
          threadId: callerId,
          providerSessionId: "provider-session:linked-launch",
          providerInstanceId: ProviderInstanceId.make("codex"),
        },
        client: undefined,
        issuedAt: 0,
        capabilities: new Set(["orchestration" as const]),
        ...(options.threadGroups ? { threadGroups: true } : {}),
      }),
    );

    const built = yield* Layer.build(
      McpToolAccess.HandlersLayer.layer(ProjectHandlers.layer).pipe(
        Layer.provideMerge(dependencies),
      ),
    );

    const threads = yield* ThreadManagement.ThreadManagementService.pipe(
      Effect.provideContext(built),
    );
    const callerProjectId = ProjectId.make("project:linked-launch-caller");
    const callerModelSelection = {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-5",
    };
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-linked-launch-caller"),
      threadId: callerId,
      projectId: callerProjectId,
      title: "Caller",
      modelSelection: callerModelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* threads.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("start-linked-launch-caller"),
      threadId: callerId,
      messageId: MessageId.make("message:linked-launch-caller"),
      text: "Launch a remote thread",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    const callerAfterStart = yield* threads.getThreadShell(callerId);
    const initialRunId = callerAfterStart?.activeRunId ?? null;

    const eventSink = yield* EventSink.EventSinkV2.pipe(Effect.provideContext(built));
    const toolkit = yield* ProjectToolkit.pipe(Effect.provideContext(built));
    const callLaunch = (params: Parameters<typeof toolkit.handle<"t3_thread_launch">>[1]) =>
      toolkit
        .handle("t3_thread_launch", params)
        .pipe(Stream.unwrap, Stream.runCollect, Effect.provideContext(built));

    const sql = yield* SqlClient.SqlClient.pipe(Effect.provideContext(built));

    return {
      peerEnv,
      callerId,
      initialRunId,
      remoteThreadId,
      remoteProjectId,
      remoteRunId,
      forwardedCalls,
      getWaitCalls: () => waitCalls,
      eventSink,
      threads,
      sql,
      callLaunch,
    };
  });

it.effect("linked t3_thread_launch with notifyOnCompletion wakes the launching thread once", () =>
  Effect.gen(function* () {
    const waitGate = yield* Deferred.make<void>();
    const harness = yield* linkedLaunchHarness({ waitGate });

    const launched = yield* harness.callLaunch({
      environmentId: harness.peerEnv,
      projectId: harness.remoteProjectId,
      title: "Remote work",
      message: "Run on peer",
      notifyOnCompletion: true,
    });
    expect(launched.at(-1)?.isFailure).toBe(false);

    const pending = yield* harness.sql<{ readonly notice_key: string }>`
      SELECT notice_key FROM launch_notices
    `;
    expect(pending).toHaveLength(1);

    yield* Deferred.succeed(waitGate, undefined);
    yield* harness.eventSink.stream({ afterSequence: 0 }).pipe(
      Stream.filter(
        ({ event }) =>
          event.type === "run.created" &&
          event.threadId === harness.callerId &&
          event.payload.id !== harness.initialRunId,
      ),
      Stream.runHead,
    );

    const { messages } = yield* harness.threads.getThreadRecords(harness.callerId, ["messages"]);
    const noticeMessages = messages.filter((message) => message.creationSource === "server");
    expect(noticeMessages.map(({ text }) => text)).toEqual([
      expect.stringContaining(
        `threadId ${harness.remoteThreadId} environmentId ${harness.peerEnv}`,
      ),
    ]);
    expect(noticeMessages[0]?.text).toContain("ended: completed");
  }),
);

it.effect("linked t3_thread_launch joins its launcher's group when Thread groups is on", () =>
  Effect.gen(function* () {
    const harness = yield* linkedLaunchHarness({ threadGroups: true });

    const launched = yield* harness.callLaunch({
      environmentId: harness.peerEnv,
      projectId: harness.remoteProjectId,
      title: "Grouped remote work",
      message: "Run on peer",
    });
    expect(launched.at(-1)?.isFailure).toBe(false);

    const caller = yield* harness.threads.getThreadShell(harness.callerId);
    expect(caller?.group).toBeDefined();

    const groupCalls = harness.forwardedCalls.filter((entry) => entry.tool === "t3_thread_group");
    expect(groupCalls).toEqual([
      {
        tool: "t3_thread_group",
        environmentId: harness.peerEnv,
        args: {
          threadId: harness.remoteThreadId,
          action: "group",
          group: caller?.group,
        },
      },
    ]);
  }),
);

it.effect(
  "linked t3_thread_launch with contextThreadId skips local grouping and still notifies the caller",
  () =>
    Effect.gen(function* () {
      const waitGate = yield* Deferred.make<void>();
      const harness = yield* linkedLaunchHarness({ threadGroups: true, waitGate });

      const launched = yield* harness.callLaunch({
        environmentId: harness.peerEnv,
        contextThreadId: ThreadId.make("thread:remote-context"),
        projectId: harness.remoteProjectId,
        title: "Remote context launch",
        message: "Run on peer as remote thread",
        notifyOnCompletion: true,
      });
      expect(launched.at(-1)?.isFailure).toBe(false);

      const caller = yield* harness.threads.getThreadShell(harness.callerId);
      expect(caller?.group).toBeUndefined();
      expect(harness.forwardedCalls.filter((entry) => entry.tool === "t3_thread_group")).toEqual(
        [],
      );

      const pending = yield* harness.sql<{ readonly notice_key: string }>`
        SELECT notice_key FROM launch_notices
      `;
      expect(pending).toHaveLength(1);

      yield* Deferred.succeed(waitGate, undefined);
      yield* harness.eventSink.stream({ afterSequence: 0 }).pipe(
        Stream.filter(
          ({ event }) =>
            event.type === "run.created" &&
            event.threadId === harness.callerId &&
            event.payload.id !== harness.initialRunId,
        ),
        Stream.runHead,
      );

      const { messages } = yield* harness.threads.getThreadRecords(harness.callerId, ["messages"]);
      const noticeMessages = messages.filter((message) => message.creationSource === "server");
      expect(noticeMessages.map(({ text }) => text)).toEqual([
        expect.stringContaining(
          `threadId ${harness.remoteThreadId} environmentId ${harness.peerEnv}`,
        ),
      ]);
      expect(noticeMessages[0]?.text).toContain("ended: completed");
    }),
);

it.effect(
  "retrying a linked t3_thread_launch with the same clientRequestId registers one notice and sends one message",
  () =>
    Effect.gen(function* () {
      const waitGate = yield* Deferred.make<void>();
      const noticeDeleted = yield* Deferred.make<void>();
      const harness = yield* linkedLaunchHarness({ threadGroups: true, waitGate, noticeDeleted });
      const params = {
        environmentId: harness.peerEnv,
        projectId: harness.remoteProjectId,
        title: "Idempotent remote launch",
        message: "Run once",
        notifyOnCompletion: true,
        clientRequestId: "linked-launch-retry-1",
      };

      const first = yield* harness.callLaunch(params);
      const second = yield* harness.callLaunch(params);
      expect(first.at(-1)?.isFailure).toBe(false);
      expect(second.at(-1)?.isFailure).toBe(false);

      const pending = yield* harness.sql<{ readonly notice_key: string }>`
        SELECT notice_key FROM launch_notices
      `;
      expect(pending).toHaveLength(1);
      expect(harness.getWaitCalls()).toBe(1);

      const groupCalls = harness.forwardedCalls.filter((entry) => entry.tool === "t3_thread_group");
      expect(groupCalls).toHaveLength(1);

      yield* Deferred.succeed(waitGate, undefined);
      yield* harness.eventSink.stream({ afterSequence: 0 }).pipe(
        Stream.filter(
          ({ event }) =>
            event.type === "run.created" &&
            event.threadId === harness.callerId &&
            event.payload.id !== harness.initialRunId,
        ),
        Stream.runHead,
      );

      // A late retry after delivery deletes the pending row neither re-registers nor re-notifies.
      yield* Deferred.await(noticeDeleted);
      const third = yield* harness.callLaunch(params);
      expect(third.at(-1)?.isFailure).toBe(false);

      const pendingAfter = yield* harness.sql<{ readonly notice_key: string }>`
        SELECT notice_key FROM launch_notices
      `;
      expect(pendingAfter).toHaveLength(0);
      expect(harness.getWaitCalls()).toBe(1);

      const { messages } = yield* harness.threads.getThreadRecords(harness.callerId, ["messages"]);
      const noticeMessages = messages.filter((message) => message.creationSource === "server");
      expect(noticeMessages).toHaveLength(1);
    }),
);

it.effect("a linked t3_thread_launch that fails on the peer registers no notice or group", () =>
  Effect.gen(function* () {
    const harness = yield* linkedLaunchHarness({ threadGroups: true, failLaunch: true });

    const launched = yield* harness.callLaunch({
      environmentId: harness.peerEnv,
      projectId: harness.remoteProjectId,
      title: "Failing remote launch",
      message: "Fail on peer",
      notifyOnCompletion: true,
    });
    expect(launched.at(-1)?.isFailure).toBe(true);

    const pending = yield* harness.sql<{ readonly notice_key: string }>`
      SELECT notice_key FROM launch_notices
    `;
    expect(pending).toHaveLength(0);
    expect(harness.getWaitCalls()).toBe(0);
    expect(harness.forwardedCalls.filter((entry) => entry.tool === "t3_thread_group")).toHaveLength(
      0,
    );
  }),
);
