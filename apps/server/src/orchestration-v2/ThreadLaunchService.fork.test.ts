import * as DocumentText from "../provider/DocumentText.ts";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as RequestReceipts from "../mcp/McpRequestReceipts.ts";
import { ThreadMcpToolkit } from "../mcp/toolkits/threadMcp/tools.ts";
import * as ThreadMcpHandlers from "../mcp/toolkits/threadMcp/handlers.ts";
import * as ThreadMcpConfig from "./ThreadMcpConfig.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as BareLaunch from "./BareLaunch.ts";
import { registerPromachosLaunchTests } from "../promachos/PromachosLaunch.tests.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import * as ProjectCloneTracker from "../project/ProjectCloneTracker.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as ServerConfig from "../config.ts";
import { createPendingAttachmentId, resolveAttachmentPath } from "../attachmentStore.ts";
import * as ThreadMessageIntake from "./ThreadMessageIntake.ts";
import { assert, expect, it, vi } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ChatAttachmentId, type ChatAttachment } from "@t3tools/contracts/chatAttachment";
import { ComposerContextId } from "@t3tools/contracts/composerContext";
import { LEGACY_EXECUTION_PURPOSE } from "@t3tools/contracts/executionPurpose";
import { GitCommandError } from "@t3tools/contracts/git";
import { OrchestrationV2ThreadProjectionJson } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ScheduledTaskError } from "@t3tools/contracts/scheduledTask";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";

import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as OrchestratorMcp from "../mcp/OrchestratorMcpService.ts";
import * as Invocation from "../mcp/McpInvocationContext.ts";
import { assertSameLink, assertNotLinked } from "../mcp/linkOrigin.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import { OrchestratorToolkit } from "../mcp/toolkits/orchestrator/tools.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";
import {
  approveLayoutCommands,
  layerTaskFoldersWithGit,
  type TaskFoldersTestState,
} from "../workspace/TaskFolders.testkit.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import * as LaunchNotices from "../mcp/LaunchNotices.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as ThreadTitleRegeneration from "./ThreadTitleRegenerationService.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

const projectId = ProjectId.make("project:launch-test");
const otherProjectId = ProjectId.make("project:launch-other");
const isTaskError = Schema.is(ScheduledTaskError);
const encodeThreadProjection = Schema.encodeEffect(OrchestrationV2ThreadProjectionJson);
const dispatchIntakeCommand = (
  command: Parameters<typeof ThreadMessageIntake.dispatchCommand>[0],
) => ThreadMessageIntake.dispatchCommand(command, { managesProviders: true });
const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.1-codex",
} as const;
const project = {
  id: projectId,
  title: "Project",
  workspaceRoot: "/repo",
  repositoryIdentity: null,
  faviconPath: null,
  defaultModelSelection: modelSelection,
  defaultThreadEnvMode: null,
  scripts: [],
  trackedFolders: [],
  pinnedAt: null,
  archivedAt: null,
  createdAt: "2026-06-20T00:00:00.000Z",
  updatedAt: "2026-06-20T00:00:00.000Z",
  deletedAt: null,
} as const;

const otherProject = {
  ...project,
  id: otherProjectId,
  title: "Other",
  workspaceRoot: "/other-repo",
} as const;

const adapter = {
  instanceId: modelSelection.instanceId,
  driver: ProviderDriverKind.make("codex"),
  bareSupport: Effect.succeed({ supported: true }),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("provider execution is disabled in launch tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

const claudeModelSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-opus-5-5",
} as const;
const claudeAdapter = {
  instanceId: claudeModelSelection.instanceId,
  driver: ProviderDriverKind.make("claudeAgent"),
  getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("provider execution is disabled in launch tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

interface HarnessOptions {
  readonly databaseLayer?: NonNullable<
    Parameters<typeof ProviderReplayHarness.layerWithRegistry>[2]
  >["databaseLayer"];
  readonly closeTerminal?: TerminalManager.TerminalManager["Service"]["close"];
  readonly adapters?: ReadonlyArray<ProviderAdapter.ProviderAdapter["Service"]>;
  readonly bare?: boolean;
  readonly otherWorkspaceRoot?: string;
  readonly managedFolders?: Layer.Layer<ManagedProjectFolders.ManagedProjectFolders>;
  /** Defaults to a project that tracks no repository, so worktrees are single checkouts. */
  readonly taskFolders?: Layer.Layer<TaskFolders.TaskFolders>;
  readonly createWorktree?: GitWorkflow.GitWorkflowService["Service"]["createWorktree"];
  readonly fetchWorktreeBaseCommit?: GitWorkflow.GitWorkflowService["Service"]["fetchWorktreeBaseCommit"];
  readonly remoteExists?: GitWorkflow.GitWorkflowService["Service"]["remoteExists"];
  readonly hasCommit?: GitWorkflow.GitWorkflowService["Service"]["hasCommit"];
  readonly renameBranch?: GitWorkflow.GitWorkflowService["Service"]["renameBranch"];
  readonly runSetup?: ProjectSetupScriptRunner.ProjectSetupScriptRunner["Service"]["runForThread"];
  readonly generateTitle?: TextGeneration.TextGeneration["Service"]["generateThreadTitle"];
  readonly generateBranchName?: TextGeneration.TextGeneration["Service"]["generateBranchName"];
  readonly serverSettings?: Parameters<typeof ServerSettings.layerTest>[0];
  readonly getLaunchSettings?: ServerSettings.ServerSettingsService["Service"]["getSettings"];
  readonly providers?: ReadonlyArray<ServerProvider>;
  readonly git?: Partial<GitWorkflow.GitWorkflowService["Service"]>;
  readonly dispatch?: (
    command: Parameters<ThreadManagement.ThreadManagementService["Service"]["dispatch"]>[0],
    dispatch: ThreadManagement.ThreadManagementService["Service"]["dispatch"],
  ) => ReturnType<ThreadManagement.ThreadManagementService["Service"]["dispatch"]>;
  readonly isGitRepository?: CheckpointStore.CheckpointStore["Service"]["isGitRepository"];
  readonly gitVcs?: Partial<GitVcsDriver.GitVcsDriver["Service"]>;
}

function makeHarness(options: HarnessOptions = {}) {
  const layerDatabase = options.databaseLayer ?? SqlitePersistence.layerMemory;
  const layerRegistry = ProviderAdapterRegistry.layerFromAdapters(options.adapters ?? [adapter]);
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    { name: "thread-launch" },
    layerRegistry,
    {
      databaseLayer: layerDatabase,
      runEffectWorker: false,
      threadGroupsEnabled: options.serverSettings?.threadGroupsEnabled === true,
    },
  );
  const layerServerSettings = ServerSettings.layerTest(options.serverSettings);
  const layerReceipts = CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase));
  const layerThreadManagement = Layer.fresh(ThreadManagement.layer).pipe(
    Layer.provide(layerOrchestrator),
    Layer.provide(layerServerSettings),
    Layer.provide(layerReceipts),
  );
  const layerOutbox = EffectOutbox.layer.pipe(Layer.provide(layerDatabase));
  const createWorktree = vi.fn(
    options.createWorktree ??
      ((input, options) =>
        (options?.progress?.onWorktreeClaimed?.("/repo-worktrees/feature") ?? Effect.void).pipe(
          Effect.as({
            worktree: {
              path: "/repo-worktrees/feature",
              refName: input.newRefName,
              headSha: "abc",
            },
          } as never),
        )),
  );
  const renameBranch = vi.fn(
    options.renameBranch ?? ((input) => Effect.succeed({ branch: input.newBranch })),
  );
  const removeWorktree = vi.fn(
    (_input: Parameters<GitWorkflow.GitWorkflowService["Service"]["removeWorktree"]>[0]) =>
      Effect.void,
  );
  const deleteLocalBranch = vi.fn(
    (_input: Parameters<GitWorkflow.GitWorkflowService["Service"]["deleteLocalBranch"]>[0]) =>
      Effect.void,
  );
  const runSetup = vi.fn(
    options.runSetup ?? (() => Effect.succeed({ status: "no-script" as const })),
  );
  const closeTerminal = vi.fn(options.closeTerminal ?? (() => Effect.void));
  const generateBranchName = vi.fn(
    options.generateBranchName ?? (() => Effect.succeed({ branch: "generated-branch" })),
  );
  const generateThreadTitle = vi.fn(
    options.generateTitle ?? (() => Effect.succeed({ title: "Generated title" })),
  );
  const layerExternalServices = Layer.mergeAll(
    WorktreeSetupTracker.layer,
    Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({ get: () => Effect.succeed(null) }),
    Layer.mock(TerminalManager.TerminalManager)({ close: closeTerminal }),
    Layer.mock(CheckpointStore.CheckpointStore)({
      isGitRepository: options.isGitRepository ?? (() => Effect.succeed(true)),
    }),
    Layer.succeed(ProjectService.ProjectService, {
      create: () => Effect.die("unused"),
      bootstrap: () => Effect.die("unused"),
      update: () => Effect.die("unused"),
      finishClone: () => Effect.die("unused"),
      delete: () => Effect.die("unused"),
      restore: () => Effect.die("unused"),
      listPage: () => Effect.die("unused"),
      getById: (id) =>
        Effect.succeed(
          id === projectId
            ? Option.some(project)
            : id === otherProjectId
              ? Option.some({
                  ...otherProject,
                  workspaceRoot: options.otherWorkspaceRoot ?? otherProject.workspaceRoot,
                })
              : Option.none(),
        ),
      getByWorkspaceRoot: () => Effect.succeedSome(project),
      workspaceScanDirectory: () => Effect.die("unused"),
      snapshot: Effect.die("unused"),
      getShell: () => Effect.die("unused"),
      listShells: () => Effect.die("unused"),
      topologyRevision: Effect.succeed(0),
    }),
    Layer.mock(GitWorkflow.GitWorkflowService)({
      repositoryRoot: () => Effect.succeed(project.workspaceRoot),
      createWorktree,
      renameBranch,
      prepareWorktreeCheckout: () => Effect.succeed(Effect.succeed(null)),
      fetchWorktreeBaseCommit:
        options.fetchWorktreeBaseCommit ??
        (() => Effect.succeed({ commitSha: "remote-main-sha", remoteRefName: "origin/main" })),
      hasCommit: options.hasCommit ?? (() => Effect.succeed(false)),
      currentBranch: () => Effect.succeed(null),
      resolveWorktreeBaseRemote: () => Effect.succeed({ remoteName: "origin", branchName: "main" }),
      resolvePrimaryRemoteName: () => Effect.succeed("origin"),
      resolveDefaultBranchName: () => Effect.succeed("main"),
      remoteExists: options.remoteExists ?? (() => Effect.succeed(true)),
      remoteBranchExists: () => Effect.succeed(true),
      listLocalBranchNames: () => Effect.succeed([]),
      findBlockingBranch: () => Effect.undefined,
      removeWorktree,
      deleteLocalBranch,
      ...options.git,
    }),
    Layer.succeed(ProjectSetupScriptRunner.ProjectSetupScriptRunner, {
      runForThread: runSetup,
    }),
    Layer.mock(TextGeneration.TextGeneration)({
      generateThreadTitle,
      generateBranchName,
    }),
    layerServerSettings,
    ProviderRegistryMock.layer(options.providers),
    options.taskFolders ??
      Layer.mock(TaskFolders.TaskFolders)({ plan: () => Effect.succeed(null) }),
    options.managedFolders ??
      Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
        namedProjectsRoot: "/projects",
        isScratchProject: () => Effect.succeed(false),
        folderForThread: () => Effect.succeedNone,
      }),
  );
  const interceptDispatch = options.dispatch;
  const layerLaunchThreads =
    interceptDispatch === undefined
      ? layerThreadManagement
      : Layer.effect(
          ThreadManagement.ThreadManagementService,
          Effect.gen(function* () {
            const threads = yield* ThreadManagement.ThreadManagementService;
            return ThreadManagement.ThreadManagementService.of({
              ...threads,
              dispatch: (command) => interceptDispatch(command, threads.dispatch),
            });
          }),
        ).pipe(Layer.provide(layerThreadManagement));
  const bareLayer = options.bare
    ? Layer.fresh(BareLaunch.layer).pipe(
        Layer.provide(Layer.mergeAll(layerRegistry, layerExternalServices)),
        Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
      )
    : Layer.mock(BareLaunch.BareLaunch)({});
  const layerLaunch = ThreadLaunch.layer.pipe(
    Layer.provide(bareLayer),
    Layer.provide(layerRegistry),
    Layer.provide(
      ThreadMcpConfig.layer.pipe(
        Layer.provide(ServerSecretStore.layer),
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-tool-policy-" })),
        Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
    Layer.provide(
      Layer.mergeAll(
        layerOrchestrator,
        layerExternalServices,
        layerLaunchThreads,
        layerReceipts,
        ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer), Layer.provide(layerDatabase)),
        NodeServices.layer,
        IdAllocator.layer,
        options.getLaunchSettings === undefined
          ? Layer.empty
          : Layer.mock(ServerSettings.ServerSettingsService)({
              getSettings: options.getLaunchSettings,
            }),
      ),
    ),
  );
  const layerProjectedProjects = Layer.mock(ProjectStore.ProjectStoreV2)({
    get: (requestedProjectId) =>
      Effect.succeed(
        requestedProjectId === projectId
          ? Option.some({
              projectId,
              title: project.title,
              workspaceRoot: project.workspaceRoot,
              defaultModelSelection: project.defaultModelSelection,
              defaultThreadEnvMode: null,
              hasCustomTitle: false,
              autoPull: false,
              faviconPath: null,
              projectIcon: null,
              scripts: project.scripts,
              trackedFolders: [],
              pinnedAt: null,
              archivedAt: null,
              createdAt: project.createdAt,
              updatedAt: project.updatedAt,
              deletedAt: project.deletedAt,
            })
          : Option.none(),
      ),
  });
  const layerTitleRegeneration = Layer.fresh(ThreadTitleRegeneration.layer).pipe(
    Layer.provide(
      Layer.mergeAll(
        layerThreadManagement,
        layerProjectedProjects,
        layerExternalServices,
        Layer.merge(NodeServices.layer, NodeCrypto.layer),
      ),
    ),
  );
  return {
    bareLayer,
    layer: Layer.mergeAll(
      layerRegistry,
      layerLaunch,
      layerRegistry,
      layerThreadManagement,
      layerTitleRegeneration,
      layerOutbox,
      layerDatabase,
      layerExternalServices,
      Layer.mock(GitVcsDriver.GitVcsDriver)(options.gitVcs ?? {}),
      ProjectStore.layer.pipe(Layer.provide(layerDatabase)),
    ).pipe(Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
    createWorktree,
    removeWorktree,
    deleteLocalBranch,
    renameBranch,
    generateBranchName,
    generateThreadTitle,
    runSetup,
    closeTerminal,
  };
}

function launchInput(input: {
  readonly command: string;
  readonly thread: string;
  readonly message?: string;
  readonly workspace?: ThreadLaunch.ThreadLaunchWorkspaceStrategy;
}) {
  return {
    commandId: CommandId.make(input.command),
    threadId: ThreadId.make(input.thread),
    projectId,
    title: "New thread",
    modelSelection,
    runtimeMode: "full-access" as const,
    interactionMode: "default" as const,
    workspaceStrategy: input.workspace ?? { type: "root" as const },
    ...(input.message === undefined
      ? {}
      : {
          initialMessage: {
            messageId: MessageId.make(`${input.message}:id`),
            text: input.message,
            attachments: [],
          },
        }),
    createdBy: "user" as const,
    creationSource: "web" as const,
  };
}

it.effect.each(
  (["new", "existing"] as const).flatMap((target) =>
    (["user", "agent"] as const).map((createdBy) => ({ target, createdBy })),
  ),
)(
  "attributes $createdBy-configured automations in $target threads without changing their prompt",
  ({ target, createdBy }) => {
    const harness = makeHarness();
    const layerScheduledTasks = ScheduledTasks.layer.pipe(
      Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
      Layer.provide(
        Layer.mergeAll(
          harness.layer,
          NodeCrypto.layer,
          Scheduler.layer,
          Layer.mock(SecretRequests.SecretRequests)({}),
          ManagedPolicy.layerTest(),
          Layer.mock(RemoteDelegation.RemoteDelegation)({}),
          Layer.mock(LaunchNotices.LaunchNotices)({}),
        ),
      ),
    );
    return Effect.gen(function* () {
      const tasks = yield* ScheduledTasks.ScheduledTaskService;
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const existing =
        target === "existing"
          ? yield* launches.launch(
              launchInput({ command: "command:existing", thread: "thread:existing" }),
            )
          : null;
      const { task } = yield* tasks.upsert({
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        id: ScheduledTaskId.make("scheduled-task:attribution"),
        title: "Daily audit",
        prompt: "Audit performance and crashes.",
        enabled: false,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId,
        threadId: existing?.threadId ?? null,
        workspaceStrategy: { type: "root" },
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        createdBy,
        creationSource: createdBy === "agent" ? "mcp" : "web",
      });
      const result = yield* tasks.runNow({ id: task.id });
      assert.equal(result.task.lastRunStatus, "succeeded");
      const projectThreads = yield* threads.listProjectThreads({
        projectId,
        includeSubagents: false,
      });
      const thread =
        projectThreads.find((candidate) => candidate.id === existing?.threadId) ??
        projectThreads[0];
      assert.isDefined(thread);
      assert.equal(result.threadId, thread!.id);
      const projection = yield* threads.getThreadProjection(thread!.id);
      const wire = yield* encodeThreadProjection(projection);
      const deliveredPrompt = wire.messages[0]?.text;
      if (target === "existing") assert.equal(deliveredPrompt, task.prompt);
      else {
        assert.include(deliveredPrompt, task.prompt + "\n\n");
        assert.include(deliveredPrompt, "t3_thread_organize");
      }
      assert.equal(wire.messages[0]?.scheduledTaskId, task.id);
      assert.equal(wire.messages[0]?.createdBy, createdBy);
      const turnItem = wire.turnItems.find(
        (item): item is Extract<typeof item, { type: "user_message" }> =>
          item.type === "user_message",
      );
      assert.equal(turnItem?.text, deliveredPrompt);
      assert.equal(turnItem?.scheduledTaskId, task.id);
    }).pipe(Effect.provide(Layer.mergeAll(harness.layer, layerScheduledTasks)));
  },
);

it.effect("runs a thread-bound automation on the provider the thread uses now", () => {
  const harness = makeHarness({ adapters: [adapter, claudeAdapter] });
  const layerScheduledTasks = ScheduledTasks.layer.pipe(
    Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
    Layer.provide(
      Layer.mergeAll(
        harness.layer,
        NodeCrypto.layer,
        Scheduler.layer,
        Layer.mock(SecretRequests.SecretRequests)({}),
        ManagedPolicy.layerTest(),
      ),
    ),
  );
  return Effect.gen(function* () {
    const tasks = yield* ScheduledTasks.ScheduledTaskService;
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({ command: "command:switched", thread: "thread:switched" }),
    );
    const { task } = yield* tasks.upsert({
      purposeIntent: { version: 1, intent: { type: "unscoped" } },
      id: ScheduledTaskId.make("scheduled-task:switched"),
      title: "Hourly check",
      prompt: "Check on the delegated workers.",
      enabled: false,
      schedule: { type: "interval", everyMs: 3_600_000 },
      projectId,
      threadId: launched.threadId,
      workspaceStrategy: { type: "root" },
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      createdBy: "agent",
      creationSource: "mcp",
    });
    yield* threads.dispatch({
      type: "thread.model-selection.set",
      commandId: CommandId.make("command:switch-selection"),
      threadId: launched.threadId,
      modelSelection: claudeModelSelection,
    });

    const result = yield* tasks.runNow({ id: task.id });
    assert.equal(result.task.lastRunStatus, "succeeded");
    const projection = yield* threads.getThreadProjection(launched.threadId);
    const message = projection.messages.find((item) => item.scheduledTaskId === task.id);
    const run = projection.runs.find((item) => item.id === message?.runId);
    assert.deepStrictEqual(run?.modelSelection, claudeModelSelection);
    assert.deepStrictEqual(projection.thread.modelSelection, claudeModelSelection);
  }).pipe(Effect.provide(Layer.mergeAll(harness.layer, layerScheduledTasks)));
});

it.effect("retains automation and sender attribution while a message waits in the queue", () => {
  const harness = makeHarness({ runSetup: () => Effect.never });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({
        command: "command:automation:queue",
        thread: "thread:automation:queue",
        message: "First message",
        workspace: { type: "worktree", baseRef: "main" },
      }),
    );
    const scheduledTaskId = ScheduledTaskId.make("scheduled-task:queued");
    const senderThreadId = ThreadId.make("thread:agent-sender");
    yield* launches.launch(
      launchInput({ command: "command:agent-sender", thread: senderThreadId }),
    );
    const queued = yield* threads.sendToThread({
      projectId,
      commandId: CommandId.make("command:automation:queued"),
      threadId: launched.threadId,
      messageId: MessageId.make("message:automation:queued"),
      scheduledTaskId,
      senderThreadId,
      text: "Run the audit",
      attachments: [],
      mode: "queue",
      createdBy: "agent",
      creationSource: "mcp",
    });
    assert.equal(queued.delivery, "queued");
    const projection = yield* threads.getThreadProjection(launched.threadId);
    const message = projection.messages.find((item) => item.id === queued.message.id);
    assert.equal(message?.scheduledTaskId, scheduledTaskId);
    assert.equal(message?.senderThreadId, senderThreadId);
    assert.equal(message?.text, "Run the audit");
    // A fresh send queues instead of steering, so it needs no steerable run.
    const fresh = yield* threads.sendToThread({
      projectId,
      commandId: CommandId.make("command:automation:queued-fresh"),
      threadId: launched.threadId,
      messageId: MessageId.make("message:automation:queued-fresh"),
      text: "Start over",
      attachments: [],
      mode: "steer",
      freshContext: true,
      createdBy: "agent",
      creationSource: "mcp",
    });
    assert.equal(fresh.delivery, "queued");
    assert.isTrue(fresh.run.freshContext);
  }).pipe(Effect.provide(harness.layer));
});

/** Settles once preparation releases the run, or fails it. */
const preparationSettled = (threadId: ThreadId) =>
  Effect.gen(function* () {
    const threads = yield* ThreadManagement.ThreadManagementService;
    yield* threads.streamStoredEventsFrom({ threadId, afterSequence: 0 }).pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "run.updated" &&
          (stored.commandId?.endsWith(":release") === true ||
            stored.event.payload.status === "failed"),
      ),
      Stream.runHead,
    );
    return yield* threads.getThreadProjection(threadId);
  });

it.effect("renames a temporary branch with a configured prefix when generation succeeds", () => {
  const harness = makeHarness({
    serverSettings: { branchNamingMode: "static", branchNamePrefix: "my-prefix" },
    generateBranchName: () => Effect.succeed({ branch: "my-prefix/fix-parser" }),
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({
        command: "prefix-rename",
        thread: "prefix-rename-thread",
        message: "Fix the parser",
        workspace: { type: "worktree", baseRef: "main" },
      }),
    );
    yield* threads.streamStoredEventsFrom({ threadId: launched.threadId, afterSequence: 0 }).pipe(
      Stream.filter((stored) => stored.commandId === "prefix-rename:branch-rename"),
      Stream.runHead,
    );
    const projection = yield* threads.getThreadProjection(launched.threadId);
    assert.equal(projection.thread.branch, "my-prefix/fix-parser");
    assert.match(
      harness.renameBranch.mock.calls[0]?.[0]?.oldBranch ?? "",
      /^my-prefix\/[0-9a-f]{8}$/,
    );
  }).pipe(Effect.provide(harness.layer));
});

it.effect.each(["stable", "upstream/release"])(
  "launches from %s with the fetched commit and remote PR base",
  (baseRef) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const git = yield* GitVcsDriver.GitVcsDriver;
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "launch-remote-base-" });
      const cwd = `${directory}/repo`;
      const remote = `${directory}/remote.git`;
      const worktreePath = `${directory}/worktree`;
      yield* fs.makeDirectory(cwd);
      const command = (at: string, args: string[]) =>
        git.execute({ operation: "launch-test", cwd: at, args });
      yield* command(cwd, ["init", "-b", "stable"]);
      yield* command(cwd, ["config", "user.name", "Test"]);
      yield* command(cwd, ["config", "user.email", "test@example.test"]);
      yield* command(cwd, ["commit", "--allow-empty", "-m", "initial"]);
      const localHead = (yield* command(cwd, ["rev-parse", "HEAD"])).stdout.trim();
      yield* command(cwd, ["init", "--bare", remote]);
      yield* command(cwd, ["remote", "add", "upstream", remote]);
      yield* command(cwd, ["push", "-u", "upstream", "stable:release"]);
      yield* command(cwd, ["commit", "--allow-empty", "-m", "remote advance"]);
      yield* command(cwd, ["push", "upstream", "stable:release"]);
      const remoteHead = (yield* command(cwd, ["rev-parse", "HEAD"])).stdout.trim();
      yield* command(cwd, ["reset", "--hard", localHead]);
      yield* command(cwd, ["update-ref", "-d", "refs/remotes/upstream/release"]);

      const setupStarted = yield* Deferred.make<void>();
      const harness = makeHarness({
        hasCommit: ({ refName }) =>
          command(cwd, ["rev-parse", "--verify", `${refName}^{commit}`]).pipe(
            Effect.as(true),
            Effect.orElseSucceed(() => false),
          ),
        git: {
          resolveWorktreeBaseRemote: (input) => git.resolveWorktreeBaseRemote({ ...input, cwd }),
          hasRefNamed: () => Effect.succeed(false),
          listLocalBranchNames: () => git.listLocalBranchNames(cwd),
        },
        fetchWorktreeBaseCommit: (input) => git.fetchWorktreeBaseCommit({ ...input, cwd }),
        createWorktree: (input, options) =>
          git.createWorktree({ ...input, cwd, path: worktreePath }, options),
        runSetup: () =>
          Deferred.succeed(setupStarted, undefined).pipe(
            Effect.as({ status: "no-script" as const }),
          ),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const workspace = {
          type: "worktree" as const,
          baseRef,
          branch: "feature",
          startFromOrigin: true,
        };
        yield* launches.checkWorktreeBase({ projectId, workspaceStrategy: workspace });
        const launched = yield* launches.launch(
          launchInput({
            command: "command:launch:remote-base",
            thread: "thread:launch:remote-base",
            workspace,
          }),
        );
        yield* Deferred.await(setupStarted);
        const projection = yield* threads.getThreadProjection(launched.threadId);
        assert.equal(projection.thread.worktreePath, worktreePath);
        assert.equal(
          (yield* command(worktreePath, ["rev-parse", "HEAD"])).stdout.trim(),
          remoteHead,
        );
        const preview = yield* git.getReviewDiffPreview({ cwd: worktreePath });
        const comparisonBase = preview.sources.find(
          (source) => source.kind === "branch-range",
        )!.baseRef;
        assert.equal(
          (yield* command(worktreePath, ["rev-parse", `${comparisonBase}^{commit}`])).stdout.trim(),
          remoteHead,
        );
      }).pipe(Effect.provide(harness.layer));
    }).pipe(
      Effect.provide(
        GitVcsDriver.layer.pipe(
          Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "launch-remote-git-" })),
          Layer.provideMerge(
            Layer.merge(
              Layer.merge(NodeServices.layer, NodeCrypto.layer),
              DocumentText.layer.pipe(
                Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
              ),
            ),
          ),
        ),
      ),
    ),
);

const withRealGitRepo = <A, E, R>(
  run: (repo: {
    readonly directory: string;
    readonly cwd: string;
    readonly worktreePath: string;
    readonly command: (
      at: string,
      args: string[],
    ) => ReturnType<GitVcsDriver.GitVcsDriver["Service"]["execute"]>;
    readonly harness: (options?: HarnessOptions) => ReturnType<typeof makeHarness>;
  }) => Effect.Effect<A, E, R>,
) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const git = yield* GitVcsDriver.GitVcsDriver;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "launch-base-fallback-" });
    const cwd = `${directory}/repo`;
    const worktreePath = `${directory}/worktree`;
    yield* fs.makeDirectory(cwd);
    const command = (at: string, args: string[]) =>
      git.execute({ operation: "launch-test", cwd: at, args });
    yield* command(cwd, ["init", "-b", "beta"]);
    yield* command(cwd, ["config", "user.name", "Test"]);
    yield* command(cwd, ["config", "user.email", "test@example.test"]);
    const harness = (options: HarnessOptions = {}) =>
      makeHarness({
        hasCommit: ({ refName }) =>
          command(cwd, ["rev-parse", "--verify", `${refName}^{commit}`]).pipe(
            Effect.as(true),
            Effect.orElseSucceed(() => false),
          ),
        fetchWorktreeBaseCommit: (input) => git.fetchWorktreeBaseCommit({ ...input, cwd }),
        createWorktree: (input, progress) =>
          git.createWorktree({ ...input, cwd, path: worktreePath }, progress),
        ...options,
        git: {
          resolveWorktreeBaseRemote: (input) => git.resolveWorktreeBaseRemote({ ...input, cwd }),
          resolvePrimaryRemoteName: () => git.resolvePrimaryRemoteName(cwd),
          resolveDefaultBranchName: (_cwd, remoteName) =>
            git.resolveDefaultBranchName(cwd, remoteName),
          currentBranch: () =>
            command(cwd, ["symbolic-ref", "--quiet", "--short", "HEAD"]).pipe(
              Effect.map((result) => result.stdout.trim() || null),
              Effect.orElseSucceed(() => null),
            ),
          hasRefNamed: () => Effect.succeed(false),
          ...options.git,
        },
      });
    return yield* run({ directory, cwd, worktreePath, command, harness });
  }).pipe(
    Effect.provide(
      GitVcsDriver.layer.pipe(
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "launch-base-git-" })),
        Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
  );

it.effect("fails a pinned commit that is gone instead of re-basing", () =>
  withRealGitRepo(({ directory, cwd, worktreePath, command, harness }) =>
    Effect.gen(function* () {
      const remote = `${directory}/remote.git`;
      yield* command(cwd, ["commit", "--allow-empty", "-m", "initial"]);
      yield* command(cwd, ["init", "--bare", remote]);
      yield* command(cwd, ["remote", "add", "origin", remote]);
      yield* command(cwd, ["push", "-u", "origin", "beta"]);
      yield* command(cwd, ["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/beta"]);
      // Accepted while present, then gone before preparation ran (a retry or recovery).
      const pinned = "0123456789abcdef0123456789abcdef01234567";
      const projection = yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const launched = yield* launches.launch(
          launchInput({
            command: "command:launch:pinned-gone",
            thread: "thread:launch:pinned-gone",
            message: "Build the feature",
            workspace: {
              type: "worktree",
              baseRef: pinned,
              branch: "feature",
              startFromOrigin: false,
            },
          }),
        );
        return yield* preparationSettled(launched.threadId);
      }).pipe(Effect.provide(harness().layer));
      assert.notEqual(projection.runs[0]?.status, "starting");
      assert.isFalse(yield* (yield* FileSystem.FileSystem).exists(worktreePath));
    }),
  ),
);

it.effect("shows the fetch diagnosis when preparing a worktree from origin fails", () => {
  const detail =
    "Git could not authenticate with the remote. Check Git credentials or SSH access on the server, then retry.";
  const harness = makeHarness({
    fetchWorktreeBaseCommit: () =>
      Effect.fail(
        new GitCommandError({
          operation: "GitVcsDriver.fetchRemote",
          command: "git",
          cwd: project.workspaceRoot,
          detail,
          exitCode: 128,
        }),
      ),
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({
        command: "command:launch:fetch-failure",
        thread: "thread:launch:fetch-failure",
        message: "Start from origin",
        workspace: { type: "worktree", baseRef: "main", startFromOrigin: true },
      }),
    );
    yield* threads.streamStoredEventsFrom({ threadId: launched.threadId, afterSequence: 0 }).pipe(
      Stream.filter(
        (stored) => stored.event.type === "run.updated" && stored.event.payload.status === "failed",
      ),
      Stream.runHead,
    );
    const projection = yield* threads.getThreadProjection(launched.threadId);
    assert.equal(projection.messages[0]?.text, "Start from origin");
    assert.equal(projection.runs[0]?.status, "failed");
    assert.equal(projection.thread.worktreePath, null);
    assert.equal(
      projection.turnItems.find((item) => item.type === "command_execution")?.status,
      "failed",
    );
    assert.include(
      projection.turnItems.find((item) => item.type === "error")?.failure.message ?? "",
      detail,
    );
    assert.equal(harness.createWorktree.mock.calls.length, 0);
    assert.equal(harness.runSetup.mock.calls.length, 0);
  }).pipe(Effect.provide(harness.layer));
});

it.effect.each(["fails", "is interrupted", "is stopped again during retry"] as const)(
  "holds the queue until retry when workspace preparation %s",
  (ending) =>
    Effect.gen(function* () {
      const fetchEntered = yield* Deferred.make<void>();
      const allowFetch = yield* Deferred.make<void>();
      let fetchFailures = 1;
      const harness = makeHarness({
        fetchWorktreeBaseCommit: () =>
          fetchFailures-- <= 0
            ? Effect.succeed({ commitSha: "remote-main-sha", remoteRefName: "origin/main" })
            : Deferred.succeed(fetchEntered, undefined).pipe(
                Effect.andThen(Deferred.await(allowFetch)),
                Effect.andThen(
                  Effect.fail(
                    new GitCommandError({
                      operation: "GitVcsDriver.fetchRemote",
                      command: "git",
                      cwd: project.workspaceRoot,
                      detail: "Git could not reach the remote.",
                      exitCode: 128,
                    }),
                  ),
                ),
              ),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const launched = yield* launches.launch(
          launchInput({
            command: `command:launch:queued-setup-${ending}`,
            thread: `thread:launch:queued-setup-${ending}`,
            message: "First message",
            workspace: { type: "worktree", baseRef: "main", startFromOrigin: true },
          }),
        );
        yield* Deferred.await(fetchEntered);
        const queued = yield* threads.sendToThread({
          projectId,
          commandId: CommandId.make(`command:launch:queued-setup-${ending}:follow-up`),
          threadId: launched.threadId,
          messageId: MessageId.make(`message:launch:queued-setup-${ending}:follow-up`),
          text: "Sent during setup",
          attachments: [],
          mode: "queue",
          createdBy: "user",
          creationSource: "web",
        });
        assert.equal(queued.delivery, "queued");
        if (ending === "fails") {
          yield* Deferred.succeed(allowFetch, undefined);
        } else {
          yield* threads.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("command:launch:queued-setup-interrupt"),
            threadId: launched.threadId,
            runId: launched.projection.runs[0]!.id,
          });
        }

        yield* threads
          .streamStoredEventsFrom({ threadId: launched.threadId, afterSequence: 0 })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "run.updated" && stored.event.payload.queueHeld === true,
            ),
            Stream.runHead,
          );
        const projection = yield* threads.getThreadProjection(launched.threadId);
        assert.equal(projection.runs.at(-1)?.status, "queued");
        assert.equal(projection.thread.worktreePath, null);

        const firstRunId = launched.projection.runs[0]!.id;
        if (ending === "is stopped again during retry") {
          const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
          const releaseCleanup = yield* tracker.holdWorkspace(launched.threadId);
          const retry = yield* launches
            .retryPreparation({
              commandId: CommandId.make("command:launch:queued-setup-stopped-retry"),
              threadId: launched.threadId,
              runId: firstRunId,
            })
            .pipe(Effect.flip, Effect.forkScoped({ startImmediately: true }));
          yield* threads.dispatch({
            type: "thread.stop",
            commandId: CommandId.make("command:launch:queued-setup-second-stop"),
            threadId: launched.threadId,
          });
          const rejected = yield* Fiber.join(retry);
          yield* releaseCleanup;
          assert.include(String(rejected.cause), "Workspace preparation retry was stopped");
          const stopped = yield* threads.getThreadProjection(launched.threadId);
          assert.equal(stopped.runs[0]?.status, "interrupted");
          assert.isTrue(stopped.runs.at(-1)?.queueHeld);
        }
        yield* launches.retryPreparation({
          commandId: CommandId.make("command:launch:queued-setup-retry"),
          threadId: launched.threadId,
          runId: firstRunId,
        });
        yield* threads
          .streamStoredEventsFrom({ threadId: launched.threadId, afterSequence: 0 })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.commandId?.startsWith("command:launch:queued-setup-retry:") === true &&
                stored.commandId.endsWith(":release") &&
                stored.event.type === "run.updated" &&
                stored.event.payload.id === firstRunId &&
                stored.event.payload.status === "starting",
            ),
            Stream.runHead,
          );
        const retried = yield* threads.getThreadProjection(launched.threadId);
        assert.isNotNull(retried.thread.worktreePath);
        assert.equal(retried.runs[0]?.id, firstRunId);
        assert.equal(retried.runs.at(-1)?.queueHeld, false);
        const shell = yield* threads.getShellSnapshot({ threadIds: [launched.threadId] });
        assert.isFalse(shell.threads[0]?.latestRunStopRequested);
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect.each(["failed", "interrupted"] as const)(
  "holds every message that arrives after the setup %s without a worktree",
  (ending) => {
    let fetchEntered: Deferred.Deferred<void> | null = null;
    const harness = makeHarness({
      fetchWorktreeBaseCommit: () =>
        ending === "interrupted"
          ? Deferred.succeed(fetchEntered!, undefined).pipe(Effect.andThen(Effect.never))
          : Effect.fail(
              new GitCommandError({
                operation: "GitVcsDriver.fetchRemote",
                command: "git",
                cwd: project.workspaceRoot,
                detail: "Git could not reach the remote.",
                exitCode: 128,
              }),
            ),
    });
    return Effect.gen(function* () {
      fetchEntered = yield* Deferred.make<void>();
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const launched = yield* launches.launch(
        launchInput({
          command: `command:launch:late-queued-follow-up-${ending}`,
          thread: `thread:launch:late-queued-follow-up-${ending}`,
          message: "First message",
          workspace: { type: "worktree", baseRef: "main", startFromOrigin: true },
        }),
      );
      if (ending === "interrupted") {
        yield* Deferred.await(fetchEntered);
        yield* threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("command:launch:late-queued-follow-up:interrupt"),
          threadId: launched.threadId,
          runId: launched.projection.runs[0]!.id,
        });
      }
      yield* threads.streamStoredEventsFrom({ threadId: launched.threadId, afterSequence: 0 }).pipe(
        Stream.filter(
          (stored) => stored.event.type === "run.updated" && stored.event.payload.status === ending,
        ),
        Stream.runHead,
      );

      const queued = yield* threads.sendToThread({
        projectId,
        commandId: CommandId.make(`command:launch:late-queued-follow-up-${ending}:send`),
        threadId: launched.threadId,
        messageId: MessageId.make(`message:launch:late-queued-follow-up-${ending}:send`),
        text: "Sent during setup",
        attachments: [],
        mode: "queue",
        createdBy: "user",
        creationSource: "web",
      });
      assert.equal(queued.delivery, "queued");
      const projection = yield* threads.getThreadProjection(launched.threadId);
      const held = projection.runs.at(-1)!;
      assert.equal(held.status, "queued");
      assert.equal(held.queueHeld, true);

      // A message sent fresh after the setup ended waits behind it too, rather
      // than starting in the project checkout with no worktree.
      const sentAfter = yield* threads.sendToThread({
        projectId,
        commandId: CommandId.make(`command:launch:late-queued-follow-up-${ending}:start`),
        threadId: launched.threadId,
        messageId: MessageId.make(`message:launch:late-queued-follow-up-${ending}:start`),
        text: "Sent after setup",
        attachments: [],
        mode: "auto",
        createdBy: "user",
        creationSource: "web",
      });
      assert.equal(sentAfter.delivery, "queued");
      yield* threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`command:launch:late-queued-follow-up-${ending}:wake`),
        threadId: launched.threadId,
        messageId: MessageId.make(`message:launch:late-queued-follow-up-${ending}:wake`),
        text: "Background task completed.",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "provider",
      });
      const wake = (yield* threads.getThreadProjection(launched.threadId)).runs.at(-1)!;
      assert.equal(wake.status, "queued");
      assert.isTrue(wake.queueHeld);

      const sentAgain = yield* threads.sendToThread({
        projectId,
        commandId: CommandId.make(`command:launch:late-queued-follow-up-${ending}:again`),
        threadId: launched.threadId,
        messageId: MessageId.make(`message:launch:late-queued-follow-up-${ending}:again`),
        text: "Sent after that",
        attachments: [],
        mode: "auto",
        createdBy: "user",
        creationSource: "web",
      });
      assert.equal(sentAgain.delivery, "queued");
      const after = yield* threads.getThreadProjection(launched.threadId);
      assert.isTrue(after.runs.find((run) => run.id === held.id)?.queueHeld);
      assert.deepStrictEqual(
        after.runs.slice(1).map((run) => [run.status, run.queueHeld === true]),
        [
          ["queued", true],
          ["queued", true],
          ["queued", true],
          ["queued", true],
        ],
      );
      assert.equal(after.thread.worktreePath, null);
    }).pipe(Effect.provide(harness.layer));
  },
);

it.effect("replays a server-allocated launch", () =>
  Effect.gen(function* () {
    const setupEntered = yield* Deferred.make<void>();
    const allowSetup = yield* Deferred.make<void>();
    const harness = makeHarness({
      runSetup: () =>
        Deferred.succeed(setupEntered, undefined).pipe(
          Effect.andThen(Deferred.await(allowSetup)),
          Effect.as({ status: "no-script" as const }),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const { threadId: _unusedThreadId, ...rest } = launchInput({
        command: "command:launch:allocated-retry",
        thread: "unused",
        message: "Only once",
        workspace: { type: "worktree", baseRef: "main" },
      });
      const first = yield* launches.launch(rest);
      // One commit holds the thread and its first run, so no client sees the thread idle between.
      const launchCommits = yield* threads
        .streamStoredEventsFrom({ afterSequence: 0, threadId: first.threadId })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "thread.created" || stored.event.type === "run.created",
          ),
          Stream.take(2),
          Stream.runCollect,
        );
      assert.deepEqual(
        Array.from(launchCommits, (stored) => stored.commandId),
        [rest.commandId, rest.commandId],
      );
      yield* Deferred.await(setupEntered);
      const retry = yield* launches.launch(rest);
      assert.equal(first.threadId, retry.threadId);
      assert.isFalse(first.resumed);
      assert.isTrue(retry.resumed);
      // Clients drop their pending copy once the thread reaches the message's commit.
      assert.isNumber(first.sequence);
      assert.equal(retry.sequence, first.sequence);
      assert.equal(harness.runSetup.mock.calls.length, 1);
      assert.equal(retry.projection.messages.length, 1);
      assert.equal(retry.projection.runs.length, 1);
      assert.equal(retry.projection.messages[0]?.id, first.projection.messages[0]?.id);
      assert.equal(retry.projection.runs[0]?.id, first.projection.runs[0]?.id);
      yield* Deferred.succeed(allowSetup, undefined);
      yield* threads.streamStoredEventsFrom({ threadId: first.threadId, afterSequence: 0 }).pipe(
        Stream.filter(
          (stored) =>
            stored.commandId === CommandId.make(`${rest.commandId}:release`) &&
            stored.event.type === "run.updated",
        ),
        Stream.runHead,
      );
      const settled = yield* launches.launch(rest);
      assert.equal(settled.threadId, first.threadId);
      assert.isTrue(settled.resumed);
      assert.equal(settled.projection.messages[0]?.id, first.projection.messages[0]?.id);
      assert.equal(settled.projection.runs[0]?.id, first.projection.runs[0]?.id);
      assert.equal(harness.runSetup.mock.calls.length, 1);
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("replays an accepted launch receipt after rebuilding the destination runtime", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const databaseLayer = Layer.succeedContext(database);
      const { threadId: _unusedThreadId, ...input } = launchInput({
        command: "command:launch:restart-receipt",
        thread: "unused",
        message: "Only once across restart",
      });
      const first = yield* Effect.scoped(
        Effect.gen(function* () {
          const launches = yield* ThreadLaunch.ThreadLaunchService;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const launched = yield* launches.launch(input);
          yield* threads
            .streamStoredEventsFrom({ threadId: launched.threadId, afterSequence: 0 })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.commandId === CommandId.make(`${input.commandId}:release`) &&
                  stored.event.type === "run.updated",
              ),
              Stream.runHead,
            );
          return launched;
        }).pipe(Effect.provide(makeHarness({ databaseLayer }).layer)),
      );
      const after = makeHarness({ databaseLayer });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const retry = yield* launches.launch(input);
        assert.isTrue(retry.resumed);
        assert.equal(retry.threadId, first.threadId);
        assert.equal(retry.projection.messages.length, 1);
        assert.equal(retry.projection.runs.length, 1);
        assert.equal(retry.projection.messages[0]?.id, first.projection.messages[0]?.id);
        assert.equal(retry.projection.runs[0]?.id, first.projection.runs[0]?.id);
        assert.equal(after.runSetup.mock.calls.length, 0);
      }).pipe(Effect.provide(after.layer));
    }),
  ),
);

it.effect(
  "accepted launch replay skips unavailable admission and enforces identity and mode limits",
  () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const input = {
        ...launchInput({
          command: "command:receipt-first",
          thread: "thread:receipt-first",
          message: "Once",
        }),
        createdBy: "agent" as const,
        linkOrigin: { sessionId: "link:original", label: "Original" },
      };
      const first = yield* launches.launch(input);
      const identity = { ...input, messageId: input.initialMessage!.messageId };
      const unavailable = new OrchestratorMcpFailure({
        code: "provider_unavailable",
        message: "destination catalog has no eligible models",
      });
      const replay = yield* launches.replayOrLaunch(identity, Effect.fail(unavailable));
      assert.equal(replay.threadId, first.threadId);
      assert.isTrue(replay.resumed);
      assert.equal(replay.projection.runs.length, 1);
      assert.deepEqual(replay.projection.runs[0]?.modelSelection, modelSelection);
      for (const changed of [
        { ...identity, threadId: ThreadId.make("thread:wrong") },
        { ...identity, projectId: otherProjectId },
        { ...identity, linkOrigin: { sessionId: "link:other", label: "Other" } },
        { ...identity, runtimeMode: "approval-required" as const },
        { ...identity, interactionMode: "plan" as const },
      ]) {
        const error = yield* launches
          .replayOrLaunch(changed, Effect.fail(unavailable))
          .pipe(Effect.flip);
        assert.equal(error._tag, "ThreadLaunchError");
      }
      const fresh = yield* launches
        .replayOrLaunch(
          { ...identity, commandId: CommandId.make("command:fresh-unavailable") },
          Effect.fail(unavailable),
        )
        .pipe(Effect.flip);
      assert.equal(fresh, unavailable);
    }).pipe(Effect.provide(harness.layer));
  },
);

it.effect("launch receipt replay refuses inheritance from a different-purpose parent run", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const parents = [];
    for (const number of [11, 12]) {
      const parent = yield* launches.launch({
        ...launchInput({
          command: `purpose-parent-${number}`,
          thread: `purpose-parent-${number}`,
          message: "Parent fixture",
        }),
        purposeIntent: {
          version: 1,
          intent: {
            type: "reference",
            reference: { host: "github.com", repository: "example/repo", kind: "issue", number },
          },
        },
      });
      parents.push({ threadId: parent.threadId, runId: parent.projection.runs[0]!.id });
    }
    const input = {
      ...launchInput({
        command: "purpose-child-replay",
        thread: "purpose-child-replay",
        message: "Child fixture",
      }),
      purposeIntent: { version: 1, intent: { type: "inherit" } } as const,
      purposeParentRun: parents[0]!,
    };
    const first = yield* launches.launch(input);
    const identity = { ...input, messageId: input.initialMessage!.messageId };
    const replay = yield* launches.replayOrLaunch(
      identity,
      Effect.die("A receipt must bypass new execution"),
    );
    assert.deepEqual(replay.projection.runs[0]?.purpose, first.projection.runs[0]?.purpose);
    const error = yield* launches
      .replayOrLaunch(
        { ...identity, purposeParentRun: parents[1]! },
        Effect.die("A changed source must be rejected before execution"),
      )
      .pipe(Effect.flip);
    assert.equal(error._tag, "ThreadLaunchError");
    assert.include(String(error.cause), "purpose intent");
    // A top-level launch never inherits without an explicit intent, unlike a delegated child.
    const omitted = yield* launches.launch({
      ...launchInput({
        command: "purpose-top-level-omitted",
        thread: "purpose-top-level-omitted",
        message: "Top-level fixture",
      }),
      createdBy: "agent",
      purposeParentRun: parents[0]!,
    });
    assert.deepEqual(omitted.projection.runs[0]?.purpose, LEGACY_EXECUTION_PURPOSE);
  }).pipe(Effect.provide(harness.layer));
});

it.effect("a launch inheriting a deliberately unscoped parent run keeps that exact scope", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const parent = yield* launches.launch({
      ...launchInput({
        command: "purpose-unscoped-parent",
        thread: "purpose-unscoped-parent",
        message: "Parent fixture",
      }),
      purposeIntent: { version: 1, intent: { type: "unscoped" } },
    });
    const parentRun = { threadId: parent.threadId, runId: parent.projection.runs[0]!.id };
    const child = yield* launches.launch({
      ...launchInput({
        command: "purpose-unscoped-child",
        thread: "purpose-unscoped-child",
        message: "Child fixture",
      }),
      purposeIntent: { version: 1, intent: { type: "inherit" } },
      purposeParentRun: parentRun,
    });
    assert.deepEqual(child.projection.runs[0]?.purpose, {
      version: 1,
      scope: { type: "unscoped", reason: "deliberate" },
      provenance: { type: "parent_run", ...parentRun },
    });
  }).pipe(Effect.provide(harness.layer));
});

it.effect("shared intake preserves durable attachment bytes after a lost launch result", () => {
  const harness = makeHarness();
  const layerFiles = ServerConfig.layerTest(process.cwd(), { prefix: "t3-message-intake-" }).pipe(
    Layer.provideMerge(
      DocumentText.layer.pipe(
        Layer.provideMerge(
          Layer.merge(
            Layer.merge(NodeServices.layer, NodeCrypto.layer),
            DocumentText.layer.pipe(
              Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
            ),
          ),
        ),
      ),
    ),
    Layer.merge(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
  );
  return Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const pendingId = createPendingAttachmentId();
    assert.isNotNull(pendingId);
    const attachment: ChatAttachment = {
      type: "image",
      id: ChatAttachmentId.make(pendingId),
      name: "image.png",
      mimeType: "image/png",
      sizeBytes: 4,
    };
    const pendingPath = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment,
    });
    assert.isNotNull(pendingPath);
    yield* fs.makeDirectory(config.attachmentsDir, { recursive: true });
    yield* fs.writeFile(pendingPath, new Uint8Array([1, 2, 3, 4]));
    const input = {
      ...launchInput({ command: "intake-launch", thread: "intake-thread" }),
      initialMessage: {
        messageId: MessageId.make("intake-first"),
        text: "First [file](t3-context://v1/file/intake-file)",
        context: {
          version: 1 as const,
          records: [
            {
              version: 1 as const,
              contextId: ComposerContextId.make("intake-file"),
              kind: "file" as const,
              label: attachment.name,
              attachmentId: attachment.id,
              name: attachment.name,
              mimeType: attachment.mimeType,
              sizeBytes: attachment.sizeBytes,
            },
          ],
        },
        attachments: [attachment],
      },
    };
    const failed = yield* ThreadMessageIntake.launchThread(input).pipe(
      Effect.provideService(ThreadLaunch.ThreadLaunchService, {
        launch: (request) =>
          launches.launch(request).pipe(
            Effect.andThen(
              new ThreadLaunch.ThreadLaunchError({
                operation: "create-thread",
                commandId: request.commandId,
                projectId,
                cause: "lost result after acceptance",
              }),
            ),
          ),
        configureMcp: launches.configureMcp,
        checkWorktreeBase: launches.checkWorktreeBase,
        isNonGitProject: launches.isNonGitProject,
        childWorktreeRepositories: launches.childWorktreeRepositories,
        resolveClientWorkspaceStrategy: launches.resolveClientWorkspaceStrategy,
        replayOrLaunch: launches.replayOrLaunch,
        admitChild: launches.admitChild,
        retryPreparation: launches.retryPreparation,
        prepareRun: launches.prepareRun,
      }),
      Effect.flip,
    );
    assert.equal(failed._tag, "ThreadLaunchError");
    const accepted = yield* threads.getThreadProjection(input.threadId);
    const stored = accepted.messages.find(
      (message) => message.id === input.initialMessage.messageId,
    );
    assert.isDefined(stored);
    assert.notEqual(stored.attachments[0]?.id, attachment.id);
    const record = stored.context?.records[0];
    assert.isDefined(record);
    assert.equal((record as { attachmentId: string }).attachmentId, stored.attachments[0]?.id);
    const userItem = accepted.turnItems.find(
      (item) => item.type === "user_message" && item.messageId === stored.id,
    );
    assert.ok(userItem?.type === "user_message");
    assert.deepEqual(userItem.context, stored.context);
    const storedPath = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment: stored.attachments[0]!,
    });
    assert.isNotNull(storedPath);
    assert.deepEqual(yield* fs.readFile(storedPath), new Uint8Array([1, 2, 3, 4]));
    assert.deepEqual(yield* fs.readFile(pendingPath), new Uint8Array([1, 2, 3, 4]));

    const replayed = yield* ThreadMessageIntake.launchThread(input);
    assert.equal(replayed.projection.messages[0]?.id, stored.id);
    assert.deepEqual(replayed.projection.messages[0]?.attachments, stored.attachments);
    const claimedFiles = Effect.map(fs.readDirectory(config.attachmentsDir), (files) =>
      files.filter((name) => !name.startsWith("pending-")),
    );
    assert.equal((yield* claimedFiles).length, 1);

    const duplicate = yield* ThreadMessageIntake.launchThread({
      ...input,
      commandId: CommandId.make("intake-duplicate-create"),
      initialMessage: { ...input.initialMessage, messageId: MessageId.make("intake-duplicate") },
    }).pipe(Effect.result);
    assert.ok(Result.isFailure(duplicate));
    assert.ok(duplicate.failure._tag === "ThreadLaunchError");
    assert.equal(duplicate.failure.operation, "create-thread");
    assert.propertyVal(duplicate.failure.cause, "_tag", "OrchestratorThreadAlreadyExistsError");
    assert.equal((yield* claimedFiles).length, 1);
    assert.deepEqual(yield* fs.readFile(storedPath), new Uint8Array([1, 2, 3, 4]));
    assert.deepEqual(yield* fs.readFile(pendingPath), new Uint8Array([1, 2, 3, 4]));

    const missingProject = yield* ThreadMessageIntake.launchThread({
      ...input,
      commandId: CommandId.make("intake-no-project"),
      projectId: ProjectId.make("missing-project"),
    }).pipe(Effect.flip);
    assert.equal(missingProject._tag, "ThreadLaunchError");
    assert.equal((yield* claimedFiles).length, 1);
    const missingThread = yield* dispatchIntakeCommand({
      type: "message.dispatch",
      commandId: CommandId.make("intake-no-thread"),
      threadId: ThreadId.make("missing-thread"),
      messageId: MessageId.make("intake-missing"),
      text: "Missing",
      attachments: [attachment],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    }).pipe(Effect.flip);
    assert.equal(missingThread._tag, "OrchestratorProjectionError");
    assert.equal((yield* claimedFiles).length, 1);

    const dispatch = dispatchIntakeCommand({
      type: "message.dispatch",
      commandId: CommandId.make("intake-dispatch"),
      threadId: input.threadId,
      messageId: MessageId.make("intake-second"),
      text: "Second",
      attachments: [attachment],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* dispatch;
    yield* dispatch;
    const queuedProjection = yield* threads.getThreadProjection(input.threadId);
    const queuedRun = queuedProjection.runs.find(
      (run) => run.userMessageId === MessageId.make("intake-second"),
    );
    assert.isDefined(queuedRun);
    assert.equal(queuedRun.status, "queued");
    const queuedMessage = queuedProjection.messages.find(
      (message) => message.id === queuedRun.userMessageId,
    );
    assert.isDefined(queuedMessage);
    const file: ChatAttachment = {
      type: "file",
      id: ChatAttachmentId.make(createPendingAttachmentId("pdf")),
      name: "queued.pdf",
      mimeType: "application/pdf",
      sizeBytes: 4,
    };
    const filePath = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment: file,
    });
    assert.isNotNull(filePath);
    yield* fs.writeFile(filePath, new Uint8Array([5, 6, 7, 8]));
    const edit = dispatchIntakeCommand({
      type: "queued-run.edit",
      commandId: CommandId.make("intake-edit"),
      threadId: input.threadId,
      runId: queuedRun.id,
      text: "Edited with a file",
      attachments: [...queuedMessage.attachments, file],
    });
    yield* edit;
    yield* edit;
    const editedProjection = yield* threads.getThreadProjection(input.threadId);
    const editedMessage = editedProjection.messages.find(
      (message) => message.id === queuedRun.userMessageId,
    );
    assert.isDefined(editedMessage);
    assert.equal(editedMessage.attachments.length, 2);
    assert.deepEqual(editedMessage.attachments[0], queuedMessage.attachments[0]);
    assert.notEqual(editedMessage.attachments[1]?.id, file.id);
    const durableFilePath = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment: editedMessage.attachments[1]!,
    });
    assert.isNotNull(durableFilePath);
    assert.deepEqual(yield* fs.readFile(durableFilePath), new Uint8Array([5, 6, 7, 8]));
    assert.deepEqual(yield* fs.readFile(filePath), new Uint8Array([5, 6, 7, 8]));
    const beforeRejectedEdit = (yield* claimedFiles).length;
    const rejectedEdit = yield* dispatchIntakeCommand({
      type: "queued-run.edit",
      commandId: CommandId.make("intake-edit-rejected"),
      threadId: input.threadId,
      runId: queuedRun.id,
      text: "",
      attachments: [file],
    }).pipe(Effect.flip);
    assert.equal(rejectedEdit._tag, "OrchestratorCommandRejectedError");
    assert.equal((yield* claimedFiles).length, beforeRejectedEdit);
    assert.deepEqual(yield* fs.readFile(filePath), new Uint8Array([5, 6, 7, 8]));
    const send = (yield* ThreadMessageIntake.makeAttachmentSender)({
      retryable: false,
      commandId: CommandId.make("intake-send"),
      projectId,
      threadId: input.threadId,
      messageId: MessageId.make("intake-third"),
      text: "Third",
      attachments: [attachment],
      mode: "queue",
      createdBy: "agent",
      creationSource: "mcp",
    });
    yield* send;
    yield* send;
    assert.equal((yield* claimedFiles).length, 4);
    const final = yield* threads.getThreadProjection(input.threadId);
    assert.equal(final.messages.length, 3);
    for (const message of final.messages) {
      const path = resolveAttachmentPath({
        attachmentsDir: config.attachmentsDir,
        attachment: message.attachments[0]!,
      });
      assert.isNotNull(path);
      assert.deepEqual(yield* fs.readFile(path), new Uint8Array([1, 2, 3, 4]));
    }
  }).pipe(Effect.provide(Layer.mergeAll(harness.layer, layerFiles)));
});

// A project whose approved layout command leaves a line in `ran` each time it runs.
const withLayoutProject = <A, E>(
  test: (context: {
    readonly ran: Effect.Effect<string>;
    readonly harness: ReturnType<typeof makeHarness>;
  }) => Effect.Effect<A, E, Layer.Success<ReturnType<typeof makeHarness>["layer"]>>,
  options: Omit<HarnessOptions, "taskFolders"> = {},
) => {
  const state: TaskFoldersTestState = { workspaceRoot: "/unset", trackedFolders: [], thread: null };
  const layerGit = GitVcsDriver.layer.pipe(
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-launch-layout-" })),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
  const layerTaskFolders = layerTaskFoldersWithGit(state).pipe(
    Layer.provide(layerGit),
    Layer.orDie,
  );
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const git = yield* GitVcsDriver.GitVcsDriver;
    const tmp = yield* fileSystem.realPath(
      yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-launch-layout-" }),
    );
    const shop = path.join(tmp, "shop");
    const ran = path.join(tmp, "ran");
    yield* fileSystem.makeDirectory(shop);
    for (const args of [
      ["init", "-b", "main"],
      ["config", "user.email", "launch@example.test"],
      ["config", "user.name", "Launch"],
      ["commit", "--allow-empty", "-m", "initial"],
    ]) {
      yield* git.execute({ operation: "launch-test", cwd: shop, args });
    }
    yield* fileSystem.writeFileString(
      path.join(shop, "t3.json"),
      JSON.stringify({
        worktreeLayout: {
          create: `echo create >> "${ran}" && git worktree add -q -b "$T3_WORKTREE_BRANCH" "$T3_WORKTREE_PROJECT_PATH"`,
        },
      }),
    );
    state.workspaceRoot = shop;
    yield* Effect.gen(function* () {
      yield* approveLayoutCommands;
      // The one service the approval was recorded with, not a second one with its own records.
      const harness = makeHarness({
        ...options,
        taskFolders: Layer.succeed(TaskFolders.TaskFolders, yield* TaskFolders.TaskFolders),
      });
      return yield* test({
        ran: fileSystem.readFileString(ran).pipe(Effect.orElseSucceed(() => "")),
        harness,
      }).pipe(Effect.provide(harness.layer));
    }).pipe(Effect.provide(layerTaskFolders));
  }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, layerGit)), Effect.scoped);
};

it.live(
  "a thread started through a link below full access gets no worktree from a project's layout command",
  () =>
    withLayoutProject(({ ran }) =>
      Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const launch = Effect.fnUntraced(function* (
          name: string,
          access: "full-access" | "auto-accept-edits",
        ) {
          const launched = yield* launches.launch({
            ...launchInput({
              command: `launch:${name}`,
              thread: `thread:${name}`,
              message: "Start",
              workspace: { type: "worktree", baseRef: "main", branch: `feature/${name}` },
            }),
            createdBy: "agent",
            creationSource: "mcp",
            linkOrigin: { sessionId: "mcp-session:linked", label: "Linked laptop", access },
          });
          return yield* preparationSettled(launched.threadId);
        });

        const limited = yield* launch("limited", "auto-accept-edits");
        assert.equal(limited.runs[0]?.status, "failed");
        assert.isNull(limited.thread.worktreePath);
        assert.equal(yield* ran, "");

        // Preparing the same run again reads the link from the thread, not from a request.
        const threads = yield* ThreadManagement.ThreadManagementService;
        yield* launches.retryPreparation({
          commandId: CommandId.make("launch:limited:retry"),
          threadId: limited.thread.id,
          runId: limited.runs[0]!.id,
        });
        yield* threads
          .streamStoredEventsFrom({ threadId: limited.thread.id, afterSequence: 0 })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "run.updated" &&
                (stored.commandId?.endsWith(":release") === true ||
                  stored.event.payload.status === "failed"),
            ),
            Stream.take(2),
            Stream.runDrain,
          );
        assert.equal(yield* ran, "");

        // A first message sent into an empty thread the link started names no link; the
        // thread's own link still decides.
        const emptyThreadId = ThreadId.make("thread:limited-empty");
        yield* threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make("launch:limited-empty:create"),
          threadId: emptyThreadId,
          projectId,
          title: "Linked",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "agent",
          creationSource: "mcp",
          linkOrigin: {
            sessionId: "mcp-session:linked",
            label: "Linked laptop",
            access: "auto-accept-edits",
          },
        });
        yield* launches.launch({
          ...launchInput({
            command: "launch:limited-empty",
            thread: emptyThreadId,
            message: "Start",
            workspace: { type: "worktree", baseRef: "main", branch: "feature/limited-empty" },
          }),
          reuseExistingThread: true,
        });
        const reused = yield* preparationSettled(emptyThreadId);
        assert.equal(reused.runs[0]?.status, "failed");
        assert.isNull(reused.thread.worktreePath);
        assert.equal(yield* ran, "");

        const full = yield* launch("full", "full-access");
        assert.equal(full.runs[0]?.status, "starting");
        assert.equal(yield* ran, "create\n");
      }),
    ),
);

it.live(
  "an agent's launch runs a project's approved layout command only when the thread that asked is in Full access",
  () =>
    withLayoutProject(({ ran }) =>
      Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const asker = Effect.fnUntraced(function* (
          name: string,
          runtimeMode: "full-access" | "auto",
        ) {
          const threadId = ThreadId.make(`thread:asker-${name}`);
          yield* threads.dispatch({
            type: "thread.create",
            commandId: CommandId.make(`asker:${name}`),
            threadId,
            projectId,
            title: "Asker",
            modelSelection,
            runtimeMode,
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
          });
          return threadId;
        });
        const launch = Effect.fnUntraced(function* (
          name: string,
          runtimeMode: "full-access" | "auto",
          senderThreadId?: ThreadId,
        ) {
          const input = launchInput({
            command: `launch:${name}`,
            thread: `thread:${name}`,
            message: "Start",
            workspace: { type: "worktree", baseRef: "main", branch: `feature/${name}` },
          });
          const launched = yield* launches.launch({
            ...input,
            runtimeMode,
            initialMessage: {
              ...input.initialMessage!,
              ...(senderThreadId === undefined ? {} : { senderThreadId }),
            },
            createdBy: "agent",
            creationSource: "mcp",
          });
          return yield* preparationSettled(launched.threadId);
        });

        // No thread asked, so the new thread's own modes stand in for whoever did.
        const unnamed = yield* launch("unnamed", "auto");
        assert.equal(unnamed.runs[0]?.status, "failed");
        assert.isNull(unnamed.thread.worktreePath);
        assert.equal(yield* ran, "");

        // The thread that asked decides, whatever modes it gave the new one.
        const below = yield* launch("below", "full-access", yield* asker("below", "auto"));
        assert.equal(below.runs[0]?.status, "failed");
        assert.equal(yield* ran, "");

        // Preparing the run again is still that thread's request.
        yield* launches.retryPreparation({
          commandId: CommandId.make("launch:below:retry"),
          threadId: below.thread.id,
          runId: below.runs[0]!.id,
        });
        yield* threads.streamStoredEventsFrom({ threadId: below.thread.id, afterSequence: 0 }).pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "run.updated" &&
              (stored.commandId?.endsWith(":release") === true ||
                stored.event.payload.status === "failed"),
          ),
          Stream.take(2),
          Stream.runDrain,
        );
        assert.equal(yield* ran, "");

        // A thread that asked and can no longer be read is not replaced by the new one.
        const gone = yield* launch("gone", "full-access", ThreadId.make("thread:asker-gone"));
        assert.equal(gone.runs[0]?.status, "failed");
        assert.equal(yield* ran, "");

        // A Full access thread may start a narrower one in a worktree.
        const above = yield* launch("above", "auto", yield* asker("above", "full-access"));
        assert.equal(above.runs[0]?.status, "starting");
        assert.equal(yield* ran, "create\n");
      }),
    ),
);

it.effect("drains a delayed branch rename before cancelled setup clears its workspace", () =>
  Effect.gen(function* () {
    const setupEntered = yield* Deferred.make<void>();
    const renameEntered = yield* Deferred.make<void>();
    const renameResume = yield* Deferred.make<void>();
    const renameInterrupted = yield* Ref.make(false);
    const harness = makeHarness({
      renameBranch: () =>
        Deferred.succeed(renameEntered, undefined).pipe(
          Effect.andThen(Deferred.await(renameResume)),
          Effect.as({ branch: "late-generated-branch" }),
          Effect.onInterrupt(() => Ref.set(renameInterrupted, true)),
        ),
      runSetup: () => Deferred.succeed(setupEntered, undefined).pipe(Effect.andThen(Effect.never)),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const input = launchInput({
        command: "launch:delayed-cancel-rename",
        thread: "thread:delayed-cancel-rename",
        message: "Start",
        workspace: { type: "worktree", baseRef: "main" },
      });
      const launched = yield* launches.launch(input);
      yield* Deferred.await(setupEntered);
      yield* Deferred.await(renameEntered);
      const cancellation = yield* tracker.cancel(launched.threadId).pipe(Effect.forkChild);
      yield* tracker.stream({ threadId: launched.threadId }).pipe(
        Stream.filter((snapshot) => snapshot?.phase === "cancelled"),
        Stream.runHead,
      );
      assert.equal(harness.removeWorktree.mock.calls.length, 0);
      yield* Deferred.succeed(renameResume, undefined);
      assert.isTrue(yield* Fiber.join(cancellation));
      const projection = yield* threads.getThreadProjection(launched.threadId);
      assert.isNull(projection.thread.worktreePath);
      assert.isNull(projection.thread.branch);
      assert.isFalse(yield* Ref.get(renameInterrupted));
      assert.equal(projection.runs[0]?.status, "failed");
      assert.equal(harness.removeWorktree.mock.calls.length, 1);
      assert.equal(harness.deleteLocalBranch.mock.calls[0]?.[0].refName, "late-generated-branch");
      assert.isEmpty(yield* outbox.listByCommandId(CommandId.make(`${input.commandId}:release`)));
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect(
  "prepares an accepted delegated destination once through the existing workspace pipeline",
  () =>
    Effect.gen(function* () {
      const harness = makeHarness({});
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const threadId = ThreadId.make("delegated-destination");
        yield* threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make("delegated-create"),
          threadId,
          projectId: otherProjectId,
          title: "Delegated destination",
          modelSelection,
          runtimeMode: "approval-required",
          interactionMode: "plan",
          branch: null,
          worktreePath: null,
          createdBy: "agent",
          creationSource: "mcp",
        });
        yield* threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("delegated-message"),
          threadId,
          messageId: MessageId.make("delegated-message"),
          text: "Destination task",
          attachments: [],
          modelSelection,
          dispatchMode: {
            type: "defer_start",
            workspaceStrategy: { type: "worktree", baseRef: "main" },
          },
          createdBy: "agent",
          creationSource: "mcp",
        });
        const before = yield* threads.getThreadProjection(threadId);
        const run = before.runs[0]!;
        const released = yield* threads.streamStoredEventsFrom({ afterSequence: 0 }).pipe(
          Stream.filter(
            (stored) =>
              stored.event.threadId === threadId &&
              stored.event.type === "run.updated" &&
              stored.event.payload.id === run.id &&
              stored.event.payload.status === "starting",
          ),
          Stream.runHead,
          Effect.forkChild,
        );
        const input = {
          commandId: CommandId.make("delegated-prepare"),
          threadId,
          runId: run.id,
          projectId: otherProjectId,
        };
        yield* Effect.all([launches.prepareRun(input), launches.prepareRun(input)], {
          concurrency: "unbounded",
        });
        yield* Fiber.join(released);
        assert.equal(harness.createWorktree.mock.calls.length, 1);
        // An agent's work below Full access leaves the project's setup script to a person.
        assert.equal(harness.runSetup.mock.calls.length, 0);
        const after = yield* threads.getThreadProjection(threadId);
        assert.equal(after.runs[0]!.status, "starting");
        assert.equal(after.thread.projectId, otherProjectId);
        assert.equal(after.thread.worktreePath, "/repo-worktrees/feature");
        assert.equal(after.thread.runtimeMode, "approval-required");
        assert.equal(after.thread.interactionMode, "plan");
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect.each([false, true])(
  "direct intake validates destination, prepares once on replay, and honors Stop during preparation: %s",
  (stopDuringPreparation) =>
    Effect.gen(function* () {
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const harness = makeHarness({
        otherWorkspaceRoot: "/destination",
        gitVcs: {
          listWorktreePaths: (cwd) => {
            assert.equal(cwd, "/destination");
            return Effect.succeed(["/destination", "/destination-worktree"]);
          },
        },
        runSetup: () =>
          Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
            Effect.as({ status: "no-script" as const }),
          ),
      });
      yield* Effect.gen(function* () {
        const threads = yield* ThreadManagement.ThreadManagementService;
        const sql = yield* SqlClient.SqlClient;
        yield* sql`INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, default_thread_env_mode, created_at, updated_at)
        VALUES (${otherProjectId}, 'Destination', '/destination', '[]', 'local', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')`;
        const parentId = ThreadId.make("direct-parent");
        yield* threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make("direct-create"),
          threadId: parentId,
          projectId,
          title: "Parent",
          modelSelection,
          runtimeMode: "approval-required",
          interactionMode: "plan",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });
        yield* threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("direct-parent-work"),
          threadId: parentId,
          messageId: MessageId.make("direct-parent-work"),
          text: "Work",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const parent = yield* threads.getThreadProjection(parentId);
        const command = {
          type: "delegated_task.request" as const,
          commandId: CommandId.make("direct-delegate"),
          parentThreadId: parentId,
          parentRunId: parent.runs[0]!.id,
          parentNodeId: parent.runs[0]!.rootNodeId!,
          projectId: otherProjectId,
          workspaceStrategy: stopDuringPreparation
            ? { type: "worktree" as const, baseRef: "main" }
            : {
                type: "existing_worktree" as const,
                worktreePath: "/destination-worktree",
              },
          task: "Child work",
          modelSelection,
          runtimeMode: "approval-required" as const,
          interactionMode: "plan" as const,
          createdBy: "user" as const,
          creationSource: "web" as const,
        };
        const before = yield* sql<{
          count: number;
        }>`SELECT COUNT(*) AS count FROM projection_threads`;
        for (const invalid of [
          {
            ...command,
            commandId: CommandId.make("direct-unregistered"),
            workspaceStrategy: {
              type: "existing_worktree" as const,
              worktreePath: "/other-project-worktree",
            },
          },
          {
            ...command,
            commandId: CommandId.make("direct-missing"),
            projectId: ProjectId.make("missing"),
          },
        ]) {
          const failure = yield* dispatchIntakeCommand(invalid).pipe(Effect.flip);
          assert.equal(failure._tag, "OrchestratorMcpFailure");
          if (failure._tag === "OrchestratorMcpFailure")
            assert.equal(failure.code, "invalid_request");
          assert.deepEqual(
            yield* sql<{ count: number }>`SELECT COUNT(*) AS count FROM projection_threads`,
            before,
          );
          assert.lengthOf((yield* threads.getThreadProjection(parentId)).subagents, 0);
        }
        const result = yield* dispatchIntakeCommand(command);
        yield* Deferred.await(entered);
        const task = (yield* threads.getThreadProjection(parentId)).subagents[0]!;
        const childId = task.childThreadId!;
        assert.equal((yield* threads.getThreadProjection(childId)).runs[0]!.status, "preparing");
        assert.equal(harness.runSetup.mock.calls[0]![0].projectCwd, "/destination");
        assert.equal(
          harness.runSetup.mock.calls[0]![0].worktreePath,
          stopDuringPreparation ? "/repo-worktrees/feature" : "/destination-worktree",
        );
        const replay = yield* dispatchIntakeCommand(command);
        assert.equal(replay.sequence, result.sequence);
        assert.equal(harness.runSetup.mock.calls.length, 1);
        if (stopDuringPreparation) {
          const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
          const settled = yield* tracker.stream({ threadId: childId }).pipe(
            Stream.filter((snapshot) => snapshot !== null && snapshot.phase !== "running"),
            Stream.runHead,
            Effect.forkChild,
          );
          yield* threads.dispatch({
            type: "thread.stop",
            commandId: CommandId.make("direct-stop-preparing"),
            threadId: childId,
          });
          yield* Deferred.succeed(release, undefined);
          assert.isTrue(Option.isSome(yield* Fiber.join(settled)));
          const releaseReceipts = yield* sql<{
            status: string;
          }>`SELECT status FROM orchestration_command_receipts WHERE command_id LIKE 'direct-delegate:%:release'`;
          assert.deepEqual(releaseReceipts, [{ status: "rejected" }]);
          const stopped = yield* threads.getThreadProjection(childId);
          assert.equal(stopped.runs[0]!.status, "interrupted");
          assert.equal(harness.runSetup.mock.calls.length, 1);
          return;
        }
        const started = yield* threads.streamStoredEventsFrom({ afterSequence: 0 }).pipe(
          Stream.filter(
            (stored) =>
              stored.event.threadId === childId &&
              stored.event.type === "run.updated" &&
              stored.event.payload.status === "starting",
          ),
          Stream.runHead,
          Effect.forkChild,
        );
        yield* Deferred.succeed(release, undefined);
        assert.isTrue(Option.isSome(yield* Fiber.join(started)));
        const child = yield* threads.getThreadProjection(childId);
        assert.equal(child.thread.projectId, otherProjectId);
        assert.equal(child.thread.lineage.parentThreadId, parentId);
        assert.equal(child.thread.runtimeMode, "approval-required");
        assert.equal(child.thread.interactionMode, "plan");
        yield* threads.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("direct-stop"),
          threadId: childId,
        });
        assert.equal((yield* threads.getThreadProjection(childId)).runs[0]!.status, "interrupted");
      }).pipe(
        Effect.provide(
          harness.layer.pipe(
            Layer.provideMerge(
              Layer.mergeAll(
                ProjectStore.layer,
                ServerConfig.layerTest(process.cwd(), { prefix: "t3-delegated-intake-" }).pipe(
                  Layer.provideMerge(
                    Layer.merge(
                      Layer.merge(NodeServices.layer, NodeCrypto.layer),
                      DocumentText.layer.pipe(
                        Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
                      ),
                    ),
                  ),
                ),
              ).pipe(Layer.provide(harness.layer)),
            ),
          ),
        ),
      );
    }),
);

registerPromachosLaunchTests({ makeHarness, launchInput, modelSelection });

it.effect.each([
  { threadMode: "new_thread", access: "full-access" },
  { threadMode: "continue", access: "full-access" },
  { threadMode: "fresh_session", access: "full-access" },
  { threadMode: "continue", access: "auto" },
] as const)(
  "peer schedules retain origin through persistence, edits and restarted real launches: $threadMode ($access)",
  ({ threadMode, access }) => {
    const h = makeHarness();
    const schedulerDeps = Layer.mergeAll(
      ManagedPolicy.layerTest().pipe(Layer.provide(NodeCrypto.layer)),
      h.layer,
      NodeCrypto.layer,
      Scheduler.layer,
      Layer.mock(SecretRequests.SecretRequests)({}),
    );
    const tasksLayer = ScheduledTasks.layer.pipe(
      Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
      Layer.provideMerge(schedulerDeps),
    );
    const mcp = OrchestratorMcp.layer.pipe(
      Layer.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-launch-mcp-" }).pipe(
          Layer.provide(NodeServices.layer),
        ),
      ),
      Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
      Layer.provideMerge(
        Layer.mergeAll(
          tasksLayer,
          Layer.merge(NodeServices.layer, NodeCrypto.layer),
          Layer.mock(GitVcsDriver.GitVcsDriver)({
            resolvePrimaryRemoteName: () => Effect.succeed("origin"),
            resolveDefaultBranchName: () => Effect.succeed("main"),
            resolveCommit: () => Effect.succeed({ commitSha: "abc" }),
          }),
          Layer.mock(RemoteDelegation.RemoteDelegation)({}),
          Layer.mock(LaunchNotices.LaunchNotices)({}),
        ),
      ),
    );
    return Effect.gen(function* () {
      const origin = { sessionId: "peer-schedule", label: "Peer", access };
      const scope: Invocation.McpInvocationScope = {
        environmentId: EnvironmentId.make("destination"),
        thread: undefined,
        client: { ...origin, linked: true },
        capabilities: new Set(["orchestration"]),
        requestNamespace: "peer-schedule",
        issuedAt: 1,
      };
      const tools = yield* OrchestratorMcp.OrchestratorMcpService;
      const created = yield* tools.scheduleTask(scope, {
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        projectId,
        prompt: "Do linked work",
        enabled: false,
        schedule: { type: "interval", everyMs: 60_000 },
        bindToCurrentThread: false,
        clientRequestId: "peer-timer",
      });
      const tasks = yield* ScheduledTasks.ScheduledTaskService;
      const stored = (yield* tasks.list()).tasks.find(
        (task) => task.id === created.scheduledTaskId,
      )!;
      assert.deepStrictEqual(stored.linkOrigin, origin);
      const { linkOrigin: _origin, ...form } = stored;
      const edited = yield* tasks.upsert({
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        ...form,
        requireExisting: true,
        title: "UI edit without ownership fields",
        threadMode,
      });
      assert.deepStrictEqual(edited.task.linkOrigin, origin);
      assert.strictEqual(edited.task.threadMode, threadMode);
      const foreign = { ...scope, client: { ...scope.client!, sessionId: "another-peer" } };
      const update = tools.updateScheduledTask(foreign, {
        scheduledTaskId: stored.id,
        prompt: "Foreign",
      });
      const remove = tools.deleteScheduledTask(foreign, { scheduledTaskId: stored.id });
      if (access === "full-access") {
        yield* update;
        assert.strictEqual((yield* tasks.list()).tasks[0]!.prompt, "Foreign");
      } else {
        assert.strictEqual((yield* update.pipe(Effect.flip)).code, "capability_denied");
        assert.strictEqual((yield* remove.pipe(Effect.flip)).code, "capability_denied");
      }
      const persistedServices = yield* Effect.context<Layer.Success<typeof schedulerDeps>>();
      // A fresh service reads durable origin, rather than relying on the creating request's context.
      yield* Effect.gen(function* () {
        const restarted = yield* ScheduledTasks.ScheduledTaskService;
        assert.deepStrictEqual((yield* restarted.list()).tasks[0]!.linkOrigin, origin);
        const run = yield* restarted.runNow({ id: stored.id });
        assert.strictEqual(run.task.lastRunStatus, "succeeded");
        assert.isNotNull(run.threadId);
        assert.strictEqual(run.task.threadId, threadMode === "new_thread" ? null : run.threadId);
        yield* TestClock.adjust(Duration.seconds(1));
        const repeated = yield* restarted.runNow({ id: stored.id });
        assert.strictEqual(repeated.task.lastRunStatus, "succeeded");
        assert.isNotNull(repeated.threadId);
        assert.strictEqual(repeated.threadId === run.threadId, threadMode !== "new_thread");
        const threads = yield* ThreadManagement.ThreadManagementService;
        const projection = yield* threads.getThreadProjection(repeated.threadId!);
        assert.deepStrictEqual(projection.thread.linkOrigin, origin);
        assert.strictEqual(
          projection.runs.at(-1)?.freshContext ?? false,
          threadMode === "fresh_session",
        );
      }).pipe(
        Effect.provide(
          ScheduledTasks.layer.pipe(
            Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
            Layer.provide(Layer.succeedContext(persistedServices)),
          ),
        ),
      );
      const threads = yield* ThreadManagement.ThreadManagementService;
      const child = (yield* threads.listProjectThreads({ projectId, includeSubagents: false }))[0]!;
      const shell = yield* threads.getThreadShell(child.id);
      assert.isNotNull(shell);
      if (shell === null) return;
      assert.deepStrictEqual(shell.linkOrigin, origin);
      const childScope: Invocation.McpInvocationScope = {
        ...scope,
        client: undefined,
        thread: {
          threadId: shell.id,
          providerInstanceId: modelSelection.instanceId,
          providerSessionId: "scheduled-agent",
        },
      };
      const context = { scope: childScope, caller: shell, limits: shell };
      if (access === "full-access") {
        yield* assertSameLink(context, { linkOrigin: undefined });
        yield* assertNotLinked(context, "change projects");
      } else {
        assert.strictEqual(
          (yield* assertSameLink(context, { linkOrigin: undefined }).pipe(Effect.flip)).code,
          "capability_denied",
        );
        assert.strictEqual(
          (yield* assertNotLinked(context, "change projects").pipe(Effect.flip)).code,
          "capability_denied",
        );
        const denial = yield* Effect.gen(function* () {
          const forwarding = yield* PeerForwarding.PeerForwarding;
          return yield* forwarding.call(
            childScope,
            OrchestratorToolkit.tools.t3_thread_list,
            EnvironmentId.make("third-machine"),
            {},
          );
        }).pipe(
          Effect.provide(
            PeerForwarding.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Layer.succeedContext(persistedServices),
                  Layer.mock(PeerLinks.PeerLinks)({
                    get: () => Effect.die("Must not use onward links"),
                  }),
                  Layer.mock(ServerEnvironment.ServerEnvironment)({}),
                  Layer.mock(PeerMcpClient.PeerMcpClient)({
                    call: () => Effect.die("Must not reach another peer"),
                  }),
                ),
              ),
            ),
          ),
          Effect.provideService(Invocation.McpInvocationContext, childScope),
          Effect.flip,
        );
        if (denial._tag !== "OrchestratorMcpFailure") return yield* Effect.die(denial);
        assert.strictEqual(denial.code, "capability_denied");
      }
      const userThread = yield* (yield* ThreadLaunch.ThreadLaunchService).launch(
        launchInput({ command: "user-thread", thread: "user-thread" }),
      );
      const rebind = tasks.upsert({
        ...form,
        threadMode: "continue",
        threadId: userThread.threadId,
        requireExisting: true,
      });
      if (access === "full-access") {
        assert.strictEqual((yield* rebind).task.threadId, userThread.threadId);
        yield* remove;
        assert.isEmpty((yield* tasks.list()).tasks);
        return;
      }
      const rebound = yield* rebind.pipe(Effect.flip);
      assert.include(rebound.message, "own link");
      // A binding changed outside the service is checked again at execution.
      const sql = yield* SqlClient.SqlClient;
      yield* sql`UPDATE scheduled_tasks SET thread_id = ${userThread.threadId} WHERE task_id = ${stored.id}`;
      const refused = yield* tasks.runNow({ id: stored.id }).pipe(Effect.flip);
      if (!isTaskError(refused)) return yield* Effect.die(refused);
      assert.include(refused.message, "own link");
      const untouched = yield* threads.getThreadProjection(userThread.threadId);
      assert.deepStrictEqual(untouched.messages, []);
    }).pipe(Effect.provide(mcp));
  },
);

it.effect(
  "bare launch resolves in the provisioned worktree before creating a thread and persists only hashes",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const root = yield* fs.makeTempDirectoryScoped().pipe(Effect.flatMap(fs.realPath));
      yield* fs.writeFileString(`${root}/input.txt`, "only named input");
      const h = makeHarness({
        bare: true,
        createWorktree: (input) =>
          Effect.succeed({
            worktree: { path: root, refName: input.newRefName, headSha: "abc" },
          } as never),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const input = {
          ...launchInput({
            command: "bare-final-cwd",
            thread: "thread:bare-final-cwd",
            workspace: { type: "worktree", baseRef: "main", branch: "bare-final" },
          }),
          runtimeMode: "approval-required" as const,
          bareReadGrant: { type: "roots" as const, roots: [] },
          bare: { additions: [{ type: "file" as const, path: `${root}/input.txt` }] },
        };
        const result = yield* launches.launch(input);
        expect(result.projection.thread.bare?.nativeHomeOwnerThreadId).toBe(result.threadId);
        expect(result.projection.thread.bare?.additions[0]).toMatchObject({
          type: "file",
          path: `${root}/input.txt`,
          byteCount: 16,
        });
        expect(result.projection.thread.worktreePath).toBe(root);
        expect(result.projection.thread.runtimeMode).toBe("approval-required");
        expect(result.projection.thread.bare?.additions[0]).not.toHaveProperty("body");
        expect(h.createWorktree).toHaveBeenCalledTimes(1);
        yield* fs.writeFileString(`${root}/input.txt`, "Changed after acceptance");
        const replay = yield* launches.launch(input);
        expect(replay.projection.thread.bare).toEqual(result.projection.thread.bare);
        expect(h.createWorktree).toHaveBeenCalledTimes(1);
      }).pipe(Effect.provide(h.layer));
    }).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, NodeCrypto.layer),
          DocumentText.layer.pipe(Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
        ),
      ),
    ),
);

it.effect("bare launch persists selected t3-code tools through replay", () => {
  const h = makeHarness({ bare: true });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const input = {
      ...launchInput({ command: "bare-selected-tools", thread: "thread:bare-selected-tools" }),
      bare: {
        additions: [
          { type: "mcp" as const, server: "t3-code", tool: "preview_open" },
          { type: "mcp" as const, server: "t3-code", tool: "mcp__t3-code__preview_snapshot" },
        ],
      },
    };
    const result = yield* launches.launch(input);
    expect(result.projection.thread.bare?.additions).toEqual([
      { type: "mcp", server: "t3-code", tool: "preview_open" },
      { type: "mcp", server: "t3-code", tool: "preview_snapshot" },
    ]);
    expect((yield* launches.launch(input)).projection.thread.bare).toEqual(
      result.projection.thread.bare,
    );
  }).pipe(Effect.provide(h.layer));
});

it.effect(
  "invalid bare additions and native imports create no thread and normal launches stay normal",
  () => {
    const h = makeHarness({ bare: true });
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const rejected = yield* launches
        .launch({
          ...launchInput({ command: "bare-unsupported", thread: "thread:bare-unsupported" }),
          bare: { additions: [{ type: "plugin", name: "not-attached" }] },
        })
        .pipe(Effect.flip);
      expect(rejected.cause).toMatchObject({ reason: expect.stringContaining("not supported") });
      expect(
        yield* (yield* ThreadManagement.ThreadManagementService).listProjectThreads({
          projectId,
          includeSubagents: true,
        }),
      ).toHaveLength(0);
      const imported = yield* launches
        .launch({
          ...launchInput({ command: "bare-import", thread: "thread:bare-import" }),
          bare: {},
          importedNativeThread: {
            ref: {
              driver: ProviderDriverKind.make("codex"),
              nativeId: "existing",
              strength: "strong",
            },
          },
        })
        .pipe(Effect.flip);
      expect(String(imported.cause)).toContain("import");
      const normal = yield* launches.launch(
        launchInput({ command: "normal-after-bare", thread: "thread:normal-after-bare" }),
      );
      expect(normal.projection.thread).not.toHaveProperty("bare");
    }).pipe(Effect.provide(h.layer));
  },
);

it.effect.each([
  { name: "a UUID", key: "6f1c2d3e-4b5a-4c6d-8e7f-0a1b2c3d4e5f" },
  { name: "the longest reserved-character", key: ":".repeat(256) },
])(
  "MCP thread ids for $name key stay route-sized at any depth and retries keep the first thread",
  ({ key }) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const root = yield* fs.makeTempDirectoryScoped();
      const h = makeHarness({
        bare: true,
        providers: [
          {
            instanceId: modelSelection.instanceId,
            driver: ProviderDriverKind.make("codex"),
            enabled: true,
            installed: true,
            version: "test",
            checkedAt: "2026-10-14T00:00:00Z",
            slashCommands: [],
            skills: [],
            status: "ready",
            auth: { status: "authenticated" },
            models: [
              { slug: modelSelection.model, name: "Test", isCustom: false, capabilities: null },
            ],
          },
        ],
      });
      const mcp = OrchestratorMcpService.layer.pipe(
        Layer.provide(
          ServerConfig.layerTest(process.cwd(), { prefix: "t3-launch-mcp-" }).pipe(
            Layer.provide(NodeServices.layer),
          ),
        ),
        Layer.provide(
          Layer.mergeAll(
            h.layer,
            h.bareLayer,
            NodeCrypto.layer,
            Layer.mock(RemoteDelegation.RemoteDelegation)({}),
            Layer.mock(LaunchNotices.LaunchNotices)({}),
            Layer.mock(ScheduledTasks.ScheduledTaskService)({}),
            Layer.mock(SecretRequests.SecretRequests)({}),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const threads = yield* ThreadManagement.ThreadManagementService;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        const sql = yield* SqlClient.SqlClient;
        yield* sql`INSERT INTO projection_projects (project_id,title,workspace_root,scripts_json,created_at,updated_at)
        VALUES (${projectId},${project.title},${root},'[]',${project.createdAt},${project.updatedAt})`;
        const rootId = ThreadId.make("mcp:depth:root");
        yield* threads.dispatch({
          ...launchInput({ command: "mcp:depth:create-root", thread: rootId }),
          type: "thread.create",
          branch: null,
          worktreePath: root,
        });
        const scopeFor = (threadId: ThreadId): Invocation.McpInvocationScope => ({
          environmentId: EnvironmentId.make("depth:mcp"),
          requestNamespace: "depth:mcp",
          thread: {
            threadId,
            providerInstanceId: modelSelection.instanceId,
            providerSessionId: `session:${threadId}`,
          },
          capabilities: new Set(["orchestration"]),
          client: undefined,
          issuedAt: 1,
        });
        const start = (threadId: ThreadId) =>
          threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`mcp:depth:start:${threadId}`),
            threadId,
            messageId: MessageId.make(`mcp:depth:input:${threadId}`),
            text: "Delegate deeper",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
            purposeIntent: {
              version: 1,
              intent: {
                type: "reference",
                reference: {
                  host: "github.com",
                  repository: "example/repo",
                  kind: "issue",
                  number: 1,
                },
              },
            },
          });
        let parentId = rootId;
        for (let depth = 1; depth <= 8; depth++) {
          yield* start(parentId);
          const intent = {
            task: `Depth ${depth}`,
            role: "implementation" as const,
            clientRequestId: key,
            target: { providerInstanceId: modelSelection.instanceId, model: modelSelection.model },
          };
          const delegated = yield* service.delegateTask(scopeFor(parentId), intent);
          const childId = delegated.childThreadId!;
          expect(encodeURIComponent(childId).length).toBeLessThan(512);
          expect((yield* service.delegateTask(scopeFor(parentId), intent)).childThreadId).toBe(
            childId,
          );
          parentId = childId;
        }

        yield* start(parentId);
        const deep = scopeFor(parentId);
        const batch = { clientRequestId: key, threads: [{ title: "Deep batch" }] };
        const created = (yield* service.createThreads(deep, batch)).threads[0]!.threadId;
        expect(encodeURIComponent(created).length).toBeLessThan(512);
        expect((yield* service.createThreads(deep, batch)).threads[0]!.threadId).toBe(created);

        // A thread created before ids were bounded keeps its stored id on retry.
        const namespace = encodeURIComponent(`thread:${deep.environmentId}:${parentId}`);
        const legacyKey = "accepted-before-bound-".repeat(8);
        const legacyThreadId = `thread:mcp:${namespace}:${legacyKey}:0`;
        expect(encodeURIComponent(legacyThreadId).length).toBeGreaterThan(256);
        yield* threads.dispatch({
          ...launchInput({
            command: `command:mcp:${namespace}:create-thread:${legacyKey}:0`,
            thread: legacyThreadId,
          }),
          type: "thread.create",
          branch: null,
          worktreePath: root,
        });
        const retried = yield* service.createThreads(deep, {
          clientRequestId: legacyKey,
          threads: [{ title: "Deep batch" }],
        });
        expect(retried.threads[0]!.threadId).toBe(legacyThreadId);
      }).pipe(Effect.provide(Layer.merge(h.layer, mcp)));
    }).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, NodeCrypto.layer),
          DocumentText.layer.pipe(Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
        ),
      ),
    ),
);

it.effect.each(["full-access", "approval-required"] as const)(
  "MCP delegate and batch launches retain bare intent and the %s caller ceiling",
  (mode) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const root = yield* fs.makeTempDirectoryScoped();
      yield* fs.writeFileString(`${root}/named.txt`, "Named body");
      const h = makeHarness({
        bare: true,
        providers: [
          {
            instanceId: modelSelection.instanceId,
            driver: ProviderDriverKind.make("codex"),
            enabled: true,
            installed: true,
            version: "test",
            checkedAt: "2026-10-14T00:00:00Z",
            slashCommands: [],
            skills: [],
            status: "ready",
            auth: { status: "authenticated" },
            models: [
              { slug: modelSelection.model, name: "Test", isCustom: false, capabilities: null },
            ],
          },
        ],
      });
      const mcp = OrchestratorMcpService.layer.pipe(
        Layer.provide(
          ServerConfig.layerTest(process.cwd(), { prefix: "t3-launch-mcp-" }).pipe(
            Layer.provide(NodeServices.layer),
          ),
        ),
        Layer.provide(
          Layer.mergeAll(
            h.layer,
            h.bareLayer,
            NodeCrypto.layer,
            Layer.mock(RemoteDelegation.RemoteDelegation)({}),
            Layer.mock(LaunchNotices.LaunchNotices)({}),
            Layer.mock(ScheduledTasks.ScheduledTaskService)({}),
            Layer.mock(SecretRequests.SecretRequests)({}),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const threads = yield* ThreadManagement.ThreadManagementService;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        const parentId = ThreadId.make("bare:mcp:parent");
        const sql = yield* SqlClient.SqlClient;
        yield* sql`INSERT INTO projection_projects (project_id,title,workspace_root,scripts_json,created_at,updated_at)
        VALUES (${projectId},${project.title},${project.workspaceRoot},'[]',${project.createdAt},${project.updatedAt})`;
        yield* threads.dispatch({
          ...launchInput({ command: "mcp:create-parent", thread: parentId }),
          type: "thread.create",
          bare: { additions: [] },
          runtimeMode: mode,
          branch: null,
          worktreePath: root,
        });
        yield* threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("mcp:start-parent"),
          threadId: parentId,
          messageId: MessageId.make("mcp:parent-input"),
          text: "Launch children",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
          purposeIntent: {
            version: 1,
            intent: {
              type: "reference",
              reference: {
                host: "github.com",
                repository: "example/repo",
                kind: "issue",
                number: 1,
              },
            },
          },
        });
        const scope: Invocation.McpInvocationScope = {
          environmentId: EnvironmentId.make("bare:mcp"),
          requestNamespace: "bare:mcp",
          thread: {
            threadId: parentId,
            providerInstanceId: modelSelection.instanceId,
            providerSessionId: "parent-session",
          },
          capabilities: new Set(["orchestration"]),
          client: undefined,
          issuedAt: 1,
        };
        const bare = { additions: [{ type: "file" as const, path: `${root}/named.txt` }] };
        const intent = {
          task: "Only the caller task",
          role: "implementation" as const,
          bare,
          clientRequestId: "bare-delegate",
          target: { providerInstanceId: modelSelection.instanceId, model: modelSelection.model },
        };
        const delegated = yield* service.delegateTask(scope, intent);
        assert.isNotNull(delegated.childThreadId);
        const child = yield* threads.getThreadProjection(delegated.childThreadId!);
        expect(child.thread.bare?.nativeHomeOwnerThreadId).toBe(child.thread.id);
        expect(child.thread.bare?.nativeHomeOwnerThreadId).not.toBe(parentId);
        expect(child.thread.runtimeMode).toBe(mode);
        expect(child.thread.bare?.additions[0]).toMatchObject({ type: "file", byteCount: 10 });
        expect(child.messages[0]?.text).toBe(intent.task);
        const batchInput = {
          clientRequestId: "bare-batch",
          threads: [{ bare, prompt: "Batch task" }, { prompt: "Ordinary task" }],
        };
        const batch = yield* service.createThreads(scope, batchInput);
        const bareBatch = yield* threads.getThreadProjection(batch.threads[0]!.threadId);
        const normalBatch = yield* threads.getThreadProjection(batch.threads[1]!.threadId);
        expect(bareBatch.thread.bare?.additions).toEqual(child.thread.bare?.additions);
        expect(bareBatch.thread.bare?.nativeHomeOwnerThreadId).toBe(bareBatch.thread.id);
        expect(bareBatch.thread.bare?.nativeHomeOwnerThreadId).not.toBe(
          child.thread.bare?.nativeHomeOwnerThreadId,
        );
        expect(bareBatch.thread.runtimeMode).toBe(mode);
        expect(bareBatch.messages[0]?.text).toBe("Batch task");
        expect(normalBatch.thread).not.toHaveProperty("bare");
        yield* fs.writeFileString(`${root}/named.txt`, "Changed after acceptance");
        expect((yield* service.delegateTask(scope, intent)).taskId).toBe(delegated.taskId);
        expect((yield* service.createThreads(scope, batchInput)).threads[0]!.threadId).toBe(
          bareBatch.thread.id,
        );
        expect((yield* threads.getThreadProjection(child.thread.id)).thread.bare).toEqual(
          child.thread.bare,
        );
      }).pipe(Effect.provide(Layer.merge(h.layer, mcp)));
    }).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, NodeCrypto.layer),
          DocumentText.layer.pipe(Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
        ),
      ),
    ),
);

it.effect(
  "an agent's launch with a purpose stays snoozed with its group until a person writes",
  () => {
    const h = makeHarness({
      serverSettings: { threadGroupsEnabled: true },
      providers: [
        {
          instanceId: modelSelection.instanceId,
          driver: ProviderDriverKind.make("codex"),
          enabled: true,
          installed: true,
          version: "test",
          checkedAt: "2026-10-14T00:00:00Z",
          slashCommands: [],
          skills: [],
          status: "ready",
          auth: { status: "authenticated" },
          models: [
            { slug: modelSelection.model, name: "Test", isCustom: false, capabilities: null },
          ],
        },
      ],
    });
    const mcp = OrchestratorMcpService.layer.pipe(
      Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-launch-snoozed-" })),
      Layer.provide(
        Layer.mergeAll(
          h.layer,
          h.bareLayer,
          Layer.mock(RemoteDelegation.RemoteDelegation)({}),
          Layer.mock(LaunchNotices.LaunchNotices)({}),
          Layer.mock(ScheduledTasks.ScheduledTaskService)({}),
          Layer.mock(SecretRequests.SecretRequests)({}),
        ),
      ),
    );
    return Effect.gen(function* () {
      const threads = yield* ThreadManagement.ThreadManagementService;
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      const sql = yield* SqlClient.SqlClient;
      yield* sql`INSERT INTO projection_projects (project_id,title,workspace_root,scripts_json,created_at,updated_at)
      VALUES (${projectId},${project.title},${project.workspaceRoot},'[]',${project.createdAt},${project.updatedAt})`;
      const parentId = ThreadId.make("snoozed:parent");
      const { projection: parent } = yield* launches.launch(
        launchInput({ command: "snoozed:parent", thread: parentId, message: "Split the work" }),
      );
      const snoozedUntil = "2099-07-25T09:00:00.000Z";
      yield* sql`UPDATE orchestration_v2_projection_threads
      SET payload_json = json_set(payload_json, '$.snoozedUntil', ${snoozedUntil}, '$.snoozedAt', ${project.createdAt})
      WHERE thread_id = ${parentId}`;
      const purposeIntent = { version: 1, intent: { type: "unscoped" } } as const;
      const launched = yield* launches.launch({
        ...launchInput({ command: "snoozed:child", thread: "snoozed:child", message: "Start" }),
        createdBy: "agent",
        creationSource: "mcp",
        launchedFrom: { threadId: parentId },
        purposeIntent,
      });
      const batch = yield* service.createThreads(
        {
          environmentId: EnvironmentId.make("snoozed"),
          requestNamespace: "snoozed",
          thread: {
            threadId: parentId,
            providerInstanceId: modelSelection.instanceId,
            providerSessionId: "parent-session",
          },
          capabilities: new Set(["orchestration"]),
          client: undefined,
          issuedAt: 1,
        },
        { clientRequestId: "snoozed-batch", threads: [{ prompt: "Start too", purposeIntent }] },
      );
      const until = (threadId: ThreadId) =>
        threads.getThreadProjection(threadId).pipe(
          Effect.map(({ thread, runs }) => ({
            grouped: thread.group != null,
            runs: runs.length,
            snoozedUntil:
              thread.snoozedUntil == null ? null : DateTime.formatIso(thread.snoozedUntil),
          })),
        );
      assert.lengthOf(parent.runs, 1);
      for (const threadId of [launched.threadId, batch.threads[0]!.threadId]) {
        assert.deepEqual(yield* until(threadId), { grouped: true, runs: 1, snoozedUntil });
      }
      yield* threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("snoozed:person"),
        threadId: launched.threadId,
        messageId: MessageId.make("snoozed:person"),
        text: "How is it going?",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
      });
      assert.isNull((yield* until(launched.threadId)).snoozedUntil);
    }).pipe(
      Effect.provide(
        Layer.merge(h.layer, mcp).pipe(
          Layer.provideMerge(DocumentText.layer),
          Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    );
  },
);

const encodeToolPolicyProjection = Schema.encodeEffect(
  Schema.fromJsonString(OrchestrationV2ThreadProjectionJson),
);

it.effect(
  "restricted launch persists only the allowlist and private config reference, rejects other drivers, and rotates one thread independently",
  () => {
    const h = makeHarness({
      adapters: [{ ...adapter, driver: ProviderDriverKind.make("claudeAgent") }],
    });
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const tools = {
        allow: ["mcp:outreach:read_venue", "mcp:outreach:submit_result"],
        mcpServers: {
          outreach: {
            type: "http" as const,
            url: "http://localhost/outreach",
            headers: { Authorization: "test-venue-secret" },
          },
        },
      };
      const firstInput = {
        ...launchInput({ command: "restricted-one", thread: "restricted-one" }),
        tools,
      };
      const first = yield* launches.launch(firstInput);
      const second = yield* launches.launch({
        ...launchInput({ command: "restricted-two", thread: "restricted-two" }),
        tools,
      });
      expect(first.projection.thread.tools?.allow).toEqual(tools.allow);
      expect(first.projection.thread.tools?.mcpConfigId).toBeDefined();
      expect(first.projection.thread.tools?.mcpConfigId).not.toEqual(
        second.projection.thread.tools?.mcpConfigId,
      );
      const encoded = yield* encodeToolPolicyProjection(first.projection);
      expect(encoded).not.toContain("test-venue-secret");
      expect(encoded).not.toContain("localhost/outreach");
      const replay = yield* launches.replayOrLaunch(
        { ...firstInput, tools: { ...tools, allow: [...tools.allow] } },
        Effect.die("must replay"),
      );
      expect(replay.threadId).toBe(first.threadId);
      yield* launches
        .replayOrLaunch({ ...firstInput, tools: { allow: ["Bash"] } }, Effect.die("must reject"))
        .pipe(Effect.flip);
      yield* launches.configureMcp({ threadId: first.threadId, servers: {} });
      const threads = yield* ThreadManagement.ThreadManagementService;
      const updated = yield* threads.getThreadRecords(first.threadId, []);
      const untouched = yield* threads.getThreadRecords(second.threadId, []);
      expect(updated.thread.tools?.allow).toEqual(tools.allow);
      expect(updated.thread.tools?.mcpConfigId).not.toEqual(
        first.projection.thread.tools?.mcpConfigId,
      );
      expect(untouched.thread.tools).toEqual(second.projection.thread.tools);
      yield* threads
        .dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("restricted-lower-mode"),
          threadId: first.threadId,
          runtimeMode: "approval-required",
        })
        .pipe(Effect.flip);
      yield* threads
        .dispatch({
          type: "thread.interaction-mode.set",
          commandId: CommandId.make("restricted-plan-mode"),
          threadId: first.threadId,
          interactionMode: "plan",
        })
        .pipe(Effect.flip);
      const admitted = yield* threads.getThreadRecords(first.threadId, []);
      expect(admitted.thread.runtimeMode).toBe("full-access");
      expect(admitted.thread.interactionMode).toBe("default");
      yield* threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("restricted-busy"),
        threadId: second.threadId,
        messageId: MessageId.make("restricted-busy"),
        text: "Stay active",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "agent",
        creationSource: "mcp",
      });
      const busy = yield* launches
        .configureMcp({ threadId: second.threadId, servers: {} })
        .pipe(Effect.flip);
      expect(busy.message).toContain("idle restricted thread");
    }).pipe(Effect.provide(h.layer));
  },
);

it.effect(
  "tool allowlists reject providers without proven native enforcement before creating a thread",
  () => {
    const h = makeHarness();
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const error = yield* launches
        .launch({
          ...launchInput({ command: "reject-tools", thread: "reject-tools" }),
          tools: { allow: [] },
        })
        .pipe(Effect.flip);
      expect(error.cause).toMatchObject({
        reason: expect.stringContaining("not supported on codex"),
      });
      expect(error.message).toContain("not supported on codex");
      const threads = yield* ThreadManagement.ThreadManagementService;
      expect(yield* threads.listProjectThreads({ projectId, includeSubagents: true })).toHaveLength(
        0,
      );
    }).pipe(Effect.provide(h.layer));
  },
);

it.effect.each([
  { runtimeMode: "approval-required" as const, interactionMode: "default" as const },
  { runtimeMode: "auto-accept-edits" as const, interactionMode: "default" as const },
  { runtimeMode: "auto" as const, interactionMode: "default" as const },
  { runtimeMode: "full-access" as const, interactionMode: "plan" as const },
])("rejects restricted launches in unsupported modes: $runtimeMode/$interactionMode", (modes) => {
  const h = makeHarness({
    adapters: [{ ...adapter, driver: ProviderDriverKind.make("claudeAgent") }],
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const error = yield* launches
      .launch({
        ...launchInput({ command: "unsupported-mode", thread: "unsupported-mode" }),
        ...modes,
        tools: {
          allow: ["mcp:outreach:read_venue"],
          mcpServers: {
            outreach: { type: "http", url: "http://localhost/outreach" },
          },
        },
      })
      .pipe(Effect.flip);
    expect(error.message).toContain("full-access");
    expect(
      yield* (yield* ThreadManagement.ThreadManagementService).listProjectThreads({
        projectId,
        includeSubagents: true,
      }),
    ).toHaveLength(0);
  }).pipe(Effect.provide(h.layer));
});

it.effect(
  "configure379: registered keyed replay preserves a later private configuration and original receipt",
  () => {
    const h = makeHarness({
      adapters: [{ ...adapter, driver: ProviderDriverKind.make("claudeAgent") }],
    });
    const services = h.layer.pipe(
      Layer.provideMerge(RequestReceipts.layer.pipe(Layer.provide(h.layer))),
    );
    const registered = McpHttpServer.toolkitRegistration(
      ThreadMcpToolkit,
      ThreadMcpHandlers.layer,
    ).pipe(Layer.provideMerge(McpHttpServer.layerInProcessMcpServer), Layer.provideMerge(services));
    return Effect.scoped(
      Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const server = yield* McpServer.McpServer;
        const launched = yield* launches.launch({
          ...launchInput({ command: "configure379-launch", thread: "configure379-thread" }),
          tools: { allow: ["mcp:outreach:read_venue"] },
        });
        const scope: Invocation.McpInvocationScope = {
          environmentId: EnvironmentId.make("configure379"),
          requestNamespace: "configure379-client",
          issuedAt: 0,
          capabilities: new Set(["orchestration"]),
          thread: undefined,
          client: {
            sessionId: "configure379-client",
            label: "Test",
            access: "full-access",
            linked: false,
          },
        };
        const client = McpSchema.McpServerClient.of({
          clientId: 1,
          protocolVersion: "2025-06-18",
          clientCapabilities: {},
          clientInfo: { name: "configure379", version: "1" },
          initializePayload: {
            protocolVersion: "2025-06-18",
            capabilities: {},
            clientInfo: { name: "configure379", version: "1" },
          },
          getClient: Effect.die("unused"),
        });
        const servers = (label: string) => ({
          outreach: {
            type: "http" as const,
            url: `https://${label}.example.test/mcp`,
            headers: { Authorization: `synthetic-private-${label}` },
          },
        });
        const call = (key: string, label: string) =>
          server
            .callTool({
              name: "t3_thread_mcp_configure",
              arguments: {
                threadId: launched.threadId,
                servers: servers(label),
                clientRequestId: key,
              },
            })
            .pipe(
              Effect.provideService(Invocation.McpInvocationContext, scope),
              Effect.provideService(McpSchema.McpServerClient, client),
            );
        const first = yield* call("K", "a");
        expect(first.isError, JSON.stringify(first)).not.toBe(true);
        const configA = (yield* threads.getThreadRecords(launched.threadId, [])).thread.tools
          ?.mcpConfigId;
        const second = yield* call("L", "b");
        expect(second.isError, JSON.stringify(second)).not.toBe(true);
        const configB = (yield* threads.getThreadRecords(launched.threadId, [])).thread.tools
          ?.mcpConfigId;
        expect(configB).not.toBe(configA);
        const replay = yield* call("K", "a");
        expect(replay.isError, JSON.stringify(replay)).not.toBe(true);
        expect(replay.structuredContent).toEqual(first.structuredContent);
        expect(
          (yield* threads.getThreadRecords(launched.threadId, [])).thread.tools?.mcpConfigId,
        ).toBe(configB);
        const sql = yield* SqlClient.SqlClient;
        const receipts = yield* sql`SELECT * FROM mcp_request_receipts`;
        expect(JSON.stringify(receipts)).not.toContain("synthetic-private");
        expect(JSON.stringify(receipts)).not.toContain("example.test");
        expect(JSON.stringify(yield* call("K", "changed"))).toContain("invalid_request");
        expect(
          (yield* threads.getThreadRecords(launched.threadId, [])).thread.tools?.mcpConfigId,
        ).toBe(configB);
      }),
    ).pipe(Effect.provide(registered));
  },
);
