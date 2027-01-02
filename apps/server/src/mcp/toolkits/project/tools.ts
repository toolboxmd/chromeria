import { ThreadToolsRequest } from "@t3tools/contracts/threadTools";
import { BareLaunchRequest } from "@t3tools/contracts/bareLaunch";
import { PurposeIntent, ExecutionPurpose } from "@t3tools/contracts/executionPurpose";
import * as McpRouting from "../../McpRouting.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import { ProviderAdapterRegistryV2 } from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as SqlClient from "effect/sql/SqlClient";
import { PrismLane, PrismRole } from "@t3tools/contracts/prism";
import { McpAttachmentInput } from "../attachment/input.ts";
import {
  GitRefName,
  NonBlankString,
  NonNegativeInt,
  TrimmedNonEmptyString,
  ThreadId,
  RunId,
  ProjectId,
} from "@t3tools/contracts/baseSchemas";
import { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  OrchestrationV2DelegatedFrom,
  OrchestrationV2WorkflowOrigin,
  OrchestrationV2RunStatus,
} from "@t3tools/contracts/orchestrationV2";
import {
  clampedPositiveInt,
  OrchestratorMcpClientRequestId,
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
  OrchestratorMcpModelSelection,
  DELEGATED_LAUNCH_MESSAGE_MAX_LENGTH,
  OrchestratorMcpThreadImportInput,
  OrchestratorMcpThreadImportResult,
} from "@t3tools/contracts/orchestratorMcp";
import {
  PROJECT_TRACKED_FOLDERS_MAX,
  Project,
  ProjectCreatePayload,
  ProjectUpdatePayload,
} from "@t3tools/contracts/project";
import { RepositoryIdentity } from "@t3tools/contracts/environment";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { RuntimeMode, ProviderInteractionMode } from "@t3tools/contracts/providerPolicy";
import {
  SourceControlCloneRepositoryInput,
  SourceControlCloneRepositoryResult,
} from "@t3tools/contracts/sourceControl";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as DocumentText from "../../../provider/DocumentText.ts";
import * as ServerConfig from "../../../config.ts";
import * as ThreadImportService from "../../../orchestration-v2/ThreadImportService.ts";
import * as HandoffImport from "../../../peer/handoff/HandoffImport.ts";
import * as ThreadLaunchService from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Schema from "effect/Schema";
import * as Struct from "effect/Struct";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProjectCloneTracker from "../../../project/ProjectCloneTracker.ts";
import * as ManagedProjectFolders from "../../../project/ManagedProjectFolders.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as SourceControlRepositoryService from "../../../sourceControl/SourceControlRepositoryService.ts";
import * as GitVcsDriver from "../../../vcs/GitVcsDriver.ts";
import * as LaunchNotices from "../../LaunchNotices.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const shared = {
  success: Project,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ProjectService.ProjectService,
    ServerSettings.ServerSettingsService,
    SecureRandom.SecureRandom,
  ],
};
/**
 * A listed project. Clients outside a thread get every `Project` field. An agent's rows only
 * identify the project; `t3_project_read` returns the rest.
 */
const ProjectListRow = Schema.Struct({
  ...Project.fields,
  repositoryIdentity: Schema.optional(
    Schema.NullOr(RepositoryIdentity.mapFields(Struct.mapPick(["locator"], Schema.optional))),
  ),
  ...Struct.map(
    Struct.pick(Project.fields, [
      "defaultModelSelection",
      "scripts",
      "createdAt",
      "updatedAt",
      "deletedAt",
    ]),
    Schema.optional,
  ),
});
export type ProjectListRow = typeof ProjectListRow.Type;
const ProjectListTool = Tool.make("t3_project_list", {
  ...shared,
  description:
    "List projects, here or in a linked environment with `environmentId`. Pages can shift.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      environmentId: OrchestratorMcpEnvironmentTarget,
      cursor: Schema.optional(NonNegativeInt),
      limit: Schema.optional(clampedPositiveInt(100)),
    }),
  ),
  success: Schema.Struct({
    projects: Schema.Array(ProjectListRow),
    nextCursor: Schema.NullOr(NonNegativeInt),
  }),
  dependencies: [...shared.dependencies, PeerForwarding.PeerForwarding],
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
const ProjectReadTool = Tool.make("t3_project_read", {
  ...shared,
  description: "Read one project: workspace and saved scripts.",
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    projectId: ProjectId,
  }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
const ProjectCreateTool = Tool.make("t3_project_create", {
  ...shared,
  description:
    "Register a project folder. `createWorkspaceRootIfMissing` creates it; a registered folder is rejected. No `workspaceRoot`: makes a git repo from `title` with README, icon, first commit (`commitError` on failure; project still exists). Clone first with `t3_project_clone` if needed.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      ...ProjectCreatePayload.fields,
      workspaceRoot: Schema.optional(ProjectCreatePayload.fields.workspaceRoot),
      defaultModelSelection: Schema.optional(Schema.NullOr(OrchestratorMcpModelSelection)),
    }),
  ),
  success: Schema.Struct({ ...Project.fields, commitError: Schema.optional(Schema.String) }),
  dependencies: [...shared.dependencies, ManagedProjectFolders.ManagedProjectFolders],
}).annotate(Tool.Destructive, true);
const ProjectUpdateTool = Tool.make("t3_project_update", {
  ...shared,
  description: "Update one project's settings. Omitted fields are unchanged.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      projectId: ProjectId,
      ...ProjectUpdatePayload.fields,
      defaultModelSelection: Schema.optional(Schema.NullOr(OrchestratorMcpModelSelection)),
    }),
  ),
}).annotate(Tool.Destructive, true);
const ProjectDeleteTool = Tool.make("t3_project_delete", {
  ...shared,
  description: "Delete one project. Nonempty needs `force: true`. Folder on disk stays.",
  parameters: McpRouting.parameters(
    Schema.Struct({ projectId: ProjectId, force: Schema.optionalKey(Schema.Boolean) }),
  ),
  dependencies: [
    ...shared.dependencies,
    ProjectCloneTracker.ProjectCloneTracker,
    ManagedProjectFolders.ManagedProjectFolders,
    FileSystem.FileSystem,
    Path.Path,
    ServerConfig.ServerConfig,
  ],
}).annotate(Tool.Destructive, true);
const ProjectCloneTool = Tool.make("t3_project_clone", {
  ...shared,
  description:
    "Clone a repository (`destinationPath` new or empty). Register after with `t3_project_create`, with the same `environmentId`.",
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    ...SourceControlCloneRepositoryInput.fields,
  }),
  success: SourceControlCloneRepositoryResult,
  dependencies: [
    ...shared.dependencies,
    SourceControlRepositoryService.SourceControlRepositoryService,
  ],
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);
const ThreadLaunchWorkspaceStrategy = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("root"),
    branch: Schema.optional(GitRefName),
  }),
  Schema.Struct({
    type: Schema.Literal("existing_worktree"),
    worktreePath: TrimmedNonEmptyString,
    branch: Schema.optional(GitRefName),
  }),
  Schema.Struct({
    type: Schema.Literal("worktree"),
    baseRef: Schema.optional(GitRefName),
    branch: Schema.optional(GitRefName),
    startFromOrigin: Schema.optional(Schema.Boolean),
    repositories: Schema.optional(
      Schema.Array(Schema.Struct({ path: NonBlankString }))
        .check(Schema.isMaxLength(PROJECT_TRACKED_FOLDERS_MAX))
        .annotate({
          description: "Tracked Git folders to give a worktree. Default: all, or none above 8.",
        }),
    ),
  }),
]);
const ThreadLaunchTool = Tool.make("t3_thread_launch", {
  ...shared,
  description:
    "Create one new top-level thread, bound to its workspace before the agent starts. Task in `message`. Omit `modelSelection` for Prism routing: `prismRole` picks the kit (planner by default; any `delegate_task` role, or promachos) and `lane` selects easy, medium or hard for worker difficulty, or ui for UI and frontend work, which runs only on its ui Colors (an explicit modelSelection must be one of them); writer runs only on its writing Colors, even with an explicit `modelSelection`. Other unconfigured roles inherit the caller or project default model. Omit `projectId` and modes to inherit yours (outside a thread, pass `projectId` or `scratch`); modes cannot exceed yours. Pass `clientRequestId` to retry safely: the same key returns the thread the first call created; without a key, after an error or lost reply, check `t3_thread_list` before retrying. Pass `environmentId` to launch in a linked environment; `projectId` then names that environment's project. Follow it with `t3_thread_read` or `t3_thread_wait`. Mention it with its `link`.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      environmentId: OrchestratorMcpEnvironmentTarget,
      projectId: Schema.optional(ProjectId),
      scratch: Schema.optional(
        Schema.Boolean.annotate({
          description:
            "No project: a new Scratch folder. Not with `projectId` or `workspaceStrategy`.",
        }),
      ),
      reviewPullRequest: Schema.optional(
        Schema.String.annotate({
          description: "Dedicated review thread's PR URL; it settles on merge.",
        }),
      ),
      title: TrimmedNonEmptyString,
      generateTitle: Schema.optional(Schema.Boolean),
      modelSelection: Schema.optional(OrchestratorMcpModelSelection),
      lane: Schema.optional(
        PrismLane.annotate({
          description: "Worker only. Use easy, medium (default), hard, or ui for frontend work.",
        }),
      ),
      prismRole: Schema.optional(
        PrismRole.annotate({
          description:
            "Prism kit for this thread. Defaults to planner. Only worker accepts a lane.",
        }),
      ),
      bare: Schema.optional(BareLaunchRequest),
      tools: Schema.optional(ThreadToolsRequest),
      runtimeMode: Schema.optional(RuntimeMode),
      interactionMode: Schema.optional(ProviderInteractionMode),
      workspaceStrategy: Schema.optional(
        ThreadLaunchWorkspaceStrategy.annotate({
          description:
            "'worktree': new checkout from `baseRef` (omit for project default branch). Honor a requested base. Otherwise, independent work uses `remote/branch` (e.g. `origin/main`) with `startFromOrigin: true`; with no remote, local default. Unpublished or stacked work: local base, `startFromOrigin: false`. 'existing_worktree': bind `worktreePath`. 'root': project checkout, the default, not your worktree. Uncommitted edits are not copied.",
        }),
      ),
      message: Schema.optional(
        Schema.String.check(Schema.isMaxLength(DELEGATED_LAUNCH_MESSAGE_MAX_LENGTH)).annotate({
          description: "First prompt. Omit it and `attachments` for idle.",
        }),
      ),
      attachments: Schema.optional(
        Schema.Array(McpAttachmentInput).check(Schema.isMaxLength(8)).annotate({
          description: "Fresh t3_attachment_prepare_upload ids, not sent ones.",
        }),
      ),
      outputSchema: Schema.optional(
        Schema.Record(Schema.String, Schema.Json).annotate({
          description: "As in `t3_thread_send`. Needs `message`.",
        }),
      ),
      clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
      notifyOnCompletion: Schema.optional(
        Schema.Boolean.annotate({
          description:
            "Wake you once when its first run ends, only to act on its result. Best effort.",
        }),
      ),
      /** Set by a linked environment launching its agent's delegated task here; ignored otherwise. */
      delegatedFrom: Schema.optional(OrchestrationV2DelegatedFrom).annotateKey({ linkOnly: true }),
      /** Set by a linked environment whose workflow run this thread is a step of; ignored otherwise. */
      workflowRun: Schema.optional(OrchestrationV2WorkflowOrigin).annotateKey({ linkOnly: true }),
      purposeIntent: Schema.optional(PurposeIntent),
    }),
  ),
  success: Schema.Struct({
    threadId: ThreadId,
    link: Schema.optional(Schema.String),
    projectId: ProjectId,
    modelSelection: ModelSelection,
    /** Provider kind that owns `modelSelection`, so a remote parent can draw its icon. */
    driver: Schema.optional(ProviderDriverKind),
    runId: Schema.NullOr(RunId),
    purpose: Schema.optional(ExecutionPurpose),
    warnings: Schema.optional(Schema.Array(Schema.String)),
    status: Schema.NullOr(OrchestrationV2RunStatus),
    next: Schema.optional(Schema.String),
  }),
  dependencies: [
    ...shared.dependencies,
    PeerForwarding.PeerForwarding,
    ThreadLaunchService.ThreadLaunchService,
    ProviderRegistry.ProviderRegistry,
    ProviderAdapterRegistryV2,
    ServerSettings.ServerSettingsService,
    SqlClient.SqlClient,
    LaunchNotices.LaunchNotices,
    ManagedProjectFolders.ManagedProjectFolders,
    GitVcsDriver.GitVcsDriver,
    FileSystem.FileSystem,
    ServerConfig.ServerConfig,
    ServerSettings.ServerSettingsService,
    ProviderRegistry.ProviderRegistry,
    DocumentText.DocumentText,
    Digest.Digest,
  ],
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);

const ThreadImportTool = Tool.make("t3_thread_import", {
  ...shared,
  description:
    "Create a thread here that continues a conversation handed off from another T3 Code environment. `messages` become its history; `continuationPrompt` starts its first run. A retry with the same `source` returns the same thread.",
  parameters: OrchestratorMcpThreadImportInput,
  success: OrchestratorMcpThreadImportResult,
  dependencies: [
    ...shared.dependencies,
    ThreadImportService.ThreadImportService,
    ProviderRegistry.ProviderRegistry,
    HandoffImport.HandoffImport,
    ManagedProjectFolders.ManagedProjectFolders,
    GitVcsDriver.GitVcsDriver,
    FileSystem.FileSystem,
  ],
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true)
  // A linked environment's handoff calls this; nothing else is offered it.
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.linkedCallersOnly);

export const ProjectToolkit = Toolkit.make(
  ThreadLaunchTool,
  ThreadImportTool,
  ProjectListTool,
  ProjectReadTool,
  ProjectCreateTool,
  ProjectUpdateTool,
  ProjectDeleteTool,
  ProjectCloneTool,
);
