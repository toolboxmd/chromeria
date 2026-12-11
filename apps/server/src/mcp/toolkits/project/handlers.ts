import * as CommandReceiptStore from "../../../orchestration-v2/CommandReceiptStore.ts";
import * as Digest from "effect/crypto/Digest";
import * as Hex from "effect/encoding/Hex";
import { BareLaunchError } from "@t3tools/provider-core/server/bareLaunch";
import { ToolPolicyError } from "@t3tools/provider-core/server/toolPolicy";
import * as Schema from "effect/Schema";
import { executionPurposeOf, executionPurposeWarnings } from "@t3tools/contracts";
import * as AttachmentStaging from "../../../assets/AttachmentStaging.ts";
import { CurrentRequest, McpRequestReceipts } from "../../McpRequestReceipts.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as Prism from "../../../prism/PrismService.ts";
import { ProviderAdapterRegistryV2 } from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import {
  CommandId,
  linkOriginIsFenced,
  type EnvironmentId,
  MessageId,
  type ModelSelection,
  ThreadId,
  OrchestratorMcpFailure,
  type OrchestrationV2ThreadLaunchWorkspaceStrategy,
  ProjectId,
  PROMACHOS_KEEP_WARM_MAX_AWAY_MS,
  type TaskFolderError,
  type Project as ProjectRecord,
  type RunId,
  type ServerProvider,
  T3_PROJECT_FILE_NAME,
  threadOwner,
  isPrismRunGroupRole,
  OrchestratorMcpRunGroupMember,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as ThreadLaunch from "../../../orchestration-v2/ThreadLaunchService.ts";
import { PurposeAdmissionError } from "../../../orchestration-v2/ExecutionPurpose.ts";
import { OrchestratorRuntimeModeAboveCeilingError } from "../../../orchestration-v2/Orchestrator.ts";
import { outputRequestProblem } from "../../../orchestration-v2/runOutput.ts";
import { runOutcome } from "../../../orchestration-v2/RestartBackgroundNote.ts";
import * as ThreadImportService from "../../../orchestration-v2/ThreadImportService.ts";
import * as HandoffImport from "../../../peer/handoff/HandoffImport.ts";
import type { BareReadGrant } from "../../../orchestration-v2/bareReadGrant.ts";
import * as ThreadMessageIntake from "../../../orchestration-v2/ThreadMessageIntake.ts";
import * as Claims from "../../../orchestration-v2/AttachmentClaims.ts";
import * as Project from "../../../project/ProjectService.ts";
import * as ProjectCloneTracker from "../../../project/ProjectCloneTracker.ts";
import {
  agentProjectDeleteRequester,
  agentThreadCleanup,
} from "../../../fork/projectDeleteGuard.ts";
import { mutateProjectWithClone } from "../../../project/ProjectMutation.ts";
import * as ManagedProjectFolders from "../../../project/ManagedProjectFolders.ts";
import * as Repositories from "../../../sourceControl/SourceControlRepositoryService.ts";
import * as PeerAuthority from "../../../peer/PeerAuthority.ts";
import * as DelegatedWorktreeBase from "../../../peer/DelegatedWorktreeBase.ts";
import { interactiveAuthority } from "../../../peer/PeerAuthorityRecord.ts";
import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as GitVcsDriver from "../../../vcs/GitVcsDriver.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import {
  resolveProjectFileBackedSetting,
  resolveProjectSettings,
} from "@t3tools/shared/projectSettings";
import { resolveProjectScripts } from "@t3tools/shared/projectScripts";
import { parseT3ProjectFile } from "@t3tools/shared/t3ProjectFile";
import {
  providerOptionDescriptors,
  refuseAgentModePick,
  resolveRuntimeMode,
} from "../../delegatedTaskModes.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as OrchestrationMcp from "../../OrchestratorMcpService.ts";
import { firstLineTitle } from "../../firstLineTitle.ts";
import * as SpawnGroup from "../../spawnGroup.ts";
import {
  dispatchFailure,
  loadCaller,
  newCommandId,
  readCaller,
  resolveProjectId,
  unavailable,
} from "../../threadAccess.ts";
import { ThreadToolkit } from "../thread/tools.ts";
import { ProjectToolkit } from "./tools.ts";

const isBareLaunchError = Schema.is(BareLaunchError);
const isToolPolicyError = Schema.is(ToolPolicyError);
const isRuntimeModeAboveCeilingError = Schema.is(OrchestratorRuntimeModeAboveCeilingError);
const isPurposeAdmissionError = Schema.is(PurposeAdmissionError);

const launchCommandId = Effect.fn("mcp.launchCommandId")(function* (
  namespace: string,
  key: string,
) {
  const receipts = yield* Effect.serviceOption(McpRequestReceipts);
  if (Option.isSome(receipts)) return yield* receipts.value.launchCommandId(namespace, key);
  const crypto = yield* Digest.Digest;
  // @effect-diagnostics-next-line globalJsonInEffect:off - a JSON pair keeps the caller apart from the key.
  const bytes = new TextEncoder().encode(JSON.stringify([namespace, key]));
  const digest = yield* crypto.digest(Digest.sha256, bytes).pipe(Effect.mapError(unavailable));
  return CommandId.make(`mcp:launch:${Hex.encode(digest)}`);
});

function launchFailure(error: ThreadLaunch.ThreadLaunchError) {
  if (isRuntimeModeAboveCeilingError(error.cause)) return dispatchFailure(error.cause);
  if (isPurposeAdmissionError(error.cause)) {
    return new OrchestratorMcpFailure({
      code: "invalid_request",
      message: error.cause.message,
    });
  }
  return new OrchestratorMcpFailure({
    code:
      isBareLaunchError(error.cause) || isToolPolicyError(error.cause)
        ? "invalid_request"
        : "orchestration_error",
    message: error.message,
  });
}

function projectFailure(error: Project.ProjectServiceError) {
  if (error._tag === "ProjectOperationError") return unavailable();
  const message =
    error._tag === "ProjectInvalidError"
      ? error.detail
      : error._tag === "ProjectNotFoundError"
        ? "The project was not found."
        : error._tag === "ProjectConflictError"
          ? "The workspace is already registered to a project."
          : error._tag === "ProjectHasOtherThreadsError"
            ? `${error.message} ${agentThreadCleanup}`
            : "The project is not empty; force=true is required to delete it.";
  return new OrchestratorMcpFailure({ code: "invalid_request", message });
}

function worktreeCheckHint(
  error:
    | ThreadLaunch.ThreadLaunchBaseRefError
    | ThreadLaunch.ThreadLaunchBranchExistsError
    | ThreadLaunch.ThreadLaunchBranchConflictError
    | ThreadLaunch.ThreadLaunchNotRepositoryError
    | ThreadLaunch.ThreadLaunchRepositoryUnusableError
    | TaskFolderError,
  strategy: { readonly startFromOrigin?: boolean | undefined },
) {
  if (error._tag === "TaskFolderError")
    return "Pass `repositories` paths from the project's tracked Git folders.";
  if (error._tag === "ThreadLaunchRepositoryUnusableError")
    return `Fix the repository's Git configuration, or use workspaceStrategy: {type: "root"}.`;
  if (error._tag === "ThreadLaunchNotRepositoryError")
    return `Use workspaceStrategy: {type: "root"}, or pass the projectId of a Git repository.`;
  if (error._tag === "ThreadLaunchBranchExistsError")
    return "Pass a branch name that does not exist yet, or omit branch to get a generated name.";
  if (error._tag === "ThreadLaunchBranchConflictError") {
    const sibling = error.branch.replaceAll("/", "-");
    return `Use a name that does not nest under or contain an existing branch${
      sibling === error.branch ? "" : `, such as "${sibling}"`
    }.`;
  }
  return `Pass a branch, tag, or commit that exists there${
    strategy.startFromOrigin === true
      ? "; no remote of the project has it either."
      : ", or set startFromOrigin:true if it exists only on a remote."
  }`;
}

/**
 * Require project worktrees so launches cannot target arbitrary host directories. Returns the
 * path Git registered, so the thread stays bound to that worktree.
 */
const projectWorktreePath = Effect.fn("mcp.assertProjectWorktree")(function* (
  workspaceRoot: string,
  worktreePath: string,
) {
  const git = yield* GitVcsDriver.GitVcsDriver;
  const fileSystem = yield* FileSystem.FileSystem;
  const real = (path: string) => fileSystem.realPath(path).pipe(Effect.orElseSucceed(() => null));
  const registered = yield* git
    .listWorktreePaths(workspaceRoot)
    .pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
  const requested = yield* real(worktreePath);
  for (const candidate of registered) {
    if (requested !== null && (yield* real(candidate)) === requested) return candidate;
  }
  return yield* new OrchestratorMcpFailure({
    code: "invalid_request",
    message:
      "worktreePath must be one of the project's git worktrees. t3_worktree_list shows them.",
  });
});

/** The composer falls back to the project's t3.json when no setting picks the mode. */
const projectFileThreadEnvMode = Effect.fn("mcp.projectFileThreadEnvMode")(function* (
  workspaceRoot: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const contents = yield* fileSystem
    .readFileString(`${workspaceRoot}/${T3_PROJECT_FILE_NAME}`)
    .pipe(Effect.orElseSucceed(() => null));
  return resolveProjectFileBackedSetting(
    "defaultThreadEnvMode",
    null,
    contents === null ? null : parseT3ProjectFile(contents),
  ).value;
});

// Anchored to the fatal line: other diagnostics, such as a dubious-ownership refusal, quote the path.
const NON_REPOSITORY_FATAL =
  /^fatal: (?:not a git repository|gitfile does not point to a valid repository)/im;

/** Branches from the checkout's current branch, as the composer does; a checkout with no commit or a detached HEAD stays shared. */
const defaultWorktreeStrategy = Effect.fn("mcp.defaultWorktreeStrategy")(function* (
  workspaceRoot: string,
): Effect.fn.Return<
  OrchestrationV2ThreadLaunchWorkspaceStrategy | undefined,
  OrchestratorMcpFailure,
  GitVcsDriver.GitVcsDriver
> {
  const git = yield* GitVcsDriver.GitVcsDriver;
  const unreadable = new OrchestratorMcpFailure({
    code: "orchestration_error",
    message:
      "Could not read the project's current branch for the new worktree. No thread was created. Retry, or pass workspaceStrategy.",
  });
  const commit = yield* git
    .execute({
      operation: "mcp.defaultWorktreeStrategy",
      cwd: workspaceRoot,
      // Not peeled: a branch whose tip object is missing still resolves, so only an unborn HEAD exits 1.
      args: ["rev-parse", "--verify", "--quiet", "HEAD"],
      allowNonZeroExit: true,
      timeoutMs: 5_000,
    })
    .pipe(Effect.orElseSucceed(() => null));
  // Only Git saying "no commit yet" (exit 1) or "not a repository" keeps the launch shared.
  if (commit?.exitCode === 1 || (commit !== null && NON_REPOSITORY_FATAL.test(commit.stderr)))
    return undefined;
  if (commit?.exitCode !== 0) return yield* unreadable;
  // symbolic-ref skips the index, so a held index lock cannot drop the launch into the shared checkout.
  const head = yield* git
    .execute({
      operation: "mcp.defaultWorktreeStrategy",
      cwd: workspaceRoot,
      args: ["symbolic-ref", "--quiet", "--short", "HEAD"],
      allowNonZeroExit: true,
      timeoutMs: 5_000,
    })
    .pipe(Effect.orElseSucceed(() => null));
  if (head?.exitCode === 1) return undefined;
  const branch = head?.exitCode === 0 ? head.stdout.trim() : "";
  if (branch.length === 0) return yield* unreadable;
  return { type: "worktree" as const, baseRef: branch };
});

const access = Effect.gen(function* () {
  yield* readCaller();
  return yield* Project.ProjectService;
});

/** Settings, not the project record, hold the default model and actions that new threads use. */
const withSavedProjectSettings = Effect.gen(function* () {
  const settings = yield* ServerSettings.ServerSettingsService.pipe(
    Effect.flatMap((service) => service.getSettings),
    Effect.mapError(unavailable),
  );
  return (project: ProjectRecord) => {
    const resolved = resolveProjectSettings(settings, project.id, project);
    return {
      ...project,
      defaultModelSelection:
        resolved.sources.defaultModelSelection === "project"
          ? resolved.settings.defaultModelSelection
          : null,
      scripts: resolveProjectScripts(settings, project),
      autoPull: resolved.settings.defaultAutoPull,
    };
  };
});

// The project is already committed, so a failed Settings read must not report the create as failed.
const withSavedProjectSettingsAfterCreate = withSavedProjectSettings.pipe(
  Effect.orElseSucceed(() => (project: ProjectRecord) => project),
);

const NOTICE_WAIT_MS = 24 * 60 * 60 * 1000;

/**
 * For `notifyOnCompletion`: queues one message to the caller once the launch's first run and the
 * work it delegated end. Best effort and detached from the tool call: a restart, a lost link or
 * any error drops it. Stable ids make a launch retry's second notice a replay.
 */
const notifyWhenLaunchEnds = Effect.fn("mcp.notifyWhenLaunchEnds")(
  function* (
    launched: {
      readonly callerId: ThreadId;
      readonly threadId: ThreadId;
      readonly projectId: ProjectId;
      readonly runId: RunId;
      readonly link: string | undefined;
    },
    environmentId?: EnvironmentId,
  ) {
    const { scope, threads } = yield* loadCaller();
    const forwarding = yield* Effect.serviceOption(PeerForwarding.PeerForwarding);
    const wait = { threadId: launched.threadId, runId: launched.runId };
    const status =
      environmentId === undefined
        ? yield* threads
            .waitForThread({
              ...wait,
              projectId: launched.projectId,
              timeoutMs: NOTICE_WAIT_MS,
              untilDelegatedWorkSettled: true,
            })
            .pipe(
              Effect.map((result) => {
                const run = result.timedOut ? undefined : (result.resultRun ?? result.run);
                return run == null ? undefined : runOutcome(run);
              }),
            )
        : Option.isNone(forwarding)
          ? undefined
          : yield* forwarding.value
              .waitForThread(scope, environmentId, {
                ...wait,
                timeoutMs: 45_000,
                untilDelegatedWorkSettled: true,
              })
              .pipe(
                Effect.repeat({
                  while: (result) => result.timedOut,
                  schedule: Schedule.spaced("1 second"),
                }),
                Effect.timeoutOption(NOTICE_WAIT_MS),
                Effect.map(
                  Option.match({
                    onNone: () => undefined,
                    onSome: (result) => result.resultRun?.status ?? result.status,
                  }),
                ),
              );
    // An archived or deleted caller is not woken; loadCaller refuses a deleted one.
    const { caller } = yield* loadCaller();
    if (status === undefined || caller === undefined || caller.archivedAt !== null) return;
    const key = `${environmentId ?? "here"}:${launched.threadId}:${launched.runId}`;
    const where = environmentId === undefined ? "" : ` environmentId ${environmentId}`;
    yield* threads.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`server:launch-notice:${key}`),
      threadId: launched.callerId,
      messageId: MessageId.make(`message:launch-notice:${key}`),
      text: `The thread you launched, ${launched.link ?? launched.threadId}, ended: ${status}. Read it with t3_thread_read threadId ${launched.threadId}${where}.`,
      notification: {
        source: { kind: "system" },
        outcome:
          status === "completed" || status === "failed"
            ? status
            : status === "cancelled" || status === "interrupted"
              ? "cancelled"
              : "unknown",
        summary: `Launched thread ${status}`,
      },
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "server",
    });
  },
  (effect) => effect.pipe(Effect.ignoreCause({ log: true }), Effect.forkDetach, Effect.asVoid),
);

/** The linked environment a call names, or nothing for this one. */
const remoteTarget = (input: { readonly environmentId?: EnvironmentId | undefined }) =>
  McpInvocationContext.McpInvocationContext.pipe(
    Effect.map((scope) => ({
      scope,
      target: PeerForwarding.remoteTarget(scope, input.environmentId),
    })),
  );
const decodeRunGroupMember = Schema.decodeUnknownOption(OrchestratorMcpRunGroupMember);
export const layer = McpToolAccess.toLayer(ProjectToolkit, {
  t3_thread_launch: McpToolAccess.startsThreads(
    (input) => input,
    (input, { runtimeMode, interactionMode, linkOrigin }) =>
      Effect.gen(function* () {
        const { scope, target } = yield* remoteTarget(input);
        // Only a linked environment's delegation owner launches a Run group member, with the kit
        // it read here when it recorded the group; an agent cannot supply one.
        const runGroupMember =
          input.runGroupMember === undefined
            ? undefined
            : Option.getOrUndefined(decodeRunGroupMember(input.runGroupMember));
        if (
          input.runGroupMember !== undefined &&
          (runGroupMember === undefined ||
            target !== undefined ||
            scope.client?.linked !== true ||
            input.delegatedFrom === undefined ||
            interactiveAuthority(scope.authority)?.envelope.pair === undefined ||
            input.prismRole === undefined ||
            !isPrismRunGroupRole(input.prismRole) ||
            input.modelSelection === undefined)
        )
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "runGroupMember is set only by a linked environment's Run group launch.",
          });
        if (target !== undefined) {
          if (input.delegatedFrom !== undefined) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "Only recorded remote delegations can supply delegatedFrom.",
            });
          }
          // The call carries the caller's modes, so omitted modes inherit
          // them there too, capped by the link's access.
          const forwarding = yield* PeerForwarding.PeerForwarding;
          const launched = yield* forwarding.call(
            scope,
            ProjectToolkit.tools.t3_thread_launch,
            target,
            input,
          );
          if (input.notifyOnCompletion === true && launched.runId !== null)
            yield* Effect.gen(function* () {
              const { caller } = yield* loadCaller();
              if (caller === undefined) return;
              yield* notifyWhenLaunchEnds(
                {
                  callerId: caller.id,
                  threadId: launched.threadId,
                  projectId: launched.projectId,
                  runId: launched.runId,
                  link: launched.link,
                },
                target,
              );
            }).pipe(Effect.ignore);
          // A workflow step there belongs to its run here, not to a group.
          if (input.workflowRun !== undefined) return launched;
          // The machine there refuses while its Thread groups is off, and an older one has no such tool.
          return yield* Effect.gen(function* () {
            const { threads, caller } = yield* loadCaller();
            if (caller === undefined) return launched;
            yield* SpawnGroup.groupSpawnedThread(
              scope,
              threads,
              caller.id,
              (group) =>
                forwarding.call(scope, ThreadToolkit.tools.t3_thread_group, target, {
                  threadId: launched.threadId,
                  action: "group",
                  group,
                }),
              `${target}:${launched.threadId}`,
            );
            return launched;
          }).pipe(Effect.orElseSucceed(() => launched));
        }
        const context = yield* readCaller();
        const { caller } = context;
        // A retry with the same key replays the first launch: the ids derive
        // from the caller and the key, and the launch service replays a
        // command it already accepted.
        const commandId =
          input.clientRequestId === undefined
            ? yield* newCommandId()
            : yield* launchCommandId(scope.requestNamespace, input.clientRequestId);
        const threadId = ThreadId.make(commandId);
        const messageId = MessageId.make(commandId);
        if (scope.authority !== undefined) {
          const authority = yield* Effect.serviceOption(PeerAuthority.PeerAuthority);
          if (Option.isNone(authority)) return yield* unavailable();
          yield* authority.value.bind(
            scope.authority,
            threadId,
            scope.client?.linked === true ? true : undefined,
          );
        }
        const attachments = input.attachments ?? [];
        if (input.generateTitle === true && !input.message?.trim() && attachments.length === 0)
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Title generation requires a message or attachments. No thread was created.",
          });
        const schemaProblem =
          input.outputSchema === undefined
            ? null
            : outputRequestProblem(input.outputSchema, {
                text: input.message ?? "",
                attachments: input.attachments,
              });
        if (schemaProblem !== null || (input.outputSchema !== undefined && !input.message?.trim()))
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: schemaProblem ?? "outputSchema needs a message that asks for the result.",
          });
        for (const attachment of attachments) {
          if (Claims.attachmentIsPendingUpload(attachment)) continue;
          const staging = yield* Effect.serviceOption(AttachmentStaging.AttachmentStaging);
          if (Option.isNone(staging))
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "A new thread accepts only ready app-owned attachment uploads.",
            });
          yield* staging.value.verify(scope, attachment);
        }
        if (
          input.scratch === true &&
          (input.projectId !== undefined || input.workspaceStrategy !== undefined)
        )
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message:
              "scratch:true picks its own project and folder; omit projectId and workspaceStrategy.",
          });
        const projectId =
          input.scratch === true
            ? (yield* ManagedProjectFolders.ManagedProjectFolders.pipe(
                Effect.flatMap((folders) => folders.ensureScratchProject),
                Effect.mapError(
                  (error) =>
                    new OrchestratorMcpFailure({
                      code: "orchestration_error",
                      message: error.message,
                    }),
                ),
              )).projectId
            : yield* resolveProjectId(context, input.projectId);
        const readProject = Project.ProjectService.pipe(
          Effect.flatMap((projects) => projects.getById(projectId)),
          Effect.mapError(unavailable),
          Effect.flatMap(
            Option.match({
              onNone: () =>
                Effect.fail(
                  new OrchestratorMcpFailure({
                    code: "invalid_request",
                    message: "The project was not found.",
                  }),
                ),
              onSome: Effect.succeed,
            }),
          ),
        );
        // A retry replays its accepted launch, but may not name a checkout outside the project.
        // The path Git registered, so the thread stays bound to that worktree.
        const workspaceStrategy =
          input.workspaceStrategy?.type === "existing_worktree"
            ? {
                ...input.workspaceStrategy,
                worktreePath: yield* projectWorktreePath(
                  (yield* readProject).workspaceRoot,
                  input.workspaceStrategy.worktreePath,
                ),
              }
            : input.workspaceStrategy;
        // A retry of an accepted launch leaves the thread's group to the user.
        const launchedBefore =
          input.clientRequestId === undefined
            ? false
            : yield* context.threads.getThreadShell(threadId).pipe(
                Effect.map((launched) => launched !== null && launched.deletedAt === null),
                Effect.mapError(unavailable),
              );
        const startsRun = Boolean(input.message?.trim()) || attachments.length > 0;
        let callerRunId = McpInvocationContext.callingRunIdForShell(
          caller ?? null,
          scope.thread?.providerInstanceId,
        );
        let callerAmbiguous = false;
        if (
          caller !== undefined &&
          callerRunId === null &&
          McpInvocationContext.isLiveCallerShell(caller, scope.thread?.providerInstanceId)
        ) {
          const { turnItems, subagents } = yield* context.threads
            .getThreadRecords(caller.id, ["turnItems", "subagents"])
            .pipe(Effect.mapError(unavailable));
          callerRunId = McpInvocationContext.callingRunIdForShell(
            caller,
            scope.thread?.providerInstanceId,
            { turnItems, subagents },
          );
          if (callerRunId === null) {
            callerAmbiguous = true;
            callerRunId = caller.activeRunId ?? caller.latestRunId;
          }
        }
        const effectiveDelegatedFrom =
          scope.client?.linked === true ? input.delegatedFrom : undefined;
        let effectivePurposeIntent = input.purposeIntent;
        let effectivePurposeParentRun =
          caller === undefined || callerRunId === null
            ? undefined
            : { threadId: caller.id, runId: callerRunId };
        if (input.prismRole === "worker" && startsRun) {
          const existingLaunch = launchedBefore
            ? yield* context.threads.getThreadRecords(threadId, ["runs", "messages"]).pipe(
                Effect.map((records) => ({
                  run: records.runs.find((run) => run.userMessageId === messageId),
                  message: records.messages.find((message) => message.id === messageId),
                })),
                Effect.mapError(unavailable),
              )
            : undefined;
          const alreadyAdmittedRun =
            existingLaunch?.run !== undefined ||
            (launchedBefore &&
              (yield* context.threads.hasReceipt(CommandId.make(`${commandId}:initial-message`))));
          if (alreadyAdmittedRun) {
            if (
              (effectivePurposeIntent === undefined ||
                effectivePurposeIntent.intent.type === "inherit") &&
              existingLaunch?.message?.purposeIntent?.intent.type === "inherit"
            ) {
              effectivePurposeIntent = existingLaunch.message.purposeIntent;
              if (existingLaunch.run?.purpose?.provenance.type === "parent_run") {
                effectivePurposeParentRun = {
                  threadId: existingLaunch.run.purpose.provenance.threadId,
                  runId: existingLaunch.run.purpose.provenance.runId,
                };
              }
            }
          } else {
            const linkedRemotePurpose = effectiveDelegatedFrom?.purposeLaunch?.purpose;
            if (linkedRemotePurpose !== undefined) {
              if (linkedRemotePurpose.scope.type !== "single") {
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: new PurposeAdmissionError({ reason: "worker_reference_required" })
                    .message,
                });
              }
            } else if (effectivePurposeIntent?.intent.type !== "reference") {
              let callerSingle = false;
              if (
                !callerAmbiguous &&
                (effectivePurposeIntent === undefined ||
                  effectivePurposeIntent.intent.type === "inherit") &&
                caller !== undefined &&
                callerRunId !== null
              ) {
                const baseCallerRecords = yield* context.threads
                  .getThreadRecords(caller.id, ["runs", "providerThreads", "subagents"])
                  .pipe(Effect.mapError(unavailable));
                const callerRecords = McpInvocationContext.needsTurnItemsForSubagentConflict(
                  caller.id,
                  scope.thread?.providerInstanceId,
                  baseCallerRecords,
                )
                  ? {
                      ...baseCallerRecords,
                      turnItems: (yield* context.threads
                        .getThreadRecords(caller.id, ["turnItems"])
                        .pipe(Effect.mapError(unavailable))).turnItems,
                    }
                  : baseCallerRecords;
                const callerRun = callerRecords.runs.find((run) => run.id === callerRunId);
                callerSingle =
                  callerRun !== undefined &&
                  !McpInvocationContext.hasConflictingBackgroundSubagent(
                    caller.id,
                    scope.thread?.providerInstanceId,
                    callerRunId,
                    callerRecords,
                  ) &&
                  executionPurposeOf(callerRun).scope.type === "single";
              }
              if (callerSingle) {
                effectivePurposeIntent = { version: 1, intent: { type: "inherit" } };
              } else {
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: new PurposeAdmissionError({ reason: "worker_reference_required" })
                    .message,
                });
              }
            }
          }
        }
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const result = yield* launches
          .replayOrLaunch(
            {
              commandId,
              threadId,
              projectId,
              runtimeMode,
              interactionMode,
              createdBy: "agent",
              purposeIntent: effectivePurposeIntent,
              ...(effectivePurposeParentRun === undefined
                ? {}
                : { purposeParentRun: effectivePurposeParentRun }),
              ...(effectiveDelegatedFrom === undefined
                ? {}
                : { delegatedFrom: effectiveDelegatedFrom }),
              ...(input.bare === undefined ? {} : { bare: input.bare }),
              ...(input.tools === undefined ? {} : { tools: input.tools }),
              ...(linkOrigin === undefined ? {} : { linkOrigin }),
              ...(!input.message?.trim() && attachments.length === 0 ? {} : { messageId }),
            },
            Effect.gen(function* () {
              const project = yield* readProject;
              // The thread runs in this folder, whose own provider config can add models.
              const cwd =
                workspaceStrategy?.type === "existing_worktree"
                  ? workspaceStrategy.worktreePath
                  : project.workspaceRoot;
              let validatedModelSelection = input.modelSelection;
              if (input.modelSelection !== undefined) {
                const requestedSelection = input.modelSelection;
                const { instanceId, model } = requestedSelection;
                const registry = yield* ProviderRegistry.ProviderRegistry;
                const validateSelection = Effect.fn("mcp.validateLaunchModelSelection")(function* (
                  providers: ReadonlyArray<ServerProvider>,
                ): Effect.fn.Return<ModelSelection, OrchestratorMcpFailure> {
                  const provider = OrchestrationMcp.withWorkspaceModels(providers, cwd).find(
                    (candidate) => candidate.instanceId === instanceId,
                  );
                  // Checked with the same provider snapshot that validates the options below.
                  yield* refuseAgentModePick({
                    callerRuntimeMode: context.limits.runtimeMode,
                    picked: requestedSelection.options,
                    descriptors: providerOptionDescriptors(provider),
                    held:
                      caller?.modelSelection.instanceId === instanceId
                        ? caller.modelSelection.options
                        : undefined,
                  });
                  if (provider === undefined) return requestedSelection;
                  const optionCatalogModel = OrchestrationMcp.modelCatalogSwitchedByOptions(
                    provider,
                    model,
                    requestedSelection.options,
                  );
                  if (optionCatalogModel === undefined) {
                    yield* OrchestrationMcp.requireAdvertisedModel(provider, model);
                  }
                  const options = yield* OrchestrationMcp.validateModelOptions(
                    provider,
                    model,
                    requestedSelection.options,
                    optionCatalogModel,
                  );
                  return options === undefined || options === requestedSelection.options
                    ? requestedSelection
                    : { ...requestedSelection, options };
                });
                validatedModelSelection = yield* validateSelection(
                  yield* registry.getProviders,
                ).pipe(
                  Effect.catchIf(
                    (error) => error.code === "model_unavailable",
                    () =>
                      Project.ProjectService.pipe(
                        Effect.flatMap((projects) => projects.workspaceScanDirectory(cwd)),
                        Effect.flatMap((scanCwd) =>
                          registry.refreshWorkspaceSnapshot({ instanceId, cwd, scanCwd }),
                        ),
                        Effect.flatMap(validateSelection),
                      ),
                  ),
                );
              }
              const projectSettings = yield* ServerSettings.ServerSettingsService.pipe(
                Effect.flatMap((settings) => settings.getSettings),
                Effect.mapError(unavailable),
                Effect.map(
                  (settings) => resolveProjectSettings(settings, projectId, project).settings,
                ),
              );
              // An omitted startFromOrigin follows the new-worktree setting, as the composer and
              // t3_worktree_handoff do. Otherwise a stale local branch silently becomes the base.
              // An outside caller that names no workspace follows the new-threads-in-a-worktree
              // default, as the composer does.
              const requestedStrategy =
                workspaceStrategy === undefined &&
                caller === undefined &&
                // Fork: a forwarded peer launch without isolation keeps the root checkout.
                linkOrigin === undefined &&
                (projectSettings.defaultThreadEnvMode ??
                  (yield* projectFileThreadEnvMode(project.workspaceRoot))) === "worktree"
                  ? yield* defaultWorktreeStrategy(project.workspaceRoot)
                  : workspaceStrategy;
              const strategy =
                requestedStrategy?.type === "worktree" &&
                requestedStrategy.startFromOrigin === undefined
                  ? {
                      ...requestedStrategy,
                      startFromOrigin: projectSettings.newWorktreesStartFromOrigin,
                    }
                  : requestedStrategy;
              // Fork: a linked parent's worktree starts at its pushed commit, maybe not yet fetched here.
              // Refused here when still missing: preflight accepts any base in a repository
              // without commits, and provisioning would then fall back to another commit.
              if (
                strategy?.type === "worktree" &&
                strategy.startFromOrigin === false &&
                linkOrigin !== undefined &&
                !(yield* DelegatedWorktreeBase.fetchBase(project.workspaceRoot, strategy.baseRef))
              )
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: `${
                    new ThreadLaunch.ThreadLaunchBaseRefError({
                      projectId,
                      projectTitle: project.title,
                      workspaceRoot: project.workspaceRoot,
                      baseRef: strategy.baseRef,
                    }).message
                  } No thread was created. ${DelegatedWorktreeBase.MISSING_BASE_REFUSAL}`,
                });
              // Reject unresolved base refs and blocked branch names before accepting a launch; worktree provisioning happens later.
              if (strategy?.type === "worktree")
                yield* ThreadLaunch.ThreadLaunchService.pipe(
                  Effect.flatMap((launches) =>
                    launches.checkWorktreeBase({ projectId, workspaceStrategy: strategy }),
                  ),
                  Effect.mapError(
                    (error) =>
                      new OrchestratorMcpFailure({
                        code: "invalid_request",
                        message: `${error.message} No thread was created. ${worktreeCheckHint(error, strategy)}`,
                      }),
                  ),
                );
              // A caller outside a thread has nothing to inherit, so it starts with the
              // project's effective defaults, as the composer does. Its mode stays
              // within the ceiling it was approved with.
              const projectDefaults = caller === undefined ? projectSettings : undefined;
              const inherited =
                validatedModelSelection ??
                caller?.modelSelection ??
                (projectDefaults
                  ? yield* Prism.projectDefaultSelection(projectId, projectDefaults, cwd)
                  : undefined);

              const prism = yield* Prism.PrismService;
              const adapters = yield* ProviderAdapterRegistryV2;
              const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
              if (input.bare !== undefined && input.prismRole === "promachos")
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: "Promachos persona cannot be combined with bare launch.",
                });
              const scanCwd = yield* Project.ProjectService.pipe(
                Effect.flatMap((projects) => projects.workspaceScanDirectory(cwd)),
                Effect.catchCause(() => Effect.succeed(cwd)),
              );
              const { modelSelection, kitText } = yield* prism.resolve({
                bare: input.bare !== undefined,
                projectId,
                workspaceRoot: cwd,
                workspaceScanCwd: scanCwd,
                role: input.prismRole ?? "planner",
                lane: input.lane,
                explicit: validatedModelSelection,
                inherited,
                validate: (selection) =>
                  Prism.validateLaunchSelection(
                    selection,
                    input.bare !== undefined,
                    cwd,
                    scanCwd,
                  ).pipe(
                    Effect.provideService(ProviderAdapterRegistryV2, adapters),
                    Effect.provideService(ProviderRegistry.ProviderRegistry, providerRegistry),
                  ),
              });
              if (modelSelection === undefined)
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message:
                    "Pass modelSelection: the project has no default model. orchestrator_capabilities lists providers and models.",
                });
              const inheritedRuntimeMode =
                projectDefaults !== undefined && input.runtimeMode === undefined
                  ? yield* resolveRuntimeMode(runtimeMode, projectDefaults.defaultRuntimeMode).pipe(
                      Effect.orElseSucceed(() => runtimeMode),
                    )
                  : runtimeMode;
              const providers = yield* providerRegistry.getProviders;
              const startedRuntimeMode = yield* resolveRuntimeMode(
                inheritedRuntimeMode,
                input.runtimeMode,
                {
                  modelSelection,
                  supportedRuntimeModes: providers.find(
                    (provider) => provider.instanceId === modelSelection.instanceId,
                  )?.supportedRuntimeModes,
                },
              );
              let bareReadGrant: BareReadGrant | undefined;
              if (input.bare !== undefined) {
                if (context.limits.runtimeMode === "full-access") bareReadGrant = { type: "all" };
                else {
                  const callerRoot =
                    caller?.worktreePath ??
                    (caller === undefined
                      ? undefined
                      : yield* Project.ProjectService.pipe(
                          Effect.flatMap((projects) => projects.getById(caller.projectId)),
                          Effect.mapError(unavailable),
                          Effect.map((project) => Option.getOrUndefined(project)?.workspaceRoot),
                        ));
                  bareReadGrant = {
                    type: "roots",
                    roots: callerRoot === undefined ? [] : [callerRoot],
                  };
                }
              }
              return yield* ThreadMessageIntake.launchThread({
                purposeIntent: effectivePurposeIntent,
                ...(effectivePurposeParentRun === undefined
                  ? {}
                  : { purposeParentRun: effectivePurposeParentRun }),
                commandId,
                threadId,
                ...(input.tools === undefined ? {} : { tools: input.tools }),
                ...(input.bare === undefined
                  ? {}
                  : {
                      bare: input.bare,
                      bareReadGrant,
                    }),
                projectId,
                title: firstLineTitle(input.title) ?? input.title,
                ...(input.generateTitle === undefined
                  ? {}
                  : { generateTitle: input.generateTitle }),
                ...(input.generateTitle === true ? {} : { titleRenamed: true }),
                modelSelection,
                runtimeMode: startedRuntimeMode,
                interactionMode,
                // A worker gets its caller's tools as they are now; later changes stay with the caller.
                ...(caller?.toolOverrides === undefined
                  ? {}
                  : { toolOverrides: caller.toolOverrides }),
                workspaceStrategy: strategy ?? { type: "root" },
                // A blank message is no message: clients that fill every optional field send "".
                ...(!input.message?.trim() && attachments.length === 0
                  ? {}
                  : {
                      initialMessage: {
                        messageId,
                        ...(caller === undefined ? {} : { senderThreadId: caller.id }),
                        text: [runGroupMember?.kitText ?? kitText, input.message ?? ""]
                          .filter(Boolean)
                          .join("\n\n"),
                        attachments,
                        ...(input.outputSchema === undefined
                          ? {}
                          : { outputSchema: input.outputSchema }),
                      },
                    }),
                createdBy: "agent",
                creationSource: "mcp",
                // Fork: an agent's thread belongs to its caller's owner (toolboxmd/chromeria#170).
                ...(caller === undefined ? {} : { owner: threadOwner(caller) }),
                // An agent's launch never records the Promachos role: only the user's own
                // Promachos conversations may answer for them (toolboxmd/chromeria#532).
                ...(input.prismRole === "promachos"
                  ? { defaultKeepWarmMaxAwayMs: PROMACHOS_KEEP_WARM_MAX_AWAY_MS }
                  : {}),
                ...(linkOrigin === undefined ? {} : { linkOrigin }),
                // Kept only for genuine linked peers: a local caller cannot supply delegatedFrom.
                ...(effectiveDelegatedFrom === undefined
                  ? {}
                  : { delegatedFrom: effectiveDelegatedFrom }),
                // A link's word for it, like `delegatedFrom`: nothing else may name a run.
                ...(linkOrigin === undefined || input.workflowRun === undefined
                  ? {}
                  : { workflowRun: input.workflowRun }),
                ...(callerAmbiguous &&
                effectiveDelegatedFrom?.purposeLaunch === undefined &&
                effectivePurposeIntent?.intent.type === "inherit" &&
                effectivePurposeParentRun !== undefined
                  ? {
                      purposeSource: {
                        version: 1 as const,
                        scope: { type: "unscoped" as const, reason: "unknown_cause" as const },
                        provenance: {
                          type: "parent_run" as const,
                          threadId: effectivePurposeParentRun.threadId,
                          runId: effectivePurposeParentRun.runId,
                        },
                      },
                    }
                  : {}),
                ...(input.prismRole === "worker" ? { requirePurposeReference: true } : {}),
              }).pipe(
                Effect.mapError((error) => {
                  if (error._tag === "AttachmentClaimError") {
                    return new OrchestratorMcpFailure({
                      code: "orchestration_error",
                      message: error.message,
                    });
                  }
                  if (error._tag === "ThreadManagementProviderInstanceDisabledError") {
                    return new OrchestratorMcpFailure({
                      code: "invalid_request",
                      message: error.message,
                    });
                  }
                  if (error._tag === "ThreadLaunchError") return launchFailure(error);
                  return unavailable();
                }),
              );
            }).pipe(
              Effect.catchTags({
                OrchestratorMcpFailure: Effect.fn("mcp.confirmLaunchRefusal")(function* (
                  error: OrchestratorMcpFailure,
                ) {
                  if (error.code === "orchestration_error" || error.code === "outcome_unknown")
                    return yield* error;
                  const receipts = yield* Effect.serviceOption(
                    CommandReceiptStore.CommandReceiptStoreV2,
                  );
                  if (Option.isNone(receipts)) return yield* error;
                  const receipt = yield* receipts.value
                    .getByCommandId(commandId)
                    .pipe(Effect.mapError(unavailable));
                  return yield* new OrchestratorMcpFailure({
                    code: error.code,
                    message: error.message,
                    ...(error.requestId === undefined ? {} : { requestId: error.requestId }),
                    ...(error.lastConfirmedStage === undefined
                      ? {}
                      : { lastConfirmedStage: error.lastConfirmedStage }),
                    ...(Option.isNone(receipt) ? { launchReceipt: "absent" as const } : {}),
                  });
                }),
              }),
            ),
          )
          .pipe(
            Effect.mapError((error) =>
              error._tag === "ThreadLaunchError" ? launchFailure(error) : error,
            ),
          );
        const thread = result.projection.thread;
        const run = result.projection.runs.find((run) => run.userMessageId === messageId);
        // A retry leaves the thread's group to the user. One that raced the first call only
        // shows as resumed.
        if (caller !== undefined && !launchedBefore && !result.resumed)
          yield* SpawnGroup.groupSpawnedThread(scope, context.threads, caller.id, (group) =>
            SpawnGroup.joinSpawnGroup(context.threads, thread.id, group),
          );
        const link = McpInvocationContext.threadLinkFor(scope, thread.id, thread.title);
        if (input.notifyOnCompletion === true && caller !== undefined && run !== undefined)
          yield* notifyWhenLaunchEnds({
            callerId: caller.id,
            threadId: thread.id,
            projectId: thread.projectId,
            runId: run.id,
            link,
          });
        const modelSelection = run?.modelSelection ?? thread.modelSelection;
        const driver = yield* ProviderRegistry.ProviderRegistry.pipe(
          Effect.flatMap((registry) => registry.getProviders),
          Effect.map(
            (providers) =>
              providers.find((provider) => provider.instanceId === modelSelection.instanceId)
                ?.driver,
          ),
          Effect.orElseSucceed(() => undefined),
        );
        return {
          threadId: thread.id,
          link,
          projectId: thread.projectId,
          modelSelection,
          ...(driver === undefined || driver === "remote" ? {} : { driver }),
          runId: run?.id ?? null,
          ...(run === undefined
            ? {}
            : {
                purpose: executionPurposeOf(run),
                warnings: executionPurposeWarnings(executionPurposeOf(run)),
              }),
          status: run?.status ?? null,
        };
      }).pipe(Effect.provide(Prism.layer)),
    "stamped",
  ),
  t3_thread_import: McpToolAccess.startsThreads(
    (input) => input,
    (input, { runtimeMode, interactionMode, linkOrigin }) =>
      Effect.gen(function* () {
        // The receiving half of a move, which only arrives over a link.
        const scope = yield* McpInvocationContext.McpInvocationContext;
        if (scope.client?.linked !== true)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "Only a linked environment moving a thread here can import one.",
          });
        if (input.messages.some((message) => Option.isNone(DateTime.make(message.createdAt))))
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Every message needs a createdAt that is a date.",
          });
        const projects = yield* access;
        const project = yield* projects
          .getById(input.projectId)
          .pipe(Effect.mapError(unavailable), Effect.map(Option.getOrUndefined));
        if (project === undefined)
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "The project was not found.",
          });
        if (input.subagentBranches?.length && input.bundle === undefined)
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Subagent branches require a Git bundle.",
          });
        if (input.worktreePath !== undefined && input.bundle !== undefined)
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "A bundle lands in a new worktree; omit worktreePath.",
          });
        const worktreePath =
          input.worktreePath === undefined
            ? undefined
            : yield* projectWorktreePath(project.workspaceRoot, input.worktreePath);
        const cwd = worktreePath ?? project.workspaceRoot;
        const registry = yield* ProviderRegistry.ProviderRegistry;
        const { instanceId, options } = input.modelSelection;
        let providers = yield* registry.getProviders;
        const workspaceSnapshot = providers
          .find((candidate) => candidate.instanceId === instanceId)
          ?.workspaceSnapshots?.find((snapshot) => snapshot.cwd === cwd);
        if (runtimeMode !== "full-access" && options?.length && workspaceSnapshot === undefined) {
          const scanCwd = yield* projects.workspaceScanDirectory(cwd);
          providers = yield* registry.refreshWorkspaceSnapshot({ instanceId, cwd, scanCwd });
        }
        const provider = OrchestrationMcp.withWorkspaceModels(providers, cwd).find(
          (candidate) => candidate.instanceId === instanceId,
        );
        yield* refuseAgentModePick({
          callerRuntimeMode: runtimeMode,
          picked: input.modelSelection.options,
          descriptors: providerOptionDescriptors(provider),
          held: undefined,
        });
        // A mode this provider does not offer steps down, so the thread shows what it runs in.
        const offeredMode = yield* resolveRuntimeMode(runtimeMode, undefined, {
          modelSelection: input.modelSelection,
          supportedRuntimeModes: provider?.supportedRuntimeModes,
        });
        const imports = yield* ThreadImportService.ThreadImportService;
        const handoffs = yield* HandoffImport.HandoffImport;
        const bundle = input.bundle;
        const workspace =
          bundle === undefined
            ? undefined
            : handoffs.applyBundle({
                projectId: input.projectId,
                repoRoot: project.workspaceRoot,
                handoffId: input.source.handoffId,
                fenced: linkOrigin !== undefined && linkOriginIsFenced(linkOrigin),
                bundle,
                subagentBranches: input.subagentBranches,
                uploadOwner: McpInvocationContext.pendingUploadOwner(scope),
              });
        // A moved thread keeps its group only where Thread groups is on.
        const { group, ...moved } = input;
        return yield* imports
          .importThread({
            ...moved,
            ...(scope.threadGroups === true && group !== undefined ? { group } : {}),
            ...(worktreePath === undefined ? {} : { worktreePath }),
            runtimeMode: offeredMode,
            interactionMode,
            linkOrigin,
            ...(workspace === undefined ? {} : { workspace }),
          })
          .pipe(
            Effect.mapError((error) =>
              error._tag === "OrchestratorMcpFailure"
                ? error
                : new OrchestratorMcpFailure({
                    code:
                      error._tag === "ThreadImportProjectMismatchError" ||
                      error._tag === "ThreadImportOtherLinkError"
                        ? "invalid_request"
                        : "orchestration_error",
                    message: error.message,
                  }),
            ),
          );
      }),
    // A moved thread carries the link that moved it, like a launch.
    "stamped",
  ),
  t3_project_list: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const { scope, target } = yield* remoteTarget(input);
      if (target !== undefined) {
        const forwarding = yield* PeerForwarding.PeerForwarding;
        return yield* forwarding.call(scope, ProjectToolkit.tools.t3_project_list, target, input);
      }
      const projects = yield* access;
      // Identities are resolved: linked environments find this side's project by repository.
      const page = yield* projects
        .listPage({ cursor: input.cursor ?? 0, limit: input.limit ?? 20 })
        .pipe(Effect.mapError(unavailable));
      return { ...page, projects: page.projects.map(yield* withSavedProjectSettings) };
    }),
  ),
  t3_project_read: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const projects = yield* access;
      const result = yield* projects.getById(input.projectId).pipe(Effect.mapError(unavailable));
      if (Option.isNone(result))
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "The project was not found.",
        });
      return (yield* withSavedProjectSettings)(result.value);
    }),
  ),
  t3_project_create: McpToolAccess.writesEnvironment(
    ({ workspaceRoot, clientRequestId: _key, ...input }, check) =>
      Effect.gen(function* () {
        const projects = yield* Project.ProjectService;
        if (workspaceRoot === undefined) {
          // Project creation records no model default (only an update does), so
          // reject what this mode would otherwise drop silently.
          if (
            (input.scripts?.length ?? 0) > 0 ||
            (input.trackedFolders?.length ?? 0) > 0 ||
            input.createWorkspaceRootIfMissing !== undefined ||
            (input.defaultModelSelection !== undefined && input.defaultModelSelection !== null)
          )
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message:
                "A project started from its title takes only a title; set scripts or defaultModelSelection afterwards with t3_project_update.",
            });
          const folders = yield* ManagedProjectFolders.ManagedProjectFolders;
          const request = yield* CurrentRequest;
          const context = yield* Effect.context<Effect.Services<typeof check>>();
          const created = yield* folders
            .createNamedProject({
              name: input.title,
              ...(input.scripts === undefined ? {} : { scripts: input.scripts }),
              ...(request === undefined ? {} : { request }),
              recheck: check.pipe(Effect.provideContext(context), Effect.asVoid),
            })
            .pipe(
              Effect.mapError((error) =>
                error._tag === "OrchestratorMcpFailure"
                  ? error
                  : new OrchestratorMcpFailure({
                      code: "orchestration_error",
                      message: error.message,
                    }),
              ),
            );
          const project = yield* projects
            .getById(created.projectId)
            .pipe(
              Effect.mapError(unavailable),
              Effect.flatMap(
                Option.match({ onNone: () => Effect.fail(unavailable()), onSome: Effect.succeed }),
              ),
            );
          return {
            ...(yield* withSavedProjectSettingsAfterCreate)(project),
            ...(created.commitError === undefined ? {} : { commitError: created.commitError }),
          };
        }
        if (input.defaultModelSelection !== undefined && input.defaultModelSelection !== null)
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message:
              "Creating a project does not set its default model; set defaultModelSelection afterwards with t3_project_update.",
          });
        const commandId = yield* newCommandId();
        const created = yield* projects
          .create({ ...input, workspaceRoot, commandId, projectId: ProjectId.make(commandId) })
          .pipe(Effect.mapError(projectFailure));
        return (yield* withSavedProjectSettingsAfterCreate)(created);
      }),
  ),
  t3_project_update: McpToolAccess.writesEnvironment((input) =>
    Effect.gen(function* () {
      const projects = yield* Project.ProjectService;
      const updated = yield* projects
        .update({ ...input, commandId: yield* newCommandId() })
        .pipe(Effect.mapError(projectFailure));
      return (yield* withSavedProjectSettings)(updated);
    }),
  ),
  t3_project_delete: McpToolAccess.writesEnvironment((input) =>
    Effect.gen(function* () {
      const requester = yield* agentProjectDeleteRequester(input.projectId);
      const projects = yield* Project.ProjectService;
      const clones = yield* ProjectCloneTracker.ProjectCloneTracker;
      const agentProjects = {
        ...projects,
        delete: (deletion: Project.ProjectDeleteInput) =>
          projects.delete({ ...deletion, requester }),
      };
      return yield* mutateProjectWithClone(agentProjects, clones, {
        ...input,
        type: "project.delete",
        commandId: yield* newCommandId(),
      }).pipe(Effect.mapError(projectFailure));
    }),
  ),
  t3_project_clone: McpToolAccess.writesEnvironment(
    (input) =>
      Effect.gen(function* () {
        const repositories = yield* Repositories.SourceControlRepositoryService;
        // cloneRepository owns preparation too, including parent-directory
        // creation. It must run after the durable attempt, once per action.
        // Agents' MCP calls have their own long budget, and an aborted call interrupts git.
        return yield* externalDispatch(
          repositories.cloneRepository(input, { timeoutMs: null }),
        ).pipe(
          Effect.mapError((error) =>
            error._tag === "OrchestratorMcpFailure"
              ? error
              : new OrchestratorMcpFailure({
                  code: "orchestration_error",
                  message: error.detail,
                }),
          ),
        );
      }),
    "external-unknown",
  ),
});
import { externalDispatch } from "../../McpRequestReceipts.ts";
