import {
  CommandId,
  MessageId,
  ProjectId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  type NodeId,
  type ProviderSessionId,
  type ScheduledTaskId,
  type TurnItemId,
  type EnvironmentId,
} from "@t3tools/contracts/baseSchemas";
import { canonicalJsonDigest } from "@t3tools/contracts/canonicalDigest";
import {
  type ChatAttachment,
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
} from "@t3tools/contracts/chatAttachment";
import type { AgreementMark } from "@t3tools/contracts/consultation";
import type { OutboundMessageAttribution } from "@t3tools/contracts/composerContext";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  type OrchestrationV2ShellThreadStatus,
  type OrchestrationV2SearchThreadInput,
  type OrchestrationV2SearchThreadResult,
  type OrchestrationV2ProjectedTurnItem,
  type OrchestrationV2StopWorkflowInput,
  type OrchestrationV2ForceStopThreadInput,
  type OrchestrationV2ForceStopThreadResult,
  type OrchestrationV2Actor,
  type OrchestrationV2Command,
  type OrchestrationV2GetTurnItemResult,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2CreationSource,
  type OrchestrationV2LinkedSender,
  type OrchestrationV2ThreadReference,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadShellSnapshot,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadTranscript,
  type OrchestrationV2TurnItem,
  isCompactionCommandMessage,
  isDelegatedAppThread,
  isListedThreadLineage,
  isOrchestrationV2WorkActive,
  OrchestrationV2StopWorkflowError,
  OrchestrationV2ForceStopThreadError,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { resolveProjectProviderInstanceEnabled } from "@t3tools/contracts/settings";
import {
  type ActiveThreadListEntry,
  type ProjectionRecordField,
  type ProjectionRecordFilter,
  type ProjectionRecords,
  type ShellSnapshotOptions,
  ProjectionStoreThreadNotFoundError,
} from "./ProjectionStore.ts";
import {
  delegatedTaskProgress,
  delegatedTaskReportRuns,
} from "@t3tools/provider-core/server/subagentProjection";
import {
  derivePendingBackgroundWork,
  turnItemUpdateCanEndBackgroundWork,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { latestUnheldRun, runRanAfter } from "@t3tools/shared/orchestrationV2ThreadError";
import { threadTranscriptHeader } from "@t3tools/shared/threadTranscript";
import { AgentScope } from "@t3tools/shared/AgentScope";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as RcMap from "effect/RcMap";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import { isRunBy } from "./captain.ts";
import * as CommandOutputHub from "./CommandOutputHub.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import { isDirectUserMessage, providerTurnCapabilities } from "./CommandPolicy.ts";
import { subagentDescendants } from "../childThreads/retirement.ts";
import { readStopDescendants } from "../childThreads/stopDescendants.ts";
import { ForkProviderlessMessages } from "../fork/ForkProviderlessMessages.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as HistoryReads from "../diagnostics/HistoryReads.ts";
import { projectedRowEncodedBytes } from "./threadHistoryPaging.ts";
import { threadPullRequestsOf } from "../sourceControl/threadPullRequests.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import { DispatchModeLimit, exceededDispatchModeLimit } from "./DispatchModeLimit.ts";
import { isToolOutputExpired, projectTurnItemForDetail } from "./WireProjection.ts";
import {
  answeringRestartContinuation,
  cancelledBeforeStart,
  isRestartNoteSource,
  neverStarted,
  otherLostWorkOwners,
  restartContinuedRunIds,
} from "./RestartBackgroundNote.ts";
import { contextBoundaryOrdinal } from "./contextBoundary.ts";
import * as LegacyV1ThreadImporter from "./legacy/LegacyV1ThreadImporter.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import { checkOutput, outputRequestProblem, wasCutOwingOutput } from "./runOutput.ts";
import { routineSpan } from "@t3tools/shared/observability";
import * as RecoveryHooks from "../prism/RecoveryHooks.ts";
import { waitForRecovery, RecoveryWaitState } from "../peer/recoveryWait.ts";

/** The run without lost work of runs the wait is not for, which is only recorded on it. */
function withOwnLostWork(
  run: OrchestrationV2Run,
  owns: (runId: RunId) => boolean,
): OrchestrationV2Run {
  const lost = run.restartCancelledBackgroundWork;
  return lost === undefined
    ? run
    : {
        ...run,
        restartCancelledBackgroundWork: lost.filter((work) => owns(work.runId ?? run.id)),
      };
}

/** A wake for the provider's own background work, not one of T3 Code's notices. */
function reportsBackgroundWork(
  message: Pick<OrchestrationV2ConversationMessage, "creationSource" | "notification">,
): boolean {
  const kind = message.notification?.source.kind;
  // Pull request watches are monitors too, but only a provider's own wake is created by it.
  return (
    message.creationSource === "provider" ||
    kind === "command" ||
    kind === "subagent" ||
    kind === "background_task"
  );
}

export type ThreadManagementSendMode = "auto" | "queue" | "steer" | "restart";

export interface ThreadManagementProvenance {
  readonly createdBy: OrchestrationV2Actor;
  readonly creationSource: OrchestrationV2CreationSource;
}

export function withCreationProvenance(
  command: OrchestrationV2Command,
  provenance: ThreadManagementProvenance,
): OrchestrationV2Command {
  switch (command.type) {
    case "thread.create": {
      // Only the server can supply these fields when launching a thread.
      const {
        linkOrigin: _linkOrigin,
        delegatedFrom: _delegatedFrom,
        launchedFrom: _launchedFrom,
        initialMessage: _initialMessage,
        reviewPullRequest: _reviewPullRequest,
        workflowRun: _workflowRun,
        ...rest
      } = command;
      return { ...rest, ...provenance };
    }
    case "message.dispatch": {
      const {
        senderThreadId: _sender,
        linkedSender: _linked,
        scheduledTaskId: _schedule,
        ...message
      } = command;
      return { ...message, ...provenance };
    }
    case "thread.fork": {
      // Fork: only the server opens a consultation.
      const { initialMessage: _initialMessage, ...fork } = command;
      return { ...fork, ...provenance };
    }
    case "runtime-request.respond":
    case "thread.merge_back":
    case "delegated_task.request":
    case "queued-message.promote-to-steer":
      return { ...command, ...provenance };
    default:
      return command;
  }
}

function existingThreadIdsForCommand(
  command: OrchestrationV2ServerCommand,
): ReadonlyArray<ThreadId> {
  switch (command.type) {
    case "thread.create":
      return [];
    // Read-state commands only rewrite the thread payload's visited/unread
    // watermark and open stats; they never touch messages, so they do not need the imported
    // v1 transcript hydrated first. Visits fire on every thread-activity bump
    // while a thread is open, so keeping them off the import path matters.
    case "thread.visit":
    case "thread.mark-unread":
      return [];
    case "thread.fork":
      return [command.sourceThreadId];
    case "thread.merge_back":
      return command.sourceThreadId === command.targetThreadId
        ? [command.sourceThreadId]
        : [command.sourceThreadId, command.targetThreadId];
    case "delegated_task.request":
    case "delegated_task.group.request":
    case "delegated_task.wake-policy":
    case "delegated_task.group-cancel":
    case "delegated_task.group-cancel.release":
    case "delegated_task.completion-delivery.acknowledge":
    case "delegated_task.completion-delivery.dispose":
    case "delegated_task.remote.request":
    case "delegated_task.remote.group.request":
    case "delegated_task.remote.launch":
    case "delegated_task.remote.attach":
    case "delegated_task.remote.observe":
    case "delegated_task.remote.complete":
    case "delegated_task.remote.start":
    case "delegated_task.remote.stop":
      return [command.parentThreadId];
    case "thread.created.record":
      return command.parentThreadId === command.targetThreadId
        ? [command.parentThreadId]
        : [command.parentThreadId, command.targetThreadId];
    default:
      return [command.threadId];
  }
}

export type ThreadManagementTerminalRunStatus = Extract<
  OrchestrationV2Run["status"],
  "completed" | "failed" | "cancelled" | "interrupted" | "rolled_back"
>;

export interface ThreadManagementSendInput {
  /** Fork: the outcome of a consultation, never a child notice (toolboxmd/chromeria#1602). */
  readonly agreement?: AgreementMark;
  readonly outboundMessage?: OutboundMessageAttribution;
  readonly purposeIntent?: import("@t3tools/contracts/executionPurpose").PurposeIntent | undefined;
  readonly purposeSource?:
    | import("@t3tools/contracts/executionPurpose").ExecutionPurpose
    | undefined;
  readonly projectId: ProjectId;
  readonly commandId: CommandId;
  readonly threadId: ThreadId;
  readonly messageId: MessageId;
  readonly scheduledTaskId?: ScheduledTaskId;
  readonly senderThreadId?: ThreadId;
  readonly linkedSender?: OrchestrationV2LinkedSender;
  /** Constructed only by the authenticated pair owner, never decoded from tool inputs. */
  readonly remoteDescendant?: {
    readonly taskId: NodeId;
    readonly environmentId: EnvironmentId;
    readonly threadId: ThreadId;
    readonly runId?: RunId;
  };
  readonly text: string;
  readonly attachments: ReadonlyArray<ChatAttachment>;
  readonly modelSelection?: ModelSelection;
  readonly mode: ThreadManagementSendMode;
  /** Start a new provider session; the orchestrator queues it instead of steering. */
  readonly freshContext?: boolean;
  /** Ask the run for a result as data matching this JSON Schema; it is queued, never steered. */
  readonly outputSchema?: Readonly<Record<string, Schema.Json>>;
  readonly createdBy: OrchestrationV2Actor;
  readonly creationSource: OrchestrationV2CreationSource;
}

export interface ThreadManagementSendResult {
  readonly dispatch: Orchestrator.OrchestratorV2DispatchResult;
  readonly message: OrchestrationV2ConversationMessage;
  readonly run: OrchestrationV2Run;
  /** Null for notifications and queued sends; a queued user item materializes on turn start. */
  readonly turnItem: Extract<OrchestrationV2TurnItem, { readonly type: "user_message" }> | null;
  readonly delivery: "started" | "queued" | "steered" | "restarted";
  /** With `steered`: whether the provider has read the message yet. */
  readonly read?: boolean;
}

export interface ThreadManagementWaitInput {
  readonly questionCursor?: string;
  readonly projectId: ProjectId;
  readonly threadId: ThreadId;
  readonly runId?: RunId;
  readonly timeoutMs: number;
  /**
   * Also wait until the thread's own delegated work settles: an ended run
   * still owes the thread's answer while a child, a background task or a
   * completion delivery will wake it again, as a delegated task's result does.
   */
  readonly untilDelegatedWorkSettled?: boolean;
  /**
   * Also wait until the run has the result it was asked for. A turn may end without one while
   * its agent waits to be woken, and submit it from a later turn.
   */
  readonly untilOutput?: boolean;
  /** Return as soon as the run leaves the queue: it started, or Send now moved its message. */
  readonly untilStarted?: boolean;
  /** Gives up the wait early, as its timeout does. */
  readonly giveUp?: Effect.Effect<void>;
}

export interface ThreadManagementWaitResult {
  readonly pendingQuestionRequestIds?: ReadonlyArray<RuntimeRequestId>;
  readonly threadId: ThreadId;
  readonly run: OrchestrationV2Run | null;
  readonly timedOut: boolean;
  /** With `untilDelegatedWorkSettled`, once settled: the run with the thread's final answer. */
  readonly resultRun?: OrchestrationV2Run;
}

export interface ThreadManagementInterruptInput {
  readonly projectId: ProjectId;
  readonly commandId: CommandId;
  readonly threadId: ThreadId;
  readonly runId?: RunId;
  /** Target the current restart continuation of the named run. */
  readonly followRestart?: boolean;
  readonly reason?: string;
  /** The thread whose agent asked for the stop. */
  readonly stoppedBy?: OrchestrationV2ThreadReference;
}

export type ThreadManagementInterruptResult =
  | {
      readonly type: "interrupt_requested";
      readonly run: OrchestrationV2Run;
      readonly dispatch: Orchestrator.OrchestratorV2DispatchResult;
    }
  | { readonly type: "no_active_run" }
  | {
      readonly type: "already_terminal";
      readonly run: OrchestrationV2Run & { readonly status: ThreadManagementTerminalRunStatus };
    };

export class ThreadManagementThreadNotFoundError extends Schema.TaggedError<ThreadManagementThreadNotFoundError>()(
  "ThreadManagementThreadNotFoundError",
  {
    projectId: ProjectId,
    threadId: ThreadId,
  },
) {
  override get message(): string {
    return `Thread ${this.threadId} was not found in project ${this.projectId}.`;
  }
}

export class ThreadTranscriptTooLargeError extends Schema.TaggedError<ThreadTranscriptTooLargeError>()(
  "ThreadTranscriptTooLargeError",
  { threadId: ThreadId },
) {
  override get message(): string {
    return "The thread transcript exceeds the file attachment limit.";
  }
}

export class ThreadManagementRunNotFoundError extends Schema.TaggedError<ThreadManagementRunNotFoundError>()(
  "ThreadManagementRunNotFoundError",
  {
    threadId: ThreadId,
    runId: RunId,
  },
) {
  override get message(): string {
    return `Run ${this.runId} does not belong to thread ${this.threadId}.`;
  }
}

export class ThreadManagementThreadArchivedError extends Schema.TaggedError<ThreadManagementThreadArchivedError>()(
  "ThreadManagementThreadArchivedError",
  {
    threadId: ThreadId,
  },
) {
  override get message(): string {
    return `Thread ${this.threadId} is archived and cannot receive messages.`;
  }
}

export class ThreadManagementNoSteerableRunError extends Schema.TaggedError<ThreadManagementNoSteerableRunError>()(
  "ThreadManagementNoSteerableRunError",
  {
    threadId: ThreadId,
  },
) {
  override get message(): string {
    return `Thread ${this.threadId} has no running turn that can be restarted.`;
  }
}

export class ThreadManagementRunOutputRejectedError extends Schema.TaggedError<ThreadManagementRunOutputRejectedError>()(
  "ThreadManagementRunOutputRejectedError",
  {
    threadId: ThreadId,
    /** One of a few fixed sentences. What a submission got wrong is in `cause`. */
    problem: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.problem;
  }
}

export class ThreadManagementAncestorDeliveryModeError extends Schema.TaggedError<ThreadManagementAncestorDeliveryModeError>()(
  "ThreadManagementAncestorDeliveryModeError",
  { threadId: ThreadId, senderThreadId: ThreadId, mode: Schema.Literals(["steer", "restart"]) },
) {
  override get message(): string {
    return "Ancestor threads receive descendant messages as queued notices; use mode auto or queue.";
  }
}

export class ThreadManagementAncestryUnavailableError extends Schema.TaggedError<ThreadManagementAncestryUnavailableError>()(
  "ThreadManagementAncestryUnavailableError",
  {
    threadId: ThreadId,
    senderThreadId: ThreadId,
    atThreadId: ThreadId,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `Unable to determine whether thread ${this.threadId} is an ancestor of ${this.senderThreadId}.`;
  }
}

export class ThreadManagementThreadNotInterruptibleError extends Schema.TaggedError<ThreadManagementThreadNotInterruptibleError>()(
  "ThreadManagementThreadNotInterruptibleError",
  {
    threadId: ThreadId,
    runId: RunId,
  },
) {
  override get message(): string {
    return `Run ${this.runId} is not currently interruptible.`;
  }
}

export class ThreadManagementProjectionLoadError extends Schema.TaggedError<ThreadManagementProjectionLoadError>()(
  "ThreadManagementProjectionLoadError",
  {
    projectId: ProjectId,
    threadId: ThreadId,
    afterDispatch: Schema.optionalKey(Schema.Literal(true)),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Unable to load thread ${this.threadId} in project ${this.projectId}.`;
  }
}

export class ThreadManagementProjectThreadsListError extends Schema.TaggedError<ThreadManagementProjectThreadsListError>()(
  "ThreadManagementProjectThreadsListError",
  {
    projectId: Schema.optional(ProjectId),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return this.projectId === undefined
      ? "Unable to list threads."
      : `Unable to list threads in project ${this.projectId}.`;
  }
}

export class ThreadManagementDurableRunProjectionError extends Schema.TaggedError<ThreadManagementDurableRunProjectionError>()(
  "ThreadManagementDurableRunProjectionError",
  {
    threadId: ThreadId,
    messageId: MessageId,
  },
) {
  override get message(): string {
    return `Message ${this.messageId} was accepted on thread ${this.threadId} without a durable run projection.`;
  }
}

export class ThreadManagementWorktreeRestoreError extends Schema.TaggedError<ThreadManagementWorktreeRestoreError>()(
  "ThreadManagementWorktreeRestoreError",
  {
    threadId: ThreadId,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    const detail = this.cause instanceof Error ? ` ${this.cause.message}` : "";
    return `Couldn't recreate the missing workspace of thread ${this.threadId}, so the message was not sent.${detail}`;
  }
}

export class ThreadManagementProviderInstanceDisabledError extends Schema.TaggedError<ThreadManagementProviderInstanceDisabledError>()(
  "ThreadManagementProviderInstanceDisabledError",
  {
    projectId: ProjectId,
    instanceId: ProviderInstanceId,
  },
) {
  override get message(): string {
    return `Provider instance "${this.instanceId}" is disabled for project ${this.projectId}.`;
  }
}

export class ThreadManagementBackgroundWaitError extends Schema.TaggedError<ThreadManagementBackgroundWaitError>()(
  "ThreadManagementBackgroundWaitError",
  {
    threadId: ThreadId,
    reason: Schema.Literals([
      "unsupported",
      "user_action_unsupported",
      "unavailable",
      "failed",
      "unmatched",
    ]),
    unmatchedKind: Schema.optional(
      Schema.Literals(["finished", "never_listed", "foreground_subagent"]),
    ),
    awaited: Schema.optional(Schema.Boolean),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    switch (this.reason) {
      case "unsupported":
        return "This provider cannot mark background work as awaited.";
      case "user_action_unsupported":
        return "This provider keeps the thread Working while it waits, so it cannot show that the wait needs the user. Nothing was marked. Tell the user in your message what they must do, then call again without `needsUserAction`.";
      case "unavailable":
        return "This thread has no live provider session.";
      case "failed":
        if (this.awaited === false) {
          return "T3 did not record this change: the session was too busy to answer. Call `t3_background_wait` again with the same input.";
        }
        return "T3 did not record this change: the session was too busy to answer. Until a wait is recorded, this thread shows as done while the work still runs. Call `t3_background_wait` again with the same IDs before you end your turn, more than once if needed.";
      case "unmatched":
        if (this.unmatchedKind === "foreground_subagent") {
          return "T3 recorded this wait, but it cannot wake you: Claude Code stops these tasks as soon as the subagent that started them ends its turn. If you are that subagent, do not end your turn yet. Wait for them within this turn, read their output, then report.";
        }
        return "None of these IDs is running background work on this thread, so this request registers no wait for them. If the task already finished, read its output now. Otherwise pass the task ID of a background command or Monitor you started. Subagent, Agent tool, and Workflow runs already keep the thread working until they finish, and delegate_task IDs don't go here either.";
    }
  }
}

export const ThreadManagementError = Schema.Union([
  ThreadManagementThreadNotFoundError,
  ThreadManagementRunNotFoundError,
  ThreadManagementThreadArchivedError,
  ThreadManagementNoSteerableRunError,
  ThreadManagementRunOutputRejectedError,
  ThreadManagementAncestorDeliveryModeError,
  ThreadManagementAncestryUnavailableError,
  ThreadManagementThreadNotInterruptibleError,
  ThreadManagementProjectionLoadError,
  ThreadManagementProjectThreadsListError,
  ThreadManagementDurableRunProjectionError,
  ThreadManagementProviderInstanceDisabledError,
  ThreadManagementWorktreeRestoreError,
]);
export type ThreadManagementError = typeof ThreadManagementError.Type;

type ThreadManagementFailure = ThreadManagementError | Orchestrator.OrchestratorV2Error;

export interface ThreadManagementServiceShape {
  readonly outboundMessages: Orchestrator.OrchestratorV2["Service"]["outboundMessages"];
  readonly inboundMessages: Orchestrator.OrchestratorV2["Service"]["inboundMessages"];
  readonly withAgentLinkLock: ThreadCommandExecutor.ThreadCommandExecutor["Service"]["withLinkLock"];
  readonly searchThreadStream: (
    input: OrchestrationV2SearchThreadInput,
  ) => Stream.Stream<OrchestrationV2SearchThreadResult, Orchestrator.OrchestratorV2Error>;
  readonly searchThread: (
    input: OrchestrationV2SearchThreadInput,
  ) => Effect.Effect<OrchestrationV2SearchThreadResult, Orchestrator.OrchestratorV2Error>;
  readonly ensureLegacyTranscript: (
    threadId: ThreadId,
  ) => Effect.Effect<void, LegacyV1ThreadImporter.LegacyV1ThreadImportError>;
  readonly dispatch: (
    command:
      | OrchestrationV2ServerCommand
      | Orchestrator.QueuedRunEditCommand
      | Orchestrator.ThreadGroupSetCommand,
  ) => Effect.Effect<
    Orchestrator.OrchestratorV2DispatchResult,
    Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
  >;
  readonly getThreadHistoryPage: (
    ...args: [
      ...Parameters<Orchestrator.OrchestratorV2["Service"]["getThreadHistoryPage"]>,
      throughStart?: boolean,
    ]
  ) => ReturnType<Orchestrator.OrchestratorV2["Service"]["getThreadHistoryPage"]>;
  readonly getTimelinePage: Orchestrator.OrchestratorV2["Service"]["getTimelinePage"];
  readonly getMessageCount: Orchestrator.OrchestratorV2["Service"]["getMessageCount"];
  readonly getRunCount: Orchestrator.OrchestratorV2["Service"]["getRunCount"];
  readonly getMessagesById: Orchestrator.OrchestratorV2["Service"]["getMessagesById"];
  readonly getTurnItem: (input: {
    readonly threadId: ThreadId;
    readonly itemId: TurnItemId;
  }) => Effect.Effect<OrchestrationV2GetTurnItemResult, Orchestrator.OrchestratorV2Error>;
  readonly getThreadRecords: Orchestrator.OrchestratorV2["Service"]["getThreadRecords"];
  readonly getWorkspaceMoveBlocker: Orchestrator.OrchestratorV2["Service"]["getWorkspaceMoveBlocker"];
  readonly hasUnsettledCheckpointCapture: Orchestrator.OrchestratorV2["Service"]["hasUnsettledCheckpointCapture"];
  readonly getThreadIdsMovingWith: Orchestrator.OrchestratorV2["Service"]["getThreadIdsMovingWith"];
  readonly hasUnreadSteer: Orchestrator.OrchestratorV2["Service"]["hasUnreadSteer"];
  readonly awaitActiveSteerDelivery: Orchestrator.OrchestratorV2["Service"]["awaitActiveSteerDelivery"];
  /**
   * Ends once a person steers the thread's turn, or at once while their last steer is unread. A
   * tool that only waits races this, as the agent reads the message after the tool returns.
   */
  readonly awaitUserSteer: (threadId: ThreadId) => Effect.Effect<void>;
  readonly getThreadProjection: (
    threadId: ThreadId,
  ) => Effect.Effect<OrchestrationV2ThreadProjection, Orchestrator.OrchestratorV2Error>;
  readonly getCheckpointContext: Orchestrator.OrchestratorV2["Service"]["getCheckpointContext"];
  readonly getThreadSnapshot: Orchestrator.OrchestratorV2["Service"]["getThreadSnapshot"];
  readonly getThreadTranscript: (
    threadId: ThreadId,
  ) => Effect.Effect<
    OrchestrationV2ThreadTranscript,
    Orchestrator.OrchestratorV2Error | ThreadTranscriptTooLargeError,
    ServerEnvironment.ServerEnvironmentIdentity
  >;
  readonly getThreadSnapshotWindow: Orchestrator.OrchestratorV2["Service"]["getThreadSnapshotWindow"];
  readonly getProjectThreadRecords: <K extends ProjectionRecordField>(
    input: { readonly projectId: ProjectId; readonly threadId: ThreadId },
    fields: ReadonlyArray<K>,
    filter?: ProjectionRecordFilter,
  ) => Effect.Effect<
    ProjectionRecords<K>,
    ThreadManagementProjectionLoadError | ThreadManagementThreadNotFoundError
  >;
  readonly getAgentAwarenessSnapshot: Orchestrator.OrchestratorV2["Service"]["getAgentAwarenessSnapshot"];
  readonly getShellSnapshot: (
    options?: Pick<
      ShellSnapshotOptions,
      | "location"
      | "projectId"
      | "unsettledOnly"
      | "activityCandidatesOnly"
      | "worktreePath"
      | "threadIds"
      | "groupId"
    >,
  ) => Effect.Effect<OrchestrationV2ThreadShellSnapshot, Orchestrator.OrchestratorV2Error>;
  readonly listActiveSubagentThreadIds: Orchestrator.OrchestratorV2["Service"]["listActiveSubagentThreadIds"];
  readonly countThreads: Orchestrator.OrchestratorV2["Service"]["countThreads"];
  readonly listActiveShellIndex: Orchestrator.OrchestratorV2["Service"]["listActiveShellIndex"];
  readonly listActiveThreadPage: Orchestrator.OrchestratorV2["Service"]["listActiveThreadPage"];
  readonly listOlderSettledThreads: Orchestrator.OrchestratorV2["Service"]["listOlderSettledThreads"];
  readonly readShellSnapshot: (
    options?: Pick<ShellSnapshotOptions, "location" | "familyOf" | "worktreePath" | "threadIds">,
  ) => Effect.Effect<
    Effect.Effect<OrchestrationV2ThreadShellSnapshot, Orchestrator.OrchestratorV2Error>,
    Orchestrator.OrchestratorV2Error
  >;
  readonly getThreadShell: Orchestrator.OrchestratorV2["Service"]["getThreadShell"];
  readonly listAppOwnedChildThreadIds: Orchestrator.OrchestratorV2["Service"]["listAppOwnedChildThreadIds"];
  readonly findAppOwnedTaskThreadId: Orchestrator.OrchestratorV2["Service"]["findAppOwnedTaskThreadId"];
  readonly getThreadLinkMetadata: Orchestrator.OrchestratorV2["Service"]["getThreadLinkMetadata"];
  readonly getThreadTitles: Orchestrator.OrchestratorV2["Service"]["getThreadTitles"];
  /** Omit `projectId` to list every project's threads. Side chats and workflow steps are never listed. */
  readonly listProjectThreads: (input: {
    readonly threadId?: ThreadId | undefined;
    readonly projectId?: ProjectId | undefined;
    readonly includeSubagents: boolean;
    readonly excludeLocalSubagents?: boolean;
    readonly liveCandidatesOnly?: boolean;
    /** Lists archived threads instead of active ones. */
    readonly archived?: boolean;
    /** Reads `knownStatus` and leaves out threads known to have another status. */
    readonly statuses?: ReadonlyArray<OrchestrationV2ShellThreadStatus> | undefined;
  }) => Effect.Effect<ReadonlyArray<ActiveThreadListEntry>, ThreadManagementError>;
  readonly sendToThread: (
    input: ThreadManagementSendInput,
  ) => Effect.Effect<ThreadManagementSendResult, ThreadManagementFailure>;
  /**
   * Send now for a scheduled task's or an agent's queued run: moves its message into the running
   * turn only when it steers that turn as is. False, or a refused dispatch, leaves the message queued.
   */
  readonly steerQueuedRun: (input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly queuedRunId: RunId;
  }) => Effect.Effect<
    boolean,
    Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
  >;
  /** Asks a captain's user something its turn does not wait for. */
  readonly askCaptainUser: (input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly question: string;
    readonly choices: ReadonlyArray<string>;
  }) => Effect.Effect<void, Orchestrator.OrchestratorV2Error>;
  /** Shows the user where a captain's work stands, on its card in the thread lists. */
  readonly setCaptainStatus: (input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly status: string;
  }) => Effect.Effect<void, Orchestrator.OrchestratorV2Error>;
  /** Stores what the thread's running turn returns, once it fits the schema that turn declared. */
  readonly submitRunOutput: (input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly json: string;
  }) => Effect.Effect<{ readonly runId: RunId }, ThreadManagementFailure>;
  readonly assertProviderInstanceEnabled: (input: {
    readonly projectId: ProjectId;
    readonly commandId: CommandId;
    readonly instanceId: ProviderInstanceId;
  }) => Effect.Effect<void, ThreadManagementProviderInstanceDisabledError>;
  readonly isProviderInstanceEnabledForProject: (input: {
    readonly projectId: ProjectId;
    readonly instanceId: ProviderInstanceId;
  }) => Effect.Effect<boolean>;
  /** Receipt replays start no work; skip enablement checks with the same command id so settings cannot reject accepted retries. */
  readonly hasReceipt: (commandId: CommandId) => Effect.Effect<boolean>;
  /** Only accepted commands made a message and a run; dispatch replays a rejected one. */
  readonly hasAcceptedReceipt: (commandId: CommandId) => Effect.Effect<boolean>;
  /** The thread a recorded command was accepted against, if it was recorded. */
  readonly receiptThreadId: (commandId: CommandId) => Effect.Effect<ThreadId | undefined>;
  readonly waitForThread: (
    input: ThreadManagementWaitInput,
  ) => Effect.Effect<ThreadManagementWaitResult, ThreadManagementError>;
  /** Waits for the agent's run and automatic follow-ups before settling or archiving.
   * A new user turn or an unsuccessful ending leaves the thread active. */
  readonly closeAfterRun: (input: {
    readonly action: "settle" | "archive";
    readonly projectId: ProjectId;
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly allowSettlement?: Effect.Effect<boolean>;
  }) => Effect.Effect<void, ThreadManagementFailure>;
  /** Settles or archives a thread; from its own running agent, only once the turn ends. */
  readonly closeThread: (input: {
    readonly action: "settle" | "archive";
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly byOwnAgent: boolean;
    readonly allowSettlement?: Effect.Effect<boolean> | undefined;
  }) => Effect.Effect<
    | { readonly sequence: number }
    | { readonly settlesWhenTurnEnds: true }
    | { readonly archivesWhenTurnEnds: true },
    Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
  >;
  readonly interruptThread: (
    input: ThreadManagementInterruptInput,
  ) => Effect.Effect<ThreadManagementInterruptResult, ThreadManagementFailure>;
  readonly stopWorkflow: (
    input: OrchestrationV2StopWorkflowInput,
  ) => Effect.Effect<void, OrchestrationV2StopWorkflowError>;
  /**
   * Kills the thread's agent for a provider that no longer responds, then ends
   * its turn as interrupted. Never kills a process other working threads share.
   */
  readonly forceStopThread: (
    input: OrchestrationV2ForceStopThreadInput,
  ) => Effect.Effect<OrchestrationV2ForceStopThreadResult, OrchestrationV2ForceStopThreadError>;
  readonly awaitBackgroundTasks: (input: {
    readonly threadId: ThreadId;
    readonly taskIds: ReadonlyArray<string>;
    readonly awaited: boolean;
    /** Only a person can end the awaited work; ignored when unmarking. */
    readonly needsUserAction?: boolean;
  }) => Effect.Effect<
    { readonly matched: ReadonlyArray<string>; readonly unmatched: ReadonlyArray<string> },
    ThreadManagementBackgroundWaitError
  >;
  readonly stopDelegatedTasks: (input: {
    readonly remoteDispatch?: Orchestrator.OrchestratorV2["Service"]["dispatch"];
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    /** When the user or agent asked, now by default. Threads moved here since then go on. */
    readonly requestedAt?: string | undefined;
    readonly reason?: string | undefined;
    readonly stoppedBy?: OrchestrationV2ThreadReference | undefined;
    readonly forkRetirementStop?:
      | {
          readonly ancestorThreadId: ThreadId;
          readonly originalToken: CommandId;
          readonly preCommit?: true | undefined;
        }
      | undefined;
    readonly beforeAncestorStop?: true | undefined;
  }) => Effect.Effect<
    void,
    Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
  >;
  readonly getThreadEventSequence: Orchestrator.OrchestratorV2["Service"]["getThreadEventSequence"];
  readonly recoverDelegatedTask: Orchestrator.OrchestratorV2["Service"]["recoverDelegatedTask"];
  readonly cancelDelegatedTask: Orchestrator.OrchestratorV2["Service"]["cancelDelegatedTask"];
  readonly recordRestartCutDecline: Orchestrator.OrchestratorV2["Service"]["recordRestartCutDecline"];
  readonly readRunRecovery: Context.Service.Shape<
    typeof RecoveryHooks.RecoveryHooks
  >["readRunRecovery"];
  readonly readRestartCutView: Orchestrator.OrchestratorV2["Service"]["readRestartCutView"];
  readonly delegatedTaskResultPending: Orchestrator.OrchestratorV2["Service"]["delegatedTaskResultPending"];
  readonly delegatedWaitState: Orchestrator.OrchestratorV2["Service"]["delegatedWaitState"];
  readonly recoveredQuestionPending: Orchestrator.OrchestratorV2["Service"]["recoveredQuestionPending"];
  readonly streamStoredEventsFrom: Orchestrator.OrchestratorV2["Service"]["streamStoredEventsFrom"];
  readonly streamDomainEvents: Orchestrator.OrchestratorV2["Service"]["streamDomainEvents"];
  readonly streamDomainEventsFrom: Orchestrator.OrchestratorV2["Service"]["streamDomainEventsFrom"];
  readonly streamReactorEvents: Orchestrator.OrchestratorV2["Service"]["streamReactorEvents"];
}

export class ThreadManagementService extends Context.Service<
  ThreadManagementService,
  ThreadManagementServiceShape
>()("t3/orchestration-v2/ThreadManagementService") {}

export const ACTIVE_RUN_STATUSES = [
  "preparing",
  "starting",
  "running",
  "waiting",
] as const satisfies ReadonlyArray<OrchestrationV2Run["status"]>;

export function isActiveRun(run: OrchestrationV2Run): boolean {
  return (ACTIVE_RUN_STATUSES as ReadonlyArray<OrchestrationV2Run["status"]>).includes(run.status);
}

export function isTerminalRunStatus(
  status: OrchestrationV2Run["status"],
): status is ThreadManagementTerminalRunStatus {
  return (
    status === "completed" ||
    status === "failed" ||
    status === "cancelled" ||
    status === "interrupted" ||
    status === "rolled_back"
  );
}

function latestRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs">,
): OrchestrationV2Run | undefined {
  return projection.runs.toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

export function latestActiveRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs">,
): OrchestrationV2Run | undefined {
  return projection.runs
    .filter(isActiveRun)
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

function latestSteerableRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "providerTurns">,
): OrchestrationV2Run | undefined {
  return projection.runs
    .filter(
      (run) =>
        run.status === "running" &&
        run.activeAttemptId !== null &&
        projection.providerTurns.some(
          (turn) => turn.runAttemptId === run.activeAttemptId && turn.status === "running",
        ),
    )
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

const AFTER_RUN_WAIT_MS = 24 * 60 * 60 * 1_000;
const UNREAD_STEER_ENDS_WAITS_MS = 60_000;
const STEER_DELIVERY_WAIT_MS = 500;
const FORCE_STOP_REASON = "Force stopped by user";
const FORCE_STOP_RELEASE_WAIT = "10 seconds";
const isForceStopThreadError = Schema.is(OrchestrationV2ForceStopThreadError);
const isRuntimeRequestId = Schema.is(RuntimeRequestId);
const isProjectionThreadNotFound = Schema.is(ProjectionStoreThreadNotFoundError);

function descendantNotice(
  input: ThreadManagementSendInput,
  sender: Pick<OrchestrationV2AppThread, "id" | "title">,
) {
  const label = sender.title.split(/\r?\n/, 1)[0]!.trim().slice(0, 80);
  const names = input.attachments.map((attachment) => attachment.name);
  const preview = input.text.trim().split(/\r?\n/, 1)[0]!.replace(/\s+/g, " ").slice(0, 100);
  const attachmentSummary = `${names.length} attachment${names.length === 1 ? "" : "s"}: ${names
    .slice(0, 3)
    .map((name) => name.replace(/\s+/g, " ").slice(0, 60))
    .join(", ")}${names.length > 3 ? ` and ${names.length - 3} more` : ""}`;
  const content =
    preview.length > 0
      ? `${preview}${names.length > 0 ? ` (+${names.length} attachments)` : ""}`
      : attachmentSummary;
  const detail =
    names.length === 0
      ? input.text
      : `${input.text}${input.text.trim().length === 0 ? "" : "\n\n"}Attachments: ${names.join(", ")}`;
  return {
    text: `[From thread ${sender.id} "${label}"]\n\n${input.text}`,
    notification: {
      source: { kind: "subagent", childThreadId: sender.id },
      outcome: "updated",
      summary: `${content} (from "${label.slice(0, 32)}")`,
      detail,
    } satisfies NonNullable<OrchestrationV2ConversationMessage["notification"]>,
  };
}

const make = Effect.gen(function* () {
  const observe = yield* HistoryReads.HistoryReads;
  const threadDispatch = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const recoveryWait = yield* RecoveryWaitState;
  const recoveryHooks = yield* RecoveryHooks.RecoveryHooks;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const commandOutput = yield* CommandOutputHub.CommandOutputHub;
  const withLiveRows = (rows: ReadonlyArray<OrchestrationV2ProjectedTurnItem>) =>
    Effect.forEach(rows, (row) =>
      commandOutput
        .withLiveOutput(row.item)
        .pipe(Effect.map((item) => (item === row.item ? row : { ...row, item }))),
    );
  const layerScope = yield* Effect.scope;
  const pendingCloses = yield* FiberMap.make<string>();
  const agentScope = yield* AgentScope;
  const legacyImporter = yield* LegacyV1ThreadImporter.LegacyV1ThreadImporter;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
  const worktreeRestore = yield* ThreadWorktreeRestore;
  const providerlessMessages = yield* ForkProviderlessMessages;

  const assertProviderInstanceEnabled: ThreadManagementServiceShape["assertProviderInstanceEnabled"] =
    (input) =>
      receipts.getByCommandId(input.commandId).pipe(
        Effect.orElseSucceed(() => Option.none()),
        Effect.flatMap((receipt) =>
          Option.isSome(receipt)
            ? Effect.void
            : serverSettings.getSettings.pipe(
                Effect.orDie,
                Effect.flatMap((current) =>
                  resolveProjectProviderInstanceEnabled(current, input.projectId, input.instanceId)
                    ? Effect.void
                    : new ThreadManagementProviderInstanceDisabledError({
                        projectId: input.projectId,
                        instanceId: input.instanceId,
                      }),
                ),
              ),
        ),
      );

  const isProviderInstanceEnabledForProject: ThreadManagementServiceShape["isProviderInstanceEnabledForProject"] =
    (input) =>
      serverSettings.getSettings.pipe(
        Effect.orDie,
        Effect.map((current) =>
          resolveProjectProviderInstanceEnabled(current, input.projectId, input.instanceId),
        ),
      );

  const hasReceipt: ThreadManagementServiceShape["hasReceipt"] = (commandId) =>
    receipts.getByCommandId(commandId).pipe(
      Effect.orElseSucceed(() => Option.none()),
      Effect.map(Option.isSome),
    );

  const hasAcceptedReceipt: ThreadManagementServiceShape["hasAcceptedReceipt"] = (commandId) =>
    receipts.getByCommandId(commandId).pipe(
      Effect.map((receipt) => Option.isSome(receipt) && receipt.value.status === "accepted"),
      Effect.orElseSucceed(() => false),
    );
  const receiptThreadId: ThreadManagementServiceShape["receiptThreadId"] = (commandId) =>
    receipts.getByCommandId(commandId).pipe(
      Effect.orElseSucceed(() => Option.none()),
      Effect.map((receipt) => (Option.isSome(receipt) ? receipt.value.threadId : undefined)),
    );

  const ensureLegacyTranscript = Effect.fn(
    "orchestrationV2.threadManagement.ensureLegacyTranscript",
    { attributes: routineSpan },
  )(function* (threadId: ThreadId) {
    yield* legacyImporter.ensureTranscript(threadId).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("Unable to hydrate migrated v1 thread transcript", {
          threadId,
          cause,
        }),
      ),
    );
  });

  const ensureProjectionTranscript = (threadId: ThreadId) =>
    ensureLegacyTranscript(threadId).pipe(
      Effect.mapError(
        (cause) =>
          new Orchestrator.OrchestratorProjectionError({
            threadId,
            cause,
          }),
      ),
    );

  const ensureCommandTranscripts = Effect.fn(
    "orchestrationV2.threadManagement.ensureCommandTranscripts",
  )(function* (command: OrchestrationV2ServerCommand) {
    yield* Effect.forEach(
      existingThreadIdsForCommand(command),
      (threadId) => ensureLegacyTranscript(threadId),
      { discard: true },
    ).pipe(
      Effect.mapError(
        (cause) =>
          new Orchestrator.OrchestratorDispatchError({
            commandId: command.commandId,
            commandType: command.type,
            cause,
          }),
      ),
    );
  });

  const getThreadProjection: ThreadManagementServiceShape["getThreadProjection"] = (threadId) =>
    ensureProjectionTranscript(threadId).pipe(
      Effect.andThen(orchestrator.getThreadProjection(threadId)),
    );

  const getCheckpointContext: ThreadManagementServiceShape["getCheckpointContext"] = (threadId) =>
    ensureProjectionTranscript(threadId).pipe(
      Effect.andThen(orchestrator.getCheckpointContext(threadId)),
    );

  const getThreadSnapshot: ThreadManagementServiceShape["getThreadSnapshot"] = (threadId) =>
    ensureProjectionTranscript(threadId).pipe(
      Effect.andThen(orchestrator.getThreadSnapshot(threadId)),
      Effect.map((snapshot) => {
        observe?.("snapshot", snapshot.projection.visibleTurnItems);
        return snapshot;
      }),
    );
  // Full-thread exports can otherwise hold every SQLite reader and stall ordinary thread opens.
  const transcriptExportPermits = yield* Semaphore.make(2);
  const getThreadTranscript = Effect.fn("orchestrationV2.threadManagement.getThreadTranscript")(
    function* (threadId: ThreadId) {
      yield* ensureProjectionTranscript(threadId);
      const byteFloor = yield* orchestrator.getTranscriptByteFloor(
        threadId,
        PROVIDER_SEND_TURN_MAX_FILE_BYTES,
      );
      if (byteFloor > PROVIDER_SEND_TURN_MAX_FILE_BYTES) {
        return yield* new ThreadTranscriptTooLargeError({ threadId });
      }
      const { projection } = yield* orchestrator.getThreadSnapshot(threadId);
      const environment = yield* ServerEnvironment.ServerEnvironmentIdentity;
      const transcript = {
        threadId: projection.thread.id,
        title: projection.thread.title,
        updatedAt: projection.updatedAt,
        items: yield* withLiveRows(projection.visibleTurnItems),
      };
      let sizeBytes = Buffer.byteLength(
        threadTranscriptHeader(yield* environment.getEnvironmentId, transcript),
        "utf8",
      );
      if (sizeBytes > PROVIDER_SEND_TURN_MAX_FILE_BYTES) {
        return yield* new ThreadTranscriptTooLargeError({ threadId });
      }
      for (const row of transcript.items) {
        sizeBytes += projectedRowEncodedBytes(row) + 1;
        if (sizeBytes > PROVIDER_SEND_TURN_MAX_FILE_BYTES) {
          return yield* new ThreadTranscriptTooLargeError({ threadId });
        }
      }
      observe?.("export", transcript.items);
      return transcript;
    },
    transcriptExportPermits.withPermits(1),
  );
  const getThreadSnapshotWindow: ThreadManagementServiceShape["getThreadSnapshotWindow"] = (
    threadId,
    options,
  ) =>
    ensureProjectionTranscript(threadId).pipe(
      Effect.andThen(orchestrator.getThreadSnapshotWindow(threadId, options)),
      Effect.map((snapshot) => {
        observe?.("window", snapshot.projection.visibleTurnItems);
        return snapshot;
      }),
    );

  const assertDispatchTargetEnabled = (command: OrchestrationV2ServerCommand) => {
    switch (command.type) {
      case "thread.metadata.update":
        return command.continuation === undefined
          ? Effect.void
          : orchestrator.getThreadRecords(command.threadId, []).pipe(
              Effect.flatMap((projection) =>
                assertProviderInstanceEnabled({
                  projectId: projection.thread.projectId,
                  commandId: command.commandId,
                  instanceId: projection.thread.modelSelection.instanceId,
                }),
              ),
            );
      case "message.dispatch":
        return Effect.gen(function* () {
          if (yield* hasReceipt(command.commandId)) return;
          if (
            yield* providerlessMessages.contains(command.threadId).pipe(
              Effect.mapError(
                (cause) =>
                  new Orchestrator.OrchestratorCommandRejectedError({
                    commandId: command.commandId,
                    commandType: command.type,
                    cause,
                  }),
              ),
            )
          )
            return;
          const projection = yield* orchestrator.getThreadRecords(command.threadId, []);
          yield* assertProviderInstanceEnabled({
            projectId: projection.thread.projectId,
            commandId: command.commandId,
            instanceId: (command.modelSelection ?? projection.thread.modelSelection).instanceId,
          });
        });
      case "delegated_task.request":
        return orchestrator.getThreadRecords(command.parentThreadId, []).pipe(
          Effect.flatMap((parent) =>
            assertProviderInstanceEnabled({
              projectId: command.projectId ?? parent.thread.projectId,
              commandId: command.commandId,
              instanceId: command.modelSelection.instanceId,
            }),
          ),
        );
      case "prepared-run.release":
      case "prepared-run.retry":
        return orchestrator
          .getThreadRecords(command.threadId, ["runs"], { runIds: [command.runId] })
          .pipe(
            Effect.flatMap((projection) => {
              const run = projection.runs.find((candidate) => candidate.id === command.runId);
              return run === undefined
                ? Effect.void
                : assertProviderInstanceEnabled({
                    projectId: projection.thread.projectId,
                    commandId: command.commandId,
                    instanceId: run.providerInstanceId,
                  });
            }),
          );
      case "delegated_task.group.request":
        return orchestrator.getThreadRecords(command.parentThreadId, []).pipe(
          Effect.flatMap((parent) =>
            Effect.forEach(
              command.members,
              (member) =>
                assertProviderInstanceEnabled({
                  projectId: parent.thread.projectId,
                  commandId: command.commandId,
                  instanceId: member.modelSelection.instanceId,
                }),
              { discard: true },
            ),
          ),
        );
      default:
        return Effect.void;
    }
  };

  const dispatch: ThreadManagementServiceShape["dispatch"] = (command) => {
    const result = ensureCommandTranscripts(command).pipe(
      Effect.andThen(assertDispatchTargetEnabled(command)),
      Effect.andThen(orchestrator.dispatch(command)),
    );
    if (!observe || command.type !== "thread.visit" || !command.opened) return result;
    return result.pipe(
      Effect.map((response) => {
        if (!response.replayed) observe("open", command.threadId);
        return response;
      }),
    );
  };

  const getProjectThreadRecords: ThreadManagementServiceShape["getProjectThreadRecords"] = (
    input,
    fields,
    filter,
  ) =>
    ensureProjectionTranscript(input.threadId).pipe(
      Effect.andThen(orchestrator.getThreadRecords(input.threadId, fields, filter)),
      Effect.mapError(
        (cause) =>
          new ThreadManagementProjectionLoadError({
            projectId: input.projectId,
            threadId: input.threadId,
            cause,
          }),
      ),
      Effect.filterOrFail(
        (projection) =>
          projection.thread.projectId === input.projectId && projection.thread.deletedAt === null,
        (_projection) =>
          new ThreadManagementThreadNotFoundError({
            projectId: input.projectId,
            threadId: input.threadId,
          }),
      ),
    );

  const listProjectThreads: ThreadManagementServiceShape["listProjectThreads"] = (input) =>
    orchestrator
      .listActiveThreads(
        input.projectId,
        input.liveCandidatesOnly,
        input.threadId,
        input.archived,
        input.statuses,
      )
      .pipe(
        Effect.mapError(
          (cause) =>
            new ThreadManagementProjectThreadsListError({
              projectId: input.projectId,
              cause,
            }),
        ),
        Effect.map((threads) =>
          threads
            .filter((thread) =>
              input.includeSubagents
                ? thread.lineage.sideChat !== true &&
                  thread.lineage.workflowStep !== true &&
                  (!input.excludeLocalSubagents ||
                    thread.lineage.relationshipToParent !== "subagent")
                : isListedThreadLineage(thread.lineage) && !isDelegatedAppThread(thread),
            )
            .toSorted(
              (left, right) =>
                DateTime.toEpochMillis(right.updatedAt) - DateTime.toEpochMillis(left.updatedAt) ||
                right.id.localeCompare(left.id),
            ),
        ),
      );

  const sendToThread: ThreadManagementServiceShape["sendToThread"] = Effect.fn(
    "ThreadManagementService.sendToThread",
  )(function* (input) {
    // A fresh send, or one that asks for a result, never joins a running turn.
    const startsNewTurn = input.freshContext === true || input.outputSchema !== undefined;
    const mode =
      startsNewTurn && (input.mode === "steer" || input.mode === "restart") ? "queue" : input.mode;
    const target =
      mode === "queue"
        ? { ...(yield* getProjectThreadRecords(input, [])), runs: [], providerTurns: [] }
        : yield* getProjectThreadRecords(input, ["runs", "providerTurns"], {
            runStatuses: ["running"],
            runningProviderTurnsOnly: true,
          });
    if (target.thread.archivedAt !== null) {
      return yield* new ThreadManagementThreadArchivedError({
        threadId: input.threadId,
      });
    }
    const schemaProblem =
      input.outputSchema === undefined ? null : outputRequestProblem(input.outputSchema, input);
    if (schemaProblem !== null) {
      return yield* new ThreadManagementRunOutputRejectedError({
        threadId: input.threadId,
        problem: schemaProblem,
      });
    }

    // oxlint-disable-next-line effecttsgo/nested-effect-gen-yield -- scopes the early returns
    const ancestorSender = yield* Effect.gen(function* () {
      const senderThreadId = input.senderThreadId;
      if (
        input.createdBy !== "agent" ||
        input.agreement !== undefined ||
        senderThreadId === undefined ||
        senderThreadId === input.threadId
      )
        return null;
      const readThread = (threadId: ThreadId) =>
        orchestrator.getThreadRecords(threadId, []).pipe(
          Effect.map((records) => records.thread),
          Effect.mapError(
            (cause) =>
              new ThreadManagementAncestryUnavailableError({
                threadId: input.threadId,
                senderThreadId,
                atThreadId: threadId,
                cause,
              }),
          ),
        );
      const sender = yield* readThread(senderThreadId);
      if (sender.lineage.rootThreadId !== target.thread.lineage.rootThreadId) return null;
      if (sender.lineage.rootThreadId === input.threadId) return sender;
      const seen = new Set<ThreadId>([senderThreadId]);
      let current = sender;
      while (current.lineage.parentThreadId !== null) {
        const parentId = current.lineage.parentThreadId;
        if (parentId === input.threadId) return sender;
        if (seen.has(parentId))
          return yield* new ThreadManagementAncestryUnavailableError({
            threadId: input.threadId,
            senderThreadId,
            atThreadId: parentId,
          });
        seen.add(parentId);
        // Records include soft-deleted intermediates; visible shells do not.
        current = yield* readThread(parentId);
      }
      return null;
    });
    const remote = input.remoteDescendant;
    const notice =
      remote !== undefined
        ? {
            text: `[From thread ${remote.threadId} on environment ${remote.environmentId}]\n\n${input.text}`,
            notification: {
              source: { kind: "delegated_task" as const, taskIds: [remote.taskId] },
              outcome: "updated" as const,
              summary: input.text.trim().split(/\r?\n/, 1)[0]!.slice(0, 100),
              detail: input.text,
            },
          }
        : ancestorSender === null
          ? undefined
          : descendantNotice(input, ancestorSender);
    const steerableRun = mode === "queue" ? undefined : latestSteerableRun(target);
    if (notice !== undefined && (input.mode === "steer" || input.mode === "restart"))
      return yield* new ThreadManagementAncestorDeliveryModeError({
        threadId: input.threadId,
        senderThreadId: input.senderThreadId ?? input.threadId,
        mode: input.mode,
      });
    const explicitSteer = mode === "steer" || mode === "restart";
    // A command receipt outlives its target turn. Dispatch validates and replays it.
    const replaysWithoutTarget =
      explicitSteer &&
      steerableRun === undefined &&
      (yield* receipts.getByCommandId(input.commandId).pipe(
        Effect.map(
          Option.exists(
            (receipt) =>
              receipt.status === "accepted" &&
              receipt.commandType === "message.dispatch" &&
              receipt.threadId === input.threadId,
          ),
        ),
        Effect.mapError(
          (cause) =>
            new Orchestrator.OrchestratorDispatchError({
              commandId: input.commandId,
              commandType: "message.dispatch",
              cause,
            }),
        ),
      ));
    if (mode === "restart" && steerableRun === undefined && !replaysWithoutTarget) {
      return yield* new ThreadManagementNoSteerableRunError({ threadId: input.threadId });
    }
    // With nothing to steer, a steer starts or queues a turn as `auto` does. A purpose that names
    // the target run keeps the steer, which dispatch resolves under the thread lock.
    const deliveryIntent =
      mode === "steer" &&
      steerableRun === undefined &&
      input.purposeIntent?.intent.type !== "target"
        ? "auto"
        : input.mode;

    let dispatchMode: Extract<
      OrchestrationV2Command,
      { readonly type: "message.dispatch" }
    >["dispatchMode"];
    if (notice !== undefined) {
      dispatchMode = { type: "queue_after_active" };
    } else if (!startsNewTurn && (explicitSteer || mode === "auto") && steerableRun !== undefined) {
      dispatchMode = {
        type: mode === "restart" ? "restart_active" : "steer_active",
        targetRunId: steerableRun.id,
      };
    } else {
      dispatchMode = {
        type:
          mode === "queue" || (startsNewTurn && steerableRun !== undefined)
            ? "queue_after_active"
            : "start_immediately",
      };
    }

    // Turn start would fail on its own after the send reported success; a replay keeps its answer.
    // A live steer, a receipt replay without a target turn and a compaction need no workspace.
    if (
      !replaysWithoutTarget &&
      dispatchMode.type !== "steer_active" &&
      !isCompactionCommandMessage({
        role: "user",
        text: input.text,
        attachments: input.attachments,
      })
    ) {
      yield* worktreeRestore
        .restore(target.thread)
        .pipe(
          Effect.catch((cause) =>
            hasReceipt(input.commandId).pipe(
              Effect.flatMap((replay) =>
                replay
                  ? Effect.void
                  : Effect.fail(
                      new ThreadManagementWorktreeRestoreError({ threadId: input.threadId, cause }),
                    ),
              ),
            ),
          ),
        );
    }

    const dispatched = yield* dispatch({
      type: "message.dispatch",
      ...(input.purposeIntent === undefined ? {} : { purposeIntent: input.purposeIntent }),
      ...(input.purposeSource === undefined ? {} : { purposeSource: input.purposeSource }),
      ...(notice !== undefined || deliveryIntent === "queue" ? {} : { deliveryIntent }),
      commandId: input.commandId,
      threadId: input.threadId,
      messageId: input.messageId,
      ...(input.scheduledTaskId === undefined ? {} : { scheduledTaskId: input.scheduledTaskId }),
      ...(input.senderThreadId === undefined ? {} : { senderThreadId: input.senderThreadId }),
      ...(input.linkedSender === undefined ? {} : { linkedSender: input.linkedSender }),
      text: notice?.text ?? input.text,
      ...(input.outboundMessage === undefined
        ? {}
        : {
            context: { version: 1 as const, records: [], outboundMessage: input.outboundMessage },
          }),
      ...(input.agreement === undefined
        ? {}
        : { context: { version: 1 as const, records: [], agreement: input.agreement } }),
      attachments: input.attachments,
      ...(input.modelSelection === undefined ? {} : { modelSelection: input.modelSelection }),
      ...(input.freshContext ? { freshContext: true } : {}),
      ...(input.outputSchema === undefined ? {} : { outputSchema: input.outputSchema }),
      dispatchMode,
      ...(mode === "queue" ? { explicitQueue: true as const } : {}),
      createdBy: input.createdBy,
      creationSource: notice === undefined ? input.creationSource : "server",
      ...(notice === undefined ? {} : { notification: notice.notification }),
    });
    // Retries may change their payload; only committed events identify the
    // accepted message and delivery, even after its run has moved on.
    const acceptedMessage = dispatched.storedEvents.flatMap(({ event }) =>
      event.type === "message.updated" && event.payload.role === "user" ? [event.payload] : [],
    )[0];
    if (acceptedMessage === undefined) {
      return yield* new ThreadManagementDurableRunProjectionError({
        threadId: input.threadId,
        messageId: input.messageId,
      });
    }
    const messageId = acceptedMessage.id;
    const acceptedTurnItem = dispatched.storedEvents.flatMap(({ event }) =>
      event.type === "turn-item.updated" &&
      event.payload.type === "user_message" &&
      event.payload.messageId === messageId
        ? [event.payload]
        : [],
    )[0];
    const projection = yield* getProjectThreadRecords(input, ["runs", "messages", "turnItems"], {
      messageIds: [messageId],
      runForMessageId: messageId,
      firstUserMessageItemForMessageId: messageId,
    });
    const message = projection.messages.find((candidate) => candidate.id === messageId);
    const run = projection.runs.find((candidate) => candidate.id === acceptedMessage.runId);
    const turnItem =
      projection.turnItems.find(
        (
          candidate,
        ): candidate is Extract<OrchestrationV2TurnItem, { readonly type: "user_message" }> =>
          candidate.type === "user_message" && candidate.messageId === messageId,
      ) ?? null;
    const createdRun = dispatched.storedEvents.flatMap(({ event }) =>
      event.type === "run.created" && event.payload.userMessageId === messageId
        ? [event.payload]
        : [],
    )[0];
    if (acceptedMessage.notification !== undefined) {
      if (
        message?.notification === undefined ||
        message.delegatedCompletion !== undefined ||
        run === undefined ||
        run.userMessageId !== messageId ||
        createdRun === undefined ||
        createdRun.id !== run.id
      )
        return yield* new ThreadManagementDurableRunProjectionError({
          threadId: input.threadId,
          messageId,
        });
      return {
        dispatch: dispatched,
        message,
        run,
        turnItem: null,
        delivery: createdRun.status === "queued" ? ("queued" as const) : ("started" as const),
      };
    }
    // A queued message's user turn item is deliberately not emitted at
    // dispatch time — it materializes when the queued turn actually starts,
    // so it can map onto the provider turn. Every other dispatch mode still
    // produces its turn item transactionally with the run.
    if (
      message === undefined ||
      run === undefined ||
      (acceptedTurnItem === undefined && createdRun?.status !== "queued") ||
      (turnItem === null && acceptedTurnItem !== undefined)
    ) {
      return yield* new ThreadManagementDurableRunProjectionError({
        threadId: input.threadId,
        messageId,
      });
    }
    // Pre-field events cannot distinguish restart intent from its native mechanism.
    // Preserve their old mode-based response; recorded intent wins for newer events.
    // A provider without interrupt-and-restart stops the turn and runs the
    // restart as the next turn. Read from this command's own events, so a replay agrees.
    const restartedAsNextTurn =
      mode === "restart" &&
      dispatched.storedEvents.some(
        ({ event }) =>
          event.type === "turn-item.updated" &&
          event.payload.type === "run_interrupt_request" &&
          event.payload.runId !== run.id,
      );
    const delivery: ThreadManagementSendResult["delivery"] = restartedAsNextTurn
      ? "restarted"
      : acceptedTurnItem === undefined || acceptedTurnItem.inputIntent === "queued_turn"
        ? "queued"
        : acceptedTurnItem.inputIntent === "turn_start"
          ? "started"
          : dispatched.storedEvents.some(
                ({ event }) =>
                  event.type === "run-attempt.created" &&
                  event.payload.runId === run.id &&
                  event.payload.reason === "steering_restart" &&
                  (event.payload.deliveryIntent ?? mode) === "restart",
              )
            ? "restarted"
            : "steered";
    // Dispatch writes a steer as completed at once; only a provider's later completion is a read.
    const read =
      delivery !== "steered" || turnItem === null
        ? undefined
        : turnItem.status === "completed" &&
          turnItem.startedAt !== null &&
          turnItem.completedAt !== null &&
          DateTime.toEpochMillis(turnItem.completedAt) > DateTime.toEpochMillis(turnItem.startedAt);
    return {
      dispatch: dispatched,
      message,
      run,
      turnItem,
      delivery,
      ...(read === undefined ? {} : { read }),
    };
  });

  const steerQueuedRun: ThreadManagementServiceShape["steerQueuedRun"] = Effect.fn(
    "ThreadManagementService.steerQueuedRun",
  )(function* (input) {
    const target = yield* orchestrator.getThreadRecords(
      input.threadId,
      ["runs", "providerTurns", "runtimeRequests", "providerThreads", "providerSessions"],
      {
        runStatuses: ["running"],
        runningProviderTurnsOnly: true,
        runtimeRequestStatuses: ["pending"],
      },
    );
    const steerableRun = latestSteerableRun(target);
    // Early exits only; the orchestrator decides again under the thread lock.
    if (steerableRun === undefined) return false;
    const turns = providerTurnCapabilities(target, steerableRun);
    if (
      turns?.supportsActiveSteering !== true ||
      turns.activeSteeringInterruptsTools === true ||
      target.runtimeRequests.some((request) => request.status === "pending") ||
      !(yield* isProviderInstanceEnabledForProject({
        projectId: target.thread.projectId,
        instanceId: steerableRun.providerInstanceId,
      }))
    ) {
      return false;
    }
    yield* dispatch({
      type: "queued-message.promote-to-steer",
      commandId: input.commandId,
      threadId: input.threadId,
      queuedRunId: input.queuedRunId,
      targetRunId: steerableRun.id,
      unattended: true,
    });
    return true;
  });

  /** Untraced: the lookup is part of its caller's span. */
  const activeCaptainRun = Effect.fnUntraced(function* (
    input: { readonly threadId: ThreadId; readonly commandId: CommandId },
    commandType: "captain_question.record" | "captain_status.record",
  ) {
    const run = latestActiveRun(
      yield* orchestrator.getThreadRecords(input.threadId, ["runs"], {
        runStatuses: ACTIVE_RUN_STATUSES,
      }),
    );
    if (run !== undefined) return run.id;
    return yield* new Orchestrator.OrchestratorDispatchError({
      commandId: input.commandId,
      commandType,
      cause: "The captain has no active turn.",
    });
  });

  const askCaptainUser: ThreadManagementServiceShape["askCaptainUser"] = Effect.fn(
    "ThreadManagementService.askCaptainUser",
  )(function* (input) {
    const type = "captain_question.record";
    yield* orchestrator.dispatch({ type, runId: yield* activeCaptainRun(input, type), ...input });
  });

  const setCaptainStatus: ThreadManagementServiceShape["setCaptainStatus"] = Effect.fn(
    "ThreadManagementService.setCaptainStatus",
  )(function* (input) {
    const type = "captain_status.record";
    yield* orchestrator.dispatch({ type, runId: yield* activeCaptainRun(input, type), ...input });
  });

  const submitRunOutput: ThreadManagementServiceShape["submitRunOutput"] = Effect.fn(
    "ThreadManagementService.submitRunOutput",
  )(function* (input) {
    const records = yield* orchestrator.getThreadRecords(input.threadId, ["runs"]);
    // A retry of a submission already taken answers for the run it went to, which a run asked for
    // a result since may have followed. Replaying the receipt ignores the command's run and value.
    const receipt = yield* receipts
      .getByCommandId(input.commandId)
      .pipe(Effect.orElseSucceed(() => Option.none()));
    const anyRun = records.runs[0];
    if (Option.isSome(receipt) && receipt.value.status === "accepted" && anyRun !== undefined) {
      const replayed = yield* orchestrator.dispatch({
        type: "run.output.submit",
        commandId: input.commandId,
        threadId: input.threadId,
        runId: anyRun.id,
        value: null,
      });
      const runId = replayed.storedEvents.find(({ event }) => event.type === "run.output-submitted")
        ?.event.runId;
      if (runId !== undefined) return { runId };
    }
    const active = latestActiveRun(records);
    // A turn that ended without its result still owes it: the agent may have ended it to wait
    // for something, and answer from the turn that woke it. Only the newest started run asked for
    // one can owe it, and only while the agent's conversation still reaches it.
    const asked = records.runs
      .filter(
        (candidate) =>
          candidate.outputSchema !== undefined &&
          candidate.status !== "queued" &&
          !cancelledBeforeStart(candidate),
      )
      .toSorted((left, right) => right.ordinal - left.ordinal)[0];
    const owing = asked?.status === "completed" && asked.output === undefined ? asked : undefined;
    const forgotten =
      owing !== undefined &&
      records.runs.some((later) => later.freshContext === true && later.ordinal > owing.ordinal) &&
      contextBoundaryOrdinal(
        yield* orchestrator.getThreadRecords(input.threadId, ["runs", "turnItems"], {
          turnItemTypes: ["user_message"],
        }),
      ) > owing.ordinal;
    const owed = forgotten ? undefined : owing;
    const run = active?.outputSchema !== undefined ? active : owed;
    if (active === undefined || run?.outputSchema === undefined) {
      return yield* new ThreadManagementRunOutputRejectedError({
        threadId: input.threadId,
        problem: "This turn was not asked for a result. Reply in your message instead.",
      });
    }
    const checked = yield* checkOutput(run.outputSchema, input.json);
    if (Result.isFailure(checked)) {
      return yield* new ThreadManagementRunOutputRejectedError({
        threadId: input.threadId,
        problem: checked.failure.problem,
        ...(checked.failure.cause === undefined ? {} : { cause: checked.failure.cause }),
      });
    }
    yield* dispatch({
      type: "run.output.submit",
      commandId: input.commandId,
      threadId: input.threadId,
      runId: run.id,
      value: checked.success,
    });
    return { runId: run.id };
  });

  const readDelegatedWorkRecords = (
    input: Pick<ThreadManagementWaitInput, "projectId" | "threadId">,
  ) =>
    getProjectThreadRecords(
      input,
      ["runs", "messages", "subagents", "providerThreads", "runtimeRequests"],
      {
        messageRoles: ["user"],
        monitorNotificationsOnly: true,
        runtimeRequestStatuses: ["pending"],
        omitSettledSubagents: true,
        providerThreadsWithPendingBackgroundTasksOnly: true,
      },
    );
  // Remote follow-ups can wait on different runs of one thread, and an update rechecks them all.
  // Checks that queue behind a read share the next one. It starts after each of them asked, so it
  // is as fresh as a read of their own.
  const delegatedWorkReads = yield* RcMap.make({
    lookup: (_thread: Pick<ThreadManagementWaitInput, "projectId" | "threadId">) =>
      Effect.sync(() => ({
        lock: Semaphore.makeUnsafe(1),
        started: 0,
        latest: undefined as
          | {
              readonly read: number;
              readonly records: Effect.Success<ReturnType<typeof readDelegatedWorkRecords>>;
            }
          | undefined,
      })),
  });
  const readDelegatedWork = Effect.fnUntraced(function* (input: ThreadManagementWaitInput) {
    const shared = yield* RcMap.get(delegatedWorkReads, {
      projectId: input.projectId,
      threadId: input.threadId,
    });
    const startedBefore = shared.started;
    return yield* shared.lock.withPermit(
      Effect.gen(function* () {
        if (shared.latest === undefined || shared.latest.read <= startedBefore) {
          // Lets the other checks that the same update woke queue behind this one.
          yield* Effect.yieldNow;
          const read = ++shared.started;
          shared.latest = { read, records: yield* readDelegatedWorkRecords(input) };
        }
        return shared.latest.records;
      }),
    );
  }, Effect.scoped);

  const waitForThread: ThreadManagementServiceShape["waitForThread"] = Effect.fn(
    "ThreadManagementService.waitForThread",
  )(function* (input) {
    const loadError = (cause: unknown) =>
      new ThreadManagementProjectionLoadError({
        projectId: input.projectId,
        threadId: input.threadId,
        cause,
      });
    // Taken before the first read, so a run update between that read and
    // the subscription below still replays.
    const afterSequence = yield* orchestrator
      .getThreadEventSequence(input.threadId)
      .pipe(Effect.mapError(loadError));
    // Stop on a run whose recovered question holds the wait emits no event that re-reads it.
    const runInterrupts = yield* Queue.sliding<OrchestrationV2Run>(1);
    const delegatedWorkResult = Effect.gen(function* () {
      const all = yield* readDelegatedWork(input);
      // A run's work is its own tasks and the wakes they lead to, not what a message sent to the
      // thread after it started: that would hold it until the whole queue drains. A later run
      // counts when it continues a counted run or received a counted run's task results; one a
      // send or another run's results started does not. Notification wakes name no run and count.
      const requestedRun =
        input.runId === undefined
          ? undefined
          : all.runs.find((candidate) => candidate.id === input.runId);
      // Send now cancels a queued run and moves its message into the running turn, which then
      // answers for it.
      const steeredIntoRunId =
        requestedRun?.status === "cancelled"
          ? (yield* getProjectThreadRecords(input, ["messages"], {
              messageIds: [requestedRun.userMessageId],
            })).messages?.find((message) => message.id === requestedRun.userMessageId)?.runId
          : undefined;
      const selectedRun =
        (steeredIntoRunId == null || steeredIntoRunId === requestedRun?.id
          ? undefined
          : all.runs.find((candidate) => candidate.id === steeredIntoRunId)) ?? requestedRun;
      // A named run removed before it started has no work; another run's reply is not its answer.
      if (selectedRun !== undefined && neverStarted(selectedRun))
        return { resultRun: selectedRun, runs: [] };
      // Fork: waitForRecovery follows the run, so only a named run bounds the later ones.
      const laterRuns = all.runs
        .filter((run) => selectedRun !== undefined && run.ordinal > selectedRun.ordinal)
        .toSorted((a, b) => a.ordinal - b.ordinal);
      const laterMessages =
        laterRuns.length === 0
          ? []
          : (yield* getProjectThreadRecords(input, ["messages"], {
              messageRoles: ["user"],
              messageRunIds: laterRuns.map((run) => run.id),
            })).messages;
      // Clients choose message ids, so the suffix may not be a request id.
      const answerRequestIds = laterMessages
        .filter((message) => message.id.startsWith("async-answer:"))
        .map((message) => message.id.slice("async-answer:".length))
        .filter(isRuntimeRequestId);
      const answeredRunByMessageId = new Map<string, RunId>();
      if (answerRequestIds.length > 0) {
        const { turnItems } = yield* getProjectThreadRecords(input, ["turnItems"], {
          turnItemRequestIds: answerRequestIds,
          turnItemTypes: ["user_input_request"],
          turnItemStatuses: ["completed"],
        });
        const nodeIdsWithoutRun = turnItems.flatMap((item) =>
          item.type === "user_input_request" && item.runId === null && item.nodeId !== null
            ? [item.nodeId]
            : [],
        );
        const nodeRunById =
          nodeIdsWithoutRun.length === 0
            ? new Map<NodeId, RunId>()
            : new Map(
                (yield* getProjectThreadRecords(input, ["nodes"], {
                  nodeIds: nodeIdsWithoutRun,
                })).nodes.flatMap((node) =>
                  node.runId === null ? [] : [[node.id, node.runId] as const],
                ),
              );
        for (const item of turnItems) {
          if (item.type !== "user_input_request") continue;
          const runId =
            item.runId ?? (item.nodeId === null ? undefined : nodeRunById.get(item.nodeId));
          if (runId !== undefined)
            answeredRunByMessageId.set(`async-answer:${item.requestId}`, runId);
        }
      }
      const messagesByRun = Map.groupBy(laterMessages, (message) => message.runId);
      const runsById = new Map(all.runs.map((run) => [run.id, run]));
      const dropped = new Set<RunId>();
      const continuesKeptWork = (source: OrchestrationV2Run) =>
        restartContinuedRunIds(source).some((runId) => !dropped.has(runId));
      // Work an earlier run left open is that run's, unless the answering run continues it.
      if (selectedRun !== undefined) {
        const continued = new Set([selectedRun.id]);
        for (const runId of continued) {
          const sourceId = runsById.get(runId)?.restartContinuationOfRunId;
          const source = sourceId === undefined ? undefined : runsById.get(sourceId);
          if (source === undefined) continue;
          for (const ownerId of restartContinuedRunIds(source)) continued.add(ownerId);
        }
        for (const run of all.runs) {
          if (run.ordinal < selectedRun.ordinal && !continued.has(run.id)) dropped.add(run.id);
        }
      }
      // Background wakes name no source run. After a restart reran only other runs' work, they
      // report that work until a run of this wait starts more.
      let wakesAreOthers = false;
      for (const run of laterRuns) {
        // Fork: Prism and usage-limit continuations carry on their whole source run.
        const continuedFrom =
          run.restartContinuationOfRunId ??
          run.forkPrismContinuationSourceRunId ??
          run.usageLimitContinuationOfRunId;
        if (continuedFrom !== undefined) {
          const source = runsById.get(continuedFrom);
          const carriesWholeSource = run.restartContinuationOfRunId === undefined;
          wakesAreOthers =
            source === undefined || (carriesWholeSource && !dropped.has(continuedFrom))
              ? dropped.has(continuedFrom)
              : !continuesKeptWork(source);
          if (wakesAreOthers) dropped.add(run.id);
          continue;
        }
        const own = messagesByRun.get(run.id) ?? [];
        const wakes = own.flatMap((message) => {
          if (message.delegatedCompletion !== undefined) {
            return [message.delegatedCompletion.parentRunId];
          }
          const sourceRunId = message.notification?.sourceRunId;
          if (sourceRunId !== undefined) return [sourceRunId];
          const answeredRunId = answeredRunByMessageId.get(message.id);
          return answeredRunId === undefined ? [] : [answeredRunId];
        });
        if (wakes.some((parentRunId) => !dropped.has(parentRunId))) {
          wakesAreOthers = false;
          continue;
        }
        if (
          wakes.length > 0 ||
          own.some((message) => message.notification === undefined) ||
          (wakesAreOthers && own.some(reportsBackgroundWork))
        )
          dropped.add(run.id);
      }
      const kept = (runId: RunId | null | undefined) => runId == null || !dropped.has(runId);
      const records = {
        ...all,
        runs: all.runs.filter((run) => kept(run.id)).map((run) => withOwnLostWork(run, kept)),
        // A held answer keeps the wait open, and only its message tells it from a held wake.
        messages: [...all.messages, ...laterMessages].filter((message) => kept(message.runId)),
        subagents: all.subagents.filter((task) => kept(task.runId)),
        providerThreads: all.providerThreads.map((thread) => ({
          ...thread,
          pendingBackgroundTasks: thread.pendingBackgroundTasks?.filter((task) => kept(task.runId)),
        })),
      };
      const isWake = Effect.fnUntraced(function* (run: OrchestrationV2Run) {
        // A named wait already read the messages of every run that can be a wake.
        const own =
          input.runId === undefined
            ? (yield* getProjectThreadRecords(input, ["messages"], {
                messageRoles: ["user"],
                messageRunIds: [run.id],
              })).messages
            : (messagesByRun.get(run.id) ?? []);
        // A message steered into the wake asks something of it.
        return (
          own.length > 0 &&
          own.every(
            (message) =>
              message.notification !== undefined || message.delegatedCompletion !== undefined,
          )
        );
      });
      const hasReport = Effect.fnUntraced(function* (run: OrchestrationV2Run) {
        if (run.output !== undefined) return true;
        const { turnItems } = yield* getProjectThreadRecords(input, ["turnItems"], {
          turnItemTypes: ["assistant_message"],
          turnItemRunIds: [run.id],
        });
        return turnItems.some(
          (item) => item.type === "assistant_message" && item.text.trim().length > 0,
        );
      });
      // Callers read only the named run, so a wake that ended without a reply names the run that
      // reported before it. Looking back stops at a turn that was asked something and said nothing.
      const reportingRun = Effect.fnUntraced(function* (last: OrchestrationV2Run) {
        if (last.status !== "completed" || !(yield* isWake(last)) || (yield* hasReport(last)))
          return last;
        for (const earlier of delegatedTaskReportRuns(records, last)) {
          if (yield* hasReport(earlier)) return earlier;
          if (!(yield* isWake(earlier))) break;
        }
        return last;
      });
      const { limitedRunIds, subagents } = yield* orchestrator
        .delegatedWaitState(input.threadId, { runs: all.runs, subagents: records.subagents })
        .pipe(Effect.mapError(loadError));
      const progress = delegatedTaskProgress({ ...records, subagents }, { limitedRunIds });
      // A thread rolled back past all its work, with nothing left running, has no answer to wait for.
      if (
        progress.resultRun === undefined &&
        records.runs.every((run) => isTerminalRunStatus(run.status))
      ) {
        return { resultRun: latestRun(records), runs: records.runs };
      }
      if (progress.state !== "result_available" || progress.resultRun === undefined)
        return { resultRun: undefined, runs: records.runs };
      // A kept run from the result on whose restart continuation is pending still holds the work.
      const resultRun = progress.resultRun;
      if (
        yield* orchestrator
          .recoveredQuestionPending(input.threadId, resultRun, all.runtimeRequests)
          .pipe(Effect.mapError(loadError))
      ) {
        Queue.offerUnsafe(runInterrupts, resultRun);
        return { resultRun: undefined, runs: records.runs };
      }
      const pending = (yield* Effect.forEach(
        all.runs.filter(
          (run) =>
            continuesKeptWork(run) &&
            (dropped.has(run.id) || (run.id !== resultRun.id && runRanAfter(run, resultRun))) &&
            isTerminalRunStatus(run.status),
        ),
        (run) => orchestrator.restartContinuationPending(run).pipe(Effect.mapError(loadError)),
      )).includes(true);
      return {
        resultRun: pending ? undefined : yield* reportingRun(resultRun),
        runs: records.runs,
      };
    });
    const owesOutput = (run: OrchestrationV2Run) =>
      input.untilOutput === true &&
      run.status === "completed" &&
      run.outputSchema !== undefined &&
      run.output === undefined;
    // Send now cancels a queued run and moves its message into the running turn, which then
    // answers for it, so the wait follows that run, also when the move lands mid-wait.
    let steeredIntoRunId: RunId | undefined;
    let unreadSteer: { messageId: MessageId; runId: RunId } | undefined;
    // The run that an answer to a cut run's question started, which gives the result it owed.
    let answerRuns: ReadonlyMap<RunId, RunId> = new Map();
    let openQuestionRunIds: ReadonlySet<RunId> = new Set();
    // Whose result each finished rerun with an output gave, as the orchestrator picks it.
    let rerunOwners: ReadonlyMap<RunId, RunId> = new Map();
    const readCutAnswers = Effect.fn("ThreadManagementService.readCutAnswers")(function* (
      runs: ReadonlyArray<OrchestrationV2Run>,
    ) {
      const answers = new Map<RunId, RunId>();
      const openQuestions = new Set<RunId>();
      for (const cut of runs.filter(wasCutOwingOutput)) {
        // Checked before looking for the answer, so one committed in between is still found.
        if (
          yield* orchestrator
            .recoveredQuestionPending(input.threadId, cut)
            .pipe(Effect.mapError(loadError))
        )
          openQuestions.add(cut.id);
        const { turnItems } = yield* getProjectThreadRecords(input, ["turnItems"], {
          turnItemRunIds: [cut.id],
          turnItemTypes: ["user_input_request"],
          turnItemStatuses: ["completed"],
        });
        const messageIds = new Set<string>(
          turnItems.flatMap((item) =>
            item.type === "user_input_request" ? [`async-answer:${item.requestId}`] : [],
          ),
        );
        if (messageIds.size === 0) continue;
        const current = (yield* getProjectThreadRecords(input, ["runs"])).runs;
        const answered = current.filter(
          (run) =>
            run.id !== cut.id &&
            messageIds.has(run.userMessageId) &&
            run.outputSchema !== undefined,
        );
        const answer = answered.find((run) => run.output !== undefined) ?? answered.at(-1);
        if (answer === undefined) continue;
        answers.set(cut.id, answer.id);
        openQuestions.delete(cut.id);
      }
      answerRuns = answers;
      openQuestionRunIds = openQuestions;
    });
    const readRerunOwners = Effect.fn("ThreadManagementService.readRerunOwners")(function* (
      runs: ReadonlyArray<OrchestrationV2Run>,
    ) {
      const owners = new Map<RunId, RunId>();
      const runsById = new Map(runs.map((run) => [run.id, run]));
      if (
        input.untilOutput === true &&
        runs.some((run) => run.restartContinuationOfRunId !== undefined && run.output !== undefined)
      ) {
        for (const rerun of runs) {
          const source =
            rerun.restartContinuationOfRunId === undefined
              ? undefined
              : runsById.get(rerun.restartContinuationOfRunId);
          if (source === undefined) continue;
          const lostWorkOwners = otherLostWorkOwners(source)
            .flatMap((runId) => runsById.get(runId) ?? [])
            .toSorted((a, b) => b.ordinal - a.ordinal);
          const owner = lostWorkOwners[0];
          const settled =
            owner !== undefined &&
            isRestartNoteSource(
              source,
              (yield* getProjectThreadRecords(input, ["providerTurns"], {
                providerTurnAttemptIds:
                  source.activeAttemptId === null ? [] : [source.activeAttemptId],
              })).providerTurns,
            );
          owners.set(rerun.id, settled ? owner.id : source.id);
        }
      }
      rerunOwners = owners;
    });
    const readRuns = Effect.gen(function* () {
      // Fork: retries and Prism successors can be any run, so a wait reads them all.
      let { runs } = yield* getProjectThreadRecords(input, ["runs"]);
      if (input.runId === undefined) return runs;
      yield* readCutAnswers(runs);
      yield* readRerunOwners(runs);
      if (answerRuns.size > 0) runs = (yield* getProjectThreadRecords(input, ["runs"])).runs;
      const requested = runs.find((run) => run.id === input.runId);
      if (requested?.status !== "cancelled") return runs;
      const movedTo = (yield* getProjectThreadRecords(input, ["messages"], {
        messageIds: [requested.userMessageId],
      })).messages?.find((message) => message.id === requested.userMessageId)?.runId;
      steeredIntoRunId = movedTo != null && movedTo !== requested.id ? movedTo : undefined;
      const host = runs.find((run) => run.id === steeredIntoRunId);
      unreadSteer = undefined;
      if (
        host !== undefined &&
        host.userMessageId !== requested.userMessageId &&
        isTerminalRunStatus(host.status) &&
        (input.untilStarted !== true || input.untilDelegatedWorkSettled)
      ) {
        const messageId = requested.userMessageId;
        const unread = yield* orchestrator
          .hasUnreadSteer(input.threadId, messageId)
          .pipe(Effect.mapError(loadError));
        const latest = (yield* getProjectThreadRecords(input, ["messages"], {
          messageIds: [messageId],
        })).messages[0];
        if (unread || latest?.runId !== host.id) unreadSteer = { messageId, runId: host.id };
      }
      return runs;
    });
    // Runs each followed run stands for, so a named wait skips restarts of other runs' work.
    const followedBy = new Map<RunId, ReadonlySet<RunId>>();
    const latestFollowed = (runs: ReadonlyArray<OrchestrationV2Run>, run: OrchestrationV2Run) => {
      if (input.runId === undefined) return answeringRestartContinuation(runs, run);
      const startId = steeredIntoRunId ?? input.runId;
      const path = new Set<RunId>();
      for (let current: OrchestrationV2Run | undefined = run; current !== undefined;) {
        path.add(current.id);
        if (current.id === startId) break;
        const sourceId: RunId | undefined =
          current.restartContinuationOfRunId ??
          current.forkPrismContinuationSourceRunId ??
          current.usageLimitContinuationOfRunId;
        current =
          sourceId === undefined || path.has(sourceId)
            ? undefined
            : runs.find((candidate) => candidate.id === sourceId);
      }
      const followed = path.has(startId) ? path : new Set([run.id]);
      let latest = run;
      for (;;) {
        const continuation = restartContinuedRunIds(latest).some((runId) => followed.has(runId))
          ? runs.find((candidate) => candidate.restartContinuationOfRunId === latest.id)
          : undefined;
        const next =
          continuation !== undefined && !followed.has(continuation.id)
            ? continuation
            : runs.find((candidate) => candidate.id === answerRuns.get(latest.id));
        if (next === undefined || followed.has(next.id)) break;
        followed.add(next.id);
        latest = next;
      }
      // A restart links the rerun of an earlier run's lost work to the thread's latest run, so
      // only its owner tells whose result it owes. It answers once it has ended with that result.
      if (owesOutput(latest)) {
        const rerun = runs.toReversed().find((candidate) => {
          if (candidate.output === undefined || !isTerminalRunStatus(candidate.status))
            return false;
          const seen = new Set<RunId>();
          for (
            let ownerId = rerunOwners.get(candidate.id);
            ownerId !== undefined && !seen.has(ownerId);
            ownerId = rerunOwners.get(ownerId)
          ) {
            if (followed.has(ownerId)) return true;
            seen.add(ownerId);
          }
          return false;
        });
        if (rerun !== undefined) {
          followed.add(rerun.id);
          latest = rerun;
        }
      }
      followedBy.set(latest.id, followed);
      return latest;
    };
    const owesFollowedWork = (run: OrchestrationV2Run) => {
      const followed = followedBy.get(run.id);
      return (
        followed === undefined || restartContinuedRunIds(run).some((runId) => followed.has(runId))
      );
    };
    const withFollowedLostWork = (run: OrchestrationV2Run) => {
      const followed = followedBy.get(run.id);
      return followed === undefined ? run : withOwnLostWork(run, (runId) => followed.has(runId));
    };
    const { questionCursor } = input;
    // A linked caller's wait also ends when the blocking questions it last saw change.
    const questionsChanged = Effect.fnUntraced(function* () {
      if (questionCursor === undefined) return undefined;
      const runs = yield* readRuns;
      if (unreadSteer !== undefined) return undefined;
      const requestedRunId = steeredIntoRunId ?? input.runId;
      const selected =
        requestedRunId === undefined
          ? latestUnheldRun(runs)
          : runs.find((run) => run.id === requestedRunId);
      if (selected == null) return undefined;
      const run = latestFollowed(runs, selected);
      // Only the runs whose work holds this wait open can ask its caller a question.
      const holding =
        input.untilDelegatedWorkSettled === true
          ? [run, ...(yield* delegatedWorkResult).runs]
          : [run];
      const active = new Set(
        holding
          .filter(
            (candidate) => !isTerminalRunStatus(candidate.status) && candidate.status !== "queued",
          )
          .map((candidate) => candidate.id),
      );
      const ids: RuntimeRequestId[] = [];
      if (active.size > 0) {
        const { runtimeRequests } = yield* getProjectThreadRecords(input, ["runtimeRequests"], {
          runtimeRequestStatuses: ["pending"],
        });
        const questions = runtimeRequests.filter(
          (request) => request.kind === "user_input" && request.responseCapability.type === "live",
        );
        if (questions.length > 0) {
          const { nodes } = yield* getProjectThreadRecords(input, ["nodes"], {
            nodeIds: questions.map((question) => question.nodeId),
          });
          const activeNodes = new Set(
            nodes
              .filter((node) => node.runId !== null && active.has(node.runId))
              .map((node) => node.id),
          );
          for (const question of questions) {
            if (activeNodes.has(question.nodeId)) ids.push(question.id);
          }
        }
      }
      const pendingQuestionRequestIds = ids.toSorted();
      if (canonicalJsonDigest(pendingQuestionRequestIds) === questionCursor) return undefined;
      return {
        threadId: input.threadId,
        run: withFollowedLostWork(run),
        timedOut: false,
        pendingQuestionRequestIds,
      };
    });
    const asked = yield* questionsChanged();
    if (asked !== undefined) return asked;
    const questionWatch =
      questionCursor === undefined
        ? Effect.never
        : Stream.mergeAll(
            (
              ["runtime-request.updated", "run.updated", "run.created", "subagent.updated"] as const
            ).map((eventType) =>
              orchestrator.streamStoredEventsFrom({
                threadId: input.threadId,
                afterSequence,
                eventType,
              }),
            ),
            { concurrency: "unbounded" },
          ).pipe(
            Stream.mapError(loadError),
            Stream.mapEffect(() => questionsChanged()),
            Stream.filter((changed) => changed !== undefined),
            Stream.runHead,
            Effect.flatMap(Option.match({ onNone: () => Effect.never, onSome: Effect.succeed })),
          );
    let watchedHost: RunId | undefined;
    const awaitSteer = Effect.fn("ThreadManagementService.awaitSteer")(function* (delivery: {
      messageId: MessageId;
      runId: RunId;
    }) {
      const cursor = yield* orchestrator
        .getThreadEventSequence(input.threadId)
        .pipe(Effect.mapError(loadError));
      if (
        !(yield* orchestrator
          .hasUnreadSteer(input.threadId, delivery.messageId)
          .pipe(Effect.mapError(loadError)))
      )
        return;
      const changed = orchestrator
        .streamStoredEventsFrom({
          threadId: input.threadId,
          afterSequence: cursor,
          eventType: "turn-item.updated",
        })
        .pipe(
          Stream.filter(
            ({ event }) =>
              event.type === "turn-item.updated" &&
              event.payload.type === "user_message" &&
              event.payload.messageId === delivery.messageId,
          ),
          Stream.runHead,
          Effect.mapError(loadError),
          Effect.asVoid,
        );
      if (watchedHost === delivery.runId) return yield* changed;
      watchedHost = delivery.runId;
      yield* Effect.raceFirst(
        changed,
        orchestrator.awaitActiveSteerDelivery(input.threadId, delivery),
      );
    });
    return yield* waitForRecovery<ThreadManagementError>(
      {
        ...input,
        ...(input.untilDelegatedWorkSettled === true
          ? { result: delegatedWorkResult.pipe(Effect.map(({ resultRun }) => resultRun)) }
          : {}),
        readRuns,
        // Matches thread lists: a held queued run is not the thread's latest (pingdotgg/t3code#46107).
        latest: (runs) => latestUnheldRun(runs) ?? undefined,
        events: Stream.mergeAll(
          (
            [
              "run.updated",
              "run.created",
              "thread.metadata-updated",
              "thread.deleted",
              "thread.settled",
              "thread.archived",
              "thread.runtime-mode-updated",
              "thread.model-selection-updated",
              "thread.provider-switched",
              // The answer to a cut run's question starts the run that gives its result.
              ...(input.runId !== undefined && input.untilDelegatedWorkSettled !== true
                ? (["runtime-request.updated"] as const)
                : []),
              ...(input.untilOutput === true ? (["run.output-submitted"] as const) : []),
              ...(input.untilDelegatedWorkSettled === true
                ? ([
                    "subagent.updated",
                    "provider-thread.updated",
                    "runtime-request.updated",
                  ] as const)
                : []),
            ] as const
          ).map((eventType) =>
            orchestrator.streamStoredEventsFrom({
              threadId: input.threadId,
              afterSequence,
              eventType,
            }),
          ),
          { concurrency: "unbounded" },
        ).pipe(Stream.mapError(loadError)),
        rechecks: Stream.fromQueue(runInterrupts).pipe(
          Stream.switchMap((run) =>
            Stream.fromEffect(orchestrator.awaitRunInterrupt(input.threadId, run.id)),
          ),
        ),
        missing: (runId) =>
          new ThreadManagementRunNotFoundError({ threadId: input.threadId, runId }),
        loadError,
      },
      recoveryWait,
      {
        // A latest run cancelled before it started reads as the run before it.
        latest: (runs, run) =>
          latestFollowed(
            runs,
            run.id === input.runId && steeredIntoRunId !== undefined
              ? (runs.find((candidate) => candidate.id === steeredIntoRunId) ?? run)
              : input.runId === undefined && run.status === "cancelled"
                ? (latestUnheldRun(runs.filter((candidate) => candidate.ordinal <= run.ordinal)) ??
                  run)
                : run,
          ),
        // A completed run that still owes its requested output waits like a pending continuation;
        // its run.output-submitted event re-evaluates the wait.
        pending: (run) =>
          unreadSteer !== undefined || owesOutput(run) || openQuestionRunIds.has(run.id)
            ? Effect.sync(() => {
                if (openQuestionRunIds.has(run.id)) Queue.offerUnsafe(runInterrupts, run);
                return true;
              })
            : owesFollowedWork(run)
              ? orchestrator.restartContinuationPending(run).pipe(Effect.mapError(loadError))
              : Effect.succeed(false),
        await: (run) =>
          unreadSteer !== undefined
            ? awaitSteer(unreadSteer)
            : owesOutput(run) || openQuestionRunIds.has(run.id)
              ? Effect.never
              : orchestrator.awaitRestartContinuation(run).pipe(Effect.mapError(loadError)),
      },
    ).pipe(
      Effect.map((waited) =>
        waited.run === null
          ? waited
          : {
              ...waited,
              run: withFollowedLostWork(waited.run),
              ...("resultRun" in waited && waited.resultRun !== undefined
                ? { resultRun: withFollowedLostWork(waited.resultRun) }
                : {}),
            },
      ),
      Effect.raceFirst(questionWatch),
    );
  });

  const awaitUserSteer: ThreadManagementServiceShape["awaitUserSteer"] = Effect.fn(
    "ThreadManagementService.awaitUserSteer",
  )(
    function* (threadId) {
      // Taken before the read, so a steer sent in between still arrives below.
      const afterSequence = yield* orchestrator.getThreadEventSequence(threadId);
      const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"], {
        runStatuses: ACTIVE_RUN_STATUSES,
      });
      const isUserSteer = (
        item: OrchestrationV2TurnItem,
      ): item is Extract<OrchestrationV2TurnItem, { readonly type: "user_message" }> =>
        item.type === "user_message" &&
        (item.inputIntent === "steer" || item.inputIntent === "promoted_queued_to_steer") &&
        isDirectUserMessage(item) &&
        // A live question got its answer directly, and the record of it sits under the question. An
        // answer sent as a message steers the turn like any other.
        (!item.messageId.startsWith("async-answer:") ||
          runs.some((run) => run.rootNodeId === item.nodeId));
      const { turnItems } = yield* orchestrator.getThreadRecords(threadId, ["turnItems"], {
        turnItemTypes: ["user_message"],
        turnItemRunIds: runs.map((run) => run.id),
      });
      const known = turnItems.filter(isUserSteer);
      const now = yield* Clock.currentTimeMillis;
      let unread = false;
      for (const { messageId, startedAt } of known) {
        // A CLI that never reports reading a steer would otherwise end every wait at once.
        if (
          startedAt !== null &&
          now - DateTime.toEpochMillis(startedAt) < UNREAD_STEER_ENDS_WAITS_MS
        ) {
          unread ||= yield* orchestrator.hasUnreadSteer(threadId, messageId);
        }
      }
      if (!unread) {
        const knownIds = new Set(known.map((item) => item.id));
        yield* orchestrator
          .streamStoredEventsFrom({ threadId, afterSequence, eventType: "turn-item.updated" })
          .pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "turn-item.updated" &&
                isUserSteer(event.payload) &&
                !knownIds.has(event.payload.id),
            ),
            Stream.runHead,
          );
      }
      // The provider must have the message before the tool returns, or its agent goes on without
      // it. Bounded, as some providers take a steer only once the tool has returned.
      yield* orchestrator
        .awaitActiveSteerDelivery(threadId)
        .pipe(Effect.timeoutOption(STEER_DELIVERY_WAIT_MS));
    },
    // Without the watch, a wait still ends on its own.
    Effect.catchCause((cause) =>
      Cause.hasInterruptsOnly(cause)
        ? Effect.interrupt
        : Effect.logWarning("orchestration-v2.user-steer-watch-failed", { cause }).pipe(
            Effect.andThen(Effect.never),
          ),
    ),
  );

  const closeAfterRun: ThreadManagementServiceShape["closeAfterRun"] = Effect.fn(
    "orchestrationV2.threadManagement.closeAfterRun",
  )(function* (input) {
    const requestedAt = yield* DateTime.now;
    const requestedSequence = yield* orchestrator.getThreadEventSequence(input.threadId);
    const { run } = yield* waitForThread({ ...input, timeoutMs: AFTER_RUN_WAIT_MS });
    if (run?.status !== "completed") return;
    // Closing now would cancel a restart's rerun of an earlier run's work, which the wait skips.
    if (yield* orchestrator.restartContinuationPending(run))
      yield* orchestrator.awaitRestartContinuation(run);
    // A message steered into this run and read after the request supersedes it.
    const { turnItems } = yield* getProjectThreadRecords(input, ["turnItems"], {
      turnItemRunIds: [run.id],
      turnItemTypes: ["user_message"],
    });
    if (
      turnItems.some(
        (item) =>
          item.type === "user_message" &&
          (item.inputIntent === "steer" || item.inputIntent === "promoted_queued_to_steer") &&
          item.completedAt !== null &&
          !DateTime.isLessThan(DateTime.makeUnsafe(item.completedAt), requestedAt),
      )
    )
      return;
    if (
      input.allowSettlement !== undefined &&
      !(yield* input.allowSettlement.pipe(
        Effect.timeoutOption(Duration.millis(AFTER_RUN_WAIT_MS)),
        Effect.map(Option.getOrElse(() => false)),
      ))
    )
      return;
    const afterSequence = yield* orchestrator.getThreadEventSequence(input.threadId);
    const tryAction = Effect.gen(function* () {
      const sequence = yield* orchestrator.getThreadEventSequence(input.threadId);
      const records = yield* getProjectThreadRecords(input, ["runs"]);
      // An explicit unsettle after the request cancels it, even on an active thread. A new run's
      // dispatch also emits thread.unsettled, but clears the override instead of pinning it active.
      const unsettled = yield* orchestrator
        .streamStoredEventsFrom({
          threadId: input.threadId,
          afterSequence: requestedSequence,
          throughSequence: sequence,
          eventType: "thread.unsettled",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "thread.unsettled" &&
              stored.event.payload.settledOverride === "active",
          ),
          Stream.runHead,
        );
      if (Option.isSome(unsettled)) return true;
      // Both actions end every watch; one the agent started after asking must outlive it.
      if (
        threadPullRequestsOf(records.thread).some(
          (link) =>
            link.watch !== undefined &&
            !DateTime.isLessThan(DateTime.makeUnsafe(link.watch.startedAt), requestedAt),
        )
      )
        return true;
      // A message removed from the queue, or moved into this turn by Send now, leaves a run that
      // never started. It did nothing, so it does not supersede the request.
      const following = records.runs.filter(
        (candidate) => candidate.ordinal > run.ordinal && !cancelledBeforeStart(candidate),
      );
      if (following.length > 0) {
        const { messages } = yield* getProjectThreadRecords(input, ["messages"], {
          messageRunIds: following.map((candidate) => candidate.id),
          messageRoles: ["user"],
        });
        const automaticMessageIds = new Set(
          messages
            .filter(
              (message) =>
                message.role === "user" &&
                (message.notification !== undefined || message.delegatedCompletion !== undefined),
            )
            .map((message) => message.id),
        );
        if (
          messages.some((message) => !automaticMessageIds.has(message.id)) ||
          following.some((candidate) => !automaticMessageIds.has(candidate.userMessageId))
        ) {
          return true;
        }
        if (
          following.some(
            (candidate) => candidate.status !== "queued" && !isTerminalRunStatus(candidate.status),
          )
        )
          return false;
        // A wake cancelled before it started (its result was already read in-turn) did nothing.
        if (
          following.some(
            (candidate) =>
              candidate.status !== "queued" &&
              candidate.status !== "completed" &&
              !cancelledBeforeStart(candidate),
          )
        )
          return true;
      }
      const latest = latestRun(records);
      if (latest === undefined) return true;
      return yield* orchestrator
        .closeThreadIfUnchanged({
          action: input.action,
          commandId: CommandId.make(`server:${input.action}-after-run:${input.runId}:${sequence}`),
          threadId: input.threadId,
          expectedLatestRunId: latest.id,
          requestedAt,
          requestedSequence,
        })
        .pipe(
          Effect.as(true),
          // A notification can start between the projection read and the guarded dispatch.
          Effect.catchTags({
            OrchestratorDispatchError: () => Effect.succeed(false),
            OrchestratorCommandPreviouslyRejectedError: () => Effect.succeed(false),
          }),
        );
    });
    // Work that ends by itself can still owe a follow-up turn, which archiving now would drop.
    // Stop drops those, so only after it does an ended item leave nothing to wait for.
    let stopRequested = false;
    yield* Stream.fromEffect(tryAction).pipe(
      Stream.concat(
        Stream.mergeAll(
          // Background work can end without another run, and nothing else archives the thread later.
          (input.action === "archive"
            ? (["run.updated", "provider-thread.updated", "turn-item.updated"] as const)
            : (["run.updated"] as const)
          ).map((eventType) =>
            orchestrator.streamStoredEventsFrom({
              threadId: input.threadId,
              afterSequence,
              eventType,
            }),
          ),
          { concurrency: "unbounded" },
        ).pipe(
          Stream.filter(({ event }) => {
            if (event.type !== "turn-item.updated") return true;
            if (event.payload.type === "run_interrupt_request") stopRequested = true;
            return stopRequested && turnItemUpdateCanEndBackgroundWork(event.payload);
          }),
          Stream.mapEffect(() => tryAction),
        ),
      ),
      Stream.filter((done) => done),
      Stream.runHead,
      Effect.timeoutOption(Duration.millis(AFTER_RUN_WAIT_MS)),
    );
  });

  const closeThread: ThreadManagementServiceShape["closeThread"] = Effect.fn(
    "orchestrationV2.threadManagement.closeThread",
  )(function* (input) {
    const shell = input.byOwnAgent ? yield* orchestrator.getThreadShell(input.threadId) : null;
    if (shell != null && shell.activeRunId !== null) {
      // Whatever cancels this request also cancels an older one, so only the newest waits.
      yield* closeAfterRun({
        action: input.action,
        projectId: shell.projectId,
        threadId: shell.id,
        runId: shell.activeRunId,
        ...(input.allowSettlement === undefined ? {} : { allowSettlement: input.allowSettlement }),
      }).pipe(
        Effect.ignoreCause({ log: true }),
        FiberMap.run(pendingCloses, `${input.action}:${shell.id}`),
      );
      return input.action === "archive"
        ? ({ archivesWhenTurnEnds: true } as const)
        : ({ settlesWhenTurnEnds: true } as const);
    }
    const result = yield* dispatch({
      type: `thread.${input.action}`,
      commandId: input.commandId,
      threadId: input.threadId,
    });
    return { sequence: result.sequence };
  });

  const interruptThread: ThreadManagementServiceShape["interruptThread"] = Effect.fn(
    "ThreadManagementService.interruptThread",
  )(function* (input) {
    const explicitRun =
      input.runId === undefined
        ? undefined
        : (yield* getProjectThreadRecords(input, ["runs"], { runIds: [input.runId] })).runs[0];
    if (input.runId !== undefined && explicitRun === undefined) {
      return yield* new ThreadManagementRunNotFoundError({
        threadId: input.threadId,
        runId: input.runId,
      });
    }
    if (input.followRestart === true && explicitRun !== undefined) {
      const result = yield* orchestrator.interruptRunFollowingRestart({
        type: "run.interrupt",
        threadId: input.threadId,
        commandId: input.commandId,
        runId: explicitRun.id,
        ...(input.reason === undefined ? {} : { reason: input.reason }),
        ...(input.stoppedBy === undefined ? {} : { stoppedBy: input.stoppedBy }),
      });
      if (result.dispatch !== undefined) {
        return { type: "interrupt_requested", run: result.run, dispatch: result.dispatch } as const;
      }
      if (!isTerminalRunStatus(result.run.status)) {
        return yield* new ThreadManagementThreadNotInterruptibleError({
          threadId: input.threadId,
          runId: result.run.id,
        });
      }
      return {
        type: "already_terminal",
        run: { ...result.run, status: result.run.status },
      } as const;
    }
    if (explicitRun !== undefined && isTerminalRunStatus(explicitRun.status)) {
      return {
        type: "already_terminal",
        run: explicitRun as OrchestrationV2Run & {
          readonly status: ThreadManagementTerminalRunStatus;
        },
      } as const;
    }
    const requestStop = (
      run: OrchestrationV2Run,
      command: Parameters<typeof orchestrator.dispatch>[0],
    ) =>
      orchestrator.dispatch(command).pipe(
        Effect.map((dispatch) => ({ type: "interrupt_requested", run, dispatch }) as const),
        Effect.catchTags({
          // The run can end between the read above and the dispatch, which then refuses it.
          OrchestratorDispatchError: Effect.fnUntraced(function* (error) {
            const { runs } = yield* getProjectThreadRecords(input, ["runs"], { runIds: [run.id] });
            const current = runs.find((candidate) => candidate.id === run.id);
            if (current === undefined || !isTerminalRunStatus(current.status)) return yield* error;
            return {
              type: "already_terminal",
              run: { ...current, status: current.status },
            } as const;
          }),
        }),
      );
    if (explicitRun?.status === "queued") {
      return yield* requestStop(explicitRun, {
        type: "queued-run.cancel",
        commandId: input.commandId,
        threadId: input.threadId,
        runId: explicitRun.id,
      });
    }
    const interruptibleRun = latestActiveRun(
      yield* getProjectThreadRecords(input, ["runs"], { runStatuses: ACTIVE_RUN_STATUSES }),
    );
    if (explicitRun !== undefined && interruptibleRun?.id !== explicitRun.id) {
      // The named run may have finished between the two reads.
      const { runs } = yield* getProjectThreadRecords(input, ["runs"], {
        runIds: [explicitRun.id],
      });
      const current = runs[0];
      if (current !== undefined && isTerminalRunStatus(current.status)) {
        return { type: "already_terminal", run: { ...current, status: current.status } } as const;
      }
      return yield* new ThreadManagementThreadNotInterruptibleError({
        threadId: input.threadId,
        runId: explicitRun.id,
      });
    }
    if (interruptibleRun === undefined) return { type: "no_active_run" } as const;
    return yield* requestStop(interruptibleRun, {
      type: "run.interrupt",
      commandId: input.commandId,
      threadId: input.threadId,
      runId: interruptibleRun.id,
      ...(input.reason === undefined ? {} : { reason: input.reason }),
      ...(input.stoppedBy === undefined ? {} : { stoppedBy: input.stoppedBy }),
    });
  });

  const forceStopThread: ThreadManagementServiceShape["forceStopThread"] = Effect.fn(
    "ThreadManagementService.forceStopThread",
  )(
    function* (input) {
      // Under the thread lock no new run can be created between the check and the kill. The
      // settlement below dispatches, which takes that lock itself, so it runs after release.
      const { providerThreads, providerTurn, target, killed } = yield* threadDispatch.withLock(
        input.threadId,
        Effect.gen(function* () {
          const records = yield* orchestrator.getThreadRecords(
            input.threadId,
            ["runs", "providerThreads"],
            { stopRunIds: [] },
          );
          const limit = yield* DispatchModeLimit;
          const exceeded =
            limit === undefined ? undefined : exceededDispatchModeLimit(limit, records.thread);
          if (limit !== undefined && exceeded !== undefined) {
            if (limit.refused !== undefined) {
              yield* Ref.set(limit.refused, {
                threadId: input.threadId,
                runtimeMode: records.thread.runtimeMode,
                interactionMode: records.thread.interactionMode,
                mode: exceeded,
              });
            }
            return yield* new OrchestrationV2ForceStopThreadError({ threadId: input.threadId });
          }
          // The run Force stop acts on: the active one, else the latest that started. Queued
          // follow-ups never ran, so they neither count as targets nor supersede the request.
          const target =
            latestActiveRun(records) ??
            records.runs
              .filter((run) => run.status !== "queued")
              .reduce<OrchestrationV2Run | undefined>(
                (current, run) =>
                  current === undefined || run.ordinal > current.ordinal ? run : current,
                undefined,
              );
          if (input.runId !== undefined && input.runId !== target?.id) {
            return yield* new OrchestrationV2ForceStopThreadError({
              threadId: input.threadId,
              reason: "superseded",
            });
          }
          const providerTurn =
            target === undefined
              ? undefined
              : (yield* orchestrator.getThreadRecords(input.threadId, ["providerTurns"], {
                  providerTurnAttemptId: target.activeAttemptId,
                })).providerTurns.findLast(
                  (turn) => !isActiveRun(target) || turn.status === "running",
                );
          // Shared scopes are never tracked per thread, so this only kills the thread's own agent.
          const killed = yield* agentScope.kill(input.threadId);
          return { providerThreads: records.providerThreads, providerTurn, target, killed };
        }),
      );
      const sessionIds = new Set(
        providerThreads.flatMap((providerThread) =>
          providerThread.appThreadId === input.threadId && providerThread.providerSessionId !== null
            ? [providerThread.providerSessionId]
            : [],
        ),
      );
      // A run that already ended may still hold background work; settling it is a no-op otherwise.
      const run = target;
      if (run !== undefined) {
        const active = isActiveRun(run);
        const commandId = CommandId.make(
          `server:force-stop:${run.id}:${yield* Clock.currentTimeMillis}`,
        );
        yield* providerTurn === undefined && !active
          ? Effect.void
          : providerTurn === undefined
            ? orchestrator.dispatch({
                type: "run.interrupt",
                commandId,
                threadId: input.threadId,
                runId: run.id,
                reason: FORCE_STOP_REASON,
                allowAlreadySettled: true,
              })
            : orchestrator.dispatch({
                type: "thread.background-work.settle",
                commandId,
                threadId: input.threadId,
                providerThreadId: providerTurn.providerThreadId,
                providerTurnId: providerTurn.id,
                reason: FORCE_STOP_REASON,
              });
        // A run that had ended with work left in the background stays completed, so nothing else
        // takes back what a captain said about that work.
        const shell = yield* orchestrator.getThreadShell(input.threadId);
        if (shell?.captain?.status !== undefined) {
          yield* orchestrator
            .dispatch({
              type: "captain_status.record",
              commandId: CommandId.make(`${commandId}:status`),
              threadId: input.threadId,
              runId: run.id,
              status: null,
            })
            .pipe(Effect.ignore);
        }
      }
      const ownProviderThreadIds = providerThreads.flatMap((providerThread) =>
        providerThread.appThreadId === input.threadId ? [providerThread.id] : [],
      );
      // Settling the target can promote a queued follow-up onto the same session; that run is
      // not Force stop's to end. Only a newer run bound to a provider thread on this session
      // counts. An unreadable thread counts as one, so its sessions are kept.
      const throughRunOrdinal = target?.ordinal ?? 0;
      const laterRunActive = (providerSessionId: ProviderSessionId) =>
        orchestrator
          .getThreadRecords(input.threadId, ["runs", "providerThreads"], {
            runStatuses: ACTIVE_RUN_STATUSES,
          })
          .pipe(
            Effect.map(({ runs, providerThreads }) => {
              const onSession = new Set(
                providerThreads.flatMap((providerThread) =>
                  providerThread.providerSessionId === providerSessionId ? [providerThread.id] : [],
                ),
              );
              return runs.some(
                (run) =>
                  run.ordinal > throughRunOrdinal &&
                  isActiveRun(run) &&
                  run.providerThreadId !== null &&
                  onSession.has(run.providerThreadId),
              );
            }),
            Effect.orElseSucceed(() => true),
          );
      const detach = (providerSessionId: ProviderSessionId) =>
        sessions
          .detach({ providerSessionId, threadId: input.threadId, detail: FORCE_STOP_REASON })
          .pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("orchestration-v2.force-stop-detach-failed", {
                threadId: input.threadId,
                cause,
              }),
            ),
            Effect.forkIn(layerScope),
          );
      let shared = false;
      const sharedWith = new Set<ThreadId>();
      const releases: Array<{
        readonly providerSessionId: ProviderSessionId;
        readonly fiber: Fiber.Fiber<boolean, ProviderSessionManager.ProviderSessionManagerV2Error>;
      }> = [];
      for (const providerSessionId of sessionIds) {
        if (!(yield* sessions.isLive(providerSessionId))) continue;
        // Decided just before teardown, so the reply matches what happens to the process.
        const others = yield* sessions.otherWorkingThreads({
          providerSessionId,
          threadId: input.threadId,
        });
        for (const threadId of others) sharedWith.add(threadId);
        if (others.length > 0) {
          shared = true;
          yield* detach(providerSessionId);
          continue;
        }
        // The session manager re-checks atomically with turn starts and keeps a session a
        // sibling began using in the meantime.
        const fiber = yield* sessions
          .releaseUnlessBusy({
            providerSessionId,
            ownProviderThreadIds,
            throughRunOrdinal,
            // A promoted follow-up may not have marked its turn busy yet.
            keepIf: laterRunActive(providerSessionId),
            retireProcess: true,
            reason: "manual_shutdown",
            detail: FORCE_STOP_REASON,
          })
          .pipe(Effect.forkIn(layerScope));
        releases.push({ providerSessionId, fiber });
      }
      // Teardown waits on the provider's own exit paths; past this bound it keeps going on its own.
      let releasing = false;
      for (const release of releases) {
        const released = yield* Fiber.join(release.fiber).pipe(
          Effect.timeoutOption(FORCE_STOP_RELEASE_WAIT),
        );
        if (Option.isNone(released)) {
          releasing = true;
        } else if (!released.value && !(yield* laterRunActive(release.providerSessionId))) {
          shared = true;
          yield* detach(release.providerSessionId);
        }
      }
      return {
        outcome: killed ? "killed" : shared ? "shared" : releasing ? "releasing" : "released",
        sharedWithThreadIds: [...sharedWith],
      } as const;
    },
    (effect, input) =>
      effect.pipe(
        Effect.mapError((cause) =>
          isForceStopThreadError(cause)
            ? cause
            : new OrchestrationV2ForceStopThreadError({ threadId: input.threadId, cause }),
        ),
      ),
  );

  const stopWorkflow: ThreadManagementServiceShape["stopWorkflow"] = Effect.fn(
    "ThreadManagementService.stopWorkflow",
  )(
    function* (input) {
      const readUnavailable = <A, E>(effect: Effect.Effect<A, E>) =>
        effect.pipe(
          Effect.mapError(
            (cause) =>
              new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable", cause }),
          ),
        );
      const records = yield* readUnavailable(
        orchestrator.getThreadRecords(input.threadId, ["subagents"], {
          subagentIds: [input.subagentId],
        }),
      );
      if (records.thread.deletedAt !== null) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable" });
      }
      // Check mode limits under the lock so users cannot raise modes between validation and Stop.
      const limit = yield* DispatchModeLimit;
      const exceeded =
        limit === undefined ? undefined : exceededDispatchModeLimit(limit, records.thread);
      if (limit !== undefined && exceeded !== undefined) {
        if (limit.refused !== undefined) {
          yield* Ref.set(limit.refused, {
            threadId: input.threadId,
            runtimeMode: records.thread.runtimeMode,
            interactionMode: records.thread.interactionMode,
            mode: exceeded,
          });
        }
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable" });
      }
      const task = records.subagents.find((candidate) => candidate.id === input.subagentId);
      if (
        task === undefined ||
        task.threadId !== input.threadId ||
        task.workflow === undefined ||
        task.status !== "running"
      ) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "not-running" });
      }
      if (task.origin !== "provider_native" || task.driver !== "claudeAgent") {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unsupported" });
      }
      const runs =
        task.providerThreadId === null && task.runId !== null
          ? (yield* readUnavailable(
              orchestrator.getThreadRecords(input.threadId, ["runs"], { runIds: [task.runId] }),
            )).runs
          : [];
      const providerThreadId = task.providerThreadId ?? runs[0]?.providerThreadId;
      const providerThreads =
        providerThreadId == null
          ? []
          : (yield* readUnavailable(
              orchestrator.getThreadRecords(input.threadId, ["providerThreads"], {
                providerThreadIds: [providerThreadId],
              }),
            )).providerThreads;
      const providerThread = providerThreads.find(
        (candidate) =>
          candidate.id === providerThreadId &&
          candidate.appThreadId === input.threadId &&
          candidate.providerInstanceId === task.providerInstanceId &&
          candidate.driver === task.driver,
      );
      const taskId = task.nativeTaskRef?.nativeId;
      if (providerThread?.providerSessionId == null || taskId == null || taskId.length === 0) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable" });
      }
      const runtime = yield* sessions
        .get(providerThread.providerSessionId)
        .pipe(
          Effect.mapError(
            (cause) =>
              new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable", cause }),
          ),
        );
      if (Option.isNone(runtime)) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable" });
      }
      if (runtime.value.stopTask === undefined) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unsupported" });
      }
      // Bounded so a provider that never answers cannot hold the thread lock.
      yield* runtime.value.stopTask({ providerThread, taskId }).pipe(
        Effect.timeout("15 seconds"),
        Effect.mapError(
          (cause) =>
            new OrchestrationV2StopWorkflowError({
              ...input,
              reason: "stop-failed",
              cause,
            }),
        ),
      );
    },
    (effect, input) => effect.pipe((effect) => threadDispatch.withLock(input.threadId, effect)),
  );

  const awaitBackgroundTasks: ThreadManagementServiceShape["awaitBackgroundTasks"] = Effect.fn(
    "ThreadManagementService.awaitBackgroundTasks",
  )(function* (input) {
    const unavailable = (cause?: unknown) =>
      new ThreadManagementBackgroundWaitError({
        threadId: input.threadId,
        reason: "unavailable",
        ...(cause === undefined ? {} : { cause }),
      });
    const {
      thread: { activeProviderThreadId },
    } = yield* orchestrator.getThreadRecords(input.threadId, []).pipe(Effect.mapError(unavailable));
    // Without the filter this also reads the provider thread of every subagent the thread ever had.
    const records = yield* orchestrator
      .getThreadRecords(input.threadId, ["providerThreads"], {
        providerThreadIds: activeProviderThreadId === null ? [] : [activeProviderThreadId],
      })
      .pipe(Effect.mapError(unavailable));
    const providerThread = records.providerThreads.find(
      (candidate) =>
        candidate.id === records.thread.activeProviderThreadId &&
        candidate.appThreadId === input.threadId,
    );
    if (records.thread.deletedAt !== null || providerThread?.providerSessionId == null) {
      return yield* unavailable();
    }
    const runtime = yield* sessions
      .get(providerThread.providerSessionId)
      .pipe(Effect.mapError(unavailable));
    if (Option.isNone(runtime)) {
      return yield* unavailable();
    }
    if (runtime.value.awaitBackgroundTasks === undefined) {
      return yield* new ThreadManagementBackgroundWaitError({
        threadId: input.threadId,
        reason: "unsupported",
      });
    }
    const needsUserAction = input.awaited && input.needsUserAction === true;
    if (needsUserAction && runtime.value.holdsTurnForBackgroundWait === true) {
      return yield* new ThreadManagementBackgroundWaitError({
        threadId: input.threadId,
        reason: "user_action_unsupported",
      });
    }
    const { matched, unmatchedKind } = yield* runtime.value
      .awaitBackgroundTasks({
        providerThread,
        taskIds: input.taskIds,
        awaited: input.awaited,
        needsUserAction,
      })
      .pipe(
        Effect.timeout(
          (input.awaited ? runtime.value.backgroundWaitTimeoutMs : undefined) ?? 15_000,
        ),
        Effect.mapError(
          (cause) =>
            new ThreadManagementBackgroundWaitError({
              threadId: input.threadId,
              reason: "failed",
              awaited: input.awaited,
              cause,
            }),
        ),
      );
    if (input.awaited && matched.length === 0) {
      return yield* new ThreadManagementBackgroundWaitError({
        threadId: input.threadId,
        reason: "unmatched",
        ...(unmatchedKind === undefined ? {} : { unmatchedKind }),
      });
    }
    const matchedIds = new Set(matched);
    return { matched, unmatched: input.taskIds.filter((taskId) => !matchedIds.has(taskId)) };
  });

  // Mirrors what Orchestrator's thread.stop would change; a clause missing here leaves that work running.
  const childNeedsStop = (
    child: ProjectionRecords<"runs" | "providerThreads" | "turnItems" | "subagents">,
  ): boolean => {
    if (child.thread.deletedAt !== null) return false;
    const latestRun = child.runs.findLast((run) => run.status !== "queued");
    const hasStoppableRun = child.runs.some(
      (run) =>
        run.status === "preparing" ||
        run.status === "starting" ||
        run.status === "running" ||
        run.status === "queued" ||
        run.delegatedCompletion?.delivery != null,
    );
    const hasPendingRecovery =
      latestRun !== undefined &&
      (latestRun.status === "cancelled" ||
        (latestRun.status === "failed" &&
          (latestRun.restartContinuationOfRunId !== undefined ||
            child.thread.limitRecovery?.runId !== latestRun.id ||
            child.thread.limitRecovery.autoResume !== false)));
    const hasPendingSubagent = child.subagents.some(
      (task) =>
        (task.origin === "provider_native" &&
          task.runId !== null &&
          isOrchestrationV2WorkActive(task.status)) ||
        (task.origin === "app_owned" &&
          (isOrchestrationV2WorkActive(task.status) ||
            (task.runId !== null &&
              task.completionDelivery?.state !== "acknowledged" &&
              task.completionDelivery?.state !== "delivered" &&
              task.completionDelivery?.state !== "disposed"))),
    );
    return (
      hasStoppableRun ||
      hasPendingRecovery ||
      child.thread.limitRecovery?.autoResume === true ||
      (child.thread.pullRequests ?? []).some((link) => link.watch !== undefined) ||
      derivePendingBackgroundWork({
        latestRun,
        providerThreads: child.providerThreads,
        turnItems: child.turnItems,
        activeProviderThreadId: child.thread.activeProviderThreadId,
        runs: child.runs,
      }).length > 0 ||
      child.turnItems.some(
        (item) => item.type === "link_request" && item.linkStatus === "pending",
      ) ||
      hasPendingSubagent
    );
  };

  const stopDelegatedTasks: ThreadManagementServiceShape["stopDelegatedTasks"] = Effect.fn(
    "ThreadManagementService.stopDelegatedTasks",
  )(function* (input) {
    const requestedAt = input.requestedAt ?? DateTime.formatIso(yield* DateTime.now);
    const snapshot = yield* orchestrator.getShellSnapshot();
    const shells = [...snapshot.threads, ...snapshot.archivedThreads];
    const { subagents, thread: parent } = yield* orchestrator.getThreadRecords(input.threadId, [
      "subagents",
    ]);
    // Fork: one flat walk covers every subagent descendant, including those whose parent was
    // deleted, so each stopped child skips its own delegated-task walk.
    const descendants = yield* readStopDescendants(input.threadId, shells, (id) =>
      orchestrator.getThreadRecords(id, []).pipe(
        Effect.map(({ thread }) => Option.some(thread)),
        Effect.catchTags({
          OrchestratorProjectionError: (error) =>
            isProjectionThreadNotFound(error.cause) ? Effect.succeedNone : Effect.fail(error),
        }),
      ),
    );
    const failures: Array<
      Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
    > = [];
    const activeChildThreadIds = new Set(
      subagents.flatMap((task) =>
        task.origin === "app_owned" &&
        task.childThreadId !== null &&
        isOrchestrationV2WorkActive(task.status)
          ? [task.childThreadId]
          : [],
      ),
    );
    // A coordinator can have thousands of finished children; checking each one costs several reads.
    const idleChildThreadIds = new Set(
      subagents.some(
        (task) =>
          task.origin === "app_owned" &&
          task.childThreadId !== null &&
          !activeChildThreadIds.has(task.childThreadId),
      )
        ? yield* orchestrator.listIdleAppOwnedChildThreadIds(input.threadId)
        : [],
    );
    const shellsById = new Map(shells.map((shell) => [shell.id, shell]));
    const isCaptain = parent.captain != null;
    // A captain's records also name threads the user took back, and it can be given one after the
    // Stop was asked for. Both go on.
    const notItsOwn = new Set<ThreadId>();
    if (isCaptain) {
      const requestedAtMs = Date.parse(requestedAt);
      for (const task of subagents) {
        if (task.childThreadId === null) continue;
        const shell = shellsById.get(task.childThreadId);
        if (shell !== undefined && !isRunBy(shell.lineage, input.threadId))
          notItsOwn.add(task.childThreadId);
      }
      for (const threadId of descendants) {
        const shell = shellsById.get(threadId);
        if (shell === undefined || !isRunBy(shell.lineage, input.threadId)) continue;
        const { thread } = yield* orchestrator.getThreadRecords(threadId, []);
        if (thread.takenOver == null || Date.parse(thread.takenOver.at) <= requestedAtMs) continue;
        notItsOwn.add(threadId);
        for (const nested of subagentDescendants(threadId, shells)) notItsOwn.add(nested);
      }
    }
    const stoppedChildThreadIds = new Set<ThreadId>(descendants);
    for (const task of subagents) {
      if (task.origin === "app_owned" && task.childThreadId !== null)
        stoppedChildThreadIds.add(task.childThreadId);
    }
    for (const threadId of notItsOwn) stoppedChildThreadIds.delete(threadId);
    // A coordinator can have thousands of finished remote tasks, enough to use up the time a Stop
    // has, so they come after everything still running.
    const finishedRemoteTasks: Array<Effect.Effect<void>> = [];
    const stopRemoteTasks = Effect.fn("ThreadManagementService.stopRemoteTasks")(function* (
      parentThreadId: ThreadId,
      tasks: typeof subagents,
      retirement?: typeof input.forkRetirementStop,
    ) {
      for (const task of tasks) {
        // A task in a linked environment ends here; its follower then stops it there.
        if (
          task.origin !== "app_owned" ||
          task.childThreadId !== null ||
          task.remoteChild === undefined
        )
          continue;
        const stop = (input.remoteDispatch ?? dispatch)({
          type: "delegated_task.remote.observe",
          commandId: CommandId.make(`${input.commandId}:stop-intent:${task.id}`),
          parentThreadId,
          taskId: task.id,
          ...(retirement === undefined ? {} : { forkRetirementStop: retirement }),
          stop: {
            requestId: `${input.commandId}:stop:${task.id}`,
            state: "pending",
            ...(input.reason === undefined ? {} : { reason: input.reason }),
          },
          stopResult: {
            status: "interrupted",
            result:
              input.reason === undefined
                ? "Stopped with its parent."
                : `Stopped with its parent: ${input.reason}`,
          },
        }).pipe(
          Effect.catch((error) =>
            Effect.logWarning("Unable to stop a delegated task", {
              parentThreadId,
              taskId: task.id,
              error,
            }).pipe(Effect.andThen(Effect.sync(() => failures.push(error)))),
          ),
          Effect.asVoid,
        );
        // One with its result keeps it, but its thread there may run follow-up work.
        const finished =
          task.result !== null &&
          (task.remoteChild.snapshot === undefined ||
            task.remoteChild.snapshot.workState === "result_available");
        if (finished) finishedRemoteTasks.push(stop);
        else yield* stop;
      }
    });
    yield* stopRemoteTasks(input.threadId, subagents, input.forkRetirementStop);
    const provenance = input.forkRetirementStop ?? {
      ancestorThreadId: input.threadId,
      originalToken: input.commandId,
      ...(input.beforeAncestorStop === true ? { preCommit: true as const } : {}),
    };
    for (const threadId of stoppedChildThreadIds) {
      const shell = shellsById.get(threadId);
      const runByCaptain =
        isCaptain && shell !== undefined && isRunBy(shell.lineage, input.threadId);
      // An already-idle child is retired but not marked as stopped: its completed run was not
      // interrupted. An unreadable child is stopped in full.
      const idle =
        !activeChildThreadIds.has(threadId) &&
        (idleChildThreadIds.has(threadId) ||
          (yield* Effect.gen(function* () {
            const child = yield* orchestrator.getThreadRecords(
              threadId,
              ["runs", "providerThreads", "turnItems", "subagents"],
              {
                turnItemTypes: ["command_execution", "dynamic_tool", "subagent", "link_request"],
                turnItemStatuses: ["pending", "running", "waiting"],
                stopRunIds: [],
              },
            );
            // Open work of a rolled-back run doesn't count, so load the runs these items belong to.
            const loadedRunIds = new Set(child.runs.map((run) => run.id));
            const itemRunIds = child.turnItems.flatMap((item) =>
              item.runId === null || loadedRunIds.has(item.runId) ? [] : [item.runId],
            );
            const { runs: itemRuns } =
              itemRunIds.length === 0
                ? { runs: [] }
                : yield* orchestrator.getThreadRecords(threadId, ["runs"], { runIds: itemRunIds });
            return !childNeedsStop({ ...child, runs: [...itemRuns, ...child.runs] });
          }).pipe(Effect.orElseSucceed(() => false))));
      yield* dispatch({
        type: "thread.stop",
        commandId: CommandId.make(`${input.commandId}:stop:${threadId}`),
        threadId,
        ...(runByCaptain ? { expectedParentThreadId: input.threadId } : {}),
        stopDelegatedTasks: false,
        forkRetirementStop: provenance,
        ...(idle ? { retireOnly: true as const } : {}),
        ...(input.reason === undefined ? {} : { reason: input.reason }),
        ...(input.stoppedBy === undefined ? {} : { stoppedBy: input.stoppedBy }),
      }).pipe(
        // The user can take it back from a captain at any moment, and then it goes on.
        Effect.catch((error) =>
          !runByCaptain
            ? Effect.fail(error)
            : orchestrator
                .getThreadShell(threadId)
                .pipe(
                  Effect.flatMap((current) =>
                    current !== null && isRunBy(current.lineage, input.threadId)
                      ? Effect.fail(error)
                      : Effect.void,
                  ),
                ),
        ),
        Effect.andThen(
          Effect.gen(function* () {
            const child = yield* orchestrator.getThreadRecords(threadId, ["subagents"]);
            if (
              child.thread.forkRetirement?.token === provenance.originalToken &&
              !child.thread.forkResumedRetirements?.includes(provenance.originalToken)
            )
              yield* stopRemoteTasks(threadId, child.subagents, provenance);
          }),
        ),
        Effect.catch((error) =>
          Effect.logWarning("Unable to stop a delegated task", {
            parentThreadId: input.threadId,
            threadId,
            error,
          }).pipe(Effect.andThen(Effect.sync(() => failures.push(error)))),
        ),
      );
    }
    yield* Effect.all(finishedRemoteTasks, { discard: true });
    if (failures[0] !== undefined) return yield* failures[0];
  });

  return ThreadManagementService.of({
    withAgentLinkLock: threadDispatch.withLinkLock,
    ensureLegacyTranscript,
    searchThreadStream: (input) =>
      Stream.unwrap(
        ensureProjectionTranscript(input.threadId).pipe(
          Effect.as(orchestrator.searchThreadStream(input)),
        ),
      ),
    searchThread: Effect.fn("ThreadManagementService.searchThread")(function (input) {
      return ensureProjectionTranscript(input.threadId).pipe(
        Effect.andThen(orchestrator.searchThread(input)),
      );
    }),
    dispatch,
    getThreadHistoryPage: Effect.fn("ThreadManagementService.getThreadHistoryPage")(
      function* (threadId, cursor, throughEntryId, conversationOnly, workMode, throughStart) {
        yield* ensureProjectionTranscript(threadId);
        const firstItemId =
          throughStart && workMode !== "work"
            ? (yield* orchestrator.getTimelinePage(threadId, {
                limit: 1,
                view: conversationOnly ? "messages" : "activity",
              })).items[0]?.sourceItemId
            : undefined;
        const page = yield* orchestrator.getThreadHistoryPage(
          threadId,
          cursor,
          firstItemId ?? throughEntryId,
          conversationOnly,
          workMode,
        );
        observe?.(workMode === "work" ? "work" : "history", page.items);
        return page;
      },
    ),
    getTimelinePage: Effect.fn("ThreadManagementService.getTimelinePage")(
      function (threadId, options) {
        return ensureProjectionTranscript(threadId).pipe(
          Effect.andThen(orchestrator.getTimelinePage(threadId, options)),
          Effect.flatMap((page) =>
            withLiveRows(page.items).pipe(Effect.map((items) => ({ ...page, items }))),
          ),
        );
      },
    ),
    getMessageCount: Effect.fn("ThreadManagementService.getMessageCount")(function (threadId) {
      return ensureProjectionTranscript(threadId).pipe(
        Effect.andThen(orchestrator.getMessageCount(threadId)),
      );
    }),
    getRunCount: Effect.fn("ThreadManagementService.getRunCount")(function (threadId) {
      return ensureProjectionTranscript(threadId).pipe(
        Effect.andThen(orchestrator.getRunCount(threadId)),
      );
    }),
    getMessagesById: Effect.fn("ThreadManagementService.getMessagesById")(
      function (threadId, messageIds) {
        return ensureProjectionTranscript(threadId).pipe(
          Effect.andThen(orchestrator.getMessagesById(threadId, messageIds)),
        );
      },
    ),
    outboundMessages: orchestrator.outboundMessages,
    inboundMessages: orchestrator.inboundMessages,
    getTurnItem: Effect.fn("ThreadManagementService.getTurnItem")(function (input) {
      return ensureProjectionTranscript(input.threadId).pipe(
        Effect.andThen(orchestrator.getTurnItem(input)),
        Effect.flatMap((item) =>
          item === null ? Effect.succeed(null) : commandOutput.withLiveOutput(item),
        ),
        Effect.map((item) => {
          const detail =
            item === null || isToolOutputExpired(item) ? null : projectTurnItemForDetail(item);
          observe?.("detail", detail === null ? [] : [detail]);
          return { item: detail };
        }),
      );
    }),
    getThreadRecords: Effect.fn("ThreadManagementService.getThreadRecords")(
      function (threadId, fields, filter) {
        return ensureProjectionTranscript(threadId).pipe(
          Effect.andThen(orchestrator.getThreadRecords(threadId, fields, filter)),
        );
      },
    ),
    getWorkspaceMoveBlocker: orchestrator.getWorkspaceMoveBlocker,
    hasUnsettledCheckpointCapture: orchestrator.hasUnsettledCheckpointCapture,
    getThreadIdsMovingWith: orchestrator.getThreadIdsMovingWith,
    hasUnreadSteer: orchestrator.hasUnreadSteer,
    awaitActiveSteerDelivery: orchestrator.awaitActiveSteerDelivery,
    awaitUserSteer,
    getThreadProjection,
    getCheckpointContext,
    getThreadSnapshot,
    getThreadTranscript,
    getThreadSnapshotWindow,
    getProjectThreadRecords,
    getAgentAwarenessSnapshot: orchestrator.getAgentAwarenessSnapshot,
    getShellSnapshot: orchestrator.getShellSnapshot,
    listActiveSubagentThreadIds: orchestrator.listActiveSubagentThreadIds,
    countThreads: orchestrator.countThreads,
    listActiveShellIndex: orchestrator.listActiveShellIndex,
    listActiveThreadPage: orchestrator.listActiveThreadPage,
    listOlderSettledThreads: orchestrator.listOlderSettledThreads,
    readShellSnapshot: orchestrator.readShellSnapshot,
    getThreadShell: orchestrator.getThreadShell,
    findAppOwnedTaskThreadId: orchestrator.findAppOwnedTaskThreadId,
    listAppOwnedChildThreadIds: Effect.fn("ThreadManagementService.listAppOwnedChildThreadIds")(
      function (threadId) {
        return ensureProjectionTranscript(threadId).pipe(
          Effect.andThen(orchestrator.listAppOwnedChildThreadIds(threadId)),
        );
      },
    ),
    getThreadTitles: orchestrator.getThreadTitles,
    getThreadLinkMetadata: orchestrator.getThreadLinkMetadata,
    listProjectThreads,
    sendToThread,
    steerQueuedRun,
    askCaptainUser,
    setCaptainStatus,
    submitRunOutput,
    assertProviderInstanceEnabled,
    isProviderInstanceEnabledForProject,
    hasReceipt,
    hasAcceptedReceipt,
    receiptThreadId,
    waitForThread,
    closeAfterRun,
    closeThread,
    interruptThread,
    stopDelegatedTasks,
    stopWorkflow,
    forceStopThread,
    awaitBackgroundTasks,
    getThreadEventSequence: orchestrator.getThreadEventSequence,
    recoverDelegatedTask: orchestrator.recoverDelegatedTask,
    cancelDelegatedTask: orchestrator.cancelDelegatedTask,
    recordRestartCutDecline: orchestrator.recordRestartCutDecline,
    readRunRecovery: recoveryHooks.readRunRecovery,
    readRestartCutView: orchestrator.readRestartCutView,
    delegatedTaskResultPending: orchestrator.delegatedTaskResultPending,
    delegatedWaitState: orchestrator.delegatedWaitState,
    recoveredQuestionPending: orchestrator.recoveredQuestionPending,
    streamStoredEventsFrom: orchestrator.streamStoredEventsFrom,
    streamDomainEvents: orchestrator.streamDomainEvents,
    streamDomainEventsFrom: orchestrator.streamDomainEventsFrom,
    streamReactorEvents: orchestrator.streamReactorEvents,
  });
});

const layerThreadWorktreeRestoreNoop = Layer.succeed(ThreadWorktreeRestore, {
  restore: Effect.fn("ThreadWorktreeRestore.restore")(function () {
    return Effect.void;
  }),
  restoreLeased: Effect.fn("ThreadWorktreeRestore.restoreLeased")(function () {
    return Effect.void;
  }),
  markSetupPending: Effect.fn("ThreadWorktreeRestore.markSetupPending")(function () {
    return Effect.void;
  }),
  pendingSetup: Effect.fn("ThreadWorktreeRestore.pendingSetup")(function () {
    return Effect.undefined;
  }),
  setupDone: Effect.fn("ThreadWorktreeRestore.setupDone")(function () {
    return Effect.void;
  }),
  runSetupOnce: Effect.fn("ThreadWorktreeRestore.runSetupOnce")(function* <A, E, R>(
    _worktreePath: string,
    setup: Effect.Effect<A, E, R>,
    _options: { readonly recreated: boolean },
  ) {
    return yield* setup;
  }),
});

const layerCommandOutputPassThrough = Layer.mock(CommandOutputHub.CommandOutputHub)({
  withLiveOutput: Effect.succeed,
});

const layerLegacyV1ThreadImporterNoop = Layer.succeed(
  LegacyV1ThreadImporter.LegacyV1ThreadImporter,
  LegacyV1ThreadImporter.LegacyV1ThreadImporter.of({
    pendingThreadCount: Effect.succeed(0),
    reconcileShells: Effect.succeed({ importedThreadCount: 0, importedMessageCount: 0 }),
    ensureTranscript: Effect.fn("LegacyV1ThreadImporter.ensureTranscript")(function () {
      return Effect.succeed({ importedThreadCount: 0, importedMessageCount: 0 });
    }),
    importPendingTranscripts: Effect.succeed({ importedThreadCount: 0, importedMessageCount: 0 }),
  }),
);

export const layer: Layer.Layer<
  ThreadManagementService,
  never,
  | Orchestrator.OrchestratorV2
  | ProviderSessionManager.ProviderSessionManagerV2
  | ServerSettings.ServerSettingsService
  | CommandReceiptStore.CommandReceiptStoreV2
> = Layer.effect(ThreadManagementService, make).pipe(
  Layer.provide(layerCommandOutputPassThrough),
  Layer.provide(layerLegacyV1ThreadImporterNoop),
  Layer.provide(layerThreadWorktreeRestoreNoop),
  Layer.provide(ThreadCommandExecutor.layer),
);

export const layerWithLegacyImporter: Layer.Layer<
  ThreadManagementService,
  never,
  | LegacyV1ThreadImporter.LegacyV1ThreadImporter
  | ThreadWorktreeRestore
  | Orchestrator.OrchestratorV2
  | ProviderSessionManager.ProviderSessionManagerV2
  | ServerSettings.ServerSettingsService
  | CommandReceiptStore.CommandReceiptStoreV2
  | CommandOutputHub.CommandOutputHub
> = Layer.effect(ThreadManagementService, make).pipe(Layer.provide(ThreadCommandExecutor.layer));
