import {
  ScheduledTaskId,
  TrimmedNonEmptyString,
  RuntimeRequestId,
  IsoDateTime,
  ThreadId,
  RunId,
  RunAttemptId,
  NonNegativeInt,
  ProjectId,
} from "@t3tools/contracts/baseSchemas";
import { McpManualRunReceipt } from "@t3tools/contracts/mcpRequest";
import { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  OrchestrationV2ThreadForkSourcePoint,
  OrchestrationV2ContextTransfer,
  OrchestrationV2DispatchCommandResult,
  ThreadGroup,
} from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpDelegationClaimsInput,
  OrchestratorMcpDelegationClaimsResult,
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
  OrchestratorMcpModelSelection,
  clampedPositiveInt,
} from "@t3tools/contracts/orchestratorMcp";
import { PendingRequestInput, PendingRequestContent } from "@t3tools/contracts/peerTask";
import {
  RuntimeMode,
  ProviderInteractionMode,
  ProviderUserInputAnswers,
  ProviderApprovalDecision,
} from "@t3tools/contracts/providerPolicy";
import { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import {
  OrchestrationSearchThreadsInput,
  OrchestrationThreadSearchMatch,
} from "@t3tools/contracts/threadSearch";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import * as ThreadSearch from "../../../orchestration-v2/ThreadSearch.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import { ThreadTools } from "@t3tools/contracts/threadTools";
import { ThreadBare } from "@t3tools/contracts/bareLaunch";
import { KeepWarmStopReason } from "@t3tools/contracts/threadIdleMode";
import * as McpRouting from "../../McpRouting.ts";

const ThreadOrganizeTool = Tool.make("t3_thread_organize", {
  description:
    "Pin, snooze, settle, archive, or mark a thread unread. Omit `threadId` for this thread, `snoozedUntil` to never wake. This thread settles or archives at turn end; a failed turn or queued message cancels it.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      threadId: Schema.optional(ThreadId),
      action: Schema.Literals([
        "pin",
        "unpin",
        "snooze",
        "unsnooze",
        "settle",
        "unsettle",
        "archive",
        "unarchive",
        "mark_unread",
      ]),
      snoozedUntil: Schema.optional(IsoDateTime),
    }),
  ),
  success: Schema.Union([
    OrchestrationV2DispatchCommandResult,
    Schema.Struct({ settlesWhenTurnEnds: Schema.Literal(true) }),
    Schema.Struct({ archivesWhenTurnEnds: Schema.Literal(true) }),
  ]),
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ScheduledTaskService.ScheduledTaskService,
    SecureRandom.SecureRandom,
  ],
})
  .annotate(Tool.Title, "Organize a thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

const queueTarget = { threadId: Schema.optional(ThreadId), queuedRunId: RunId };
const commandTool = {
  success: OrchestrationV2DispatchCommandResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    SecureRandom.SecureRandom,
  ],
};
// Its own tool, so a machine with Labs → Thread groups off advertises nothing about groups.
const ThreadGroupTool = Tool.make("t3_thread_group", {
  ...commandTool,
  description:
    'Put a thread in a group, or take it out. Omit `threadId` for this thread. `group` needs `group` {id, name, icon?}: threads that share an id form one group across projects and machines. Reuse a group by passing its id, name and icon exactly as `t3_thread_list` shows them, or use a new UUID and a short topic name. For a new group, set `icon` {kind: "lucide", name, color}: the Lucide name that best fits the work (any name on lucide.dev, such as credit-card, flask-conical or rocket) and a color other groups do not use. Changing a group\'s name or icon updates one thread: apply it to every member. To organize loose threads, list with `allProjects` and group only threads that have no group. A thread in another group needs `ungroup` first.',
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    threadId: Schema.optional(ThreadId),
    action: Schema.Literals(["group", "ungroup"]),
    group: Schema.optional(ThreadGroup),
  }),
})
  .annotate(Tool.Title, "Group a thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWhileThreadGroupsOff);

const CaptainThreadTool = Tool.make("t3_captain_thread", {
  ...commandTool,
  description:
    "Take over a user thread or give back one you run. Use only when the user asks. `take_over`: move it under you with its history; no turn starts, and any active work keeps running and wakes you when it finishes. `give_back`: return it to the user; it keeps running and stops reporting to you.",
  parameters: Schema.Struct({
    threadId: ThreadId,
    action: Schema.Literals(["take_over", "give_back"]),
  }),
})
  .annotate(Tool.Title, "Take over a thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.captainsOnly);

const queueEntry = Schema.Struct({
  queuedRunId: RunId,
  // Older peers omit this field; absence means the hold state is unknown.
  held: Schema.optional(
    Schema.Boolean.annotate({
      description: "Whether this message is held. Absence means an older peer did not report it.",
    }),
  ),
  text: Schema.String,
  truncated: Schema.Boolean,
});
const QueueListTool = Tool.make("t3_queue_list", {
  ...commandTool,
  description:
    "List queued messages in send order, with whether each is held. Resume a held queue with `t3_queue_resume`. For full history, use `t3_thread_read`.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      threadId: Schema.optional(ThreadId),
      cursor: Schema.optional(NonNegativeInt),
      limit: Schema.optional(clampedPositiveInt(100)),
    }),
  ),
  success: Schema.Struct({
    items: Schema.Array(queueEntry),
    nextCursor: Schema.NullOr(NonNegativeInt),
    targetRunId: Schema.optional(RunId),
    restartForSkillAttemptId: Schema.optional(RunAttemptId),
  }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
const QueueReadTool = Tool.make("t3_queue_read", {
  ...commandTool,
  description: "Read up to 16,000 chars of one queued message. Omit `threadId` for this thread.",
  parameters: McpRouting.parameters(Schema.Struct(queueTarget)),
  success: queueEntry,
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
const QueueEditTool = Tool.make("t3_queue_edit", {
  ...commandTool,
  description:
    "Replace one queued message's text. Attachments stay. Fails if the run is no longer queued.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      ...queueTarget,
      text: Schema.String.check(Schema.isMaxLength(100000)),
    }),
  ),
}).annotate(Tool.Destructive, true);
const QueueCancelTool = Tool.make("t3_queue_cancel", {
  ...commandTool,
  description: "Cancel one queued run.",
  parameters: McpRouting.parameters(Schema.Struct(queueTarget)),
}).annotate(Tool.Destructive, true);
const QueueResumeTool = Tool.make("t3_queue_resume", {
  ...commandTool,
  description:
    "Explicitly resume a held queue using the existing queue.resume command. Omit threadId for this thread. Clears holds and delivers queued messages in their existing order when the thread can start another turn. The same thread mutation permissions and Stop/retirement rules apply.",
  parameters: McpRouting.parameters(Schema.Struct({ threadId: Schema.optional(ThreadId) })),
}).annotate(Tool.Destructive, true);
const QueueReorderTool = Tool.make("t3_queue_reorder", {
  ...commandTool,
  description: "Move one queued run before another, or to the end with `beforeRunId=null`.",
  parameters: McpRouting.parameters(
    Schema.Struct({ ...queueTarget, beforeRunId: Schema.NullOr(RunId) }),
  ),
}).annotate(Tool.Destructive, true);
const QueuePromoteTool = Tool.make("t3_queue_promote_to_steer", {
  ...commandTool,
  description:
    "Steer with one queued message now, into the running turn or the given active run. An agent's promotion follows `t3_thread_send` steer rules: on Claude the message stays queued. For an urgent interruption use `t3_thread_send` with `mode:'restart'`. Only if asked to stop the turn for a queued skill: pass `t3_queue_list`'s targetRunId and restartForSkillAttemptId.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      ...queueTarget,
      targetRunId: Schema.optional(RunId),
      restartForSkillAttemptId: Schema.optional(RunAttemptId),
    }),
  ),
  success: Schema.Union([
    OrchestrationV2DispatchCommandResult,
    Schema.Struct({ delivery: Schema.Literal("steered") }),
  ]),
}).annotate(Tool.Destructive, true);

const PendingRequestTool = Tool.make("t3_pending_request", {
  ...commandTool,
  description:
    "List pending questions and descendant approvals, read one by requestId, or respond with answers for a question or decision for an approval. Omit threadId for this thread. Preserve the qualified target, route and revision returned by read.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      ...PendingRequestInput.fields,
      requestId: Schema.optional(RuntimeRequestId),
      action: Schema.Literals(["list", "read", "respond"]),
      answers: Schema.optional(ProviderUserInputAnswers),
      decision: Schema.optional(ProviderApprovalDecision),
    }),
  ),
  success: Schema.Union([
    Schema.Struct({ requestIds: Schema.Array(RuntimeRequestId) }),
    PendingRequestContent,
    OrchestrationV2DispatchCommandResult,
  ]),
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);

export const pendingRequest = PendingRequestContent;
const PendingRequestListTool = Tool.make("t3_pending_request_list", {
  ...commandTool,
  description: "List pending questions and descendant approvals. Omit `threadId` for this thread.",
  parameters: McpRouting.parameters(Schema.Struct({ threadId: Schema.optional(ThreadId) })),
  success: Schema.Struct({ requestIds: Schema.Array(RuntimeRequestId) }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
export const PendingRequestReadTool = Tool.make("t3_pending_request_read", {
  ...commandTool,
  description:
    "Read a verified descendant question or approval. Nested remote work: the parent threadId plus requestTarget and requestRoute from the task observation or notice. Pass the returned revision as expectedRevision when responding.",
  parameters: McpRouting.parameters(PendingRequestInput),
  success: pendingRequest,
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
export const PendingRequestRespondTool = Tool.make("t3_pending_request_respond", {
  ...commandTool,
  description:
    "Answer one verified descendant question (`answers`) or runtime approval (`decision`). Keep the qualified target and route from the read; pass expectedRevision and one stable clientRequestId per answer. Agents cannot claim a human actor. The child keeps its permission mode. A Promachos conversation may also answer when no ancestor can (no parent, or the parent is deleted or idle 30 minutes); the answer is recorded as the Promachos's.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      ...PendingRequestInput.fields,
      answers: Schema.optional(ProviderUserInputAnswers),
      decision: Schema.optional(ProviderApprovalDecision),
    }),
  ),
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);

export const PendingRequestDismissTool = Tool.make("t3_pending_request_dismiss", {
  ...commandTool,
  description:
    "Dismiss a durable descendant question without starting another turn. Read its current revision first; live questions require an answer or Stop.",
  parameters: McpRouting.parameters(PendingRequestInput),
}).annotate(Tool.Destructive, true);

const ThreadConfigurationTool = Tool.make("t3_thread_configuration", {
  ...commandTool,
  description: "Read a thread's provider, model, and modes. Omit `threadId` for this thread.",
  parameters: McpRouting.parameters(Schema.Struct({ threadId: Schema.optional(ThreadId) })),
  success: Schema.Struct({
    bare: Schema.optional(ThreadBare),
    tools: Schema.optional(ThreadTools),
    threadId: ThreadId,
    modelSelection: ModelSelection,
    runtimeMode: RuntimeMode,
    interactionMode: ProviderInteractionMode,
    keepCacheWarm: Schema.optional(
      Schema.Struct({
        enabled: Schema.Boolean,
        stoppedReason: Schema.optional(KeepWarmStopReason),
      }),
    ),
  }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
const ThreadConfigureTool = Tool.make("t3_thread_configure", {
  ...commandTool,
  description:
    "Set a thread's provider, model, and options. Omit `threadId` for this thread. Permission modes stay. Values from `orchestrator_capabilities`. `keepCacheWarm` pings an idle Claude thread hourly so its prompt cache stays warm.",
  success: Schema.Union([ThreadConfigurationTool.successSchema, commandTool.success]),
  parameters: McpRouting.parameters(
    Schema.Struct({
      threadId: Schema.optional(ThreadId),
      modelSelection: Schema.optional(OrchestratorMcpModelSelection),
      keepCacheWarm: Schema.optional(Schema.Boolean),
    }),
  ),
  dependencies: [...commandTool.dependencies, ProviderRegistry.ProviderRegistry],
}).annotate(Tool.Destructive, true);

const transferResult = Schema.Struct({ sequence: NonNegativeInt, targetThreadId: ThreadId });
const ThreadForkTool = Tool.make("t3_thread_fork", {
  ...commandTool,
  description:
    "Fork a thread from a stable run or checkpoint. Omit `threadId` for this thread. Keeps source setup. No turn has run yet.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      threadId: Schema.optional(ThreadId),
      sourcePoint: OrchestrationV2ThreadForkSourcePoint,
      title: Schema.optional(TrimmedNonEmptyString),
    }),
  ),
  success: transferResult,
}).annotate(Tool.Destructive, true);
const ThreadMergeBackTool = Tool.make("t3_thread_merge_back", {
  ...commandTool,
  description:
    "Merge context from one thread into a related thread in the same project. Omit `sourceThreadId` for this thread.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      sourceThreadId: Schema.optional(ThreadId),
      targetThreadId: ThreadId,
      sourcePoint: OrchestrationV2ThreadForkSourcePoint,
    }),
  ),
  success: transferResult,
}).annotate(Tool.Destructive, true);
const ThreadTransfersTool = Tool.make("t3_thread_transfers", {
  ...commandTool,
  description: "Read context transfer status for a thread. Omit `threadId` for this thread.",
  parameters: McpRouting.parameters(Schema.Struct({ threadId: Schema.optional(ThreadId) })),
  success: Schema.Struct({
    transfers: Schema.Array(
      Schema.Struct({
        id: OrchestrationV2ContextTransfer.fields.id,
        sourceThreadId: OrchestrationV2ContextTransfer.fields.sourceThreadId,
        targetThreadId: OrchestrationV2ContextTransfer.fields.targetThreadId,
        status: OrchestrationV2ContextTransfer.fields.status,
      }),
    ),
  }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const ThreadSearchTool = Tool.make("t3_thread_search", {
  ...commandTool,
  description:
    "Search active non-subagent threads by title, branch, PR, project, then messages. `projectId` default: yours; all outside a thread. `limit`: 1-50. Not exhaustive.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      ...OrchestrationSearchThreadsInput.fields,
      projectId: Schema.optional(ProjectId),
    }),
  ),
  success: Schema.Struct({
    currentThreadId: Schema.optional(Schema.NullOr(ThreadId)),
    matches: Schema.Array(
      Schema.Struct({
        threadId: OrchestrationThreadSearchMatch.fields.threadId,
        projectId: OrchestrationThreadSearchMatch.fields.projectId,
        title: Schema.String,
        link: Schema.optional(Schema.String),
        source: Schema.Literals(["title", "user", "assistant"]),
        snippet: Schema.optional(OrchestrationThreadSearchMatch.fields.snippet),
        messageCreatedAt: Schema.optional(OrchestrationThreadSearchMatch.fields.messageCreatedAt),
      }),
    ),
  }),
  dependencies: [...commandTool.dependencies, ThreadSearch.ThreadSearch],
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const ScheduledTaskRunTool = Tool.make("run_scheduled_task_now", {
  ...commandTool,
  description:
    "Run one scheduled task now. Needs a full-access or default caller. Without clientRequestId each call is a new run; a negotiated request key recovers the original admission instead of dispatching again. The receipt stage covers admission or queued native acceptance, never provider completion.",
  parameters: McpRouting.parameters(Schema.Struct({ taskId: ScheduledTaskId })),
  success: Schema.Struct({
    taskId: ScheduledTaskId,
    manualReceipt: Schema.optional(McpManualRunReceipt),
    threadId: ScheduledTask.fields.threadId,
    lastRunStatus: ScheduledTask.fields.lastRunStatus,
    lastRunQueued: ScheduledTask.fields.lastRunQueued,
    lastRunError: ScheduledTask.fields.lastRunError,
    runCount: NonNegativeInt,
    nextRunAt: ScheduledTask.fields.nextRunAt,
  }),
  dependencies: [...commandTool.dependencies, ScheduledTaskService.ScheduledTaskService],
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);

const SubmitOutputTool = Tool.make("t3_submit_output", {
  ...commandTool,
  description:
    "Return this turn's result as data, when the message asked for one. `json`: JSON text matching the schema it gave. A rejection says what did not fit; fix it and call again.",
  // Stored on the run, which every client of the thread holds.
  parameters: Schema.Struct({ json: Schema.String.check(Schema.isMaxLength(200000)) }),
  success: Schema.Struct({ runId: RunId }),
})
  // It writes only the caller's own run, so a read-only or plan-mode agent can still answer.
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const ThreadDelegationClaimsTool = Tool.make("t3_thread_delegation_claims", {
  ...commandTool,
  description:
    "List the threads here that claim a parent in `parentEnvironmentId`, or release the claims in `release` so those threads stand on their own.",
  parameters: OrchestratorMcpDelegationClaimsInput,
  success: OrchestratorMcpDelegationClaimsResult,
  dependencies: [...commandTool.dependencies, RemoteDelegation.RemoteDelegation],
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.linkedCallersOnly);

export const ThreadToolkit = Toolkit.make(
  ScheduledTaskRunTool,
  ThreadSearchTool,
  ThreadForkTool,
  ThreadMergeBackTool,
  ThreadTransfersTool,
  ThreadConfigurationTool,
  ThreadConfigureTool,
  PendingRequestTool,
  PendingRequestListTool,
  PendingRequestReadTool,
  PendingRequestRespondTool,
  PendingRequestDismissTool,
  ThreadOrganizeTool,
  CaptainThreadTool,
  ThreadGroupTool,
  QueueListTool,
  QueueReadTool,
  QueueEditTool,
  QueueCancelTool,
  QueueResumeTool,
  QueueReorderTool,
  QueuePromoteTool,
  SubmitOutputTool,
  ThreadDelegationClaimsTool,
);
