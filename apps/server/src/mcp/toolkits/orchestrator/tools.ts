import * as McpRouting from "../../McpRouting.ts";
import { TrimmedNonEmptyString } from "@t3tools/contracts/baseSchemas";
import {
  OrchestrationV2StopWorkflowInput,
  OrchestrationV2ForceStopThreadResult,
} from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpCapabilitiesInput,
  OrchestratorMcpCapabilitiesResult,
  OrchestratorMcpEnvironmentLinkInput,
  OrchestratorMcpEnvironmentLinkResult,
  OrchestratorMcpEnvironmentLinksResult,
  OrchestratorMcpEnvironmentUnlinkInput,
  OrchestratorMcpEnvironmentUnlinkResult,
  OrchestratorMcpThreadHandoffInput,
  OrchestratorMcpThreadHandoffResult,
  OrchestratorMcpCreateThreadsInput,
  OrchestratorMcpCreateThreadsResult,
  OrchestratorMcpDelegateTaskInput,
  OrchestratorMcpDeleteScheduledTaskInput,
  OrchestratorMcpDeleteScheduledTaskResult,
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpRequestSecretInput,
  OrchestratorMcpRequestSecretResult,
  OrchestratorMcpFailure,
  OrchestratorMcpListScheduledTasksInput,
  OrchestratorMcpListScheduledTasksResult,
  OrchestratorMcpSaveScheduledTaskInput,
  OrchestratorMcpScheduleTaskResult,
  OrchestratorMcpTaskCancelInput,
  OrchestratorMcpTaskOrRunGroupCancelResult,
  OrchestratorMcpTaskOrRunGroupResult,
  OrchestratorMcpUpdateScheduledTaskInput,
  OrchestratorMcpTaskStatusInput,
  OrchestratorMcpThreadForceStopInput,
  OrchestratorMcpThreadInterruptInput,
  OrchestratorMcpThreadInterruptResult,
  OrchestratorMcpThreadListInput,
  OrchestratorMcpThreadListResult,
  OrchestratorMcpThreadReadInput,
  OrchestratorMcpThreadReadPage,
  OrchestratorMcpThreadSendInput,
  OrchestratorMcpThreadSendResult,
  OrchestratorMcpThreadWaitInput,
  OrchestratorMcpThreadWaitResult,
} from "@t3tools/contracts/orchestratorMcp";
import {
  OrchestratorMcpThreadConsultInput,
  OrchestratorMcpThreadConsultResult,
} from "@t3tools/contracts/orchestratorMcpConsult";
import { PRISM_DELEGATE_ROLES, PrismRunGroupRole } from "@t3tools/contracts/prism";
import {
  ThreadMetadataMcpUpdateInput,
  ThreadMetadataMcpUpdateResult,
} from "@t3tools/contracts/threadMetadataMcp";
import * as McpSchema from "effect/ai/McpSchema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as Schema from "effect/Schema";
import * as Struct from "effect/Struct";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as PeerLinkRequests from "../../../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../../../peer/PeerLinks.ts";
import * as ThreadHandoff from "../../../peer/handoff/ThreadHandoff.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as OrchestratorMcpService from "../../OrchestratorMcpService.ts";
import * as ThreadMetadataMcpService from "../../ThreadMetadataMcpService.ts";

const dependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  OrchestratorMcpService.OrchestratorMcpService,
];
const forwardingDependencies = [...dependencies, PeerForwarding.PeerForwarding];

/** Listing this environment's links. */
const linkDependencies = [...dependencies, PeerForwarding.PeerForwarding];
/** Making and forgetting links. */
const linkingDependencies = [
  ...dependencies,
  PeerLinkRequests.PeerLinkRequests,
  PeerLinks.PeerLinks,
];
const threadMetadataDependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  ThreadMetadataMcpService.ThreadMetadataMcpService,
];

const OrchestratorCapabilitiesTool = Tool.make("orchestrator_capabilities", {
  description:
    "List providers, models, options, and runtime modes for `delegate_task`, here or in a linked environment with `environmentId`. Short list. `search` finds others. Any catalog model works.",
  parameters: OrchestratorMcpCapabilitiesInput,
  success: OrchestratorMcpCapabilitiesResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: forwardingDependencies,
})
  .annotate(Tool.Title, "Get orchestration capabilities")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true);

const DelegateTaskTool = Tool.make("delegate_task", {
  description: `Start a child agent with \`task\` (no parent history). Omit \`purposeIntent\` to inherit this run's task; workers need a reference if unscoped. Set \`target.environmentId\` to run it on a linked environment, with \`target.projectId\` for its project. The target's Prism picks provider, model and effort from the role kit and usage headroom; omit \`target\` unless the user chose a provider/model (explicit models must respect writer and ui Colors). \`prismRole\` picks a kit: ${PRISM_DELEGATE_ROLES.join(", ")}. Without it, \`role\` review runs as reviewer, research as researcher, design as designer, else worker. \`lane\` sets worker difficulty; empty writer and ui lists fail instead of inheriting the parent model. A read-only role (${PrismRunGroupRole.literals.join(", ")}) whose Run is above 1 in Prism settings starts that many Colors on this task, sharing one checkout, and returns \`{ groupId, tasks }\`: a Run group. It wakes this thread once, after every member and its nested work ends, listing each member's status and result; \`task_status\` and \`task_cancel\` take the \`groupId\` or a member's \`taskId\`, and \`mode:'wait'\` waits for the whole group. An explicit target model or a bare delegation runs one Color. Use visible T3 delegation instead of native or shell agent runners. Separate checkout or PR per child: \`isolation:'worktree'\`. Keep \`taskId\` for \`task_status\` and \`task_cancel\`. If \`hasPendingQuestion\` on a remote task, use the qualified identities in \`remoteObservation.snapshot.requests\` with \`remoteChild.environmentId\` and \`threadId\`; local tasks use \`threadId=childThreadId\`.`,
  parameters: McpRouting.parameters(OrchestratorMcpDelegateTaskInput),
  success: OrchestratorMcpTaskOrRunGroupResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Delegate a child task")
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const TaskStatusTool = Tool.make("task_status", {
  description:
    "Read one delegated task you started. Do not call it on a running task before its completion wakes you. `workState`: working, waiting_for_children, result_available. A finished turn with live child work is not done. `summary`: final result. Reading it marks it delivered. A Spectrum task from `start_spectrum` has no `childRunId`; its `summary` is the Spectrum report. A Run group's `groupId` returns `{ groupId, status, tasks }` with every member. Remote tasks keep local child and transfer ids null: `remoteChild` and `remoteObservation` qualify the destination, original run, latest result, freshness and pending requests. Continue a remote job via `remoteChild.environmentId` and `remoteChild.threadId`, keeping this `taskId` for status and cancel.",
  parameters: McpRouting.parameters(OrchestratorMcpTaskStatusInput),
  success: OrchestratorMcpTaskOrRunGroupResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Get delegated task status")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const TaskCancelTool = Tool.make("task_cancel", {
  description:
    "Stop one delegated task by `taskId`. Stops its running and queued turns, its delegates, and its PR watches, including later runs in its child thread. A finished task keeps its result. On a Spectrum task it runs the Spectrum's Stop, which cancels every Color. A Run group's `groupId` stops every member and disposes the group's wake; a member's `taskId` stops that member, and the group's wake still lists it. Remote jobs return `cancel_requested` with `stopState`: pending or unconfirmed is not proof of cancellation, acknowledged means Stop was accepted, confirmed means execution settled, not_started means the launch was never sent. A missing legacy generation cannot authorize a replacement Stop target.",
  parameters: McpRouting.parameters(OrchestratorMcpTaskCancelInput),
  success: OrchestratorMcpTaskOrRunGroupCancelResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Cancel delegated task")
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const WorkflowStopTool = Tool.make("t3_workflow_stop", {
  description:
    "Stop a running Claude workflow in a thread. `subagentId`: coordinator from `t3_thread_read` 'activity'. Stops only the workflow, not the thread.",
  parameters: McpRouting.parameters(OrchestrationV2StopWorkflowInput),
  success: Schema.Struct({}),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Stop a workflow")
  .annotate(Tool.Destructive, true);

const BackgroundWaitTool = Tool.make("t3_background_wait", {
  description:
    "Keep thread Working for background shells/Monitors (not subagents, dev servers). `waiting=false` clears.",
  parameters: Schema.Struct({
    taskIds: Schema.Array(TrimmedNonEmptyString).check(
      Schema.isMinLength(1),
      Schema.isMaxLength(20),
    ),
    waiting: Schema.optional(Schema.Boolean),
    needsUserAction: Schema.optional(Schema.Boolean),
  }),
  success: Schema.Struct({
    matched: Schema.Array(Schema.String),
    unmatched: Schema.Array(Schema.String),
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Wait on background work")
  // Only marks which tasks keep the thread Working; Claude Plan mode blocks tools without this.
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  // Claude Code defers MCP tools behind ToolSearch; agents that call this without loading guess `taskId`.
  .annotate(Tool.Meta, { "anthropic/alwaysLoad": true })
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWithoutBackgroundWait);

const ScheduleTaskTool = Tool.make("schedule_task", {
  description:
    "Create scheduled work that runs with no turn active, from `prompt` and object `schedule`. Only if the user asks to schedule; to watch and report back, wait in this session. A run waits for a busy turn; `sendMode=auto` steers it. `scheduledTaskId` updates only given fields; `enabled=false` pauses. Report the returned next run time or `webhookUrl`; only creation returns `webhookUrl`, with T3 Connect and run permission, and existing URLs are in Settings. Negotiated keyed calls return only a historical receipt with `scheduledTaskId`, so read the current cadence and `nextRunAt` from `list_scheduled_tasks`. Webhook prompt: {{body.path}}, {{headers.name}}, {{query.name}}, {{body}}, {{request}} (untrusted). In this thread's project, a once run within 55 minutes, an interval of 55 minutes or less, or a webhook posts here by default; a later run starts a fresh thread, so write a self-contained prompt. Set `bindToCurrentThread=true` only if this thread stays active; `bindToCurrentThread=false` forces a fresh thread. Keep a prompt cache warm with `t3_thread_configure`, not a task.",
  parameters: McpRouting.parameters(OrchestratorMcpSaveScheduledTaskInput),
  success: OrchestratorMcpScheduleTaskResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Schedule a task")
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);

const ListScheduledTasksTool = Tool.make("list_scheduled_tasks", {
  parameters: OrchestratorMcpListScheduledTasksInput,
  description:
    "List scheduled tasks. Omit `projectId` for this thread's project. Pass a `scheduledTaskId` to `schedule_task` or `delete_scheduled_task`. In a scheduled run, don't call this to find your task; do the prompt.",
  success: OrchestratorMcpListScheduledTasksResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "List scheduled tasks")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true);

const UpdateScheduledTaskTool = Tool.make("update_scheduled_task", {
  description:
    "Update by `scheduledTaskId`. Move an unbound task with `projectId`, pause with `enabled=false`, clear filters with `filters:[]`. Keyed calls return a receipt. Read current state with `list_scheduled_tasks`.",
  parameters: McpRouting.parameters(OrchestratorMcpUpdateScheduledTaskInput),
  success: OrchestratorMcpScheduleTaskResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Update a scheduled task")
  .annotate(Tool.Destructive, true);

const DeleteScheduledTaskTool = Tool.make("delete_scheduled_task", {
  description:
    "Delete one scheduled task by `scheduledTaskId`. It stops at once. To pause instead, update it with `enabled=false`. Negotiated keyed calls confirm only the original deletion, not current absence.",
  parameters: McpRouting.parameters(OrchestratorMcpDeleteScheduledTaskInput),
  success: OrchestratorMcpDeleteScheduledTaskResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Delete a scheduled task")
  .annotate(Tool.Destructive, true);

const RequestSecretTool = Tool.make("request_secret", {
  description:
    "Ask the user to enter ANY secret (token, API key, password, login, signing secret) in a private card and wait. Use `fields` for several values on one card. You never see the value: `files` maps each field ('secret' without fields) to a private file. Read it inside commands, e.g. TOKEN=\"$(cat <path>)\" cmd or stdin, never print it, and delete the files when done; they expire after 24 hours. A single-field request also returns a one-use `secretRef` for a tool that accepts one. For a signed webhook on a linked environment, pass `environmentId`, its `projectId` and a stable `clientRequestId` with one value: the value stays there, and the returned `secretRequest` (no files or `secretRef`) goes to `schedule_task` `signature.secretRequest` in that same environment and project. Sign-in or setup page for the value: `url`. Asked how to provide a secret: call this now, do not explain instead.",
  parameters: McpRouting.parameters(OrchestratorMcpRequestSecretInput),
  success: OrchestratorMcpRequestSecretResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Request a secret from the user")
  .annotate(Tool.Destructive, false)
  // Claude Code defers MCP tools behind ToolSearch; agents that never load this one ask in chat.
  .annotate(Tool.Meta, { "anthropic/alwaysLoad": true })
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const CreateThreadsTool = Tool.make("create_threads", {
  description:
    "Create new top-level threads in this checkout. Not delegation. One thread or its own worktree: `t3_thread_launch`. Project, branch, and worktree inherit.",
  parameters: McpRouting.parameters(OrchestratorMcpCreateThreadsInput),
  success: OrchestratorMcpCreateThreadsResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Create T3 threads")
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const ThreadListTool = Tool.make("t3_thread_list", {
  description:
    "Newest first by project or `allProjects`. `clientRequestId` finds your active launch (a miss may be in flight).",
  parameters: OrchestratorMcpThreadListInput,
  success: OrchestratorMcpThreadListResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: forwardingDependencies,
})
  .annotate(Tool.Title, "List T3 threads")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true);

const ThreadReadTool = Tool.make("t3_thread_read", {
  description:
    "Read any thread by id, here or in a linked environment with `environmentId`. View `messages` (default) or `activity` (all items). Newest first; older: `beforePosition=earlierPosition`; from the start: `afterPosition=-1`, then `nextPosition`. Cut-off text: `itemId`, `textOffset=nextTextOffset`. Reading a child's final result marks it delivered. In your reply, name it as its `link` verbatim.",
  parameters: OrchestratorMcpThreadReadInput,
  success: OrchestratorMcpThreadReadPage,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: forwardingDependencies,
})
  .annotate(Tool.Title, "Read a T3 thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true);

const ThreadUpdateTool = Tool.make("t3_thread_update", {
  description:
    "Rename a thread (`action:'rename'` with `title`) or regenerate its title. Omit `threadId` for this thread. Workspace and branch cannot change here.",
  // Keeps the input's action/field check, which rebuilding the struct would drop.
  parameters: ThreadMetadataMcpUpdateInput.mapFields(
    Struct.assign({ environmentId: OrchestratorMcpEnvironmentTarget }),
    { unsafePreserveChecks: true },
  ),
  success: ThreadMetadataMcpUpdateResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: threadMetadataDependencies,
})
  .annotate(Tool.Title, "Update T3 thread metadata")
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, false);

const ThreadSendTool = Tool.make("t3_thread_send", {
  description:
    "Send a message to any thread, here or in a linked environment with `environmentId`. The target cannot run with broader modes than yours; if `readOnly`, message its parent. `mode:'auto'` starts an idle thread; into a running turn it steers natively on Codex and OpenCode, queues on Claude, and restarts on restart-only harnesses such as Grok and Cursor. `queue`: later work, after its turn. `steer`: the same rules, but needs a running turn. `restart`: an urgent course change that must interrupt running work. T3 requests the harness's native Stop, including background work in its scope, and only after it succeeds delivers your message as the next prompt, naming you as the requester and explaining that stopped calls were interrupted rather than refused; a bare thread gets your message alone. If T3 cannot stop the work, the message is not delivered and the target's run shows why. Background cancellation on ACP and Antigravity agents depends on the agent, and a tool shown interrupted may not have exited yet. Separately delegated T3 tasks keep running; cancel those explicitly. `restart` needs a running turn (for a thread only waiting on background work use `t3_thread_interrupt`), rejects messages starting with '/' unless the target is bare, and cannot undo finished effects; `delivery:'restarted'` acknowledges dispatch, not completed cancellation or delivery. A descendant agent's `auto` or `queue` send to an ordinary ancestor in the same environment is a child notice behind active work, without steering; explicit `steer` and `restart` are refused there, and Stopped ancestors stay stopped. A send to a finished child thread starts a fresh task and returns its `taskId`. To continue the same delegated job after it stopped, send here to its `childThreadId`, or for a remote task to `remoteChild.environmentId` and `remoteChild.threadId`; the finished turn wakes the parent like the first result and appears in `task_status` `latestTerminal*`. A Spectrum transcript thread returns `runId:null`, `status:'idle'` and `delivery:'transcript'`, and never starts a provider. In your reply, name it as its `link` verbatim.",
  parameters: McpRouting.parameters(OrchestratorMcpThreadSendInput),
  success: OrchestratorMcpThreadSendResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: forwardingDependencies,
})
  .annotate(Tool.Title, "Send to a T3 thread")
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);

const ThreadConsultTool = Tool.make("t3_thread_consult", {
  description:
    "Only when the user asks you to consult or align with another top-level thread: ask its agent a question without interrupting it. Opens a side chat on that thread, starting from its latest finished turn and sharing its checkout, sends `message` there and returns the side chat's `threadId` and `runId`. The thread itself sees nothing and changes nothing: to talk to it, pass it a message or have it act, use `t3_thread_send`. Give the question and all the context it needs, since that agent cannot see yours. `next` says how to wait for the answer, read it and ask more in the same side chat. Nothing wakes you after your turn ends. Each new request from the user opens a new consultation. Threads on this environment only, with modes no broader than yours. In your reply, name it as its `link` verbatim.",
  parameters: McpRouting.parameters(OrchestratorMcpThreadConsultInput),
  success: OrchestratorMcpThreadConsultResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [...dependencies, SecureRandom.SecureRandom],
})
  .annotate(Tool.Title, "Consult a T3 thread")
  .annotate(Tool.Destructive, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const ThreadWaitTool = Tool.make("t3_thread_wait", {
  description:
    "Wait for a thread's run, here or in a linked environment with `environmentId`. No `runId`: latest. Idle: at once. On timeout, with `next` end your turn; without, call again.",
  parameters: OrchestratorMcpThreadWaitInput,
  success: OrchestratorMcpThreadWaitResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: forwardingDependencies,
})
  .annotate(Tool.Title, "Wait for a T3 thread")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true);

const ThreadInterruptTool = Tool.make("t3_thread_interrupt", {
  description:
    "Interrupt a top-level thread's running turn, here or in a linked environment with `environmentId`. No `runId`: newest running turn. A Spectrum thread stops and drains its own Drafters without a `runId`. `stop:true` stops the thread, holds queued messages, ends pull request watches and stops its delegated tasks. No effect when idle. For a delegate, use `task_cancel`.",
  parameters: OrchestratorMcpThreadInterruptInput,
  success: OrchestratorMcpThreadInterruptResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: forwardingDependencies,
})
  .annotate(Tool.Title, "Interrupt a T3 thread")
  .annotate(Tool.Destructive, true);

const ThreadForceStopTool = Tool.make("t3_thread_force_stop", {
  description:
    "Force stop a thread's specified run after it ignores Stop. Can kill the thread's agent process. Use only when the user asks to force stop. For a delegate, use `task_cancel`.",
  parameters: OrchestratorMcpThreadForceStopInput,
  success: OrchestrationV2ForceStopThreadResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Force stop a T3 thread")
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromThreads);

const ThreadHandoffTool = Tool.make("t3_thread_handoff", {
  description:
    "Move THIS thread with its code and edits. Call this even if the destination is unlinked or unknown: the move card handles linking. Stop at a safe point when the user is leaving. `environmentId` suggests a machine. Call this instead of asking in chat, then end your turn. Put remaining work in `continuationPrompt`.",
  parameters: OrchestratorMcpThreadHandoffInput,
  success: OrchestratorMcpThreadHandoffResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [...dependencies, ThreadHandoff.ThreadHandoff],
})
  .annotate(Tool.Title, "Ask to move this thread to a linked environment")
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWhileLinksOff);

const EnvironmentLinksTool = Tool.make("t3_environment_links", {
  description:
    "List linked environments (the user's other machines) and whether each answers now. Pass one's `environmentId` to a tool to act there; `delegate_task` takes `target.environmentId`. Expired: link it again with `t3_environment_link`.",
  success: OrchestratorMcpEnvironmentLinksResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: linkDependencies,
})
  .annotate(Tool.Title, "List linked environments")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWhileLinksOff);

const EnvironmentLinkTool = Tool.make("t3_environment_link", {
  description:
    "Ask the user to link another machine, in a card. For a machine the user names that is not linked. Pass `hint` from their words, `environmentId` when one names it (already linked: returns `linked`), `url` only when the user gave an address. Returns `pending`; the outcome arrives as a message in this thread. Do not wait, poll, or call it again to check. Never ask for a pairing code in chat.",
  parameters: OrchestratorMcpEnvironmentLinkInput,
  success: OrchestratorMcpEnvironmentLinkResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: linkingDependencies,
})
  .annotate(Tool.Title, "Link another environment")
  .annotate(Tool.Destructive, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWhileLinksOff);

const EnvironmentUnlinkTool = Tool.make("t3_environment_unlink", {
  description:
    "Forget a linked environment. Its session on that machine ends too when the machine answers.",
  parameters: OrchestratorMcpEnvironmentUnlinkInput,
  success: OrchestratorMcpEnvironmentUnlinkResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: linkingDependencies,
})
  .annotate(Tool.Title, "Forget a linked environment")
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWhileLinksOff);

export const OrchestratorToolkit = Toolkit.make(
  OrchestratorCapabilitiesTool,
  DelegateTaskTool,
  TaskStatusTool,
  TaskCancelTool,
  WorkflowStopTool,
  BackgroundWaitTool,
  ScheduleTaskTool,
  ListScheduledTasksTool,
  UpdateScheduledTaskTool,
  DeleteScheduledTaskTool,
  RequestSecretTool,
  CreateThreadsTool,
  ThreadListTool,
  ThreadReadTool,
  ThreadUpdateTool,
  ThreadSendTool,
  ThreadConsultTool,
  ThreadWaitTool,
  ThreadInterruptTool,
  ThreadForceStopTool,
  EnvironmentLinksTool,
  EnvironmentLinkTool,
  EnvironmentUnlinkTool,
  ThreadHandoffTool,
);
