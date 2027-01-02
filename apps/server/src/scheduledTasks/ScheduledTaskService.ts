import {
  CommandId,
  MessageId,
  ScheduledTaskId,
  ThreadId,
  type ProjectId,
  type RunId,
} from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import {
  managedPolicyDeniedMessage,
  managedRuntimeModeDenial,
} from "@t3tools/contracts/managedPolicy";
import { McpManualRunReceipt, McpScheduledMutationReceipt } from "@t3tools/contracts/mcpRequest";
import {
  ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
  type OrchestrationV2Run,
  OrchestrationV2ThreadReference,
  linkOriginIsFenced,
  OrchestrationV2LinkOrigin,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as PurposeAdmission from "../orchestration-v2/ExecutionPurpose.ts";
import * as MutationReceipts from "./mutationReceipts.ts";
import * as CommandReceipts from "../orchestration-v2/CommandReceiptStore.ts";
import {
  ScheduledTask,
  ScheduledTaskError,
  ScheduledTaskWebhookDeliveryId,
  scheduledTaskEffectiveSendMode,
  scheduledTaskThreadMode,
  type ScheduledTaskDeleteInput,
  type ScheduledTaskDeleteResult,
  type ScheduledTaskGetWebhookDeliveryInput,
  type ScheduledTaskGetWebhookDeliveryResult,
  type ScheduledTaskListWebhookDeliveriesInput,
  type ScheduledTaskListWebhookDeliveriesResult,
  type ScheduledTaskRotateWebhookTokenInput,
  type ScheduledTaskWebhookDeliveryOutcome,
  type ScheduledTaskWebhookFilter,
  type ScheduledTaskListResult,
  type ScheduledTaskMutationResult,
  type ScheduledTaskRunNowInput,
  type ScheduledTaskRunNowResult,
  type ScheduledTaskSetEnabledInput,
  type ScheduledTaskThreadMode,
  type ScheduledTaskUpsertInput,
} from "@t3tools/contracts/scheduledTask";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Mac from "effect/crypto/Mac";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import { isSlashCommand } from "@t3tools/shared/composerTrigger";
import { splitsSurrogatePair } from "@t3tools/shared/assistantCitations";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Exit from "effect/Exit";
import * as FiberMap from "effect/FiberMap";
import * as Duration from "effect/Duration";
import * as Metric from "effect/Metric";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as Predicate from "effect/Predicate";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import {
  asRole,
  dispatchVia,
  ScheduledTaskDispatchPolicy,
  ScheduledTaskRole,
} from "../scheduledTaskChecks/DispatchPolicy.ts";
import { forkFireKey } from "../scheduledTaskChecks/schedules.ts";
import { migrateLegacyCalendarSchedules } from "../scheduledTaskChecks/fixedTimeMigration.ts";
import { isStoppedThread } from "../childThreads/retirement.ts";
import { deleteSpentOnceTask } from "../scheduledTaskChecks/spentOnce.ts";
import { isRefusedFireRetry } from "../scheduledTaskChecks/store.ts";
import {
  appendScheduledRunSettlement,
  ownsScheduledThread,
  scheduledRunCanSettle,
} from "../scheduledTaskChecks/runPrompt.ts";
import * as Metrics from "../observability/Metrics.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import {
  OrchestratorDispatchError,
  OrchestratorThreadMovedError,
} from "../orchestration-v2/Orchestrator.ts";
import { userFacingDispatchErrorMessage } from "../orchestration-v2/UserFacingErrors.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { backgroundWorkHoldsCompletion } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import {
  latestExecutedRun,
  latestRootProviderFailure,
  usageLimitContinuationChain,
  usageLimitRecoveryResetAt,
} from "@t3tools/shared/orchestrationV2ThreadError";
import { MAX_OVERDUE_ARM_MS } from "../orchestration-v2/usageLimitRecovery.ts";
import {
  currentFixedTimeSlot,
  isMissedFixedTimeRun,
  isSameSchedule,
  makeSlotCorrections,
  nextScheduledRunAt,
  rezonedFixedTimeSlot,
} from "./Schedule.ts";
import {
  redactHeaders,
  redactQuery,
  renderWebhookPrompt,
  type WebhookRequest,
} from "./webhookTemplate.ts";
import {
  acceptWebhookDedupe,
  acceptImmediateWebhookDedupe,
  releaseWebhookReplay,
  decodePendingTask,
  encodePendingTask,
  decodePendingRequest,
  dedupeError,
} from "./webhookDedupe.ts";
import { describeFailedWebhookFilter, findFailedWebhookFilter } from "./webhookFilter.ts";
import { constantTimeEquals, verifyWebhookSignature } from "./webhookVerification.ts";
import { withLocalTracing } from "@t3tools/shared/relayTracing";
import { routineSpan } from "@t3tools/shared/observability";
import * as RemoteSecretRequests from "../secrets/RemoteSecretRequests.ts";
import { requestDigest, type RequestIdentity } from "../mcp/McpRequestReceipts.ts";
import { BareReadGrant } from "../orchestration-v2/bareReadGrant.ts";
import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
import {
  decodeScheduledBare,
  encodeScheduledBare,
  readScheduledBare,
  type ScheduledBareLaunch,
} from "./bareState.ts";
import { SavedPurposeIntent, type ExecutionPurpose } from "@t3tools/contracts/executionPurpose";

export const WEBHOOK_ROUTE_PREFIX = "/api/hooks";

/** The task a create carrying this idempotency key writes, and rewrites when the key is replayed. */
export const scheduledTaskIdForCommand = (commandId: CommandId) =>
  ScheduledTaskId.make(`scheduled-task:${commandId}`);
const directRunFireKey = (taskId: ScheduledTaskId, startedAt: DateTime.DateTime, trigger: string) =>
  `${taskId}:${DateTime.toEpochMillis(startedAt)}:${trigger}`;
const isScheduledTaskError = Schema.is(ScheduledTaskError);
const isOrchestratorDispatchError = Schema.is(OrchestratorDispatchError);
const isOrchestratorThreadMovedError = Schema.is(OrchestratorThreadMovedError);
const PROMPT_TOO_LONG = "The filled-in prompt is too long.";
const GATE_TIMEOUT = "60 seconds";
const WEBHOOK_DELIVERY_RETENTION = 50;
const WEBHOOK_DEDUPE_DELIVERY_RETENTION = 20;
const WEBHOOK_FILTERED_DELIVERY_RETENTION = 20;
const WEBHOOK_DEDUPE_LOG_PER_MINUTE = 10;
const WEBHOOK_FILTERED_LOG_PER_MINUTE = 10;
const WEBHOOK_DELIVERY_LOG_BODY_LIMIT = 64 * 1024;
const WEBHOOK_DELIVERY_LOG_PROMPT_LIMIT = 64 * 1024;
const loggedWebhookPrompt = (prompt: string) =>
  prompt.slice(
    0,
    splitsSurrogatePair(prompt, WEBHOOK_DELIVERY_LOG_PROMPT_LIMIT)
      ? WEBHOOK_DELIVERY_LOG_PROMPT_LIMIT - 1
      : WEBHOOK_DELIVERY_LOG_PROMPT_LIMIT,
  );
const WEBHOOK_MAX_QUEUED_PER_TASK = 20;
// Enforce the relay's per-task/minute limit here too; tunnel hostnames are public.
const WEBHOOK_RATE_LIMIT_PER_MINUTE = 60;
const LEGACY_DELIVERY_OUTCOMES: ReadonlySet<string> = new Set([
  "accepted",
  "dispatch_failed",
  "rejected_signature",
  "disabled",
  "rate_limited",
  "expired",
]);

interface WebhookOrigin {
  readonly relayHookBaseUrl: string | null;
}

const ENDPOINT_KEY = /^[0-9a-f]{16}$/;

export function relayHookBaseUrl(input: {
  readonly relayUrl: string;
  readonly tunnelName: string | undefined;
}): string | null {
  const endpointKey = input.tunnelName?.split("-").at(-1);
  const relayUrl = input.relayUrl.replace(/\/+$/, "");
  if (relayUrl === "" || endpointKey === undefined || !ENDPOINT_KEY.test(endpointKey)) {
    return null;
  }
  return `${relayUrl}/v1/hooks/${endpointKey}`;
}

export class ScheduledTaskWebhookOrigin extends Context.Reference<Effect.Effect<WebhookOrigin>>(
  "t3/scheduledTasks/ScheduledTaskWebhookOrigin",
  {
    defaultValue: () => Effect.succeed({ relayHookBaseUrl: null }),
  },
) {}

class WebhookDeliverySkipped extends Schema.TaggedError<WebhookDeliverySkipped>()(
  "WebhookDeliverySkipped",
  { reason: Schema.String },
) {}

class WebhookAdmissionChanged extends Schema.TaggedError<WebhookAdmissionChanged>()(
  "WebhookAdmissionChanged",
  {},
) {}

interface RateWindow {
  readonly accepted: ReadonlyArray<{ readonly at: number }>;
  readonly rejectedLogged: boolean;
}

export interface WebhookTriggerRequest extends WebhookRequest {
  readonly hookId: string;
  readonly token: string;
  readonly body: Uint8Array;
  readonly relayDeliveryId?: string;
  readonly receivedAt?: string;
}

export type WebhookDeliveryOutcome =
  | "accepted"
  | "duplicate"
  | "coalesced"
  | "prompt_too_long"
  | "queue_full"
  | "rate_limited"
  | "disabled"
  | "rejected_signature"
  | "expired"
  | "filtered"
  | "not_found"
  | "blocked_by_policy"
  | "error";

export type WebhookTriggerResult =
  | {
      readonly _tag: "accepted";
      readonly deliveryId: ScheduledTaskWebhookDeliveryId;
      readonly outcome: "accepted" | "duplicate" | "coalesced" | "prompt_too_long" | "filtered";
    }
  | { readonly _tag: "not_found" }
  | { readonly _tag: "rejected_signature" }
  | { readonly _tag: "disabled" }
  | { readonly _tag: "blocked_by_policy" }
  | {
      readonly _tag: "rate_limited";
      readonly outcome: "rate_limited" | "queue_full";
    }
  | { readonly _tag: "expired" };

const webhookFilters = (filters: ReadonlyArray<ScheduledTaskWebhookFilter> | undefined) =>
  filters?.length ? { filters } : {};

const decodeLinkOriginJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2LinkOrigin),
);

const decodeTask = Schema.decodeUnknownEffect(ScheduledTask);
const decodeTaskId = Schema.decodeUnknownOption(ScheduledTaskId);
const decodePurposeIntentJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(SavedPurposeIntent),
);
const encodePurposeIntentJson = Schema.encodeSync(Schema.fromJsonString(SavedPurposeIntent));
const decodeScheduleJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Union([
      ScheduledTask.fields.schedule,
      Schema.Struct({
        type: Schema.Literal("destination-automation-v1"),
        certificateId: Schema.String,
        schedule: ScheduledTask.fields.schedule,
      }),
    ]),
  ),
);
const decodeWorkspaceStrategyJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(ScheduledTask.fields.workspaceStrategy),
);
const decodeCreatedFromJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2ThreadReference),
);
const decodeModelSelectionJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(ScheduledTask.fields.modelSelection),
);
const HeadersJson = Schema.fromJsonString(Schema.Record(Schema.String, Schema.String));
const MissingFieldsJson = Schema.fromJsonString(Schema.Array(Schema.String));
const decodeHeadersJson = Schema.decodeUnknownOption(HeadersJson);
const decodeMissingFieldsJson = Schema.decodeUnknownOption(MissingFieldsJson);
const encodeHeadersJson = Schema.encodeSync(HeadersJson);
const encodeMissingFieldsJson = Schema.encodeSync(MissingFieldsJson);

/**
 * Clients that predate thread modes send none, and may send a thread loaded before the first run
 * bound one. An edit keeps the stored mode; binding a thread to a new-thread task continues it.
 */
function resolveThreadMode(
  input: Pick<ScheduledTaskUpsertInput, "threadId" | "threadMode">,
  existing: Pick<ScheduledTask, "threadId" | "threadMode"> | null,
): ScheduledTaskThreadMode {
  if (input.threadMode !== undefined) return input.threadMode;
  const stored = existing === null ? "new_thread" : scheduledTaskThreadMode(existing);
  return stored === "new_thread" && input.threadId != null ? "continue" : stored;
}

export function resolveThreadBinding(
  input: ScheduledTaskUpsertInput,
  existing: ScheduledTask | null,
) {
  const threadMode = resolveThreadMode(input, existing);
  const keptThreadId =
    input.threadId ?? (input.unbindThread === true ? null : (existing?.threadId ?? null));
  const movedOffThread =
    existing !== null &&
    existing.projectId !== input.projectId &&
    keptThreadId === existing.threadId;
  return {
    threadMode,
    threadId: threadMode === "new_thread" || movedOffThread ? null : keptThreadId,
  };
}

interface ScheduledTaskRow {
  readonly task_id: string;
  readonly title: string;
  readonly prompt: string;
  readonly enabled: number;
  readonly schedule_json: string;
  readonly purpose_intent_json: string | null;
  readonly project_id: string;
  readonly thread_id: string | null;
  readonly thread_mode: string;
  readonly send_mode: string;
  readonly workspace_strategy_json: string;
  readonly model_selection_json: string;
  readonly runtime_mode: string;
  readonly interaction_mode: string;
  readonly created_by: string;
  readonly creation_source: string;
  readonly created_from_json: string | null;
  readonly bare_json: string | null;
  readonly link_origin_json: string | null;
  readonly created_at: string;
  readonly updated_at: string;
  readonly next_run_at: string | null;
  readonly last_run_at: string | null;
  readonly last_run_status: string;
  readonly last_run_error: string | null;
  readonly last_run_queued: number;
  readonly pending_outcome_message_id: MessageId | null;
  readonly run_count: number;
  readonly gate_script: string | null;
  readonly webhook_token: string | null;
  readonly webhook_secret: string | null;
}

interface WebhookDeliverySummaryRow {
  readonly delivery_id: string;
  readonly task_id: string;
  readonly received_at: string;
  readonly method: string;
  readonly headers_json: string;
  readonly body_bytes: number;
  readonly outcome: string;
  readonly signature_verified: number;
  readonly missing_fields_json: string;
  readonly pending_window: number;
  readonly error: string | null;
}

interface WebhookDeliveryRow extends WebhookDeliverySummaryRow {
  readonly query: string;
  readonly body: string;
  readonly body_truncated: number;
  readonly rendered_prompt: string | null;
}
export type ManualOptions = {
  readonly request: RequestIdentity;
  readonly recheck?: Effect.Effect<void, OrchestratorMcpFailure>;
};

export class ScheduledTaskService extends Context.Service<
  ScheduledTaskService,
  {
    readonly awaitCheckedRunPass?: (threadId: ThreadId) => Effect.Effect<boolean>;
    readonly mutationAcceptance?: (
      request: RequestIdentity,
    ) => Effect.Effect<
      Effect.Success<ReturnType<typeof MutationReceipts.acceptance>>,
      OrchestratorMcpFailure
    >;
    readonly mutationReceipt?: (
      request: RequestIdentity,
    ) => Effect.Effect<Option.Option<McpScheduledMutationReceipt>, OrchestratorMcpFailure>;
    readonly list: () => Effect.Effect<ScheduledTaskListResult, ScheduledTaskError>;
    readonly find: (id: ScheduledTaskId) => Effect.Effect<ScheduledTask | null, ScheduledTaskError>;
    /** Like `find`, but waits out a run in progress so `nextRunAt` reflects its completion. */
    readonly findSettled: (
      id: ScheduledTaskId,
    ) => Effect.Effect<ScheduledTask | null, ScheduledTaskError>;
    readonly subscribeList: () => Stream.Stream<ScheduledTaskListResult, ScheduledTaskError>;
    /** Emits after every committed scheduled_tasks change without re-listing all rows. */
    readonly streamChanges?: Stream.Stream<void>;
    readonly upsert: (
      input: ScheduledTaskUpsertInput,
      options?: { readonly bareReadGrant: BareReadGrant },
    ) => Effect.Effect<ScheduledTaskMutationResult, ScheduledTaskError>;
    readonly setEnabled: (
      input: ScheduledTaskSetEnabledInput,
    ) => Effect.Effect<ScheduledTaskMutationResult, ScheduledTaskError>;
    readonly delete: (
      input: ScheduledTaskDeleteInput,
    ) => Effect.Effect<ScheduledTaskDeleteResult, ScheduledTaskError>;
    /**
     * Deletes only tasks that still target this thread, including their webhook deliveries, and
     * ends the unfinished run of a task that opened it.
     */
    readonly deleteForThread: (threadId: ThreadId) => Effect.Effect<void, ScheduledTaskError>;
    /** Points tasks bound to these threads at the project the threads moved to. */
    readonly moveThreadTasks: (input: {
      readonly threadIds: ReadonlyArray<ThreadId>;
      readonly projectId: ProjectId;
    }) => Effect.Effect<void, ScheduledTaskError>;
    /** The dispatched thread, or null if dispatch failed; leaves the task's binding unchanged. */
    readonly runNow: {
      (
        input: ScheduledTaskRunNowInput,
      ): Effect.Effect<
        ScheduledTaskRunNowResult & { readonly threadId: ThreadId | null },
        ScheduledTaskError
      >;
      (
        input: ScheduledTaskRunNowInput,
        options: ManualOptions,
      ): Effect.Effect<
        ScheduledTaskRunNowResult & { readonly threadId: ThreadId | null },
        ScheduledTaskError | OrchestratorMcpFailure
      >;
    };
    /** Issues a new URL token for a webhook task; the old URL stops working at once. */
    readonly rotateWebhookToken: (
      input: ScheduledTaskRotateWebhookTokenInput,
    ) => Effect.Effect<ScheduledTaskMutationResult, ScheduledTaskError>;
    readonly listWebhookDeliveries: (
      input: ScheduledTaskListWebhookDeliveriesInput,
    ) => Effect.Effect<ScheduledTaskListWebhookDeliveriesResult, ScheduledTaskError>;
    readonly getWebhookDelivery: (
      input: ScheduledTaskGetWebhookDeliveryInput,
    ) => Effect.Effect<ScheduledTaskGetWebhookDeliveryResult, ScheduledTaskError>;
    /** Verifies, logs and dispatches; returns after logging while the run continues in the background. */
    readonly triggerWebhook: (
      request: WebhookTriggerRequest,
    ) => Effect.Effect<WebhookTriggerResult, ScheduledTaskError>;
  }
>()("t3/scheduledTasks/ScheduledTaskService") {}

function taskError(message: string, input?: { taskId?: ScheduledTaskId; cause?: unknown }) {
  return new ScheduledTaskError({
    message,
    ...(input?.taskId === undefined ? {} : { taskId: input.taskId }),
    ...(input?.cause === undefined ? {} : { cause: input.cause }),
  });
}

function iso(value: DateTime.DateTime): string {
  return DateTime.formatIso(DateTime.toUtc(value));
}

const RUN_OUTCOME_WAIT_MS = 24 * 60 * 60 * 1_000;
const PREPARATION_RETRY_MIN_MS = 60 * 1_000;
const PREPARATION_RETRY_MAX_MS = 60 * 60 * 1_000;
const PREPARATION_RETRY_WINDOW_MS = RUN_OUTCOME_WAIT_MS;
const HELD_OCCURRENCE_ERROR =
  "A previous occurrence is held in the thread queue. Resume or remove it to run this task again.";
const UNSUCCESSFUL_RUN_ERRORS = {
  failed: "The run failed.",
  interrupted: "The run was stopped.",
  cancelled: "The run was cancelled.",
  rolled_back: "The run was rolled back.",
} as const;
const localNow = DateTime.withCurrentZoneLocal(DateTime.nowInCurrentZone);

function nextRunAt(
  task: Pick<ScheduledTask, "enabled" | "schedule">,
  from: DateTime.DateTime,
  intervalDueAt?: string | null,
): string | null {
  if (!task.enabled) return null;
  // Decoded intervals can overflow DateTime; unrepresentable occurrences have no next run.
  try {
    // An interval keeps the cadence of the slot that was due.
    const dueAt =
      task.schedule.type === "interval" && intervalDueAt != null
        ? Option.getOrUndefined(DateTime.make(intervalDueAt))
        : undefined;
    const next = nextScheduledRunAt(task.schedule, from, dueAt);
    return next !== null && Number.isFinite(DateTime.toEpochMillis(next)) ? iso(next) : null;
  } catch {
    return null;
  }
}

/**
 * Next run after a run that started at `lastRunAt`. A one-time task counts from that
 * start, so a manual run that began before its time does not use it up. The others
 * never count from before it: a wall clock that steps back mid-run (WSL2 does) would
 * otherwise hand out the slot that just fired again.
 */
function nextRunAfterRun(
  task: Pick<ScheduledTask, "enabled" | "schedule" | "lastRunAt">,
  now: DateTime.Zoned,
  intervalDueAt?: string | null,
): string | null {
  const startedAt = task.lastRunAt === null ? Option.none() : DateTime.make(task.lastRunAt);
  if (Option.isNone(startedAt)) return nextRunAt(task, now, intervalDueAt);
  return nextRunAt(
    task,
    task.schedule.type === "once"
      ? startedAt.value
      : DateTime.max(DateTime.setZone(startedAt.value, now.zone), now),
    intervalDueAt,
  );
}

/** An enabled one-time task with a past time would never run, so saving it is an error. */
function requireFutureOnce(
  task: Pick<ScheduledTask, "enabled" | "schedule">,
  now: DateTime.DateTime,
  taskId: ScheduledTaskId,
) {
  return task.enabled && task.schedule.type === "once" && nextRunAt(task, now) === null
    ? taskError("The run time has passed. Pick a time in the future.", { taskId })
    : Effect.void;
}

function errorMessage(error: unknown): string {
  const failure = Cause.isCause(error) ? Cause.squash(error) : error;
  return failure instanceof Error ? failure.message : String(failure);
}

function dispatchErrorMessage(cause: Cause.Cause<unknown>): string {
  const failure = Cause.squash(cause);
  // Direct orchestration refusals are user-facing; nested defects can contain private data.
  if (isOrchestratorDispatchError(failure) && typeof failure.cause === "string") {
    return userFacingDispatchErrorMessage(failure.cause) ?? errorMessage(failure);
  }
  // A launch's string causes are its own short reasons, such as "Project no longer exists.";
  // its message only names the command id and step.
  // By tag, not a module-level Schema.is: ThreadLaunchService reaches this module again
  // through KeepWarmService, so its class is not defined yet when this module loads.
  if (
    Predicate.isTagged(failure, "ThreadLaunchError") &&
    "cause" in failure &&
    typeof failure.cause === "string"
  ) {
    return failure.cause;
  }
  return errorMessage(failure);
}

/** A thread that moved to another environment refuses every later run here too. */
function threadMovedAway(cause: Cause.Cause<unknown>): boolean {
  const failure = Cause.squash(cause);
  return isOrchestratorThreadMovedError(failure) && failure.state === "departed";
}

function webhookPath(taskId: string, token: string): string {
  return `${WEBHOOK_ROUTE_PREFIX}/${encodeURIComponent(taskId)}/${token}`;
}

function webhookEndpoint(
  row: Pick<ScheduledTaskRow, "task_id" | "webhook_token" | "webhook_secret">,
  origin: WebhookOrigin | null,
): ScheduledTask["webhook"] {
  if (row.webhook_token === null) return undefined;
  const base = origin?.relayHookBaseUrl ?? null;
  return {
    path: webhookPath(row.task_id, row.webhook_token),
    url: base === null ? null : `${base}/${encodeURIComponent(row.task_id)}/${row.webhook_token}`,
    hasSecret: row.webhook_secret !== null,
  };
}

// Runs per task row; list and lookup operations already own the span.
const decodeRow = Effect.fnUntraced(
  function* (row: ScheduledTaskRow, origin: WebhookOrigin | null = null) {
    const stored = yield* decodeScheduleJson(row.schedule_json);
    const schedule = stored.type === "destination-automation-v1" ? stored.schedule : stored;
    const webhook = schedule.type === "webhook" ? webhookEndpoint(row, origin) : undefined;
    const workspaceStrategy = yield* decodeWorkspaceStrategyJson(row.workspace_strategy_json);
    const modelSelection = yield* decodeModelSelectionJson(row.model_selection_json);
    return yield* decodeTask({
      ...(row.bare_json == null
        ? {}
        : {
            bare: (yield* decodeScheduledBare(row.bare_json)).request,
          }),
      // The stored id decodes through the task schema so a corrupt value fails
      // as a typed parse error, not a `ScheduledTaskId.make` defect.
      id: row.task_id,
      title: row.title,
      prompt: row.prompt,
      enabled: row.enabled === 1,
      schedule,
      ...(row.purpose_intent_json == null
        ? {}
        : { purposeIntent: yield* decodePurposeIntentJson(row.purpose_intent_json) }),
      projectId: row.project_id,
      threadId: row.thread_id,
      threadMode: row.thread_mode,
      sendMode: row.send_mode,
      workspaceStrategy,
      modelSelection,
      runtimeMode: row.runtime_mode,
      interactionMode: row.interaction_mode,
      createdBy: row.created_by,
      creationSource: row.creation_source,
      ...(row.created_from_json === null
        ? {}
        : { createdFrom: yield* decodeCreatedFromJson(row.created_from_json) }),
      ...(row.link_origin_json == null
        ? {}
        : { linkOrigin: yield* decodeLinkOriginJson(row.link_origin_json) }),
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      nextRunAt: row.next_run_at,
      lastRunAt: row.last_run_at,
      lastRunStatus: row.last_run_status,
      lastRunError: row.last_run_error,
      ...(row.last_run_queued === 1 ? { lastRunQueued: true } : {}),
      ...(row.pending_outcome_message_id === null || row.last_run_status !== "succeeded"
        ? {}
        : { lastRunInProgress: true }),
      runCount: row.run_count,
      ...(row.gate_script === null ? {} : { gateScript: row.gate_script }),
      ...(webhook === undefined ? {} : { webhook }),
    });
  },
  (effect, row, _origin?) =>
    effect.pipe(
      Effect.mapError((cause) => {
        const taskId = decodeTaskId(row.task_id);
        return taskError("Could not decode schedule task row.", {
          ...(Option.isSome(taskId) ? { taskId: taskId.value } : {}),
          cause,
        });
      }),
    ),
);

export const listDueTasks = Effect.fn("ScheduledTaskService.listDueTasks")(function* (
  now: DateTime.DateTime,
) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<ScheduledTaskRow>`
    SELECT * FROM scheduled_tasks
    WHERE enabled = 1 AND next_run_at IS NOT NULL
      AND next_run_at <= ${iso(now)} AND last_run_status <> 'running'
    ORDER BY next_run_at ASC, task_id ASC
  `.pipe(NodeSqliteClient.readOnly);
  const tasks: ScheduledTask[] = [];
  for (const row of rows) {
    const decoded = yield* Effect.result(decodeRow(row));
    if (Result.isSuccess(decoded)) {
      const task = decoded.success;
      if (task.nextRunAt === null) continue;
      const dueAt = DateTime.make(task.nextRunAt);
      if (Option.isNone(dueAt)) {
        yield* Effect.logWarning("Skipping schedule task row with invalid next_run_at", {
          taskId: row.task_id,
        });
      } else if (DateTime.isLessThanOrEqualTo(dueAt.value, now)) {
        // Expanded years such as +010000 sort before ordinary ISO dates in SQLite.
        tasks.push(task);
      }
    } else {
      yield* Effect.logWarning("Skipping undecodable schedule task row", {
        taskId: row.task_id,
        cause: decoded.failure,
      });
    }
  }
  return tasks;
});

export const layer = Layer.effect(
  ScheduledTaskService,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const random = yield* SecureRandom.SecureRandom;
    const digest = yield* Digest.Digest;
    const mac = yield* Mac.Mac;
    yield* MutationReceipts.schema.pipe(Effect.orDie);
    const nativeReceipts = yield* Effect.serviceOption(CommandReceipts.CommandReceiptStoreV2);
    // New authenticated admissions establish prospective ownership for imported
    // tasks. A separate incarnation fences even same-id, same-timestamp recreation.
    yield* sql`CREATE TABLE IF NOT EXISTS scheduled_task_request_incarnations (task_id TEXT PRIMARY KEY, incarnation TEXT NOT NULL, active_request_id TEXT)`;
    yield* sql`CREATE TRIGGER IF NOT EXISTS scheduled_task_request_created AFTER INSERT ON scheduled_tasks BEGIN INSERT OR REPLACE INTO scheduled_task_request_incarnations VALUES (new.task_id,lower(hex(randomblob(16))),NULL); END`;
    yield* sql`CREATE TRIGGER IF NOT EXISTS scheduled_task_request_deleted AFTER DELETE ON scheduled_tasks BEGIN DELETE FROM scheduled_task_request_incarnations WHERE task_id=old.task_id; END`;
    // Tasks stored before the created trigger existed get their first incarnation here.
    yield* sql`INSERT INTO scheduled_task_request_incarnations (task_id,incarnation) SELECT task_id,lower(hex(randomblob(16))) FROM scheduled_tasks WHERE task_id IS NOT NULL ON CONFLICT DO NOTHING`;
    yield* sql`CREATE TABLE IF NOT EXISTS scheduled_manual_requests (request_id TEXT PRIMARY KEY, generation TEXT NOT NULL, input_digest TEXT NOT NULL, task_id TEXT NOT NULL, incarnation TEXT NOT NULL, snapshot_json TEXT NOT NULL, started_at TEXT NOT NULL, stage TEXT NOT NULL, reference_json TEXT, result_json TEXT)`;

    const bareLaunch = yield* BareLaunch.BareLaunch;
    const threadLaunch = yield* ThreadLaunchService.ThreadLaunchService;
    const threadManagement = yield* ThreadManagementService.ThreadManagementService;
    const serviceScope = yield* Effect.scope;
    // Every outcome write names its own run, so a newer run's watch replaces the task's last one.
    // A steering task would otherwise leave one watch per occurrence on a turn that never ends.
    const outcomeWatches = yield* FiberMap.make<ScheduledTaskId>();
    const managedFolders = yield* ManagedProjectFolders.ManagedProjectFolders;
    const secretRequests = yield* SecretRequests.SecretRequests;
    const scheduler = yield* Scheduler.Scheduler;
    const readWebhookOrigin = yield* ScheduledTaskWebhookOrigin;
    const managedPolicy = yield* ManagedPolicy.ManagedPolicy;
    const processRunner = yield* Effect.serviceOption(ProcessRunner.ProcessRunner);
    // Scratch, and a plain folder holding no repository, cannot hold a worktree; a plain
    // folder that holds repositories gets a task folder, as a hand-started thread does.
    // Checked at fire time too: rows saved before this fallback, or whose folder has
    // since changed, still carry a worktree strategy.
    const resolveWorkspaceStrategy = Effect.fn("ScheduledTaskService.resolveWorkspaceStrategy")(
      function* (projectId: ProjectId, strategy: ScheduledTask["workspaceStrategy"]) {
        if (strategy.type !== "worktree") return strategy;
        if (yield* managedFolders.isScratchProject(projectId)) return { type: "root" } as const;
        if ((strategy.repositories ?? []).length > 0) return strategy;
        if (!(yield* threadLaunch.isNonGitProject(projectId))) return strategy;
        const resolved = yield* threadLaunch
          .resolveClientWorkspaceStrategy({ projectId, workspaceStrategy: strategy })
          .pipe(Effect.orElseSucceed(() => strategy));
        return resolved.type === "root" ? resolved : strategy;
      },
    );
    const webhookPolicyOrganization = ManagedPolicy.deniedBy(managedPolicy, "webhookTasks");
    // Existing webhook tasks stay stored but report why they do not run.
    const webhookPolicyBlock =
      webhookPolicyOrganization === undefined
        ? undefined
        : managedPolicyDeniedMessage(webhookPolicyOrganization, "webhook tasks");
    const withPolicy = (task: ScheduledTask): ScheduledTask =>
      webhookPolicyBlock !== undefined && task.schedule.type === "webhook"
        ? { ...task, blockedByPolicy: webhookPolicyBlock }
        : task;
    // Fork: outcome checks and command tasks (toolboxmd/chromeria#174).
    const dispatchPolicy = yield* ScheduledTaskDispatchPolicy;
    // Fork: legacy weekly and monthly rows become fixed_time before recovery decodes them.
    yield* migrateLegacyCalendarSchedules();
    // Webhook deliveries for one task dispatch in arrival order rather than
    // being dropped while an earlier delivery is still dispatching.
    const webhookPermits = yield* Ref.make<ReadonlyMap<ScheduledTaskId, Semaphore.Semaphore>>(
      new Map(),
    );
    // Include creation time so late deliveries cannot decrement a recreated task's count.
    const webhookQueued = yield* Ref.make<ReadonlyMap<string, number>>(new Map());
    const webhookRateWindows = yield* Ref.make<ReadonlyMap<ScheduledTaskId, RateWindow>>(new Map());
    const webhookRejectedRateWindows = yield* Ref.make<ReadonlyMap<ScheduledTaskId, RateWindow>>(
      new Map(),
    );
    const webhookDedupeLogWindows = yield* Ref.make<
      ReadonlyMap<ScheduledTaskId, ReadonlyArray<number>>
    >(new Map());
    const pendingInFlight = yield* Ref.make<ReadonlySet<string>>(new Set());
    const webhookFilteredLogWindows = yield* Ref.make<
      ReadonlyMap<ScheduledTaskId, ReadonlyArray<number>>
    >(new Map());
    const activeRuns = yield* Ref.make<ReadonlySet<ScheduledTaskId>>(new Set());
    // Notifications re-emit the full list; slow subscribers need only the newest dirty signal.
    const changesPubSub = yield* PubSub.sliding<void>(1);
    const dueTasks = DueHint.make();
    const pendingWebhooks = DueHint.make();
    // Every scheduled_tasks write that can change next_run_at, enabled or run state notifies.
    // Subscribers re-read the list, so a write inside a transaction notifies once it commits.
    const notifyChanged = sql.afterCommit(
      dueTasks.invalidate.pipe(
        Effect.andThen(PubSub.publish(changesPubSub, undefined)),
        Effect.asVoid,
      ),
    );

    const selectAllRows = () =>
      sql<ScheduledTaskRow>`
      SELECT
        task_id,
        title,
        prompt,
        enabled,
        schedule_json,
        purpose_intent_json,
        project_id,
        thread_id,
        thread_mode,
        send_mode,
        workspace_strategy_json,
        model_selection_json,
        runtime_mode,
        interaction_mode,
        created_by,
        creation_source,
        created_from_json,
        bare_json,
        link_origin_json,
        created_at,
        updated_at,
        next_run_at,
        last_run_at,
        last_run_status,
        last_run_error,
        last_run_queued,
        pending_outcome_message_id,
        run_count,
        gate_script,
        webhook_token,
        webhook_secret
      FROM scheduled_tasks
      -- Not updated_at: toggles, runs and edits rewrite it, and clients render
      -- this order as-is, so rows would move under the pointer.
      ORDER BY created_at DESC, task_id ASC
    `.pipe(NodeSqliteClient.readOnly);

    const listRows = Effect.fn("ScheduledTaskService.listRows")(function* () {
      const rows = yield* selectAllRows();
      const origin = yield* readWebhookOrigin;
      return yield* Effect.forEach(
        rows,
        (row) => decodeRow(row, origin).pipe(Effect.map(withPolicy)),
        { concurrency: 1 },
      );
    });

    const getRows = (id: ScheduledTaskId) =>
      sql<ScheduledTaskRow>`
      SELECT
        task_id,
        title,
        prompt,
        enabled,
        schedule_json,
        purpose_intent_json,
        project_id,
        thread_id,
        thread_mode,
        send_mode,
        workspace_strategy_json,
        model_selection_json,
        runtime_mode,
        interaction_mode,
        created_by,
        creation_source,
        created_from_json,
        bare_json,
        link_origin_json,
        created_at,
        updated_at,
        next_run_at,
        last_run_at,
        last_run_status,
        last_run_error,
        last_run_queued,
        pending_outcome_message_id,
        run_count,
        gate_script,
        webhook_token,
        webhook_secret
      FROM scheduled_tasks
      WHERE task_id = ${id}
    `.pipe(NodeSqliteClient.readOnly);

    const findTaskWithOutcome = Effect.fn("ScheduledTaskService.findTask")(function* (
      id: ScheduledTaskId,
      origin?: WebhookOrigin | null,
    ) {
      const rows = yield* getRows(id).pipe(
        Effect.mapError((cause) =>
          taskError("Could not load schedule task.", { taskId: id, cause }),
        ),
      );
      const row = rows[0];
      if (row === undefined) return null;
      return {
        task: withPolicy(
          yield* decodeRow(row, origin === undefined ? yield* readWebhookOrigin : origin),
        ),
        pendingMessageId: row.pending_outcome_message_id,
      };
    });

    const findTask = (id: ScheduledTaskId, origin?: WebhookOrigin | null) =>
      findTaskWithOutcome(id, origin).pipe(Effect.map((found) => found?.task ?? null));

    // A run's turn can finish before runTask records it, so wait for the completion write.
    const findSettled = Effect.fn("ScheduledTaskService.findSettled")(function* (
      id: ScheduledTaskId,
    ) {
      // Subscribe before reading so a write between the read and the wait still wakes it.
      const subscription = yield* PubSub.subscribe(changesPubSub);
      while (true) {
        const task = yield* findTask(id);
        if (task?.lastRunStatus !== "running") return task;
        yield* PubSub.take(subscription);
      }
    }, Effect.scoped);

    const findWebhookCredentials = (id: ScheduledTaskId) =>
      getRows(id).pipe(
        Effect.map((rows) =>
          rows[0] === undefined
            ? null
            : { token: rows[0].webhook_token, secret: rows[0].webhook_secret },
        ),
        Effect.mapError((cause) =>
          taskError("Could not load schedule task.", { taskId: id, cause }),
        ),
      );

    const newWebhookToken = random.randomBytes(32).pipe(
      Effect.map((bytes) => Buffer.from(bytes).toString("base64url")),
      Effect.mapError((cause) => taskError("Could not generate webhook token.", { cause })),
    );

    const loadTask = Effect.fn("ScheduledTaskService.loadTask")(function* (id: ScheduledTaskId) {
      const task = yield* findTask(id);
      if (task === null) {
        return yield* taskError("Schedule task not found.", { taskId: id });
      }
      return task;
    });

    // Run transitions own run-state columns; settings saves must not overwrite them.
    // Check existence in the write so edits cannot undo concurrent deletion.
    const saveTask = (
      task: ScheduledTask,
      requireExisting: boolean,
      sendMode: ScheduledTaskUpsertInput["sendMode"],
      /** The schedule this save read, when it left the schedule unchanged. */
      keptSchedule: ScheduledTask["schedule"] | null,
      /** The thread this save unbinds; any other stored thread is kept. */
      unboundThreadId: ThreadId | null,
      webhook: {
        readonly token: string | null;
        readonly secret: string | null;
        readonly secretChanged: boolean;
      },
      bareState: ScheduledBareLaunch | undefined,
    ) =>
      sql<{ task_id: string }>`
        INSERT INTO scheduled_tasks (
          task_id,
          title,
          prompt,
          enabled,
          schedule_json,
        purpose_intent_json,
          project_id,
          thread_id,
          thread_mode,
          send_mode,
          workspace_strategy_json,
          model_selection_json,
          runtime_mode,
          interaction_mode,
          created_by,
          creation_source,
          created_from_json,
          bare_json,
        link_origin_json,
          created_at,
          updated_at,
          next_run_at,
          last_run_at,
          last_run_status,
          last_run_error,
          run_count,
          gate_script,
          webhook_token,
          webhook_secret
        )
        SELECT
          ${task.id},
          ${task.title},
          ${task.prompt},
          ${task.enabled ? 1 : 0},
          ${JSON.stringify(task.schedule)},
          ${task.purposeIntent === undefined ? null : encodePurposeIntentJson(task.purposeIntent)},
          ${task.projectId},
          ${task.threadId},
          ${scheduledTaskThreadMode(task)},
          ${task.sendMode},
          ${JSON.stringify(task.workspaceStrategy)},
          ${JSON.stringify(task.modelSelection)},
          ${task.runtimeMode},
          ${task.interactionMode},
          ${task.createdBy},
          ${task.creationSource},
          ${task.createdFrom === undefined ? null : JSON.stringify(task.createdFrom)},
          ${bareState === undefined ? null : encodeScheduledBare(bareState)},
          ${task.linkOrigin === undefined ? null : JSON.stringify(task.linkOrigin)},
          ${task.createdAt},
          ${task.updatedAt},
          ${task.nextRunAt},
          ${task.lastRunAt},
          ${task.lastRunStatus},
          ${task.lastRunError},
          ${task.runCount},
          ${task.gateScript ?? null},
          ${webhook.token},
          ${webhook.secret}
        WHERE ${requireExisting ? 0 : 1} = 1
           OR EXISTS (SELECT 1 FROM scheduled_tasks WHERE task_id = ${task.id})
        ON CONFLICT (task_id)
        DO UPDATE SET
          bare_json = excluded.bare_json,
          title = excluded.title,
          prompt = excluded.prompt,
          enabled = excluded.enabled,
          schedule_json = excluded.schedule_json,
          purpose_intent_json = excluded.purpose_intent_json,
          project_id = excluded.project_id,
          -- A first run may bind the thread while this save is in flight, so a save
          -- without a thread keeps any thread but the one it unbinds.
          thread_id = CASE
            WHEN excluded.thread_mode = 'new_thread' THEN NULL
            WHEN excluded.project_id != scheduled_tasks.project_id THEN excluded.thread_id
            ELSE COALESCE(excluded.thread_id, NULLIF(scheduled_tasks.thread_id, ${unboundThreadId}))
          END,
          thread_mode = excluded.thread_mode,
          send_mode = COALESCE(${sendMode ?? null}, scheduled_tasks.send_mode),
          workspace_strategy_json = excluded.workspace_strategy_json,
          model_selection_json = excluded.model_selection_json,
          runtime_mode = excluded.runtime_mode,
          interaction_mode = excluded.interaction_mode,
          gate_script = excluded.gate_script,
          updated_at = excluded.updated_at,
          -- Keep a next_run_at that a finishing run moved during this save, unless
          -- another edit changed the schedule or enabled state meanwhile.
          next_run_at = CASE
            WHEN ${keptSchedule === null ? 0 : 1} = 1
              AND scheduled_tasks.schedule_json IN (
                excluded.schedule_json,
                ${keptSchedule === null ? null : JSON.stringify(keptSchedule)}
              )
              AND scheduled_tasks.enabled = excluded.enabled
            -- A waiting preparation retry would run the prompt as it was sent before this save.
            THEN CASE WHEN ${awaitsPreparationRetry} THEN NULL ELSE scheduled_tasks.next_run_at END
            ELSE excluded.next_run_at
          END,
          -- Only rotate changes a live token, so a save racing a rotation
          -- cannot bring the old URL back.
          webhook_token = CASE
            WHEN excluded.webhook_token IS NULL THEN NULL
            ELSE COALESCE(scheduled_tasks.webhook_token, excluded.webhook_token)
          END,
          webhook_secret = CASE
            WHEN ${webhook.secretChanged ? 1 : 0} = 1 THEN excluded.webhook_secret
            ELSE scheduled_tasks.webhook_secret
          END
        RETURNING task_id
      `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not save schedule task.", { taskId: task.id, cause }),
        ),
        Effect.flatMap((rows) =>
          rows.length > 0
            ? Effect.void
            : taskError("Schedule task not found.", { taskId: task.id }),
        ),
      );

    const deleteRow = (id: ScheduledTaskId) =>
      sql
        .withTransaction(
          sql`DELETE FROM scheduled_task_webhook_deliveries WHERE task_id = ${id}`.pipe(
            Effect.andThen(sql`DELETE FROM scheduled_tasks WHERE task_id = ${id}`),
          ),
        )
        .pipe(
          Effect.mapError((cause) =>
            taskError("Could not delete schedule task.", { taskId: id, cause }),
          ),
        );

    const markRunning = (
      task: Pick<ScheduledTask, "id" | "projectId" | "createdAt" | "updatedAt">,
      startedAtIso: string,
      admission: "upstream" | "fork",
      webhookDeliveryId?: string,
    ) =>
      sql.withTransaction(
        sql<{ task_id: string }>`
        UPDATE scheduled_tasks
        SET updated_at = ${startedAtIso},
            last_run_at = ${startedAtIso},
            last_run_webhook_delivery_id = ${webhookDeliveryId ?? null},
            last_run_status = 'running',
            last_run_error = NULL,
            last_run_queued = 0,
            pending_outcome_thread_id = NULL,
            pending_outcome_message_id = NULL
        WHERE task_id = ${task.id}
          AND project_id = ${task.projectId}
          AND created_at = ${task.createdAt}
          AND (${admission === "fork" ? 1 : 0} = 1 OR updated_at = ${task.updatedAt})
        RETURNING task_id
      `.pipe(
          Effect.mapError((cause) =>
            taskError("Could not mark schedule task as running.", { taskId: task.id, cause }),
          ),
          Effect.flatMap((rows) =>
            rows.length > 0
              ? sql`UPDATE scheduled_task_request_incarnations SET active_request_id=NULL WHERE task_id=${task.id}`.pipe(
                  Effect.as(true),
                  Effect.mapError((cause) =>
                    taskError("Could not bind schedule run.", { taskId: task.id, cause }),
                  ),
                )
              : Effect.succeed(false),
          ),
        ),
      );

    const markCompleted = (input: {
      readonly id: ScheduledTaskId;
      readonly completedAtIso: string;
      readonly nextRunAtIso: string | null;
      readonly status: "succeeded" | "failed";
      readonly error: string | null;
      /** The thread accepted the message but its turn has not taken it yet. */
      readonly queued: boolean;
      readonly startedAtIso: string;
      readonly disable: boolean;
      readonly pendingOutcome: {
        readonly threadId: ThreadId;
        readonly messageId: MessageId;
      } | null;
    }) =>
      sql`
        UPDATE scheduled_tasks
        SET updated_at = ${input.completedAtIso},
            ${input.disable ? sql`enabled = 0,` : sql``}
            next_run_at = ${input.nextRunAtIso},
            last_run_status = ${input.status},
            last_run_error = ${input.error},
            last_run_queued = ${input.queued ? 1 : 0},
            pending_outcome_thread_id = ${input.pendingOutcome?.threadId ?? null},
            pending_outcome_message_id = ${input.pendingOutcome?.messageId ?? null},
            run_count = run_count + 1
        WHERE task_id = ${input.id}
          AND last_run_status = 'running'
          AND last_run_at = ${input.startedAtIso}
        RETURNING task_id
      `.pipe(
        Effect.map((rows) => rows.length > 0),
        Effect.mapError((cause) =>
          taskError("Could not record schedule task run.", { taskId: input.id, cause }),
        ),
      );

    const directRunReceipt = (task: ScheduledTask, startedAt: DateTime.DateTime) => {
      const scheduled = `scheduled-task:${directRunFireKey(task.id, startedAt, "scheduled")}`;
      const manual = `scheduled-task:${directRunFireKey(task.id, startedAt, "manual")}`;
      const slot = forkFireKey(task, "scheduled", startedAt);
      const scheduledIds = slot === null ? [scheduled] : [scheduled, `scheduled-task:${slot}`];
      // The range covers :manual:<nonce> without treating characters in task IDs as wildcards.
      const matches = sql`(r.command_id IN ${sql.in([...scheduledIds, manual])}
        OR (r.command_id > ${manual + ":"} AND r.command_id < ${manual + ";"}))`;
      return { matches, scheduledIds };
    };
    const usedOnce = sql`json_extract(schedule_json, '$.type') = 'once'
      AND julianday(last_run_at) >= julianday(json_extract(schedule_json, '$.runAt'))`;
    // A used one-time task has a next run only while the run that holds its prompt waits to
    // prepare its workspace again. Whatever ends that wait must clear the slot with it:
    // left behind, it would send the prompt a second time as an ordinary launch.
    const awaitsPreparationRetry = sql`(next_run_at IS NOT NULL
      AND pending_outcome_message_id IS NOT NULL AND last_run_status = 'failed' AND ${usedOnce})`;

    // Recover a first binding before the running marker goes. The queued snapshot predates the
    // mode chosen at dispatch. An edit or pause since then moves updated_at and wins; a task
    // that was already paused when Run now started is still recovered.
    // A timed run or Run now keys its launch by its start instead of a delivery.
    const recoveredThread = (matches = sql`0`) => sql`
      CASE WHEN last_run_status = 'running' AND thread_id IS NULL AND thread_mode != 'new_thread'
        AND updated_at = last_run_at
      THEN (
        SELECT t.thread_id FROM orchestration_command_receipts r
        JOIN orchestration_v2_projection_threads t ON t.thread_id = r.aggregate_id
        WHERE (r.command_id = 'scheduled-task:' || scheduled_tasks.task_id
            || ':webhook:' || scheduled_tasks.last_run_webhook_delivery_id
          OR (scheduled_tasks.last_run_webhook_delivery_id IS NULL
            AND ${matches}))
          AND r.status = 'accepted' AND r.command_type = 'thread.create'
          AND t.project_id = scheduled_tasks.project_id AND t.deleted_at IS NULL
      ) ELSE thread_id END
    `;
    const recoveredWebhookThread = recoveredThread();

    // Releases whose write failed, retried on each poll. Keyed by run, not task: a later run
    // that fails before it marks the row must not replace the release the row still needs.
    const failedReleases = new Map<string, Effect.Effect<boolean>>();
    // Startup recoveries whose write failed, by task id. A new run that takes the row drops its entry.
    const startupRetries = new Map<string, Effect.Effect<boolean>>();
    const releaseKey = (taskId: ScheduledTaskId, startedAtIso: string) =>
      `${taskId}:${startedAtIso}`;

    // A failure between markRunning and markCompleted must still write a terminal record:
    // runDueTasks skips 'running' rows forever, and the dispatch may already have gone out,
    // so next_run_at must advance. Pending webhook attempts count only with their completion.
    const releaseStuckRun = Effect.fn("ScheduledTaskService.releaseStuckRun")(
      function* (
        task: ScheduledTask,
        startedAtIso: string,
        message: string,
        keepCadence: boolean,
        persistedWebhook: boolean,
      ) {
        const now = yield* localNow;
        const receipt = directRunReceipt(task, DateTime.makeUnsafe(startedAtIso));
        // As when a run completes: read the origin first, then read and write the task in
        // one transaction, so a pause, resume or edit cannot land in between.
        const origin = yield* readWebhookOrigin;
        yield* sql.withTransaction(
          Effect.gen(function* () {
            const reread = yield* Effect.result(findTask(task.id, origin));
            if (Result.isSuccess(reread) && reread.success === null) return;
            const source =
              Result.isSuccess(reread) && reread.success !== null ? reread.success : task;
            const keepIntervalSlot = keepCadence || !isSameSchedule(task.schedule, source.schedule);
            yield* sql`
              UPDATE scheduled_tasks
              SET last_run_status = 'failed',
                  last_run_error = ${message},
                  thread_id = ${recoveredThread(receipt.matches)},
                  next_run_at = ${nextRunAfterRun({ ...source, lastRunAt: startedAtIso }, now, keepIntervalSlot ? source.nextRunAt : null)},
                  updated_at = ${iso(now)},
                  run_count = run_count + ${persistedWebhook ? 0 : 1}
              WHERE task_id = ${task.id} AND last_run_status = 'running' AND last_run_at = ${startedAtIso}
            `;
          }),
        );
        yield* notifyChanged;
      },
      (effect, task, startedAtIso, _message, _keepCadence, _persistedWebhook) =>
        effect.pipe(
          Effect.catch((cause) => {
            failedReleases.set(releaseKey(task.id, startedAtIso), Effect.isSuccess(effect));
            return Effect.logWarning("Could not release stuck schedule task run", {
              taskId: task.id,
              cause,
            });
          }),
        ),
    );

    // Reads only queued runs (and, for fresh-session tasks, any runs awaiting background work)
    // plus their messages, so the cost per due interval stays bounded regardless of run history.
    const unfinishedOccurrence = Effect.fn("ScheduledTaskService.unfinishedOccurrence")(function* (
      taskId: ScheduledTaskId,
      threadId: ThreadId,
      freshSession: boolean,
    ) {
      const { runs: queuedRuns, providerThreads } = freshSession
        ? yield* threadManagement.getThreadRecords(threadId, ["runs", "providerThreads"], {
            runStatuses: ["queued"],
            providerThreadsWithPendingBackgroundTasksOnly: true,
          })
        : {
            ...(yield* threadManagement.getThreadRecords(threadId, ["runs"], {
              runStatuses: ["queued"],
            })),
            providerThreads: [],
          };
      const queued = queuedRuns.filter((run) => run.status === "queued");
      // A fresh session leaves the previous one alive, so an occurrence still waiting on its
      // background work would resume beside the next one.
      const awaitingRunIds = new Set(
        freshSession
          ? providerThreads.flatMap((providerThread) =>
              (providerThread.pendingBackgroundTasks ?? []).flatMap((task) =>
                task.runId !== undefined && backgroundWorkHoldsCompletion([task])
                  ? [task.runId]
                  : [],
              ),
            )
          : [],
      );
      const awaiting =
        awaitingRunIds.size === 0
          ? []
          : (yield* threadManagement.getThreadRecords(threadId, ["runs"], {
              runIds: [...awaitingRunIds],
            })).runs.filter((run) => awaitingRunIds.has(run.id));
      if (queued.length === 0 && awaiting.length === 0) return null;
      const candidateMessageIds = new Set([...queued, ...awaiting].map((run) => run.userMessageId));
      const { messages } = yield* threadManagement.getThreadRecords(threadId, ["messages"], {
        messageIds: [...candidateMessageIds],
      });
      const taskMessages = new Map(
        messages
          .filter((message) => message.scheduledTaskId === taskId)
          .map((message) => [message.id, message] as const),
      );
      const occurrences = queued
        .filter((run) => taskMessages.has(run.userMessageId))
        .toSorted((left, right) => left.ordinal - right.ordinal);
      const [firstQueued] = occurrences;
      const message = firstQueued && taskMessages.get(firstQueued.userMessageId);
      return occurrences.some((run) => run.queueHeld === true)
        ? { state: "held" as const }
        : firstQueued !== undefined && message !== undefined
          ? { state: "queued" as const, runId: firstQueued.id, message }
          : awaiting.some((run) => taskMessages.has(run.userMessageId))
            ? { state: "awaiting" as const }
            : null;
    });

    const bindThread = Effect.fn("ScheduledTaskService.bindThread")(
      function* (
        task: ScheduledTask,
        threadId: ThreadId,
        recheck: Effect.Effect<void, OrchestratorMcpFailure>,
      ) {
        const bareState =
          task.bare === undefined
            ? undefined
            : yield* readScheduledBare(task.id).pipe(
                Effect.provideService(SqlClient.SqlClient, sql),
              );
        const content =
          bareState === undefined
            ? undefined
            : (yield* threadManagement.getThreadRecords(threadId, [])).thread.bare;
        if (bareState !== undefined && content === undefined)
          return yield* taskError("The first scheduled thread did not retain its bare content.", {
            taskId: task.id,
          });
        const binding = sql.withTransaction(
          Effect.gen(function* () {
            const current = yield* loadTask(task.id);
            yield* recheck;
            if (scheduledTaskThreadMode(current) !== scheduledTaskThreadMode(task))
              return yield* taskError("The schedule changed before its first thread was bound.", {
                taskId: task.id,
              });
            const changed = yield* sql`
          UPDATE scheduled_tasks SET thread_id = ${threadId}
          WHERE task_id = ${task.id} AND created_at = ${task.createdAt}
            AND project_id = ${task.projectId}
            AND thread_id IS NULL AND thread_mode != 'new_thread'
          RETURNING task_id
        `;
            if (changed.length !== 1)
              return yield* taskError("The schedule changed before its first thread was bound.", {
                taskId: task.id,
              });
            if (bareState !== undefined && content !== undefined)
              yield* sql`UPDATE scheduled_tasks SET bare_json=${encodeScheduledBare({ ...bareState, binding: { threadId, content } })} WHERE task_id=${task.id}`;
          }),
        );
        // The launch was accepted, so a failed write here must not fail the run: its completion
        // recovers the binding from the launch receipt. A bare task's content has no receipt.
        yield* task.bare === undefined
          ? binding.pipe(
              Effect.catchTags({
                SqlError: (cause) =>
                  Effect.logWarning("Could not bind a scheduled task to its first thread.", {
                    taskId: task.id,
                    cause,
                  }),
              }),
            )
          : binding;
        const shell = yield* threadManagement.getThreadShell(threadId);
        if (shell === null || shell.deletedAt != null) yield* deleteForThread(threadId);
      },
      Effect.mapError((cause) =>
        isScheduledTaskError(cause)
          ? cause
          : taskError("Could not bind the scheduled task to its first thread.", { cause }),
      ),
    );
    const validateBinding = Effect.fn("ScheduledTaskService.validateBinding")(function* (
      task: Pick<ScheduledTask, "id" | "threadId" | "linkOrigin" | "bare">,
    ) {
      if (task.bare !== undefined && task.threadId !== null) {
        const target = yield* threadManagement
          .getThreadRecords(task.threadId, [])
          .pipe(
            Effect.mapError((cause) =>
              taskError("Could not read the scheduled thread.", { taskId: task.id, cause }),
            ),
          );
        const saved = yield* readScheduledBare(task.id).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.mapError((cause) =>
            taskError("Could not read bare schedule authority.", { taskId: task.id, cause }),
          ),
        );
        const retained = saved?.binding;
        if (
          target.thread.bare === undefined ||
          ((task.bare.additions?.length ?? 0) > 0 &&
            (retained?.threadId !== task.threadId ||
              requestDigest(saved?.request) !== requestDigest(task.bare) ||
              requestDigest(retained?.content) !== requestDigest(target.thread.bare)))
        )
          return yield* taskError(
            "A bound bare schedule needs a bare thread and no new additions.",
            { taskId: task.id },
          );
      }

      if (
        task.linkOrigin !== undefined &&
        linkOriginIsFenced(task.linkOrigin) &&
        task.threadId !== null
      ) {
        const target = yield* threadManagement
          .getThreadShell(task.threadId)
          .pipe(
            Effect.mapError((cause) =>
              taskError("Could not read the scheduled thread.", { taskId: task.id, cause }),
            ),
          );
        if (target?.linkOrigin?.sessionId !== task.linkOrigin.sessionId)
          return yield* taskError(
            "A linked scheduled task may run only in a thread from its own link.",
            { taskId: task.id },
          );
      }
    });

    const ownsRunThread = (task: ScheduledTask) =>
      ownsScheduledThread(task).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.mapError((cause) =>
          taskError("Could not read scheduled thread ownership.", { taskId: task.id, cause }),
        ),
      );
    const dispatchTask = Effect.fn("ScheduledTaskService.dispatchTask")(function* (
      active: ScheduledTask,
      commandId: CommandId,
      messageId: MessageId,
      prompt: string,
      decision: import("../scheduledTaskChecks/DispatchPolicy.ts").ScheduledTaskDispatchDecision,
      stableThreadId?: ThreadId,
      bareReadGrantOverride?: BareReadGrant,
    ) {
      const bareAuthority =
        active.bare === undefined
          ? undefined
          : bareReadGrantOverride !== undefined
            ? { readGrant: bareReadGrantOverride }
            : yield* readScheduledBare(active.id).pipe(
                Effect.provideService(SqlClient.SqlClient, sql),
                Effect.mapError((cause) =>
                  taskError("Could not read bare schedule authority.", {
                    taskId: active.id,
                    cause,
                  }),
                ),
              );
      const resolvedPurpose = yield* PurposeAdmission.resolvePurposeIntent({
        intent: active.purposeIntent,
      }).pipe(
        Effect.mapError((cause) =>
          taskError("Could not resolve scheduled task purpose.", { taskId: active.id, cause }),
        ),
      );
      const purposeSource: ExecutionPurpose =
        active.purposeIntent === undefined
          ? resolvedPurpose.purpose
          : {
              version: 1,
              scope: resolvedPurpose.purpose.scope,
              provenance: { type: "schedule", scheduledTaskId: active.id },
            };
      const threadMode = scheduledTaskThreadMode(active);
      const fire = asRole(decision, { prompt, modelSelection: active.modelSelection });
      const text =
        decision._tag === "upstream" &&
        (yield* ownsRunThread(active)) &&
        (yield* scheduledRunCanSettle(active.bare, active.threadId).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.mapError((cause) =>
            taskError("Could not read scheduled thread tools.", { taskId: active.id, cause }),
          ),
        ))
          ? appendScheduledRunSettlement(fire.prompt)
          : fire.prompt;
      const bindingFence =
        active.threadId === null && threadMode !== "new_thread"
          ? yield* MutationReceipts.captureResourceFence(active.id).pipe(
              Effect.provideService(SqlClient.SqlClient, sql),
            )
          : Effect.void;
      // The orchestrator queues a steer-or-start prompt that would not join the running turn as is.
      const boundMode = scheduledTaskEffectiveSendMode(active);
      const send = dispatchVia(decision, threadManagement.sendToThread);
      const sendBound = Effect.fn("ScheduledTaskService.sendBound")(
        (threadId: ThreadId, projectId: ProjectId, retries: number): ReturnType<typeof send> =>
          send({
            projectId,
            commandId,
            purposeSource,
            threadId,
            messageId,
            scheduledTaskId: active.id,
            text,
            attachments: [],
            mode: boundMode,
            ...(threadMode === "fresh_session" ? { freshContext: true } : {}),
            createdBy: active.createdBy,
            creationSource: active.creationSource,
          }).pipe(
            Effect.catchTags({
              ThreadManagementThreadNotFoundError: (error) =>
                retries === 0
                  ? Effect.fail(error)
                  : threadManagement.getThreadShell(threadId).pipe(
                      Effect.orElseSucceed(() => null),
                      Effect.flatMap((shell) =>
                        shell === null || shell.projectId === projectId
                          ? Effect.fail(error)
                          : sendBound(threadId, shell.projectId, retries - 1),
                      ),
                    ),
            }),
          ),
      );
      const workspaceStrategy =
        active.threadId === null
          ? yield* resolveWorkspaceStrategy(active.projectId, active.workspaceStrategy)
          : active.workspaceStrategy;
      const boundThreadId = active.threadId === null ? null : ThreadId.make(active.threadId);
      return boundThreadId === null
        ? yield* Effect.exit(
            dispatchVia(
              decision,
              threadLaunch.launch,
            )({
              commandId,
              purposeSource,
              ...(stableThreadId === undefined ? {} : { threadId: stableThreadId }),
              ...(active.bare === undefined
                ? {}
                : {
                    bare: active.bare,
                    ...(bareAuthority === undefined
                      ? {}
                      : { bareReadGrant: bareAuthority.readGrant }),
                  }),
              projectId: active.projectId,
              title: active.title,
              titleRenamed: true,
              modelSelection: fire.modelSelection,
              runtimeMode: active.runtimeMode,
              interactionMode: active.interactionMode,
              workspaceStrategy,
              initialMessage: {
                messageId,
                scheduledTaskId: active.id,
                text,
                attachments: [],
              },
              createdBy: active.createdBy,
              creationSource: active.creationSource,
              ...(active.linkOrigin === undefined ? {} : { linkOrigin: active.linkOrigin }),
            }).pipe(
              Effect.map((launched) => (launched ? launched.threadId : undefined)),
              Effect.tap((threadId) =>
                threadId === undefined || threadMode === "new_thread"
                  ? Effect.void
                  : bindThread(active, threadId, bindingFence),
              ),
              Effect.map((threadId) => ({ threadId, queued: false })),
            ),
          )
        : yield* Effect.exit(
            // The stored selection only seeds fresh threads. A bound run
            // follows the thread's current provider, so it passes none.
            sendBound(boundThreadId, active.projectId, 2).pipe(
              Effect.map((sent) => ({
                threadId: boundThreadId,
                // A fork decision dispatches on its own and reports no delivery.
                queued: sent !== undefined && sent.delivery === "queued",
              })),
            ),
          );
    });

    // A dispatch is recorded once accepted; the turn can still fail, so follow it (from the
    // pending_outcome columns again after a restart). A one-time task whose turn completed at
    // or after its runAt is spent, so it is removed; its thread stays. A paused task always
    // has a NULL next_run_at, so that alone proves nothing.
    const recordRunOutcome = Effect.fn("ScheduledTaskService.recordRunOutcome")(function* (
      taskId: ScheduledTaskId,
      startedAtIso: string,
      threadId: ThreadId,
      messageId: MessageId,
    ) {
      const finished = sql`
        UPDATE scheduled_tasks
        SET next_run_at = CASE WHEN ${awaitsPreparationRetry} THEN NULL ELSE next_run_at END,
            pending_outcome_thread_id = NULL, pending_outcome_message_id = NULL
        WHERE task_id = ${taskId} AND pending_outcome_message_id = ${messageId}
        RETURNING task_id
      `.pipe(Effect.flatMap((rows) => (rows.length > 0 ? notifyChanged : Effect.void)));
      const shell = yield* threadManagement.getThreadShell(threadId);
      if (shell === null) return yield* finished;
      const thread = { projectId: shell.projectId, threadId };
      const readMessageRunId = threadManagement
        .getProjectThreadRecords(thread, ["messages"], { messageIds: [messageId] })
        .pipe(
          Effect.map(({ messages }) => messages.find((message) => message.id === messageId)?.runId),
        );
      const clearHeldWarning = (fromContinuation = false) =>
        sql`
          UPDATE scheduled_tasks
          SET last_run_status = 'succeeded', last_run_error = NULL
          WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
            AND pending_outcome_message_id = ${messageId}
            AND last_run_status = 'failed'
            ${fromContinuation ? sql`` : sql`AND last_run_error = ${HELD_OCCURRENCE_ERROR}`}
          RETURNING task_id
        `.pipe(Effect.map((rows) => rows.length > 0));
      const readRunsFrom = (startRunId: RunId) =>
        threadManagement
          .getProjectThreadRecords(thread, ["runs"], { latestRunLimit: 25 })
          .pipe(
            Effect.flatMap(({ runs: recent }) =>
              recent.some((candidate) => candidate.id === startRunId)
                ? Effect.succeed(recent)
                : threadManagement
                    .getProjectThreadRecords(thread, ["runs"])
                    .pipe(Effect.map(({ runs }) => runs)),
            ),
          );
      const isUnsentCancelledRetry = (candidate: OrchestrationV2Run) =>
        candidate.status === "cancelled" &&
        candidate.startedAt === null &&
        (candidate.usageLimitContinuationOfRunId !== undefined ||
          candidate.manualContinuationOfRunId !== undefined);
      const followContinuation = (
        start: OrchestrationV2Run,
        runs: ReadonlyArray<OrchestrationV2Run>,
      ) => {
        const ordered = runs.toSorted((left, right) => left.ordinal - right.ordinal);
        let active = start;
        for (const seen = new Set<RunId>([start.id]); ;) {
          const next = ordered.find(
            (candidate) =>
              !seen.has(candidate.id) &&
              !isUnsentCancelledRetry(candidate) &&
              (candidate.restartContinuationOfRunId === active.id ||
                candidate.usageLimitContinuationOfRunId === active.id ||
                (active.status === "failed" && candidate.manualContinuationOfRunId === active.id)),
          );
          if (next === undefined) return active;
          seen.add(next.id);
          active = next;
        }
      };
      // The task reads as queued while its message waits in a queued run, whichever run that is.
      const markQueued = (queued: boolean) =>
        sql`
          UPDATE scheduled_tasks SET last_run_queued = ${queued ? 1 : 0}
          WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
            AND pending_outcome_message_id = ${messageId}
            AND last_run_queued != ${queued ? 1 : 0}
          RETURNING task_id
        `.pipe(Effect.map((rows) => rows.length > 0));
      // Each wait is bounded, so a message can wait in the queue or a turn for any length of
      // time. A newer run of the task replaces this watch, and a deleted task ends it.
      while (true) {
        const [stillThisRun] = yield* sql<{ readonly retrying: number }>`
          SELECT ${awaitsPreparationRetry} AS retrying FROM scheduled_tasks
          WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
            AND pending_outcome_message_id = ${messageId}
        `;
        if (stillThisRun === undefined) return;
        const afterSequence = yield* threadManagement.getThreadEventSequence(threadId);
        const messageRunId = yield* readMessageRunId;
        if (messageRunId == null) {
          if (yield* markQueued(false)) yield* notifyChanged;
          return yield* finished;
        }
        const runs = yield* readRunsFrom(messageRunId);
        const baseRun = runs.find((candidate) => candidate.id === messageRunId);
        if (baseRun === undefined) return yield* finished;
        const current = followContinuation(baseRun, runs);
        const runId = current.id;
        const isContinuation = runId !== messageRunId;
        // A declined steer, or one the turn ended without reading, requeues the message as its
        // own run; Send now moves it into the running turn.
        const movedToNewRun = Stream.merge(
          threadManagement.streamStoredEventsFrom({
            threadId,
            afterSequence,
            eventType: "run.created",
          }),
          threadManagement.streamStoredEventsFrom({
            threadId,
            afterSequence,
            eventType: "run.updated",
          }),
        ).pipe(
          Stream.filter(
            ({ event }) =>
              (event.type === "run.created" || event.type === "run.updated") &&
              event.payload.userMessageId === messageId &&
              event.payload.id !== messageRunId,
          ),
          Stream.runHead,
          Effect.as(null),
        );
        const queued = current.status === "queued";
        // A run that already ended is recorded below in one write, so it never reads as
        // succeeded with Queued cleared in between.
        // The thread's own Retry prepared the run again before the scheduler did.
        if (
          stillThisRun.retrying === 1 &&
          current.status !== "failed" &&
          (yield* sql`
            UPDATE scheduled_tasks
            SET next_run_at = NULL, last_run_status = 'succeeded', last_run_error = NULL
            WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
              AND pending_outcome_message_id = ${messageId} AND ${awaitsPreparationRetry}
            RETURNING task_id
          `).length > 0
        )
          yield* notifyChanged;
        if (!ThreadManagementService.isTerminalRunStatus(current.status)) {
          const changed = yield* markQueued(queued);
          if ((!queued && (yield* clearHeldWarning(isContinuation))) || changed)
            yield* notifyChanged;
        }
        const run = yield* Effect.raceFirst(
          threadManagement
            .waitForThread({
              ...thread,
              runId,
              timeoutMs: RUN_OUTCOME_WAIT_MS,
              untilStarted: queued,
            })
            .pipe(Effect.map(({ run }) => run)),
          movedToNewRun,
        );
        if (run === null || queued || !ThreadManagementService.isTerminalRunStatus(run.status)) {
          continue;
        }
        if ((yield* readMessageRunId) !== messageRunId) continue;
        if (run.id !== messageRunId && isUnsentCancelledRetry(run)) continue;
        // A message steered into another run's turn is settled only once its delivery is. A
        // late fallback moves it to its own run, which this watch then follows.
        let undelivered = false;
        if (baseRun.userMessageId !== messageId) {
          yield* threadManagement.awaitActiveSteerDelivery(threadId, {
            messageId,
            runId: messageRunId,
          });
          const beforeRead = yield* threadManagement.getThreadEventSequence(threadId);
          // The steer's item stays on the run it was sent to, even after a continuation runs.
          const { turnItems: unread } = yield* threadManagement.getProjectThreadRecords(
            thread,
            ["turnItems"],
            {
              turnItemRunIds: [...new Set([messageRunId, runId, run.id])],
              turnItemTypes: ["user_message"],
              turnItemStatuses: ["pending"],
            },
          );
          // Checked after the read: a requeue that lands during it has already moved the message.
          if ((yield* readMessageRunId) !== messageRunId) continue;
          if (unread.some((item) => item.type === "user_message" && item.messageId === messageId)) {
            const unreadSettled = threadManagement
              .streamStoredEventsFrom({
                threadId,
                afterSequence: beforeRead,
                eventType: "turn-item.updated",
              })
              .pipe(
                Stream.filter(
                  ({ event }) =>
                    event.type === "turn-item.updated" &&
                    event.payload.type === "user_message" &&
                    event.payload.messageId === messageId &&
                    event.payload.status !== "pending",
                ),
                Stream.runHead,
                Effect.as(null),
              );
            // The delivery and checkpoint have settled. Allow the terminal reaction to commit
            // a follow-up without watching an orphaned pending item forever.
            const settled = yield* Effect.raceFirst(movedToNewRun, unreadSettled).pipe(
              Effect.timeoutOption("30 seconds"),
            );
            if (Option.isSome(settled) || (yield* readMessageRunId) !== messageRunId) continue;
            undelivered = true;
          }
        }
        if (run.status === "completed" && !undelivered) {
          const cleared = yield* clearHeldWarning(isContinuation || run.id !== messageRunId);
          const unqueued = yield* markQueued(false);
          // Fork: also the fork's `at` and automation-wrapped schedules.
          const removed = yield* deleteSpentOnceTask(taskId, startedAtIso, messageId).pipe(
            Effect.provideService(SqlClient.SqlClient, sql),
          );
          if (cleared || unqueued || removed) yield* notifyChanged;
          return yield* finished;
        }
        // A cancelled queued run never delivered its message, so it fails like any other end.
        // Only the run's failed errors feed latestRootProviderFailure; a long-lived task
        // thread holds tens of thousands of items.
        const { turnItems } = yield* threadManagement.getProjectThreadRecords(
          thread,
          ["turnItems"],
          { turnItemRunId: run.id, turnItemTypes: ["error"], turnItemStatuses: ["failed"] },
        );
        const failure = latestRootProviderFailure(run, turnItems);
        const error =
          failure?.message ??
          (run.status === "completed"
            ? "The turn ended without reading this prompt."
            : UNSUCCESSFUL_RUN_ERRORS[run.status]);
        // The prompt never reached the agent and Git called its failure temporary, so a used
        // one-time task prepares this run again: after as long as it has already waited,
        // between a minute and an hour, for a day.
        const waitedMs = (yield* Clock.currentTimeMillis) - Date.parse(startedAtIso);
        const retriesPreparation =
          failure?.code === ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE &&
          failure.retryable === true;
        const retryAt =
          retriesPreparation && waitedMs < PREPARATION_RETRY_WINDOW_MS
            ? iso(
                DateTime.makeUnsafe(
                  Date.parse(startedAtIso) +
                    waitedMs +
                    Math.min(
                      Math.max(waitedMs, PREPARATION_RETRY_MIN_MS),
                      PREPARATION_RETRY_MAX_MS,
                    ),
                ),
              )
            : null;
        // Clears Queued in the same write, so no read sees the run as succeeded meanwhile.
        const updated = yield* sql<{ readonly retrying: number }>`
          UPDATE scheduled_tasks
          SET last_run_status = 'failed', last_run_error = ${error}, last_run_queued = 0
              ${
                retryAt === null
                  ? sql``
                  : sql`, next_run_at = CASE
                      WHEN enabled = 1 AND next_run_at IS NULL AND ${usedOnce}
                      THEN ${retryAt} ELSE next_run_at END`
              }
          WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
            AND pending_outcome_message_id = ${messageId}
            AND (last_run_status = 'succeeded'
              OR (last_run_status = 'failed' AND last_run_error = ${HELD_OCCURRENCE_ERROR})
              ${isContinuation || run.id !== messageRunId ? sql`OR (last_run_status = 'failed' AND last_run_error IS NOT ${error})` : sql``})
          RETURNING ${awaitsPreparationRetry} AS retrying
        `;
        if (updated.length > 0 || (yield* markQueued(false))) yield* notifyChanged;
        // Usage-limit recovery continues the thread in a new run; keep following until it settles.
        if (run.status === "failed" && !undelivered && failure?.class === "usage_limit") {
          const waitFromSequence = yield* threadManagement.getThreadEventSequence(threadId);
          const latestShell = yield* threadManagement.getThreadShell(threadId);
          if (latestShell === null || latestShell.deletedAt !== null) return yield* finished;
          const afterRuns = yield* readRunsFrom(messageRunId);
          const mergedRuns = afterRuns.some((c) => c.id === run.id)
            ? afterRuns
            : [...afterRuns, run];
          if (followContinuation(run, mergedRuns).id !== run.id) continue;
          if (latestExecutedRun(mergedRuns)?.id !== run.id) return yield* finished;
          const chain = usageLimitContinuationChain(run, mergedRuns);
          const chainItems =
            chain.length <= 1
              ? turnItems
              : (yield* threadManagement.getProjectThreadRecords(thread, ["turnItems"], {
                  turnItemRunIds: chain.map((c) => c.id),
                  turnItemTypes: ["error"],
                  turnItemStatuses: ["failed"],
                })).turnItems;
          const resetAt = usageLimitRecoveryResetAt(run, chain, chainItems);
          const armed =
            latestShell.limitRecovery?.runId === run.id &&
            latestShell.limitRecovery.autoResume === true;
          const graceAnchorMs =
            resetAt !== null
              ? Date.parse(resetAt)
              : DateTime.toEpochMillis(run.completedAt ?? run.requestedAt);
          const remainingGraceMs =
            graceAnchorMs + MAX_OVERDUE_ARM_MS - (yield* Clock.currentTimeMillis);
          if (armed || remainingGraceMs >= 0) {
            yield* threadManagement
              .streamStoredEventsFrom({ threadId, afterSequence: waitFromSequence })
              .pipe(
                Stream.filter(
                  ({ event }) =>
                    event.type === "thread.deleted" ||
                    (event.type === "run.created" && event.payload.id !== run.id) ||
                    (event.type === "run.updated" &&
                      event.payload.id !== run.id &&
                      event.payload.status !== "queued"),
                ),
                Stream.runHead,
                Effect.timeoutOption(
                  armed ? RUN_OUTCOME_WAIT_MS : Math.min(RUN_OUTCOME_WAIT_MS, remainingGraceMs + 1),
                ),
              );
            continue;
          }
        }
        // The scheduler or the thread's Retry prepares this run again; follow it from there.
        // A later run means the thread was taken up by hand, which ends the retry.
        if (
          retriesPreparation &&
          (updated[0] ?? stillThisRun).retrying === 1 &&
          latestExecutedRun(runs)?.id === run.id
        ) {
          // Fork: a Stop ends the retry too, also one that landed before this wait began.
          const { thread: waiting } = yield* threadManagement.getThreadRecords(threadId, []);
          if (isStoppedThread(waiting)) return yield* finished;
          const woke = yield* threadManagement
            .streamStoredEventsFrom({ threadId, afterSequence })
            .pipe(
              Stream.filter(
                ({ event }) =>
                  (event.type === "thread.metadata-updated" && isStoppedThread(event.payload)) ||
                  event.type === "thread.deleted" ||
                  event.type === "run.created" ||
                  (event.type === "run.updated" &&
                    event.payload.id === run.id &&
                    event.payload.status !== "failed"),
              ),
              Stream.runHead,
              Effect.timeoutOption(RUN_OUTCOME_WAIT_MS),
              Effect.map(Option.flatten),
            );
          if (Option.isSome(woke) && woke.value.event.type === "thread.metadata-updated")
            return yield* finished;
          continue;
        }
        return yield* finished;
      }
    });

    const watchRunOutcome = (
      taskId: ScheduledTaskId,
      startedAtIso: string,
      threadId: ThreadId,
      messageId: MessageId,
    ) =>
      recordRunOutcome(taskId, startedAtIso, threadId, messageId).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Could not record scheduled run outcome", { taskId, cause }),
        ),
        FiberMap.run(outcomeWatches, taskId),
        Effect.asVoid,
      );

    // Passed: exit 0. Skipped: any other exit. A string: the command could not finish.
    const checkGate = Effect.fn("ScheduledTaskService.checkGate")(function* (
      task: ScheduledTask,
      script: string,
    ) {
      if (Option.isNone(processRunner)) return "Gate scripts cannot run on this server.";
      // A bound run works in its thread's folder, whatever strategy the task saved.
      const thread =
        task.threadId === null
          ? null
          : yield* threadManagement
              .getThreadShell(ThreadId.make(task.threadId))
              .pipe(Effect.orElseSucceed(() => null));
      if (task.threadId !== null && thread === null) {
        return "Could not find the thread for the gate script.";
      }
      const [project] = yield* sql<{ readonly workspace_root: string }>`
        SELECT workspace_root FROM projection_projects
        WHERE project_id = ${thread?.projectId ?? task.projectId} AND deleted_at IS NULL
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(() => []),
      );
      const root = project?.workspace_root;
      const worktreePath =
        thread !== null
          ? thread.worktreePath
          : task.workspaceStrategy.type === "existing_worktree"
            ? task.workspaceStrategy.worktreePath
            : null;
      const cwd = worktreePath ?? root;
      if (cwd === undefined) return "Could not find the project folder for the gate script.";
      const shell = (yield* HostProcess.isWindows) ? "cmd.exe" : "/bin/sh";
      const runIn = (folder: string) =>
        processRunner.value.run({
          command: shell,
          args: [script],
          shell: true,
          cwd: folder,
          timeout: GATE_TIMEOUT,
          timeoutBehavior: "timedOutResult",
          maxOutputBytes: 4096,
          outputMode: "truncate",
        });
      const result = yield* runIn(cwd).pipe(
        // Storage cleanup removes a thread's worktree but keeps its path; only the run recreates it.
        Effect.catchTags({
          ProcessSpawnError: (error) =>
            thread !== null && root !== undefined && root !== cwd
              ? runIn(root)
              : Effect.fail(error),
        }),
        Effect.result,
      );
      if (Result.isFailure(result)) return `Gate script could not run: ${result.failure.message}`;
      if (result.success.timedOut) return `Gate script timed out after ${GATE_TIMEOUT}.`;
      return result.success.code === 0 ? "passed" : "skipped";
    });

    // A launch commits thread creation before dispatching its first message.
    const webhookReceipt = (commandId: string) => sql<{ aggregate_id: ThreadId }>`
      SELECT r.aggregate_id FROM orchestration_command_receipts r
      WHERE r.command_id = ${commandId} AND r.status = 'accepted'
        AND (r.command_type != 'thread.create' OR EXISTS (
          SELECT 1 FROM orchestration_command_receipts initial
          WHERE initial.command_id = ${`${commandId}:initial-message`}
            AND initial.aggregate_id = r.aggregate_id AND initial.status = 'accepted'
        ))
    `;

    const runTask = Effect.fn("ScheduledTaskService.runTask")(function* (
      task: ScheduledTask,
      trigger: "scheduled" | "manual" | "webhook",
      webhook?: {
        readonly deliveryId: string;
        readonly prompt: string;
        readonly dispatched: Ref.Ref<boolean>;
      },
      slot?: DateTime.DateTime,
    ) {
      // Read before reserving: nothing between the reservation and its release may fail.
      const startedAt = yield* localNow;
      const startedAtIso = iso(startedAt);
      let persistedWebhook = false;
      // The clock can step back, so a Run Now keyed by time alone could replay an earlier run.
      // Drawn before any policy admits the run, so a failure here admits nothing.
      const runNowKey =
        trigger === "manual"
          ? `:${yield* random
              .uuidV4()
              .pipe(
                Effect.mapError((cause) =>
                  taskError("Could not start schedule task run.", { taskId: task.id, cause }),
                ),
              )}`
          : "";
      // Only a run that marked the task running may release it; another holder's row is not ours.
      let markedRunning = false;
      let dispatchedTask = task;
      const run = Effect.gen(function* () {
        // Re-read stale poll snapshots so deleted, paused or postponed tasks cannot fire.
        const found = yield* findTaskWithOutcome(task.id);
        if (found === null) {
          if (webhook !== undefined) {
            return yield* new WebhookDeliverySkipped({
              reason: "The task was deleted before this delivery ran.",
            });
          }
          if (trigger !== "scheduled") {
            return yield* taskError("Schedule task not found.", { taskId: task.id });
          }
          return { task, threadId: null, dispatchFailed: false };
        }
        const { task: active, pendingMessageId } = found;
        if (
          webhook !== undefined &&
          (yield* sql`SELECT 1 FROM scheduled_task_webhook_pending WHERE delivery_id = ${webhook.deliveryId} AND state = 'completed'`.pipe(
            NodeSqliteClient.readOnly,
          )).length > 0
        )
          return {
            task: { ...active, lastRunStatus: "succeeded" as const },
            threadId: null,
            dispatchFailed: false,
          };
        const parsedNextRunAt =
          active.nextRunAt === null ? Option.none() : DateTime.make(active.nextRunAt);
        if (
          trigger === "scheduled" &&
          (!active.enabled ||
            Option.isNone(parsedNextRunAt) ||
            DateTime.toEpochMillis(parsedNextRunAt.value) > DateTime.toEpochMillis(startedAt) ||
            // The clock can step back after the poll picked a later slot for a missed one.
            (slot !== undefined &&
              DateTime.toEpochMillis(slot) > DateTime.toEpochMillis(startedAt)))
        ) {
          return { task: active, threadId: null, dispatchFailed: false };
        }
        // A used one-time task is due again only to prepare its failed run's workspace once
        // more, never to launch or send: the run already holds the prompt. Decided from the
        // row as read, so losing the claim below (the thread's own Retry won) launches nothing.
        // A Run now that failed before the task's time left its occurrence unused.
        if (
          trigger === "scheduled" &&
          pendingMessageId !== null &&
          active.schedule.type === "once" &&
          "runAt" in active.schedule &&
          active.lastRunStatus === "failed" &&
          active.lastRunAt !== null &&
          Date.parse(active.lastRunAt) >= Date.parse(active.schedule.runAt)
        ) {
          const [retry] = yield* sql<{
            readonly threadId: ThreadId;
            readonly startedAtIso: string;
          }>`
            UPDATE scheduled_tasks
            SET next_run_at = NULL, last_run_status = 'succeeded', last_run_error = NULL
            WHERE task_id = ${active.id} AND pending_outcome_message_id = ${pendingMessageId}
              AND ${awaitsPreparationRetry}
            RETURNING pending_outcome_thread_id AS "threadId", last_run_at AS "startedAtIso"
          `.pipe(
            Effect.mapError((cause) =>
              taskError("Could not start schedule task retry.", { taskId: active.id, cause }),
            ),
          );
          if (retry === undefined) return { task: active, threadId: null, dispatchFailed: false };
          const retried = yield* threadManagement
            .getThreadRecords(retry.threadId, ["messages"], { messageIds: [pendingMessageId] })
            .pipe(
              Effect.flatMap(({ messages }) => {
                const runId = messages.find((message) => message.id === pendingMessageId)?.runId;
                return runId == null
                  ? Effect.succeed(false)
                  : threadLaunch
                      .retryPreparation({
                        commandId: CommandId.make(
                          `scheduled-task-retry:${active.id}:${startedAtIso}`,
                        ),
                        threadId: retry.threadId,
                        runId,
                        automatic: true,
                      })
                      .pipe(Effect.as(true));
              }),
              Effect.catchCause((cause) =>
                Effect.logWarning("Could not retry scheduled task workspace preparation", {
                  taskId: active.id,
                  cause,
                }).pipe(Effect.as(false)),
              ),
            );
          // A refused retry leaves the failure as it was recorded, with nothing left to
          // wait for; a started one is followed like the first attempt.
          if (retried) {
            yield* watchRunOutcome(active.id, retry.startedAtIso, retry.threadId, pendingMessageId);
          } else {
            yield* sql`
                UPDATE scheduled_tasks
                SET last_run_status = 'failed', last_run_error = ${active.lastRunError},
                    pending_outcome_thread_id = NULL, pending_outcome_message_id = NULL
                WHERE task_id = ${active.id} AND last_run_at = ${retry.startedAtIso}
                  -- Fork: a Stop beside the claim can end the watch, and its message, first.
                  AND (pending_outcome_message_id = ${pendingMessageId}
                    OR pending_outcome_message_id IS NULL)
                  AND last_run_status = 'succeeded' AND next_run_at IS NULL
              `.pipe(
              Effect.mapError((cause) =>
                taskError("Could not record schedule task retry.", { taskId: active.id, cause }),
              ),
            );
          }
          yield* notifyChanged;
          return { task: active, threadId: null, dispatchFailed: false };
        }
        // A thread that stays busy would otherwise collect one copy of the
        // prompt per interval. A failed read falls through to the normal send.
        const checksQueuedRun =
          trigger === "scheduled" && active.schedule.type !== "once" && active.threadId !== null;
        if (checksQueuedRun && active.threadId !== null) {
          const threadId = ThreadId.make(active.threadId);
          // A promoted message has left the queue. Check delivery first so a declined steer
          // that moves back to the queue is covered by the lookup below.
          if (
            pendingMessageId !== null &&
            scheduledTaskEffectiveSendMode(active) === "auto" &&
            (yield* threadManagement.hasUnreadSteer(threadId, pendingMessageId).pipe(
              Effect.mapError((cause) =>
                taskError("Could not check scheduled steer delivery.", {
                  taskId: active.id,
                  cause,
                }),
              ),
            ))
          ) {
            yield* rescheduleMissedRun(active, startedAt, "previous steer still unread");
            return { task: active, threadId: null, dispatchFailed: false };
          }
          const occurrence = yield* unfinishedOccurrence(
            active.id,
            threadId,
            scheduledTaskThreadMode(active) === "fresh_session",
          ).pipe(Effect.orElseSucceed(() => null));
          if (occurrence !== null) {
            const promotes =
              occurrence.state === "queued" &&
              scheduledTaskThreadMode(active) === "continue" &&
              active.sendMode === "auto" &&
              !isSlashCommand(occurrence.message);
            // A pause or edit during the lookup wins over promoting the waiting copy.
            if (promotes && (yield* findTask(active.id))?.updatedAt !== active.updatedAt) {
              return { task: active, threadId: null, dispatchFailed: false };
            }
            // A steering task sends the waiting copy now instead of adding a second one.
            const steered =
              promotes &&
              (yield* threadManagement
                .steerQueuedRun({
                  threadId,
                  commandId: CommandId.make(
                    `scheduled-task-steer-queued:${occurrence.runId}:${startedAtIso}`,
                  ),
                  queuedRunId: occurrence.runId,
                })
                .pipe(
                  Effect.catch((error) =>
                    Effect.logWarning("Could not steer queued scheduled task", {
                      taskId: active.id,
                      queuedRunId: occurrence.runId,
                      reason: error._tag,
                    }).pipe(Effect.as(false)),
                  ),
                ));
            yield* rescheduleMissedRun(
              active,
              startedAt,
              steered
                ? "previous occurrence steered into the running turn"
                : occurrence.state === "awaiting"
                  ? "previous occurrence still awaiting background work"
                  : "previous occurrence still queued",
              occurrence.state === "held" ? HELD_OCCURRENCE_ERROR : undefined,
            );
            return { task: active, threadId: null, dispatchFailed: false };
          }
        }
        // Run now and webhook deliveries are explicit requests, so only timed runs check first.
        if (trigger === "scheduled" && active.gateScript !== undefined) {
          const gate = yield* checkGate(active, active.gateScript);
          if (gate !== "passed") {
            yield* rescheduleMissedRun(
              active,
              // A clock step back during the gate must not offer the skipped slot again.
              DateTime.max(startedAt, yield* localNow),
              "gate script did not pass",
              gate === "skipped" ? undefined : gate,
            );
            return { task: active, threadId: null, dispatchFailed: false };
          }
        }
        // A pause or edit while the checks above awaited wins; the next poll reads the saved task.
        if (
          (checksQueuedRun || (trigger === "scheduled" && active.gateScript !== undefined)) &&
          (yield* findTask(active.id))?.updatedAt !== active.updatedAt
        ) {
          return { task: active, threadId: null, dispatchFailed: false };
        }
        // Reject queued deliveries after pause, same-id recreation or trigger changes.
        if (webhook !== undefined) {
          const reason =
            active.createdAt !== task.createdAt
              ? "The task was replaced before this delivery ran."
              : active.schedule.type !== "webhook"
                ? "The task's trigger changed before this delivery ran."
                : webhookPolicyBlock !== undefined
                  ? webhookPolicyBlock
                  : !active.enabled
                    ? "The task was paused before this delivery ran."
                    : null;
          if (reason !== null) return yield* new WebhookDeliverySkipped({ reason });
        }
        const binding = yield* Effect.result(validateBinding(active));
        if (binding._tag === "Failure") {
          if (webhook !== undefined) {
            const current = yield* findTask(active.id);
            if (
              current?.createdAt !== active.createdAt ||
              current.updatedAt !== active.updatedAt ||
              current.projectId !== active.projectId
            )
              return yield* new WebhookAdmissionChanged();
          }
          return yield* binding.failure;
        }
        // Outcome writes are fenced by the start time, so two runs must not share one.
        if (
          trigger === "manual" &&
          active.lastRunAt != null &&
          Date.parse(active.lastRunAt) === DateTime.toEpochMillis(startedAt)
        )
          return yield* taskError("This task already started a run at this instant; try again.", {
            taskId: task.id,
          });
        // Fork: decided before the task is marked running; a skip consumed the slot.
        const decision = yield* dispatchPolicy
          .decide({
            task: active,
            trigger,
            startedAt,
            ...(webhook === undefined ? {} : { webhookDeliveryId: webhook.deliveryId }),
          })
          .pipe(Effect.mapError((error) => taskError(error.message, { taskId: active.id })));
        if (decision._tag === "skip") return { task: active, threadId: null };

        // A fork decision has already recorded its work. Only ordinary work still needs
        // the row-version check here, before anything commits to dispatching it.
        dispatchedTask = active;
        const mark = markRunning(active, startedAtIso, decision._tag, webhook?.deliveryId);
        const admitted = yield* (
          webhook === undefined
            ? mark
            : sql
                .withTransaction(
                  mark.pipe(
                    Effect.tap((started) =>
                      started
                        ? sql`UPDATE scheduled_task_webhook_pending SET state = 'running' WHERE delivery_id = ${webhook.deliveryId} RETURNING delivery_id`.pipe(
                            Effect.tap((pending) =>
                              Effect.sync(() => {
                                persistedWebhook = pending.length > 0;
                              }),
                            ),
                            Effect.asVoid,
                          )
                        : Effect.void,
                    ),
                  ),
                )
                .pipe(
                  Effect.mapError((cause) =>
                    taskError("Could not start webhook run.", { taskId: task.id, cause }),
                  ),
                )
        ).pipe(
          Effect.tap((started) =>
            Effect.sync(() => {
              markedRunning = started;
            }),
          ),
          Effect.uninterruptible,
        );
        if (!admitted)
          return yield* webhook === undefined
            ? taskError("The schedule changed before the run could start.", { taskId: task.id })
            : new WebhookAdmissionChanged();

        // A clock step can give two runs the same timestamp. The new run now owns the row.
        failedReleases.delete(releaseKey(active.id, startedAtIso));
        startupRetries.delete(active.id);
        yield* notifyChanged;

        const fireKey =
          webhook === undefined
            ? (forkFireKey(active, trigger, startedAt) ??
              `${directRunFireKey(active.id, startedAt, trigger)}${runNowKey}`)
            : `${active.id}:webhook:${webhook.deliveryId}`;
        const commandId = CommandId.make(`scheduled-task:${fireKey}`);
        const messageId = MessageId.make(`scheduled-task-message:${fireKey}`);
        const prompt = webhook?.prompt ?? active.prompt;

        // Effect.exit (not Effect.result) so defects and interruptions in the
        // dispatch are also captured and recorded as a failed run instead of
        // aborting before markCompleted.
        const dispatch = yield* dispatchTask(active, commandId, messageId, prompt, decision);

        // A lost reply can hide a committed command. Check on the writer so a reader
        // failure cannot strand an immediate delivery's replay key without a retry window.
        const [receipt] =
          webhook !== undefined && dispatch._tag === "Failure"
            ? yield* webhookReceipt(commandId).pipe(
                Effect.onError(() => Ref.set(webhook.dispatched, true)),
              )
            : [];
        const result =
          receipt === undefined
            ? dispatch
            : Exit.succeed({ threadId: receipt.aggregate_id, queued: false });
        const runSucceeded = result._tag === "Success";
        if (webhook !== undefined && runSucceeded) yield* Ref.set(webhook.dispatched, true);
        const completedAt = yield* localNow;
        const lastRunStatus = runSucceeded ? ("succeeded" as const) : ("failed" as const);
        const lastRunError = runSucceeded ? null : dispatchErrorMessage(result.cause);
        const threadId = runSucceeded ? (result.value.threadId ?? active.threadId) : null;
        const lastRunQueued = runSucceeded && result.value.queued;
        const moved = result._tag === "Failure" && threadMovedAway(result.cause);
        // One transaction, so an edit cannot land between reading the schedule and
        // writing the next run computed from it. The origin is read first: it reads
        // files, and the transaction holds SQLite's writer lock.
        const origin = yield* readWebhookOrigin;
        const record = Effect.gen(function* () {
          let [row] = yield* getRows(task.id);
          // Completion replaces the running marker needed to recover a missing first binding.
          if (
            runSucceeded &&
            active.threadId === null &&
            scheduledTaskThreadMode(active) !== "new_thread" &&
            row?.thread_id === null
          ) {
            const [binding] = yield* sql<{ thread_id: string | null }>`
              UPDATE scheduled_tasks SET thread_id = ${recoveredThread(sql`r.command_id = ${commandId}`)}
              WHERE task_id = ${active.id} AND created_at = ${active.createdAt}
                AND project_id = ${active.projectId} AND last_run_at = ${startedAtIso}
                AND last_run_webhook_delivery_id IS ${webhook?.deliveryId ?? null}
              RETURNING thread_id
            `;
            if (binding !== undefined) row = { ...row, thread_id: binding.thread_id };
          }
          const current = row === undefined ? null : yield* decodeRow(row, origin);
          const scheduleSource = current ?? task;
          // An unscheduled run starts a fresh interval, unless an edit during dispatch saved a new slot.
          const keepIntervalSlot =
            trigger === "scheduled" || !isSameSchedule(active.schedule, scheduleSource.schedule);
          // A save that pointed the task at another thread mid-run is not refused by this move.
          const movedOff = moved && scheduleSource.threadId === active.threadId;
          const completed: ScheduledTask = {
            ...scheduleSource,
            enabled: scheduleSource.enabled && !movedOff,
            updatedAt: iso(completedAt),
            lastRunAt: startedAtIso,
            nextRunAt: movedOff
              ? null
              : nextRunAfterRun(
                  { ...scheduleSource, lastRunAt: startedAtIso },
                  completedAt,
                  keepIntervalSlot ? scheduleSource.nextRunAt : null,
                ),
            lastRunStatus,
            lastRunError,
            lastRunQueued,
            lastRunInProgress: threadId !== null,
            runCount: scheduleSource.runCount + 1,
          };
          if (current === null) return { recorded: completed, written: false };
          // startedAtIso in the guard ensures this writes only to the row this
          // run marked as running — a task deleted mid-run and recreated with
          // the same id (idempotent commandId replay) must not be stamped.
          const completion = markCompleted({
            id: task.id,
            completedAtIso: completed.updatedAt,
            nextRunAtIso: completed.nextRunAt,
            status: lastRunStatus,
            error: lastRunError,
            queued: lastRunQueued,
            startedAtIso,
            disable: movedOff,
            pendingOutcome: threadId === null ? null : { threadId, messageId },
          });
          let written = false;
          if (webhook === undefined) written = yield* completion;
          else {
            const pending =
              yield* sql`SELECT 1 FROM scheduled_task_webhook_pending WHERE delivery_id = ${webhook.deliveryId}`;
            if (pending.length === 0) written = yield* completion;
            else {
              const counted =
                yield* sql`UPDATE scheduled_task_webhook_pending SET state = ${runSucceeded ? "completed" : "failed"}
                WHERE delivery_id = ${webhook.deliveryId} AND state NOT IN ('completed', 'failed') RETURNING delivery_id`;
              if (counted.length > 0) written = yield* completion;
            }
          }
          // A row recreated mid-run is not this run's, so report what is stored.
          return { recorded: written ? completed : current, written };
        });
        const { recorded, written } = yield* sql
          .withTransaction(record)
          .pipe(
            Effect.mapError((cause) =>
              isScheduledTaskError(cause)
                ? cause
                : taskError(
                    webhook === undefined
                      ? "Could not record schedule task run."
                      : "Could not record webhook completion.",
                    { taskId: task.id, cause },
                  ),
            ),
          );
        if (written) yield* notifyChanged;
        if (written && threadId !== null) {
          yield* watchRunOutcome(active.id, startedAtIso, threadId, messageId);
        }
        // The stored row can belong to a replacement, so report this dispatch separately.
        return { task: recorded, threadId, dispatchFailed: !runSucceeded };
      }).pipe(
        Effect.retry({ while: (error) => error._tag === "WebhookAdmissionChanged" }),
        Effect.onError((cause) =>
          // Leave timed runs and persisted webhook windows running on shutdown so
          // startup can recover their receipts and any missing first thread binding.
          !markedRunning ||
          ((trigger === "scheduled" || persistedWebhook) && Cause.hasInterruptsOnly(cause))
            ? Effect.void
            : releaseStuckRun(
                dispatchedTask,
                startedAtIso,
                errorMessage(cause),
                trigger === "scheduled",
                persistedWebhook,
              ),
        ),
      );

      // Reserve and release as one bracket so an interrupt cannot leave the task marked busy.
      return yield* Effect.acquireUseRelease(
        Ref.modify(activeRuns, (active) => {
          if (active.has(task.id)) return [false, active] as const;
          const next = new Set(active);
          next.add(task.id);
          return [true, next] as const;
        }),
        (reserved) =>
          reserved
            ? run
            : trigger !== "scheduled"
              ? Effect.fail(taskError("Schedule task is already running.", { taskId: task.id }))
              : Effect.succeed({ task, threadId: null, dispatchFailed: false }),
        (reserved) =>
          reserved
            ? Ref.update(activeRuns, (active) => {
                const next = new Set(active);
                next.delete(task.id);
                return next;
              })
            : Effect.void,
      );
    });

    const rescheduleMissedRun = Effect.fn("ScheduledTaskService.rescheduleMissedRun")(function* (
      task: ScheduledTask,
      now: DateTime.DateTime,
      reason = "missed",
      runError?: string,
    ) {
      const next = nextRunAt(task, now, task.nextRunAt);
      yield* Effect.logInfo("Skipping schedule task run", {
        taskId: task.id,
        reason,
        missedRunAt: task.nextRunAt,
        rescheduledTo: next,
      });
      // `task` can be a stale batch snapshot; a run or edit since then already moved the row on.
      const updated = yield* sql`
        UPDATE scheduled_tasks
        SET next_run_at = ${next},
            updated_at = ${iso(now)}
            ${
              runError === undefined
                ? sql``
                : sql`, last_run_status = CASE
                    WHEN last_run_status IS ${task.lastRunStatus} AND last_run_error IS ${task.lastRunError}
                    THEN 'failed' ELSE last_run_status END,
                  last_run_error = CASE
                    WHEN last_run_status IS ${task.lastRunStatus} AND last_run_error IS ${task.lastRunError}
                    THEN ${runError} ELSE last_run_error END`
            }
        WHERE task_id = ${task.id}
          AND project_id = ${task.projectId}
          AND created_at = ${task.createdAt}
          AND updated_at = ${task.updatedAt}
          AND next_run_at IS ${task.nextRunAt}
          AND last_run_at IS ${task.lastRunAt}
          AND updated_at = ${task.updatedAt}
        RETURNING task_id
      `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not reschedule missed schedule task run.", { taskId: task.id, cause }),
        ),
      );
      if (updated.length > 0) yield* notifyChanged;
    });

    const slotCorrections = makeSlotCorrections();
    // Saved slots are instants, so a zone change leaves them at the old zone's time of day,
    // and a clock that was ahead leaves them further away than the schedule allows.
    const correctSlots = Effect.fn("ScheduledTaskService.correctSlots")(function* (
      now: DateTime.Zoned,
    ) {
      const rows = yield* sql<{
        readonly task_id: string;
        readonly schedule_json: string;
        readonly next_run_at: string;
        readonly last_run_at: string | null;
        readonly saved_at: string;
      }>`
        SELECT task_id, schedule_json, next_run_at, last_run_at,
          -- A run that ends after the clock is put back still counted from its start.
          MAX(updated_at, COALESCE(last_run_at, updated_at)) AS saved_at
        FROM scheduled_tasks
        WHERE enabled = 1 AND next_run_at IS NOT NULL AND last_run_status <> 'running'
      `.pipe(NodeSqliteClient.readOnly);
      for (const row of rows) {
        const schedule = yield* Effect.option(decodeScheduleJson(row.schedule_json));
        const saved = DateTime.make(row.next_run_at);
        if (Option.isNone(schedule) || Option.isNone(saved)) continue;
        if (schedule.value.type === "destination-automation-v1") continue;
        const savedAt = Option.getOrUndefined(DateTime.make(row.saved_at));
        const slot =
          (isRefusedFireRetry(saved.value, savedAt, now)
            ? null
            : slotCorrections.correct(
                row.task_id,
                schedule.value,
                saved.value,
                now,
                savedAt,
                row.last_run_at === null
                  ? undefined
                  : Option.getOrUndefined(DateTime.make(row.last_run_at)),
              )) ??
          (schedule.value.type === "fixed_time"
            ? rezonedFixedTimeSlot(schedule.value, saved.value, now)
            : null);
        if (slot === null) continue;
        yield* sql`
          UPDATE scheduled_tasks SET next_run_at = ${iso(slot)}, updated_at = ${iso(now)}
          WHERE task_id = ${row.task_id} AND next_run_at = ${row.next_run_at}
            AND schedule_json = ${row.schedule_json} AND last_run_status <> 'running'
        `;
        yield* notifyChanged;
      }
    });
    // Unset until the first poll, which also covers a zone change while the server was off.
    const slotsZone = yield* Ref.make<string | null>(null);

    const runDueTasks = Effect.fn("ScheduledTaskService.runDueTasks", { attributes: routineSpan })(
      function* () {
        for (const [key, release] of failedReleases) {
          if (yield* release) failedReleases.delete(key);
        }
        for (const [id, retry] of startupRetries) {
          if (!(yield* retry)) continue;
          if (startupRetries.delete(id)) yield* notifyChanged;
        }
        const nowMs = yield* Clock.currentTimeMillis;
        const now = DateTime.setZone(DateTime.makeUnsafe(nowMs), DateTime.zoneMakeLocal());
        const zone = DateTime.zoneToString(now.zone);
        const clock = slotCorrections.observe(nowMs);
        const previousZone = yield* Ref.get(slotsZone);
        // Until the time catches up, a run started while the clock was ahead can still save its
        // slot. That write ends the idle hint, so quiet polls skip the read.
        if (
          previousZone !== zone ||
          clock.returned ||
          (clock.behind && !(yield* dueTasks.isIdle(nowMs)))
        ) {
          yield* correctSlots(now).pipe(
            Effect.mapError((cause) =>
              taskError("Could not correct the next run of schedule tasks.", { cause }),
            ),
          );
          yield* Ref.set(slotsZone, zone);
          // Lists carry the zone's name, also when no slot moved.
          if (previousZone !== null && previousZone !== zone) yield* notifyChanged;
        }
        if (yield* dueTasks.isIdle(nowMs)) return;
        const readVersion = yield* dueTasks.version;
        const [next] = yield* sql<{ next_run_at: string | null }>`
        SELECT MIN(next_run_at) AS next_run_at FROM scheduled_tasks
        WHERE enabled = 1 AND next_run_at IS NOT NULL AND last_run_status <> 'running'
      `.pipe(
          NodeSqliteClient.readOnly,
          Effect.mapError((cause) => taskError("Could not list schedule tasks.", { cause })),
        );
        // Compare as text like listDueTasks: expanded years (`+011533-…`) sort first but parse far ahead.
        const nextRunAt = next?.next_run_at ?? null;
        if (nextRunAt === null || nextRunAt > iso(now)) {
          const nextDueAt =
            nextRunAt === null
              ? Option.some(Infinity)
              : DateTime.make(nextRunAt).pipe(Option.map(DateTime.toEpochMillis));
          if (Option.isSome(nextDueAt) && nextDueAt.value > nowMs) {
            yield* dueTasks.record(readVersion, nextDueAt.value, nowMs);
          }
          return;
        }
        const tasks = yield* listDueTasks(now).pipe(
          Effect.mapError((cause) => taskError("Could not list schedule tasks.", { cause })),
        );
        const due = tasks.flatMap((task) =>
          task.nextRunAt === null ? [] : [{ task, dueAt: DateTime.makeUnsafe(task.nextRunAt) }],
        );
        yield* Effect.forEach(
          due,
          ({ task, dueAt }) =>
            Effect.suspend(() => {
              // A missed slot does not skip a later one the server is back in time for.
              const slot = isMissedFixedTimeRun(task.schedule, dueAt, now)
                ? currentFixedTimeSlot(task.schedule, now)
                : dueAt;
              return slot === null
                ? rescheduleMissedRun(
                    task,
                    now,
                    "missed",
                    "Missed a scheduled run because the server was not running at that time.",
                  )
                : runTask(task, "scheduled", undefined, slot);
            }).pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Scheduled task run failed", { taskId: task.id, cause }),
              ),
              // Not awaited: a dispatch that never returns would hold the scheduler's
              // permit and stop every other task. activeRuns keeps a task to one run.
              Effect.forkIn(serviceScope, { startImmediately: true }),
            ),
          { discard: true },
        );
      },
    );

    // Recover crash-left running rows that the due-task filter would otherwise skip forever.
    yield* Effect.gen(function* () {
      const rows = yield* selectAllRows();
      // Keyed manual admissions have an exact native receipt recovery path.
      // Generic restart recovery must not count that same action first.
      const keyed = new Set(
        (yield* sql<{
          task_id: string;
        }>`SELECT i.task_id FROM scheduled_task_request_incarnations i JOIN scheduled_manual_requests r ON r.request_id=i.active_request_id AND r.incarnation=i.incarnation WHERE r.result_json IS NULL`).map(
          (row) => row.task_id,
        ),
      );
      const stuck = rows.filter(
        (row) => row.last_run_status === "running" && !keyed.has(row.task_id ?? ""),
      );
      if (stuck.length === 0) return;
      yield* Effect.forEach(
        stuck,
        // Runs per interrupted row while the layer builds, so a span each adds nothing.
        Effect.fnUntraced(function* (initial: ScheduledTaskRow) {
          const recover = Effect.fnUntraced(function* (row: ScheduledTaskRow) {
            const now = yield* localNow;
            const decoded = yield* Effect.result(decodeRow(row));
            if (Result.isSuccess(decoded)) {
              const task = decoded.success;
              const startedAt =
                task.lastRunAt === null ? Option.none() : DateTime.make(task.lastRunAt);
              // A clock step back across the interrupted slot must not hide it from the receipt check.
              const recoveryTime = Option.isSome(startedAt)
                ? DateTime.max(DateTime.setZone(startedAt.value, now.zone), now)
                : now;
              const slot = task.enabled ? currentFixedTimeSlot(task.schedule, recoveryTime) : null;
              const scheduledNext =
                task.nextRunAt === null ? Option.none() : DateTime.make(task.nextRunAt);
              // A slot still on time that came after the interrupted run started was never sent,
              // unless an edit or re-enable during the run already saved a later occurrence. A
              // stored time between the two (another host zone's today) still means today's slot.
              const laterOccurrence =
                slot === null ? null : nextScheduledRunAt(task.schedule, slot);
              const next =
                slot !== null &&
                Option.isSome(startedAt) &&
                DateTime.toEpochMillis(startedAt.value) < DateTime.toEpochMillis(slot) &&
                !(
                  laterOccurrence !== null &&
                  Option.isSome(scheduledNext) &&
                  DateTime.toEpochMillis(scheduledNext.value) >=
                    DateTime.toEpochMillis(laterOccurrence)
                )
                  ? iso(slot)
                  : nextRunAfterRun(task, now);
              const hasIntervalSlot =
                task.enabled && task.schedule.type === "interval" && Option.isSome(scheduledNext);
              // A one-time run, a still-due fixed-time slot inside its grace period, or an interval
              // run that was due when it started (not a Run now ahead of it) commits its dispatch
              // with an accepted receipt; without one, run it again.
              const retryAt =
                next === null && task.enabled && task.schedule.type === "once"
                  ? DateTime.make("runAt" in task.schedule ? task.schedule.runAt : task.schedule.at)
                  : slot !== null &&
                      Option.isSome(startedAt) &&
                      DateTime.toEpochMillis(startedAt.value) >= DateTime.toEpochMillis(slot) &&
                      Option.isSome(scheduledNext) &&
                      DateTime.toEpochMillis(scheduledNext.value) <= DateTime.toEpochMillis(slot)
                    ? Option.some(slot)
                    : hasIntervalSlot &&
                        Option.isSome(startedAt) &&
                        DateTime.toEpochMillis(scheduledNext.value) <=
                          DateTime.toEpochMillis(startedAt.value)
                      ? scheduledNext
                      : Option.none();
              const receipt = Option.isSome(startedAt)
                ? directRunReceipt(task, startedAt.value)
                : undefined;
              // An edit during dispatch can move the interval slot into the future. Its receipt
              // still determines cadence even though that slot cannot be retried.
              const accepted =
                (Option.isSome(retryAt) || hasIntervalSlot) &&
                receipt !== undefined &&
                (yield* sql<{ readonly command_id: string }>`
                  SELECT r.command_id FROM orchestration_command_receipts r
                  WHERE r.status = 'accepted' AND ${receipt.matches}
                `.pipe(
                  NodeSqliteClient.readOnly,
                  Effect.map((rows) => rows.map((row) => row.command_id)),
                  Effect.orElseSucceed(() => false as const),
                ));
              const retry = Option.isSome(retryAt) && accepted !== false && accepted.length === 0;
              // A dispatched scheduled run keeps the cadence of its slot, as when it finishes.
              const keepCadence =
                accepted !== false && accepted.some((id) => receipt?.scheduledIds.includes(id));
              yield* sql`
                UPDATE scheduled_tasks
                SET last_run_status = 'failed',
                    last_run_error = 'Run was interrupted by a server restart.',
                    thread_id = ${recoveredThread(receipt?.matches)},
                    next_run_at = ${retry ? iso(retryAt.value) : keepCadence ? nextRunAfterRun(task, now, task.nextRunAt) : next},
                    updated_at = ${iso(now)},
                    run_count = run_count + CASE WHEN ${retry ? 1 : 0} = 1 THEN 0 WHEN EXISTS (
                      SELECT 1 FROM scheduled_task_webhook_pending
                      WHERE task_id IS ${row.task_id} AND state = 'running'
                        AND delivery_id = scheduled_tasks.last_run_webhook_delivery_id
                    ) THEN 0 ELSE 1 END
                WHERE task_id IS ${row.task_id} AND last_run_status = 'running'
              `;
              return;
            }
            yield* Effect.logWarning(
              "Recovering undecodable schedule task row without rescheduling",
              { taskId: row.task_id, cause: decoded.failure },
            );
            yield* sql`
              UPDATE scheduled_tasks
              SET last_run_status = 'failed',
                  last_run_error = 'Run was interrupted by a server restart.',
                  updated_at = ${iso(now)},
                  run_count = run_count + CASE WHEN EXISTS (
                    SELECT 1 FROM scheduled_task_webhook_pending
                    WHERE task_id IS ${row.task_id} AND state = 'running'
                        AND delivery_id = scheduled_tasks.last_run_webhook_delivery_id
                  ) THEN 0 ELSE 1 END
              WHERE task_id IS ${row.task_id} AND last_run_status = 'running'
            `;
          });
          const result = yield* Effect.result(recover(initial));
          if (Result.isSuccess(result)) return;
          const { task_id: taskId, last_run_at: startedAt } = initial;
          yield* Effect.logWarning("Could not recover interrupted schedule task run", {
            taskId,
            cause: result.failure,
          });
          // A new run can claim the same timestamp while this retry waits for the writer.
          const retry = Effect.gen(function* () {
            const [row] = yield* sql<ScheduledTaskRow>`SELECT * FROM scheduled_tasks
              WHERE task_id IS ${taskId} AND last_run_status = 'running' AND last_run_at IS ${startedAt}`;
            const active: ReadonlySet<string> = yield* Ref.get(activeRuns);
            if (active.has(taskId) || !startupRetries.has(taskId)) return false;
            if (row) yield* recover(row);
            return true;
          }).pipe(sql.withTransaction);
          startupRetries.set(taskId, retry.pipe(Effect.orElseSucceed(() => false)));
        }),
        { concurrency: 1, discard: true },
      );
      yield* notifyChanged;
    }).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Could not reset interrupted schedule task runs", { cause }),
      ),
    );

    // Older versions could leave a task on without its next run, which never comes due.
    yield* Effect.gen(function* () {
      const rows = yield* sql<ScheduledTaskRow>`
        SELECT * FROM scheduled_tasks
        WHERE enabled = 1 AND next_run_at IS NULL AND last_run_status <> 'running'
      `.pipe(NodeSqliteClient.readOnly);
      const now = yield* localNow;
      for (const row of rows) {
        const task = yield* Effect.option(decodeRow(row));
        const next = Option.isSome(task) ? nextRunAfterRun(task.value, now) : null;
        // Webhook tasks and used one-time tasks have none, and a one-time task is not sent late.
        if (next === null || next <= iso(now)) continue;
        yield* sql`UPDATE scheduled_tasks SET next_run_at = ${next} WHERE task_id = ${row.task_id}`;
      }
    }).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Could not restore missing schedule task runs", { cause }),
      ),
    );

    // Resume outcome watches for turns a restart left unfinished.
    yield* sql<{
      task_id: ScheduledTaskId;
      last_run_at: string;
      pending_outcome_thread_id: ThreadId;
      pending_outcome_message_id: MessageId;
    }>`
      SELECT task_id, last_run_at, pending_outcome_thread_id, pending_outcome_message_id
      FROM scheduled_tasks
      WHERE pending_outcome_message_id IS NOT NULL AND last_run_at IS NOT NULL
    `.pipe(
      Effect.flatMap((rows) =>
        Effect.forEach(
          rows,
          (row) =>
            watchRunOutcome(
              row.task_id,
              row.last_run_at,
              row.pending_outcome_thread_id,
              row.pending_outcome_message_id,
            ),
          { discard: true },
        ),
      ),
      Effect.catch((cause) =>
        Effect.logWarning("Could not resume scheduled run outcome watches", { cause }),
      ),
    );

    yield* scheduler.register("scheduled-tasks", runDueTasks());

    const list: ScheduledTaskService["Service"]["list"] = () =>
      listRows().pipe(
        Effect.map((tasks) => ({
          tasks,
          timeZone: DateTime.zoneToString(DateTime.zoneMakeLocal()),
        })),
        Effect.mapError((cause) => taskError("Could not list schedule tasks.", { cause })),
      );

    const subscribeList: ScheduledTaskService["Service"]["subscribeList"] = () =>
      Stream.unwrap(
        Effect.gen(function* () {
          // Subscribe before reading to buffer concurrent changes.
          const subscription = yield* PubSub.subscribe(changesPubSub);
          return Stream.concat(
            Stream.fromEffect(list()),
            Stream.fromSubscription(subscription).pipe(Stream.mapEffect(() => list())),
          );
        }),
      );

    const requireDestinationThread = Effect.fn("ScheduledTaskService.requireDestinationThread")(
      function* (threadId: ThreadId, projectId: ProjectId, taskId: ScheduledTaskId) {
        const thread = yield* threadManagement
          .getThreadShell(threadId)
          .pipe(
            Effect.mapError((cause) =>
              taskError("Could not read the destination thread.", { taskId, cause }),
            ),
          );
        if (thread === null || thread.deletedAt !== null) {
          return yield* taskError("That thread no longer exists.", { taskId });
        }
        if (thread.archivedAt !== null) {
          return yield* taskError(
            "That thread is archived. Unarchive it or pick another destination.",
            { taskId },
          );
        }
        if (thread.projectId !== projectId) {
          return yield* taskError("That thread belongs to a different project.", { taskId });
        }
      },
    );

    const upsert: ScheduledTaskService["Service"]["upsert"] = Effect.fn(
      "ScheduledTaskService.upsert",
    )(
      function* (input, options) {
        // A webhook task the policy blocks can still be edited while it is off.
        if (
          input.enabled &&
          input.schedule.type === "webhook" &&
          webhookPolicyBlock !== undefined
        ) {
          return yield* taskError(
            webhookPolicyBlock,
            input.id === undefined ? {} : { taskId: input.id },
          );
        }
        // Refused on save rather than at run time; a disabled task can still be saved, so one
        // stored above the ceiling can be turned off before its mode is lowered. A task bound to a
        // thread runs in that thread's mode, which the orchestrator checks instead.
        if (input.purposeIntent === undefined) {
          return yield* taskError(
            "Choose an Issue, PR or deliberately unscoped purpose before saving this schedule.",
          );
        }
        const mutation = yield* MutationReceipts.CurrentMutation;
        if (mutation !== undefined) {
          const receipt = yield* MutationReceipts.confirmed(mutation.request).pipe(
            Effect.provideService(SqlClient.SqlClient, sql),
          );
          if (Option.isSome(receipt))
            return { task: yield* loadTask(receipt.value.scheduledTaskId) };
        }
        const now = yield* localNow;
        const uuid =
          input.commandId === undefined
            ? yield* random
                .uuidV4()
                .pipe(
                  Effect.mapError((cause) =>
                    taskError("Could not generate schedule task id.", { cause }),
                  ),
                )
            : null;
        const id =
          input.id ??
          (input.commandId
            ? scheduledTaskIdForCommand(input.commandId)
            : ScheduledTaskId.make(`scheduled-task:${uuid}`));
        if (yield* MutationReceipts.InAcceptance)
          return yield* taskError("Schedule capture must finish before native acceptance.", {
            taskId: id,
          });
        const localFence = yield* MutationReceipts.captureResourceFence(id, input.threadId).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
        );
        const capturedTask = yield* findTask(id);
        const capturedThread = resolveThreadBinding(input, capturedTask);
        // An unchanged destination is not rechecked, so a task on an archived thread stays editable.
        if (
          capturedThread.threadId !== null &&
          capturedThread.threadId !== capturedTask?.threadId
        ) {
          yield* requireDestinationThread(capturedThread.threadId, input.projectId, id);
        }
        const extension = yield* MutationReceipts.DefinitionExtension;
        const extensionCommit = extension === undefined ? undefined : yield* extension.prepare;
        return yield* MutationReceipts.accept(
          id,
          sql.withTransaction(
            Effect.gen(function* () {
              // Look up by the *resolved* id so idempotent creates (commandId replays)
              // keep their run history, and so real load failures propagate instead
              // of silently resetting an existing row.
              yield* localFence;
              const existingTask = yield* findTask(id);
              const moving = existingTask !== null && existingTask.projectId !== input.projectId;
              if (moving && existingTask.lastRunStatus === "running")
                return yield* taskError("Let the running scheduled task finish before moving it.", {
                  taskId: id,
                });
              if (moving) {
                yield* dispatchPolicy.beforeDefinitionChange(id);
                const destination = yield* sql`
                  SELECT 1 FROM projection_projects
                  WHERE project_id = ${input.projectId} AND deleted_at IS NULL
                `.pipe(
                  Effect.mapError((cause) =>
                    taskError("Could not read the destination project.", { taskId: id, cause }),
                  ),
                );
                if (destination.length === 0)
                  return yield* taskError(
                    "The destination project was not found in this environment.",
                    {
                      taskId: id,
                    },
                  );
              }
              if (extensionCommit !== undefined) yield* extensionCommit;
              const currentThread = resolveThreadBinding(input, existingTask);
              if (requestDigest(currentThread) !== requestDigest(capturedThread))
                return yield* taskError(
                  "The schedule binding changed during authorization; no mutation was accepted.",
                  { taskId: id },
                );
              const { threadId, threadMode } = currentThread;
              const modeDenial =
                input.enabled && threadId === null
                  ? managedRuntimeModeDenial(managedPolicy.summary, input.runtimeMode)
                  : undefined;
              if (modeDenial !== undefined) return yield* taskError(modeDenial, { taskId: id });
              const bare = input.bare ?? existingTask?.bare;
              const previousBare =
                existingTask?.bare === undefined
                  ? undefined
                  : yield* readScheduledBare(id).pipe(
                      Effect.provideService(SqlClient.SqlClient, sql),
                      Effect.mapError((cause) =>
                        taskError("Could not read bare schedule authority.", { taskId: id, cause }),
                      ),
                    );
              const bareReadGrant =
                bare === undefined
                  ? undefined
                  : ((input.bare === undefined
                      ? previousBare?.readGrant
                      : options?.bareReadGrant) ??
                    previousBare?.readGrant ??
                    (input.runtimeMode === "full-access"
                      ? { type: "all" as const }
                      : { type: "roots" as const, roots: [] }));
              if (bare !== undefined)
                yield* bareLaunch
                  .validate({
                    request: bare,
                    instanceId: input.modelSelection.instanceId,
                    readGrant: bareReadGrant,
                  })
                  .pipe(Effect.mapError((cause) => taskError(cause.message, { cause })));
              const { createdFrom } = existingTask ?? input;
              const linkOrigin = existingTask === null ? input.linkOrigin : existingTask.linkOrigin;
              yield* validateBinding({
                ...(bare === undefined ? {} : { bare }),
                id,
                threadId,
                ...(linkOrigin === undefined ? {} : { linkOrigin }),
              });
              // Keep the existing next_run_at when the schedule itself is untouched:
              // editing a title or prompt must not postpone (or resurrect) a due
              // run — only schedule/enabled changes restart the clock.
              const schedule: ScheduledTask["schedule"] =
                input.schedule.type === "webhook"
                  ? {
                      type: "webhook",
                      signature:
                        input.schedule.signature == null
                          ? null
                          : {
                              header: input.schedule.signature.header.toLowerCase(),
                              encoding: input.schedule.signature.encoding,
                              prefix: input.schedule.signature.prefix,
                            },
                      maxDeliveryAgeMinutes: input.schedule.maxDeliveryAgeMinutes ?? null,
                      ...(input.schedule.dedupe === undefined
                        ? existingTask?.schedule.type === "webhook" &&
                          existingTask.schedule.dedupe !== undefined
                          ? { dedupe: existingTask.schedule.dedupe }
                          : {}
                        : { dedupe: input.schedule.dedupe }),
                      ...webhookFilters(
                        // Omitted keeps the stored filters, so a client that predates
                        // them can re-save a task without clearing them.
                        input.schedule.filters ??
                          (existingTask?.schedule.type === "webhook"
                            ? existingTask.schedule.filters
                            : undefined),
                      ),
                    }
                  : input.schedule.type === "once" && "runAt" in input.schedule
                    ? { type: "once", runAt: iso(DateTime.makeUnsafe(input.schedule.runAt)) }
                    : input.schedule;
              const webhookCredentials = Effect.gen(function* () {
                const existing = existingTask === null ? null : yield* findWebhookCredentials(id);
                // Saving a webhook task keeps its URL; only rotate changes it.
                const token = existing?.token ?? (yield* newWebhookToken);
                const signature =
                  input.schedule.type === "webhook" ? input.schedule.signature : null;
                // A secretRef is a value the user entered for an agent; this
                // save consumes it, so it cannot be used again. A replay of a
                // save that already used it keeps the secret that save stored.
                const replay =
                  mutation === undefined &&
                  input.commandId !== undefined &&
                  existing?.secret != null;
                const fromRef =
                  signature?.secretRef === undefined
                    ? undefined
                    : yield* secretRequests
                        .consume({ ref: signature.secretRef, projectId: input.projectId })
                        .pipe(
                          Effect.catch((error) =>
                            replay
                              ? Effect.void
                              : Effect.fail(taskError(error.message, { taskId: id })),
                          ),
                        );
                // A ref, when given, is the only source: a plain secret sent
                // alongside it must not replace what a replayed save stored.
                const remoteOwner = yield* Effect.serviceOption(
                  RemoteSecretRequests.RemoteSecretRequests,
                );
                const fromRemote =
                  signature?.secretRequest === undefined
                    ? undefined
                    : mutation?.secret.type !== "remote" || Option.isNone(remoteOwner)
                      ? yield* taskError(
                          "Remote secret consumption requires its verified acceptance owner.",
                        )
                      : yield* remoteOwner.value.take(signature.secretRequest, mutation.request);
                const provided =
                  signature?.secretRequest !== undefined
                    ? fromRemote
                    : signature?.secretRef === undefined
                      ? signature?.secret
                      : fromRef;
                const secret = signature == null ? null : (provided ?? existing?.secret ?? null);
                const secretChanged =
                  signature == null || provided !== undefined || existing === null;
                if (signature != null && secret === null) {
                  return yield* taskError("A webhook signature check needs a signing secret.", {
                    taskId: id,
                  });
                }
                return { token, secret, secretChanged };
              });
              const webhook =
                input.schedule.type === "webhook"
                  ? yield* webhookCredentials
                  : { token: null, secret: null, secretChanged: true };
              const workspaceStrategy = yield* resolveWorkspaceStrategy(
                input.projectId,
                input.workspaceStrategy,
              );
              const scheduleUnchanged =
                existingTask !== null &&
                existingTask.enabled === input.enabled &&
                isSameSchedule(existingTask.schedule, schedule);
              if (!scheduleUnchanged)
                yield* requireFutureOnce({ enabled: input.enabled, schedule }, now, id);
              const gateScript =
                input.gateScript === undefined ? existingTask?.gateScript : input.gateScript;
              // Two saves in one clock tick must still invalidate a snapshot taken before a move.
              const updatedAt =
                existingTask !== null &&
                Date.parse(existingTask.updatedAt) >= DateTime.toEpochMillis(now)
                  ? iso(DateTime.makeUnsafe(Date.parse(existingTask.updatedAt) + 1))
                  : iso(now);
              const task: ScheduledTask = {
                ...(bare === undefined ? {} : { bare }),
                id,
                title: input.title,
                prompt: input.prompt,
                enabled: input.enabled,
                schedule,
                purposeIntent: input.purposeIntent,
                projectId: input.projectId,
                threadId,
                threadMode,
                // Omitted keeps the stored mode, so clients and tools that predate it keep it on re-save.
                sendMode: input.sendMode ?? existingTask?.sendMode ?? "queue",
                workspaceStrategy,
                modelSelection: input.modelSelection,
                runtimeMode: input.runtimeMode,
                interactionMode: input.interactionMode,
                createdBy: existingTask?.createdBy ?? input.createdBy ?? "user",
                creationSource: input.creationSource ?? "web",
                ...(createdFrom === undefined ? {} : { createdFrom }),
                // Origin belongs to creation, not editable forms or later caller metadata.
                ...(linkOrigin === undefined ? {} : { linkOrigin }),
                createdAt: existingTask?.createdAt ?? iso(now),
                updatedAt,
                nextRunAt: scheduleUnchanged
                  ? existingTask.nextRunAt
                  : nextRunAt({ enabled: input.enabled, schedule }, now),
                lastRunAt: existingTask?.lastRunAt ?? null,
                lastRunStatus: existingTask?.lastRunStatus ?? "never",
                lastRunError: existingTask?.lastRunError ?? null,
                ...(existingTask?.lastRunQueued === true ? { lastRunQueued: true } : {}),
                ...(existingTask?.lastRunInProgress === true ? { lastRunInProgress: true } : {}),
                runCount: existingTask?.runCount ?? 0,
                ...(gateScript == null ? {} : { gateScript }),
              };
              yield* saveTask(
                task,
                input.requireExisting === true,
                input.sendMode,
                scheduleUnchanged ? existingTask.schedule : null,
                threadId === null && input.unbindThread === true
                  ? (existingTask?.threadId ?? null)
                  : null,
                webhook,
                bare === undefined || bareReadGrant === undefined
                  ? undefined
                  : {
                      request: bare,
                      readGrant: bareReadGrant,
                      ...(previousBare?.binding?.threadId === threadId &&
                      requestDigest(previousBare.request) === requestDigest(bare)
                        ? { binding: previousBare.binding }
                        : {}),
                    },
              );
              yield* notifyChanged;
              return { task: (yield* findTask(id)) ?? task };
            }),
          ),
          loadTask(id).pipe(Effect.map((task) => ({ task }))),
        ).pipe(Effect.provideService(SqlClient.SqlClient, sql));
      },
      Effect.catchTags({
        OrchestratorMcpFailure: (cause) => Effect.fail(taskError(cause.message, { cause })),
        SqlError: (cause) =>
          Effect.fail(taskError("Could not accept the schedule definition.", { cause })),
      }),
    );

    const applyEnabled: (input: {
      readonly id: ScheduledTaskId;
      readonly enabled: boolean;
    }) => Effect.Effect<ScheduledTaskMutationResult, ScheduledTaskError> = Effect.fn(
      "ScheduledTaskService.applyEnabled",
    )(function* (input: { readonly id: ScheduledTaskId; readonly enabled: boolean }) {
      const existing = yield* loadTask(input.id);
      if (existing.enabled === input.enabled) return { task: existing };
      if (input.enabled && existing.purposeIntent === undefined)
        return yield* taskError(
          "Choose an Issue, PR or deliberately unscoped purpose before enabling this legacy schedule.",
          { taskId: input.id },
        );
      if (
        input.enabled &&
        existing.schedule.type === "webhook" &&
        webhookPolicyBlock !== undefined
      ) {
        return yield* taskError(webhookPolicyBlock, { taskId: input.id });
      }
      const modeDenial =
        input.enabled && existing.threadId === null
          ? managedRuntimeModeDenial(managedPolicy.summary, existing.runtimeMode)
          : undefined;
      if (modeDenial !== undefined) return yield* taskError(modeDenial, { taskId: input.id });
      const now = yield* localNow;
      yield* requireFutureOnce(
        { enabled: input.enabled, schedule: existing.schedule },
        now,
        input.id,
      );
      const next = nextRunAt({ enabled: input.enabled, schedule: existing.schedule }, now);
      // RETURNING so a task deleted between the load and this UPDATE is a
      // visible not-found error, not a false success.
      const updated = yield* sql<{ task_id: string }>`
          UPDATE scheduled_tasks
          SET enabled = ${input.enabled ? 1 : 0},
              next_run_at = ${next},
              updated_at = ${iso(now)}
          WHERE task_id = ${input.id} AND project_id = ${existing.projectId} AND updated_at = ${existing.updatedAt}
          RETURNING task_id
        `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not update schedule task.", { taskId: input.id, cause }),
        ),
      );
      if (updated.length === 0) {
        return yield* taskError("Schedule task not found.", { taskId: input.id });
      }
      yield* notifyChanged;
      return {
        task: { ...existing, enabled: input.enabled, nextRunAt: next, updatedAt: iso(now) },
      };
    });

    const forgetWebhookTask = (id: ScheduledTaskId) =>
      Effect.all(
        [
          Ref.update(webhookRateWindows, (windows) => {
            const next = new Map(windows);
            next.delete(id);
            return next;
          }),
          Ref.update(webhookRejectedRateWindows, (windows) => {
            const next = new Map(windows);
            next.delete(id);
            return next;
          }),
          Ref.update(webhookDedupeLogWindows, (windows) => {
            const next = new Map(windows);
            next.delete(id);
            return next;
          }),
          Ref.update(webhookFilteredLogWindows, (windows) => {
            const next = new Map(windows);
            next.delete(id);
            return next;
          }),
          Ref.update(webhookPermits, (permits) => {
            const next = new Map(permits);
            next.delete(id);
            return next;
          }),
        ],
        { discard: true },
      );

    const setEnabled: ScheduledTaskService["Service"]["setEnabled"] = Effect.fn(
      "ScheduledTaskService.setEnabled",
    )(
      function* (input) {
        return yield* MutationReceipts.accept(
          input.id,
          applyEnabled(input),
          loadTask(input.id).pipe(Effect.map((task) => ({ task }))),
        ).pipe(Effect.provideService(SqlClient.SqlClient, sql));
      },
      Effect.catchTags({
        OrchestratorMcpFailure: (cause) => Effect.fail(taskError(cause.message, { cause })),
      }),
    );

    const deleteTask: ScheduledTaskService["Service"]["delete"] = (input) =>
      MutationReceipts.accept(
        input.id,
        sql
          .withTransaction(deleteRow(input.id))
          .pipe(
            Effect.andThen(forgetWebhookTask(input.id)),
            Effect.andThen(notifyChanged),
            Effect.as({ id: input.id }),
          ),
        Effect.succeed({ id: input.id }),
      ).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.catchTags({
          SqlError: (cause) =>
            Effect.fail(
              taskError("Could not delete the schedule.", {
                taskId: input.id,
                cause,
              }),
            ),
          OrchestratorMcpFailure: (cause) => Effect.fail(taskError(cause.message, { cause })),
        }),
      );

    const ManualSnapshot = Schema.Struct({
      task: ScheduledTask,
      role: Schema.optional(ScheduledTaskRole),
      bareReadGrant: Schema.optional(BareReadGrant),
    });
    const encodeManualSnapshot = Schema.encodeEffect(Schema.fromJsonString(ManualSnapshot));
    const encodeManualReference = Schema.encodeEffect(
      Schema.fromJsonString(Schema.Struct({ runId: Schema.String, requestId: Schema.String })),
    );
    const encodeManualResult = Schema.encodeEffect(
      Schema.fromJsonString(
        Schema.Struct({ task: ScheduledTask, manualReceipt: McpManualRunReceipt }),
      ),
    );
    const decodeManualSnapshot = Schema.decodeUnknownEffect(Schema.fromJsonString(ManualSnapshot));
    const decodeManualResult = Schema.decodeUnknownEffect(
      Schema.fromJsonString(
        Schema.Struct({ task: ScheduledTask, manualReceipt: McpManualRunReceipt }),
      ),
    );
    const manualUnavailable = (_cause: unknown) =>
      new OrchestratorMcpFailure({
        code: "orchestration_error",
        message: "The manual request receipt is unavailable; no new action was authorized.",
      });
    const manualUnknown = (request: RequestIdentity) =>
      new OrchestratorMcpFailure({
        code: "outcome_unknown",
        requestId: request.clientRequestId,
        lastConfirmedStage: "dispatch_started",
        message:
          "This manual run may have started. Inspect its native destination before choosing a new request key.",
      });
    interface ManualRow {
      request_id: string;
      generation: string;
      input_digest: string;
      task_id: string;
      incarnation: string;
      snapshot_json: string;
      started_at: string;
      stage: string;
      reference_json: string | null;
      result_json: string | null;
    }
    const readManual = (request: RequestIdentity) =>
      sql<ManualRow>`SELECT * FROM scheduled_manual_requests WHERE request_id=${request.id}`.pipe(
        Effect.mapError(manualUnavailable),
      );
    const manualFailed = (message: string) =>
      new OrchestratorMcpFailure({
        code: "orchestration_error",
        message: `The manual run was refused before it started: ${message}`,
      });
    const failManual = (
      request: RequestIdentity,
      taskId: ScheduledTaskId,
      incarnation: string,
      message: string,
      fromStage: "prepared" | "dispatching",
    ) =>
      sql
        .withTransaction(
          Effect.gen(function* () {
            const claimed =
              yield* sql`UPDATE scheduled_manual_requests SET stage='failed',result_json=${message} WHERE request_id=${request.id} AND stage=${fromStage} AND result_json IS NULL RETURNING request_id`;
            if (claimed.length === 0) return;
            const active = (yield* sql<{
              active_request_id: string | null;
            }>`SELECT active_request_id FROM scheduled_task_request_incarnations WHERE task_id=${taskId} AND incarnation=${incarnation}`)[0];
            if (active?.active_request_id !== request.id) return;
            const completedAt = yield* localNow;
            const current = yield* loadTask(taskId);
            yield* sql`UPDATE scheduled_tasks SET run_count=run_count+1,last_run_status='failed',last_run_error=${message},updated_at=${iso(completedAt)},next_run_at=${nextRunAt(current, completedAt)} WHERE task_id=${taskId}`;
            yield* sql`UPDATE scheduled_task_request_incarnations SET active_request_id=NULL WHERE task_id=${taskId} AND active_request_id=${request.id}`;
          }),
        )
        .pipe(Effect.mapError(manualUnavailable), Effect.andThen(notifyChanged));
    // Only one live caller may dispatch a manual key. Durable stages survive
    // restart; this owner ends with the call, allowing receipt-based recovery.
    const manualDispatchOwners = yield* Ref.make<ReadonlySet<string>>(new Set());
    const runManualNow = Effect.fn("ScheduledTaskService.runManualNow")(function* (
      input: ScheduledTaskRunNowInput,
      options: ManualOptions,
    ) {
      const request = options.request;
      if (Option.isNone(nativeReceipts)) return yield* manualUnavailable(undefined);
      const recheck = options.recheck ?? Effect.void;
      const localFence = yield* MutationReceipts.captureResourceFence(input.id).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
      );
      yield* recheck;
      // The owner freezes this exact intent and admission before any dispatch.
      const admission = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* localFence;
            const old = (yield* readManual(request))[0];
            const current = yield* loadTask(input.id);
            yield* sql`INSERT INTO scheduled_task_request_incarnations (task_id,incarnation)
          SELECT task_id,lower(hex(randomblob(16))) FROM scheduled_tasks WHERE task_id=${input.id} ON CONFLICT DO NOTHING`;
            const incarnation = (yield* sql<{
              incarnation: string;
              active_request_id: string | null;
            }>`SELECT incarnation,active_request_id FROM scheduled_task_request_incarnations WHERE task_id=${input.id}`)[0];
            if (incarnation === undefined) return yield* manualUnavailable(undefined);
            if (old !== undefined) {
              if (
                old.generation !== request.generation ||
                old.incarnation !== incarnation.incarnation
              )
                return yield* new OrchestratorMcpFailure({
                  code: "capability_denied",
                  message:
                    "This manual request belongs to its original grant and schedule incarnation.",
                });
              if (old.input_digest !== request.inputDigest || old.task_id !== input.id)
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: "The manual request key was already bound to different input.",
                });
              return { row: old, decision: undefined };
            }
            if (current.schedule.type === "webhook")
              return yield* taskError("Webhook tasks run when their URL receives a request.", {
                taskId: input.id,
              });
            if (
              incarnation.active_request_id !== null ||
              (yield* Ref.get(activeRuns)).has(input.id)
            )
              return yield* taskError("Schedule task is already running.", { taskId: input.id });
            yield* validateBinding(current);
            const startedAt = yield* localNow;
            const bareAuthority =
              current.bare === undefined
                ? undefined
                : yield* readScheduledBare(current.id).pipe(
                    Effect.provideService(SqlClient.SqlClient, sql),
                    Effect.mapError(manualUnavailable),
                  );
            const snapshot = {
              task: current,
              ...(bareAuthority === undefined ? {} : { bareReadGrant: bareAuthority.readGrant }),
            };
            const decision = yield* dispatchPolicy
              .decide({
                task: current,
                trigger: "manual",
                startedAt,
                manualRequestId: request.id,
              })
              .pipe(Effect.mapError((error) => taskError(error.message, { taskId: current.id })));
            if (decision._tag === "fork" && decision.manualReceipt?.requestId !== request.id)
              return yield* new OrchestratorMcpFailure({
                code: "invalid_request",
                message:
                  "This existing scheduled action has no verified keyed manual admission. Use its existing recovery operation.",
              });
            const stage =
              decision._tag === "skip"
                ? "skipped"
                : decision._tag === "fork"
                  ? "admitted"
                  : "prepared";
            const encodedSnapshot = yield* encodeManualSnapshot({
              ...snapshot,
              role: decision._tag === "upstream" ? decision.role : undefined,
            }).pipe(Effect.mapError(manualUnavailable));
            const reference =
              decision._tag === "fork"
                ? yield* encodeManualReference(decision.manualReceipt!).pipe(
                    Effect.mapError(manualUnavailable),
                  )
                : null;
            yield* sql`INSERT INTO scheduled_manual_requests VALUES (${request.id},${request.generation},${request.inputDigest},${input.id},${incarnation.incarnation},${encodedSnapshot},${iso(startedAt)},${stage},${reference},NULL)`;
            if (decision._tag !== "skip") {
              if (!(yield* markRunning(current, iso(startedAt), decision._tag)))
                return yield* taskError("The schedule changed before the run could start.", {
                  taskId: current.id,
                });
              yield* sql`UPDATE scheduled_task_request_incarnations SET active_request_id=${request.id} WHERE task_id=${input.id}`;
            }
            return { row: (yield* readManual(request))[0]!, decision };
          }),
        )
        .pipe(
          Effect.mapError((error) =>
            error._tag === "OrchestratorMcpFailure" || error._tag === "ScheduledTaskError"
              ? error
              : manualUnavailable(error),
          ),
        );
      const { row, decision } = admission;
      const snapshot = yield* decodeManualSnapshot(row.snapshot_json).pipe(
        Effect.mapError(manualUnavailable),
      );
      // A typed refusal before this key claims dispatch never reached a
      // destination, so it is this key's outcome and releases the schedule.
      const refuseBeforeDispatch = (refusal: OrchestratorMcpFailure) =>
        failManual(request, input.id, row.incarnation, refusal.message, "prepared").pipe(
          Effect.andThen(Effect.fail(refusal)),
        );
      yield* row.stage === "prepared" && row.result_json === null
        ? recheck.pipe(Effect.catch(refuseBeforeDispatch))
        : recheck;
      const commandId = CommandId.make(`scheduled-task:manual:${request.id}`);
      const messageId = MessageId.make(`scheduled-task-message:manual:${request.id}`);
      const threadId = ThreadId.make(
        snapshot.task.threadId ?? `scheduled-manual-thread:${request.id}`,
      );
      const readAccepted = Effect.gen(function* () {
        const receipt = yield* nativeReceipts.value
          .getByCommandId(
            snapshot.task.threadId === null
              ? CommandId.make(`${commandId}:initial-message`)
              : commandId,
          )
          .pipe(Effect.mapError(manualUnavailable));
        if (Option.isNone(receipt)) return false;
        if (
          receipt.value.status !== "accepted" ||
          receipt.value.threadId !== threadId ||
          receipt.value.commandType !== "message.dispatch"
        )
          return yield* manualUnknown(request);
        return true;
      });
      if (row.stage === "failed") return yield* manualFailed(row.result_json ?? "");
      const native = row.stage !== "admitted" && row.stage !== "skipped";
      let accepted = native ? yield* readAccepted : false;
      if (row.result_json !== null) {
        if (native && !accepted) return yield* manualUnknown(request);
        return yield* decodeManualResult(row.result_json).pipe(Effect.mapError(manualUnavailable));
      }
      if (native && !accepted) {
        yield* validateBinding(snapshot.task);
        // A launch can allocate a workspace before its first native receipt.
        // Missing evidence in that window must never allocate a second workspace.
        if (row.stage === "dispatching" && snapshot.task.threadId === null) {
          const create = yield* nativeReceipts.value
            .getByCommandId(commandId)
            .pipe(Effect.mapError(manualUnavailable));
          if (
            Option.isNone(create) ||
            create.value.status !== "accepted" ||
            create.value.threadId !== threadId ||
            create.value.commandType !== "thread.create"
          )
            return yield* manualUnknown(request);
        }
        // The final live check precedes the claim: once dispatching, a same-key
        // retry may already be sending, so a refusal is no longer this key's outcome.
        yield* row.stage === "prepared"
          ? recheck.pipe(Effect.catch(refuseBeforeDispatch))
          : recheck;
        yield* Effect.acquireRelease(
          Ref.modify(manualDispatchOwners, (owners) =>
            owners.has(request.id)
              ? ([false, owners] as const)
              : ([true, new Set([...owners, request.id])] as const),
          ).pipe(
            Effect.flatMap((owned) => (owned ? Effect.void : Effect.fail(manualUnknown(request)))),
          ),
          () =>
            Ref.update(manualDispatchOwners, (owners) => {
              const next = new Set(owners);
              next.delete(request.id);
              return next;
            }),
        );
        // A caller may have read an older stage before the previous owner ended.
        const fresh = (yield* readManual(request))[0]!;
        if (fresh.stage === "failed") return yield* manualFailed(fresh.result_json ?? "");
        accepted = yield* readAccepted;
        if (!accepted) {
          const claimed =
            yield* sql`UPDATE scheduled_manual_requests SET stage='dispatching' WHERE request_id=${request.id} AND stage='prepared' RETURNING request_id`.pipe(
              Effect.mapError(manualUnavailable),
            );
          if (row.stage === "prepared" && claimed.length === 0)
            return yield* manualUnknown(request);
          const dispatched = yield* Effect.exit(
            dispatchTask(
              snapshot.task,
              commandId,
              messageId,
              snapshot.task.prompt,
              { _tag: "upstream", role: snapshot.role },
              threadId,
              snapshot.bareReadGrant,
            ),
          );
          const failure: Cause.Cause<unknown> | undefined =
            dispatched._tag === "Failure"
              ? dispatched.cause
              : dispatched.value._tag === "Failure"
                ? dispatched.value.cause
                : undefined;
          accepted = yield* readAccepted;
          if (!accepted) {
            // A typed refusal with no native receipt never admitted anything:
            // record it as this key's outcome so the schedule is not left running.
            // Interruptions and defects stay unknown.
            const refused =
              failure !== undefined &&
              !Cause.hasInterrupts(failure) &&
              !Cause.hasDies(failure) &&
              (snapshot.task.threadId !== null ||
                Option.isNone(
                  yield* nativeReceipts.value
                    .getByCommandId(commandId)
                    .pipe(Effect.mapError(manualUnavailable)),
                ));
            if (!refused) return yield* manualUnknown(request);
            const message = errorMessage(Cause.squash(failure));
            yield* failManual(request, input.id, row.incarnation, message, "dispatching");
            return yield* manualFailed(message);
          }
        }
      } else if (decision?._tag === "fork") {
        // Exact policy admission is durable. A retry observes it without
        // repeating a possibly external command; the policy owns its recovery.
        yield* decision.dispatch.pipe(Effect.ignore);
      }
      const receipt = {
        requestId: request.clientRequestId,
        operationId: request.id,
        stage: native
          ? ("native-accepted" as const)
          : row.stage === "skipped"
            ? ("skipped" as const)
            : ("admitted" as const),
      };
      const result = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const fresh = (yield* readManual(request))[0]!;
            if (fresh.result_json !== null)
              return yield* decodeManualResult(fresh.result_json).pipe(
                Effect.mapError(manualUnavailable),
              );
            const completedAt = yield* localNow;
            const current = yield* loadTask(input.id);
            const incarnation = (yield* sql<{
              incarnation: string;
              active_request_id: string | null;
            }>`SELECT incarnation,active_request_id FROM scheduled_task_request_incarnations WHERE task_id=${input.id}`)[0];
            if (incarnation?.incarnation !== row.incarnation)
              return yield* new OrchestratorMcpFailure({
                code: "capability_denied",
                message: "The original scheduled task was replaced.",
              });
            if (row.stage !== "skipped") {
              if (incarnation.active_request_id === request.id) {
                yield* sql`UPDATE scheduled_tasks SET run_count=run_count+1,last_run_status='succeeded',last_run_error=NULL,updated_at=${iso(completedAt)},next_run_at=${nextRunAt(current, completedAt)} WHERE task_id=${input.id}`;
                yield* sql`UPDATE scheduled_task_request_incarnations SET active_request_id=NULL WHERE task_id=${input.id} AND active_request_id=${request.id}`;
              } else
                yield* sql`UPDATE scheduled_tasks SET run_count=run_count+1 WHERE task_id=${input.id}`;
            }
            const result = {
              task: {
                ...snapshot.task,
                lastRunAt: row.started_at,
                ...(row.stage === "skipped"
                  ? {}
                  : {
                      lastRunStatus: "succeeded" as const,
                      lastRunError: null,
                      runCount: snapshot.task.runCount + 1,
                      updatedAt: iso(completedAt),
                      nextRunAt: nextRunAt(snapshot.task, completedAt),
                    }),
              },
              manualReceipt: receipt,
            };
            const encodedResult = yield* encodeManualResult(result).pipe(
              Effect.mapError(manualUnavailable),
            );
            yield* sql`UPDATE scheduled_manual_requests SET result_json=${encodedResult} WHERE request_id=${request.id}`;
            return result;
          }),
        )
        .pipe(
          Effect.mapError((error) =>
            error._tag === "OrchestratorMcpFailure" || error._tag === "ScheduledTaskError"
              ? error
              : manualUnavailable(error),
          ),
        );
      yield* notifyChanged;
      return result;
    }, Effect.scoped);

    const runLocalNow = Effect.fn("ScheduledTaskService.runLocalNow")(function* (
      input: ScheduledTaskRunNowInput,
    ) {
      const task = yield* loadTask(input.id);
      if (task.schedule.type === "webhook") {
        return yield* taskError("Webhook tasks run when their URL receives a request.", {
          taskId: input.id,
        });
      }
      return yield* runTask(task, "manual").pipe(
        Effect.mapError((cause) =>
          isScheduledTaskError(cause)
            ? cause
            : taskError("Could not run schedule task.", { taskId: input.id, cause }),
        ),
      );
    });

    const deleteForThread = Effect.fn("ScheduledTaskService.deleteForThread")(function* (
      threadId: ThreadId,
    ) {
      // Check the current binding in the transaction: an automation may have
      // been unbound or moved since thread deletion queued this cleanup.
      const { removed, cancelled } = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* sql`
            DELETE FROM scheduled_task_webhook_deliveries
            WHERE task_id IN (SELECT task_id FROM scheduled_tasks WHERE thread_id = ${threadId})
          `;
            const removed = yield* sql<{ task_id: ScheduledTaskId }>`
            DELETE FROM scheduled_tasks WHERE thread_id = ${threadId} RETURNING task_id
          `;
            // A task whose run opened this thread stays, but its outcome watch cannot read a
            // deleted thread. The deletion cancelled the run, so record that here.
            const cancelled = yield* sql`
            UPDATE scheduled_tasks
            SET last_run_error = CASE last_run_status
                  WHEN 'succeeded' THEN ${UNSUCCESSFUL_RUN_ERRORS.cancelled} ELSE last_run_error END,
                last_run_status = 'failed', last_run_queued = 0,
                next_run_at = CASE WHEN ${awaitsPreparationRetry} THEN NULL ELSE next_run_at END,
                pending_outcome_thread_id = NULL, pending_outcome_message_id = NULL
            WHERE pending_outcome_thread_id = ${threadId}
            RETURNING task_id
          `;
            return { removed, cancelled };
          }),
        )
        .pipe(
          Effect.mapError((cause) =>
            taskError("Could not delete thread's schedule tasks.", { cause }),
          ),
        );
      yield* Effect.forEach(removed, ({ task_id }) => forgetWebhookTask(task_id), {
        discard: true,
      });
      if (removed.length > 0 || cancelled.length > 0) yield* notifyChanged;
    });

    const moveThreadTasks: ScheduledTaskService["Service"]["moveThreadTasks"] = Effect.fn(
      "ScheduledTaskService.moveThreadTasks",
    )(function* (input) {
      if (input.threadIds.length === 0) return;
      const moved = yield* sql<{ task_id: ScheduledTaskId }>`
        UPDATE scheduled_tasks SET project_id = ${input.projectId}
        WHERE project_id != ${input.projectId} AND thread_id IN ${sql.in(input.threadIds)}
        RETURNING task_id
      `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not move the thread's schedule tasks.", { cause }),
        ),
      );
      if (moved.length > 0) yield* notifyChanged;
    });

    function runNow(
      input: ScheduledTaskRunNowInput,
    ): Effect.Effect<
      ScheduledTaskRunNowResult & { readonly threadId: ThreadId | null },
      ScheduledTaskError
    >;
    function runNow(
      input: ScheduledTaskRunNowInput,
      options: ManualOptions,
    ): Effect.Effect<
      ScheduledTaskRunNowResult & { readonly threadId: ThreadId | null },
      ScheduledTaskError | OrchestratorMcpFailure
    >;
    function runNow(
      input: ScheduledTaskRunNowInput,
      options?: ManualOptions,
    ): Effect.Effect<
      ScheduledTaskRunNowResult & { readonly threadId: ThreadId | null },
      ScheduledTaskError | OrchestratorMcpFailure
    > {
      if (options === undefined) return runLocalNow(input);
      // A keyed manual run's thread is the bound one, or the stable launch id it dispatched.
      return runManualNow(input, options).pipe(
        Effect.map((result) => ({
          ...result,
          threadId:
            result.manualReceipt.stage === "native-accepted"
              ? ThreadId.make(
                  result.task.threadId ?? `scheduled-manual-thread:${options.request.id}`,
                )
              : null,
        })),
      );
    }

    const rotateWebhookToken: ScheduledTaskService["Service"]["rotateWebhookToken"] = Effect.fn(
      "ScheduledTaskService.rotateWebhookToken",
    )(function* (input) {
      const task = yield* loadTask(input.id);
      if (task.schedule.type !== "webhook") {
        return yield* taskError("Only webhook tasks have a URL token.", { taskId: input.id });
      }
      const token = yield* newWebhookToken;
      const now = yield* localNow;
      // Matching created_at keeps a rotation from landing on a task deleted
      // and recreated under the same id since it was loaded.
      const updated = yield* sql<{ task_id: string }>`
          UPDATE scheduled_tasks
          SET webhook_token = ${token}, updated_at = ${iso(now)}
          WHERE task_id = ${input.id} AND created_at = ${task.createdAt}
          RETURNING task_id
        `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not rotate webhook token.", { taskId: input.id, cause }),
        ),
      );
      if (updated.length === 0) {
        return yield* taskError("Schedule task was deleted or replaced.", { taskId: input.id });
      }
      yield* notifyChanged;
      return { task: yield* loadTask(input.id) };
    });

    const deliveryHeaders = (row: WebhookDeliverySummaryRow): Readonly<Record<string, string>> =>
      Option.getOrElse(decodeHeadersJson(row.headers_json), () => ({}));
    const decodeDeliverySummary = (row: WebhookDeliverySummaryRow) => ({
      id: ScheduledTaskWebhookDeliveryId.make(row.delivery_id),
      taskId: ScheduledTaskId.make(row.task_id),
      receivedAt: row.received_at,
      method: row.method,
      contentType: deliveryHeaders(row)["content-type"] ?? null,
      bodyBytes: row.body_bytes,
      outcome: row.outcome as ScheduledTaskWebhookDeliveryOutcome,
      signatureVerified: row.signature_verified === 1,
      pendingWindow: row.outcome === "accepted" && row.pending_window === 1,
      missingFields: Option.getOrElse(decodeMissingFieldsJson(row.missing_fields_json), () => []),
      error: row.error,
    });

    const listWebhookDeliveries: ScheduledTaskService["Service"]["listWebhookDeliveries"] = (
      input,
    ) =>
      sql<WebhookDeliverySummaryRow>`
        SELECT
          d.delivery_id, d.task_id, d.received_at, d.method, d.headers_json,
          d.body_bytes, d.outcome, d.signature_verified, d.missing_fields_json, d.error,
          EXISTS (SELECT 1 FROM scheduled_task_webhook_pending p
            WHERE p.delivery_id = d.delivery_id AND p.state IN ('pending', 'dispatching')) AS pending_window
        FROM scheduled_task_webhook_deliveries d WHERE task_id = ${input.id}
        ORDER BY received_at DESC, rowid DESC
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.map((rows) => ({
          deliveries: rows
            .filter(
              (row) => input.acceptAnyOutcome === true || LEGACY_DELIVERY_OUTCOMES.has(row.outcome),
            )
            .map(decodeDeliverySummary),
        })),
        Effect.mapError((cause) =>
          taskError("Could not list webhook deliveries.", { taskId: input.id, cause }),
        ),
      );

    const getWebhookDelivery: ScheduledTaskService["Service"]["getWebhookDelivery"] = Effect.fn(
      "ScheduledTaskService.getWebhookDelivery",
    )(function* (input) {
      const rows = yield* sql<WebhookDeliveryRow>`
          SELECT d.*, EXISTS (SELECT 1 FROM scheduled_task_webhook_pending p
            WHERE p.delivery_id = d.delivery_id AND p.state IN ('pending', 'dispatching')) AS pending_window
          FROM scheduled_task_webhook_deliveries d WHERE task_id = ${input.id} AND delivery_id = ${input.deliveryId}
        `.pipe(
        NodeSqliteClient.readOnly,
        Effect.mapError((cause) =>
          taskError("Could not load webhook delivery.", { taskId: input.id, cause }),
        ),
      );
      const row = rows[0];
      if (
        row === undefined ||
        (input.acceptAnyOutcome !== true && !LEGACY_DELIVERY_OUTCOMES.has(row.outcome))
      ) {
        return yield* taskError("Webhook delivery not found.", { taskId: input.id });
      }
      return {
        delivery: {
          ...decodeDeliverySummary(row),
          query: row.query,
          headers: deliveryHeaders(row),
          body: row.body,
          bodyTruncated: row.body_truncated === 1,
          renderedPrompt: row.rendered_prompt,
        },
      };
    });

    const deliveryRequestBody = (request: WebhookTriggerRequest) => {
      const truncated = request.body.byteLength > WEBHOOK_DELIVERY_LOG_BODY_LIMIT;
      return {
        truncated,
        // Streaming decode drops a character the byte limit split, instead of ending in U+FFFD.
        body: truncated
          ? new TextDecoder().decode(request.body.subarray(0, WEBHOOK_DELIVERY_LOG_BODY_LIMIT), {
              stream: true,
            })
          : request.bodyText,
      };
    };
    const replaceDeliveryRequest = (deliveryId: string, request: WebhookTriggerRequest) => {
      const logged = deliveryRequestBody(request);
      return sql`UPDATE scheduled_task_webhook_deliveries SET
        method = ${request.method}, query = ${redactQuery(request.query)},
        headers_json = ${encodeHeadersJson(redactHeaders(request.headers))}, body = ${logged.body},
        body_bytes = ${request.body.byteLength}, body_truncated = ${logged.truncated ? 1 : 0}
        WHERE delivery_id = ${deliveryId}`.pipe(Effect.asVoid, Effect.mapError(dedupeError));
    };

    // Each suppression bucket retains its own rows, never real run history.
    const deliveryBucket = (outcome: string, error: string | undefined) =>
      outcome === "filtered"
        ? "filtered"
        : outcome === "duplicate" ||
            outcome === "coalesced" ||
            outcome === "rate_limited" ||
            error === PROMPT_TOO_LONG
          ? "dedupe"
          : "main";
    const pruneDeliveries = (
      taskId: string,
      retentionBucket: ReturnType<typeof deliveryBucket>,
    ) => {
      const rowBucket = sql.literal(`CASE WHEN outcome = 'filtered' THEN 'filtered'
        WHEN outcome IN ('duplicate', 'coalesced', 'rate_limited') OR error = 'The filled-in prompt is too long.' THEN 'dedupe'
        ELSE 'main' END`);
      return sql`
        DELETE FROM scheduled_task_webhook_deliveries
        WHERE task_id = ${taskId} AND ${rowBucket} = ${retentionBucket}
          AND delivery_id NOT IN (
            SELECT delivery_id FROM scheduled_task_webhook_deliveries
            WHERE task_id = ${taskId} AND ${rowBucket} = ${retentionBucket}
            ORDER BY received_at DESC, rowid DESC
            LIMIT ${retentionBucket === "main" ? WEBHOOK_DELIVERY_RETENTION : retentionBucket === "filtered" ? WEBHOOK_FILTERED_DELIVERY_RETENTION : WEBHOOK_DEDUPE_DELIVERY_RETENTION}
          )
      `;
    };

    const recordDelivery = (input: {
      readonly id: string;
      readonly taskId: ScheduledTaskId;
      readonly receivedAt: string;
      readonly request: WebhookTriggerRequest;
      readonly outcome: ScheduledTaskWebhookDeliveryOutcome;
      readonly signatureVerified: boolean;
      readonly missing: ReadonlyArray<string>;
      readonly renderedPrompt: string | null;
      readonly error?: string;
    }) => {
      const { truncated, body: loggedBody } = deliveryRequestBody(input.request);
      return sql
        .withTransaction(
          Effect.gen(function* () {
            // Require the task to exist so deletes cannot leave deliveries for a recreated task.
            yield* sql`
              INSERT INTO scheduled_task_webhook_deliveries (
                delivery_id, task_id, received_at, method, query, headers_json, body,
                body_bytes, body_truncated, outcome, signature_verified,
                missing_fields_json, rendered_prompt, error
              )
              SELECT
                ${input.id}, ${input.taskId}, ${input.receivedAt}, ${input.request.method},
                ${redactQuery(input.request.query)},
                ${encodeHeadersJson(redactHeaders(input.request.headers))},
                ${loggedBody},
                ${input.request.body.byteLength}, ${truncated ? 1 : 0}, ${input.outcome},
                ${input.signatureVerified ? 1 : 0}, ${encodeMissingFieldsJson(input.missing)},
                ${input.renderedPrompt === null ? null : loggedWebhookPrompt(input.renderedPrompt)},
                ${input.error ?? null}
              WHERE EXISTS (SELECT 1 FROM scheduled_tasks WHERE task_id = ${input.taskId})
              -- A held request retried after a rate limit reuses its relay
              -- delivery id; the newer attempt replaces the logged one.
              ON CONFLICT (delivery_id) DO UPDATE SET
                outcome = excluded.outcome,
                signature_verified = excluded.signature_verified,
                missing_fields_json = excluded.missing_fields_json,
                rendered_prompt = excluded.rendered_prompt,
                error = excluded.error
            `;
            yield* pruneDeliveries(input.taskId, deliveryBucket(input.outcome, input.error));
          }),
        )
        .pipe(
          Effect.mapError((cause) =>
            taskError("Could not record webhook delivery.", { taskId: input.taskId, cause }),
          ),
        );
    };

    const markDeliveryFailed = (deliveryId: string, message: string) =>
      sql
        .withTransaction(
          Effect.gen(function* () {
            const [updated] = yield* sql<{ task_id: string }>`
              UPDATE scheduled_task_webhook_deliveries
              SET outcome = 'dispatch_failed', error = ${message}
              WHERE delivery_id = ${deliveryId}
              RETURNING task_id
            `;
            // An oversized prompt moves the row into the suppression bucket.
            if (updated !== undefined)
              yield* pruneDeliveries(updated.task_id, deliveryBucket("dispatch_failed", message));
          }),
        )
        .pipe(Effect.ignore);

    /** Sliding one-minute window for deliveries that can start work. */
    const takeRateSlot = (
      id: ScheduledTaskId,
      nowMs: number,
      rateWindows = webhookRateWindows,
      reservation = { at: nowMs },
    ) =>
      Ref.modify(
        rateWindows,
        (
          windows,
        ): readonly [
          "allowed" | "first_rejected" | "rejected",
          ReadonlyMap<ScheduledTaskId, RateWindow>,
        ] => {
          const current = windows.get(id);
          const recent = (current?.accepted ?? []).filter((entry) => nowMs - entry.at < 60_000);
          if (recent.length >= WEBHOOK_RATE_LIMIT_PER_MINUTE) {
            const first = current?.rejectedLogged !== true;
            return [
              first ? "first_rejected" : "rejected",
              new Map(windows).set(id, { accepted: recent, rejectedLogged: true }),
            ];
          }
          return [
            "allowed",
            new Map(windows).set(id, { accepted: [...recent, reservation], rejectedLogged: false }),
          ];
        },
      );

    const takeDedupeLogSlot = (id: ScheduledTaskId, nowMs: number) =>
      Ref.modify(webhookDedupeLogWindows, (windows) => {
        const recent = (windows.get(id) ?? []).filter((at) => nowMs - at < 60_000);
        return recent.length >= WEBHOOK_DEDUPE_LOG_PER_MINUTE
          ? ([false, windows] as const)
          : ([true, new Map(windows).set(id, [...recent, nowMs])] as const);
      });
    const releaseReplay = (deliveryId: string) =>
      releaseWebhookReplay(deliveryId).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.mapError(dedupeError),
      );
    /** Sliding one-minute window of filtered requests written to the delivery log. */
    const takeFilteredLogSlot = (id: ScheduledTaskId, nowMs: number) =>
      Ref.modify(
        webhookFilteredLogWindows,
        (windows): readonly [boolean, ReadonlyMap<ScheduledTaskId, ReadonlyArray<number>>] => {
          const recent = (windows.get(id) ?? []).filter((at) => nowMs - at < 60_000);
          return recent.length >= WEBHOOK_FILTERED_LOG_PER_MINUTE
            ? [false, windows]
            : [true, new Map(windows).set(id, [...recent, nowMs])];
        },
      );

    const webhookPermit = Effect.fn("ScheduledTaskService.webhookPermit")(function* (
      id: ScheduledTaskId,
    ) {
      const existing = (yield* Ref.get(webhookPermits)).get(id);
      if (existing !== undefined) return existing;
      const created = yield* Semaphore.make(1);
      return yield* Ref.modify(webhookPermits, (permits) => {
        const raced = permits.get(id);
        return raced === undefined
          ? [created, new Map(permits).set(id, created)]
          : [raced, permits];
      });
    });

    const releaseFailedDelivery = Effect.fn("ScheduledTaskService.releaseFailedDelivery")(
      function* (deliveryId: string) {
        yield* releaseReplay(deliveryId);
        yield* sql`DELETE FROM scheduled_task_webhook_relay_deliveries WHERE relay_delivery_id IN (
          SELECT substr(value, ${"delivery:relay:".length + 1}) FROM scheduled_task_webhook_pending, json_each(delivery_ids_json)
          WHERE delivery_id = ${deliveryId} AND value LIKE 'delivery:relay:%'
        )`.pipe(Effect.mapError(dedupeError));
        if (deliveryId.startsWith("delivery:relay:"))
          yield* sql`DELETE FROM scheduled_task_webhook_relay_deliveries WHERE relay_delivery_id = ${deliveryId.slice("delivery:relay:".length)}`.pipe(
            Effect.mapError(dedupeError),
          );
      },
      (effect) => sql.withTransaction(effect).pipe(Effect.mapError(dedupeError)),
    );

    const runWebhookDelivery = Effect.fn("ScheduledTaskService.runWebhookDelivery")(function* (
      task: ScheduledTask,
      deliveryId: string,
      prompt: string,
    ) {
      const runOutcome = (outcome: "started" | "skipped" | "failed") =>
        Effect.all([
          Effect.annotateCurrentSpan({ "scheduled_task.webhook.run_outcome": outcome }),
          Metrics.increment(Metrics.webhookRunsTotal, { outcome }),
        ]);
      const dispatched = yield* Ref.make(false);
      return yield* runTask(task, "webhook", { deliveryId, prompt, dispatched }).pipe(
        Effect.flatMap(({ dispatchFailed }) =>
          dispatchFailed
            ? runOutcome("failed").pipe(
                Effect.andThen(markDeliveryFailed(deliveryId, "The run failed to start.")),
                Effect.andThen(releaseFailedDelivery(deliveryId)),
              )
            : runOutcome("started"),
        ),
        Effect.catchTags({
          WebhookDeliverySkipped: (skipped) =>
            runOutcome("skipped").pipe(
              Effect.andThen(markDeliveryFailed(deliveryId, skipped.reason)),
              Effect.andThen(releaseFailedDelivery(deliveryId)),
            ),
        }),
        Effect.as(true),
        // Dispatch success owns the replay key even if later bookkeeping fails.
        Effect.catchCause((cause) =>
          Effect.gen(function* () {
            const started = yield* Ref.get(dispatched);
            yield* Effect.logWarning("Webhook dispatch failed", { taskId: task.id, cause });
            yield* runOutcome(started ? "started" : "failed");
            yield* markDeliveryFailed(
              deliveryId,
              started
                ? "The run started, but completion could not be recorded."
                : "The run failed to start.",
            );
            if (!started) {
              yield* sql
                .withTransaction(
                  Effect.gen(function* () {
                    const counted =
                      yield* sql`UPDATE scheduled_task_webhook_pending SET state = 'failed'
                WHERE delivery_id = ${deliveryId} AND state = 'running' RETURNING delivery_id`;
                    if (counted.length > 0)
                      yield* sql`UPDATE scheduled_tasks SET run_count = run_count + 1
                WHERE task_id = ${task.id} AND created_at = ${task.createdAt}`;
                  }),
                )
                .pipe(Effect.mapError(dedupeError));
              yield* releaseFailedDelivery(deliveryId);
            }
            // Pending windows retry the same command id to finish bookkeeping.
            return !started;
          }),
        ),
      );
    });

    // Delivery attributes belong to the enclosing triggerWebhook span.
    const observeDelivery = Effect.fnUntraced(function* (
      request: WebhookTriggerRequest,
      outcome: WebhookDeliveryOutcome,
      receivedAt: DateTime.DateTime | undefined,
      now: DateTime.DateTime | undefined,
    ) {
      const source = request.relayDeliveryId === undefined ? "direct" : "relay";
      yield* Effect.annotateCurrentSpan({
        "scheduled_task.webhook.outcome": outcome,
        "scheduled_task.webhook.source": source,
      });
      yield* Metrics.increment(Metrics.webhookDeliveriesTotal, { outcome, source });
      if (request.receivedAt !== undefined && receivedAt !== undefined && now !== undefined) {
        const heldMs = Math.max(
          0,
          DateTime.toEpochMillis(now) - DateTime.toEpochMillis(receivedAt),
        );
        yield* Effect.annotateCurrentSpan({ "scheduled_task.webhook.held_ms": heldMs });
        yield* Metric.update(Metrics.webhookHeldDelay, Duration.millis(heldMs));
      }
    });

    const triggerWebhook: ScheduledTaskService["Service"]["triggerWebhook"] = (request) =>
      triggerWebhookUnobserved(request).pipe(
        // Accepted deliveries may have queued a coalescing window.
        Effect.ensuring(pendingWebhooks.invalidate),
        Effect.tapError(() => observeDelivery(request, "error", undefined, undefined)),
        Metrics.withMetrics({ timer: Metrics.webhookDeliveryDuration }),
        Effect.withSpan("ScheduledTaskService.triggerWebhook", {
          attributes: {
            "scheduled_task.webhook.method": request.method,
            "scheduled_task.webhook.body_bytes": request.body.byteLength,
            "scheduled_task.webhook.source":
              request.relayDeliveryId === undefined ? "direct" : "relay",
          },
        }),
      );

    // triggerWebhook owns the operation span and its task-id annotation.
    const triggerWebhookUnobserved = Effect.fnUntraced(function* (request: WebhookTriggerRequest) {
      // Refused before any lookup or log, so a blocked hook neither runs nor records a delivery.
      if (webhookPolicyBlock !== undefined) {
        return yield* observeDelivery(request, "blocked_by_policy", undefined, undefined).pipe(
          Effect.as({ _tag: "blocked_by_policy" as const }),
        );
      }
      const taskId = decodeTaskId(request.hookId);
      const notFound = observeDelivery(request, "not_found", undefined, undefined).pipe(
        Effect.as({ _tag: "not_found" as const }),
      );
      if (Option.isNone(taskId)) return yield* notFound;
      const rows = yield* getRows(taskId.value).pipe(
        Effect.mapError((cause) =>
          taskError("Could not load schedule task.", { taskId: taskId.value, cause }),
        ),
      );
      const row = rows[0];
      // A wrong token is indistinguishable from an unknown hook, so the URL
      // does not reveal which hooks exist.
      if (
        row === undefined ||
        row.webhook_token === null ||
        !(yield* constantTimeEquals(request.token, row.webhook_token).pipe(
          Effect.provideService(Digest.Digest, digest),
        ))
      ) {
        return yield* notFound;
      }
      const task = yield* decodeRow(row);
      yield* Effect.annotateCurrentSpan({ "scheduled_task.id": task.id });
      const schedule = task.schedule;
      if (schedule.type !== "webhook") return yield* notFound;

      const now = yield* localNow;
      // Anyone can reach the tunnel directly and set the relay's header, so
      // a receive time is never later than now: a future one would pin the
      // delivery in the log and slip past the task's max age.
      const receivedAt =
        request.receivedAt === undefined
          ? now
          : DateTime.min(
              Option.getOrElse(DateTime.make(request.receivedAt), () => now),
              now,
            );
      const observe = (outcome: WebhookDeliveryOutcome) =>
        observeDelivery(request, outcome, receivedAt, now);
      const deliveryId = ScheduledTaskWebhookDeliveryId.make(
        request.relayDeliveryId === undefined
          ? `delivery:${yield* random
              .uuidV4()
              .pipe(
                Effect.mapError((cause) => taskError("Could not generate delivery id.", { cause })),
              )}`
          : `delivery:relay:${request.relayDeliveryId}`,
      );
      // Claimed in its own table, kept longer than the relay holds a request,
      // because the delivery log is trimmed. A rate-limited delivery stays
      // held on the relay, so it must give up its claim or the next pass
      // would treat it as already delivered.
      let claimAcquired = false;
      const releaseClaim = <A>(result: A) =>
        !claimAcquired || request.relayDeliveryId === undefined
          ? Effect.succeed(result)
          : sql`
                DELETE FROM scheduled_task_webhook_relay_deliveries
                WHERE relay_delivery_id = ${request.relayDeliveryId}
              `.pipe(Effect.ignore, Effect.as(result));
      // From the claim until the run is forked nothing may interrupt: a
      // request dropped in between (the relay hangs up after its timeout)
      // would leave a claimed delivery that never runs, or a queue slot that
      // is never released.
      return yield* Effect.uninterruptible(
        Effect.gen(function* () {
          if (request.relayDeliveryId !== undefined) {
            const claimed = yield* sql<{ relay_delivery_id: string }>`
                INSERT INTO scheduled_task_webhook_relay_deliveries
                  (relay_delivery_id, task_id, seen_at)
                VALUES (${request.relayDeliveryId}, ${task.id}, ${iso(now)})
                ON CONFLICT (relay_delivery_id) DO NOTHING
                RETURNING relay_delivery_id
              `.pipe(
              Effect.mapError((cause) =>
                taskError("Could not record webhook delivery.", { taskId: task.id, cause }),
              ),
            );
            if (claimed.length === 0) {
              yield* observe("duplicate");
              return { _tag: "accepted" as const, deliveryId, outcome: "duplicate" as const };
            }
            claimAcquired = true;
            yield* sql`
                DELETE FROM scheduled_task_webhook_relay_deliveries
                WHERE seen_at < ${iso(DateTime.subtract(now, { hours: 48 }))}
              `.pipe(Effect.ignore);
          }
          const log = (
            outcome: ScheduledTaskWebhookDeliveryOutcome,
            details: {
              readonly signatureVerified?: boolean;
              readonly missing?: ReadonlyArray<string>;
              readonly renderedPrompt?: string;
              readonly error?: string;
            } = {},
          ) =>
            recordDelivery({
              id: deliveryId,
              taskId: task.id,
              receivedAt: iso(receivedAt),
              request,
              outcome,
              signatureVerified: details.signatureVerified ?? false,
              missing: details.missing ?? [],
              renderedPrompt: details.renderedPrompt ?? null,
              ...(details.error === undefined ? {} : { error: details.error }),
            });

          // Reject floods before signature work or rejection-log writes; valid
          // deliveries give this reservation back once validation succeeds.
          const rejectionReservation = { at: DateTime.toEpochMillis(now) };
          const rejectionSlot = yield* takeRateSlot(
            task.id,
            DateTime.toEpochMillis(now),
            webhookRejectedRateWindows,
            rejectionReservation,
          );
          if (rejectionSlot !== "allowed") {
            if (rejectionSlot === "first_rejected") yield* log("rate_limited");
            yield* observe("rate_limited");
            return yield* releaseClaim({ _tag: "rate_limited", outcome: "rate_limited" } as const);
          }
          if (!task.enabled) {
            yield* log("disabled");
            yield* observe("disabled");
            return { _tag: "disabled" as const };
          }
          const signature = schedule.signature;
          if (signature !== null) {
            const verified =
              row.webhook_secret !== null &&
              (yield* verifyWebhookSignature({
                signature,
                secret: row.webhook_secret,
                headers: request.headers,
                body: request.body,
              }).pipe(Effect.provideService(Mac.Mac, mac)));
            if (!verified) {
              yield* log("rejected_signature");
              yield* observe("rejected_signature");
              return { _tag: "rejected_signature" as const };
            }
          }
          const maxAgeMinutes = schedule.maxDeliveryAgeMinutes ?? null;
          if (
            maxAgeMinutes !== null &&
            DateTime.toEpochMillis(now) - DateTime.toEpochMillis(receivedAt) >
              maxAgeMinutes * 60_000
          ) {
            yield* log("expired", { signatureVerified: signature !== null });
            yield* observe("expired");
            return { _tag: "expired" as const };
          }

          const refundRejectionSlot = Ref.update(webhookRejectedRateWindows, (windows) => {
            const current = windows.get(task.id);
            if (current === undefined) return windows;
            return new Map(windows).set(task.id, {
              ...current,
              accepted: current.accepted.filter((entry) => entry !== rejectionReservation),
            });
          });

          const failedFilter = findFailedWebhookFilter(schedule.filters ?? [], request);
          if (failedFilter !== null) {
            if (yield* takeFilteredLogSlot(task.id, DateTime.toEpochMillis(now))) {
              yield* log("filtered", {
                signatureVerified: signature !== null,
                error: describeFailedWebhookFilter(failedFilter),
              });
            }
            yield* refundRejectionSlot;
            yield* observe("filtered");
            return yield* releaseClaim({
              _tag: "accepted" as const,
              deliveryId,
              outcome: "filtered" as const,
            });
          }

          const runWindow = (yield* Ref.get(webhookRateWindows)).get(task.id);
          if (
            schedule.dedupe === undefined &&
            (runWindow?.accepted.filter((entry) => DateTime.toEpochMillis(now) - entry.at < 60_000)
              .length ?? 0) >= WEBHOOK_RATE_LIMIT_PER_MINUTE
          ) {
            if ((yield* takeRateSlot(task.id, DateTime.toEpochMillis(now))) === "first_rejected")
              yield* log("rate_limited");
            yield* observe("rate_limited");
            return yield* releaseClaim({ _tag: "rate_limited", outcome: "rate_limited" } as const);
          }
          const reserve = takeRateSlot(task.id, DateTime.toEpochMillis(now)).pipe(
            Effect.flatMap((slot) => (slot === "allowed" ? Effect.void : Effect.fail(slot))),
          );
          const queueKey = `${task.id}\u0000${task.createdAt}`;
          const checkCapacity = Effect.gen(function* () {
            const [row] = yield* sql<{
              count: number;
            }>`SELECT COUNT(*) AS count FROM scheduled_task_webhook_pending
              WHERE task_id = ${task.id} AND state IN ('pending', 'dispatching', 'running')`;
            if (
              (row?.count ?? 0) + ((yield* Ref.get(webhookQueued)).get(queueKey) ?? 0) >=
              WEBHOOK_MAX_QUEUED_PER_TASK
            )
              return yield* Effect.fail("queue_full" as const);
          }).pipe(
            Effect.mapError((cause) => (cause === "queue_full" ? cause : dedupeError(cause))),
          );
          const admit = <A, E>(effect: Effect.Effect<A, E>) =>
            sql.withTransaction(effect).pipe(
              Effect.catch((cause) =>
                cause === "first_rejected" || cause === "rejected" || cause === "queue_full"
                  ? Effect.succeed({
                      outcome:
                        cause === "queue_full"
                          ? ("queue_full" as const)
                          : ("rate_limited" as const),
                      log: cause === "first_rejected",
                    })
                  : Effect.fail(isScheduledTaskError(cause) ? cause : dedupeError(cause)),
              ),
            );
          const deduped =
            schedule.dedupe === undefined
              ? "run"
              : yield* admit(
                  Effect.gen(function* () {
                    const outcome = yield* acceptWebhookDedupe(
                      task,
                      request,
                      deliveryId,
                      DateTime.toEpochMillis(now),
                      reserve,
                      takeDedupeLogSlot(task.id, DateTime.toEpochMillis(now)),
                      checkCapacity,
                      (ownerId) => replaceDeliveryRequest(ownerId, request),
                    ).pipe(Effect.provideService(SqlClient.SqlClient, sql));
                    if (
                      outcome === "pending" ||
                      outcome === "coalesced" ||
                      (outcome === "duplicate" &&
                        (yield* takeDedupeLogSlot(task.id, DateTime.toEpochMillis(now))))
                    )
                      yield* log(outcome === "pending" ? "accepted" : outcome, {
                        signatureVerified: signature !== null,
                      });
                    return outcome;
                  }),
                );
          if (typeof deduped !== "string") {
            yield* refundRejectionSlot;
            if (deduped.log) yield* log("rate_limited");
            yield* observe(deduped.outcome);
            return yield* releaseClaim({ _tag: "rate_limited", outcome: deduped.outcome } as const);
          }
          if (deduped !== "run") {
            if (deduped !== "coalesced" && deduped !== "coalesced_unlogged")
              yield* refundRejectionSlot;
            const outcome =
              deduped === "pending"
                ? "accepted"
                : deduped === "coalesced_unlogged"
                  ? "coalesced"
                  : deduped;
            yield* observe(outcome);
            if (deduped === "duplicate")
              return yield* releaseClaim({ _tag: "accepted", deliveryId, outcome } as const);
            claimAcquired = false;
            return { _tag: "accepted", deliveryId, outcome } as const;
          }
          const frameId = yield* random.randomBytes(6).pipe(
            Effect.map((bytes) => Buffer.from(bytes).toString("hex")),
            Effect.mapError((cause) => taskError("Could not generate frame id.", { cause })),
          );
          const rendered = renderWebhookPrompt(task.prompt, request, frameId);
          if (rendered.prompt.trim().length > PROVIDER_SEND_TURN_MAX_INPUT_CHARS) {
            yield* log("dispatch_failed", {
              signatureVerified: signature !== null,
              missing: rendered.missing,
              renderedPrompt: rendered.prompt,
              error: PROMPT_TOO_LONG,
            });
            yield* releaseReplay(deliveryId);
            yield* observe("prompt_too_long");
            return yield* releaseClaim({
              _tag: "accepted" as const,
              deliveryId,
              outcome: "prompt_too_long" as const,
            });
          }
          // Bound the deliveries one task holds, so steady traffic to a stuck
          // task cannot pile up parked fibers.
          yield* refundRejectionSlot;
          let queueReserved = false;
          const release = Effect.suspend(() => {
            if (!queueReserved) return Effect.void;
            queueReserved = false;
            return Ref.update(webhookQueued, (counts) => {
              const next = new Map(counts);
              const count = (next.get(queueKey) ?? 1) - 1;
              if (count <= 0) next.delete(queueKey);
              else next.set(queueKey, count);
              return next;
            });
          });
          // Serialize immediate reservations with persisted window admission.
          const reserveImmediate = Effect.gen(function* () {
            yield* checkCapacity;
            yield* reserve;
            yield* Ref.update(webhookQueued, (counts) =>
              new Map(counts).set(queueKey, (counts.get(queueKey) ?? 0) + 1),
            );
            queueReserved = true;
          });
          const admitted = yield* admit(
            Effect.gen(function* () {
              const outcome = yield* acceptImmediateWebhookDedupe(
                task,
                request,
                deliveryId,
                DateTime.toEpochMillis(now),
                reserveImmediate,
              ).pipe(Effect.provideService(SqlClient.SqlClient, sql));
              if (outcome === "duplicate") {
                if (yield* takeDedupeLogSlot(task.id, DateTime.toEpochMillis(now)))
                  yield* log("duplicate", { signatureVerified: signature !== null });
              } else
                yield* log("accepted", {
                  signatureVerified: signature !== null,
                  missing: rendered.missing,
                  renderedPrompt: rendered.prompt,
                });
              return outcome;
            }),
          ).pipe(Effect.onError(() => release));
          if (typeof admitted !== "string") {
            yield* release;
            if (admitted.log) yield* log("rate_limited");
            yield* observe(admitted.outcome);
            return yield* releaseClaim({
              _tag: "rate_limited",
              outcome: admitted.outcome,
            } as const);
          }
          if (admitted === "duplicate") {
            yield* release;
            yield* observe("duplicate");
            return yield* releaseClaim({
              _tag: "accepted",
              deliveryId,
              outcome: "duplicate",
            } as const);
          }
          yield* observe("accepted");
          const permit = yield* webhookPermit(task.id);
          yield* runWebhookDelivery(task, deliveryId, rendered.prompt).pipe(
            permit.withPermits(1),
            Effect.ensuring(release),
            // A relay-delivered webhook is traced to the relay; the run it starts is local work
            // whose spans carry workspace paths.
            withLocalTracing,
            Effect.forkIn(serviceScope),
          );
          // Dispatch owns the accepted delivery now; retries must keep its claim.
          claimAcquired = false;
          return { _tag: "accepted" as const, deliveryId, outcome: "accepted" as const };
        }).pipe(
          Effect.onError(() =>
            Effect.all([
              releaseClaim(undefined),
              (request.relayDeliveryId === undefined || claimAcquired
                ? releaseReplay(deliveryId)
                : Effect.void
              ).pipe(Effect.ignore),
            ]),
          ),
        ),
      );
    });

    const dispatchPending = Effect.fn("ScheduledTaskService.dispatchPendingWebhooks", {
      attributes: routineSpan,
    })(function* () {
      const now = yield* Clock.currentTimeMillis;
      if (yield* pendingWebhooks.isIdle(now)) return;
      const readVersion = yield* pendingWebhooks.version;
      yield* sql`UPDATE scheduled_task_webhook_pending SET state = 'dispatching' WHERE state = 'pending' AND due_at <= ${now}`;
      const tasks = yield* sql<{ task_id: ScheduledTaskId }>`
        SELECT DISTINCT task_id FROM scheduled_task_webhook_pending WHERE state IN ('dispatching', 'running', 'completed', 'failed')
      `.pipe(NodeSqliteClient.readOnly);
      // Workers can leave rows behind to retry, so keep polling while any are claimed.
      if (tasks.length === 0) {
        const [next] = yield* sql<{ due_at: number | null }>`
          SELECT MIN(due_at) AS due_at FROM scheduled_task_webhook_pending WHERE state = 'pending'
        `.pipe(NodeSqliteClient.readOnly);
        yield* pendingWebhooks.record(readVersion, next?.due_at ?? Infinity, now);
      }
      yield* Effect.forEach(
        tasks,
        ({ task_id: taskId }) => {
          // One worker per task waits on its permit, then drains persisted rows in order.
          // Other tasks remain independent and ticks never reload an active task's payloads.
          const dispatch = Effect.gen(function* () {
            while (true) {
              const [entry] = yield* sql<{
                delivery_id: string;
                task_json: string;
                request_json: string;
                state: string;
              }>`
              SELECT delivery_id, task_json, request_json, state FROM scheduled_task_webhook_pending
              WHERE task_id = ${taskId} AND state IN ('dispatching', 'running', 'completed', 'failed') ORDER BY due_at, rowid LIMIT 1
            `.pipe(NodeSqliteClient.readOnly);
              if (entry === undefined) return;
              const remove = sql`DELETE FROM scheduled_task_webhook_pending WHERE delivery_id = ${entry.delivery_id}`;
              if (entry.state === "completed" || entry.state === "failed") {
                if (entry.state === "failed") {
                  yield* markDeliveryFailed(entry.delivery_id, "The run failed to start.");
                  yield* releaseFailedDelivery(entry.delivery_id);
                }
                yield* remove;
                continue;
              }
              // An accepted command belongs to its original thread, even if the task was rebound.
              // Finish its bookkeeping before parsing or dispatching the pending request again.
              if (entry.state === "running") {
                const fireKey = `${taskId}:webhook:${entry.delivery_id}`;
                const [receipt] = yield* webhookReceipt(`scheduled-task:${fireKey}`).pipe(
                  NodeSqliteClient.readOnly,
                );
                if (receipt !== undefined) {
                  const threadId = receipt.aggregate_id;
                  const messageId = MessageId.make(`scheduled-task-message:${fireKey}`);
                  const [recorded] = yield* sql.withTransaction(
                    Effect.gen(function* () {
                      // Count each running window once, even when a newer run owns the outcome.
                      const counted = yield* sql`
                        UPDATE scheduled_tasks SET run_count = run_count + 1
                        WHERE task_id = ${taskId} AND EXISTS (
                          SELECT 1 FROM scheduled_task_webhook_pending
                          WHERE delivery_id = ${entry.delivery_id} AND state = 'running'
                        ) RETURNING task_id
                      `;
                      if (counted.length === 0) return [];
                      yield* sql`UPDATE scheduled_task_webhook_deliveries SET outcome = 'accepted', error = NULL
                      WHERE delivery_id = ${entry.delivery_id}`;
                      const latest = yield* sql<{ last_run_at: string }>`
                        UPDATE scheduled_tasks SET last_run_status = 'succeeded', last_run_error = NULL,
                          thread_id = ${recoveredWebhookThread}, pending_outcome_thread_id = ${threadId},
                          pending_outcome_message_id = ${messageId}
                        WHERE task_id = ${taskId} AND last_run_webhook_delivery_id = ${entry.delivery_id}
                        RETURNING last_run_at
                      `;
                      yield* remove;
                      return latest;
                    }),
                  );
                  yield* notifyChanged;
                  if (recorded !== undefined) {
                    yield* watchRunOutcome(taskId, recorded.last_run_at, threadId, messageId);
                  }
                  continue;
                }
              }
              const prepared = yield* Effect.gen(function* () {
                // A running row was already sent, so recovery keeps the prompt it was sent with.
                const current = entry.state === "dispatching" ? yield* findTask(taskId) : null;
                const snapshot = yield* decodePendingTask(entry.task_json);
                // The snapshot keeps the identity runTask checks; the prompt is the one saved now.
                const task =
                  current?.createdAt === snapshot.createdAt && current.prompt !== snapshot.prompt
                    ? { ...snapshot, prompt: current.prompt }
                    : snapshot;
                const request = yield* decodePendingRequest(entry.request_json);
                const frameId = Buffer.from(yield* random.randomBytes(6)).toString("hex");
                return {
                  task,
                  taskJson: task === snapshot ? null : yield* encodePendingTask(task),
                  rendered: renderWebhookPrompt(task.prompt, request, frameId),
                };
              }).pipe(Effect.exit);
              if (Exit.isFailure(prepared)) {
                if (Cause.hasInterruptsOnly(prepared.cause))
                  return yield* Effect.failCause(prepared.cause);
                yield* markDeliveryFailed(
                  entry.delivery_id,
                  "The pending webhook payload could not be prepared.",
                );
                yield* releaseFailedDelivery(entry.delivery_id);
                yield* remove;
                continue;
              }
              const { task, taskJson, rendered } = prepared.value;
              if (rendered.prompt.trim().length > PROVIDER_SEND_TURN_MAX_INPUT_CHARS) {
                yield* markDeliveryFailed(entry.delivery_id, PROMPT_TOO_LONG);
                yield* releaseFailedDelivery(entry.delivery_id);
              } else {
                if (taskJson !== null)
                  yield* sql`UPDATE scheduled_task_webhook_pending SET task_json = ${taskJson} WHERE delivery_id = ${entry.delivery_id}`;
                yield* sql`UPDATE scheduled_task_webhook_deliveries SET outcome = 'accepted', error = NULL, rendered_prompt = ${loggedWebhookPrompt(rendered.prompt)}, missing_fields_json = ${encodeMissingFieldsJson(rendered.missing)} WHERE delivery_id = ${entry.delivery_id}`;
                if (!(yield* runWebhookDelivery(task, entry.delivery_id, rendered.prompt))) return;
              }
              yield* remove;
            }
          });
          // The worker owns its reservation, so an interrupt anywhere still releases it.
          return Effect.acquireUseRelease(
            Ref.modify(pendingInFlight, (active) =>
              active.has(taskId)
                ? ([false, active] as const)
                : ([true, new Set(active).add(taskId)] as const),
            ),
            (reserved) =>
              reserved
                ? webhookPermit(taskId).pipe(
                    Effect.flatMap((permit) => dispatch.pipe(permit.withPermits(1))),
                    Effect.catch((cause) =>
                      Effect.logWarning("Pending webhook dispatch failed", { cause }),
                    ),
                    Effect.withSpan("ScheduledTaskService.dispatchPendingWebhook", {
                      root: true,
                    }),
                  )
                : Effect.void,
            (reserved) =>
              reserved
                ? Ref.update(pendingInFlight, (active) => {
                    const next = new Set(active);
                    next.delete(taskId);
                    return next;
                  })
                : Effect.void,
          ).pipe(Effect.forkIn(serviceScope));
        },
        { discard: true },
      );
    });
    yield* scheduler.register("webhook-coalescing", dispatchPending());

    return ScheduledTaskService.of({
      mutationAcceptance: Effect.fn("ScheduledTaskService.mutationAcceptance")((request) =>
        MutationReceipts.acceptance(request).pipe(Effect.provideService(SqlClient.SqlClient, sql)),
      ),
      mutationReceipt: Effect.fn("ScheduledTaskService.mutationReceipt")((request) =>
        MutationReceipts.confirmed(request).pipe(Effect.provideService(SqlClient.SqlClient, sql)),
      ),
      list,
      find: findTask,
      findSettled,
      subscribeList,
      streamChanges: Stream.fromPubSub(changesPubSub),
      upsert,
      setEnabled,
      delete: deleteTask,
      deleteForThread,
      moveThreadTasks,
      runNow,
      rotateWebhookToken,
      listWebhookDeliveries,
      getWebhookDelivery,
      triggerWebhook,
    });
  }),
);
