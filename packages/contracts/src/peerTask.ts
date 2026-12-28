import * as Schema from "effect/Schema";
import {
  CommandId,
  EnvironmentId,
  ForwardCompatibleOptional,
  ThreadId,
  RunId,
  EventId,
  NodeId,
  NonNegativeInt,
  IsoDateTime,
  RuntimeRequestId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import {
  ProviderUserInputAnswers,
  ProviderApprovalDecision,
  ProviderApprovalOption,
  ProviderRequestKind,
} from "./providerPolicy.ts";
import { UserInputQuestion } from "./providerRuntime.ts";
import { ExecutionPurposeScope } from "./executionPurpose.ts";

export const PeerReturnPair = Schema.Struct({
  parentEnvironmentId: EnvironmentId,
  parentThreadId: ThreadId,
  taskId: NodeId,
  childEnvironmentId: EnvironmentId,
  childThreadId: ThreadId,
  childRunId: Schema.NullOr(RunId),
});
export type PeerReturnPair = typeof PeerReturnPair.Type;

/** Qualified provenance never occupies a local child/transfer lookup field. */
export const PeerTaskResult = Schema.Struct({
  environmentId: EnvironmentId,
  threadId: ThreadId,
  runId: RunId,
  purposeScope: Schema.optional(ExecutionPurposeScope),
  eventId: EventId,
  sequence: NonNegativeInt,
  status: Schema.Literals(["completed", "failed", "cancelled", "interrupted"]),
  text: Schema.String,
  truncated: Schema.Boolean,
});
export type PeerTaskResult = typeof PeerTaskResult.Type;
const PeerTaskStopExecutionState = Schema.Literals(["pending", "failed", "settled", "unknown"]);
const STRICT_ISO_DATETIME_RE =
  /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|([+-])(\d{2}):(\d{2}))$/;

function daysInGregorianMonth(year: number, month: number): number {
  if (month === 2) {
    const isLeap = (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
    return isLeap ? 29 : 28;
  }
  return month === 4 || month === 6 || month === 9 || month === 11 ? 30 : 31;
}

export function isStrictIsoDateTime(value: unknown): value is IsoDateTime {
  if (typeof value !== "string") return false;
  const match = STRICT_ISO_DATETIME_RE.exec(value);
  if (match === null) return false;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  if (year < 1970 || year > 2100) return false;
  if (month < 1 || month > 12) return false;
  if (day < 1 || day > daysInGregorianMonth(year, month)) return false;
  if (hour > 23 || minute > 59 || second > 59) return false;
  if (match[9] !== undefined) {
    const offsetHours = Number(match[10]);
    const offsetMinutes = Number(match[11]);
    if (offsetHours > 23 || offsetMinutes > 59) return false;
  }
  const parsedMs = Date.parse(value);
  return Number.isFinite(parsedMs) && parsedMs >= 0 && parsedMs <= Date.UTC(2100, 0, 1);
}

const StrictIsoDateTime = Schema.String.check(
  Schema.makeFilter(isStrictIsoDateTime, {
    identifier: "StrictIsoDateTime",
    title: "StrictIsoDateTime",
    description: "An ISO-8601 timestamp with explicit timezone between 1970 and 2100",
  }),
);

export const PeerTaskSnapshotRequest = Schema.Struct({
  environmentId: EnvironmentId,
  threadId: ThreadId,
  requestId: RuntimeRequestId,
  revision: NonNegativeInt,
  kind: Schema.String,
  responseType: Schema.String,
  detail: Schema.optional(Schema.String.check(Schema.isMaxLength(4096))),
  route: Schema.optional(
    Schema.Array(Schema.Struct({ environmentId: EnvironmentId, threadId: ThreadId })),
  ),
  firstObservedAt: ForwardCompatibleOptional(StrictIsoDateTime),
});
export type PeerTaskSnapshotRequest = typeof PeerTaskSnapshotRequest.Type;
export const PeerTaskSnapshot = Schema.Struct({
  sequence: NonNegativeInt,
  observedAt: IsoDateTime,
  title: Schema.String,
  workState: Schema.Literals(["working", "waiting_for_children", "result_available"]),
  pendingChildren: NonNegativeInt,
  queuedRuns: NonNegativeInt,
  recoveryWaiting: Schema.Boolean,
  incomplete: Schema.Boolean,
  executionSettled: Schema.Boolean,
  stopExecution: Schema.optional(
    Schema.Struct({
      commandId: CommandId,
      state: PeerTaskStopExecutionState,
    }),
  ),
  pendingQuestions: NonNegativeInt,
  requestCount: NonNegativeInt,
  requests: Schema.Array(PeerTaskSnapshotRequest),
});
export type PeerTaskSnapshot = typeof PeerTaskSnapshot.Type;

export function mergeRemoteSnapshotFirstObservedAt(
  previous: PeerTaskSnapshot | undefined,
  next: PeerTaskSnapshot,
  observedAtByParent: IsoDateTime,
): PeerTaskSnapshot {
  if (next.requests.length === 0) return next;
  const previousByKey = new Map<string, IsoDateTime>();
  for (const request of previous?.requests ?? []) {
    const existing = isStrictIsoDateTime(request.firstObservedAt)
      ? request.firstObservedAt
      : isStrictIsoDateTime(previous?.observedAt)
        ? previous.observedAt
        : undefined;
    if (existing !== undefined) {
      previousByKey.set(
        `${request.environmentId}\u0000${request.threadId}\u0000${request.requestId}`,
        existing,
      );
    }
  }
  const parentStamp = isStrictIsoDateTime(observedAtByParent) ? observedAtByParent : undefined;
  return {
    ...next,
    requests: next.requests.map((request) => {
      const key = `${request.environmentId}\u0000${request.threadId}\u0000${request.requestId}`;
      const { firstObservedAt: _inboundIgnored, ...rest } = request;
      const firstObservedAt = previousByKey.get(key) ?? parentStamp;
      return firstObservedAt === undefined ? rest : { ...rest, firstObservedAt };
    }),
  };
}
export const PeerTaskObservation = Schema.Struct({
  cursor: NonNegativeInt,
  snapshot: PeerTaskSnapshot,
  result: Schema.optional(PeerTaskResult),
});
export type PeerTaskObservation = typeof PeerTaskObservation.Type;
/** Why a destination refused a Stop; the thread there keeps running. */
export const PeerTaskStopRefusal = Schema.Literals(["runtime_mode", "interaction_mode", "policy"]);
export type PeerTaskStopRefusal = typeof PeerTaskStopRefusal.Type;
export const PeerTaskStop = Schema.Struct({
  requestId: Schema.String,
  destinationCommandId: Schema.optional(CommandId),
  reason: Schema.optional(Schema.String),
  state: Schema.Literals([
    "pending",
    "unconfirmed",
    "acknowledged",
    "confirmed",
    "not_started",
    "refused",
  ]),
  refusal: Schema.optional(PeerTaskStopRefusal),
});
export const PeerTaskResource = Schema.Struct({ environmentId: EnvironmentId, threadId: ThreadId });
export type PeerTaskResource = typeof PeerTaskResource.Type;
export const PeerTaskLifecycleRequest = Schema.Struct({
  environmentId: EnvironmentId,
  generation: Schema.String,
  pair: PeerReturnPair,
  operation: Schema.Union([
    Schema.Struct({
      type: Schema.Literal("observe"),
      hasOriginalResult: Schema.optional(Schema.Boolean),
      stopCommandId: Schema.optional(CommandId),
      afterStopExecution: Schema.optional(PeerTaskStopExecutionState),
      after: NonNegativeInt,
      afterSnapshot: Schema.optional(NonNegativeInt),
      wait: Schema.Boolean,
    }),
    Schema.Struct({
      type: Schema.Literal("resultText"),
      eventId: EventId,
      runId: RunId,
      sequence: NonNegativeInt,
      textOffset: NonNegativeInt,
    }),
    Schema.Struct({ type: Schema.Literal("acknowledge"), through: NonNegativeInt }),
    Schema.Struct({
      type: Schema.Literal("stop"),
      requestId: Schema.String,
      reason: Schema.optional(Schema.String),
    }),
    Schema.Struct({
      type: Schema.Literal("snapshot"),
      stopCommandId: Schema.optional(CommandId),
      afterStopExecution: Schema.optional(PeerTaskStopExecutionState),
      after: NonNegativeInt,
      wait: Schema.Boolean,
    }),
    Schema.Struct({
      type: Schema.Literal("view"),
      resource: Schema.optional(PeerTaskResource),
      after: NonNegativeInt,
      textOffset: Schema.optional(NonNegativeInt),
    }),
  ]),
});
export type PeerTaskLifecycleRequest = typeof PeerTaskLifecycleRequest.Type;
export const PeerTaskView = Schema.Struct({
  taskId: NodeId,
  environmentId: EnvironmentId,
  threadId: ThreadId,
  snapshot: PeerTaskSnapshot,
  childrenTruncated: Schema.Boolean,
  children: Schema.Array(
    Schema.Struct({
      taskId: NodeId,
      environmentId: EnvironmentId,
      threadId: Schema.NullOr(ThreadId),
      title: Schema.NullOr(Schema.String),
      status: Schema.String,
    }),
  ),
  messages: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      runId: Schema.NullOr(RunId),
      role: Schema.Literals(["user", "assistant", "system"]),
      text: Schema.String,
    }),
  ),
  nextCursor: Schema.NullOr(NonNegativeInt),
  nextTextOffset: Schema.NullOr(NonNegativeInt),
});
export type PeerTaskView = typeof PeerTaskView.Type;
/** Sent on lifecycle requests by a source that decodes typed outcomes; outside the request body. */
export const PEER_TASK_LIFECYCLE_OUTCOMES_HEADER = "x-t3-lifecycle-outcomes";
export const PeerTaskLifecycleResult = Schema.Union([
  Schema.Struct({ type: Schema.Literal("stop"), commandId: CommandId }),
  /** Typed outcomes, only for a request with `PEER_TASK_LIFECYCLE_OUTCOMES_HEADER`. */
  Schema.Struct({ type: Schema.Literal("stop_refused"), reason: PeerTaskStopRefusal }),
  Schema.Struct({
    type: Schema.Literal("pair_gone"),
    reason: Schema.Literals(["deleted", "archived"]),
  }),
  Schema.Struct({ type: Schema.Literal("observation"), observation: PeerTaskObservation }),
  Schema.Struct({
    type: Schema.Literal("resultText"),
    text: Schema.String,
    nextTextOffset: Schema.NullOr(NonNegativeInt),
  }),
  Schema.Struct({ type: Schema.Literal("acknowledged"), through: NonNegativeInt }),
  Schema.Struct({ type: Schema.Literal("snapshot"), snapshot: PeerTaskSnapshot }),
  Schema.Struct({ type: Schema.Literal("view"), view: PeerTaskView }),
]);
export type PeerTaskLifecycleResult = typeof PeerTaskLifecycleResult.Type;
/**
 * Jobs that are quiet on the destination, watched together instead of one long-poll each.
 * The destination names those an `observe` with the same `after` and `afterSnapshot` would answer.
 */
export const PeerSettledTasksRequest = Schema.Struct({
  environmentId: EnvironmentId,
  generation: Schema.String,
  tasks: Schema.Array(
    Schema.Struct({ pair: PeerReturnPair, after: NonNegativeInt, afterSnapshot: NonNegativeInt }),
  ).check(Schema.isMaxLength(256)),
});
export type PeerSettledTasksRequest = typeof PeerSettledTasksRequest.Type;
export const PeerSettledTasksResult = Schema.Struct({ active: Schema.Array(NodeId) });
export type PeerSettledTasksResult = typeof PeerSettledTasksResult.Type;

/** A request remains owned by its destination; routes name only actual delegated children. */
export const PendingRequestTarget = Schema.Struct({
  environmentId: EnvironmentId,
  threadId: ThreadId,
});
export const PendingRequestInput = Schema.Struct({
  threadId: Schema.optional(ThreadId),
  requestId: RuntimeRequestId,
  requestTarget: Schema.optional(PendingRequestTarget),
  requestRoute: Schema.optional(Schema.Array(PendingRequestTarget).check(Schema.isMaxLength(16))),
  expectedRevision: Schema.optional(NonNegativeInt),
});
export const PendingRequestContent = Schema.Union([
  Schema.Struct({
    requestId: RuntimeRequestId,
    environmentId: Schema.optional(EnvironmentId),
    threadId: Schema.optional(ThreadId),
    status: Schema.optional(Schema.Literal("pending")),
    responseType: Schema.optional(Schema.Literals(["live", "message", "not_resumable"])),
    unavailableReason: Schema.optional(Schema.String),
    revision: Schema.optional(NonNegativeInt),
    kind: Schema.Literal("user-input"),
    questions: Schema.Array(
      UserInputQuestion.mapFields((fields) => ({
        ...fields,
        // Previews are the full proposals a person compares; a read keeps them.
        options: Schema.Array(
          Schema.Struct({
            label: TrimmedNonEmptyString,
            description: Schema.String,
            value: Schema.optional(Schema.String),
            preview: Schema.optional(Schema.String),
          }),
        ),
        multiSelect: Schema.optional(Schema.Boolean),
        required: Schema.optional(Schema.Boolean),
      })),
    ),
  }),
  Schema.Struct({
    requestId: RuntimeRequestId,
    environmentId: Schema.optional(EnvironmentId),
    threadId: Schema.optional(ThreadId),
    status: Schema.optional(Schema.Literal("pending")),
    responseType: Schema.optional(Schema.Literals(["live", "message", "not_resumable"])),
    unavailableReason: Schema.optional(Schema.String),
    revision: Schema.optional(NonNegativeInt),
    kind: Schema.Literal("approval"),
    requestKind: ProviderRequestKind,
    prompt: Schema.optional(Schema.String),
    appName: Schema.optional(Schema.String),
    options: Schema.optional(Schema.Array(ProviderApprovalOption)),
  }),
]);
export type PendingRequestContent = typeof PendingRequestContent.Type;
export const RemotePendingRequestInput = Schema.Struct({
  parentThreadId: ThreadId,
  taskId: NodeId,
  requestId: RuntimeRequestId,
  requestTarget: PendingRequestTarget,
  requestRoute: Schema.optional(Schema.Array(PendingRequestTarget).check(Schema.isMaxLength(16))),
  operation: Schema.Union([
    Schema.Struct({ type: Schema.Literal("read") }),
    Schema.Struct({
      type: Schema.Literal("respond"),
      clientRequestId: Schema.String,
      expectedRevision: NonNegativeInt,
      answers: Schema.optional(ProviderUserInputAnswers),
      decision: Schema.optional(ProviderApprovalDecision),
    }),
    Schema.Struct({
      type: Schema.Literal("dismiss"),
      clientRequestId: Schema.String,
      expectedRevision: NonNegativeInt,
    }),
  ]),
});
export type RemotePendingRequestInput = typeof RemotePendingRequestInput.Type;
export const RemotePendingRequestResult = Schema.Union([
  PendingRequestContent,
  Schema.Struct({ sequence: NonNegativeInt }),
]);
