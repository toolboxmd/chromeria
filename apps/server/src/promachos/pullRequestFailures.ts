import {
  EventId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2PullRequestFailure,
  type OrchestrationV2Run,
  type ThreadId,
} from "@t3tools/contracts";
import {
  applyPullRequestFailuresRecorded,
  pullRequestFailureKey,
} from "@t3tools/shared/promachosFailures";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

type FailureRecord = OrchestrationV2AppThread["pullRequestFailures"];

/** Each pull request a version of a watch wake message reports failing, written at `sequence`. */
function wakePullRequestFailures(
  message: Pick<OrchestrationV2ConversationMessage, "id" | "notification" | "createdAt">,
  sequence: number,
): ReadonlyArray<OrchestrationV2PullRequestFailure> {
  const notification = message.notification;
  if (notification?.source.kind !== "monitor" || notification.source.pullRequest === undefined) {
    return [];
  }
  const stamps = [
    notification.source.pullRequest,
    ...(notification.source.otherPullRequests ?? []),
  ];
  return stamps.flatMap((stamp) => {
    const outcome =
      stamp.section?.outcome ?? (stamps.length === 1 ? notification.outcome : undefined);
    return outcome === "failed"
      ? [
          {
            wakeId: message.id,
            host: stamp.host,
            repository: stamp.repository,
            number: stamp.number,
            summary: stamp.section?.summary ?? notification.summary,
            failedAt: DateTime.formatIso(message.createdAt),
            sequence,
          },
        ]
      : [];
  });
}

/**
 * Fork (promachos-mode): inside the write transaction, follows each write of a watch wake message
 * that reports a pull request failing with the entries it adds to its thread's append-only record,
 * at that write's sequence. Whatever command wrote the wake, its failures are recorded when it is
 * first persisted; pruning, restamping, promotion and cancellation never remove one.
 */
export const withPullRequestFailureRecords = Effect.fnUntraced(function* <E, R>(
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  /** The store sequence before the first of `events`. */
  base: number,
  loadRecord: (threadId: ThreadId) => Effect.Effect<FailureRecord, E, R>,
) {
  const out: Array<OrchestrationV2DomainEvent> = [];
  const records = new Map<ThreadId, FailureRecord>();
  for (const event of events) {
    out.push(event);
    if (event.type !== "message.updated") continue;
    const failures = wakePullRequestFailures(event.payload, base + out.length);
    if (failures.length === 0) continue;
    const record = records.has(event.threadId)
      ? records.get(event.threadId)!
      : yield* loadRecord(event.threadId);
    records.set(event.threadId, record);
    const known = new Set((record ?? []).map(pullRequestFailureKey));
    const added = failures.filter((failure) => !known.has(pullRequestFailureKey(failure)));
    if (added.length === 0) continue;
    records.set(event.threadId, applyPullRequestFailuresRecorded(record, { added }));
    out.push({
      id: EventId.make(`${event.id}:pull-request-failures`),
      type: "thread.pull-request-failures-recorded",
      threadId: event.threadId,
      occurredAt: event.occurredAt,
      payload: { added },
    });
  }
  return out;
});

/**
 * Fork (promachos-mode): a source's record cut by run, as its inherited rows are: a wake of its
 * own counts only if it ran in the fork's run or before. Inherited failures always come along.
 */
export function forkedPullRequestFailures(
  source: {
    readonly thread: Pick<OrchestrationV2AppThread, "pullRequestFailures">;
    readonly messages: ReadonlyArray<Pick<OrchestrationV2ConversationMessage, "id" | "runId">>;
    readonly runs: ReadonlyArray<Pick<OrchestrationV2Run, "id" | "ordinal" | "userMessageId">>;
  },
  sourceRun: Pick<OrchestrationV2Run, "ordinal"> | null,
  sideChat: boolean,
): FailureRecord {
  const record = source.thread.pullRequestFailures;
  if (record === undefined || sourceRun === null || sideChat) return undefined;
  return record.filter((failure) => {
    const wake = source.messages.find((message) => message.id === failure.wakeId);
    if (wake === undefined) return true;
    const run =
      source.runs.find((candidate) => candidate.id === wake.runId) ??
      source.runs.find((candidate) => candidate.userMessageId === wake.id);
    return run !== undefined && run.ordinal <= sourceRun.ordinal;
  });
}
