import {
  EventId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2PullRequestFailure,
  type OrchestrationV2Run,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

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
 * Fork (promachos-mode): follows each write of a watch wake message that reports a pull request
 * failing with an append to its thread's record, at that write's sequence. It reads nothing, so a
 * wake is never lost to the record; the projection keeps one entry per wake and pull request.
 */
export function withPullRequestFailureRecords(
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  /** The store sequence before the first of `events`. */
  base: number,
): ReadonlyArray<OrchestrationV2DomainEvent> {
  const out: Array<OrchestrationV2DomainEvent> = [];
  for (const event of events) {
    out.push(event);
    if (event.type !== "message.updated") continue;
    const added = wakePullRequestFailures(event.payload, base + out.length);
    if (added.length === 0) continue;
    out.push({
      id: EventId.make(`${event.id}:pull-request-failures`),
      type: "thread.pull-request-failures-recorded",
      threadId: event.threadId,
      occurredAt: event.occurredAt,
      payload: { added },
    });
  }
  return out;
}

/**
 * Fork (promachos-mode): a source's record cut as its fork history is: a wake of its own counts
 * only if it ran in a run the fork inherits, one at or before the fork's run and not undone.
 * Failures the source inherited from its own source always come along.
 */
export function forkedPullRequestFailures(
  source: {
    readonly thread: Pick<OrchestrationV2AppThread, "pullRequestFailures">;
    /** The source's watch wake messages its record names. */
    readonly messages: ReadonlyArray<Pick<OrchestrationV2ConversationMessage, "id" | "runId">>;
    readonly runs: ReadonlyArray<
      Pick<OrchestrationV2Run, "id" | "ordinal" | "status" | "userMessageId">
    >;
  },
  sourceRun: Pick<OrchestrationV2Run, "ordinal"> | null,
  sideChat: boolean,
): FailureRecord {
  const record = source.thread.pullRequestFailures;
  if (record === undefined || sourceRun === null || sideChat) return undefined;
  // The same membership the projection stores as the fork's inherited runs.
  const inherited = (run: (typeof source.runs)[number]) =>
    run.ordinal <= sourceRun.ordinal && run.status !== "rolled_back";
  return record.filter((failure) => {
    const wake = source.messages.find((message) => message.id === failure.wakeId);
    const run =
      source.runs.find((candidate) => wake !== undefined && candidate.id === wake.runId) ??
      source.runs.find((candidate) => candidate.userMessageId === failure.wakeId);
    if (wake === undefined && run === undefined) return true;
    return run !== undefined && inherited(run);
  });
}
