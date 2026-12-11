import {
  EventId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2PullRequestFailure,
  type OrchestrationV2PullRequestFailuresRecorded,
  type ThreadId,
} from "@t3tools/contracts";
import {
  applyPullRequestFailuresRecorded,
  isFailureReported,
  type FailureReport,
} from "@t3tools/shared/promachosFailures";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

/** Reported failures beyond this many leave a thread's record; unreported ones never do. */
const KEPT_PULL_REQUEST_FAILURES = 50;

type FailureRecordThread = Pick<OrchestrationV2AppThread, "pullRequests" | "pullRequestFailures">;

/** The URL a status line names a pull request by, as `send_to_user` resolves it. */
function pullRequestFailureUrl(
  thread: Pick<OrchestrationV2AppThread, "pullRequests">,
  failure: Pick<OrchestrationV2PullRequestFailure, "host" | "repository" | "number">,
): string {
  return (
    (thread.pullRequests ?? []).find(
      (link) =>
        link.host === failure.host &&
        link.repository === failure.repository &&
        link.number === failure.number,
    )?.url ?? `https://${failure.host}/${failure.repository}/pull/${failure.number}`
  );
}

/** Each pull request a version of a watch wake message reports failing, written at `sequence`. */
export function wakePullRequestFailures(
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
 * Fork (promachos-mode): what failures add to the thread's append-only record, those it lacks.
 * Past the bound only entries a status line already reported leave, oldest first, and
 * `loadReports` runs only then. Null when nothing is new.
 */
export const recordPullRequestFailures = Effect.fnUntraced(function* <E, R>(
  thread: FailureRecordThread,
  failures: ReadonlyArray<OrchestrationV2PullRequestFailure>,
  loadReports: Effect.Effect<ReadonlyArray<FailureReport>, E, R>,
) {
  const key = (failure: OrchestrationV2PullRequestFailure) =>
    `${failure.wakeId}\u0000${failure.host}/${failure.repository}#${failure.number}`;
  const known = new Map(
    (thread.pullRequestFailures ?? []).map((failure) => [key(failure), failure.sequence]),
  );
  // Only what the record lacks, or holds from a later write than this one.
  const added = failures.filter((failure) => {
    const sequence = known.get(key(failure));
    return !known.has(key(failure)) || (sequence ?? Infinity) > (failure.sequence ?? Infinity);
  });
  if (added.length === 0) return null;
  const next = applyPullRequestFailuresRecorded(thread.pullRequestFailures, { added, evicted: [] });
  const evicted: Array<OrchestrationV2PullRequestFailuresRecorded["evicted"][number]> = [];
  let excess = next.length - KEPT_PULL_REQUEST_FAILURES;
  if (excess > 0) {
    const reports = yield* loadReports;
    for (const failure of next) {
      if (excess === 0) break;
      if (
        failure.sequence !== undefined &&
        isFailureReported(
          { jobIds: [pullRequestFailureUrl(thread, failure)], sequence: failure.sequence },
          reports,
        )
      ) {
        evicted.push({
          wakeId: failure.wakeId,
          host: failure.host,
          repository: failure.repository,
          number: failure.number,
        });
        excess -= 1;
      }
    }
  }
  return { added, evicted } satisfies OrchestrationV2PullRequestFailuresRecorded;
});

/**
 * Fork (promachos-mode): inside the write transaction, follows each write of a watch wake message
 * that reports a pull request failing with the record entry it adds, at the wake's sequence.
 * Whatever command wrote the wake, its failures reach the record when it is first persisted.
 */
export const withPullRequestFailureRecords = Effect.fnUntraced(function* <E1, R1, E2, R2>(
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  /** The store sequence before the first of `events`. */
  base: number,
  loadThread: (threadId: ThreadId) => Effect.Effect<FailureRecordThread | null, E1, R1>,
  loadReports: (threadId: ThreadId) => Effect.Effect<ReadonlyArray<FailureReport>, E2, R2>,
) {
  const out: Array<OrchestrationV2DomainEvent> = [];
  const threads = new Map<ThreadId, FailureRecordThread | null>();
  for (const event of events) {
    out.push(event);
    if (event.type !== "message.updated") continue;
    const failures = wakePullRequestFailures(event.payload, base + out.length);
    if (failures.length === 0) continue;
    const thread = threads.has(event.threadId)
      ? threads.get(event.threadId)!
      : yield* loadThread(event.threadId);
    if (thread === null) continue;
    const recorded = yield* recordPullRequestFailures(
      thread,
      failures,
      loadReports(event.threadId),
    );
    if (recorded === null) {
      threads.set(event.threadId, thread);
      continue;
    }
    threads.set(event.threadId, {
      ...thread,
      pullRequestFailures: applyPullRequestFailuresRecorded(thread.pullRequestFailures, recorded),
    });
    out.push({
      id: EventId.make(`${event.id}:pull-request-failures`),
      type: "thread.pull-request-failures-recorded",
      threadId: event.threadId,
      occurredAt: event.occurredAt,
      payload: recorded,
    });
  }
  return out;
});

/**
 * Fork (promachos-mode): the part of a source's record a fork carries, the failures recorded by
 * the end of the run it forks at, as it inherits that run's rows. A side chat shows only its own.
 */
export function forkedPullRequestFailures(
  source: Pick<OrchestrationV2AppThread, "pullRequestFailures">,
  sourceRun: { readonly completedAt: DateTime.Utc | null } | null,
  sideChat: boolean,
): OrchestrationV2AppThread["pullRequestFailures"] {
  if (source.pullRequestFailures === undefined) return undefined;
  if (sourceRun === null || sideChat) return undefined;
  const end = sourceRun.completedAt;
  return end === null
    ? source.pullRequestFailures
    : source.pullRequestFailures.filter(
        (failure) => Date.parse(failure.failedAt) <= end.epochMilliseconds,
      );
}
