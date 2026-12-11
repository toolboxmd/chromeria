import type {
  OrchestrationV2AppThread,
  OrchestrationV2PullRequestFailure,
  OrchestrationV2PullRequestFailuresRecorded,
} from "@t3tools/contracts";
import {
  applyPullRequestFailuresRecorded,
  isFailureReported,
  type FailureReport,
} from "@t3tools/shared/promachosFailures";
import * as Effect from "effect/Effect";

/** Reported failures beyond this many leave a thread's record; unreported ones never do. */
const KEPT_PULL_REQUEST_FAILURES = 50;

interface WakeStamp {
  readonly host: string;
  readonly repository: string;
  readonly number: number;
  readonly section?: { readonly outcome: string; readonly summary: string } | undefined;
}

/** The URL a status line names a pull request by, as `send_to_user` resolves it. */
export function pullRequestFailureUrl(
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

/**
 * Fork (promachos-mode): what a watch wake adds to the thread's append-only failure record, one
 * entry per pull request it reports failing; the event sink stamps each with the store sequence
 * it is first written at. Past the bound only entries a status line already reported leave,
 * oldest first, and `loadReports` runs only then. Null when nothing failed.
 */
export const recordPullRequestFailures = Effect.fnUntraced(function* <E, R>(
  thread: Pick<OrchestrationV2AppThread, "pullRequests" | "pullRequestFailures">,
  wake: {
    readonly wakeId: string;
    readonly outcome: string;
    readonly summary: string;
    readonly failedAt: string;
    readonly stamps: ReadonlyArray<WakeStamp>;
  },
  loadReports: Effect.Effect<ReadonlyArray<FailureReport>, E, R>,
) {
  const added = wake.stamps.flatMap((stamp): ReadonlyArray<OrchestrationV2PullRequestFailure> => {
    const outcome = stamp.section?.outcome ?? (wake.stamps.length === 1 ? wake.outcome : undefined);
    return outcome === "failed"
      ? [
          {
            wakeId: wake.wakeId,
            host: stamp.host,
            repository: stamp.repository,
            number: stamp.number,
            summary: stamp.section?.summary ?? wake.summary,
            failedAt: wake.failedAt,
          },
        ]
      : [];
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
