import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import { purposeSelectionOf } from "@t3tools/contracts/executionPurpose";
import type { OrchestrationV2AppThread } from "@t3tools/contracts/orchestrationV2";
import type { PullRequestState } from "@t3tools/contracts/pullRequest";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import { ForkCommitGuardRejected, type ForkCommitPlan } from "../childThreads/ForkCommitPlan.ts";
import {
  threadPullRequestKeysEqual,
  threadPullRequestsOf,
} from "../sourceControl/threadPullRequests.ts";

export class AgentBatchUnlinkState extends Context.Reference<PullRequestState | undefined>(
  "t3/orchestration-v2/AgentBatchUnlinkState",
  { defaultValue: () => undefined },
) {}

export const latestPrRemoval = Effect.fn("latestPrRemoval")(function* (
  threadId: ThreadId,
  revision: number,
) {
  const sql = yield* SqlClient.SqlClient;
  const [row] = yield* sql<{
    url: string;
    batchState: PullRequestState | null;
  }>`SELECT url, batch_state AS batchState FROM selected_pr_removals
      WHERE thread_id=${threadId} AND revision=${revision}`;
  return row;
});

// Recovery uses the last actual removal at this selection revision, regardless of who removed it.
export function selectedPrRemovalPlan(
  before: OrchestrationV2AppThread,
  after: OrchestrationV2AppThread,
  batchState: PullRequestState | undefined,
): ForkCommitPlan | undefined {
  if (
    before.pullRequests === after.pullRequests &&
    before.linkedPullRequest === after.linkedPullRequest
  )
    return;
  const selection = purposeSelectionOf(before);
  if (selection.scope.type !== "single" || selection.scope.reference.kind !== "pr") return;
  const reference = selection.scope.reference;
  const visible = (thread: OrchestrationV2AppThread) =>
    threadPullRequestsOf(thread).find(
      (link) => link.source !== "stack-dismissed" && threadPullRequestKeysEqual(link, reference),
    );
  const removed = visible(before);
  if (!removed || visible(after)) return;
  return {
    guards: [],
    mutations: [
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`INSERT INTO selected_pr_removals (thread_id, revision, url, batch_state)
        VALUES (${before.id}, ${selection.revision}, ${removed.url}, ${batchState ?? null})
        ON CONFLICT(thread_id) DO UPDATE SET revision=excluded.revision, url=excluded.url,
          batch_state=excluded.batch_state`;
      }).pipe(
        Effect.mapError(
          // oxlint-disable-next-line t3code/require-error-cause -- ForkCommitGuardRejected carries only a reason code the fork commit plan matches on
          () => new ForkCommitGuardRejected({ threadId: before.id, kind: "storage_failure" }),
        ),
      ),
    ],
  };
}
