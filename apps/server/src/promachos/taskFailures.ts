import type {
  OrchestrationV2Subagent,
  OrchestrationV2SubagentFailure,
  RunId,
} from "@t3tools/contracts";
import { isFailureReported, type FailureReport } from "@t3tools/shared/promachosFailures";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

/** Reported failures beyond this many leave the record; unreported ones never do. */
const KEPT_FAILURES = 20;

type FailureTask = Pick<
  OrchestrationV2Subagent,
  "id" | "threadId" | "failures" | "runGroupId" | "remoteChild" | "updatedAt"
>;

/**
 * A remote task recorded before `failures` existed keeps its failed follow-up only in
 * `remoteChild.latestResult`, which the next result overwrites; record it first.
 */
function withLegacyRemoteFailure(task: FailureTask): ReadonlyArray<OrchestrationV2SubagentFailure> {
  if (task.failures !== undefined) return task.failures;
  const latest = task.remoteChild?.latestResult;
  if (latest?.status !== "failed" || latest.runId === task.remoteChild?.originalResult?.runId) {
    return [];
  }
  return [
    {
      runId: latest.runId,
      completedAt: DateTime.formatIso(task.updatedAt),
      ...(task.runGroupId === undefined ? {} : { runGroupId: task.runGroupId }),
    },
  ];
}

/**
 * Fork (promachos-mode): the task's failures with this run's appended when it failed; the event
 * sink stamps each with the store-wide sequence it is written at. A later success or failure never
 * erases one; past the bound only failures a status line already reported leave, oldest first,
 * and `loadReports` runs only then.
 */
export const recordTaskFailure = Effect.fnUntraced(function* <E, R>(
  task: FailureTask,
  /** The run that just ended, or null for an update without a result. */
  run: { readonly runId: RunId; readonly status: string; readonly completedAt: string } | null,
  loadReports: Effect.Effect<ReadonlyArray<FailureReport>, E, R>,
) {
  const appends =
    run !== null &&
    run.status === "failed" &&
    !(task.failures ?? []).some((failure) => failure.runId === run.runId);
  const prior = withLegacyRemoteFailure(task);
  let failures =
    !appends || prior.some((failure) => failure.runId === run.runId)
      ? prior
      : [
          ...prior,
          {
            runId: run.runId,
            completedAt: run.completedAt,
            ...(task.runGroupId === undefined ? {} : { runGroupId: task.runGroupId }),
          },
        ];
  if (failures.length > KEPT_FAILURES) {
    const reports = yield* loadReports;
    const jobIds = [String(task.id), ...(task.runGroupId === undefined ? [] : [task.runGroupId])];
    const reported = (failure: OrchestrationV2SubagentFailure) =>
      failure.sequence !== undefined &&
      isFailureReported({ jobIds, sequence: failure.sequence }, reports);
    let excess = failures.length - KEPT_FAILURES;
    failures = failures.filter((failure) => {
      if (excess === 0 || !reported(failure)) return true;
      excess -= 1;
      return false;
    });
  }
  return failures.length === 0 ? {} : { failures };
});

/** Whether two records hold different failures; a same-length swap is a change too. */
export function failuresDiffer(
  left: ReadonlyArray<OrchestrationV2SubagentFailure> | undefined,
  right: ReadonlyArray<OrchestrationV2SubagentFailure> | undefined,
): boolean {
  const ids = (failures: ReadonlyArray<OrchestrationV2SubagentFailure> | undefined) =>
    (failures ?? []).map((failure) => failure.runId).join("\u0000");
  return ids(left) !== ids(right);
}
