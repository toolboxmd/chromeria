import type {
  OrchestrationV2Subagent,
  OrchestrationV2SubagentFailure,
  RunId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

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
 * erases one, and none ever leaves, so a fork that inherits the task's row sees every failure
 * recorded through the run it forked at.
 */
export function recordTaskFailure(
  task: FailureTask,
  /** The run that just ended, or null for an update without a result. */
  run: { readonly runId: RunId; readonly status: string; readonly completedAt: string } | null,
): { readonly failures?: ReadonlyArray<OrchestrationV2SubagentFailure> } {
  const prior = withLegacyRemoteFailure(task);
  const failures =
    run === null || run.status !== "failed" || prior.some((failure) => failure.runId === run.runId)
      ? prior
      : [
          ...prior,
          {
            runId: run.runId,
            completedAt: run.completedAt,
            ...(task.runGroupId === undefined ? {} : { runGroupId: task.runGroupId }),
          },
        ];
  return failures.length === 0 ? {} : { failures };
}

/** Whether two records hold different failures. */
export function failuresDiffer(
  left: ReadonlyArray<OrchestrationV2SubagentFailure> | undefined,
  right: ReadonlyArray<OrchestrationV2SubagentFailure> | undefined,
): boolean {
  const ids = (failures: ReadonlyArray<OrchestrationV2SubagentFailure> | undefined) =>
    (failures ?? []).map((failure) => failure.runId).join("\u0000");
  return ids(left) !== ids(right);
}
