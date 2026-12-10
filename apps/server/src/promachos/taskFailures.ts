import type { OrchestrationV2Subagent, RunId } from "@t3tools/contracts";

// Bounds the record on a task that fails again and again; older ones were long since reported.
const MAX_RECORDED_FAILURES = 20;

/**
 * Fork (promachos-mode): the task's failures with this run's added when it failed. Append-only,
 * so a later success or failure never erases one the user has not seen reported yet.
 */
export function withTaskFailure(
  task: Pick<OrchestrationV2Subagent, "failures">,
  run: { readonly runId: RunId; readonly status: string; readonly completedAt: string },
): Pick<OrchestrationV2Subagent, "failures"> {
  const failures = task.failures ?? [];
  if (run.status !== "failed" || failures.some((failure) => failure.runId === run.runId)) {
    return failures.length === 0 ? {} : { failures };
  }
  return {
    failures: [...failures, { runId: run.runId, completedAt: run.completedAt }].slice(
      -MAX_RECORDED_FAILURES,
    ),
  };
}
