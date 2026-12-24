import type { NodeId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ContextTransfer,
  OrchestrationV2PendingBackgroundTask,
  OrchestrationV2Run,
  OrchestrationV2Subagent,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { RESTART_CUT_REASONS } from "@t3tools/shared/restartCut";
import { runRanAfter } from "@t3tools/shared/orchestrationV2ThreadError";
import { delegatedTaskRuns as subagentWakeTaskRuns } from "../orchestration-v2/RestartBackgroundNote.ts";

// A monitor that finished reports work; its per-line updates, and a stop, report none.
const isMonitorUpdate = (message: OrchestrationV2ThreadProjection["messages"][number]) =>
  message.notification?.source.kind === "monitor" &&
  message.notification.outcome !== "completed" &&
  message.notification.outcome !== "failed";

type ChildWork = Pick<OrchestrationV2ThreadProjection, "thread" | "runs" | "messages">;

/** Requested work shares one task; legacy unbound children retain their original job. */
export function delegatedTaskRuns(child: ChildWork, taskId: NodeId) {
  const monitorIds = new Set(
    child.messages
      .filter(
        (message) =>
          message.notification?.source.kind === "monitor" &&
          // A finished monitor's run tagged with this task is the task's work.
          (isMonitorUpdate(message) ||
            child.runs.find((run) => run.id === message.runId)?.delegatedTaskId !== taskId),
      )
      .map((message) => message.runId),
  );
  const originalRun = child.runs.toSorted((a, b) => a.ordinal - b.ordinal)[0];
  const originalTaskId =
    child.thread.forkedFrom?.type === "node" ? child.thread.forkedFrom.nodeId : undefined;
  const eligible = child.runs.filter(
    (run) => !monitorIds.has(run.id) && run.status !== "rolled_back",
  );
  const taskIds = new Set(
    eligible
      .filter(
        (run) =>
          run.delegatedTaskId === taskId ||
          (taskId === originalTaskId &&
            originalRun?.delegatedTaskId === undefined &&
            run.delegatedTaskId === undefined),
      )
      .map((run) => run.id),
  );
  // Untagged wakes for subagents the task's runs started belong to the task too.
  for (const run of subagentWakeTaskRuns({ runs: eligible, messages: child.messages }, taskId)) {
    taskIds.add(run.id);
  }
  return eligible.filter((run) => taskIds.has(run.id));
}

/**
 * The task's latest follow-up run. The fork tags a child's first run with its
 * task too, and that run is the task itself, not a follow-up; monitor runs are neither.
 */
export function latestFollowUpRun(child: ChildWork, taskId: NodeId) {
  const runs = child.runs.toSorted((a, b) => b.ordinal - a.ordinal);
  const originalRun =
    child.thread.forkedFrom?.type === "node" && child.thread.forkedFrom.nodeId === taskId
      ? runs.at(-1)
      : undefined;
  const monitorIds = new Set(
    child.messages.filter(isMonitorUpdate).map((message) => message.runId),
  );
  return runs.find(
    (run) => run.delegatedTaskId === taskId && run !== originalRun && !monitorIds.has(run.id),
  );
}

export function delegatedResultTransfers(
  child: Pick<OrchestrationV2ThreadProjection, "thread" | "runs">,
  taskId: NodeId,
  transfers: ReadonlyArray<OrchestrationV2ContextTransfer>,
  parentThreadId: ThreadId | null,
) {
  const originalTaskId =
    child.thread.forkedFrom?.type === "node" ? child.thread.forkedFrom.nodeId : undefined;
  const runIds = new Set(
    child.runs.filter((run) => run.delegatedTaskId === taskId).map((run) => run.id),
  );
  return transfers.filter(
    (transfer) =>
      transfer.type === "subagent_result" &&
      transfer.sourceThreadId === child.thread.id &&
      transfer.targetThreadId === parentThreadId &&
      (taskId === originalTaskId ||
        (transfer.sourcePoint.runId !== undefined && runIds.has(transfer.sourcePoint.runId))),
  );
}

/** Reading a page acknowledges the latest delivered result, not an old first reply. */
export function latestDelegatedResultTransfer(
  child: Pick<OrchestrationV2ThreadProjection, "thread" | "runs">,
  taskId: NodeId,
  transfers: ReadonlyArray<OrchestrationV2ContextTransfer>,
  parentThreadId: ThreadId,
) {
  const runs = new Map(child.runs.map((run) => [run.id, run]));
  return delegatedResultTransfers(child, taskId, transfers, parentThreadId).reduce<
    OrchestrationV2ContextTransfer | undefined
  >((latest, candidate) => {
    const run =
      candidate.sourcePoint.runId === undefined ? undefined : runs.get(candidate.sourcePoint.runId);
    const priorRun =
      latest?.sourcePoint.runId === undefined ? undefined : runs.get(latest.sourcePoint.runId);
    return latest === undefined ||
      (run !== undefined && (priorRun === undefined || runRanAfter(run, priorRun)))
      ? candidate
      : latest;
  }, undefined);
}

/** Results are per terminal requested turn; a restart successor owns its cut predecessor. */
export function untransferredDelegatedRuns(
  child: ChildWork,
  taskId: NodeId,
  transfers: ReadonlyArray<OrchestrationV2ContextTransfer>,
) {
  const runs = delegatedTaskRuns(child, taskId);
  const results = delegatedResultTransfers(
    child,
    taskId,
    transfers,
    child.thread.lineage.parentThreadId,
  );
  const legacyResult = results.some((transfer) => transfer.sourcePoint.runId === undefined);
  const transferredIds = new Set(results.map((transfer) => transfer.sourcePoint.runId));
  const firstResultRun = runs
    .filter((run) => transferredIds.has(run.id))
    .toSorted((a, b) => a.ordinal - b.ordinal)[0];
  const continuedSources = new Set(runs.map((run) => run.restartContinuationOfRunId));
  // Runs the child queues for itself continue the requested turn before them:
  // that work reports once, from its last run, and skips runs removed or held.
  const selfQueuedIds = new Set(
    child.messages
      .filter((message) => message.senderThreadId === child.thread.id)
      .map((message) => message.runId),
  );
  const requestedTurns: Array<Array<OrchestrationV2Run>> = [];
  for (const run of runs.toSorted((a, b) => a.ordinal - b.ordinal)) {
    const awaited =
      !(run.status === "queued" && run.queueHeld === true) &&
      !(
        run.status === "cancelled" &&
        run.startedAt === null &&
        run.restartContinuationOfRunId === undefined
      );
    const turn = awaited ? [run] : [];
    if (!selfQueuedIds.has(run.id) || requestedTurns.length === 0) requestedTurns.push(turn);
    else requestedTurns.at(-1)!.push(...turn);
  }
  const supersededIds = new Set(
    requestedTurns.flatMap((turn) =>
      turn
        .filter((run) =>
          turn.some(
            (other) =>
              other !== run &&
              (!["completed", "failed", "cancelled", "interrupted"].includes(other.status) ||
                runRanAfter(other, run)),
          ),
        )
        .map((run) => run.id),
    ),
  );
  return runs
    .filter(
      (run) =>
        ["completed", "failed", "cancelled", "interrupted"].includes(run.status) &&
        (run.startedAt !== null ||
          run.ordinal === 1 ||
          run.restartContinuationOfRunId !== undefined ||
          (run.status === "cancelled" && run.restartCut !== undefined)) &&
        (!legacyResult ||
          run.restartContinuationOfRunId !== undefined ||
          (run.status === "cancelled" && run.restartCut !== undefined)) &&
        !(
          run.restartCut?.continuation === "declined" &&
          run.restartCut.reason === RESTART_CUT_REASONS.TASK_SETTLED
        ) &&
        !transferredIds.has(run.id) &&
        !supersededIds.has(run.id) &&
        (firstResultRun === undefined || runRanAfter(run, firstResultRun)) &&
        !continuedSources.has(run.id),
    )
    .toSorted((a, b) => a.ordinal - b.ordinal);
}

export function restartContinuationRuns(
  runs: ReadonlyArray<OrchestrationV2Run>,
  source: OrchestrationV2Run,
) {
  const ids = new Set([source.id]);
  for (const run of runs.toSorted((a, b) => a.ordinal - b.ordinal)) {
    if (run.restartContinuationOfRunId !== undefined && ids.has(run.restartContinuationOfRunId)) {
      ids.add(run.id);
    }
  }
  return runs.filter((run) => ids.has(run.id));
}

/** The run a restart-continuation chain started from. */
export function restartContinuationSource(
  runs: ReadonlyArray<OrchestrationV2Run>,
  run: OrchestrationV2Run,
) {
  let source = run;
  const seen = new Set([run.id]);
  while (source.restartContinuationOfRunId !== undefined) {
    const previous = runs.find((candidate) => candidate.id === source.restartContinuationOfRunId);
    if (previous === undefined || seen.has(previous.id)) break;
    seen.add(previous.id);
    source = previous;
  }
  return source;
}

export function pendingDelegatedChildTasks(
  parent: Pick<OrchestrationV2ThreadProjection, "subagents">,
  children: ReadonlyMap<
    OrchestrationV2ThreadProjection["thread"]["id"],
    OrchestrationV2ThreadProjection
  >,
) {
  return parent.subagents.filter((task) => {
    if (
      task.origin !== "app_owned" ||
      task.result === null ||
      (task.completionDelivery?.state === "disposed" &&
        task.completionDelivery.disposedBy !== "stop")
    )
      return false;
    if (task.remoteChild !== undefined)
      return (
        task.remoteChild.stop === undefined &&
        task.remoteChild.snapshot !== undefined &&
        task.remoteChild.snapshot.workState !== "result_available"
      );
    if (task.childThreadId === null) return false;
    const child = children.get(task.childThreadId);
    return (
      child !== undefined &&
      child.thread.deletedAt === null &&
      child.thread.archivedAt === null &&
      delegatedTaskRuns(child, task.id).some(
        (run) =>
          ["preparing", "starting", "running", "waiting"].includes(run.status) ||
          (run.status === "queued" && run.queueHeld !== true),
      )
    );
  });
}

/** The roster describes live follow-ups, without reopening the first task/card. */
export function withPendingDelegatedChildWork(input: {
  readonly pending: ReadonlyArray<OrchestrationV2PendingBackgroundTask>;
  readonly latestRunStatus: string | undefined;
  readonly hasActiveRun: boolean;
  readonly tasks: ReadonlyArray<OrchestrationV2Subagent>;
}) {
  if (
    input.hasActiveRun ||
    !["completed", "failed", "cancelled", "interrupted", "waiting"].includes(
      input.latestRunStatus ?? "",
    )
  ) {
    return [...input.pending];
  }
  const pending = [...input.pending];
  for (const task of input.tasks) {
    if (
      (task.childThreadId === null && task.remoteChild?.threadId === undefined) ||
      pending.some(
        (item) =>
          item.taskId === task.id ||
          (item.kind === "subagent" && item.childThreadId === task.childThreadId),
      )
    )
      continue;
    pending.push({
      taskId: task.id,
      kind: "subagent",
      ...(task.childThreadId !== null
        ? { childThreadId: task.childThreadId }
        : {
            childThreadId: task.remoteChild!.threadId!,
            childEnvironmentId: task.remoteChild!.environmentId,
          }),
      description: task.title ?? task.prompt,
    });
  }
  return pending;
}
