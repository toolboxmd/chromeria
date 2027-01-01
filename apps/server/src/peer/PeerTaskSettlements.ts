import type { ThreadId, RunId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2StoredEvent,
  OrchestrationV2ThreadProjection,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import {
  delegatedTaskProgress,
  subagentHoldsCompletion,
} from "@t3tools/provider-core/server/subagentProjection";
import {
  latestExecutedRun,
  usageLimitBlockedRun,
} from "@t3tools/shared/orchestrationV2ThreadError";
import { restartCutView } from "@t3tools/shared/restartCut";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import type { ProjectionStoreV2Shape } from "../orchestration-v2/ProjectionStore.ts";
import { readRecoveryState } from "../prism/RecoveryHistory.ts";

export const MAX_PEER_TASK_THREADS = 256;

// Retrying workspace preparation reuses the run ID and cancels the previous Stop.
export const peerStopRequests = (turnItemRunIds: ReadonlyArray<RunId>) =>
  ({
    turnItemTypes: ["run_interrupt_request"],
    turnItemStatuses: ["completed"],
    turnItemRunIds,
  }) as const;

export const remoteWork = (task: OrchestrationV2Subagent) => {
  const remote = task.remoteChild;
  if (remote === undefined) return undefined;
  const snapshot = remote.snapshot;
  const stopping =
    remote.stop !== undefined &&
    ["pending", "unconfirmed", "acknowledged"].includes(remote.stop.state);
  const followingUp =
    task.result !== null && snapshot !== undefined && snapshot.workState !== "result_available";
  return {
    remote,
    stopping,
    incomplete: remote.availability !== "current" || snapshot?.incomplete !== false,
    pendingChildren: Number(stopping) + Number(followingUp) + (snapshot?.pendingChildren ?? 0),
    recoveryWaiting: snapshot?.recoveryWaiting === true,
  };
};

const remoteWorkPending = (task: OrchestrationV2Subagent) => {
  const work = remoteWork(task);
  return (
    work !== undefined &&
    (subagentHoldsCompletion(task) ||
      work.incomplete ||
      work.pendingChildren > 0 ||
      work.recoveryWaiting)
  );
};

export function peerTaskProgress(
  records: Pick<
    OrchestrationV2ThreadProjection,
    "runs" | "messages" | "subagents" | "providerThreads"
  >,
  promotion?: RunId,
  /** Queued runs a usage limit blocks; see `delegatedTaskProgress`. */
  limitedRunIds?: ReadonlySet<RunId>,
) {
  const options = limitedRunIds === undefined ? undefined : { limitedRunIds };
  const progress = delegatedTaskProgress(records, options);
  if (progress.state !== "working" || (!progress.onlyAwaitsUserRun && !promotion)) return progress;
  // A queued clarification continues the same task. Only a separate sender
  // can start an independent request while the destination queue is paused.
  const requests = new Set(
    records.messages
      .filter(
        (m) =>
          !m.notification &&
          (m.linkedSender !== undefined ||
            (m.senderThreadId !== undefined && m.senderThreadId !== m.threadId)),
      )
      .map((m) => m.id),
  );
  const promotingRequest =
    promotion !== undefined &&
    records.runs.some(
      (run) => run.id === promotion && run.status === "queued" && requests.has(run.userMessageId),
    );
  const latestRequest = records.runs.reduce(
    (ordinal, run) =>
      run.startedAt !== null && run.status !== "rolled_back" && requests.has(run.userMessageId)
        ? Math.max(ordinal, run.ordinal)
        : ordinal,
    0,
  );
  return delegatedTaskProgress(
    {
      ...records,
      runs: records.runs.filter((run) => {
        if (run.status !== "queued") return true;
        if (promotingRequest && requests.has(run.userMessageId)) return false;
        return !run.queueHeld || run.ordinal > latestRequest;
      }),
    },
    options,
  );
}

/**
 * What the thread's latest run, stopped at its usage limit, leaves waiting for good: automatic
 * messages queued behind it, and the finished tasks they would report. It answers like the live
 * observer's `delegatedWaitState`, except that the caller checks for a pending resume, and tasks
 * keep their place without their claim so the caller still visits the threads below them.
 */
const withoutLimitedWakes = Effect.fnUntraced(function* (
  projections: ProjectionStoreV2Shape,
  records: Pick<OrchestrationV2ThreadProjection, "thread" | "runs" | "messages" | "subagents">,
) {
  const limited = latestExecutedRun(records.runs);
  const queued = new Map(
    records.runs.flatMap((run) => (run.status === "queued" ? [[run.id, run] as const] : [])),
  );
  if (limited?.status !== "failed" || queued.size === 0) return undefined;
  const { turnItems, providerSessions } = yield* projections.getThreadRecords(
    records.thread.id,
    ["turnItems", "providerSessions"],
    { turnItemTypes: ["error"], turnItemRunIds: [limited.id] },
  );
  const [session] = providerSessions
    .filter((candidate) => candidate.providerInstanceId === limited.providerInstanceId)
    .toSorted((a, b) => DateTime.Order(b.updatedAt, a.updatedAt));
  if (usageLimitBlockedRun([limited], turnItems, session?.lastError ?? null) === null)
    return undefined;
  const limitedRunIds = new Set<RunId>();
  const unreported = new Set<OrchestrationV2Subagent["id"]>();
  for (const message of records.messages) {
    const run = message.runId === null ? undefined : queued.get(message.runId);
    if (run === undefined) continue;
    if (!run.queueHeld) {
      const awaited =
        message.id.startsWith("async-answer:") ||
        (message.createdBy === "user" &&
          message.notification === undefined &&
          message.delegatedCompletion === undefined &&
          message.scheduledTaskId === undefined);
      const { instanceId } =
        message.delegatedCompletion !== undefined || message.followsThreadSelection === true
          ? records.thread.modelSelection
          : run.modelSelection;
      if (awaited || instanceId !== limited.providerInstanceId) continue;
      limitedRunIds.add(run.id);
    }
    for (const taskId of message.delegatedCompletion?.taskIds ?? []) unreported.add(taskId);
  }
  const subagents = records.subagents.map((task) => {
    if (task.completionDelivery?.state !== "claimed" || !unreported.has(task.id)) return task;
    const { completionDelivery: _, ...unclaimed } = task;
    return unclaimed;
  });
  return { limitedRunIds, subagents };
});

const releasesHeldRun = (event: OrchestrationV2DomainEvent) =>
  event.type === "run.updated" &&
  event.payload.status === "queued" &&
  event.payload.queueHeld === false;

const resumedRunId = (event: OrchestrationV2DomainEvent) =>
  event.type === "run.updated" &&
  (releasesHeldRun(event) || ["preparing", "starting", "running"].includes(event.payload.status))
    ? event.payload.id
    : undefined;

/** Whether an event can start more work on a settled peer task, so its result must be kept first. */
export const mayChangePeerSettlement = (event: OrchestrationV2DomainEvent) =>
  resumedRunId(event) !== undefined ||
  event.type === "thread.unarchived" ||
  ("limitRecovery" in event.payload && event.payload.limitRecovery?.autoResume === true) ||
  (event.type === "run.created" && event.payload.ordinal > 1) ||
  (event.type === "subagent.updated" &&
    event.payload.result !== null &&
    remoteWorkPending(event.payload));

// The log is compacted and descendants can be purged. Remember the prior result
// in the same transaction that starts more work, before applying its events.
export const makePeerSettlementRecorder = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Before this upgrade a missing receipt says nothing about settlement.
  yield* sql`CREATE TABLE IF NOT EXISTS peer_task_settlement_cutover AS
    SELECT COALESCE(MAX(sequence), 0) AS legacy_through FROM orchestration_events`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_task_settlements (
    run_id TEXT PRIMARY KEY REFERENCES orchestration_v2_projection_runs(run_id) ON DELETE CASCADE
  )`;
  const record = Effect.fn("PeerTaskSettlements.record")(function* (
    projections: ProjectionStoreV2Shape,
    root: ThreadId,
    promotion?: RunId,
    started?: ThreadId,
  ) {
    const queue = new Set([root]);
    let result: RunId | undefined;
    for (const id of queue) {
      let records = yield* projections.getThreadRecords(
        id,
        ["runs", "subagents", "messages", "providerThreads"],
        { messageRoles: ["user"] },
      );
      if (records.thread.archivedAt !== null || records.thread.deletedAt !== null) continue;
      // Until new work starts on a limited thread, its resume may still come, armed or not.
      const waiting = id === started ? yield* withoutLimitedWakes(projections, records) : undefined;
      if (waiting) records = { ...records, subagents: waiting.subagents };
      if (records.subagents.some(remoteWorkPending)) return;
      const runs = records.runs;
      const progress =
        id === root
          ? peerTaskProgress(records, promotion, waiting?.limitedRunIds)
          : delegatedTaskProgress(records, waiting);
      if (progress.state !== "result_available" || !progress.resultRun) return;
      const run = progress.resultRun;
      if (restartCutView(run, runs)?.state === "continuation_pending") return;
      if (id === root && promotion && run.status === "interrupted") {
        // A provider hook can interrupt a settled request without a user Stop.
        const { turnItems } = yield* projections.getThreadRecords(
          id,
          ["turnItems"],
          peerStopRequests([run.id]),
        );
        if (turnItems.length > 0) return;
      }
      if (run.status === "failed" || run.status === "interrupted") {
        const recovery = yield* readRecoveryState(run.id).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
        );
        if (recovery.pendingRecovery || recovery.decision?.status === "pending") return;
      }
      if (id === root) {
        const monitors = new Set(
          records.messages
            .filter((m) => m.notification?.source.kind === "monitor")
            .map((m) => m.runId),
        );
        result = monitors.has(run.id)
          ? delegatedTaskProgress({ ...records, runs: runs.filter((r) => !monitors.has(r.id)) })
              .resultRun?.id
          : run.id;
        if (!result) return;
      }
      for (const task of records.subagents) {
        if (task.childThreadId === null || task.result === null || queue.has(task.childThreadId))
          continue;
        if (queue.size >= MAX_PEER_TASK_THREADS) return;
        queue.add(task.childThreadId);
      }
    }
    if (result) yield* sql`INSERT OR IGNORE INTO peer_task_settlements(run_id) VALUES (${result})`;
  });
  return Effect.fnUntraced(function* (
    projections: ProjectionStoreV2Shape,
    events: ReadonlyArray<Pick<OrchestrationV2StoredEvent, "event">>,
  ) {
    const preparing = new Set<RunId>();
    for (const { event } of events) {
      if (event.type === "run.updated" && event.payload.status === "preparing")
        preparing.add(event.payload.id);
      if (!mayChangePeerSettlement(event)) continue;
      const release = releasesHeldRun(event);
      const resumedRun = resumedRunId(event);
      const [root] = yield* sql<{
        thread_id: ThreadId;
      }>`WITH RECURSIVE ancestors(thread_id,payload) AS (
        SELECT thread_id,payload_json FROM orchestration_v2_projection_threads WHERE thread_id=${event.threadId}
          ${
            resumedRun === undefined
              ? sql``
              : sql`AND EXISTS (SELECT 1 FROM orchestration_v2_projection_runs WHERE run_id=${resumedRun}
                AND ${release ? sql`status='queued' AND json_extract(payload_json,'$.queueHeld')=1` : sql`status IN ('queued','failed','interrupted')`})`
          }
        UNION SELECT t.thread_id,t.payload_json FROM ancestors a JOIN orchestration_v2_projection_threads t
          ON t.thread_id=json_extract(a.payload,'$.lineage.parentThreadId') WHERE json_extract(a.payload,'$.lineage.relationshipToParent')='subagent'
      ) SELECT thread_id FROM ancestors WHERE json_extract(payload,'$.delegatedFrom.threadId') IS NOT NULL AND json_extract(payload,'$.linkOrigin.taskId') IS NOT NULL LIMIT 1`;
      if (root)
        yield* record(
          projections,
          root.thread_id,
          !release && event.threadId === root.thread_id ? resumedRun : undefined,
          event.type === "run.created" && event.payload.status !== "queued"
            ? event.threadId
            : undefined,
        );
    }
    // Workspace retry reopens the same run, even when this batch also releases its queue.
    if (preparing.size > 0)
      yield* sql`DELETE FROM peer_task_settlements WHERE run_id IN ${sql.in([...preparing])}`;
  });
});
