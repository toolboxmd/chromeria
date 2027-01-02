import * as Schema from "effect/Schema";
import { RESTART_CUT_REASONS } from "@t3tools/shared/restartCut";
import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type * as SqlClient from "effect/sql/SqlClient";

const encodeThreadIds = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));

export const openDeliveryRuns = (sql: SqlClient.SqlClient, threadId: ThreadId) => sql<{
  owner_id: RunId;
  wake_id: RunId | null;
  message_id: string;
}>`
  SELECT owner.run_id AS owner_id, message.run_id AS wake_id,
    json_extract(owner.payload_json, '$.delegatedCompletion.delivery.messageId') AS message_id
  FROM orchestration_v2_projection_runs owner
  LEFT JOIN orchestration_v2_projection_messages message
    ON message.message_id = json_extract(owner.payload_json, '$.delegatedCompletion.delivery.messageId')
    AND message.thread_id = owner.thread_id
  WHERE owner.thread_id = ${threadId}
    AND CASE WHEN json_valid(owner.payload_json)
      THEN json_type(owner.payload_json, '$.delegatedCompletion.delivery') = 'object'
      ELSE 0 END
`;

/** Existing result recovery reads untransferred requested turns, including completed jobs. */
export const delegatedFollowupRecoveryQuery = (sql: SqlClient.SqlClient) => sql`
  WITH subagent_children AS MATERIALIZED (
    SELECT child.thread_id, json_extract(child.payload_json, '$.lineage.parentThreadId') AS parent_id
    FROM orchestration_v2_projection_threads AS child
      INDEXED BY orchestration_v2_projection_threads_subagent_result_idx
    WHERE CASE WHEN json_valid(child.payload_json) THEN
      json_extract(child.payload_json, '$.lineage.relationshipToParent') = 'subagent'
      AND json_extract(child.payload_json, '$.lineage.parentThreadId') IS NOT NULL
      AND json_extract(child.payload_json, '$.forkedFrom.type') = 'node'
      ELSE 0 END
  ), requested_runs AS (
    SELECT thread_id, run_id, status, ordinal, payload_json FROM orchestration_v2_projection_runs
      INDEXED BY orchestration_v2_projection_runs_delegated_task_idx
    WHERE thread_id IN (SELECT thread_id FROM subagent_children)
      AND json_valid(payload_json) AND json_extract(payload_json, '$.delegatedTaskId') IS NOT NULL
      AND status IN ('completed', 'interrupted', 'failed', 'cancelled')
    UNION ALL
    SELECT thread_id, run_id, status, ordinal, payload_json FROM orchestration_v2_projection_runs
    WHERE thread_id IN (SELECT thread_id FROM subagent_children)
      AND NOT (json_valid(payload_json) AND json_extract(payload_json, '$.delegatedTaskId') IS NOT NULL)
      AND status IN ('completed', 'interrupted', 'failed', 'cancelled')
  ), requested_work AS MATERIALIZED (
    SELECT requested.* FROM requested_runs requested
    JOIN subagent_children child ON child.thread_id = requested.thread_id
    WHERE NOT EXISTS (
      SELECT 1 FROM orchestration_v2_projection_context_transfers AS result
      WHERE result.source_thread_id = child.thread_id
        AND result.target_thread_id = child.parent_id
        AND result.type = 'subagent_result'
        AND (json_extract(result.payload_json, '$.sourcePoint.runId') = requested.run_id
          OR json_extract(result.payload_json, '$.sourcePoint.runId') IS NULL)
    )
      AND json_extract(requested.payload_json, '$.restartCut.reason') IS NOT ${RESTART_CUT_REASONS.TASK_SETTLED}
  )
  SELECT DISTINCT child.thread_id
  FROM requested_work AS requested
  JOIN orchestration_v2_projection_threads AS child ON child.thread_id = requested.thread_id
  JOIN orchestration_v2_projection_subagents AS task
    ON task.child_thread_id = child.thread_id
    AND (
      task.subagent_id = json_extract(requested.payload_json, '$.delegatedTaskId')
      OR (
        json_extract(requested.payload_json, '$.delegatedTaskId') IS NULL
        AND task.subagent_id = json_extract(child.payload_json, '$.forkedFrom.nodeId')
        AND (SELECT json_extract(first.payload_json, '$.delegatedTaskId')
          FROM orchestration_v2_projection_runs AS first
          WHERE first.thread_id = child.thread_id ORDER BY first.ordinal ASC LIMIT 1) IS NULL
      )
    )
  WHERE json_extract(child.payload_json, '$.lineage.relationshipToParent') = 'subagent'
    AND json_extract(child.payload_json, '$.lineage.parentThreadId') = task.thread_id
    AND json_extract(child.payload_json, '$.forkedFrom.type') = 'node'
    AND CASE WHEN json_valid(task.payload_json)
      THEN json_extract(task.payload_json, '$.origin') = 'app_owned'
        AND (json_extract(task.payload_json, '$.result') IS NULL
          OR task.subagent_id = json_extract(child.payload_json, '$.forkedFrom.nodeId'))
      ELSE 0 END
    AND requested.status IN ('completed', 'interrupted', 'failed', 'cancelled')
    AND (json_extract(requested.payload_json, '$.startedAt') IS NOT NULL OR requested.ordinal = 1)
    AND NOT EXISTS (
      SELECT 1 FROM orchestration_v2_projection_messages AS message
      WHERE message.message_id = json_extract(requested.payload_json, '$.userMessageId')
        AND json_extract(message.payload_json, '$.notification.source.kind') = 'monitor'
    )
    AND NOT EXISTS (
      SELECT 1 FROM orchestration_v2_projection_runs AS successor
      WHERE successor.thread_id = child.thread_id
        AND json_extract(successor.payload_json, '$.restartContinuationOfRunId') = requested.run_id
    )
    AND NOT EXISTS (
      SELECT 1 FROM orchestration_v2_effect_outbox AS continuation
      WHERE continuation.effect_id = 'effect:restart-continuation:' || requested.run_id
        AND continuation.status IN ('pending', 'running')
    )
  UNION
  -- Native first-result recovery also covers children whose task metadata is absent.
  SELECT child.thread_id FROM subagent_children AS child
  -- Check the transfer first so delivered tasks need no latest-run lookup.
  WHERE NOT EXISTS (
    SELECT 1 FROM orchestration_v2_projection_context_transfers AS result
    WHERE result.source_thread_id = child.thread_id
      AND result.target_thread_id = child.parent_id
      AND result.type = 'subagent_result'
  )
  AND (SELECT status FROM orchestration_v2_projection_runs AS latest
    WHERE latest.thread_id = child.thread_id
      AND NOT (latest.status = 'queued' AND CASE WHEN json_valid(latest.payload_json)
        THEN json_extract(latest.payload_json, '$.queueHeld') IS 1
        ELSE 0 END)
    ORDER BY latest.ordinal DESC LIMIT 1
  ) IN ('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')
  UNION
  SELECT child.thread_id FROM subagent_children AS child
  WHERE EXISTS (
    SELECT 1 FROM orchestration_v2_projection_runs AS result
    WHERE result.thread_id = child.thread_id
      AND CASE WHEN json_valid(result.payload_json)
        THEN json_extract(result.payload_json, '$.restartCut.reason') IS NOT ${RESTART_CUT_REASONS.TASK_SETTLED}
        ELSE 0 END
      AND (
        (result.status = 'cancelled' AND json_type(result.payload_json, '$.restartCut') = 'object')
        OR (
          result.status IN ('completed', 'interrupted', 'failed', 'cancelled')
          AND json_extract(result.payload_json, '$.restartContinuationOfRunId') IS NOT NULL
        )
      )
      AND result.run_id = (
        SELECT eligible.run_id FROM orchestration_v2_projection_runs AS eligible
        WHERE eligible.thread_id = child.thread_id
          AND eligible.status IN ('completed', 'interrupted', 'failed', 'cancelled')
          AND (
            json_extract(eligible.payload_json, '$.startedAt') IS NOT NULL
            OR eligible.ordinal = 1
            OR json_extract(eligible.payload_json, '$.restartContinuationOfRunId') IS NOT NULL
            OR (eligible.status = 'cancelled' AND json_type(eligible.payload_json, '$.restartCut') = 'object')
          )
          AND NOT EXISTS (
            SELECT 1 FROM orchestration_v2_projection_messages AS monitor
            WHERE monitor.thread_id = child.thread_id AND monitor.run_id = eligible.run_id
              AND json_extract(monitor.payload_json, '$.notification.source.kind') = 'monitor'
          )
        -- Same result chronology as runRanAfter, including resumed lower-ordinal queues.
        ORDER BY (eligible.completed_at IS NULL) DESC, eligible.completed_at DESC, eligible.ordinal DESC
        LIMIT 1
      )
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs AS active
        WHERE active.thread_id = child.thread_id
          AND (active.status IN ('preparing', 'starting', 'running', 'waiting')
            OR (active.status = 'queued' AND CASE WHEN json_valid(active.payload_json)
              THEN json_extract(active.payload_json, '$.queueHeld') IS NOT 1
              ELSE 1 END))
          AND NOT EXISTS (
            SELECT 1 FROM orchestration_v2_projection_messages AS monitor
            WHERE monitor.thread_id = child.thread_id AND monitor.run_id = active.run_id
              AND json_extract(monitor.payload_json, '$.notification.source.kind') = 'monitor'
          )
      )
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_context_transfers AS transfer
        WHERE transfer.source_thread_id = child.thread_id
          AND transfer.target_thread_id = child.parent_id
          AND transfer.type = 'subagent_result'
          AND json_extract(transfer.payload_json, '$.sourcePoint.runId') = result.run_id
      )
  )
  UNION
  -- A thread a captain took over was not started for a task, so only its runs name them.
  SELECT requested.thread_id FROM orchestration_v2_projection_runs AS requested
    INDEXED BY orchestration_v2_projection_runs_delegated_task_idx
  JOIN orchestration_v2_projection_subagents AS task
    ON task.subagent_id = json_extract(requested.payload_json, '$.delegatedTaskId')
  JOIN orchestration_v2_projection_threads AS child
    ON child.thread_id = requested.thread_id
  WHERE json_valid(requested.payload_json)
    AND json_extract(requested.payload_json, '$.delegatedTaskId') IS NOT NULL
    AND requested.status IN ('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')
    AND task.child_thread_id = requested.thread_id
    AND CASE WHEN json_valid(task.payload_json)
      THEN json_extract(task.payload_json, '$.completedAt') IS NULL
      ELSE 0 END
    AND CASE WHEN json_valid(child.payload_json)
      THEN json_type(child.payload_json, '$.takenOver') = 'object'
      ELSE 0 END
`;

/** Sparse shell input from bound runs and the native restart outbox, without extra state. */
export const pendingDelegatedChildQuery = (
  sql: SqlClient.SqlClient,
  parentThreadIds: ReadonlyArray<ThreadId>,
) => sql<{
  readonly thread_id: string;
  readonly payload_json: string;
  readonly subagent_id: string;
}>`
  SELECT DISTINCT task.thread_id, task.payload_json, task.subagent_id
  FROM orchestration_v2_projection_subagents AS task
  JOIN orchestration_v2_projection_threads AS child ON child.thread_id = task.child_thread_id
  JOIN orchestration_v2_projection_runs AS requested
    ON requested.thread_id = child.thread_id
    AND json_extract(requested.payload_json, '$.delegatedTaskId') = task.subagent_id
  WHERE task.thread_id IN (SELECT value FROM json_each(${encodeThreadIds(parentThreadIds)}))
    AND child.deleted_at IS NULL
    AND json_extract(child.payload_json, '$.archivedAt') IS NULL
    AND json_extract(task.payload_json, '$.origin') = 'app_owned'
    AND json_extract(task.payload_json, '$.result') IS NOT NULL
    AND (
      json_extract(task.payload_json, '$.completionDelivery.state') IS NOT 'disposed'
      OR json_extract(task.payload_json, '$.completionDelivery.disposedBy') = 'stop'
    )
    AND NOT EXISTS (
      SELECT 1 FROM orchestration_v2_projection_messages AS message
      WHERE message.message_id = json_extract(requested.payload_json, '$.userMessageId')
        AND json_extract(message.payload_json, '$.notification.source.kind') = 'monitor'
    )
    AND (
      requested.status IN ('preparing', 'starting', 'running', 'waiting')
      OR (requested.status = 'queued' AND json_extract(requested.payload_json, '$.queueHeld') IS NOT 1)
      OR (
        NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs AS successor
          WHERE successor.thread_id = child.thread_id
            AND json_extract(successor.payload_json, '$.restartContinuationOfRunId') = requested.run_id
        )
        AND EXISTS (
          SELECT 1 FROM orchestration_v2_effect_outbox AS continuation
          WHERE continuation.effect_id = 'effect:restart-continuation:' || requested.run_id
            AND continuation.status IN ('pending', 'running')
        )
      )
    )
  UNION
  SELECT task.thread_id, task.payload_json, task.subagent_id
  FROM orchestration_v2_projection_subagents AS task
  WHERE task.thread_id IN (SELECT value FROM json_each(${encodeThreadIds(parentThreadIds)}))
    AND task.child_thread_id IS NULL
    AND json_extract(task.payload_json, '$.origin') = 'app_owned'
    AND json_extract(task.payload_json, '$.result') IS NOT NULL
    AND json_extract(task.payload_json, '$.remoteChild.threadId') IS NOT NULL
    AND json_extract(task.payload_json, '$.remoteChild.snapshot.workState') IN ('working','waiting_for_children')
    AND json_extract(task.payload_json, '$.remoteChild.stop') IS NULL
    AND (
      json_extract(task.payload_json, '$.completionDelivery.state') IS NOT 'disposed'
      OR json_extract(task.payload_json, '$.completionDelivery.disposedBy') = 'stop'
    )

`;
