import { EventId, type ThreadId, type NodeId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as Events from "../orchestration-v2/EventStore.ts";
import * as Projections from "../orchestration-v2/ProjectionStore.ts";

// Run before opening the event sink. Appending, projecting and marking completion share a transaction.
export const migrateLinkOrigins = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const tables = new Set(
    (yield* sql<{ name: string }>`SELECT name FROM sqlite_master WHERE type='table'`).map(
      (r) => r.name,
    ),
  );
  if (
    tables.has("fork_link_origins_migrated") ||
    !tables.has("peer_authority_records") ||
    !tables.has("orchestration_v2_projection_threads")
  )
    return;
  const projections = yield* Projections.ProjectionStoreV2;
  const store = yield* Events.EventStoreV2;
  yield* sql.withTransaction(
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const events: Array<OrchestrationV2DomainEvent> = [];
      const owners = yield* sql<{
        thread_id: ThreadId;
        unrestricted: number;
        generation: string | null;
        task_id: NodeId | null;
      }>`
      SELECT t.thread_id,
        json_extract(r.record_json,'$.ceiling.resourceScope')='environment-resources'
        AND json_extract(r.record_json,'$.ceiling.onward')=1
        AND json_extract(r.record_json,'$.ceiling.runtimeMode')='full-access'
        AND json_extract(r.record_json,'$.ceiling.interactionMode')='default' AS unrestricted,
        coalesce(json_extract(r.record_json,'$.envelope.requestOwner.generation'),json_extract(r.record_json,'$.generation'),json_extract(r.record_json,'$.peer.generation')) AS generation,
        CASE WHEN json_extract(t.payload_json,'$.delegatedFrom.threadId')=json_extract(r.record_json,'$.envelope.pair.parentThreadId')
          AND json_extract(t.payload_json,'$.delegatedFrom.environmentId')=json_extract(r.record_json,'$.peer.environmentId')
          THEN json_extract(r.record_json,'$.envelope.pair.taskId') END AS task_id
      FROM peer_thread_authority a JOIN peer_authority_records r ON a.record_id=r.id
      JOIN orchestration_v2_projection_threads t ON a.thread_id=t.thread_id
      WHERE t.deleted_at IS NULL AND json_valid(r.record_json)
        AND json_extract(t.payload_json,'$.linkOrigin.sessionId')=coalesce(json_extract(r.record_json,'$.resourceSessionId'),json_extract(r.record_json,'$.sessionId'))
    `;
      for (const row of owners) {
        const { thread } = yield* projections.getThreadRecords(row.thread_id, []);
        const origin = thread.linkOrigin;
        if (origin === undefined || origin.adopted) continue;
        const restore = origin.access === undefined && row.unrestricted === 1;
        const generation = origin.requestGeneration === undefined && row.generation !== null;
        const task = origin.taskId === undefined && row.task_id !== null;
        if (!restore && !generation && !task) continue;
        events.push({
          id: EventId.make(`peer-origin:${thread.id}`),
          type: "thread.metadata-updated",
          threadId: thread.id,
          occurredAt: now,
          payload: {
            ...thread,
            linkOrigin: {
              ...origin,
              ...(restore ? { access: "full-access" as const } : {}),
              ...(generation ? { requestGeneration: row.generation! } : {}),
              ...(task ? { taskId: row.task_id! } : {}),
            },
          },
        });
      }
      // A definitive launch refusal has no child to call. Never retry a launch to resolve its Stop.
      const orphaned = yield* sql<{ thread_id: ThreadId; subagent_id: NodeId }>`
      SELECT thread_id,subagent_id FROM orchestration_v2_projection_subagents
      WHERE json_extract(payload_json,'$.remoteChild.stoppedThere')=1
        AND json_extract(payload_json,'$.remoteChild.threadId') IS NULL
        AND json_extract(payload_json,'$.remoteChild.stop.state') IN ('pending','unconfirmed')`;
      for (const row of orphaned) {
        const { subagents } = yield* projections.getThreadRecords(row.thread_id, ["subagents"], {
          subagentIds: [row.subagent_id],
        });
        const task = subagents[0];
        if (task?.remoteChild?.stop === undefined) continue;
        events.push({
          id: EventId.make(`peer-stop:${task.id}`),
          type: "subagent.updated",
          threadId: row.thread_id,
          nodeId: task.id,
          occurredAt: now,
          payload: {
            ...task,
            remoteChild: {
              ...task.remoteChild,
              stop: { ...task.remoteChild.stop, state: "not_started" },
            },
          },
        });
      }
      if (events.length > 0) yield* projections.applyStoredEvents(yield* store.append({ events }));
      // Schedules are native rows. Require a matching accepted schedule certificate and link contributor.
      if (
        tables.has("fork_automation_bindings") &&
        tables.has("scheduled_tasks") &&
        tables.has("scheduled_task_request_incarnations")
      )
        yield* sql`UPDATE scheduled_tasks AS t SET link_origin_json=json_set(link_origin_json,'$.access','full-access')
        WHERE link_origin_json IS NOT NULL AND json_extract(link_origin_json,'$.access') IS NULL AND EXISTS(
          SELECT 1 FROM fork_automation_bindings b JOIN fork_automation_certificates c ON c.id=b.certificate_id
          JOIN scheduled_task_request_incarnations i ON i.task_id=b.resource_id
          JOIN json_each(c.certificate_json,'$.graph.records') n
          WHERE b.kind='schedule' AND b.resource_id=t.task_id AND c.disabled=0
            AND json_extract(t.schedule_json,'$.certificateId')=c.id
            AND json_extract(c.certificate_json,'$.binding.incarnation')=i.incarnation
            AND json_extract(c.certificate_json,'$.binding.kind')='schedule'
            AND json_extract(n.value,'$.environmentId')=json_extract(c.certificate_json,'$.audience')
            AND json_extract(c.certificate_json,'$.binding.resourceId')=t.task_id
            AND json_extract(c.certificate_json,'$.binding.projectId')=t.project_id
            AND json_extract(n.value,'$.record.sessionId')=json_extract(t.link_origin_json,'$.sessionId')
            AND json_extract(c.certificate_json,'$.ceiling.resourceScope')='environment-resources'
            AND json_extract(c.certificate_json,'$.ceiling.onward')=1
            AND json_extract(c.certificate_json,'$.ceiling.runtimeMode')='full-access'
            AND json_extract(c.certificate_json,'$.ceiling.interactionMode')='default')`;
      yield* sql`CREATE TABLE fork_link_origins_migrated (completed INTEGER PRIMARY KEY)`;
    }),
  );
});
