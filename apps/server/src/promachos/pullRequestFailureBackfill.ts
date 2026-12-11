import {
  EventId,
  OrchestrationV2Notification,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { recordPullRequestFailures } from "./pullRequestFailures.ts";

const BACKFILL_MARKER = "promachos-pull-request-failures-backfill";

interface WakeRow {
  readonly thread_id: string;
  readonly message_id: string;
  readonly created_at: string;
  readonly notification_json: string;
  readonly created_sequence: number | null;
}

const decodeNotification = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2Notification)),
);

/**
 * Fork (promachos-mode): records, once, the pull request failures of watch wakes written before
 * threads kept a failure record, including wakes still queued. Each entry takes its wake message's
 * persisted creation sequence and its message id, so it orders as written and stays one failure.
 */
export const backfillPullRequestFailures = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const eventSink = yield* EventSinkV2;
  const done = yield* sql`
    SELECT 1 FROM orchestration_v2_projection_metadata WHERE projection_name = ${BACKFILL_MARKER}
  `;
  if (done.length > 0) return;
  const rows = yield* sql<WakeRow>`
    SELECT
      message.thread_id,
      message.message_id,
      message.created_at,
      json_extract(message.payload_json, '$.notification') AS notification_json,
      (
        SELECT MIN(event.sequence) FROM orchestration_events AS event
        WHERE event.stream_id = message.thread_id
          AND event.event_type = 'message.updated'
          AND json_extract(event.payload_json, '$.id') = message.message_id
      ) AS created_sequence
    FROM orchestration_v2_projection_messages AS message
    WHERE json_extract(message.payload_json, '$.notification.source.kind') = 'monitor'
      AND json_type(message.payload_json, '$.notification.source.pullRequest') IS NOT NULL
      AND json_type(message.payload_json, '$.notification.sequence') IS NULL
    ORDER BY created_sequence
  `;
  const now = yield* DateTime.now;
  for (const row of rows) {
    const notification = decodeNotification(row.notification_json);
    if (notification._tag === "None" || notification.value.source.kind !== "monitor") continue;
    const { pullRequest, otherPullRequests = [] } = notification.value.source;
    if (pullRequest === undefined) continue;
    const thread = yield* projections.getThread(ThreadId.make(row.thread_id));
    const recorded = yield* recordPullRequestFailures(
      thread,
      {
        wakeId: row.message_id,
        outcome: notification.value.outcome,
        summary: notification.value.summary,
        failedAt: row.created_at,
        stamps: [pullRequest, ...otherPullRequests],
      },
      Effect.succeed([]),
    );
    if (recorded === null) continue;
    const known = new Set(
      (thread.pullRequestFailures ?? []).map(
        (failure) =>
          `${failure.wakeId}\u0000${failure.host}/${failure.repository}#${failure.number}`,
      ),
    );
    const added = recorded.added
      .filter(
        (failure) =>
          !known.has(
            `${failure.wakeId}\u0000${failure.host}/${failure.repository}#${failure.number}`,
          ),
      )
      .map((failure) =>
        row.created_sequence === null ? failure : { ...failure, sequence: row.created_sequence },
      );
    if (added.length === 0) continue;
    yield* eventSink.write({
      events: [
        {
          id: EventId.make(`event:pull-request-failures-backfill:${row.message_id}`),
          type: "thread.pull-request-failures-recorded",
          threadId: ThreadId.make(row.thread_id),
          occurredAt: now,
          payload: { added, evicted: [] },
        } as OrchestrationV2DomainEvent,
      ],
    });
  }
  yield* sql`
    INSERT INTO orchestration_v2_projection_metadata (projection_name, schema_version, last_sequence, updated_at)
    VALUES (${BACKFILL_MARKER}, 1, 0, ${DateTime.formatIso(now)})
    ON CONFLICT(projection_name) DO NOTHING
  `;
});

export const layer = Layer.effectDiscard(
  backfillPullRequestFailures.pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("Promachos pull request failure backfill failed", { cause }),
    ),
  ),
);
