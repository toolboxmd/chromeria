import {
  EventId,
  OrchestrationV2ConversationMessage,
  type OrchestrationV2PullRequestFailure,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { recordPullRequestFailures, wakePullRequestFailures } from "./pullRequestFailures.ts";

const BACKFILL_MARKER = "promachos-pull-request-failures-backfill";

const decodeMessage = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ConversationMessage)),
);

/**
 * Fork (promachos-mode): records, once, the pull request failures of watch wakes written before
 * threads kept a failure record. A pull request enters it if any version of its wake listed it
 * failing, at the first event that did, so a wake pruned before the upgrade keeps every failure.
 */
export const backfillPullRequestFailures = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const eventSink = yield* EventSinkV2;
  const done = yield* sql`
    SELECT 1 FROM orchestration_v2_projection_metadata WHERE projection_name = ${BACKFILL_MARKER}
  `;
  if (done.length > 0) return;
  const rows = yield* sql<{
    readonly sequence: number;
    readonly stream_id: string;
    readonly payload_json: string;
  }>`
    SELECT sequence, stream_id, payload_json FROM orchestration_events
    WHERE event_type = 'message.updated'
      AND json_extract(payload_json, '$.notification.source.kind') = 'monitor'
      AND json_type(payload_json, '$.notification.source.pullRequest') IS NOT NULL
    ORDER BY sequence
  `;
  const byThread = new Map<string, Map<string, OrchestrationV2PullRequestFailure>>();
  for (const row of rows) {
    const message = Option.getOrUndefined(decodeMessage(row.payload_json));
    if (message === undefined) continue;
    const failures = byThread.get(row.stream_id) ?? new Map();
    byThread.set(row.stream_id, failures);
    for (const failure of wakePullRequestFailures(message, row.sequence)) {
      const key = `${failure.wakeId}\u0000${failure.host}/${failure.repository}#${failure.number}`;
      if (!failures.has(key)) failures.set(key, failure);
    }
  }
  const now = yield* DateTime.now;
  for (const [threadId, failures] of byThread) {
    if (failures.size === 0) continue;
    const thread = yield* projections
      .getThread(ThreadId.make(threadId))
      .pipe(Effect.orElseSucceed(() => null));
    if (thread === null) continue;
    // Eviction waits for the next live failure, which loads the thread's reports.
    const recorded = yield* recordPullRequestFailures(
      thread,
      [...failures.values()],
      Effect.succeed([]),
    );
    if (recorded === null) continue;
    yield* eventSink.write({
      events: [
        {
          id: EventId.make(`event:pull-request-failures-backfill:${threadId}`),
          type: "thread.pull-request-failures-recorded",
          threadId: thread.id,
          occurredAt: now,
          payload: { added: recorded.added, evicted: [] },
        },
      ],
    });
  }
  yield* sql`
    INSERT INTO orchestration_v2_projection_metadata (projection_name, schema_version, last_sequence, updated_at)
    VALUES (${BACKFILL_MARKER}, 1, 0, ${DateTime.formatIso(now)})
    ON CONFLICT(projection_name) DO NOTHING
  `;
});

/** Runs the backfill beside startup, so a large store does not delay readiness. */
export const layer = Layer.effectDiscard(
  backfillPullRequestFailures.pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("Promachos pull request failure backfill failed", { cause }),
    ),
    Effect.forkScoped,
  ),
);
