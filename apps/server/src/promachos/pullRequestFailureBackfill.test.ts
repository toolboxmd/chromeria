import { assert, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  OrchestrationV2AppThread,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import { backfillPullRequestFailures } from "./pullRequestFailureBackfill.ts";

const now = DateTime.makeUnsafe("2026-12-10T10:00:00.000Z");
const threadId = ThreadId.make("thread-upgrade");
const instanceId = ProviderInstanceId.make("codex");
const wakeId = MessageId.make("wake-upgrade");
const thread = Schema.decodeSync(OrchestrationV2AppThread)({
  id: threadId,
  projectId: "project-upgrade",
  title: "Upgrade",
  providerInstanceId: instanceId,
  modelSelection: { instanceId, model: "gpt-5.4" },
  runtimeMode: "full-access",
  interactionMode: "default",
  branch: null,
  worktreePath: null,
  activeProviderThreadId: null,
  lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
  forkedFrom: null,
  createdBy: "user",
  creationSource: "web",
  createdAt: now,
  updatedAt: now,
  archivedAt: null,
  settledOverride: null,
  settledAt: null,
  lastVisitedAt: null,
  deletedAt: null,
});
const stamp = (number: number, outcome: "failed" | "completed") => ({
  host: "github.com",
  repository: "example/repo",
  number,
  watchStartedAt: "2026-12-10T09:00:00.000Z",
  headSha: `head${number}`,
  section: { text: `#${number}`, outcome, summary: `#${number}: checks ${outcome}` },
});

it.effect("records a failed watch wake queued before threads kept a failure record, once", () =>
  Effect.gen(function* () {
    const services = yield* Layer.build(
      Layer.mergeAll(
        ProviderReplayHarness.layerWithRegistry(
          { name: "pull-request-failure-backfill" },
          ProviderAdapterRegistry.layerFromAdapters([]),
          { runEffectWorker: false },
        ),
        OrchestrationEventStore.layer,
        ProjectStore.layer,
      ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
    );
    const sql = Context.get(services, SqlClient.SqlClient);
    const eventSink = Context.get(services, EventSinkV2);
    const projections = Context.get(services, ProjectionStore.ProjectionStoreV2);
    const write = (id: string, event: Record<string, unknown>) =>
      eventSink.write({
        events: [
          { id: EventId.make(id), threadId, occurredAt: now, ...event },
        ] as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
      });
    yield* write("event-thread", { type: "thread.created", payload: thread });
    const [written] = yield* write("event-wake", {
      type: "message.updated",
      payload: {
        id: wakeId,
        threadId,
        runId: null,
        nodeId: null,
        role: "user",
        text: "#7 failed, #8 failed, #9 passed",
        attachments: [],
        streaming: false,
        createdBy: "agent",
        creationSource: "server",
        createdAt: now,
        updatedAt: now,
        notification: {
          source: {
            kind: "monitor",
            pullRequest: stamp(7, "failed"),
            otherPullRequests: [stamp(8, "failed"), stamp(9, "completed")],
          },
          outcome: "failed",
          summary: "2 pull requests failed",
        },
      },
    });
    // The store as 00c646af left it: no write sequence on the wake, no record on the thread.
    for (const table of ["orchestration_v2_projection_messages", "orchestration_events"]) {
      yield* sql`
        UPDATE ${sql(table)} SET payload_json = json_remove(payload_json, '$.notification.sequence')
      `;
    }
    const before = yield* projections.getThreadProjection(threadId);
    assert.isUndefined(before.messages[0]?.notification?.sequence);
    assert.isUndefined(before.thread.pullRequestFailures);

    yield* backfillPullRequestFailures.pipe(Effect.provide(services));
    const expected = [7, 8].map((number) => ({
      wakeId,
      host: "github.com",
      repository: "example/repo",
      number,
      summary: `#${number}: checks failed`,
      failedAt: DateTime.formatIso(now),
      sequence: written!.sequence,
    }));
    assert.deepEqual((yield* projections.getThread(threadId)).pullRequestFailures, expected);

    // A restart neither repeats the pass nor, run again, duplicates what it recorded.
    yield* backfillPullRequestFailures.pipe(Effect.provide(services));
    yield* sql`DELETE FROM orchestration_v2_projection_metadata
      WHERE projection_name = 'promachos-pull-request-failures-backfill'`;
    yield* backfillPullRequestFailures.pipe(Effect.provide(services));
    assert.deepEqual((yield* projections.getThread(threadId)).pullRequestFailures, expected);
  }).pipe(Effect.scoped),
);
