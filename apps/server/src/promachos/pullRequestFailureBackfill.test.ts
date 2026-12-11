import { assert, it } from "@effect/vitest";
import { EventId, ThreadId, type OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import { backfillPullRequestFailures } from "./pullRequestFailureBackfill.ts";
import queued from "./fixtures/pull-request-wake-00c646af-queued.json" with { type: "json" };
import promoted from "./fixtures/pull-request-wake-00c646af-promoted.json" with { type: "json" };

// Rows a real 00c646af run wrote (runtimeLayer.test.ts, "wakes a busy thread once"): a failed
// wake for #12, #13 and #14 queued behind a busy run at event 24; then #12 was unwatched, so the
// wake was pruned to #13 and #14 at event 31 and promoted.
const threadId = ThreadId.make("runtime-pull-request-watch-pass-true");
const wakeId = queued.orchestration_v2_projection_messages.find((row) =>
  row.message_id.startsWith("message:pr-watch:"),
)!.message_id;

it.effect.each([
  { name: "queued", rows: queued, rewrittenAfterUpgrade: false },
  { name: "pruned and promoted", rows: promoted, rewrittenAfterUpgrade: false },
  {
    name: "pruned, promoted and rewritten after the upgrade",
    rows: promoted,
    rewrittenAfterUpgrade: true,
  },
])(
  "records every pull request a $name pre-upgrade wake ever reported failing",
  ({ rows, rewrittenAfterUpgrade }) =>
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
      const projections = Context.get(services, ProjectionStore.ProjectionStoreV2);
      for (const [table, tableRows] of Object.entries(rows)) {
        for (const row of tableRows) yield* sql`INSERT INTO ${sql(table)} ${sql.insert(row)}`;
      }
      const before = yield* projections.getThreadProjection(threadId);
      assert.isUndefined(before.thread.pullRequestFailures);
      if (rewrittenAfterUpgrade) {
        // The head's event sink records the wake's latest version before the backfill runs.
        const message = before.messages.find((candidate) => candidate.id === wakeId)!;
        yield* Context.get(services, EventSinkV2).write({
          events: [
            {
              id: EventId.make("event-wake-rewrite"),
              type: "message.updated",
              threadId,
              occurredAt: DateTime.makeUnsafe("2026-12-10T10:00:00.000Z"),
              payload: { ...message, text: `${message.text}\n` },
            } as OrchestrationV2DomainEvent,
          ],
        });
        const recorded = (yield* projections.getThread(threadId)).pullRequestFailures ?? [];
        assert.deepEqual(
          recorded.map((failure) => failure.number),
          [13, 14],
        );
        assert.isTrue(recorded.every((failure) => (failure.sequence ?? 0) > 31));
      }

      yield* backfillPullRequestFailures.pipe(Effect.provide(services));
      const record = (yield* projections.getThread(threadId)).pullRequestFailures ?? [];
      const expected = [12, 13, 14].map((number) => [wakeId, number, 24]);
      assert.deepEqual(
        record
          .map((failure) => [failure.wakeId, failure.number, failure.sequence])
          .toSorted((left, right) => Number(left[1]) - Number(right[1])),
        expected,
      );

      // It runs once; run again, it adds nothing.
      yield* sql`DELETE FROM orchestration_v2_projection_metadata
      WHERE projection_name = 'promachos-pull-request-failures-backfill'`;
      yield* backfillPullRequestFailures.pipe(Effect.provide(services));
      assert.deepEqual((yield* projections.getThread(threadId)).pullRequestFailures, record);
    }).pipe(Effect.scoped),
);
