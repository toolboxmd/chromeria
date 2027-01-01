import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

import { makePersistenceLayers } from "../../testkit/PersistenceLayers.ts";
import * as EventSink from "./EventSink.ts";
import * as SharedIngestions from "./SharedIngestions.ts";

const { layerAll } = makePersistenceLayers();

/** One delivery whose writes are rows, and a way to make the enclosing COMMIT itself fail. */
const setup = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const sink = yield* EventSink.EventSinkV2;
  yield* sql`CREATE TABLE shared_writes (id INTEGER PRIMARY KEY)`;
  yield* sql`CREATE TABLE shared_orphans (
    id INTEGER REFERENCES shared_writes (id) DEFERRABLE INITIALLY DEFERRED
  )`;
  yield* sql`PRAGMA foreign_keys = ON`;
  let attempts = 0;
  const write = Effect.suspend(() => {
    attempts++;
    return sql`INSERT INTO shared_writes DEFAULT VALUES`.pipe(Effect.as(attempts));
  });
  return {
    sink,
    write,
    share: yield* SharedIngestions.make<number, SqlError.SqlError | "ingestion">(),
    delivery: {},
    breakCommit: sql`INSERT INTO shared_orphans VALUES (404)`,
    attempts: () => attempts,
    stored: sql`SELECT id FROM shared_writes`.pipe(Effect.map((rows) => rows.length)),
  };
});

it.effect("a delivery is written again after its ingestion or its commit failed, then shared", () =>
  Effect.gen(function* () {
    const h = yield* setup;
    const failed = yield* h.sink
      .withProviderBatch(h.share(h.delivery, Effect.fail("ingestion")))
      .pipe(Effect.exit);
    assert.isTrue(Exit.isFailure(failed));

    let reachedCommit = false;
    const uncommitted = yield* h.sink
      .withProviderBatch(
        h.share(h.delivery, h.write).pipe(
          Effect.andThen(h.breakCommit),
          Effect.tap(() => Effect.sync(() => void (reachedCommit = true))),
        ),
      )
      .pipe(Effect.exit);
    assert.isTrue(Exit.isFailure(uncommitted));
    assert.isTrue(reachedCommit);
    assert.equal(h.attempts(), 1);
    assert.equal(yield* h.stored, 0);

    for (let observer = 0; observer < 2; observer++) {
      assert.equal(yield* h.sink.withProviderBatch(h.share(h.delivery, h.write)), 2);
    }
    assert.equal(yield* h.stored, 1);
  }).pipe(Effect.provide(Layer.fresh(layerAll))),
);

it.effect("a late rollback keeps the entry a newer write left", () =>
  Effect.gen(function* () {
    const h = yield* setup;
    const forgotten = yield* Deferred.make<void>();
    const replaced = yield* Deferred.make<void>();
    const older = yield* h.sink
      .withProviderBatch(
        h
          .share(h.delivery, Effect.fail("ingestion"))
          .pipe(
            Effect.ignore,
            Effect.andThen(Deferred.succeed(forgotten, undefined)),
            Effect.andThen(Deferred.await(replaced)),
            Effect.andThen(Effect.fail("rolled back")),
          ),
      )
      .pipe(Effect.exit, Effect.forkScoped);
    yield* Deferred.await(forgotten);
    assert.equal(yield* h.share(h.delivery, Effect.succeed(1)), 1);
    yield* Deferred.succeed(replaced, undefined);
    assert.isTrue(Exit.isFailure(yield* Fiber.join(older)));
    assert.equal(yield* h.share(h.delivery, Effect.succeed(2)), 1);
  }).pipe(Effect.scoped, Effect.provide(Layer.fresh(layerAll))),
);
