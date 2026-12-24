import { ensureThreadRecoveryIndexes } from "./forkThreadRecoveryIndexes.ts";
import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import { checkMigrations, migrationManifest, runMigrations } from "./Migrations.ts";

const database = NodeSqliteClient.layer({ filename: ":memory:" });
const deployed = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* runMigrations({ toMigrationInclusive: 161 });
  yield* sql`INSERT INTO effect_sql_migrations(migration_id,name) VALUES (162,'ThreadRecoveryIndexes')`;
});
it.effect("upgrades the deployed fork without skipping upstream 162", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* deployed;
    yield* ensureThreadRecoveryIndexes;
    assert.equal((yield* checkMigrations()).latest, 161);
    const expected: Array<readonly [number, string]> = [
      [162, "LegacyCommandReceiptsIndex"],
      [163, "ThreadMessageCjkSearch"],
      ...migrationManifest.filter(([id]) => id > 163),
    ];
    assert.deepStrictEqual(yield* runMigrations(), expected);
    const rows = yield* sql<{
      id: number;
      name: string;
    }>`SELECT migration_id AS id,name FROM effect_sql_migrations WHERE migration_id>=162 ORDER BY migration_id`;
    assert.deepStrictEqual(
      rows.map(({ id, name }) => [id, name] as const),
      expected,
    );
    yield* ensureThreadRecoveryIndexes;
    yield* checkIndexes;
  }).pipe(Effect.provide(database)),
);
it.effect("rejects later history after fork 162", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* deployed;
    yield* ensureThreadRecoveryIndexes;
    yield* sql`INSERT INTO effect_sql_migrations(migration_id,name) VALUES (163,'ThreadMessageCjkSearch')`;
    const error = yield* Effect.flip(runMigrations());
    assert.ok("kind" in error && error.kind === "BadState");
  }).pipe(Effect.provide(database)),
);
const checkIndexes = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ name: string }>`SELECT name FROM sqlite_master WHERE type='index'`;
  const names = rows.map((row) => row.name);
  for (const name of [
    "orchestration_v2_projection_threads_parent_idx",
    "orchestration_v2_projection_run_attempts_native_idx",
    "orchestration_v2_projection_threads_compaction_idx",
  ])
    assert.include(names, name);
  assert.notInclude(names, "contextmd_running_native_thread_idx");
});
it.effect("installs recovery indexes once on a fresh database", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* runMigrations();
    yield* sql`CREATE INDEX contextmd_running_native_thread_idx ON orchestration_v2_projection_threads(thread_id)`;
    yield* ensureThreadRecoveryIndexes;
    yield* checkIndexes;
    yield* sql`PRAGMA query_only=ON`;
    yield* ensureThreadRecoveryIndexes;
  }).pipe(Effect.provide(database)),
);
