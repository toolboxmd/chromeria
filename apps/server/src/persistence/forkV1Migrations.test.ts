import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import { runMigrations } from "./Migrations.ts";
import { dropUnusedV1Projections, UNUSED_V1_PROJECTION_TABLES } from "./forkV1Migrations.ts";
it.effect("drops unused V1 projection tables on already-migrated databases", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* runMigrations({ toMigrationInclusive: 62 });
    yield* sql`INSERT INTO effect_sql_migrations (migration_id, name) VALUES (63, 'DropUnusedV1Projections')`;
    yield* runMigrations();
    // Simulate a pre-drop Chromeria database where migration 63 was a no-op.
    yield* dropUnusedV1Projections;
    const rows = yield* sql<{ readonly name: string }>`
      SELECT name FROM sqlite_master WHERE type = 'table'
    `;
    const tables = new Set(rows.map((row) => row.name));
    for (const dropped of UNUSED_V1_PROJECTION_TABLES) {
      assert.isFalse(tables.has(dropped), dropped);
    }
    assert.isTrue(tables.has("orchestration_command_receipts"));
    assert.isTrue(tables.has("projection_threads"));
    assert.isTrue(tables.has("projection_thread_messages"));
    // Second call is an idempotent no-op.
    yield* dropUnusedV1Projections;
  }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
);
