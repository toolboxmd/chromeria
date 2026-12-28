import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Migrator from "effect/sql/Migrator";
import * as SqlClient from "effect/sql/SqlClient";

type Row = { readonly id: number; readonly name: string };

// The fork shipped 162 before upstream assigned that id to LegacyCommandReceiptsIndex.
export function reconciledForkThreadRecoveryHistory(history: ReadonlyArray<Row>) {
  if (
    history.some((row) => row.id > 162) ||
    !history.some((row) => row.id === 162 && row.name === "ThreadRecoveryIndexes")
  )
    return history;
  return history.filter((row) => row.id !== 162);
}

export const reconcileForkThreadRecoveryMigration = Effect.fn(
  "reconcileForkThreadRecoveryMigration",
)(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql.withTransaction(
    Effect.gen(function* () {
      const rows =
        yield* sql<Row>`SELECT migration_id AS id,name FROM effect_sql_migrations WHERE migration_id >= 162`;
      if (rows.length !== 1 || reconciledForkThreadRecoveryHistory(rows).length !== 0) {
        return yield* new Migrator.MigrationError({
          kind: "BadState",
          message: "Thread recovery migration history changed during upgrade.",
        });
      }
      yield* sql`DELETE FROM effect_sql_migrations WHERE migration_id=162 AND name='ThreadRecoveryIndexes'`;
    }),
  );
});

const indexes = [
  "orchestration_v2_projection_threads_parent_idx",
  "orchestration_v2_projection_run_attempts_native_idx",
  "orchestration_v2_projection_threads_compaction_idx",
];
export const ensureThreadRecoveryIndexes = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{
    name: string;
  }>`SELECT name FROM sqlite_master WHERE type='index' AND ${sql.in("name", [...indexes, "contextmd_running_native_thread_idx"])}`.pipe(
    NodeSqliteClient.readOnly,
  );
  if (rows.length === indexes.length && rows.every((row) => indexes.includes(row.name))) return;
  yield* sql`
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_parent_idx
    ON orchestration_v2_projection_threads(json_extract(payload_json, '$.lineage.parentThreadId'))
    WHERE json_valid(payload_json)
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_run_attempts_native_idx
    ON orchestration_v2_projection_run_attempts(json_extract(payload_json, '$.nativeThreadId'), status)
    WHERE json_valid(payload_json)
  `;
  yield* sql`DROP INDEX IF EXISTS contextmd_running_native_thread_idx`;
  yield* sql`
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_compaction_idx
    ON orchestration_v2_projection_threads(thread_id, updated_at, json_extract(payload_json, '$.settledAt'))
    WHERE deleted_at IS NULL AND json_valid(payload_json) AND json_type(payload_json, '$.settledAt') = 'text'
  `;
});
