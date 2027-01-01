import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export const UNUSED_V1_PROJECTION_TABLES = [
  "projection_thread_activities",
  "projection_turns",
  "projection_thread_proposed_plans",
  "projection_pending_approvals",
  "projection_state",
  "checkpoint_diff_blobs",
] as const;

// Drops the six unused V1 projection tables on already-migrated Chromeria databases where
// migration 63 previously ran as a no-op. Checks sqlite_master read-only first so steady-state
// startups and CLI commands avoid taking a write lock.
export const dropUnusedV1Projections = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const present = yield* sql<{ readonly name: string }>`
    SELECT name FROM sqlite_master
    WHERE type = 'table' AND ${sql.in("name", UNUSED_V1_PROJECTION_TABLES)}
  `.pipe(NodeSqliteClient.readOnly);
  if (present.length === 0) return;
  for (const table of UNUSED_V1_PROJECTION_TABLES) {
    yield* sql.unsafe(`DROP TABLE IF EXISTS ${table}`);
  }
}).pipe(Effect.withSpan("Sqlite.dropUnusedV1Projections"));
