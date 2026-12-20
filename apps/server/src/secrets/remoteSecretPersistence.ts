import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/** SQL-only hooks run in the existing credential/link owner's transaction. */
export const schema = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE IF NOT EXISTS remote_secret_requests (
    request_id TEXT PRIMARY KEY, environment_id TEXT NOT NULL, generation TEXT NOT NULL,
    namespace TEXT NOT NULL, origin_json TEXT NOT NULL, source_record_id TEXT NOT NULL,
    session_id TEXT NOT NULL, credential_identity TEXT NOT NULL, key_digest TEXT NOT NULL,
    input_digest TEXT NOT NULL, project_id TEXT NOT NULL, family TEXT NOT NULL,
    status TEXT NOT NULL, attempt_id TEXT, consumer_json TEXT, expires_at REAL NOT NULL,
    UNIQUE(environment_id,generation,namespace,key_digest))`;
  yield* sql`CREATE TABLE IF NOT EXISTS remote_secret_consumers (operation_id TEXT PRIMARY KEY, namespace TEXT NOT NULL, client_key TEXT NOT NULL, input_digest TEXT NOT NULL, generation TEXT NOT NULL, environment_id TEXT NOT NULL, query_json TEXT NOT NULL, UNIQUE(namespace,client_key))`;
  yield* sql`CREATE TABLE IF NOT EXISTS remote_secret_obligations (
    request_id TEXT PRIMARY KEY, environment_id TEXT NOT NULL, generation TEXT NOT NULL,
    thread_id TEXT NOT NULL, run_id TEXT NOT NULL, turn_item_id TEXT NOT NULL, origin_json TEXT NOT NULL,
    create_json TEXT NOT NULL, authority_json TEXT NOT NULL, attempt_id TEXT NOT NULL,
    pending INTEGER NOT NULL DEFAULT 0, ack_json TEXT, expires_at REAL NOT NULL)`;
});

export const initializeRoutes = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* schema;
  yield* sql`CREATE TABLE IF NOT EXISTS remote_secret_routes (
    generation TEXT PRIMARY KEY, environment_id TEXT NOT NULL, secret_name TEXT NOT NULL, urls_json TEXT NOT NULL
  )`;
  // Unlink could precede the upgrade while the destination was offline.
  // Leave the original routes intact for rollback.
  const columns = yield* sql<{ name: string }>`PRAGMA table_info(fork_automation_retired_links)`;
  if (columns.length === 0) return;
  const urls = columns.some((column) => column.name === "paired_primary_origin")
    ? sql`CASE WHEN paired_primary_origin IS NULL THEN urls_json
        ELSE json_insert(urls_json, '$[#]', paired_primary_origin) END`
    : sql`urls_json`;
  yield* sql`INSERT INTO remote_secret_routes (generation, environment_id, secret_name, urls_json)
    SELECT generation, environment_id, secret_name, ${urls}
    FROM fork_automation_retired_links r WHERE EXISTS (
      SELECT 1 FROM remote_secret_obligations o
      WHERE o.environment_id=r.environment_id AND o.generation=r.generation
        AND o.pending=1 AND o.ack_json IS NULL
    ) ON CONFLICT(generation) DO NOTHING`;
});

export const invalidateLink = Effect.fn("remoteSecretPersistence.invalidateLink")(function* (
  environmentId: string,
  generation: string,
) {
  const sql = yield* SqlClient.SqlClient;
  yield* schema;
  yield* sql`UPDATE remote_secret_obligations SET pending=1 WHERE environment_id=${environmentId} AND generation=${generation} AND ack_json IS NULL`;
});
export const invalidateSessions = Effect.fn("remoteSecretPersistence.invalidateSessions")(
  function* (sessionIds: ReadonlyArray<string>) {
    if (sessionIds.length === 0) return;
    const sql = yield* SqlClient.SqlClient;
    yield* schema;
    // A locally observed destination revocation denies immediately; protected copy cleanup is replayable.
    yield* sql`UPDATE remote_secret_requests SET status='retired' WHERE ${sql.in("session_id", sessionIds)} AND status NOT IN ('consumed','declined','retired')`;
  },
);

export const reconcileObligations = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const initialized = yield* sql<{
    name: string;
  }>`SELECT name FROM sqlite_master WHERE name='remote_secret_obligations'`;
  if (initialized.length === 0) return;
  const active =
    yield* sql`SELECT 1 FROM remote_secret_obligations WHERE pending=0 AND ack_json IS NULL LIMIT 1`;
  if (active.length === 0) return;
  const tables = yield* sql<{
    name: string;
  }>`SELECT name FROM sqlite_master WHERE name='orchestration_v2_projection_runs'`;
  if (tables.length === 0) return;
  const now = yield* Clock.currentTimeMillis;
  yield* sql`UPDATE remote_secret_obligations SET pending=1 WHERE ack_json IS NULL AND EXISTS(
    SELECT 1 FROM peer_environment_links p WHERE p.environment_id=remote_secret_obligations.environment_id
    AND round(unixepoch(p.expires_at,'subsec')*1000)<=${now})`;
  yield* sql`UPDATE remote_secret_obligations SET pending=1 WHERE ack_json IS NULL AND (
    expires_at <= ${now} OR
    EXISTS(SELECT 1 FROM orchestration_v2_projection_turn_items i WHERE i.turn_item_id=remote_secret_obligations.turn_item_id
      AND i.thread_id=remote_secret_obligations.thread_id AND json_extract(i.payload_json,'$.secretStatus')='cancelled') OR
    NOT EXISTS(SELECT 1 FROM orchestration_v2_projection_runs r JOIN orchestration_v2_projection_threads t ON t.thread_id=r.thread_id
      WHERE r.run_id=remote_secret_obligations.run_id AND r.thread_id=remote_secret_obligations.thread_id
      AND r.status IN ('preparing','starting','running') AND t.deleted_at IS NULL AND json_extract(t.payload_json,'$.archivedAt') IS NULL))`;
});
