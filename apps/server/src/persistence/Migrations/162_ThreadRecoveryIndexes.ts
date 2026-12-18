import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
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
