import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/**
 * Fork (promachos-mode): the thread a fork inherits rows from, so red lines can walk every fork
 * that inherits a thread's rows, deleted ones in between included. Keep the expression identical
 * to `forksOf` in promachos/failureLines.ts.
 */
export const ensureFailureLinesForkIndex = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE INDEX IF NOT EXISTS fork_projection_threads_fork_source_idx
    ON orchestration_v2_projection_threads(
      CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.forkedFrom.threadId') END
    )
  `;
});
