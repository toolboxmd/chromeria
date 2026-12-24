import { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import type { MessageId, ScheduledTaskId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { CheckState } from "./state.ts";
import { deleteCheckState, ensureCheckSchema } from "./store.ts";

const decodeState = Schema.decodeUnknownOption(Schema.fromJsonString(CheckState));

// The stored forms upstream's row decoder accepts: a schedule, or one wrapped by accepted automation.
const decodeStored = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Union([
      ScheduledTask.fields.schedule,
      Schema.Struct({
        type: Schema.Literal("destination-automation-v1"),
        certificateId: Schema.String,
        schedule: ScheduledTask.fields.schedule,
      }),
    ]),
  ),
);

/** Whether `json` holds a one-time schedule that the run started at `lastRunAt` used up. */
const spentOnce = (json: string, lastRunAt: string) => {
  const stored = Option.getOrUndefined(decodeStored(json));
  if (stored === undefined) return false;
  const schedule = stored.type === "destination-automation-v1" ? stored.schedule : stored;
  if (schedule.type !== "once") return false;
  const at = Date.parse("at" in schedule ? schedule.at : schedule.runAt);
  return Date.parse(lastRunAt) >= at;
};

/**
 * Removes a one-time task, upstream's `runAt` or the fork's `at`, once the run that `startedAtIso`
 * dispatched completed. Outcome-checked and command tasks are kept: their check state owns the outcome.
 * With `messageId`, only while that message is still the task's pending outcome.
 */
export const deleteSpentOnceTask = Effect.fn("ScheduledTaskChecks.deleteSpentOnceTask")(function* (
  taskId: ScheduledTaskId,
  startedAtIso: string,
  messageId?: MessageId,
) {
  const sql = yield* SqlClient.SqlClient;
  yield* ensureCheckSchema;
  return yield* sql.withTransaction(
    Effect.gen(function* () {
      const [row] = yield* sql<{ schedule_json: string; state_json: string | null }>`
        SELECT schedule_json, state_json FROM scheduled_tasks
        LEFT JOIN fork_scheduled_task_checks USING (task_id)
        WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
          AND last_run_status = 'succeeded' AND next_run_at IS NULL
          AND (${messageId ?? null} IS NULL OR pending_outcome_message_id = ${messageId ?? null})
      `;
      if (row === undefined || !spentOnce(row.schedule_json, startedAtIso)) return false;
      if (row.state_json !== null) {
        const state = Option.getOrUndefined(decodeState(row.state_json));
        if (
          state === undefined ||
          state.kind === "command" ||
          state.checks.length > 0 ||
          state.runs.length > 0
        )
          return false;
      }
      const removed = yield* sql`
        DELETE FROM scheduled_tasks
        WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
          AND last_run_status = 'succeeded' AND next_run_at IS NULL
          AND schedule_json = ${row.schedule_json}
          AND (${messageId ?? null} IS NULL OR pending_outcome_message_id = ${messageId ?? null})
        RETURNING task_id
      `;
      if (removed.length === 0) return false;
      if (row.state_json !== null) yield* deleteCheckState(taskId);
      return true;
    }),
  );
});
