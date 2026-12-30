import {
  canHideNoReplyMarker,
  isFailedSendToUserToolItem,
  isRunActionTurnItem,
  NO_REPLY_MARKER,
  stripNoReplyMarker,
} from "@t3tools/shared/noReply";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { cjkSearchPairs, readableSearchText } from "../orchestration-v2/messageSearchIndex.ts";

const RUN_BATCH = 500;
const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

/**
 * Fork: projections written before ingestion stripped `[[no-reply]]` keep the marker as text.
 * Rewrites them once, as ingestion now stores them, outside the numbered migrations upstream owns.
 */
export const backfillNoReplyMarkers = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE IF NOT EXISTS fork_no_reply_backfill (id INTEGER PRIMARY KEY)`;
  if ((yield* sql`SELECT 1 FROM fork_no_reply_backfill WHERE id = 1`).length > 0) return;
  yield* sql.withTransaction(
    Effect.gen(function* () {
      const messages = yield* sql<{
        readonly message_id: string;
        readonly run_id: string | null;
        readonly text: string;
        readonly has_attachments: number;
      }>`
        SELECT message_id, run_id, json_extract(payload_json, '$.text') AS text,
          coalesce(json_array_length(json_extract(payload_json, '$.attachments')), 0) > 0
            AS has_attachments
        FROM orchestration_v2_projection_messages
        WHERE role = 'assistant' AND streaming = 0
          AND instr(payload_json, ${NO_REPLY_MARKER}) > 0
          AND json_valid(payload_json) AND json_type(payload_json, '$.text') = 'text'
      `;
      const rewrites = messages.flatMap((row) => {
        const text = stripNoReplyMarker(row.text);
        return text === row.text ? [] : [{ ...row, text }];
      });
      const quietRunIds = [
        ...new Set(rewrites.flatMap((row) => (row.text === "" && row.run_id ? [row.run_id] : []))),
      ];
      const runsWithUser = new Set<string>();
      const runsWithActionItem = new Set<string>();
      const runsWithFailedSendToUser = new Set<string>();
      const attachedMessageIds = new Set<string>();
      for (let start = 0; start < quietRunIds.length; start += RUN_BATCH) {
        const runIds = quietRunIds.slice(start, start + RUN_BATCH);
        const users = yield* sql<{ readonly run_id: string }>`
          SELECT DISTINCT run_id FROM orchestration_v2_projection_messages
          WHERE run_id IN ${sql.in(runIds)} AND role = 'user' AND json_valid(payload_json)
            AND coalesce(json_extract(payload_json, '$.createdBy'), 'user') = 'user'
            AND json_extract(payload_json, '$.scheduledTaskId') IS NULL
            AND json_extract(payload_json, '$.senderThreadId') IS NULL
            AND json_extract(payload_json, '$.idleCompaction') IS NULL
        `;
        for (const row of users) runsWithUser.add(row.run_id);
        const items = yield* sql<{
          readonly run_id: string;
          readonly type: string;
          readonly status: string;
          readonly tool_name: string | null;
          readonly input: unknown;
          readonly tool_payload: string | null;
          readonly message_id: string | null;
          readonly attachment_count: number;
        }>`
          SELECT run_id, type, status,
            json_extract(payload_json, '$.toolName') AS tool_name,
            json_extract(payload_json, '$.input') AS input,
            CASE WHEN type = 'dynamic_tool' THEN payload_json END AS tool_payload,
            json_extract(payload_json, '$.messageId') AS message_id,
            coalesce(json_array_length(json_extract(payload_json, '$.attachments')), 0)
              AS attachment_count
          FROM orchestration_v2_projection_turn_items
          WHERE run_id IN ${sql.in(runIds)} AND json_valid(payload_json)
        `;
        for (const row of items) {
          if (row.type === "assistant_message" && row.message_id && row.attachment_count > 0) {
            attachedMessageIds.add(row.message_id);
          }
          const tool = row.tool_payload === null ? Option.none() : decodeJson(row.tool_payload);
          const item = {
            type: row.type,
            toolName: row.tool_name,
            status: row.status,
            input: row.input,
            output:
              Option.isSome(tool) && Predicate.isObject(tool.value) ? tool.value.output : undefined,
          };
          if (isFailedSendToUserToolItem(item)) runsWithFailedSendToUser.add(row.run_id);
          else if (isRunActionTurnItem(item)) runsWithActionItem.add(row.run_id);
        }
      }
      const noReplyMessageIds = new Set<string>();
      for (const row of rewrites) {
        const noReply =
          row.text === "" &&
          !canHideNoReplyMarker({
            runHasUser: row.run_id !== null && runsWithUser.has(row.run_id),
            runHasActionItem: row.run_id !== null && runsWithActionItem.has(row.run_id),
            runHasFailedSendToUser: row.run_id !== null && runsWithFailedSendToUser.has(row.run_id),
            hasAttachments: row.has_attachments === 1 || attachedMessageIds.has(row.message_id),
          });
        if (noReply) noReplyMessageIds.add(row.message_id);
        const searchText = readableSearchText(row.text);
        yield* sql`
          UPDATE orchestration_v2_projection_messages
          SET payload_json = ${
            noReply
              ? sql`json_set(payload_json, '$.text', ${row.text}, '$.noReply', json('true'))`
              : sql`json_set(payload_json, '$.text', ${row.text})`
          },
            search_text = ${searchText},
            cjk_bigrams = ${cjkSearchPairs(searchText ?? row.text)}
          WHERE message_id = ${row.message_id}
        `;
      }

      const items = yield* sql<{
        readonly turn_item_id: string;
        readonly message_id: string | null;
        readonly text: string;
      }>`
        SELECT turn_item_id, json_extract(payload_json, '$.messageId') AS message_id,
          json_extract(payload_json, '$.text') AS text
        FROM orchestration_v2_projection_turn_items
        WHERE type = 'assistant_message' AND instr(payload_json, ${NO_REPLY_MARKER}) > 0
          AND json_valid(payload_json) AND json_type(payload_json, '$.text') = 'text'
          AND json_extract(payload_json, '$.streaming') IS NOT 1
      `;
      for (const row of items) {
        const text = stripNoReplyMarker(row.text);
        if (text === row.text) continue;
        const noReply = row.message_id !== null && noReplyMessageIds.has(row.message_id);
        yield* sql`
          UPDATE orchestration_v2_projection_turn_items
          SET payload_json = ${
            noReply
              ? sql`json_set(payload_json, '$.text', ${text}, '$.noReply', json('true'))`
              : sql`json_set(payload_json, '$.text', ${text})`
          }
          WHERE turn_item_id = ${row.turn_item_id}
        `;
      }

      // A quiet child run is no report: its task reads as one that ended without a result.
      const isMarker = (path: string) =>
        sql`trim(coalesce(json_extract(payload_json, ${path}), ''), char(32, 9, 10, 13, 12, 11)) = ${NO_REPLY_MARKER}`;
      const noResult = sql`CASE status WHEN 'completed'
        THEN 'Child task completed without an assistant result.'
        ELSE 'Child task ended with status ' || status || '.' END`;
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(payload_json, '$.result', ${noResult})
        WHERE json_valid(payload_json) AND ${isMarker("$.result")}
      `;
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_remove(payload_json, '$.followUpResult')
        WHERE json_valid(payload_json) AND ${isMarker("$.followUpResult")}
      `;
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(
          payload_json,
          '$.remoteChild.latestResult.text',
          '(The thread in the linked environment ended without a reply.)'
        )
        WHERE json_valid(payload_json) AND ${isMarker("$.remoteChild.latestResult.text")}
      `;
      yield* sql`
        UPDATE orchestration_v2_projection_turn_items
        SET payload_json = json_set(payload_json, '$.result', ${noResult})
        WHERE type = 'subagent' AND json_valid(payload_json) AND ${isMarker("$.result")}
      `;
      yield* sql`INSERT INTO fork_no_reply_backfill (id) VALUES (1)`;
    }),
  );
});
