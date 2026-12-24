import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import { backfillNoReplyMarkers } from "./forkNoReplyBackfill.ts";
import { runMigrations } from "./Migrations.ts";

const at = "2026-12-01T00:00:00.000Z";

it.layer(NodeSqliteClient.layer({ filename: ":memory:" }))("forkNoReplyBackfill", (it) => {
  it.effect("rewrites stored markers once, as ingestion now stores them", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations();
      const message = (id: string, runId: string, role: string, payload: object) => sql`
        INSERT INTO orchestration_v2_projection_messages (
          message_id, thread_id, run_id, role, streaming, created_at, updated_at, payload_json
        ) VALUES (
          ${id}, 'thread:quiet', ${runId}, ${role}, 0, ${at}, ${at},
          ${JSON.stringify({ id, role, streaming: false, attachments: [], ...payload })}
        )
      `;
      const item = (
        id: string,
        runId: string,
        type: string,
        status: string,
        payload: object,
      ) => sql`
        INSERT INTO orchestration_v2_projection_turn_items (
          turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json
        ) VALUES (
          ${id}, 'thread:quiet', ${runId}, 1, ${type}, ${status}, ${at},
          ${JSON.stringify({ id, type, status, ...payload })}
        )
      `;
      // A person asked and the run did nothing: the quiet reply owes a "No reply" note.
      yield* message("user-ask", "run:asked", "user", { text: "Status?", createdBy: "user" });
      yield* message("reply-asked", "run:asked", "assistant", { text: " [[no-reply]]\n" });
      yield* item("item-asked", "run:asked", "assistant_message", "completed", {
        messageId: "reply-asked",
        text: "[[no-reply]]",
        streaming: false,
      });
      // A wake, and a person's run that acted: the quiet reply hides.
      yield* message("reply-wake", "run:wake", "assistant", { text: "[[no-reply]]" });
      yield* message("user-acted", "run:acted", "user", { text: "Fix it", createdBy: "user" });
      yield* item("cmd-acted", "run:acted", "command_execution", "completed", { input: "ls" });
      yield* message("reply-acted", "run:acted", "assistant", { text: "[[no-reply]]" });
      // A failed send_to_user also owes the note, even after another action.
      yield* message("user-failed", "run:failed", "user", { text: "Tell me", createdBy: "user" });
      yield* item("cmd-failed", "run:failed", "command_execution", "completed", { input: "ls" });
      yield* item("send-failed", "run:failed", "dynamic_tool", "completed", {
        toolName: "mcp__t3-code__send_to_user",
        output: { isError: true, content: [{ type: "text", text: "offline" }] },
      });
      yield* message("reply-failed", "run:failed", "assistant", { text: "[[no-reply]]" });
      // A boundary line strips; a quoted marker stays.
      yield* message("reply-tail", "run:wake", "assistant", { text: "Deployed.\n[[no-reply]]" });
      yield* message("reply-code", "run:wake", "assistant", { text: "```\n[[no-reply]]\n```" });
      yield* sql`
        INSERT INTO orchestration_v2_projection_subagents (
          subagent_id, thread_id, parent_node_id, provider, driver, provider_instance_id,
          origin, status, updated_at, payload_json
        ) VALUES (
          'task:quiet', 'thread:quiet', 'node:root', 'codex', 'codex', 'codex', 'app_owned',
          'completed', ${at},
          ${JSON.stringify({
            result: "[[no-reply]]",
            followUpResult: " [[no-reply]]",
            remoteChild: {
              label: "box",
              latestResult: { runId: "run:there", text: "[[no-reply]]" },
            },
          })}
        )
      `;
      yield* item("item-task", "run:task", "subagent", "completed", { result: "[[no-reply]]" });

      yield* backfillNoReplyMarkers;

      const messages = yield* sql<{
        readonly message_id: string;
        readonly text: string;
        readonly no_reply: number | null;
      }>`
        SELECT message_id, json_extract(payload_json, '$.text') AS text,
          json_extract(payload_json, '$.noReply') AS no_reply
        FROM orchestration_v2_projection_messages WHERE role = 'assistant' ORDER BY message_id
      `;
      assert.deepEqual(
        messages.map((row) => [row.message_id, row.text, row.no_reply]),
        [
          ["reply-acted", "", null],
          ["reply-asked", "", 1],
          ["reply-code", "```\n[[no-reply]]\n```", null],
          ["reply-failed", "", 1],
          ["reply-tail", "Deployed.", null],
          ["reply-wake", "", null],
        ],
      );
      // Search no longer finds a quiet reply by the marker's words; a quoted one stays findable.
      const searchHits = yield* sql<{ readonly message_id: string }>`
        SELECT messages.message_id
        FROM orchestration_v2_message_search AS search
        INNER JOIN orchestration_v2_projection_messages AS messages
          ON messages.rowid = search.rowid
        WHERE orchestration_v2_message_search MATCH '"no-reply"'
      `;
      assert.deepEqual(
        searchHits.map((row) => row.message_id),
        ["reply-code"],
      );
      const items = yield* sql<{
        readonly turn_item_id: string;
        readonly text: string | null;
        readonly no_reply: number | null;
        readonly result: string | null;
      }>`
        SELECT turn_item_id, json_extract(payload_json, '$.text') AS text,
          json_extract(payload_json, '$.noReply') AS no_reply,
          json_extract(payload_json, '$.result') AS result
        FROM orchestration_v2_projection_turn_items
        WHERE turn_item_id IN ('item-asked', 'item-task') ORDER BY turn_item_id
      `;
      assert.deepEqual(
        items.map((row) => [row.turn_item_id, row.text, row.no_reply, row.result]),
        [
          ["item-asked", "", 1, null],
          ["item-task", null, null, "Child task completed without an assistant result."],
        ],
      );
      const [task] = yield* sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM orchestration_v2_projection_subagents
      `;
      assert.deepEqual(JSON.parse(task!.payload_json), {
        result: "Child task completed without an assistant result.",
        remoteChild: {
          label: "box",
          latestResult: {
            runId: "run:there",
            text: "(The thread in the linked environment ended without a reply.)",
          },
        },
      });

      // It runs once: later startups skip the scan.
      yield* sql`
        UPDATE orchestration_v2_projection_messages
        SET payload_json = json_set(payload_json, '$.text', '[[no-reply]]')
        WHERE message_id = 'reply-wake'
      `;
      yield* backfillNoReplyMarkers;
      const [wake] = yield* sql<{ readonly text: string }>`
        SELECT json_extract(payload_json, '$.text') AS text
        FROM orchestration_v2_projection_messages WHERE message_id = 'reply-wake'
      `;
      assert.equal(wake!.text, "[[no-reply]]");
    }),
  );
});
