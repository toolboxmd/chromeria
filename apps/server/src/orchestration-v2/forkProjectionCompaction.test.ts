import { assert, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import * as Sqlite from "../persistence/Sqlite.ts";
import {
  compactSettledToolOutputs,
  runBoundedIncrementalVacuum,
  SETTLED_TOOL_OUTPUT_MAX_BYTES,
} from "./forkProjectionCompaction.ts";

const makeLargeOutput = (tag: string, size = 16_384) =>
  `${tag}-HEAD-${"x".repeat(size)}-${tag}-TAIL`;

it.effect(
  "compacts oversized command_execution and dynamic_tool outputs on threads settled >14d ago while preserving recent threads, inline work outputs, bareReceipt, and nativeItemRef",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = DateTime.makeUnsafe("2026-12-16T00:00:00.000Z");
      const oldIso = "2026-11-01T00:00:00.000Z";
      const recentIso = "2026-12-10T00:00:00.000Z";

      const insertThread = (id: string, updatedAt: string, settledAt: string | null) =>
        sql`
          INSERT INTO orchestration_v2_projection_threads (
            thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
            created_at, updated_at, archived_at, deleted_at, payload_json
          ) VALUES (
            ${id}, 'project-1', ${id}, 'codex', 'full-access', 'default',
            ${updatedAt}, ${updatedAt}, NULL, NULL,
            ${JSON.stringify({
              id,
              projectId: "project-1",
              title: id,
              createdAt: updatedAt,
              updatedAt,
              settledAt,
            })}
          )
        `;

      const insertItem = (input: {
        readonly threadId: string;
        readonly itemId: string;
        readonly type: string;
        readonly inlineWorkOutput: number;
        readonly updatedAt: string;
        readonly payload: Record<string, unknown>;
      }) =>
        sql`
          INSERT INTO orchestration_v2_projection_turn_items (
            thread_id, turn_item_id, run_id, ordinal, type, status, updated_at, inline_work_output, payload_json
          ) VALUES (
            ${input.threadId}, ${input.itemId}, 'run-1', 1, ${input.type}, 'completed',
            ${input.updatedAt}, ${input.inlineWorkOutput}, ${JSON.stringify(input.payload)}
          )
        `;

      yield* insertThread("thread-old-settled", oldIso, oldIso);
      yield* insertThread("thread-recent-settled", recentIso, recentIso);
      yield* insertThread("thread-old-unsettled", oldIso, null);

      const largeCmd = makeLargeOutput("CMD");
      const largeTool = makeLargeOutput("TOOL");
      const largeInline = makeLargeOutput("INLINE");
      const largeRecent = makeLargeOutput("RECENT");
      const largeUnsettled = makeLargeOutput("UNSETTLED");
      const largeOtherType = makeLargeOutput("OTHER");

      yield* insertItem({
        threadId: "thread-old-settled",
        itemId: "item-cmd",
        type: "command_execution",
        inlineWorkOutput: 0,
        updatedAt: oldIso,
        payload: {
          id: "item-cmd",
          type: "command_execution",
          input: "cat big.log",
          output: largeCmd,
          exitCode: 0,
          bareReceipt: { kind: "bare", digest: "abc" },
          nativeItemRef: { provider: "codex", nativeId: "native-cmd-1" },
        },
      });
      yield* insertItem({
        threadId: "thread-old-settled",
        itemId: "item-dynamic",
        type: "dynamic_tool",
        inlineWorkOutput: 0,
        updatedAt: oldIso,
        payload: {
          id: "item-dynamic",
          type: "dynamic_tool",
          toolName: "read_file",
          input: { path: "big.txt" },
          output: { text: largeTool },
          nativeItemRef: { provider: "claudeAgent", nativeId: "native-tool-2" },
        },
      });
      yield* insertItem({
        threadId: "thread-old-settled",
        itemId: "item-inline",
        type: "command_execution",
        inlineWorkOutput: 1,
        updatedAt: oldIso,
        payload: {
          id: "item-inline",
          type: "command_execution",
          input: "inline cmd",
          output: largeInline,
        },
      });
      yield* insertItem({
        threadId: "thread-old-settled",
        itemId: "item-other",
        type: "reasoning",
        inlineWorkOutput: 0,
        updatedAt: oldIso,
        payload: {
          id: "item-other",
          type: "reasoning",
          output: largeOtherType,
        },
      });
      yield* insertItem({
        threadId: "thread-recent-settled",
        itemId: "item-recent",
        type: "command_execution",
        inlineWorkOutput: 0,
        updatedAt: recentIso,
        payload: {
          id: "item-recent",
          type: "command_execution",
          input: "recent",
          output: largeRecent,
        },
      });
      yield* insertItem({
        threadId: "thread-old-unsettled",
        itemId: "item-unsettled",
        type: "command_execution",
        inlineWorkOutput: 0,
        updatedAt: oldIso,
        payload: {
          id: "item-unsettled",
          type: "command_execution",
          input: "unsettled",
          output: largeUnsettled,
        },
      });

      const firstPass = yield* compactSettledToolOutputs(sql, now);
      assert.equal(firstPass, 2);
      // Idempotent on second pass.
      const secondPass = yield* compactSettledToolOutputs(sql, now);
      assert.equal(secondPass, 0);

      const readPayload = (threadId: string, itemId: string) =>
        sql<{ readonly payload_json: string }>`
          SELECT payload_json FROM orchestration_v2_projection_turn_items
          WHERE thread_id = ${threadId} AND turn_item_id = ${itemId}
        `.pipe(Effect.map((rows) => JSON.parse(rows[0]!.payload_json) as Record<string, unknown>));

      const cmd = yield* readPayload("thread-old-settled", "item-cmd");
      assert.isBelow(Buffer.byteLength(String(cmd.output), "utf8"), SETTLED_TOOL_OUTPUT_MAX_BYTES);
      assert.include(String(cmd.output), "CMD-HEAD-");
      assert.include(String(cmd.output), "-CMD-TAIL");
      assert.include(String(cmd.output), "compacted");
      assert.deepEqual(cmd.bareReceipt, { kind: "bare", digest: "abc" });
      assert.deepEqual(cmd.nativeItemRef, { provider: "codex", nativeId: "native-cmd-1" });

      const dynamic = yield* readPayload("thread-old-settled", "item-dynamic");
      assert.isBelow(
        Buffer.byteLength(String(dynamic.output), "utf8"),
        SETTLED_TOOL_OUTPUT_MAX_BYTES,
      );
      assert.include(String(dynamic.output), "TOOL-HEAD-");
      assert.include(String(dynamic.output), "-TOOL-TAIL");
      assert.deepEqual(dynamic.nativeItemRef, {
        provider: "claudeAgent",
        nativeId: "native-tool-2",
      });

      // Untouched items stay intact.
      assert.equal((yield* readPayload("thread-old-settled", "item-inline")).output, largeInline);
      assert.equal((yield* readPayload("thread-old-settled", "item-other")).output, largeOtherType);
      assert.equal(
        (yield* readPayload("thread-recent-settled", "item-recent")).output,
        largeRecent,
      );
      assert.equal(
        (yield* readPayload("thread-old-unsettled", "item-unsettled")).output,
        largeUnsettled,
      );

      yield* runBoundedIncrementalVacuum(sql);
    }).pipe(Effect.provide(Sqlite.layerMemory)),
);
