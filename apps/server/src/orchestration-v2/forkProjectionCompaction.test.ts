import * as NodeServices from "@effect/platform-node/NodeServices";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as TestClock from "effect/testing/TestClock";
import * as DatabaseMaintenance from "../persistence/DatabaseMaintenance.ts";
import { assert, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Statement from "effect/sql/Statement";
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

it.effect(
  "slices multi-byte UTF-8 and emoji outputs by UTF-8 byte budget without splitting surrogates and stays idempotent",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = DateTime.makeUnsafe("2026-12-16T00:00:00.000Z");
      const oldIso = "2026-11-01T00:00:00.000Z";

      yield* sql`
        INSERT INTO orchestration_v2_projection_threads (
          thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
          created_at, updated_at, archived_at, deleted_at, payload_json
        ) VALUES (
          'thread-utf8', 'project-1', 'utf8', 'codex', 'full-access', 'default',
          ${oldIso}, ${oldIso}, NULL, NULL,
          ${JSON.stringify({
            id: "thread-utf8",
            projectId: "project-1",
            title: "utf8",
            createdAt: oldIso,
            updatedAt: oldIso,
            settledAt: oldIso,
          })}
        )
      `;

      const cases = [
        { itemId: "box-drawing", output: "─".repeat(3000) }, // 9,000 UTF-8 bytes, 3,000 UTF-16 code units
        { itemId: "emoji-surrogates", output: "🚀".repeat(2500) }, // 10,000 UTF-8 bytes, surrogate pairs
        { itemId: "polish-text", output: "zażółć gęślą jaźń ".repeat(600) },
      ] as const;

      for (const [index, entry] of cases.entries()) {
        yield* sql`
          INSERT INTO orchestration_v2_projection_turn_items (
            thread_id, turn_item_id, run_id, ordinal, type, status, updated_at, inline_work_output, payload_json
          ) VALUES (
            'thread-utf8', ${entry.itemId}, 'run-1', ${index + 1}, 'command_execution', 'completed',
            ${oldIso}, 0,
            ${JSON.stringify({
              id: entry.itemId,
              type: "command_execution",
              input: "echo utf8",
              output: entry.output,
            })}
          )
        `;
      }

      assert.equal(yield* compactSettledToolOutputs(sql, now), 3);
      assert.equal(yield* compactSettledToolOutputs(sql, now), 0);

      for (const entry of cases) {
        const rows = yield* sql<{ readonly payload_json: string }>`
          SELECT payload_json FROM orchestration_v2_projection_turn_items
          WHERE thread_id = 'thread-utf8' AND turn_item_id = ${entry.itemId}
        `;
        const parsed = JSON.parse(rows[0]!.payload_json) as { readonly output: string };
        assert.isAtMost(
          Buffer.byteLength(parsed.output, "utf8"),
          SETTLED_TOOL_OUTPUT_MAX_BYTES,
          entry.itemId,
        );
        assert.isTrue(parsed.output.isWellFormed(), entry.itemId);
        assert.notInclude(parsed.output, "compacted 0 bytes", entry.itemId);
        assert.include(parsed.output, "compacted", entry.itemId);
      }
    }).pipe(Effect.provide(Sqlite.layerMemory)),
);

it.effect(
  "does not starve eligible oversized outputs behind >500 large-input small-output items",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-compaction-" });
      const dbPath = path.join(dir, "statev2.sqlite");
      const now = DateTime.makeUnsafe("2026-12-16T00:00:00.000Z");
      yield* TestClock.setTime(DateTime.toEpochMillis(now));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const oldIso = "2026-11-01T00:00:00.000Z";

        yield* sql`
        INSERT INTO orchestration_v2_projection_threads (
          thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
          created_at, updated_at, archived_at, deleted_at, payload_json
        ) VALUES (
          'thread-starve', 'project-1', 'starve', 'codex', 'full-access', 'default',
          ${oldIso}, ${oldIso}, NULL, NULL,
          ${JSON.stringify({
            id: "thread-starve",
            projectId: "project-1",
            title: "starve",
            createdAt: oldIso,
            updatedAt: oldIso,
            settledAt: oldIso,
          })}
        )
      `;

        const largeInputPayload = JSON.stringify({
          id: "big-input",
          type: "dynamic_tool",
          toolName: "write_file",
          input: { content: "A".repeat(10_000) },
          output: "ok",
        });
        yield* sql.withTransaction(
          Effect.forEach(
            Array.from({ length: 520 }, (_, i) => i),
            (i) =>
              sql`
              INSERT INTO orchestration_v2_projection_turn_items (
                thread_id, turn_item_id, run_id, ordinal, type, status, updated_at, inline_work_output, payload_json
              ) VALUES (
                'thread-starve', ${`large-input-${i}`}, 'run-1', ${i + 1}, 'dynamic_tool', 'completed',
                ${oldIso}, 0, ${largeInputPayload}
              )
            `,
            { discard: true },
          ),
        );

        for (const id of ["eligible-1", "eligible-2"]) {
          yield* sql`
          INSERT INTO orchestration_v2_projection_turn_items (
            thread_id, turn_item_id, run_id, ordinal, type, status, updated_at, inline_work_output, payload_json
          ) VALUES (
            'thread-starve', ${id}, 'run-1', 600, 'command_execution', 'completed',
            ${oldIso}, 0,
            ${JSON.stringify({
              id,
              type: "command_execution",
              input: "cat big.log",
              output: makeLargeOutput(id),
            })}
          )
        `;
        }

        assert.equal(yield* compactSettledToolOutputs(sql, now), 0);
      }).pipe(Effect.provide(Sqlite.layerFromPath(dbPath)));

      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const replaceOutput = sql`
        UPDATE orchestration_v2_projection_turn_items SET payload_json = '{"output":"newer"}'
        WHERE turn_item_id = 'eligible-1'
      `.pipe(Effect.orDie, Effect.asVoid);

        const race: Statement.Transformer = (statement) =>
          statement.compile()[0].includes("UPDATE orchestration_v2_projection_turn_items")
            ? replaceOutput.pipe(
                Effect.provideService(Statement.CurrentTransformer, (s) => Effect.succeed(s)),
                Effect.as(statement),
              )
            : Effect.succeed(statement);
        const count = yield* compactSettledToolOutputs(sql, now).pipe(
          Effect.provideService(Statement.CurrentTransformer, race),
        );
        assert.equal(count, 1);
        const [saved] =
          yield* sql`SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE turn_item_id = 'eligible-1'`;
        assert.equal(saved?.payload_json, '{"output":"newer"}');
        yield* sql`UPDATE orchestration_v2_projection_turn_items
        SET payload_json = ${JSON.stringify({ type: "dynamic_tool", toolName: "preview_snapshot", output: { text: makeLargeOutput("snapshot") } })}
        WHERE turn_item_id LIKE 'large-input-%'`;
      }).pipe(Effect.provide(Sqlite.layerFromPath(dbPath)));

      const doctor = yield* DatabaseMaintenance.DatabaseMaintenance;
      yield* doctor.compact(dbPath, yield* doctor.inspect(dbPath));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const [result] =
          yield* sql`SELECT count(*) AS compacted FROM orchestration_v2_projection_turn_items
          WHERE type='dynamic_tool' AND length(CAST(json_extract(payload_json,'$.output') AS BLOB)) <= ${SETTLED_TOOL_OUTPUT_MAX_BYTES}
          AND json_extract(payload_json,'$.output') LIKE '%compacted%'`;
        assert.equal(result?.compacted, 520);
      }).pipe(Effect.provide(Sqlite.layerFromPath(dbPath)));
    }).pipe(Effect.provide(DatabaseMaintenance.layer.pipe(Layer.provideMerge(NodeServices.layer)))),
);
