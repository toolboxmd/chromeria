import * as NodeSqlite from "node:sqlite";
import { makePersistenceLayers } from "../../testkit/PersistenceLayers.ts";
import {
  EventId,
  MessageId,
  NodeId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as TestClock from "effect/testing/TestClock";
import * as DatabaseMaintenance from "../persistence/DatabaseMaintenance.ts";
import { prepareKnowledgeQueryIndexes } from "../contextmd/KnowledgeQuery.ts";
import { assert, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Statement from "effect/sql/Statement";
import * as SqlClient from "effect/sql/SqlClient";

import {
  makeThread,
  makeRun,
  makeNode,
  makeMessage,
  makeDynamicToolItem,
  threadCreatedEvent,
  runEvent,
  nodeUpdatedEvent,
  messageUpdatedEvent,
  turnItemUpdatedEvent,
  TEST_PROVIDER_INSTANCE_ID,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectionMaintenance from "./ProjectionMaintenance.ts";
import { THREAD_HISTORY_INLINE_WORK_ITEM_LIMIT } from "./threadHistoryPaging.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import {
  compactSettledToolOutputs,
  pruneSettledLeafNodes,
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

const old = DateTime.makeUnsafe("2026-11-01T00:00:00.000Z");
const nowForPruning = DateTime.makeUnsafe("2026-12-16T00:00:00.000Z");

it.effect(
  "prunes only terminal leaves and keeps the conversation and deferred work identical",
  () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(DateTime.toEpochMillis(nowForPruning));
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const threadId = ThreadId.make("old");
      const runId = RunId.make("run");
      const rootNodeId = NodeId.make("root");
      const attemptId = RunAttemptId.make("attempt");
      yield* store.apply(
        threadCreatedEvent("thread", makeThread(threadId, old, { settledAt: old })),
      );
      yield* store.apply(
        runEvent(
          "run",
          "run.created",
          makeRun(threadId, runId, old, { rootNodeId, activeAttemptId: attemptId }),
        ),
      );
      yield* store.apply({
        id: EventId.make("attempt"),
        type: "run-attempt.created",
        threadId,
        runId,
        occurredAt: old,
        payload: {
          id: attemptId,
          runId,
          attemptOrdinal: 1,
          rootNodeId,
          providerInstanceId: TEST_PROVIDER_INSTANCE_ID,
          providerThreadId: ProviderThreadId.make("provider"),
          providerTurnId: null,
          reason: "initial",
          status: "completed",
          startedAt: old,
          completedAt: old,
        },
      });
      for (const [id, kind, status, parent] of [
        ["root", "root_turn", "completed", null],
        ["tool", "tool_call", "completed", "root"],
        ["reply", "assistant_message", "completed", "root"],
        ["thought", "reasoning", "completed", "root"],
        ["parent", "tool_call", "completed", "root"],
        ["approval", "approval_request", "completed", "parent"],
        ["task", "subagent", "completed", "root"],
        ["input", "user_input_request", "completed", "root"],
        ["todo", "todo_list", "completed", "root"],
        ["plan", "plan", "completed", "root"],
        ["live", "tool_call", "running", "root"],
      ] as const) {
        yield* store.apply(
          nodeUpdatedEvent(
            id,
            makeNode(threadId, NodeId.make(id), old, {
              runId,
              rootNodeId,
              kind,
              status,
              parentNodeId: parent === null ? null : NodeId.make(parent),
            }),
          ),
        );
      }
      const message = makeMessage(threadId, MessageId.make("answer"), old, {
        runId,
        nodeId: NodeId.make("reply"),
        text: "finished",
      });
      yield* store.apply(messageUpdatedEvent("answer", message));
      // The last tool belongs to the root. Losing the leaf-to-attempt association splits this fold.
      const count = THREAD_HISTORY_INLINE_WORK_ITEM_LIMIT;
      yield* store.apply(
        turnItemUpdatedEvent("prompt", {
          ...makeDynamicToolItem(threadId, TurnItemId.make("prompt"), old, {
            runId,
            nodeId: rootNodeId,
          }),
          type: "user_message",
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("prompt"),
          inputIntent: "turn_start",
          text: "check",
          attachments: [],
        }),
      );
      for (let i = 1; i <= count; i++) {
        const tool = makeDynamicToolItem(threadId, TurnItemId.make("tool-" + i), old, {
          runId,
          ordinal: i + 1,
          nodeId: i === count ? rootNodeId : NodeId.make("tool"),
          output: { value: i },
        });
        yield* store.apply(turnItemUpdatedEvent("item-" + i, tool));
      }
      const base = makeDynamicToolItem(threadId, TurnItemId.make("thought"), old, {
        runId,
        nodeId: NodeId.make("thought"),
        ordinal: count + 2,
      });
      yield* store.apply(
        turnItemUpdatedEvent("reasoning", {
          ...base,
          type: "reasoning",
          text: "checked",
          streaming: false,
        }),
      );
      yield* store.apply(
        turnItemUpdatedEvent("assistant", {
          ...base,
          id: TurnItemId.make("reply"),
          nodeId: message.nodeId,
          ordinal: count + 3,
          type: "assistant_message",
          messageId: message.id,
          text: message.text,
          streaming: false,
        }),
      );
      const read = Effect.gen(function* () {
        const projection = yield* store.getThreadProjection(threadId);
        const window = yield* store.getThreadSnapshotWindow(threadId, {
          rowLimit: 500,
          userTurnLimit: 10,
          deferWork: true,
        });
        return {
          messages: projection.messages,
          items: projection.turnItems,
          records: yield* store.getThreadRecords(threadId, ["messages", "turnItems"]),
          page: yield* store.getTimelinePage(threadId, { view: "activity", limit: 500 }),
          folded: window.projection.visibleTurnItems,
        };
      });
      const before = yield* read;
      assert.equal(before.messages[0]?.text, "finished");
      assert.lengthOf(before.page.items, count + 3);
      assert.isTrue(before.folded.some((row) => row.item.deferredWork?.itemCount === count + 1));
      assert.equal((yield* maintenance.pruneEventStore()).prunedNodeCount, 3);
      assert.deepEqual(
        (yield* store.getThreadRecords(threadId, ["nodes"])).nodes.map((n) => n.id).sort(),
        ["approval", "input", "live", "parent", "plan", "root", "task", "todo"],
      );
      assert.deepEqual(yield* read, before);
    }).pipe(Effect.provide(makePersistenceLayers().layerAll)),
);

it.effect("resumes pruning after reopening SQLite and doctor drains both sides of the cursor", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-prune-" });
    const dbPath = path.join(dir, "statev2.sqlite");
    yield* TestClock.setTime(DateTime.toEpochMillis(nowForPruning));
    const db = Sqlite.layerFromPath(dbPath);
    const pass = Effect.gen(function* () {
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const sql = yield* SqlClient.SqlClient;
      const remaining = sql<{
        n: number;
      }>`SELECT count(*) AS n FROM orchestration_v2_projection_nodes
        WHERE thread_id='old'`.pipe(
        Effect.map((rows) => rows[0]!.n),
        Effect.orDie,
      );
      const before = yield* remaining;
      const stopAfterDelete = Effect.gen(function* () {
        if ((yield* remaining) < before) return yield* Effect.interrupt;
      });
      assert.isTrue(
        Exit.hasInterrupts(yield* Effect.exit(maintenance.pruneEventStore(stopAfterDelete))),
      );
      assert.isAtMost(before - (yield* remaining), 50);
    });
    const layer = ProjectionMaintenance.layer.pipe(Layer.provideMerge(db));
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      for (const [id, settledAt] of [
        ["old", DateTime.formatIso(old)],
        ["boundary", "2026-11-16T00:00:00.000Z"],
        ["recent", "2026-12-15T00:00:00.000Z"],
        ["active", null],
        ["behind", null],
      ] as const) {
        yield* sql`INSERT INTO orchestration_v2_projection_threads
          (thread_id,project_id,title,default_provider,runtime_mode,interaction_mode,created_at,updated_at,payload_json)
          VALUES (${id},'p','title','codex','full-access','default','2026-11-01','2026-11-01',${JSON.stringify({ settledAt })})`;
      }
      yield* sql`INSERT INTO orchestration_v2_projection_nodes(node_id,thread_id,run_id,root_node_id,kind,status,payload_json)
        SELECT thread_id,thread_id,'safe','root','tool_call','completed','{}'
        FROM orchestration_v2_projection_threads WHERE thread_id<>'old'`;
      yield* sql`INSERT INTO orchestration_v2_projection_run_attempts
        (attempt_id,thread_id,run_id,attempt_ordinal,root_node_id,provider,provider_thread_id,status,payload_json)
        VALUES ('retry','old','retried',1,'root','codex','pt','superseded','{}')`;
      yield* sql`WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<1200)
        INSERT INTO orchestration_v2_projection_nodes(node_id,thread_id,run_id,root_node_id,kind,status,payload_json)
        SELECT printf('leaf-%04d',i),'old',CASE WHEN i=1 THEN 'retried' WHEN i=2 THEN NULL ELSE 'safe' END,'root','reasoning','failed','{}' FROM seq`;
      yield* pass;
      assert.lengthOf(
        yield* sql`SELECT 1 FROM orchestration_v2_projection_nodes WHERE node_id='leaf-0001'`,
        1,
      );
      // This thread becomes eligible behind the cursor. Only the offline pass should revisit it.
      yield* sql`UPDATE orchestration_v2_projection_threads SET payload_json=json_set(payload_json,'$.settledAt',${DateTime.formatIso(old)}) WHERE thread_id='behind'`;
    }).pipe(Effect.provide(layer));
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      // A child inserted after the initial parent scan must protect a later candidate.
      yield* sql`INSERT INTO orchestration_v2_projection_nodes
        (node_id,thread_id,run_id,parent_node_id,root_node_id,kind,status,payload_json)
        VALUES ('child','active',NULL,'leaf-1199','root','subagent','completed','{}')`;
      yield* pass;
      assert.lengthOf(
        yield* sql`SELECT 1 FROM orchestration_v2_projection_nodes WHERE node_id='behind'`,
        1,
      );
    }).pipe(Effect.provide(layer));
    const doctor = yield* DatabaseMaintenance.DatabaseMaintenance;
    yield* doctor.compact(dbPath, yield* doctor.inspect(dbPath));
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      assert.deepEqual(
        yield* sql`SELECT node_id FROM orchestration_v2_projection_nodes ORDER BY node_id`,
        [
          { node_id: "active" },
          { node_id: "boundary" },
          { node_id: "child" },
          { node_id: "leaf-0001" },
          { node_id: "leaf-1199" },
          { node_id: "recent" },
        ],
      );
    }).pipe(Effect.provide(db));
  }).pipe(Effect.provide(DatabaseMaintenance.layer.pipe(Layer.provideMerge(NodeServices.layer)))),
);

it.effect("revisits a finished settled thread only after it changes or for doctor", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const settledAt = DateTime.formatIso(old);
    yield* sql`INSERT INTO orchestration_v2_projection_threads
      (thread_id,project_id,title,default_provider,runtime_mode,interaction_mode,created_at,updated_at,payload_json)
      VALUES ('t','p','title','codex','full-access','default',${settledAt},${settledAt},${JSON.stringify({ settledAt })})`;
    const addWork = (id: string) =>
      Effect.all([
        sql`INSERT INTO orchestration_v2_projection_turn_items
          (thread_id,turn_item_id,run_id,ordinal,type,status,updated_at,inline_work_output,payload_json)
          VALUES ('t',${id},'run',1,'command_execution','completed',${settledAt},0,
            ${JSON.stringify({ type: "command_execution", output: makeLargeOutput(id) })})`,
        sql`INSERT INTO orchestration_v2_projection_nodes
          (node_id,thread_id,run_id,root_node_id,kind,status,payload_json)
          VALUES (${id},'t','run','root','tool_call','completed','{}')`,
      ]);
    const pass = (offline = false) =>
      Effect.all([
        compactSettledToolOutputs(sql, nowForPruning, Effect.void, { offline, drain: true }),
        pruneSettledLeafNodes(sql, nowForPruning, Effect.void, offline),
      ]);

    yield* addWork("first");
    assert.deepEqual(yield* pass(), [1, 1]);
    yield* addWork("second");
    assert.deepEqual(yield* pass(), [0, 0], "an unchanged updated_at is not read again");
    yield* sql`UPDATE orchestration_v2_projection_threads SET updated_at='2026-11-02T00:00:00.000Z'`;
    assert.deepEqual(yield* pass(), [1, 1]);
    yield* addWork("third");
    assert.deepEqual(yield* pass(true), [1, 1]);
  }).pipe(Effect.provide(Sqlite.layerMemory)),
);

it.effect.each([{ offline: false }, { offline: true }])(
  "purging a deleted thread removes its packed ContextMD history (offline=$offline)",
  ({ offline }) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-history-" });
      const dbPath = path.join(dir, "statev2.sqlite");
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
        yield* Effect.sync(() => {
          using db = new NodeSqlite.DatabaseSync(dbPath);
          prepareKnowledgeQueryIndexes(db);
        });
        for (const [id, deletedAt] of [
          ["live", null],
          ["gone", "2026-11-01"],
        ] as const) {
          yield* sql`INSERT INTO orchestration_v2_projection_threads
            (thread_id,project_id,title,default_provider,runtime_mode,interaction_mode,created_at,updated_at,deleted_at,payload_json)
            VALUES (${id},'p','title','codex','full-access','default','2026-11-01','2026-11-01',${deletedAt},'{}')`;
          yield* sql`INSERT INTO orchestration_v2_projection_turn_items
            (thread_id,turn_item_id,run_id,ordinal,type,status,updated_at,payload_json)
            VALUES (${id},${id},'run',1,'user_message','completed','2026-11-01','{"text":"hi"}')`;
        }
        const history = sql<{ thread_id: string }>`
          SELECT thread_id FROM contextmd_history_blocks
          UNION SELECT thread_id FROM contextmd_history_rev ORDER BY thread_id`;
        assert.deepEqual(yield* history, [{ thread_id: "gone" }, { thread_id: "live" }]);
        if (offline) yield* maintenance.pruneEventStore(Effect.void, { offline });
        else yield* maintenance.purgeDeletedThread(ThreadId.make("gone"));
        assert.deepEqual(yield* history, [{ thread_id: "live" }]);
      }).pipe(
        Effect.provide(
          ProjectionMaintenance.layer.pipe(Layer.provideMerge(Sqlite.layerFromPath(dbPath))),
        ),
      );
    }).pipe(Effect.provide(NodeServices.layer)),
);
