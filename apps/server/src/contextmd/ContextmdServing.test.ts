import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
// oxlint-disable effecttsgo/node-builtin-import -- tests use isolated databases, public files and a loopback Cue fixture.
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { AuthSessionId, IsoDateTime } from "@t3tools/contracts/baseSchemas";
import { assert, describe, it, vi } from "@effect/vitest";
import * as ByteSize from "effect/ByteSize";
import * as Clock from "effect/Clock";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Random from "effect/Random";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlStatement from "effect/sql/Statement";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as AuthSessions from "../persistence/AuthSessions.ts";
import * as ServerActivation from "../serverActivation.ts";
import { createPromachosVoiceContextmdSession } from "../promachos/voice/PromachosVoiceContextmd.ts";
import * as ContextmdServing from "./ContextmdServing.ts";
import { CueClient, type CueReply } from "./Cue.ts";
import { unpackCandidates } from "./PackedCandidates.ts";
import { Stage1 } from "./Stage1.ts";
import { reviewedDeckId } from "./Stage1.deck.ts";
import { KnowledgeQuery, prepareKnowledgeQueryIndexes } from "./KnowledgeQuery.ts";
import * as Shown from "./Shown.ts";
import { ServingState } from "./ServingState.ts";

const at = (n: number) => DateTime.formatIso(DateTime.makeUnsafe(n * 1000));
const jsonl = (rows: ReadonlyArray<unknown>) =>
  rows.map((r) => JSON.stringify(r)).join("\n") + "\n";
const claudeRows = (session: string, text: string, now: number, requests = true) => {
  const inner = `PostToolUse:Bash hook additional context: ${text}`;
  return [
    {
      type: "attachment",
      uuid: "public-attachment",
      sessionId: session,
      timestamp: at(now),
      isSidechain: false,
      attachment: {
        type: "hook_additional_context",
        hookEvent: "PostToolUse",
        hookName: "PostToolUse:Bash",
        toolUseID: "tool-one",
        content: [text],
      },
      rendered: [{ content: `<system-reminder>\n${inner}\n</system-reminder>` }],
    },
    ...(requests
      ? [
          {
            type: "api-request-blob",
            sessionId: session,
            hash: "public-hash",
            message: { role: "system", content: inner },
          },
          {
            type: "api-request",
            sessionId: session,
            id: "public-request",
            version: "2.1.299",
            timestamp: at(now + 0.01),
            keep: 0,
            tail: ["public-hash"],
            params: { betas: [] },
          },
        ]
      : []),
    {
      type: "assistant",
      uuid: "public-response",
      sessionId: session,
      timestamp: at(now + 0.02),
      isSidechain: false,
      ...(requests ? { requestRef: "public-request" } : {}),
      message: {
        id: "public-message",
        model: "claude-opus-5-5",
        content: [{ type: "text", text: "done" }],
      },
    },
  ];
};
const codexRows = (session: string, text: string, now: number, consuming = true) => [
  {
    type: "session_meta",
    timestamp: at(now - 1),
    payload: { id: session, cli_version: "0.162.0" },
  },
  { type: "turn_context", timestamp: at(now - 0.5), payload: { turn_id: "native-turn" } },
  {
    type: "event_msg",
    timestamp: at(now - 0.1),
    payload: { type: "item_completed", turn_id: "native-turn", item: { id: "tool-one" } },
  },
  {
    type: "response_item",
    timestamp: at(now),
    payload: {
      type: "message",
      role: "developer",
      id: "hook-input",
      internal_chat_message_metadata_passthrough: {
        turn_id: "native-turn",
        content_item_kinds: ["hooks.additional_context"],
      },
      content: [{ type: "input_text", text }],
    },
  },
  ...(consuming
    ? [
        {
          type: "response_item",
          timestamp: at(now + 0.02),
          payload: { type: "message", role: "assistant", id: "consumed-output", content: [] },
        },
      ]
    : []),
];
const decodeBody = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      hookSpecificOutput: Schema.Struct({ additionalContext: Schema.String }),
    }),
  ),
);
const decodePointerBody = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Struct({ pointer: Schema.String })),
);
const decodeDenyBody = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      hookSpecificOutput: Schema.Struct({
        permissionDecision: Schema.Literal("deny"),
        permissionDecisionReason: Schema.String,
      }),
    }),
  ),
);
const decodeEvidence = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
);
const decodeCueRequest = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      entries: Schema.Array(
        Schema.Struct({
          id: Schema.String,
          doc: Schema.String,
          pinned: Schema.optional(Schema.Boolean),
        }),
      ),
    }),
  ),
);
interface Fact {
  readonly shown: string | null;
  readonly shown_json: string | null;
  readonly shown_next: number | null;
}

const calibrated = {
  policy_id: "hook-voice",
  adapter: "fixture",
  backend: "flex",
  instruction_sha: "d".repeat(64),
  procedure_min: -1,
  library_min: -0.5,
  library_inline_min: 1.5,
  runbook_min: 2.5,
};

const makeHarness = (
  overrideFs: (fs: FileSystem.FileSystem) => FileSystem.FileSystem = (fs) => fs,
  disk = false,
  onRunLookup: (rows: ReadonlyArray<unknown>, session: string) => Effect.Effect<void> = () =>
    Effect.void,
  activation: Effect.Effect<void> = Effect.never,
  mode?: "off" | "log" | "serve",
  maxBytes = 536870912,
  policy: typeof calibrated | null = null,
) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const cfgContext = yield* Layer.build(
      ServerConfig.layerTest(process.cwd(), { prefix: "contextmd-shown-test-" }),
    );
    const config = Context.get(cfgContext, ServerConfig.ServerConfig);
    const keys = NodePath.join(config.baseDir, "keys");
    NodeFS.mkdirSync(keys);
    NodeFS.writeFileSync(
      NodePath.join(keys, "public.md"),
      "---\nid: public-rule\ncommand: echo public-rule\n---\nA public rule.\n",
    );
    const configPath = NodePath.join(config.baseDir, "serving.json");
    NodeFS.writeFileSync(configPath, JSON.stringify({ exact_keys: [keys] }));
    if (mode && mode !== "off") {
      const library = NodePath.join(config.baseDir, "library");
      NodeFS.mkdirSync(library);
      NodeFS.writeFileSync(
        NodePath.join(library, "fixture.md"),
        "# Test knowledge\nPublic context.\n",
      );
      NodeFS.writeFileSync(
        NodePath.join(config.baseDir, "knowledge.json"),
        JSON.stringify({
          mode,
          procedures: { source: keys, deck_id: reviewedDeckId },
          k: { user_message: 32, pre_tool: 32, tool_failure: 3, voice: 32 },
          matched_source: "lexical_window",
          section_hint: false,
          embedders: {
            offline: {
              model: "fixture",
              url: "http://127.0.0.1:1",
              dims: 2,
              pooling: "cls",
              query_prefix: "",
              doc_prefix: "",
              max_tokens: 100,
              timeout_ms: 150,
              canary: "offline",
            },
          },
          active_embedder: "offline",
          shadow_embedder: null,
          asks: { allowed_generators: [] },
          policy,
          sidecar: NodePath.join(config.stateDir, "asks.sqlite"),
          index: NodePath.join(config.stateDir, "contextmd-index.sqlite"),
          telemetry: {
            path: NodePath.join(config.stateDir, "contextmd-obs.sqlite"),
            retention_days: 14,
            max_bytes: maxBytes,
            pre_tool_sample: 1,
            log_stage2_sample: 1,
          },
          sources: [{ name: "library", root: library, recursive: false }],
        }),
      );
    }
    const database = yield* Layer.build(
      disk ? SqlitePersistence.layerFromPath(config.dbPath) : SqlitePersistence.layerMemory,
    );
    const sql = Context.get(database, SqlClient.SqlClient);
    let transcriptReads = 0;
    let directoryLookups = 0;
    const joins: Array<ReturnType<SqlStatement.Statement<unknown>["compile"]>> = [];
    const denyChecks: Array<ReturnType<SqlStatement.Statement<unknown>["compile"]>> = [];
    const observedSql = new Proxy(sql, {
      apply(target, thisArg, args) {
        const statement: SqlStatement.Statement<unknown> = Reflect.apply(target, thisArg, args);
        if (
          String(args[0]?.[0]).includes("FROM orchestration_v2_projection_run_attempts") &&
          String(args[0]?.[0]).includes("$.nativeThreadId') =")
        )
          joins.push(statement.compile());
        if (
          Array.isArray(args[0]) &&
          args[0].some((part) =>
            String(part).includes("FROM orchestration_v2_projection_turn_items"),
          )
        ) {
          const compiled = statement.compile();
          if (compiled[0].includes("$.nativeItemRef.nativeId")) denyChecks.push(compiled);
        }
        if (String(args[0]?.[0]).includes("SELECT ordinal, type, payload_json")) transcriptReads++;
        if (String(args[0]?.[0]).includes("AS directory")) directoryLookups++;
        return String(args[0]?.[0]).includes("SELECT DISTINCT run_id, thread_id")
          ? statement.pipe(Effect.tap((rows) => onRunLookup(rows, String(args[1]))))
          : statement;
      },
    });
    const services = yield* Layer.build(
      ContextmdServing.layer.pipe(
        Layer.provide(Layer.succeedContext(cfgContext)),
        Layer.provide(Layer.succeed(SqlClient.SqlClient, observedSql)),
        Layer.provide(Layer.succeedContext(database)),
        Layer.provide(Layer.succeed(FileSystem.FileSystem, overrideFs(fs))),
        Layer.provide(
          ConfigProvider.layer(
            ConfigProvider.fromUnknown({ CONTEXTMD_SERVING_CONFIG: configPath }),
          ),
        ),
        Layer.provide(Layer.succeed(ServerActivation.ServerActivation, activation)),
      ),
    );
    const service = Context.get(services, ContextmdServing.ContextmdServing);
    const db = new NodeSqlite.DatabaseSync(NodePath.join(config.stateDir, "contextmd.sqlite"));
    yield* Effect.addFinalizer(() => Effect.sync(() => db.close()));
    let count = 0;
    const moment = Effect.fnUntraced(function* (
      harness = "claude",
      session = "public-session",
      extra: Record<string, unknown> = {},
      register = true,
    ) {
      count += 1;
      const delivery = `public-delivery-${count}`;
      if (register)
        yield* sql`INSERT OR IGNORE INTO orchestration_v2_projection_run_attempts (
        attempt_id, thread_id, run_id, attempt_ordinal, root_node_id, provider, provider_instance_id, provider_thread_id, status, payload_json
      ) VALUES (${`attempt-${session}`}, ${`thread-${session}`}, ${`run-${session}`}, 1, 'node', 'claudeAgent', 'claudeAgent', 'provider-thread', 'running',
        ${JSON.stringify({ nativeThreadId: session })})`;
      const raw =
        harness === "opencode"
          ? {
              hook: "tool.execute.after",
              directory: config.baseDir,
              input: { sessionID: session, callID: "tool-one", tool: "bash" },
              output: { args: { command: "echo public-rule" }, output: "", metadata: { exit: 0 } },
              ...extra,
            }
          : {
              hook_event_name: "PostToolUse",
              session_id: session,
              cwd: config.baseDir,
              tool_name: harness === "grok" ? "run_terminal_command" : "Bash",
              tool_use_id: "tool-one",
              tool_input: { command: "echo public-rule" },
              toolResult: { exit_code: 0, output_for_prompt: "" },
              ...extra,
            };
      const now = (yield* Clock.currentTimeMillis) / 1000;
      const reply = yield* service.moment({
        authorized: Effect.succeed(true),
        harness,
        delivery,
        contentLength: undefined,
        body: Effect.succeed(JSON.stringify(raw)),
      });
      return { delivery, reply, now };
    });
    const fact = (delivery: string): Fact | undefined =>
      db
        .prepare("SELECT shown, shown_json, shown_next FROM deliveries WHERE delivery = ?")
        .get(delivery) as Fact | undefined;
    const evidence = (delivery: string) => decodeEvidence(fact(delivery)!.shown_json!);
    const seed = (delivery: string, session: string, path: string, now = 0) => {
      const m = db
        .prepare(
          "INSERT INTO moments (received_at, harness, kind, session, tool_use_id, status, delivery) VALUES (?, 'claude', 'tool_result', ?, 'tool-one', 'ok', ?)",
        )
        .run(now, session, delivery);
      const body = JSON.stringify({
        hookSpecificOutput: { hookEventName: "PostToolUse", additionalContext: "A public rule." },
      });
      db.prepare(`INSERT INTO deliveries (delivery, harness, moment_id, stage, status, body, created_at, expires_at, settled_at,
        transcript_path, shown, shown_json, shown_next) VALUES (?, 'claude', ?, 'settled', 200, ?, ?, ?, ?, ?, 'unknown', ?, ?)`).run(
        delivery,
        m.lastInsertRowid,
        body,
        now,
        now + 2,
        now,
        path,
        '{"v":1,"source":null,"reason":"not_checked"}',
        now,
      );
    };
    return {
      service,
      db,
      sql,
      config,
      configPath,
      moment,
      fact,
      evidence,
      seed,
      joins,
      denyChecks,
      transcriptReads: () => transcriptReads,
      directoryLookups: () => directoryLookups,
    };
  });
const withNode = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)));
const decodeDeadline = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      phase: Schema.String,
      active_ms: Schema.Number,
      completed_ms: Schema.Record(Schema.String, Schema.Number),
    }),
  ),
);

const startupHarness = (
  overrideFs: (fs: FileSystem.FileSystem) => FileSystem.FileSystem = (fs) => fs,
  activation: Effect.Effect<void> = Effect.never,
) =>
  Effect.gen(function* () {
    const missing = yield* Queue.unbounded<string>();
    const lookups = new Map<string, number>();
    const h = yield* makeHarness(
      overrideFs,
      false,
      (rows, session) => {
        const count = (lookups.get(session) ?? 0) + 1;
        lookups.set(session, count);
        // Retention has been installed before this second, still-unmatched SQL read.
        return count === 2 && rows.length === 0
          ? Queue.offer(missing, session).pipe(Effect.asVoid)
          : Effect.void;
      },
      activation,
    );
    const start = NodePath.join(h.config.baseDir, "session-start.md");
    const index = NodePath.join(h.config.baseDir, "library-index.md");
    NodeFS.writeFileSync(start, "Public startup instructions.\n");
    NodeFS.writeFileSync(index, "# Public Library\n");
    NodeFS.writeFileSync(
      h.configPath,
      JSON.stringify({
        exact_keys: [],
        great_library: index,
        session_start: [{ path: start, max_chars: 100 }],
      }),
    );
    yield* h.sql`INSERT INTO orchestration_v2_projection_runs
    (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
    VALUES ('startup-run', 'startup-thread', 1, 'custom-instance', 'starting', 'now', '{}')`;
    const request = (
      harness: string,
      event: string,
      session = "startup-session",
      delivery = "first-startup",
      extra = {},
    ) =>
      h.service.moment({
        authorized: Effect.succeed(true),
        harness,
        delivery,
        contentLength: undefined,
        body: Effect.succeed(
          JSON.stringify({
            hook_event_name: event,
            source: "startup",
            session_id: session,
            cwd: h.config.baseDir,
            ...extra,
          }),
        ),
      });
    const persist = (
      session = "startup-session",
      runId = "startup-run",
      status = "running",
      ordinal = 1,
    ) =>
      h.sql`INSERT INTO orchestration_v2_projection_run_attempts
      (attempt_id, thread_id, run_id, attempt_ordinal, root_node_id, provider,
        provider_instance_id, provider_thread_id, status, payload_json)
      VALUES (${`attempt-${runId}-${ordinal}`}, ${`thread-${runId}`}, ${runId}, ${ordinal}, 'node', 'custom-instance',
        'custom-instance', 'provider-thread', ${status}, ${JSON.stringify({ nativeThreadId: session })})`;
    const joined = (delivery = "first-startup") =>
      h.db
        .prepare("SELECT status, run_id FROM moments WHERE delivery = ? ORDER BY id DESC LIMIT 1")
        .get(delivery);
    return { ...h, missing, request, persist, joined, index, lookups };
  });

const stageHarness = Effect.fnUntraced(function* (
  mode: "off" | "log" | "serve",
  pressure = false,
  policy: typeof calibrated | null = null,
) {
  const h = yield* makeHarness(
    undefined,
    true,
    undefined,
    undefined,
    mode,
    pressure ? 1000000 : undefined,
    policy,
  );
  const { sql } = h;
  h.service.stage1?.index.reconcile();
  yield* sql`INSERT INTO orchestration_v2_projection_runs
    (run_id, thread_id, ordinal, provider, status, requested_at, payload_json) VALUES
    ('run', 'thread', 1, 'fixture', 'running', 'now', '{"id":"run","activeAttemptId":"attempt-current","userMessageId":"prompt","ordinal":1}')`;
  for (const [ordinal, session] of ["old", "current"].entries()) {
    yield* sql`INSERT INTO orchestration_v2_projection_run_attempts
      (attempt_id, thread_id, run_id, attempt_ordinal, root_node_id, provider, provider_instance_id, provider_thread_id, provider_turn_id, status, payload_json)
      VALUES (${"attempt-" + session},'thread','run',${ordinal + 1},${"root-" + session},
       'fixture','fixture','shared',${"turn-" + session},${ordinal ? "running" : "completed"},${JSON.stringify({ nativeThreadId: session })})`;
    yield* sql`INSERT INTO orchestration_v2_projection_provider_turns
      (provider_turn_id, thread_id, provider_thread_id, node_id, run_attempt_id, ordinal, status, payload_json)
      VALUES (${"turn-" + session},'thread','shared',${"root-" + session},${"attempt-" + session},${ordinal + 1},${ordinal ? "running" : "completed"},'{}')`;
  }
  const obsPath = NodePath.join(h.config.stateDir, "contextmd-obs.sqlite");
  const observation = () => {
    using db = new NodeSqlite.DatabaseSync(obsPath, { readOnly: true });
    return db.prepare("SELECT * FROM obs_moment").all();
  };
  const doc = NodePath.join(
    h.config.baseDir,
    mode === "off" ? "keys" : "library",
    mode === "off" ? "public.md" : "fixture.md",
  );
  return { ...h, observation, obsPath, doc };
});

describe("ContextMD projected read proof", () => {
  it.effect.each(["off", "log"] as const)(
    "isolates reused tool ids in one run in %s mode",
    (mode) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* stageHarness(mode);
          const project = (session: string, id: string, exitCode: number) =>
            h.sql`INSERT INTO orchestration_v2_projection_turn_items
          (turn_item_id, thread_id, run_id, provider_thread_id, provider_turn_id, ordinal, type, status, updated_at, payload_json)
          VALUES (${id},'thread','run','shared',${"turn-" + session},1,'command_execution','completed','now',
            ${JSON.stringify({ nativeItemRef: { nativeId: "tool-one" }, exitCode })})`;
          const read = () =>
            h.moment("codex", "current", { tool_input: { command: "cat " + h.doc } }, false);
          const check = () => h.moment("codex", "current", { hook_event_name: "Stop" }, false);
          const pending = () =>
            h.db
              .prepare(
                "SELECT pending_tool_use_id, pending_run_id, pending_attempt_id, pending_provider_turn_id FROM reads",
              )
              .all();
          yield* project("old", "old-success", 0);
          yield* read();
          const unverified = [
            {
              pending_tool_use_id: "tool-one",
              pending_run_id: "run",
              pending_attempt_id: "attempt-current",
              pending_provider_turn_id: "turn-current",
            },
          ];
          assert.deepEqual(pending(), unverified);
          const obs = h.service.stage1?.obs.db;
          if (mode === "log") {
            assert.isDefined(obs);
            assert.equal(
              obs!.prepare("SELECT pending_tool_use_id FROM obs_read_pending").get()
                ?.pending_tool_use_id,
              "tool-one",
            );
          }
          yield* check();
          assert.deepEqual(pending(), unverified);
          yield* project("current", "failure", 1);
          yield* project("current", "duplicate", 0);
          yield* check();
          assert.deepEqual(pending(), unverified);
          yield* h.sql`DELETE FROM orchestration_v2_projection_turn_items WHERE turn_item_id='duplicate'`;
          yield* check();
          assert.deepEqual(pending(), []);
          if (obs) {
            assert.isUndefined(obs.prepare("SELECT 1 FROM obs_read_pending").get());
            assert.isUndefined(obs.prepare("SELECT 1 FROM obs_read").get());
          }
          yield* h.sql`DELETE FROM orchestration_v2_projection_turn_items WHERE turn_item_id='failure'`;
          yield* read();
          yield* project("current", "success", 0);
          yield* check();
          assert.lengthOf(pending(), 1);
          assert.isNull(pending()[0]!.pending_tool_use_id);
          if (obs)
            assert.equal(
              obs.prepare("SELECT verified_by FROM obs_read").get()?.verified_by,
              "exit_code",
            );
          assert.equal(NodeFS.existsSync(h.obsPath), mode === "log");
        }).pipe(Effect.scoped),
      ),
  );
});

const stageCue = Effect.fnUntraced(function* (
  mode: "off" | "log" | "serve",
  pressure = false,
  policy: typeof calibrated | null = null,
) {
  const h = yield* stageHarness(mode, pressure, policy);
  const keys = NodePath.join(h.config.baseDir, "keys");
  const pin = (body: string) =>
    NodeFS.writeFileSync(
      NodePath.join(keys, "pin.md"),
      `---\nid: agentsmd-public\nname: Fixture\napplies: public request\n---\n${body}\n`,
    );
  pin("The original procedure.");
  NodeFS.writeFileSync(
    h.configPath,
    JSON.stringify({
      exact_keys: [],
      cue: [keys],
      cue_url: "http://127.0.0.1:1",
      cue_pre_tool: true,
    }),
  );
  const message = (
    id: string,
    ordinal: number,
  ) => h.sql`INSERT INTO orchestration_v2_projection_turn_items
    (turn_item_id, thread_id, run_id, node_id, provider_thread_id, ordinal, type, status, updated_at, payload_json)
    VALUES (${id},'thread','run','root-current','shared',${ordinal},'user_message','completed','now',
      ${JSON.stringify({ messageId: id, text: id, startedAt: at(0) })})`;
  yield* message("prompt", 1);
  yield* h.service.nativeSessionRegistered({ nativeSessionId: "current", runId: "run" });
  yield* TestClock.adjust(100);
  const hook = (event: string) =>
    h.moment(
      "claude",
      "current",
      { hook_event_name: event, tool_input: { command: "echo ignored" } },
      false,
    );
  return { ...h, pin, hook, message };
});

const fixtureScore = (card = true) =>
  vi.spyOn(CueClient.prototype, "score").mockImplementation(async (req) => ({
    status: "ok",
    ms: 10,
    waitMs: 10,
    adapter: "fixture",
    threshold: 1,
    detail: { attention: "flex" },
    ...(card
      ? {
          cardMeta: {
            card_v1: true,
            pack_tokens: 120,
            cards_admitted: 1,
            cards_capped: 0,
            card_meta: {},
          },
        }
      : {}),
    instruction_sha: "d".repeat(64),
    backend: "flex",
    scores: Object.fromEntries(req.entries.map((e) => [e.id, 3])),
    scoredIds: req.entries.map((e) => e.id),
  }));

describe("ContextMD Stage 1 handoff", () => {
  it.effect("skips Stage 1 capture on keep-warm runs without dropping the hook log", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* stageCue("serve");
        const stage = h.service.stage1!;
        using capture = vi.spyOn(stage.hooks, "capture");
        using plan = vi.spyOn(stage, "plan");
        using _score = fixtureScore();
        using _deck = vi.spyOn(stage, "procedures").mockImplementation((lib) => lib.cue);
        yield* h.sql`UPDATE orchestration_v2_projection_runs
          SET payload_json=json_set(payload_json,'$.userMessageId','keep-warm:thread:0:3600000')
          WHERE run_id='run'`;
        yield* h.service.nativeSessionRegistered({ nativeSessionId: "current", runId: "run" });
        yield* h.hook("UserPromptSubmit");
        yield* h.hook("PreToolUse");
        yield* h.hook("PostToolUseFailure");
        assert.equal(h.db.prepare("SELECT count(*) n FROM moments WHERE status='ok'").get()?.n, 3);
        assert.equal(capture.mock.calls.length, 0);
        assert.equal(plan.mock.calls.length, 0);
        assert.deepEqual(h.observation(), []);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("persists a partial build without a query or a scored snapshot", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* stageCue("serve");
        const stage = h.service.stage1!;
        using _deck = vi.spyOn(stage, "procedures").mockImplementation((lib) => lib.cue);
        using _build = vi
          .spyOn(stage.hooks, "build")
          .mockReturnValue({ query: null, query_status: "partial" });
        yield* h.hook("UserPromptSubmit");
        const [row] = h.observation();
        assert.equal(row?.query_status, "partial");
        assert.equal(row?.cue_status, "not_called");
        assert.isNull(row?.query_hash);
        assert.isNull(row?.snapshot_fingerprint);
        assert.equal(stage.obs.counters.get("partial"), 1);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect(
    "uses only an already projected Codex command failure for this turn before capture",
    () =>
      withNode(
        Effect.gen(function* () {
          const h = yield* stageCue("serve");
          using _deck = vi
            .spyOn(Stage1.prototype, "procedures")
            .mockImplementation((lib) => lib.cue);
          using _score = fixtureScore();
          using decide = vi.spyOn(ServingState.prototype, "decide");
          const post = Effect.fnUntraced(function* (tool_response: unknown) {
            yield* h.moment(
              "codex",
              "current",
              {
                tool_input: { command: "echo ignored" },
                tool_response,
              },
              false,
            );
            const { kind, failed, output, event } = decide.mock.calls.at(-1)![0].selection.moment;
            return { kind, failed, output, event };
          });
          const ordinary = {
            kind: "tool_result",
            failed: null,
            output: null,
            event: "PostToolUse",
          } as const;
          assert.deepEqual(yield* post("no projection yet"), ordinary);
          // The exit lookup, and the origin lookup a call without a PreToolUse adds, both seek the anchor.
          assert.lengthOf(h.denyChecks, 2);
          for (const [query, params] of h.denyChecks) {
            const plan = yield* h.sql.unsafe<{ detail: string }>(
              `EXPLAIN QUERY PLAN ${query}`,
              params,
            );
            assert.match(
              plan.map((row) => row.detail).join("\n"),
              /SEARCH orchestration_v2_projection_turn_items USING (?:COVERING )?INDEX contextmd_tool_anchor/,
            );
          }
          assert.deepEqual(yield* post("exit=1"), {
            ...ordinary,
            kind: "tool_failure",
            output: "exit=1",
          });
          yield* h.sql`INSERT INTO orchestration_v2_projection_turn_items
          (turn_item_id, thread_id, run_id, provider_thread_id, provider_turn_id, ordinal, type, status, updated_at, payload_json)
          VALUES ('command','thread','run','shared','turn-old',2,'command_execution','completed','now',
            '{"nativeItemRef":{"nativeId":"tool-one"},"exitCode":3,"startedAt":"1970-01-01T00:00:00.050Z"}')`;
          assert.deepEqual(yield* post("old attempt"), ordinary);
          yield* h.sql`UPDATE orchestration_v2_projection_turn_items SET provider_turn_id='turn-current'
          WHERE turn_item_id='command'`;
          assert.deepEqual(yield* post({ exit_code: 0 }), { ...ordinary, failed: false });
          using capture = vi.spyOn(h.service.stage1!.hooks, "capture");
          assert.deepEqual(yield* post("permission denied"), {
            ...ordinary,
            kind: "tool_failure",
            failed: true,
            output: "permission denied",
          });
          assert.equal(capture.mock.calls[0]?.[0].kind, "tool_failure");
          yield* h.sql`UPDATE orchestration_v2_projection_turn_items SET payload_json=json_set(payload_json,'$.exitCode',0)
          WHERE turn_item_id='command'`;
          assert.deepEqual(yield* post("success"), ordinary);
        }).pipe(Effect.scoped),
      ),
  );

  it.effect.each([
    { mode: "log", event: "UserPromptSubmit" },
    { mode: "log", event: "PreToolUse" },
    { mode: "log", event: "PostToolUseFailure" },
    { mode: "serve", event: "PreToolUse" },
    { mode: "serve", event: "PreToolUse", pressure: true },
    { mode: "log", event: "PreToolUse", pressure: true },
  ] as const)(
    "defers the $mode $event build under the frozen cutoff (pressure $pressure)",
    (scenario) =>
      withNode(
        Effect.gen(function* () {
          const { mode, event } = scenario;
          const pressure = "pressure" in scenario;
          using deck = vi
            .spyOn(Stage1.prototype, "procedures")
            .mockImplementation((library) => library.cue);
          using build = vi.spyOn(KnowledgeQuery.prototype, "build");
          using shortlist = vi.spyOn(Stage1.prototype, "shortlist");
          using score = fixtureScore();
          using start = vi
            .spyOn(CueClient.prototype, "start")
            .mockReturnValue({ status: "started", ms: null, waitMs: 0 });
          let job: Promise<CueReply> | undefined;
          const reserve = CueClient.prototype.reserve;
          using reservation = vi.spyOn(CueClient.prototype, "reserve").mockImplementation(function (
            this: CueClient,
            key,
            work,
            ...args
          ) {
            return reserve.call(this, key, (signal) => (job = work(signal)), ...args);
          });
          const h = yield* stageCue(mode, pressure, pressure ? calibrated : null);
          const stage = h.service.stage1!;
          using registration = vi.spyOn(stage, "registration");
          if (pressure) {
            const stats = stage.obs.prune(0);
            assert.isFalse(stats.throttled);
            assert.equal(stage.obs.preToolSample(1), 0.5);
          }
          const { reply } = yield* h.hook(event).pipe(Random.withSeed(2));
          assert.equal(registration.mock.calls.length, event === "PreToolUse" ? 1 : 0);
          assert.equal(deck.mock.calls.length, 1);
          assert.equal(reservation.mock.calls.length, 1);
          assert.equal(build.mock.calls.length, 0);
          assert.equal(shortlist.mock.calls.length, 0);
          assert.equal(h.observation().length, 0);
          if (mode === "log") {
            const legacy =
              event === "PreToolUse" ? start.mock.calls[0]?.[1] : score.mock.calls[0]?.[0];
            assert.deepEqual(legacy?.entries, [
              { id: "agentsmd-public", doc: "Fixture: public request", pinned: true },
            ]);
            assert.notProperty(legacy!, "prefilter_top_k");
          }
          yield* h.message("intervening", 2);
          const cont = reply.afterReply!;
          cont.run();
          cont.cancel("reply_write_failed");
          cont.run();
          assert.isDefined(job);
          yield* Effect.promise(() => job!);
          assert.equal(build.mock.calls.length, 1);
          assert.equal(build.mock.results[0]!.value.query, "prompt");
          assert.equal(shortlist.mock.calls.length, 1);
          const [obs] = h.observation();
          if (pressure) {
            assert.isUndefined(obs);
            assert.equal(stage.obs.counters.get("sampled_out"), 1);
            assert.deepEqual(stage.obs.prune(1).dailyCoverage, [
              { day: "1970-01-01", eligible: 1, sampled_out: 1, coverage: 0 },
            ]);
          } else {
            assert.equal(obs?.query_status, "ok");
            assert.equal(obs?.exclusive_cutoff_ordinal, 2);
          }
          if (mode === "serve") {
            h.pin("Changed procedure after scoring.");
            yield* TestClock.adjust(4000);
            const result = yield* h.hook("PostToolUse");
            assert.equal(result.reply.status, 200);
            if (result.reply.status === 200) {
              assert.include(result.reply.body, "The original procedure.");
              assert.equal(result.reply.body.includes("Public context."), pressure);
            }
            const moment = h.db
              .prepare("SELECT id,cue_json FROM moments WHERE delivery=?")
              .get(result.delivery)!;
            assert.equal(moment.cue_json, '{"attention":"flex"}');
            if (pressure) {
              assert.deepEqual(h.observation(), []);
              assert.isUndefined(stage.obs.db.prepare("SELECT 1 FROM obs_delivery").get());
              assert.isFalse(stage.obs.counters.has("obs_error"));
            } else {
              assert.equal(h.observation()[0]!.moment_id, moment.id);
              assert.equal(h.observation()[0]!.obs_id, obs?.obs_id);
            }
            assert.equal(build.mock.calls.length, 1);
          } else {
            assert.equal(score.mock.calls.at(-1)?.[0].prefilter_top_k, 0);
            if (event === "PreToolUse") {
              // The live start had no result. A ready shadow cannot fill in for it.
              const readiness = yield* Deferred.make<boolean>();
              const observe = CueClient.prototype.observe;
              using trial = vi.spyOn(CueClient.prototype, "observe").mockImplementation(function (
                this: CueClient,
                key,
                wait,
                record,
              ) {
                observe.call(this, key, wait, (ok) => {
                  record(ok);
                  Deferred.doneUnsafe(readiness, Effect.succeed(ok));
                });
              });
              assert.equal((yield* h.hook("PostToolUse")).reply.status, 204);
              assert.equal(trial.mock.calls.length, 1);
              assert.isTrue(yield* Deferred.await(readiness));
              const counters = h.service.stage1!.obs.counters;
              assert.equal(counters.get("trial_collect"), 1);
              assert.equal(counters.get("trial_legacy_miss"), 1);
              assert.equal(counters.get("trial_shadow_ok"), 1);
            }
            using db = new NodeSqlite.DatabaseSync(h.obsPath, { readOnly: true });
            assert.deepEqual(db.prepare("SELECT * FROM obs_delivery").all(), []);
          }
        }).pipe(Effect.scoped),
      ),
  );

  it.effect(
    "rejects exact-only procedures identically on hooks and voice before pre-tool capture",
    () =>
      withNode(
        Effect.gen(function* () {
          const h = yield* stageCue("log");
          const stage = h.service.stage1!;
          const keys = NodePath.join(h.config.baseDir, "keys");
          NodeFS.writeFileSync(
            h.configPath,
            JSON.stringify({
              exact_keys: [keys],
              cue: [],
              cue_url: "http://127.0.0.1:1",
              cue_pre_tool: true,
            }),
          );
          using capture = vi.spyOn(stage.hooks, "capture");
          using _score = fixtureScore();
          yield* h.hook("PreToolUse");
          assert.equal(stage.obs.counters.get("deck_mismatch_foreign_root"), 1);
          const session = yield* createPromachosVoiceContextmdSession({
            workspaceRoot: null,
            configPath: h.configPath,
            stage1: stage,
          });
          yield* session.scoreUserSpeech({ entries: [], latestUserText: "hello" });
          assert.equal(stage.obs.counters.get("deck_mismatch_foreign_root"), 2);
          assert.equal(capture.mock.calls.length, 0);
        }).pipe(Effect.scoped),
      ),
  );

  it.effect(
    "skips disabled capture and empty legacy tool result, counts failed capture latency",
    () =>
      withNode(
        Effect.gen(function* () {
          const h = yield* stageCue("log");
          const stage = h.service.stage1!;
          using capture = vi
            .spyOn(stage.hooks, "capture")
            .mockReturnValue({ query_status: "no_current", query: null });
          using register = vi.spyOn(stage, "registration");
          using _deck = vi.spyOn(stage, "procedures").mockImplementation((lib) => lib.cue);
          using _start = vi
            .spyOn(CueClient.prototype, "start")
            .mockReturnValue({ status: "started", ms: null, waitMs: 0 });
          const configure = (enabled: boolean) =>
            NodeFS.writeFileSync(
              h.configPath,
              JSON.stringify({
                exact_keys: [],
                cue: [],
                cue_url: "http://127.0.0.1:1",
                cue_pre_tool: enabled,
              }),
            );
          configure(false);
          yield* h.hook("PreToolUse");
          assert.equal(capture.mock.calls.length, 0);
          configure(true);
          yield* TestClock.adjust(4000);
          const { delivery } = yield* h.hook("PostToolUse");
          assert.isNull(
            h.db.prepare("SELECT cue_status FROM moments WHERE delivery=?").get(delivery)
              ?.cue_status,
          );
          NodeFS.writeFileSync(
            h.configPath,
            JSON.stringify({
              cue: [NodePath.join(h.config.baseDir, "keys")],
              cue_url: "http://127.0.0.1:1",
              cue_pre_tool: true,
            }),
          );
          yield* TestClock.adjust(4000);
          yield* h.hook("PreToolUse");
          assert.equal(capture.mock.calls.length, 1);
          assert.equal(register.mock.calls.length, 1);
        }).pipe(Effect.scoped),
      ),
  );

  it.effect("persists an unjoined clear and excludes earlier history on a later join", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* stageCue("serve");
        yield* h.sql`DELETE FROM orchestration_v2_projection_run_attempts WHERE attempt_id='attempt-current'`;
        const { delivery } = yield* h.moment(
          "claude",
          "current",
          { hook_event_name: "SessionStart", source: "clear" },
          false,
        );
        assert.deepEqual(
          h.db.prepare("SELECT status,source FROM moments WHERE delivery=?").get(delivery),
          { status: "unjoined", source: "clear" },
        );
        const stage = h.service.stage1!;
        assert.equal(
          stage.index.db
            .prepare("SELECT clear_floor_ms FROM session_clear_floors WHERE session_id='current'")
            .get()?.clear_floor_ms,
          100,
        );
        yield* h.sql`INSERT INTO orchestration_v2_projection_run_attempts
       (attempt_id,thread_id,run_id,attempt_ordinal,root_node_id,provider,provider_instance_id,provider_thread_id,provider_turn_id,status,payload_json)
       VALUES ('attempt-current','thread','run',2,'root-current','fixture','fixture','shared','turn-current','running','{"nativeThreadId":"current"}')`;
        const snapshot = stage.hooks.capture({
          kind: "pre_tool",
          session: "current",
          harness: "claude",
          arrival_ms: 200,
          epoch: 1,
          toolUseId: "missing",
        });
        if ("query_status" in snapshot) return assert.fail("expected joined snapshot");
        assert.isNull(stage.hooks.build(snapshot).query);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("keeps the original clear floor when startup registration recovers later", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* stageCue("serve");
        yield* h.sql`UPDATE orchestration_v2_projection_runs SET status='starting' WHERE run_id='run'`;
        yield* h.sql`DELETE FROM orchestration_v2_projection_run_attempts WHERE attempt_id='attempt-current'`;
        const { delivery, reply, now } = yield* h.moment(
          "claude",
          "current",
          { hook_event_name: "SessionStart", source: "clear" },
          false,
        );
        reply.afterReply?.run();
        yield* TestClock.adjust(500);
        yield* h.sql`INSERT INTO orchestration_v2_projection_run_attempts
       (attempt_id,thread_id,run_id,attempt_ordinal,root_node_id,provider,provider_instance_id,provider_thread_id,provider_turn_id,status,payload_json)
       VALUES ('attempt-current','thread','run',2,'root-current','fixture','fixture','shared','turn-current','running','{"nativeThreadId":"current"}')`;
        yield* h.sql`UPDATE orchestration_v2_projection_runs SET status='running' WHERE run_id='run'`;
        yield* h.service.nativeSessionRegistered({ nativeSessionId: "current", runId: "run" });
        yield* h.moment("claude", "current", { hook_event_name: "Stop" }, false);
        assert.equal(
          h.service
            .stage1!.index.db.prepare(
              "SELECT clear_floor_ms FROM session_clear_floors WHERE session_id='current'",
            )
            .get()?.clear_floor_ms,
          now * 1000,
        );
        assert.deepEqual(
          h.db
            .prepare("SELECT received_at FROM moments WHERE delivery=? AND status='ok'")
            .get(delivery),
          { received_at: now },
        );
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("falls back to the legacy request and delivery on deck mismatch", () =>
    withNode(
      Effect.gen(function* () {
        using build = vi.spyOn(KnowledgeQuery.prototype, "build");
        using score = fixtureScore();
        const h = yield* stageCue("serve");
        const { reply } = yield* h.hook("UserPromptSubmit");
        assert.equal(reply.status, 200);
        if (reply.status === 200) assert.include(reply.body, "The original procedure.");
        assert.isUndefined(reply.afterReply);
        assert.equal(build.mock.calls.length, 0);
        assert.equal(h.service.stage1!.obs.counters.get("deck_mismatch"), 1);
        assert.notProperty(score.mock.calls[0]![0], "prefilter_top_k");
        assert.deepEqual(h.observation(), []);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect.each(["timeout", "error", "interrupted"] as const)(
    "cancels the owned slot on pre-return %s",
    (path) =>
      withNode(
        Effect.gen(function* () {
          using deck = vi
            .spyOn(Stage1.prototype, "procedures")
            .mockImplementation((library) => library.cue);
          using build = vi.spyOn(KnowledgeQuery.prototype, "build");
          using reserve = vi.spyOn(CueClient.prototype, "reserve");
          using score = fixtureScore();
          const h = yield* stageCue("log");
          if (path === "error") {
            using decide = vi.spyOn(ServingState.prototype, "decide").mockImplementationOnce(() => {
              throw new Error("failed decision");
            });
            assert.equal((yield* h.hook("UserPromptSubmit")).reply.status, 204);
            assert.equal(decide.mock.calls.length, 1);
          } else {
            const waiting = yield* Deferred.make<void>();
            const pending = Promise.withResolvers<CueReply>();
            score.mockImplementationOnce(() => {
              Deferred.doneUnsafe(waiting, Effect.void);
              return pending.promise;
            });
            const fiber = yield* Effect.forkScoped(h.hook("UserPromptSubmit"));
            yield* Deferred.await(waiting);
            if (path === "timeout") {
              yield* TestClock.adjust(1700);
              yield* Fiber.join(fiber);
            } else yield* Fiber.interrupt(fiber);
            pending.resolve({ status: "timeout", ms: null, waitMs: null });
          }
          assert.equal(deck.mock.calls.length, 1);
          assert.equal(reserve.mock.calls.length, 1);
          reserve.mock.results[0]!.value.run();
          assert.equal(build.mock.calls.length, 0);
          const rows = h.observation();
          assert.lengthOf(rows, 1);
          assert.equal(rows[0]!.cue_status, "not_called");
          assert.equal(
            rows[0]!.cancel_reason,
            path === "timeout" ? "pre_return_timeout" : "pre_return_error",
          );
        }).pipe(Effect.scoped),
      ),
  );

  it.effect.each([
    { name: "inline", score: 1.5, ids: ["fixture", "agentsmd-public"], form: "inline" },
    { name: "pointer", score: -0.5, ids: ["fixture", "agentsmd-public"], form: "pointer" },
    { name: "below", score: -0.500001, ids: ["fixture", "agentsmd-public"], form: null },
    { name: "missing list", score: 99, ids: undefined, form: null },
    { name: "empty list", score: 99, ids: [], form: null },
    { name: "stray card", score: 99, ids: ["agentsmd-public"], form: null },
    { name: "stray procedure", score: 1.5, ids: ["fixture"], form: "inline" },
    { name: "null policy", score: 99, ids: ["fixture", "agentsmd-public"], form: null },
    { name: "wrong SHA", score: 99, ids: ["fixture", "agentsmd-public"], form: null },
  ])("shares Stage 2 decisions between hooks and voice: $name", ({ name, score, ids, form }) =>
    withNode(
      Effect.gen(function* () {
        const mismatch = name === "null policy" || name === "wrong SHA";
        const h = yield* stageCue("serve", false, name === "null policy" ? null : calibrated);
        const stage = h.service.stage1!;
        using _deck = vi.spyOn(stage, "procedures").mockImplementation((lib) => lib.cue);
        const pin = "agentsmd-public";
        const detail = { attention: "flex", ...(ids ? { scored_ids: ids } : {}) };
        const response: CueReply = {
          status: "ok",
          ms: 1,
          waitMs: 1,
          threshold: 1,
          adapter: calibrated.adapter,
          backend: "flex",
          instruction_sha: name === "wrong SHA" ? "a".repeat(64) : calibrated.instruction_sha,
          cardMeta: { card_v1: true },
          detail,
          scores: { [pin]: mismatch ? 1 : -1, fixture: score, unrelated: 99 },
          ...(ids ? { scoredIds: ids } : {}),
        };
        using scorer = vi.spyOn(CueClient.prototype, "score").mockResolvedValue(response);
        const { reply } = yield* h.hook("UserPromptSubmit");
        const session = yield* createPromachosVoiceContextmdSession({
          workspaceRoot: null,
          configPath: h.configPath,
          stage1: stage,
          callId: "call-voice",
        });
        const voice = yield* session.scoreUserSpeech({
          entries: [
            { id: "prompt", speaker: "user", text: "prompt", timestamp: IsoDateTime.make(at(0)) },
          ],
          entryId: "prompt",
          latestUserText: "prompt",
        });
        assert.lengthOf(scorer.mock.calls, 2);
        assert.deepEqual(scorer.mock.calls[0]![0].entries, scorer.mock.calls[1]![0].entries);
        const procedure = ids?.includes(pin) ?? true;
        const expected = [...(form ? ["fixture"] : []), ...(procedure ? [pin] : [])];
        assert.deepEqual(voice?.entryIds ?? [], expected);
        if (form) assert.equal(voice!.items[0]!.pointerOnly, form === "pointer");
        assert.equal(reply.status, expected.length ? 200 : 204);
        if (reply.status === 200) {
          assert.equal(reply.body.includes("The original procedure."), procedure);
          assert.equal(reply.body.includes("Test knowledge"), !!form);
          assert.equal(reply.body.includes("Public context."), form === "inline");
          if (procedure && form)
            assert.isBelow(
              reply.body.indexOf("The original procedure."),
              reply.body.indexOf("Test knowledge"),
            );
        }
        assert.equal(
          h.db.prepare("SELECT cue_json FROM moments WHERE cue_status='ok'").get()?.cue_json,
          JSON.stringify(detail),
        );
        const obs = h.observation();
        assert.lengthOf(obs, 2);
        for (const row of obs) {
          assert.equal(row.cue_status, mismatch ? "policy_mismatch" : "ok");
          assert.equal(row.policy_id, mismatch ? null : calibrated.policy_id);
          const packed = unpackCandidates(
            row.cand_blob as Uint8Array,
            { dictionarySize: 1, shadow: false },
            1,
            2,
          );
          assert.equal(packed.pins[0]?.fired, procedure);
          assert.equal(packed.knowledge[0]?.fired, !!form);
        }
      }).pipe(Effect.scoped),
    ),
  );

  it.effect.each(["off", "log"] as const)(
    "keeps the live %s threshold on hooks and voice",
    (mode) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* stageCue(mode, false, calibrated);
          using _deck = vi
            .spyOn(Stage1.prototype, "procedures")
            .mockImplementation((lib) => lib.cue);
          using scorer = vi.spyOn(CueClient.prototype, "score").mockResolvedValue({
            status: "ok",
            ms: 1,
            waitMs: 1,
            threshold: 1,
            adapter: "legacy",
            scores: { "agentsmd-public": 0 },
          });
          const { reply } = yield* h.hook("UserPromptSubmit");
          assert.equal(reply.status, 204);
          const session = yield* createPromachosVoiceContextmdSession({
            workspaceRoot: null,
            configPath: h.configPath,
            stage1: h.service.stage1,
          });
          assert.isNull(yield* session.scoreUserSpeech({ entries: [], latestUserText: "prompt" }));
          assert.lengthOf(scorer.mock.calls, 2);
          for (const [request] of scorer.mock.calls) assert.notProperty(request, "prefilter_top_k");
          reply.afterReply?.cancel("reply_write_failed");
        }).pipe(Effect.scoped),
      ),
  );

  it.effect("withholds knowledge when the scorer only understood fallback docs", () =>
    withNode(
      Effect.gen(function* () {
        using deck = vi
          .spyOn(Stage1.prototype, "procedures")
          .mockImplementation((library) => library.cue);
        using score = fixtureScore(false);
        const h = yield* stageCue("serve", false, calibrated);
        const { reply } = yield* h.hook("UserPromptSubmit");
        assert.equal(deck.mock.calls.length, 1);
        assert.isTrue(score.mock.calls[0]?.[0].entries.some((e) => !!e.card));
        assert.equal(reply.status, 200);
        if (reply.status === 200) {
          assert.include(reply.body, "The original procedure.");
          assert.notInclude(reply.body, "Test knowledge");
        }
        assert.lengthOf(h.observation(), 1);
        assert.equal(h.observation()[0]!.card_v1, 0);
        assert.equal(h.observation()[0]!.cue_status, "policy_mismatch");
        assert.equal(h.service.stage1!.obs.counters.get("policy_mismatch_card_v1"), 1);
        const packed = unpackCandidates(
          h.observation()[0]!.cand_blob as Uint8Array,
          { dictionarySize: 1, shadow: false },
          1,
          2,
        );
        assert.include(packed.knowledge[0], { state: "scored", fired: false });
        assert.equal(h.service.stage1!.obs.counters.get("card_version=fallback_title_applies"), 1);
      }).pipe(Effect.scoped),
    ),
  );
});

describe("ContextMD startup run registration", () => {
  it.effect("joins Stop after 64 newer attempts from other sessions", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* startupHarness();
        yield* h.persist("finished", "finished-run", "completed");
        yield* h.sql`UPDATE orchestration_v2_projection_run_attempts
          SET payload_json = json_set(payload_json, '$.completedAt', ${at(0)})
          WHERE run_id = 'finished-run'`;
        for (let i = 0; i < 64; i++) yield* h.persist(`other-${i}`, `run-${i}`);
        const { delivery } = yield* h.moment(
          "claude",
          "finished",
          { hook_event_name: "Stop" },
          false,
        );
        assert.equal(h.joined(delivery)?.run_id, "finished-run");
        assert.isAtLeast(h.joins.length, 2);
        for (const [query, params] of h.joins) {
          const plan = yield* h.sql.unsafe<{ detail: string }>(
            `EXPLAIN QUERY PLAN ${query}`,
            params,
          );
          assert.match(plan.map((row) => row.detail).join("\n"), /SEARCH .*attempts_native_idx/);
        }
      }).pipe(Effect.scoped),
    ),
  );

  it.effect.each([
    { harness: "claude", event: "SessionStart", late: false },
    { harness: "claude", event: "UserPromptSubmit", late: false },
    { harness: "grok", event: "SessionStart", late: false },
    { harness: "claude", event: "SessionStart", late: true },
    { harness: "claude", event: "UserPromptSubmit", late: true },
    { harness: "grok", event: "SessionStart", late: true },
    { harness: "claude", event: "SessionStart", late: true, nextEvent: "PostToolUse" },
    { harness: "claude", event: "SessionStart", late: true, nextEvent: "UserPromptSubmit" },
    { harness: "claude", event: "SessionStart", late: true, nextEvent: "SessionStart" },
    { harness: "claude", event: "SessionStart", late: true, nextEvent: "Stop" },
    {
      harness: "claude",
      event: "UserPromptSubmit",
      late: true,
      nextEvent: "SessionStart",
      nextSource: "compact",
    },
  ])(
    "$harness $event joins on registration (over deadline: $late, next: $nextEvent)",
    ({ harness, event, late, nextEvent, nextSource }) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* startupHarness();
          const pending = yield* Effect.forkScoped(h.request(harness, event));
          assert.equal(yield* Queue.take(h.missing), "startup-session");
          if (late) {
            yield* TestClock.adjust("1300 millis");
            assert.equal((yield* Fiber.join(pending)).status, 204);
          }
          yield* h.persist();
          yield* h.sql`UPDATE orchestration_v2_projection_runs SET status = 'running' WHERE run_id = 'startup-run'`;
          yield* h.service.nativeSessionRegistered({
            nativeSessionId: "startup-session",
            runId: "startup-run",
          });
          const reply = yield* Fiber.join(pending);
          assert.equal(reply.status, 204);
          if (harness === "claude") {
            const next = yield* h.moment(
              harness,
              "startup-session",
              { hook_event_name: nextEvent ?? "PreToolUse", source: nextSource },
              false,
            );
            assert.equal(next.reply.status, 200);
            if (next.reply.status === 200)
              assert.include(
                next.reply.body,
                event === "SessionStart" ? "Public startup instructions." : h.index,
              );
            if (nextSource === "compact" && next.reply.status === 200)
              assert.equal(
                decodeBody(next.reply.body).hookSpecificOutput.additionalContext.split(h.index)
                  .length - 1,
                1,
              );
            yield* h.service.release(next.delivery);
            const retry = yield* h.moment(
              harness,
              "startup-session",
              { hook_event_name: "PreToolUse" },
              false,
            );
            assert.equal(retry.reply.status, 200);
            yield* h.service.settle(retry.delivery);
            const again = yield* h.moment(
              harness,
              "startup-session",
              { hook_event_name: "PreToolUse" },
              false,
            );
            assert.equal(again.reply.status, 204);
          }
          if (harness === "grok") {
            // SessionStart is a non-delivering Grok seam. A later normal hook still joins.
            const next = yield* h.moment(harness, "startup-session", {}, false);
            assert.equal(next.reply.status, 204);
            const row = h.db
              .prepare("SELECT status, run_id FROM moments WHERE delivery = ?")
              .get(next.delivery);
            assert.deepEqual(row, { status: "ok", run_id: "startup-run" });
            assert.equal(h.db.prepare("SELECT count(*) AS n FROM carries").get()!.n, 0);
          }
          assert.deepEqual(h.joined(), { status: "ok", run_id: "startup-run" });
        }).pipe(Effect.scoped),
      ),
  );

  it.effect.each(["UserPromptSubmit", "PreToolUse"])(
    "delivers a retained large Claude startup file through %s at its original limit",
    (nextEvent) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* startupHarness();
          const text = "p".repeat(nextEvent === "PreToolUse" ? 9490 : 8200);
          const start = NodePath.join(h.config.baseDir, "session-start.md");
          NodeFS.writeFileSync(start, text);
          NodeFS.writeFileSync(
            h.configPath,
            JSON.stringify({ exact_keys: [], session_start: [{ path: start, max_chars: 9600 }] }),
          );
          assert.equal((yield* h.request("claude", "SessionStart")).status, 204);
          yield* TestClock.adjust("1300 millis");
          yield* h.persist();
          yield* h.service.nativeSessionRegistered({
            nativeSessionId: "startup-session",
            runId: "startup-run",
          });
          const next = yield* h.moment(
            "claude",
            "startup-session",
            { hook_event_name: nextEvent },
            false,
          );
          assert.equal(next.reply.status, 200);
          if (next.reply.status === 200) assert.include(next.reply.body, text);
          assert.equal(
            h.db.prepare("SELECT coalesce(sum(serve_used), 0) AS used FROM budgets").get()!.used,
            0,
          );
          yield* h.service.release(next.delivery);
          const retry = yield* h.moment(
            "claude",
            "startup-session",
            { hook_event_name: nextEvent },
            false,
          );
          assert.equal(retry.reply.status, 200);
          yield* h.service.settle(retry.delivery);
          assert.equal(
            (yield* h.moment("claude", "startup-session", { hook_event_name: nextEvent }, false))
              .reply.status,
            204,
          );
        }).pipe(Effect.scoped),
      ),
  );

  it.effect(
    "rechecks identity when the last starting run registers before retention installation",
    () =>
      withNode(
        Effect.gen(function* () {
          const lookedUp = yield* Deferred.make<void>();
          const proceed = yield* Deferred.make<void>();
          let reads = 0;
          const h = yield* makeHarness(undefined, false, (rows) =>
            ++reads === 1 && rows.length === 0
              ? Deferred.succeed(lookedUp, undefined).pipe(Effect.andThen(Deferred.await(proceed)))
              : Effect.void,
          );
          const index = NodePath.join(h.config.baseDir, "library-index.md");
          NodeFS.writeFileSync(index, "# Public Library\n");
          NodeFS.writeFileSync(
            h.configPath,
            JSON.stringify({ exact_keys: [], great_library: index }),
          );
          yield* h.sql`INSERT INTO orchestration_v2_projection_runs
      (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
      VALUES ('startup-run', 'startup-thread', 1, 'custom-instance', 'starting', 'now', '{}')`;
          const pending = yield* Effect.forkScoped(
            h.service.moment({
              authorized: Effect.succeed(true),
              harness: "claude",
              delivery: "registration-race",
              contentLength: undefined,
              body: Effect.succeed(
                JSON.stringify({
                  hook_event_name: "UserPromptSubmit",
                  session_id: "startup-session",
                }),
              ),
            }),
          );
          yield* Deferred.await(lookedUp);
          yield* h.sql`INSERT INTO orchestration_v2_projection_run_attempts
      (attempt_id, thread_id, run_id, attempt_ordinal, root_node_id, provider,
        provider_instance_id, provider_thread_id, status, payload_json)
      VALUES ('attempt', 'startup-thread', 'startup-run', 1, 'node', 'custom-instance',
        'custom-instance', 'provider-thread', 'running', ${JSON.stringify({ nativeThreadId: "startup-session" })})`;
          yield* h.sql`UPDATE orchestration_v2_projection_runs SET status = 'running'`;
          yield* h.service.nativeSessionRegistered({
            nativeSessionId: "startup-session",
            runId: "startup-run",
          });
          yield* Deferred.succeed(proceed, undefined);
          const reply = yield* Fiber.join(pending);
          assert.equal(reply.status, 200);
          if (reply.status === 200) assert.include(reply.body, index);
        }).pipe(Effect.scoped),
      ),
  );

  it.effect(
    "returns the dispatch notification while recovery is blocked, then serves the first matched hook",
    () =>
      withNode(
        Effect.gen(function* () {
          const recovering = yield* Deferred.make<void>();
          const proceed = yield* Deferred.make<void>();
          const dispatched = yield* Deferred.make<void>();
          yield* Effect.addFinalizer(() => Deferred.succeed(proceed, undefined));
          const h = yield* startupHarness((fs) => ({
            ...fs,
            readFileString: (path, options) =>
              fs
                .readFileString(path, options)
                .pipe(
                  Effect.tap(() =>
                    path.endsWith("/session-start.md")
                      ? Deferred.succeed(recovering, undefined).pipe(
                          Effect.andThen(Deferred.await(proceed)),
                        )
                      : Effect.void,
                  ),
                ),
          }));
          const pending = yield* Effect.forkScoped(h.request("claude", "SessionStart"));
          yield* Queue.take(h.missing);
          yield* TestClock.adjust("1300 millis");
          yield* Fiber.join(pending);
          yield* h.persist();
          const notification = yield* Effect.forkScoped(
            h.service
              .nativeSessionRegistered({
                nativeSessionId: "startup-session",
                runId: "startup-run",
              })
              .pipe(Effect.andThen(Deferred.succeed(dispatched, undefined))),
          );
          yield* Deferred.await(recovering);
          // This is the real callback awaited immediately before dispatch, not an immediate mock.
          assert.isTrue(yield* Deferred.isDone(dispatched));
          const firstHook = yield* Effect.forkScoped(
            h.moment("claude", "startup-session", { hook_event_name: "PreToolUse" }, false),
          );
          yield* Deferred.succeed(proceed, undefined);
          const first = yield* Fiber.join(firstHook);
          assert.equal(first.reply.status, 200);
          if (first.reply.status === 200)
            assert.include(first.reply.body, "Public startup instructions.");
          yield* Fiber.join(notification);
        }).pipe(Effect.scoped),
      ),
  );

  it.effect.each(["external", "completed", "other-session", "ambiguous", "no-start", "tool"])(
    "rejects %s without guessing ownership",
    (scenario) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* startupHarness();
          if (scenario === "no-start") yield* h.sql`DELETE FROM orchestration_v2_projection_runs`;
          if (["completed", "other-session", "ambiguous"].includes(scenario))
            yield* h.persist(
              scenario === "other-session" ? "another-session" : "startup-session",
              "old-run",
              scenario === "completed" ? "completed" : "running",
            );
          if (scenario === "ambiguous") yield* h.persist("startup-session", "other-run");
          const retained = ["external", "completed", "other-session"].includes(scenario);
          const pending = yield* Effect.forkScoped(
            h.request("claude", scenario === "tool" ? "PreToolUse" : "UserPromptSubmit"),
          );
          // Complete without advancing the clock, even while an unrelated run is starting.
          assert.equal((yield* Fiber.join(pending)).status, 204);
          if (retained) {
            yield* Queue.take(h.missing);
            // A notification without a committed exact identity cannot join this moment.
            yield* h.service.nativeSessionRegistered({
              nativeSessionId: "startup-session",
              runId: "startup-run",
            });
          }
          assert.deepEqual(h.joined(), {
            status: scenario === "ambiguous" ? "ambiguous" : "unjoined",
            run_id: null,
          });
        }).pipe(Effect.scoped),
      ),
  );

  it.effect.each([
    { count: 33, payloadBytes: 0 },
    { count: 5, payloadBytes: 900_000 },
  ])(
    "bounds retained startup payloads ($count events, $payloadBytes bytes each)",
    ({ count, payloadBytes }) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* startupHarness();
          const pending = [];
          for (let n = 0; n < count; n++) {
            pending.push(
              yield* Effect.forkScoped(
                h.request("claude", "SessionStart", `session-${n}`, `delivery-${n}`, {
                  prompt: "x".repeat(payloadBytes),
                }),
              ),
            );
            assert.equal(yield* Queue.take(h.missing), `session-${n}`);
          }
          yield* TestClock.adjust("1300 millis");
          for (const fiber of pending) assert.equal((yield* Fiber.join(fiber)).status, 204);
          yield* h.persist("session-0");
          yield* h.service.nativeSessionRegistered({
            nativeSessionId: "session-0",
            runId: "startup-run",
          });
          assert.equal(h.joined("delivery-0")!.run_id, null);
          const last = `session-${count - 1}`;
          yield* h.persist(last, "startup-run", "running", 2);
          yield* h.service.nativeSessionRegistered({ nativeSessionId: last, runId: "startup-run" });
          const first = yield* h.moment(
            "claude",
            "session-0",
            { hook_event_name: "PreToolUse" },
            false,
          );
          assert.equal(first.reply.status, 204);
          const next = yield* h.moment("claude", last, { hook_event_name: "PreToolUse" }, false);
          assert.equal(next.reply.status, 200);
          if (next.reply.status === 200)
            assert.include(next.reply.body, "Public startup instructions.");
          assert.deepEqual(h.joined(`delivery-${count - 1}`), {
            status: "ok",
            run_id: "startup-run",
          });
        }).pipe(Effect.scoped),
      ),
  );

  it.effect("rejects an attempt completed while its startup context was being selected", () =>
    withNode(
      Effect.gen(function* () {
        const selecting = yield* Deferred.make<void>();
        const proceed = yield* Deferred.make<void>();
        const h = yield* startupHarness((fs) => ({
          ...fs,
          readFileString: (path, options) =>
            fs
              .readFileString(path, options)
              .pipe(
                Effect.tap(() =>
                  path.endsWith("/session-start.md")
                    ? Deferred.succeed(selecting, undefined).pipe(
                        Effect.andThen(Deferred.await(proceed)),
                      )
                    : Effect.void,
                ),
              ),
        }));
        const pending = yield* Effect.forkScoped(h.request("claude", "SessionStart"));
        yield* Queue.take(h.missing);
        yield* h.persist();
        const registration = yield* Effect.forkScoped(
          h.service.nativeSessionRegistered({
            nativeSessionId: "startup-session",
            runId: "startup-run",
          }),
        );
        yield* Deferred.await(selecting);
        yield* h.sql`UPDATE orchestration_v2_projection_run_attempts SET status = 'completed'`;
        yield* Deferred.succeed(proceed, undefined);
        assert.equal((yield* Fiber.join(pending)).status, 204);
        yield* Fiber.join(registration);
        assert.deepEqual(h.joined(), { status: "unjoined", run_id: null });
        assert.equal(h.db.prepare("SELECT count(*) AS n FROM carries").get()!.n, 0);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("recovers after the unmatched HTTP hook has finished", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* startupHarness();
        const pending = yield* Effect.forkScoped(h.request("claude", "SessionStart"));
        yield* Queue.take(h.missing);
        assert.equal((yield* Fiber.join(pending)).status, 204);
        yield* h.persist();
        yield* h.service.nativeSessionRegistered({
          nativeSessionId: "startup-session",
          runId: "startup-run",
        });
        const next = yield* h.moment(
          "claude",
          "startup-session",
          { hook_event_name: "PreToolUse" },
          false,
        );
        assert.equal(next.reply.status, 200);
        assert.deepEqual(h.joined(), { status: "ok", run_id: "startup-run" });
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("expires retained payloads before a later exact registration", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* startupHarness();
        const pending = yield* Effect.forkScoped(h.request("claude", "SessionStart"));
        yield* Queue.take(h.missing);
        yield* TestClock.adjust("11 seconds");
        assert.equal((yield* Fiber.join(pending)).status, 204);
        yield* h.persist();
        yield* h.service.nativeSessionRegistered({
          nativeSessionId: "startup-session",
          runId: "startup-run",
        });
        assert.deepEqual(h.joined(), { status: "unjoined", run_id: null });
        const next = yield* h.moment(
          "claude",
          "startup-session",
          { hook_event_name: "PreToolUse" },
          false,
        );
        assert.equal(next.reply.status, 204);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect(
    "parks the startup pruner while idle, wakes on insertion, prunes at TTL, and re-arms",
    () =>
      withNode(
        Effect.gen(function* () {
          const h = yield* startupHarness(undefined, Effect.void);
          const sleepDeadlines = () =>
            TestClock.testClockWith((clock) =>
              Effect.sync(() => clock.stateUnsafe().sleeps.map(([at]) => at)),
            );
          yield* TestClock.adjust(0);
          // Idle pruner blocks on Deferred instead of polling every 1 second.
          assert.isTrue((yield* sleepDeadlines()).every((at) => at >= 30_000));

          assert.equal((yield* h.request("claude", "SessionStart", "s1", "d1")).status, 204);
          yield* TestClock.adjust(0);
          assert.include(yield* sleepDeadlines(), 10_000);
          assert.notInclude(yield* sleepDeadlines(), 1_000);

          yield* TestClock.adjust("5 seconds");
          assert.equal((yield* h.request("claude", "SessionStart", "s2", "d2")).status, 204);
          yield* TestClock.adjust(0);
          assert.include(yield* sleepDeadlines(), 10_000);

          // At 10s, the background fiber prunes s1 and schedules s2's expiry at 15s.
          yield* TestClock.adjust("5 seconds");
          assert.include(yield* sleepDeadlines(), 15_000);
          yield* h.persist("s1", "startup-run", "running", 1);
          const joinsBeforeS1 = h.joins.length;
          yield* h.service.nativeSessionRegistered({ nativeSessionId: "s1", runId: "startup-run" });
          assert.equal(h.joins.length, joinsBeforeS1);
          assert.deepEqual(h.joined("d1"), { status: "unjoined", run_id: null });

          // At 15s, s2 is pruned and the pruner returns to idle (next sleeps are >= 30s).
          yield* TestClock.adjust("5 seconds");
          assert.isTrue((yield* sleepDeadlines()).every((at) => at >= 30_000));
          yield* h.persist("s2", "startup-run", "running", 2);
          const joinsBeforeS2 = h.joins.length;
          yield* h.service.nativeSessionRegistered({ nativeSessionId: "s2", runId: "startup-run" });
          assert.equal(h.joins.length, joinsBeforeS2);
          assert.deepEqual(h.joined("d2"), { status: "unjoined", run_id: null });

          // Inserting after returning to idle re-arms the pruner and still allows recovery before TTL.
          assert.equal((yield* h.request("claude", "SessionStart", "s3", "d3")).status, 204);
          yield* TestClock.adjust(0);
          assert.include(yield* sleepDeadlines(), 25_000);
          yield* h.persist("s3", "startup-run", "running", 3);
          yield* h.service.nativeSessionRegistered({ nativeSessionId: "s3", runId: "startup-run" });
          const followUp = yield* h.moment(
            "claude",
            "s3",
            { hook_event_name: "PreToolUse" },
            false,
          );
          assert.equal(followUp.reply.status, 200);
          assert.deepEqual(h.joined("d3"), { status: "ok", run_id: "startup-run" });
        }).pipe(Effect.scoped),
      ),
  );

  it.effect(
    "batches pending deny checks through contextmd_tool_anchor and adjudicates each claim",
    () =>
      withNode(
        Effect.gen(function* () {
          const h = yield* makeHarness(undefined, true);
          {
            using rawDb = new NodeSqlite.DatabaseSync(h.config.dbPath);
            prepareKnowledgeQueryIndexes(rawDb);
          }
          const keys = NodePath.join(h.config.baseDir, "keys");
          NodeFS.writeFileSync(
            NodePath.join(keys, "deny-shown-1.md"),
            "---\nid: deny-shown-1\ncommand: echo deny-shown\nmust-know-before: true\n---\nShown deny rule one.\n",
          );
          NodeFS.writeFileSync(
            NodePath.join(keys, "deny-shown-2.md"),
            "---\nid: deny-shown-2\ncommand: echo deny-shown\nmust-know-before: true\n---\nShown deny rule two.\n",
          );
          NodeFS.writeFileSync(
            NodePath.join(keys, "deny-hidden.md"),
            "---\nid: deny-hidden\ncommand: echo deny-hidden\nmust-know-before: true\n---\nHidden deny rule.\n",
          );
          NodeFS.writeFileSync(
            NodePath.join(keys, "deny-pending.md"),
            "---\nid: deny-pending\ncommand: echo deny-pending\nmust-know-before: true\n---\nPending deny rule.\n",
          );
          const session = "deny-session";
          const threadId = `thread-${session}`;
          const triggerDeny = (toolUseId: string, command: string) =>
            Effect.gen(function* () {
              const { delivery, reply } = yield* h.moment("claude", session, {
                hook_event_name: "PreToolUse",
                tool_use_id: toolUseId,
                tool_input: { command },
              });
              assert.equal(reply.status, 200);
              if (reply.status !== 200) throw new Error("expected deny reply");
              assert.equal((yield* h.service.settle(delivery)).status, 204);
              return decodeDenyBody(reply.body).hookSpecificOutput.permissionDecisionReason;
            });
          const shownReason = yield* triggerDeny("tool-shown", "echo deny-shown");
          const hiddenReason = yield* triggerDeny("tool-hidden", "echo deny-hidden");
          yield* triggerDeny("tool-pending", "echo deny-pending");

          const insertItem = (
            id: string,
            itemThread: string,
            ordinal: number,
            status: string,
            payload: string,
          ) =>
            h.sql`INSERT INTO orchestration_v2_projection_turn_items
              (turn_item_id, thread_id, ordinal, type, status, updated_at, payload_json)
              VALUES (${id}, ${itemThread}, ${ordinal}, 'command_execution', ${status}, 'now', ${payload})`;
          yield* insertItem(
            "item-shown",
            threadId,
            1,
            "completed",
            JSON.stringify({ nativeItemRef: { nativeId: "tool-shown" }, output: shownReason }),
          );
          yield* insertItem(
            "item-hidden",
            threadId,
            2,
            "completed",
            JSON.stringify({
              nativeItemRef: { nativeId: "tool-hidden" },
              output: "Blocked by another hook.",
            }),
          );
          // Same nativeId in another thread must not satisfy this thread's deny check.
          yield* insertItem(
            "item-other-thread",
            "thread-other",
            1,
            "completed",
            JSON.stringify({ nativeItemRef: { nativeId: "tool-hidden" }, output: hiddenReason }),
          );
          yield* insertItem(
            "item-pending",
            threadId,
            3,
            "running",
            JSON.stringify({ nativeItemRef: { nativeId: "tool-pending" }, output: "" }),
          );
          // Malformed JSON in the same thread must not break the indexed query.
          yield* insertItem("item-invalid-json", threadId, 4, "completed", "{not-json");

          h.denyChecks.length = 0;
          yield* h.moment(
            "claude",
            session,
            {
              hook_event_name: "PostToolUse",
              tool_use_id: "tool-after",
              tool_input: { command: "echo unrelated" },
            },
            false,
          );

          const batches = h.denyChecks.filter(([query]) => query.includes("AS native_id"));
          assert.equal(batches.length, 1);
          const [query, params] = batches[0]!;
          // 4 claims across 3 unique toolUseIds -> 1 threadId + 3 deduplicated toolUseIds.
          assert.equal(params.length, 4);
          const plan = yield* h.sql.unsafe<{ readonly detail: string }>(
            `EXPLAIN QUERY PLAN ${query}`,
            params,
          );
          assert.match(
            plan.map((row) => row.detail).join("\n"),
            /SEARCH orchestration_v2_projection_turn_items USING INDEX contextmd_tool_anchor/,
          );
          const verdicts = h.db
            .prepare(
              `SELECT c.entry, c.tool_use_id, c.checked, k.outcome
               FROM claims c JOIN candidates k ON k.id = c.candidate_id
               WHERE c.session = ? AND c.kind = 'deny'
               ORDER BY c.entry`,
            )
            .all(session);
          assert.deepEqual(verdicts, [
            {
              entry: "deny-hidden",
              tool_use_id: "tool-hidden",
              checked: "hidden",
              outcome: "hidden",
            },
            {
              entry: "deny-pending",
              tool_use_id: "tool-pending",
              checked: null,
              outcome: "awaiting_evidence",
            },
            {
              entry: "deny-shown-1",
              tool_use_id: "tool-shown",
              checked: "shown",
              outcome: "injected",
            },
            {
              entry: "deny-shown-2",
              tool_use_id: "tool-shown",
              checked: "shown",
              outcome: "injected",
            },
          ]);
        }).pipe(Effect.scoped),
      ),
  );
});

describe("ContextMD Library callback scheduling", () => {
  it.effect(
    "keeps unchanged parses through events, target refresh and missed-event reconciliation",
    () =>
      withNode(
        Effect.gen(function* () {
          const events = yield* Queue.unbounded<string>();
          const handled = yield* Queue.unbounded<string>();
          const reads: string[] = [];
          const targets: string[] = [];
          const h = yield* makeHarness((fs) => ({
            ...fs,
            watch: (root) =>
              NodePath.basename(root) === "keys"
                ? Stream.fromQueue(events).pipe(
                    Stream.flatMap((path) =>
                      Stream.concat(
                        Stream.make({ _tag: "Update" as const, path }),
                        Stream.fromEffectDrain(Queue.offer(handled, path)),
                      ),
                    ),
                  )
                : Stream.never,
            readFile: (path) => {
              if (path.endsWith(".md")) reads.push(NodePath.basename(path));
              return fs.readFile(path);
            },
            realPath: (path) =>
              fs.realPath(path).pipe(
                Effect.tap((result) =>
                  Effect.sync(() => {
                    if (path.endsWith("/external")) targets.push(NodePath.basename(result));
                  }),
                ),
              ),
          }));
          const root = h.config.baseDir;
          const file = NodePath.join(root, "keys", "second.md");
          const link = NodePath.join(root, "external");
          for (const name of ["before", "after"])
            NodeFS.writeFileSync(NodePath.join(root, name), "");
          NodeFS.symlinkSync("before", link);
          const entry = "---\nid: second\ncommand: two\ntarget: ../external\n---\n";
          NodeFS.writeFileSync(file, entry + "original");
          yield* h.moment();
          reads.length = 0;
          NodeFS.unlinkSync(link);
          NodeFS.symlinkSync("after", link);
          yield* TestClock.adjust("3 seconds");
          for (let i = 0; i < 100; i++) yield* h.moment();
          assert.deepEqual(reads, []);
          assert.deepEqual(targets, ["before", "after"]);
          for (const text of ["new text", "updated again"]) {
            NodeFS.writeFileSync(file, entry + text);
            yield* Queue.offer(events, "second.md");
            yield* Queue.take(handled);
            yield* h.moment();
            assert.deepEqual(reads.splice(0), ["second.md"]);
          }
          NodeFS.writeFileSync(file, entry + "missed notification");
          yield* TestClock.adjust("60 seconds");
          yield* h.moment();
          assert.deepEqual(reads, ["second.md"]);
        }).pipe(Effect.scoped),
      ),
  );

  it.effect("releases expired watches without reloading unrelated Libraries", () =>
    withNode(
      Effect.gen(function* () {
        const changed = yield* Deferred.make<void>();
        const closed = yield* Queue.unbounded<string>();
        const reads: string[] = [];
        const h = yield* makeHarness((fs) => ({
          ...fs,
          readDirectory: (root) => {
            reads.push(root);
            return fs.readDirectory(root);
          },
          watch: (root) =>
            Stream.fromEffect(
              NodePath.basename(root) === "keys"
                ? Deferred.await(changed).pipe(
                    Effect.as({ _tag: "Update" as const, path: "public.md" }),
                  )
                : Effect.never,
            ).pipe(Stream.ensuring(Queue.offer(closed, root))),
        }));
        const root = NodeFS.realpathSync(h.config.baseDir);
        const first = NodePath.join(root, "keys");
        const second = NodePath.join(root, "second");
        NodeFS.mkdirSync(second);
        yield* h.moment();
        NodeFS.writeFileSync(h.configPath, JSON.stringify({ exact_keys: [second] }));
        yield* h.moment("claude", "second");
        yield* Deferred.succeed(changed, undefined);
        assert.equal(yield* Queue.take(closed), first);
        yield* h.moment("claude", "again");
        assert.deepEqual(reads, [first, second]);
        yield* TestClock.adjust("61 seconds");
        NodeFS.writeFileSync(h.configPath, JSON.stringify({ exact_keys: [first] }));
        yield* h.moment("claude", "third");
        assert.equal(yield* Queue.take(closed), second);
        assert.deepEqual(reads, [first, second, first]);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("skips the transcript while Cue is down", () =>
    withNode(
      Effect.gen(function* () {
        using probe = vi.spyOn(CueClient.prototype, "probe").mockResolvedValue(false);
        // Keep config reads synchronous when the test clock wakes the probe.
        const fs = yield* FileSystem.FileSystem;
        let info: FileSystem.File.Info | undefined;
        const h = yield* makeHarness(
          (base) => ({
            ...base,
            stat: (file) =>
              file.endsWith("/serving.json") && info ? Effect.succeed(info) : base.stat(file),
            readFileString: (file, encoding) =>
              file.endsWith("/serving.json")
                ? Effect.sync(() => NodeFS.readFileSync(file, "utf8"))
                : base.readFileString(file, encoding),
          }),
          false,
          undefined,
          Effect.void,
        );
        const cue = NodePath.join(h.config.baseDir, "keys");
        const url = "http://127.0.0.1:12345";
        NodeFS.writeFileSync(
          NodePath.join(cue, "cue.md"),
          `---\nid: public-cue\nname: Public\napplies: A public request.\ntarget: ${h.configPath}\n---\nPublic knowledge.\n`,
        );
        NodeFS.writeFileSync(
          h.configPath,
          JSON.stringify({ exact_keys: [], cue: [cue], cue_url: url }),
        );
        info = yield* fs.stat(h.configPath);
        h.db.prepare("INSERT INTO cue_down VALUES (?, 0)").run(url);
        const { delivery } = yield* h.moment("claude", "down", {
          hook_event_name: "UserPromptSubmit",
        });
        yield* TestClock.adjust("30 seconds");
        assert.equal(probe.mock.calls.length, 1);
        NodeFS.writeFileSync(h.configPath, "{}");
        info = yield* fs.stat(h.configPath);
        yield* TestClock.adjust("30 seconds");
        assert.equal(h.transcriptReads(), 0);
        assert.equal(probe.mock.calls.length, 1);
        assert.equal(
          h.db.prepare("SELECT cue_status FROM moments WHERE delivery = ?").get(delivery)
            ?.cue_status,
          "not_called",
        );
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("serves first input when filesystem callbacks share a busy event-loop turn", () =>
    withNode(
      Effect.gen(function* () {
        const completions = yield* Queue.unbounded<void>();
        let inFlight = 0;
        let ready: Deferred.Deferred<void>[] = [];
        // The files are real and fast. Delay processing their completed callbacks together,
        // as a busy main loop does, rather than inventing slow disk or holding a SQL lock.
        const callback = <A, E>(read: Effect.Effect<A, E>) =>
          Effect.gen(function* () {
            inFlight += 1;
            const result = yield* Effect.exit(read).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  inFlight -= 1;
                }),
              ),
            );
            const release = yield* Deferred.make<void>();
            ready.push(release);
            yield* Queue.offer(completions, undefined);
            yield* Deferred.await(release);
            return yield* result;
          });
        const h = yield* makeHarness((fs) => ({
          ...fs,
          stat: (path) => callback(fs.stat(path)),
          realPath: (path) => callback(fs.realPath(path)),
          readDirectory: (path, options) => callback(fs.readDirectory(path, options)),
          readFile: (path) => callback(fs.readFile(path)),
          readFileString: (path, options) => callback(fs.readFileString(path, options)),
        }));
        const roots = ["keys", "great", "cue"].map((name) => NodePath.join(h.config.baseDir, name));
        NodeFS.unlinkSync(NodePath.join(roots[0]!, "public.md"));
        const index = NodePath.join(h.config.baseDir, "library-index.md");
        NodeFS.writeFileSync(index, "# Public Great Library\n");
        NodeFS.mkdirSync(NodePath.join(h.config.baseDir, ".git"));
        NodeFS.writeFileSync(NodePath.join(h.config.baseDir, ".git", "HEAD"), "public-owner\n");
        for (const [source, count] of [6, 1, 9].entries()) {
          const root = roots[source]!;
          NodeFS.mkdirSync(root, { recursive: true });
          for (let entry = 0; entry < count; entry++) {
            NodeFS.writeFileSync(
              NodePath.join(root, `${entry}.md`),
              source === 2
                ? `---\nid: cue-${entry}\nname: Public ${entry}\napplies: A public request.\ntarget: ${index}\n---\nUseful Cue ${entry}.\n`
                : `---\nid: exact-${source}-${entry}\ncommand: public-${entry}\n${source === 0 && entry === 0 ? "name: In exact source\napplies: A public request.\n" : ""}target: ${index}\n---\nExact knowledge.\n`,
            );
          }
        }
        const cueRequests: ReturnType<typeof decodeCueRequest>[] = [];
        const server = NodeHttp.createServer((request, response) => {
          let body = "";
          request.setEncoding("utf8");
          request.on("data", (chunk: string) => {
            body += chunk;
          });
          request.on("end", () => {
            cueRequests.push(decodeCueRequest(body));
            response.writeHead(200, { "content-type": "application/json" });
            response.end(
              JSON.stringify({ adapter: "public", threshold: 0.5, scores: { "cue-0": 1 } }),
            );
          });
        });
        yield* Effect.addFinalizer(() =>
          Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                server.closeAllConnections();
                server.close(() => resolve());
              }),
          ),
        );
        yield* Effect.callback<void>((resume) => {
          server.listen(0, "127.0.0.1", () => resume(Effect.void));
        });
        const address = server.address();
        assert.isNotNull(address);
        if (address === null || typeof address === "string") return;
        NodeFS.writeFileSync(
          h.configPath,
          JSON.stringify({
            exact_keys: roots.slice(0, 2),
            cue: [roots[2]],
            library_min_score: 1,
            library_inline_min_score: 1,
            cue_url: `http://127.0.0.1:${address.port}`,
            great_library: index,
          }),
        );
        const session = "busy-files-first-input";
        yield* h.sql`INSERT INTO orchestration_v2_projection_turn_items (
          turn_item_id, thread_id, ordinal, type, status, updated_at, payload_json
        ) VALUES ('busy-user', ${`thread-${session}`}, 1, 'user_message', 'completed',
          '2026-01-01T00:00:00Z', ${JSON.stringify({ text: "Public request." })})`;
        const serve = <A, E>(work: Effect.Effect<A, E>) =>
          Effect.gen(function* () {
            const pending = yield* Effect.forkScoped(work);
            while (true) {
              const next = yield* Effect.raceFirst(
                Queue.take(completions).pipe(Effect.as("callbacks" as const)),
                Fiber.await(pending).pipe(Effect.as("done" as const)),
              );
              if (next === "done") return yield* Fiber.join(pending);
              if (inFlight > 0 || ready.length === 0) continue;
              const batch = ready;
              ready = [];
              // Controlled pressure, not a callback-rate estimate from the live context switches.
              yield* TestClock.adjust("15 millis");
              yield* Effect.forEach(batch, (release) => Deferred.succeed(release, undefined));
            }
          });
        const first = yield* serve(
          h.moment("claude", session, { hook_event_name: "UserPromptSubmit" }),
        );
        const row = h.db
          .prepare(
            "SELECT status, reason, owners_json, cue_status, server_ms FROM moments WHERE delivery = ?",
          )
          .get(first.delivery);
        assert.equal(first.reply.status, 200, JSON.stringify(row));
        if (first.reply.status !== 200) return;
        const context = decodeBody(first.reply.body).hookSpecificOutput.additionalContext;
        assert.include(context, `Read ${index} in full.`);
        assert.include(context, "Useful Cue 0.");
        assert.deepEqual(
          JSON.parse(String(row!.owners_json)),
          Object.fromEntries(roots.map((root) => [root, "public-owner"])),
        );
        assert.equal(row!.cue_status, "ok");
        assert.isBelow(Number(row!.server_ms), 950);
        assert.equal(cueRequests.length, 1);
        assert.isFalse(cueRequests[0]!.entries.some((e) => "pinned" in e));
        assert.lengthOf(cueRequests[0]!.entries, 10);
        assert.include(
          cueRequests[0]!.entries.map((entry) => entry.id),
          "exact-0-0",
        );
        yield* h.service.settle(first.delivery);
        const charged = h.db.prepare("SELECT serve_used FROM budgets").get();
        assert.deepEqual(
          h.db
            .prepare(
              "SELECT bytes FROM candidates WHERE matcher = 'great_library' AND outcome = 'injected'",
            )
            .get(),
          {
            bytes: Buffer.byteLength(
              `ContextMD, the user's own rule store, applies this rule from the user here:\n\nThe Great Library holds knowledge shared across projects and personal knowledge outside any project. Read ${index} in full.`,
              "utf8",
            ),
          },
        );
        const repeat = yield* serve(
          h.moment("claude", session, { hook_event_name: "UserPromptSubmit" }),
        );
        assert.equal(repeat.reply.status, 204);
        assert.deepEqual(h.db.prepare("SELECT serve_used FROM budgets").get(), charged);
        assert.deepEqual(
          h.db
            .prepare(
              "SELECT count(*) AS n FROM candidates WHERE matcher = 'great_library' AND outcome = 'injected'",
            )
            .get(),
          { n: 1 },
        );
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("serves overlapping first inputs when each filesystem turn stays busy", () =>
    withNode(
      Effect.gen(function* () {
        const completions = yield* Queue.unbounded<void>();
        let inFlight = 0;
        let ready: Deferred.Deferred<void>[] = [];
        // Same gate as the single-load test. 45ms is long enough that the
        // 6/1/9 census misses 950ms if each Library still waits for the
        // previous one, and short enough that one shared read of those
        // files fits. It is a controlled turn, not a live callback rate.
        const turn = "45 millis";
        const callback = <A, E>(read: Effect.Effect<A, E>) =>
          Effect.gen(function* () {
            inFlight += 1;
            const result = yield* Effect.exit(read).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  inFlight -= 1;
                }),
              ),
            );
            const release = yield* Deferred.make<void>();
            ready.push(release);
            yield* Queue.offer(completions, undefined);
            yield* Deferred.await(release);
            return yield* result;
          });
        const h = yield* makeHarness((fs) => ({
          ...fs,
          stat: (path) => callback(fs.stat(path)),
          realPath: (path) => callback(fs.realPath(path)),
          readDirectory: (path, options) => callback(fs.readDirectory(path, options)),
          readFile: (path) => callback(fs.readFile(path)),
          readFileString: (path, options) => callback(fs.readFileString(path, options)),
        }));
        const roots = ["keys", "great", "cue"].map((name) => NodePath.join(h.config.baseDir, name));
        NodeFS.unlinkSync(NodePath.join(roots[0]!, "public.md"));
        const index = NodePath.join(h.config.baseDir, "library-index.md");
        NodeFS.writeFileSync(index, "# Public Great Library\n");
        NodeFS.mkdirSync(NodePath.join(h.config.baseDir, ".git"));
        NodeFS.writeFileSync(NodePath.join(h.config.baseDir, ".git", "HEAD"), "public-owner\n");
        for (const [source, count] of [6, 1, 9].entries()) {
          const root = roots[source]!;
          NodeFS.mkdirSync(root, { recursive: true });
          for (let entry = 0; entry < count; entry++) {
            NodeFS.writeFileSync(
              NodePath.join(root, `${entry}.md`),
              source === 2
                ? `---\nid: cue-${entry}\nname: Public ${entry}\napplies: A public request.\ntarget: ${index}\n---\nUseful Cue ${entry}.\n`
                : `---\nid: exact-${source}-${entry}\ncommand: public-${entry}\n${source === 0 && entry === 0 ? "name: In exact source\napplies: A public request.\n" : ""}target: ${index}\n---\nExact knowledge.\n`,
            );
          }
        }
        const cueRequests: ReturnType<typeof decodeCueRequest>[] = [];
        const server = NodeHttp.createServer((request, response) => {
          let body = "";
          request.setEncoding("utf8");
          request.on("data", (chunk: string) => {
            body += chunk;
          });
          request.on("end", () => {
            cueRequests.push(decodeCueRequest(body));
            response.writeHead(200, { "content-type": "application/json" });
            response.end(
              JSON.stringify({ adapter: "public", threshold: 0.5, scores: { "cue-0": 2.5 } }),
            );
          });
        });
        yield* Effect.addFinalizer(() =>
          Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                server.closeAllConnections();
                server.close(() => resolve());
              }),
          ),
        );
        yield* Effect.callback<void>((resume) => {
          server.listen(0, "127.0.0.1", () => resume(Effect.void));
        });
        const address = server.address();
        assert.isNotNull(address);
        if (address === null || typeof address === "string") return;
        NodeFS.writeFileSync(
          h.configPath,
          JSON.stringify({
            exact_keys: roots.slice(0, 2),
            cue: [roots[2]],
            cue_url: `http://127.0.0.1:${address.port}`,
            great_library: index,
          }),
        );
        const sessions = ["busy-overlap-claude", "busy-overlap-codex"] as const;
        for (const session of sessions) {
          yield* h.sql`INSERT INTO orchestration_v2_projection_turn_items (
            turn_item_id, thread_id, ordinal, type, status, updated_at, payload_json
          ) VALUES (${`busy-user-${session}`}, ${`thread-${session}`}, 1, 'user_message', 'completed',
            '2026-01-01T00:00:00Z', ${JSON.stringify({ text: "Public request." })})`;
        }
        const left = yield* Effect.forkScoped(
          h.moment("claude", sessions[0], { hook_event_name: "UserPromptSubmit" }),
        );
        const right = yield* Effect.forkScoped(
          h.moment("codex", sessions[1], { hook_event_name: "UserPromptSubmit" }),
        );
        let batches = 0;
        while (true) {
          const next = yield* Effect.raceFirst(
            Queue.take(completions).pipe(Effect.as("callbacks" as const)),
            Effect.all([Fiber.await(left), Fiber.await(right)], { concurrency: 2 }).pipe(
              Effect.as("done" as const),
            ),
          );
          if (next === "done") break;
          if (inFlight > 0 || ready.length === 0) continue;
          const batch = ready;
          ready = [];
          batches += 1;
          yield* TestClock.adjust(turn);
          yield* Effect.forEach(batch, (release) => Deferred.succeed(release, undefined), {
            concurrency: "unbounded",
          });
        }
        const replies = [yield* Fiber.join(left), yield* Fiber.join(right)];
        for (const reply of replies) {
          const row = h.db
            .prepare(
              "SELECT status, reason, owners_json, cue_status, server_ms FROM moments WHERE delivery = ?",
            )
            .get(reply.delivery);
          assert.equal(reply.reply.status, 200, JSON.stringify({ batches, row }));
          if (reply.reply.status !== 200) return;
          assert.include(
            decodeBody(reply.reply.body).hookSpecificOutput.additionalContext,
            `Read ${index} in full.`,
          );
          assert.deepEqual(
            JSON.parse(String(row!.owners_json)),
            Object.fromEntries(roots.map((root) => [root, "public-owner"])),
          );
          assert.equal(row!.cue_status, "ok");
          assert.isBelow(Number(row!.server_ms), 950);
        }
        assert.equal(cueRequests.length, 2);
      }).pipe(Effect.scoped),
    ),
  );
});

describe("ContextMD deadline phase diagnostics", () => {
  it.effect("records completed and active phase durations only for a deadline cut", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const authEntered = yield* Deferred.make<void>();
        const authRelease = yield* Deferred.make<void>();
        const bodyEntered = yield* Deferred.make<void>();
        const bodyRelease = yield* Deferred.make<void>();
        const request = yield* Effect.forkScoped(
          h.service.moment({
            harness: "claude",
            delivery: "phase-body",
            contentLength: undefined,
            authorized: Deferred.succeed(authEntered, undefined).pipe(
              Effect.andThen(Deferred.await(authRelease)),
              Effect.as(true),
            ),
            body: Deferred.succeed(bodyEntered, undefined).pipe(
              Effect.andThen(Deferred.await(bodyRelease)),
              Effect.as("private body that must never enter diagnostics"),
            ),
          }),
        );
        yield* Deferred.await(authEntered);
        yield* TestClock.adjust("100 millis");
        yield* Deferred.succeed(authRelease, undefined);
        yield* Deferred.await(bodyEntered);
        yield* TestClock.adjust("850 millis");
        assert.equal((yield* Fiber.join(request)).status, 204);
        assert.deepEqual(
          h.db.prepare("SELECT status, reason FROM moments WHERE delivery = 'phase-body'").get(),
          {
            status: "over_budget",
            reason:
              '{"phase":"body","active_ms":850,"completed_ms":{"authorization":100,"off_flag":0,"request":0}}',
          },
        );
        assert.deepEqual(h.db.prepare("SELECT count(*) AS n FROM candidates").get(), { n: 0 });
        assert.deepEqual(h.db.prepare("SELECT count(*) AS n FROM budgets").get(), { n: 0 });
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("keeps concurrent deadline phase observations request-local", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const authEntered = yield* Deferred.make<void>();
        const bodyEntered = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const auth = yield* Effect.forkScoped(
          h.service.moment({
            harness: "claude",
            delivery: "phase-auth",
            contentLength: undefined,
            authorized: Deferred.succeed(authEntered, undefined).pipe(
              Effect.andThen(Deferred.await(release)),
              Effect.as(true),
            ),
            body: Effect.succeed("{}"),
          }),
        );
        const body = yield* Effect.forkScoped(
          h.service.moment({
            harness: "codex",
            delivery: "phase-body-concurrent",
            contentLength: undefined,
            authorized: Effect.succeed(true),
            body: Deferred.succeed(bodyEntered, undefined).pipe(
              Effect.andThen(Deferred.await(release)),
              Effect.as("{}"),
            ),
          }),
        );
        yield* Deferred.await(authEntered);
        yield* Deferred.await(bodyEntered);
        yield* TestClock.adjust("950 millis");
        assert.equal((yield* Fiber.join(auth)).status, 204);
        assert.equal((yield* Fiber.join(body)).status, 204);
        assert.deepEqual(
          h.db.prepare("SELECT reason FROM moments WHERE delivery = 'phase-auth'").get(),
          { reason: '{"phase":"authorization","active_ms":950,"completed_ms":{}}' },
        );
        assert.deepEqual(
          h.db.prepare("SELECT reason FROM moments WHERE delivery = 'phase-body-concurrent'").get(),
          {
            reason:
              '{"phase":"body","active_ms":950,"completed_ms":{"authorization":0,"off_flag":0,"request":0}}',
          },
        );
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("preserves malformed-event and unauthorized reasons", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        for (const authorized of [true, false]) {
          assert.equal(
            (yield* h.service.moment({
              harness: "claude",
              delivery: `invalid-${authorized}`,
              contentLength: undefined,
              authorized: Effect.succeed(authorized),
              body: Effect.succeed("{private malformed body"),
            })).status,
            authorized ? 204 : 401,
          );
        }
        assert.deepEqual(h.db.prepare("SELECT status, reason FROM moments ORDER BY id").all(), [
          { status: "bad_event", reason: "json" },
          { status: "unauthorized", reason: null },
        ]);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("measures elapsed time with the request's injected monotonic clock", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const clock = yield* Clock.Clock;
        const entered = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const pending = yield* Effect.forkScoped(
          h.service
            .moment({
              harness: "claude",
              delivery: "fixed-wall-clock",
              contentLength: undefined,
              authorized: Deferred.succeed(entered, undefined).pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.as(true),
              ),
              body: Effect.succeed("{}"),
            })
            .pipe(
              Effect.provideService(Clock.Clock, {
                ...clock,
                currentTimeMillis: Effect.succeed(1_000_000),
                currentTimeMillisUnsafe: () => 1_000_000,
              }),
            ),
        );
        yield* Deferred.await(entered);
        yield* TestClock.adjust("950 millis");
        assert.equal((yield* Fiber.join(pending)).status, 204);
        assert.deepEqual(
          h.db
            .prepare("SELECT reason, server_ms FROM moments WHERE delivery = 'fixed-wall-clock'")
            .get(),
          {
            reason: '{"phase":"authorization","active_ms":950,"completed_ms":{}}',
            server_ms: 0,
          },
        );
      }).pipe(Effect.scoped),
    ),
  );

  it.effect.each(["config", "library_load", "selection", "pointer_prepare"])(
    "attributes a blocked %s filesystem boundary",
    (phase) =>
      withNode(
        Effect.gen(function* () {
          const entered = yield* Deferred.make<void>();
          const release = yield* Deferred.make<void>();
          const gate = Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
          );
          const h = yield* makeHarness((fs) => ({
            ...fs,
            readFileString: (path, options) => {
              const read = fs.readFileString(path, options);
              return (phase === "config" && path.endsWith("/serving.json")) ||
                (phase === "selection" && path.endsWith("/session-start.md"))
                ? gate.pipe(Effect.andThen(read))
                : read;
            },
            readDirectory: (path) =>
              phase === "library_load" && path.endsWith("/keys")
                ? gate.pipe(Effect.andThen(fs.readDirectory(path)))
                : fs.readDirectory(path),
            stat: (path) =>
              phase === "pointer_prepare" && path.endsWith("/library-index.md")
                ? gate.pipe(Effect.andThen(fs.stat(path)))
                : fs.stat(path),
          }));
          const index = NodePath.join(h.config.baseDir, "library-index.md");
          const start = NodePath.join(h.config.baseDir, "session-start.md");
          NodeFS.writeFileSync(index, "# Public Library\n");
          NodeFS.writeFileSync(start, "Public session instructions.\n");
          NodeFS.writeFileSync(
            h.configPath,
            JSON.stringify({
              exact_keys: [NodePath.join(h.config.baseDir, "keys")],
              great_library: index,
              session_start: [{ path: start, max_chars: 100 }],
            }),
          );
          const pending = yield* Effect.forkScoped(
            h.moment("claude", `phase-${phase}`, {
              hook_event_name: phase === "selection" ? "SessionStart" : "UserPromptSubmit",
              source: "startup",
            }),
          );
          yield* Deferred.await(entered);
          yield* TestClock.adjust("950 millis");
          assert.equal((yield* Fiber.join(pending)).reply.status, 204);
          const row = h.db.prepare("SELECT reason FROM moments ORDER BY id DESC LIMIT 1").get();
          assert.isDefined(row);
          const diagnostic = decodeDeadline(String(row!.reason));
          assert.equal(diagnostic.phase, phase);
          assert.equal(diagnostic.active_ms, 950);
          assert.equal(diagnostic.completed_ms.authorization, 0);
          assert.notProperty(diagnostic.completed_ms, phase);
        }).pipe(Effect.scoped),
      ),
  );

  it.effect.each(["run_join", "cue_window"])(
    "attributes a blocked %s on the actual SQLite reader",
    (phase) =>
      withNode(
        Effect.gen(function* () {
          const entered = yield* Deferred.make<void>();
          const proceed = yield* Deferred.make<void>();
          const gate = Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(proceed)),
          );
          const h = yield* makeHarness(
            (fs) => ({
              ...fs,
              readFileString: (path, options) => {
                const read = fs.readFileString(path, options);
                return phase === "run_join" && path.endsWith("/serving.json")
                  ? read.pipe(Effect.tap(() => gate))
                  : read;
              },
              stat: (path) => {
                const stat = fs.stat(path);
                return phase === "cue_window" && path.endsWith("/library-index.md")
                  ? stat.pipe(Effect.tap(() => gate))
                  : stat;
              },
            }),
            true,
          );
          const index = NodePath.join(h.config.baseDir, "library-index.md");
          const cue = NodePath.join(h.config.baseDir, "cue");
          NodeFS.writeFileSync(index, "# Public Library\n");
          NodeFS.mkdirSync(cue);
          NodeFS.writeFileSync(
            NodePath.join(cue, "public.md"),
            `---\nid: public-cue\nname: Public\napplies: A public request.\ntarget: ${index}\n---\nPublic knowledge.\n`,
          );
          NodeFS.writeFileSync(
            h.configPath,
            JSON.stringify({
              exact_keys: [],
              great_library: index,
              cue: [cue],
              cue_url: "http://127.0.0.1:1",
            }),
          );
          const pending = yield* Effect.forkScoped(
            h.moment("claude", `phase-${phase}`, { hook_event_name: "UserPromptSubmit" }),
          );
          yield* Deferred.await(entered);
          const acquired = yield* Deferred.make<void>();
          const release = yield* Deferred.make<void>();
          const reader = yield* Effect.forkScoped(
            h.sql
              .withTransaction(
                Deferred.succeed(acquired, undefined).pipe(Effect.andThen(Deferred.await(release))),
              )
              .pipe(NodeSqliteClient.readOnly),
          );
          yield* Effect.addFinalizer(() => Deferred.succeed(release, undefined));
          yield* Deferred.await(acquired);
          yield* Deferred.succeed(proceed, undefined);
          // A user message that reached Cue has the longer, temporary limit.
          const cutMs = phase === "cue_window" ? 1650 : 950;
          yield* TestClock.adjust(cutMs);
          assert.equal((yield* Fiber.join(pending)).reply.status, 204);
          const row = h.db.prepare("SELECT reason FROM moments ORDER BY id DESC LIMIT 1").get();
          const diagnostic = decodeDeadline(String(row!.reason));
          assert.equal(diagnostic.phase, phase);
          assert.equal(diagnostic.active_ms, cutMs);
          assert.equal(diagnostic.completed_ms.config, 0);
          assert.notProperty(diagnostic.completed_ms, phase);
          yield* Deferred.succeed(release, undefined);
          yield* Fiber.join(reader);
        }).pipe(Effect.scoped),
      ),
  );

  // Only a user message gets the temporary longer Cue wait.
  it.effect.each([
    ["UserPromptSubmit", 1650],
    ["PostToolUseFailure", 950],
  ] as const)("distinguishes a %s Cue wait from building its window", ([event, cutMs]) =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const requested = yield* Deferred.make<NodeHttp.ServerResponse>();
        const server = NodeHttp.createServer((request, response) => {
          request.resume();
          Deferred.doneUnsafe(requested, Effect.succeed(response));
        });
        yield* Effect.addFinalizer(() =>
          Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                server.closeAllConnections();
                server.close(() => resolve());
              }),
          ),
        );
        yield* Effect.callback<void>((resume) => {
          server.listen(0, "127.0.0.1", () => resume(Effect.void));
        });
        const address = server.address();
        assert.isNotNull(address);
        if (address === null || typeof address === "string") return;
        const index = NodePath.join(h.config.baseDir, "library-index.md");
        const cue = NodePath.join(h.config.baseDir, "cue");
        NodeFS.writeFileSync(index, "# Public Library\n");
        NodeFS.mkdirSync(cue);
        NodeFS.writeFileSync(
          NodePath.join(cue, "public.md"),
          `---\nid: public-cue\nname: Public\napplies: A public request.\ntarget: ${index}\n---\nPublic knowledge.\n`,
        );
        NodeFS.writeFileSync(
          h.configPath,
          JSON.stringify({
            exact_keys: [],
            cue: [cue],
            cue_url: `http://127.0.0.1:${address.port}`,
          }),
        );
        yield* h.sql`INSERT INTO orchestration_v2_projection_turn_items (
          turn_item_id, thread_id, ordinal, type, status, updated_at, payload_json
        ) VALUES ('public-user', 'thread-phase-cue-wait', 1, 'user_message', 'completed',
          '2026-01-01T00:00:00Z', ${JSON.stringify({ text: "Public request." })})`;
        const pending = yield* Effect.forkScoped(
          h.moment("claude", "phase-cue-wait", { hook_event_name: event }),
        );
        const response = yield* Deferred.await(requested);
        yield* TestClock.adjust(cutMs);
        assert.equal((yield* Fiber.join(pending)).reply.status, 204);
        const row = h.db.prepare("SELECT reason FROM moments ORDER BY id DESC LIMIT 1").get();
        const diagnostic = decodeDeadline(String(row!.reason));
        assert.equal(diagnostic.phase, "cue_wait");
        assert.equal(diagnostic.active_ms, cutMs);
        assert.equal(diagnostic.completed_ms.cue_window, 0);
        response.writeHead(503);
        response.end("{}");
      }).pipe(Effect.scoped),
    ),
  );
});

describe("ContextMD serving under database contention", () => {
  it.live.each(["claude", "codex", "opencode"])(
    "serves the first %s pointer while a writer owns the shared connection",
    (harness) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* makeHarness(undefined, true);
          const session = "first-input-contention";
          // Seed a committed run without calling moment or warming its reader first.
          yield* h.sql`INSERT INTO orchestration_v2_projection_run_attempts (
            attempt_id, thread_id, run_id, attempt_ordinal, root_node_id, provider,
            provider_instance_id, provider_thread_id, status, payload_json
          ) VALUES ('first-attempt', 'first-thread', 'first-run', 1, 'node', 'codex',
            'codex', 'provider-thread', 'running', ${JSON.stringify({ nativeThreadId: session })})`;
          const index = NodePath.join(h.config.baseDir, "library-index.md");
          NodeFS.writeFileSync(index, "# Public Library\n");
          NodeFS.writeFileSync(
            h.configPath,
            JSON.stringify({ exact_keys: [], great_library: index }),
          );
          const authContext = yield* Layer.build(
            AuthSessions.layer.pipe(Layer.provide(Layer.succeed(SqlClient.SqlClient, h.sql))),
          );
          const auth = Context.get(authContext, AuthSessions.AuthSessionRepository);
          const sessionId = AuthSessionId.make("public-reader");
          // Only an isolated repository fixture, with no issued token or signing credential.
          yield* auth.create({
            sessionId,
            subject: "public-fixture",
            scopes: ["orchestration:read"],
            method: "bearer-access-token",
            client: {
              label: null,
              ipAddress: null,
              userAgent: null,
              deviceType: "unknown",
              os: null,
              browser: null,
            },
            issuedAt: DateTime.makeUnsafe("2026-01-01T00:00:00Z"),
            expiresAt: DateTime.makeUnsafe("2099-01-01T00:00:00Z"),
          });
          const acquired = yield* Deferred.make<void>();
          const release = yield* Deferred.make<void>();
          const writer = yield* Effect.forkScoped(
            h.sql.withTransaction(
              Deferred.succeed(acquired, undefined).pipe(Effect.andThen(Deferred.await(release))),
            ),
          );
          yield* Deferred.await(acquired);
          // The actual repository lookup SessionStore.verify performs before body identification.
          const authorized = auth.getById({ sessionId }).pipe(
            Effect.map(
              (row) =>
                Option.isSome(row) &&
                row.value.revokedAt === null &&
                row.value.scopes.includes("orchestration:read"),
            ),
            Effect.orDie,
          );
          const raw =
            harness === "opencode"
              ? { hook: "chat.message", input: { sessionID: session }, output: {} }
              : {
                  hook_event_name: "UserPromptSubmit",
                  session_id: session,
                  prompt: "Public question",
                };
          const started = yield* Clock.currentTimeMillis;
          const request = (delivery: string) => ({
            harness,
            delivery,
            ...(harness === "opencode" ? { pointerDelivery: `${delivery}-pointer` } : {}),
            authorized,
            contentLength: undefined,
            body: Effect.succeed(JSON.stringify(raw)),
          });
          const reply = yield* h.service.moment(request("first-input"));
          const observation = JSON.stringify(
            h.db
              .prepare(
                "SELECT status, reason, server_ms FROM moments WHERE delivery = 'first-input'",
              )
              .get(),
          );
          assert.isBelow(
            (yield* Clock.currentTimeMillis) - started,
            ContextmdServing.MOMENT_BUDGET_MS,
            observation,
          );
          assert.equal(reply.status, 200, observation);
          if (reply.status !== 200) return;
          assert.include(reply.body, "Great Library");
          const delivery = harness === "opencode" ? "first-input-pointer" : "first-input";
          const settled = yield* harness === "opencode"
            ? h.service.pointerSettle(delivery)
            : h.service.settle(delivery);
          assert.equal(settled.status, 204);
          assert.deepEqual(
            h.db
              .prepare(
                "SELECT matcher, outcome FROM candidates WHERE moment_id = (SELECT id FROM moments WHERE delivery = 'first-input')",
              )
              .all()
              .map((r) => ({ ...r })),
            [{ matcher: "great_library", outcome: "injected" }],
          );
          const text =
            harness === "opencode"
              ? decodePointerBody(reply.body).pointer
              : decodeBody(reply.body).hookSpecificOutput.additionalContext;
          const bytes = Buffer.byteLength(text, "utf8");
          assert.deepEqual(
            h.db
              .prepare("SELECT serve_bytes FROM deliveries WHERE delivery = ?")
              .all(delivery)
              .map((r) => ({ ...r })),
            [{ serve_bytes: bytes }],
          );
          assert.isAtMost(bytes, 8000);
          assert.deepEqual(
            h.db
              .prepare("SELECT serve_used FROM budgets WHERE run_id = 'first-run'")
              .all()
              .map((r) => ({ ...r })),
            [{ serve_used: bytes }],
          );
          // Settlement/claims stay on the serving connection and suppress another same-epoch copy.
          assert.equal((yield* h.service.moment(request("same-epoch"))).status, 204);
          yield* Deferred.succeed(release, undefined);
          yield* Fiber.join(writer);
          // The readOnly scope must end with the moment. A later write still succeeds, and
          // the next authorization reads the committed revocation rather than an old snapshot.
          yield* auth.revoke({ sessionId, revokedAt: DateTime.makeUnsafe("2026-10-15T00:00:00Z") });
          assert.equal((yield* h.service.moment(request("revoked"))).status, 401);
        }).pipe(Effect.scoped),
      ),
  );
});

describe("ContextMD shown service and harness seams", () => {
  it.effect.each(["claude", "codex"])(
    "records native consumption for %s after settle, never from hook return",
    (harness) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* makeHarness();
          const session = "native-positive";
          const path = NodePath.join(
            h.config.baseDir,
            harness === "claude" ? `${session}.jsonl` : `rollout-date-${session}.jsonl`,
          );
          const d = yield* h.moment(harness, session, {
            transcript_path: path,
            turn_id: "native-turn",
          });
          assert.equal(d.reply.status, 200);
          if (d.reply.status !== 200) return;
          assert.isNull(h.fact(d.delivery)!.shown);
          const text = decodeBody(d.reply.body).hookSpecificOutput.additionalContext;
          NodeFS.writeFileSync(
            path,
            jsonl(
              harness === "claude"
                ? claudeRows(session, text, d.now)
                : codexRows(session, text, d.now),
            ) + '{"type":"unfinished',
          );
          yield* h.service.settle(d.delivery);
          assert.equal(h.fact(d.delivery)!.shown, "unknown");
          yield* TestClock.adjust("1 second");
          yield* h.service.checkShown;
          assert.equal(h.fact(d.delivery)!.shown, "shown");
          assert.isNull(h.fact(d.delivery)!.shown_next);
          const ev = h.evidence(d.delivery);
          assert.equal(ev.v, 1);
          assert.equal(ev.source, harness === "claude" ? "claude_request_replay" : "codex_rollout");
          assert.isNumber(ev.checked_at);
          assert.notInclude(h.fact(d.delivery)!.shown_json!, text);
          assert.notInclude(h.fact(d.delivery)!.shown_json!, path);
        }),
      ),
  );

  it.effect.each(["before stat", "before open"])(
    "proves Codex SessionStart from a rollout archived %s",
    (when) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* startupHarness((fs) => ({
            ...fs,
            stream: (name, options) => {
              if (when === "before open" && name === path)
                NodeFS.renameSync(path, NodePath.join(archive, file));
              return fs.stream(name, options);
            },
          }));
          const session = "codex-start";
          const file = `rollout-date-${session}.jsonl`;
          const path = NodePath.join(h.config.baseDir, "sessions", "2026", "12", "31", file);
          const archive = NodePath.join(h.config.baseDir, "archived_sessions");
          NodeFS.mkdirSync(archive);
          const d = yield* h.moment("codex", session, {
            hook_event_name: "SessionStart",
            source: "compact",
            transcript_path: path,
          });
          if (d.reply.status !== 200) return assert.fail("expected startup context");
          const text = decodeBody(d.reply.body).hookSpecificOutput.additionalContext;
          assert.include(text, "Public startup instructions.");
          NodeFS.mkdirSync(NodePath.dirname(path), { recursive: true });
          NodeFS.writeFileSync(
            when === "before stat" ? NodePath.join(archive, file) : path,
            jsonl(codexRows(session, text, d.now)),
          );
          yield* h.service.settle(d.delivery);
          yield* TestClock.adjust("1 second");
          yield* h.service.checkShown;
          assert.equal(h.fact(d.delivery)!.shown, "shown");
        }),
      ),
  );

  it.effect("never substitutes a Codex archive for a live file, invalid layout or symlink", () =>
    withNode(
      Effect.gen(function* () {
        const reads: string[] = [];
        const h = yield* makeHarness((fs) => ({
          ...fs,
          stream: (file, options) => {
            reads.push(file);
            return fs.stream(file, options);
          },
        }));
        const archive = NodePath.join(h.config.baseDir, "archived_sessions");
        NodeFS.mkdirSync(archive);
        const live = NodePath.join(h.config.baseDir, "sessions");
        NodeFS.mkdirSync(live);
        for (const session of ["present", "elsewhere", "symlink", "invalid"]) {
          const file = `rollout-date-${session === "invalid" ? "wrong" : session}.jsonl`;
          const path = NodePath.join(session === "elsewhere" ? h.config.baseDir : live, file);
          const d = yield* h.moment("codex", session, { transcript_path: path });
          if (d.reply.status !== 200) return assert.fail("expected context");
          if (session === "present") NodeFS.writeFileSync(path, "{}\n");
          const target = NodePath.join(archive, file);
          if (session === "symlink") NodeFS.symlinkSync(h.configPath, target);
          else NodeFS.writeFileSync(target, "{}\n");
          yield* h.service.settle(d.delivery);
        }
        yield* h.service.checkShown;
        assert.deepEqual(reads, [NodePath.join(live, "rollout-date-present.jsonl")]);
      }),
    ),
  );

  it.effect("promotes a waiting Codex row after completed output is appended", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const session = "codex-waiting";
        const path = NodePath.join(h.config.baseDir, `rollout-date-${session}.jsonl`);
        const d = yield* h.moment("codex", session, {
          transcript_path: path,
          turn_id: "native-turn",
        });
        if (d.reply.status !== 200) return assert.fail("expected context reply");
        const text = decodeBody(d.reply.body).hookSpecificOutput.additionalContext;
        NodeFS.writeFileSync(path, jsonl(codexRows(session, text, d.now, false)));
        yield* h.service.settle(d.delivery);
        yield* h.service.checkShown;
        assert.equal(h.evidence(d.delivery).reason, "no_model_response");
        NodeFS.appendFileSync(path, jsonl(codexRows(session, text, d.now).slice(-1)));
        yield* TestClock.adjust("31 seconds");
        yield* h.service.checkShown;
        assert.equal(h.fact(d.delivery)!.shown, "shown");
      }),
    ),
  );

  it.effect("a Codex send confirmation waits for actual consuming model output", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const session = "codex-retained-send";
        const path = NodePath.join(h.config.baseDir, `rollout-date-${session}.jsonl`);
        const d = yield* h.moment("codex", session, {
          transcript_path: path,
          turn_id: "native-turn",
        });
        if (d.reply.status !== 200) return assert.fail("expected context reply");
        const text = decodeBody(d.reply.body).hookSpecificOutput.additionalContext;
        NodeFS.writeFileSync(
          path,
          jsonl([
            ...codexRows(session, text, d.now, false),
            {
              type: "response_item",
              timestamp: at(d.now + 0.02),
              payload: {
                type: "message",
                role: "assistant",
                id: "send-confirmation",
                internal_chat_message_metadata_passthrough: { turn_id: "native-turn" },
                content: [{ type: "output_text", text: "The synthetic job is done." }],
              },
              metadata: {
                delivered_assistant_message: "codex:code-mode-delivery:v1:complete",
                user_input_order: 7,
              },
            },
          ]),
        );
        yield* h.service.settle(d.delivery);
        yield* TestClock.adjust("1 second");
        yield* h.service.checkShown;
        assert.equal(h.fact(d.delivery)!.shown, "unknown");
        assert.equal(h.evidence(d.delivery).reason, "no_model_response");
        NodeFS.appendFileSync(
          path,
          jsonl([
            {
              type: "response_item",
              timestamp: at(d.now + 1.01),
              payload: { type: "reasoning", id: "actual-model-output" },
            },
          ]),
        );
        yield* TestClock.adjust("31 seconds");
        yield* h.service.checkShown;
        assert.equal(h.fact(d.delivery)!.shown, "shown");
        const ev = h.evidence(d.delivery);
        assert.deepEqual(ev.consumed, { id: "actual-model-output", call: null, at: d.now + 1.01 });
      }),
    ),
  );

  it.effect("rendered-only Claude context remains unproven without request records", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const session = "claude-unrecorded";
        const path = NodePath.join(h.config.baseDir, `${session}.jsonl`);
        const d = yield* h.moment("claude", session, { transcript_path: path });
        if (d.reply.status !== 200) return assert.fail("expected context reply");
        const text = decodeBody(d.reply.body).hookSpecificOutput.additionalContext;
        NodeFS.writeFileSync(path, jsonl(claudeRows(session, text, d.now, false)));
        yield* h.service.settle(d.delivery);
        yield* TestClock.adjust("1 second");
        yield* h.service.checkShown;
        assert.equal(h.evidence(d.delivery).reason, "final_input_unrecorded");
        assert.equal(h.fact(d.delivery)!.shown, "unknown");
      }),
    ),
  );

  it.effect.each(["grok", "opencode"])(
    "records no_evidence_source without opening a transcript for %s",
    (harness) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* makeHarness();
          // Grok 1.0.122 delivers the post-tool reply directly, but has no receipt parser.
          const d = yield* h.moment(harness);
          assert.equal(d.reply.status, 200);
          yield* h.service.settle(d.delivery);
          yield* h.service.checkShown;
          assert.equal(h.fact(d.delivery)!.shown, "unknown");
          assert.equal(h.evidence(d.delivery).reason, "no_evidence_source");
          assert.isNull(h.evidence(d.delivery).source);
          assert.isNull(h.fact(d.delivery)!.shown_next);
        }),
      ),
  );

  it.effect.each(["cursor"])("does not create a delivery for unsupported %s", (harness) =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const d = yield* h.moment(harness);
        assert.equal(d.reply.status, 204);
        assert.isUndefined(h.fact(d.delivery));
        assert.equal(
          (
            h.db.prepare("SELECT status FROM moments ORDER BY id DESC LIMIT 1").get() as {
              status: string;
            }
          ).status,
          "bad_event",
        );
      }),
    ),
  );
});

describe("ContextMD Antigravity hooks", () => {
  it.effect("serves every seam in agy's protojson and flushes carries at the next model call", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const keys = NodePath.join(h.config.baseDir, "keys");
        NodeFS.writeFileSync(
          NodePath.join(keys, "push.md"),
          "---\nid: push-rule\ncommand: git push\nmust-know-before: true\n---\nAsk before pushing.\n",
        );
        const start = NodePath.join(h.config.baseDir, "session-start.md");
        const index = NodePath.join(h.config.baseDir, "library-index.md");
        // Past the 2,000-byte hook limit, inside the 9,500 bytes SessionStart was measured to carry.
        const startup = `Public startup instructions.\n${"p".repeat(8000)}`;
        NodeFS.writeFileSync(start, `${startup}\n`);
        NodeFS.writeFileSync(index, "# Public Library\n");
        NodeFS.writeFileSync(
          h.configPath,
          JSON.stringify({
            exact_keys: [keys],
            great_library: index,
            session_start: [{ path: start, max_chars: 9000 }],
          }),
        );
        const session = "agy-conversation";
        const hook = (event: string, extra: Record<string, unknown> = {}) =>
          h
            .moment("antigravity", session, {
              hookEventName: event,
              conversationId: session,
              cwd: h.config.baseDir,
              ...extra,
            })
            .pipe(
              Effect.tap((d) =>
                d.reply.status === 200 ? h.service.settle(d.delivery) : Effect.void,
              ),
            );
        const tool = (event: string, CommandLine: string, extra: Record<string, unknown> = {}) =>
          hook(event, {
            toolCall: { id: "call-1", name: "run_command", args: { CommandLine } },
            ...extra,
          });
        const injected = (reply: { status: number; body?: string }) =>
          reply.status === 200
            ? (JSON.parse(reply.body!).injectSteps[0].systemMessage.systemMessage as string)
            : null;
        const kind = () =>
          (
            h.db.prepare("SELECT kind FROM moments ORDER BY id DESC LIMIT 1").get() as {
              kind: string;
            }
          ).kind;

        assert.include(injected((yield* hook("SessionStart")).reply)!, startup);
        assert.include(
          injected((yield* hook("PreInvocation", { invocationNum: 0 })).reply)!,
          `Read ${index} in full.`,
        );
        const denied = (yield* tool("PreToolUse", "git push")).reply;
        assert.equal(denied.status, 200);
        if (denied.status !== 200) return;
        const deny = JSON.parse(denied.body);
        assert.deepStrictEqual(Object.keys(deny), ["decision", "reason"]);
        assert.equal(deny.decision, "deny");
        assert.include(deny.reason, "Ask before pushing.");
        assert.equal((yield* tool("PreToolUse", "echo public-rule")).reply.status, 204);
        const failed = yield* tool("PostToolUse", "echo public-rule", {
          error: "",
          result: "Command exited with code 1.",
        });
        assert.deepStrictEqual([failed.reply.status, kind()], [204, "tool_failure"]);
        // Every earlier hook looked up the thread's project; the flush must not.
        const lookups = h.directoryLookups();
        assert.isAbove(lookups, 0);
        const flushed = (yield* hook("PreInvocation", { invocationNum: 1 })).reply;
        assert.deepStrictEqual([kind(), h.directoryLookups()], ["before_model_call", lookups]);
        assert.equal(
          injected(flushed),
          "ContextMD, the user's own rule store, applies this rule from the user here:\n\nA public rule.",
        );
        assert.equal((yield* hook("PreInvocation", { invocationNum: 2 })).reply.status, 204);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("lifts a pointer deny on a whole read_file, never on a failed shell read", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const target = NodeFS.realpathSync(h.config.baseDir) + "/RULE.md";
        NodeFS.writeFileSync(target, "# Rule\nAsk before pushing.\n");
        NodeFS.writeFileSync(
          NodePath.join(h.config.baseDir, "keys", "push.md"),
          `---\nid: push-rule\ncommand: git push\nmust-know-before: true\ntarget: ${target}\n---\nA push rule.\n`,
        );
        const session = "agy-reads";
        const hook = (
          name: string,
          args: Record<string, unknown>,
          extra = {},
          id = `call-${name}`,
        ) =>
          h
            .moment("antigravity", session, {
              conversationId: session,
              cwd: h.config.baseDir,
              toolCall: { id, name, args },
              ...extra,
            })
            .pipe(
              Effect.tap((d) =>
                d.reply.status === 200 ? h.service.settle(d.delivery) : Effect.void,
              ),
              Effect.map((d) => d.reply),
            );
        const push = (id: string) =>
          hook("run_command", { CommandLine: "git push" }, { hookEventName: "PreToolUse" }, id);
        // Antigravity projects each denied call under its own `toolCall.id`, with the reason whole.
        const project = (id: string, output: string) =>
          h.sql`INSERT INTO orchestration_v2_projection_turn_items
            (turn_item_id, thread_id, ordinal, type, status, updated_at, payload_json)
            VALUES (${`item-${id}`}, ${`thread-${session}`}, 1, 'command_execution', 'completed', 'now',
              ${JSON.stringify({ nativeItemRef: { nativeId: id }, output })})`;
        const reads = () => h.db.prepare("SELECT kind FROM reads ORDER BY rowid").all();
        const denied = yield* push("call-push-1");
        assert.equal(denied.status, 200);
        if (denied.status !== 200) return;
        const reason = JSON.parse(denied.body).reason as string;
        assert.include(reason, `Read ${target}`);
        yield* project("call-push-1", reason);
        yield* hook(
          "run_command",
          { CommandLine: `bat ${target}` },
          {
            hookEventName: "PostToolUse",
            error: "",
            result: "Command exited with code 127.\nzsh: command not found: bat",
          },
        );
        assert.deepStrictEqual(reads(), []);
        assert.equal((yield* push("call-push-2")).status, 200);
        // Another hook's deny replaced ours on this call only.
        yield* project("call-push-2", "Blocked by another hook.");
        // No `error` key at all: protojson omits the empty string.
        yield* hook(
          "read_file",
          { Path: target },
          {
            hookEventName: "PostToolUse",
            result: "Showing lines 1-2 of 2\n# Rule\nAsk before pushing.\n",
          },
        );
        assert.deepStrictEqual(reads(), [{ kind: "read_tool" }]);
        assert.equal((yield* push("call-push-3")).status, 204);
        assert.deepStrictEqual(
          h.db
            .prepare("SELECT outcome, reason FROM candidates WHERE entry = 'push-rule' ORDER BY id")
            .all()
            .map((r) => [r.outcome, r.reason]),
          [
            ["injected", "pointer"],
            ["hidden", "pointer"],
            ["lifted", "read"],
            ["passed", "read"],
          ],
        );
        assert.deepStrictEqual(
          h.db
            .prepare("SELECT tool_use_id, checked FROM claims WHERE kind = 'deny' ORDER BY rowid")
            .all()
            .map((r) => [r.tool_use_id, r.checked]),
          [
            ["call-push-1", "shown"],
            ["call-push-2", "hidden"],
          ],
        );
      }).pipe(Effect.scoped),
    ),
  );

  it.effect(
    "classifies a head-truncated shell failure by its projected exit, in the run that started it",
    () =>
      withNode(
        Effect.gen(function* () {
          const h = yield* makeHarness();
          const session = "agy-truncated";
          const thread = `thread-${session}`;
          const doc = NodePath.join(NodeFS.realpathSync(h.config.baseDir), "doc.md");
          NodeFS.writeFileSync(doc, "# Doc\n");
          const attempt = (run: string) =>
            h.sql`INSERT INTO orchestration_v2_projection_run_attempts (attempt_id, thread_id, run_id,
              attempt_ordinal, root_node_id, provider, provider_instance_id, provider_thread_id, status, payload_json)
              VALUES (${`attempt-${run}`}, ${thread}, ${run}, 1, 'node', 'antigravity', 'antigravity',
                'provider-thread', 'running', ${JSON.stringify({ nativeThreadId: session })})`;
          const project = (run: string, call: string, exitCode: number) =>
            h.sql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id,
              provider_thread_id, ordinal, type, status, updated_at, payload_json)
              VALUES (${`item-${call}`}, ${thread}, ${run}, 'provider-thread', 1, 'command_execution',
                'completed', 'now', ${JSON.stringify({ nativeItemRef: { nativeId: call }, exitCode })})`;
          const hook = (event: string, call: string, extra: Record<string, unknown> = {}) =>
            h.moment(
              "antigravity",
              session,
              {
                hookEventName: event,
                conversationId: session,
                cwd: h.config.baseDir,
                toolCall: { id: call, name: "run_command", args: { CommandLine: `cat ${doc}` } },
                ...extra,
              },
              false,
            );
          // Over about 8 KB agy keeps the tail: "Command exited with code N." is gone.
          const truncated = {
            error: "",
            result: `[Earlier output truncated]\n${"x\n".repeat(50)}`,
          };
          const last = (call: string) =>
            h.db
              .prepare(
                "SELECT kind, run_id FROM moments WHERE tool_use_id = ? ORDER BY id DESC LIMIT 1",
              )
              .get(call);
          const reads = () =>
            h.db
              .prepare("SELECT kind FROM reads ORDER BY rowid")
              .all()
              .map((r) => r.kind);

          yield* attempt("run-a");
          yield* hook("PreToolUse", "call_fail");
          yield* project("run-a", "call_fail", 1);
          yield* hook("PostToolUse", "call_fail", truncated);
          assert.deepEqual(last("call_fail"), { kind: "tool_failure", run_id: "run-a" });
          assert.deepStrictEqual(reads(), []);
          yield* hook("PreToolUse", "call_ok");
          yield* project("run-a", "call_ok", 0);
          yield* hook("PostToolUse", "call_ok", truncated);
          assert.deepEqual(last("call_ok"), { kind: "tool_result", run_id: "run-a" });
          assert.deepStrictEqual(reads(), ["shell_partial"]);
          // A printed exit already made it a failure; the projected one says no file was read.
          yield* hook("PreToolUse", "call_printed");
          yield* project("run-a", "call_printed", 1);
          yield* hook("PostToolUse", "call_printed", {
            error: "",
            result: `[Earlier output truncated]\n${"x\n".repeat(50)}exit=1\n`,
          });
          assert.deepEqual(last("call_printed"), { kind: "tool_failure", run_id: "run-a" });
          assert.deepStrictEqual(reads(), ["shell_partial"]);

          // A background command starts in run A and reports while run B runs.
          yield* hook("PreToolUse", "call_bg_1");
          yield* h.sql`UPDATE orchestration_v2_projection_run_attempts SET status = 'completed'
            WHERE run_id = 'run-a'`;
          yield* attempt("run-b");
          yield* project("run-a", "call_bg_1", 1);
          yield* hook("PostToolUse", "call_bg_1", truncated);
          assert.deepEqual(last("call_bg_1"), { kind: "tool_failure", run_id: "run-a" });
          assert.deepStrictEqual(reads(), ["shell_partial"]);
        }).pipe(Effect.scoped),
      ),
  );

  it.effect("holds a delayed Codex read for the projected exit of the run that started it", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const session = "codex-delayed";
        const doc = NodePath.join(NodeFS.realpathSync(h.config.baseDir), "doc.md");
        NodeFS.writeFileSync(doc, "# Doc\n");
        const attempt = (run: string, ordinal: number) =>
          Effect.gen(function* () {
            yield* h.sql`INSERT INTO orchestration_v2_projection_run_attempts (attempt_id, thread_id,
              run_id, attempt_ordinal, root_node_id, provider, provider_instance_id, provider_thread_id,
              provider_turn_id, status, payload_json)
              VALUES (${`attempt-${run}`}, 'thread', ${run}, 1, ${`root-${run}`}, 'codex', 'codex',
                'shared', ${`turn-${run}`}, 'running', ${JSON.stringify({ nativeThreadId: session })})`;
            yield* h.sql`INSERT INTO orchestration_v2_projection_provider_turns (provider_turn_id,
              thread_id, provider_thread_id, node_id, run_attempt_id, ordinal, status, payload_json)
              VALUES (${`turn-${run}`}, 'thread', 'shared', ${`root-${run}`}, ${`attempt-${run}`},
                ${ordinal}, 'running', '{}')`;
          });
        const hook = (event: string, extra: Record<string, unknown> = {}) =>
          h.moment(
            "codex",
            session,
            {
              hook_event_name: event,
              tool_use_id: "call_bg_1",
              tool_input: { command: `cat ${doc}` },
              ...extra,
            },
            false,
          );
        const pending = () =>
          h.db
            .prepare(
              "SELECT pending_tool_use_id, pending_run_id, pending_attempt_id, pending_provider_turn_id FROM reads",
            )
            .all();
        yield* attempt("run-a", 1);
        yield* hook("PreToolUse");
        yield* h.sql`UPDATE orchestration_v2_projection_run_attempts SET status = 'completed'
          WHERE run_id = 'run-a'`;
        yield* attempt("run-b", 2);
        yield* h.sql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id,
          run_id, provider_thread_id, provider_turn_id, ordinal, type, status, updated_at, payload_json)
          VALUES ('item-bg', 'thread', 'run-a', 'shared', 'turn-run-a', 1, 'command_execution',
            'completed', 'now', ${JSON.stringify({ nativeItemRef: { nativeId: "call_bg_1" }, exitCode: 0 })})`;
        yield* hook("PostToolUse", { tool_response: "# Doc" });
        assert.deepEqual(pending(), [
          {
            pending_tool_use_id: "call_bg_1",
            pending_run_id: "run-a",
            pending_attempt_id: "attempt-run-a",
            pending_provider_turn_id: "turn-run-a",
          },
        ]);
        // Run B's next hook proves the read from run A's projected exit code.
        yield* hook("Stop");
        assert.lengthOf(pending(), 1);
        assert.isNull(pending()[0]!.pending_tool_use_id);
      }).pipe(Effect.scoped),
    ),
  );

  /** One agy session whose run A ended while run B runs, as a 189 s background command sees it. */
  const twoRuns = Effect.fnUntraced(function* (session: string) {
    const h = yield* makeHarness();
    const thread = `thread-${session}`;
    const attempt = (run: string) =>
      h.sql`INSERT INTO orchestration_v2_projection_run_attempts (attempt_id, thread_id, run_id,
        attempt_ordinal, root_node_id, provider, provider_instance_id, provider_thread_id, status, payload_json)
        VALUES (${`attempt-${run}`}, ${thread}, ${run}, 1, 'node', 'antigravity', 'antigravity',
          'provider-thread', 'running', ${JSON.stringify({ nativeThreadId: session })})`;
    const finish = (run: string) =>
      h.sql`UPDATE orchestration_v2_projection_run_attempts SET status = 'completed' WHERE run_id = ${run}`;
    const project = (run: string, call: string, exitCode: number) =>
      h.sql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id,
        provider_thread_id, ordinal, type, status, updated_at, payload_json)
        VALUES (${`item-${run}-${call}`}, ${thread}, ${run}, 'provider-thread', 1, 'command_execution',
          'completed', 'now', ${JSON.stringify({ nativeItemRef: { nativeId: call }, exitCode })})`;
    const hook = (event: string, extra: Record<string, unknown> = {}) =>
      h.moment(
        "antigravity",
        session,
        { hookEventName: event, conversationId: session, cwd: h.config.baseDir, ...extra },
        false,
      );
    const tool = (event: string, call: string, extra: Record<string, unknown> = {}) =>
      hook(event, {
        toolCall: { id: call, name: "run_command", args: { CommandLine: "echo public-rule" } },
        ...extra,
      });
    const last = (call: string) =>
      h.db
        .prepare("SELECT kind, run_id FROM moments WHERE tool_use_id = ? ORDER BY id DESC LIMIT 1")
        .get(call);
    return { ...h, attempt, finish, project, hook, tool, last };
  });

  it.effect("a late result of a finished run leaves the running run's carries to it", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* twoRuns("agy-carries");
        const failed = { error: "", result: "Command exited with code 1.\npublic-rule" };
        const carries = () =>
          h.db
            .prepare("SELECT run_id, state FROM carries WHERE entry = 'public-rule' ORDER BY id")
            .all()
            .map((r) => [r.run_id, r.state]);
        yield* h.attempt("run-a");
        yield* h.tool("PreToolUse", "call_bg_1");
        yield* h.finish("run-a");
        yield* h.attempt("run-b");
        yield* h.tool("PreToolUse", "call_b");
        yield* h.tool("PostToolUse", "call_b", failed);
        assert.deepStrictEqual(carries().at(-1), ["run-b", "waiting"]);
        // Run A's background command reports now, matching the same rule.
        yield* h.tool("PostToolUse", "call_bg_1", failed);
        assert.deepEqual(h.last("call_bg_1"), { kind: "tool_failure", run_id: "run-a" });
        assert.deepStrictEqual(carries().at(-1), ["run-b", "waiting"]);
        assert.deepStrictEqual(
          h.db
            .prepare(
              `SELECT k.outcome, k.reason FROM candidates k JOIN moments m ON m.id = k.moment_id
               WHERE m.tool_use_id = 'call_bg_1' AND m.kind = 'tool_failure'`,
            )
            .all()
            .map((r) => [r.outcome, r.reason]),
          [["no_seam", "finished_run"]],
        );
        const flushed = (yield* h.hook("PreInvocation", { invocationNum: 1 })).reply;
        assert.equal(flushed.status, 200);
        if (flushed.status === 200) assert.include(flushed.body, "A public rule.");
        assert.deepStrictEqual(carries().at(-1), ["run-b", "reserved"]);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("finds a late call's run from its projected item when its PreToolUse named none", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* twoRuns("agy-runless");
        const failed = { error: "", result: "Command exited with code 1." };
        yield* h.attempt("run-a");
        // The PreToolUse was cut before it joined, so its moment has no run.
        h.db
          .prepare(
            "INSERT INTO moments (received_at, harness, kind, session, tool_use_id, status) VALUES (0, 'antigravity', 'pre_tool', 'agy-runless', 'call_bg_2', 'over_budget')",
          )
          .run();
        yield* h.project("run-a", "call_bg_2", 1);
        yield* h.project("run-a", "call_both", 1);
        yield* h.finish("run-a");
        yield* h.attempt("run-b");
        yield* h.project("run-b", "call_both", 1);
        yield* h.tool("PostToolUse", "call_bg_2", failed);
        assert.deepEqual(h.last("call_bg_2"), { kind: "tool_failure", run_id: "run-a" });
        // Two runs project the same id: no guess, the running attempt as before.
        yield* h.tool("PostToolUse", "call_both", failed);
        assert.deepEqual(h.last("call_both"), { kind: "tool_failure", run_id: "run-b" });
        yield* h.tool("PostToolUse", "call_new", failed);
        assert.deepEqual(h.last("call_new"), { kind: "tool_failure", run_id: "run-b" });
      }).pipe(Effect.scoped),
    ),
  );
});

describe("ContextMD late tool results with Stage 1", () => {
  it.effect("holds a cut agy result until its exit is projected, then serves it once", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* stageCue("serve");
        using _deck = vi.spyOn(Stage1.prototype, "procedures").mockImplementation((lib) => lib.cue);
        using _score = fixtureScore();
        const project = (call: string) =>
          h.sql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id,
            node_id, provider_thread_id, provider_turn_id, ordinal, type, status, updated_at, payload_json)
            VALUES (${call}, 'thread', 'run', 'root-current', 'shared', 'turn-current', 2,
              'command_execution', 'running', 'now',
              ${JSON.stringify({ nativeItemRef: { nativeId: call }, exitCode: null, startedAt: at(0.05) })})`;
        const exited = (call: string, status: string, exitCode: number) =>
          h.sql`UPDATE orchestration_v2_projection_turn_items SET status = ${status},
            payload_json = json_set(payload_json, '$.exitCode', ${exitCode}) WHERE turn_item_id = ${call}`;
        const post = (call: string) =>
          h.moment(
            "antigravity",
            "current",
            {
              hookEventName: "PostToolUse",
              conversationId: "current",
              cwd: h.config.baseDir,
              toolCall: { id: call, name: "run_command", args: { CommandLine: `cat ${h.doc}` } },
              error: "",
              result: `[Earlier output truncated]\n${"x\n".repeat(50)}`,
            },
            false,
          );
        const modelCall = () =>
          h.moment(
            "antigravity",
            "current",
            { hookEventName: "PreInvocation", conversationId: "current", invocationNum: 1 },
            false,
          );
        const moments = () =>
          h.db
            .prepare(
              "SELECT kind, tool_use_id FROM moments WHERE harness = 'antigravity' ORDER BY id",
            )
            .all()
            .map((r) => [r.kind, r.tool_use_id]);
        const reads = () =>
          h.db
            .prepare("SELECT kind FROM reads ORDER BY rowid")
            .all()
            .map((r) => r.kind);
        const failures = () => h.observation().filter((r) => r.kind === "tool_failure");

        // Live order: the PostToolUse sees its command still running, its exit lands after.
        yield* project("call_late_fail");
        assert.equal((yield* post("call_late_fail")).reply.status, 204);
        assert.deepStrictEqual(moments(), []);
        yield* exited("call_late_fail", "failed", 1);
        yield* modelCall();
        assert.deepStrictEqual(moments(), [
          ["tool_failure", "call_late_fail"],
          ["before_model_call", null],
        ]);
        assert.deepStrictEqual(reads(), []);
        const failure = h.db
          .prepare("SELECT id FROM moments WHERE tool_use_id = 'call_late_fail'")
          .get()!;
        assert.deepStrictEqual(
          failures().map((r) => [r.moment_id, r.cutoff_source]),
          [[failure.id, "tool_item"]],
        );

        yield* project("call_late_ok");
        yield* post("call_late_ok");
        yield* exited("call_late_ok", "completed", 0);
        yield* modelCall();
        assert.deepStrictEqual(moments().slice(2), [
          ["tool_result", "call_late_ok"],
          ["before_model_call", null],
        ]);
        assert.deepStrictEqual(reads(), ["shell_partial"]);
        assert.lengthOf(failures(), 1);

        // An exit never projected stops waiting and is served as the hook reported it.
        yield* post("call_never");
        yield* modelCall();
        assert.notDeepInclude(moments(), ["tool_result", "call_never"]);
        yield* TestClock.adjust("61 seconds");
        yield* modelCall();
        assert.deepStrictEqual(moments().slice(-2), [
          ["tool_result", "call_never"],
          ["before_model_call", null],
        ]);
      }).pipe(Effect.scoped),
    ),
  );

  it.effect("records a late tool failure's Stage 1 moment in the finished run it began in", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* stageCue("serve");
        using _deck = vi.spyOn(Stage1.prototype, "procedures").mockImplementation((lib) => lib.cue);
        using _score = fixtureScore();
        const hook = (event: string) =>
          h.moment(
            "claude",
            "current",
            {
              hook_event_name: event,
              tool_use_id: "call_bg_fail",
              tool_input: { command: "sleep 189; false" },
              ...(event === "PostToolUseFailure" ? { error: "Exit code 1" } : {}),
            },
            false,
          );
        yield* hook("PreToolUse");
        yield* h.sql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id,
          node_id, provider_thread_id, provider_turn_id, ordinal, type, status, updated_at, payload_json)
          VALUES ('bg', 'thread', 'run', 'root-current', 'shared', 'turn-current', 2, 'command_execution',
            'failed', 'now',
            ${JSON.stringify({ nativeItemRef: { nativeId: "call_bg_fail" }, exitCode: 1, startedAt: at(0.05) })})`;
        // Run A ends; run B starts in the same session before the command reports.
        yield* h.sql`UPDATE orchestration_v2_projection_run_attempts SET status = 'completed'
          WHERE attempt_id = 'attempt-current'`;
        yield* h.sql`UPDATE orchestration_v2_projection_runs SET status = 'completed' WHERE run_id = 'run'`;
        yield* h.sql`INSERT INTO orchestration_v2_projection_runs
          (run_id, thread_id, ordinal, provider, status, requested_at, payload_json) VALUES
          ('run-b', 'thread', 2, 'fixture', 'running', 'now',
            '{"id":"run-b","activeAttemptId":"attempt-b","userMessageId":"prompt-b","ordinal":2}')`;
        yield* h.sql`INSERT INTO orchestration_v2_projection_run_attempts
          (attempt_id, thread_id, run_id, attempt_ordinal, root_node_id, provider, provider_instance_id,
            provider_thread_id, provider_turn_id, status, payload_json)
          VALUES ('attempt-b', 'thread', 'run-b', 1, 'root-b', 'fixture', 'fixture', 'shared', 'turn-b',
            'running', ${JSON.stringify({ nativeThreadId: "current" })})`;
        yield* h.sql`INSERT INTO orchestration_v2_projection_provider_turns
          (provider_turn_id, thread_id, provider_thread_id, node_id, run_attempt_id, ordinal, status, payload_json)
          VALUES ('turn-b', 'thread', 'shared', 'root-b', 'attempt-b', 3, 'running', '{}')`;
        yield* hook("PostToolUseFailure");
        const moment = h.db
          .prepare(
            "SELECT id, run_id FROM moments WHERE tool_use_id = 'call_bg_fail' AND kind = 'tool_failure'",
          )
          .get()!;
        assert.equal(moment.run_id, "run");
        assert.deepStrictEqual(
          h
            .observation()
            .filter((r) => r.kind === "tool_failure")
            .map((r) => [r.moment_id, r.cutoff_source, r.cutoff_ref]),
          [[moment.id, "tool_item", "bg"]],
        );
      }).pipe(Effect.scoped),
    ),
  );

  it.effect.each(["running", "finished"] as const)(
    "runs a held agy failure's deferred Stage 1 work in log mode, in the %s run it began in",
    (run) =>
      withNode(
        Effect.gen(function* () {
          const h = yield* stageCue("log");
          using _deck = vi
            .spyOn(Stage1.prototype, "procedures")
            .mockImplementation((lib) => lib.cue);
          using build = vi.spyOn(KnowledgeQuery.prototype, "build");
          using _score = fixtureScore();
          // Log mode defers scoring to the reply's `afterReply`; collect what it starts.
          const jobs: Array<Promise<CueReply>> = [];
          const reserve = CueClient.prototype.reserve;
          using _reserve = vi.spyOn(CueClient.prototype, "reserve").mockImplementation(function (
            this: CueClient,
            key,
            work,
            ...args
          ) {
            return reserve.call(
              this,
              key,
              (signal) => {
                const job = work(signal);
                jobs.push(job);
                return job;
              },
              ...args,
            );
          });
          const call = "call_held_fail";
          const hook = (event: string, extra: Record<string, unknown> = {}) =>
            h.moment(
              "antigravity",
              "current",
              {
                hookEventName: event,
                conversationId: "current",
                cwd: h.config.baseDir,
                toolCall: { id: call, name: "run_command", args: { CommandLine: `cat ${h.doc}` } },
                ...extra,
              },
              false,
            );
          yield* hook("PreToolUse");
          yield* h.sql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id,
            node_id, provider_thread_id, provider_turn_id, ordinal, type, status, updated_at, payload_json)
            VALUES ('held', 'thread', 'run', 'root-current', 'shared', 'turn-current', 2,
              'command_execution', 'running', 'now',
              ${JSON.stringify({ nativeItemRef: { nativeId: call }, exitCode: null, startedAt: at(0.05) })})`;
          if (run === "finished") {
            // Run A ends; run B starts in the same session before the command reports.
            yield* h.sql`UPDATE orchestration_v2_projection_run_attempts SET status = 'completed'
              WHERE attempt_id = 'attempt-current'`;
            yield* h.sql`UPDATE orchestration_v2_projection_runs SET status = 'completed' WHERE run_id = 'run'`;
            yield* h.sql`INSERT INTO orchestration_v2_projection_runs
              (run_id, thread_id, ordinal, provider, status, requested_at, payload_json) VALUES
              ('run-b', 'thread', 2, 'fixture', 'running', 'now',
                '{"id":"run-b","activeAttemptId":"attempt-b","userMessageId":"prompt-b","ordinal":2}')`;
            yield* h.sql`INSERT INTO orchestration_v2_projection_run_attempts
              (attempt_id, thread_id, run_id, attempt_ordinal, root_node_id, provider, provider_instance_id,
                provider_thread_id, provider_turn_id, status, payload_json)
              VALUES ('attempt-b', 'thread', 'run-b', 1, 'root-b', 'fixture', 'fixture', 'shared', 'turn-b',
                'running', ${JSON.stringify({ nativeThreadId: "current" })})`;
            yield* h.sql`INSERT INTO orchestration_v2_projection_provider_turns
              (provider_turn_id, thread_id, provider_thread_id, node_id, run_attempt_id, ordinal, status, payload_json)
              VALUES ('turn-b', 'thread', 'shared', 'root-b', 'attempt-b', 3, 'running', '{}')`;
          }
          // Live order: the PostToolUse sees its command still running, its exit lands after.
          const held = yield* hook("PostToolUse", {
            error: "",
            result: `[Earlier output truncated]\n${"x\n".repeat(50)}`,
          });
          assert.equal(held.reply.status, 204);
          yield* h.sql`UPDATE orchestration_v2_projection_turn_items SET status = 'failed',
            payload_json = json_set(payload_json, '$.exitCode', 1) WHERE turn_item_id = 'held'`;
          const builds = build.mock.calls.length;
          yield* hook("PreInvocation", { toolCall: undefined, invocationNum: 1 });
          yield* Effect.forEach(jobs, (job) => Effect.promise(() => job), { discard: true });
          const moment = h.db
            .prepare(
              "SELECT id, run_id FROM moments WHERE tool_use_id = ? AND kind = 'tool_failure'",
            )
            .get(call)!;
          assert.equal(moment.run_id, "run");
          assert.equal(build.mock.calls.length - builds, 1);
          assert.deepStrictEqual(
            h
              .observation()
              .filter((r) => r.kind === "tool_failure")
              .map((r) => [
                r.moment_id,
                r.query_status,
                r.cancel_reason,
                r.cutoff_source,
                r.cutoff_ref,
              ]),
            [[moment.id, "ok", null, "tool_item", "held"]],
          );
        }).pipe(Effect.scoped),
      ),
  );
});

describe("ContextMD bounded sweep and recovery", () => {
  it.effect(
    "rule failure after a complete 40 MiB read remains charged, with no reusable stamp",
    () =>
      withNode(
        Effect.gen(function* () {
          const reads: string[] = [];
          const large = 40 * 1024 * 1024;
          const h = yield* makeHarness((fs) => ({
            ...fs,
            stat: (path) =>
              fs
                .stat(path)
                .pipe(
                  Effect.map((stat) =>
                    path.endsWith(".jsonl") ? { ...stat, size: ByteSize.bytes(large) } : stat,
                  ),
                ),
            stream: (path) => {
              reads.push(NodePath.basename(path));
              const row = JSON.stringify({
                type: "other",
                sessionId: NodePath.basename(path, ".jsonl"),
              });
              const bytes = new TextEncoder().encode(
                row + " ".repeat(large - row.length - 1) + "\n",
              );
              return Stream.fromIterable(
                Array.from({ length: 40 }, (_, i) =>
                  bytes.subarray(i * 1024 * 1024, (i + 1) * 1024 * 1024),
                ),
              );
            },
          }));
          for (const session of ["rule-one", "rule-two"]) {
            const path = NodePath.join(h.config.baseDir, `${session}.jsonl`);
            NodeFS.writeFileSync(path, "public placeholder");
            h.seed(session, session, path);
          }
          const spy = vi.spyOn(Shown, "claudeEvidence").mockImplementationOnce(() => {
            throw new Error("public rule failure");
          });
          yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()));
          yield* h.service.checkShown;
          assert.deepEqual(reads, ["rule-one.jsonl"]);
          assert.equal(h.evidence("rule-one").reason, "unrecognized_format");
          assert.notProperty(h.evidence("rule-one"), "seen");
          assert.equal(h.fact("rule-two")!.shown_next, 0);
          yield* h.service.checkShown;
          assert.deepEqual(reads, ["rule-one.jsonl", "rule-two.jsonl"]);
        }),
      ),
  );

  it.effect(
    "charges complete size before failed reads and rotates unread groups to the next tick",
    () =>
      withNode(
        Effect.gen(function* () {
          const reads: string[] = [];
          const large = 40 * 1024 * 1024;
          const h = yield* makeHarness((fs) => ({
            ...fs,
            stat: (path) =>
              fs
                .stat(path)
                .pipe(
                  Effect.map((stat) =>
                    path.endsWith(".jsonl") ? { ...stat, size: ByteSize.bytes(large) } : stat,
                  ),
                ),
            stream: (path) => {
              reads.push(NodePath.basename(path));
              return Stream.concat(
                Stream.fromIterable(
                  Array.from({ length: 40 }, () => new Uint8Array(1024 * 1024).fill(32)),
                ),
                Stream.die("public read failure"),
              );
            },
          }));
          for (const session of ["large-one", "large-two"]) {
            const path = NodePath.join(h.config.baseDir, `${session}.jsonl`);
            NodeFS.writeFileSync(path, "public placeholder");
            h.seed(session, session, path);
          }
          yield* h.service.checkShown;
          assert.deepEqual(reads, ["large-one.jsonl"]);
          assert.equal(h.evidence("large-one").reason, "transcript_unreadable");
          assert.notProperty(h.evidence("large-one"), "seen");
          assert.equal(h.fact("large-two")!.shown_next, 0);
          yield* h.service.checkShown;
          assert.deepEqual(reads, ["large-one.jsonl", "large-two.jsonl"]);
        }),
      ),
  );

  it.effect("a full 64 MiB reservation permits no further read even when it fails", () =>
    withNode(
      Effect.gen(function* () {
        const reads: string[] = [];
        const h = yield* makeHarness((fs) => ({
          ...fs,
          stat: (path) =>
            fs.stat(path).pipe(
              Effect.map((stat) =>
                path.endsWith(".jsonl")
                  ? {
                      ...stat,
                      size: ByteSize.bytes(path.endsWith("full.jsonl") ? 64 * 1024 * 1024 : 1),
                    }
                  : stat,
              ),
            ),
          stream: (path) => {
            reads.push(NodePath.basename(path));
            return Stream.die("public read failure");
          },
        }));
        for (const session of ["full", "next"]) {
          const path = NodePath.join(h.config.baseDir, `${session}.jsonl`);
          NodeFS.writeFileSync(path, "x");
          h.seed(session, session, path);
        }
        yield* h.service.checkShown;
        assert.deepEqual(reads, ["full.jsonl"]);
        assert.equal(h.fact("next")!.shown_next, 0);
      }),
    ),
  );

  it.effect("short reads and missing files defer without seen and do not block another group", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness((fs) => ({
          ...fs,
          stat: (path) =>
            fs
              .stat(path)
              .pipe(
                Effect.map((stat) =>
                  path.endsWith("short.jsonl") ? { ...stat, size: ByteSize.bytes(100) } : stat,
                ),
              ),
        }));
        for (const session of ["short", "missing", "ordinary"]) {
          const path = NodePath.join(h.config.baseDir, `${session}.jsonl`);
          if (session !== "missing")
            NodeFS.writeFileSync(path, jsonl([{ type: "other", sessionId: session }]));
          h.seed(session, session, path);
        }
        yield* h.service.checkShown;
        for (const session of ["short", "missing"]) {
          assert.equal(h.evidence(session).reason, "transcript_unreadable");
          assert.notProperty(h.evidence(session), "seen");
          assert.equal(h.fact(session)!.shown_next, 30);
        }
        assert.equal(h.evidence("ordinary").reason, "not_found");
      }),
    ),
  );

  it.effect("a new row and a changed rule revision are checked even on an unchanged file", () =>
    withNode(
      Effect.gen(function* () {
        const reads: string[] = [];
        const h = yield* makeHarness((fs) => ({
          ...fs,
          stream: (path, options) => {
            reads.push(path);
            return fs.stream(path, options);
          },
        }));
        const path = NodePath.join(h.config.baseDir, "same.jsonl");
        NodeFS.writeFileSync(path, jsonl([{ type: "other", sessionId: "same" }]));
        h.seed("first", "same", path);
        yield* h.service.checkShown;
        assert.equal(reads.length, 1);
        yield* TestClock.adjust("31 seconds");
        yield* h.service.checkShown;
        assert.equal(reads.length, 1);
        h.seed("new", "same", path);
        yield* h.service.checkShown;
        assert.equal(reads.length, 2);
        const previous = h.evidence("new");
        h.db
          .prepare("UPDATE deliveries SET shown_next = 0, shown_json = ? WHERE delivery = 'new'")
          .run(
            JSON.stringify({
              ...previous,
              seen: String(previous.seen).replace(Shown.RULE.claude_request_replay, "claude-0"),
            }),
          );
        yield* h.service.checkShown;
        assert.equal(reads.length, 3);
      }),
    ),
  );

  it.effect(
    "rule exceptions omit seen, retry unchanged files, and cannot requeue a shown row",
    () =>
      withNode(
        Effect.gen(function* () {
          const h = yield* makeHarness();
          const session = "repaired";
          const path = NodePath.join(h.config.baseDir, `${session}.jsonl`);
          NodeFS.writeFileSync(path, jsonl(claudeRows(session, "A public rule.", 0)));
          h.seed("one", session, path);
          h.seed("two", session, path);
          // Removing the competing reply makes one row provable, while a later rule throws.
          h.db.prepare("UPDATE deliveries SET body = '{}' WHERE delivery = 'two'").run();
          yield* TestClock.adjust("1 second");
          const original = Shown.claudeEvidence;
          const spy = vi.spyOn(Shown, "claudeEvidence").mockImplementationOnce(() => {
            throw new Error("public rule failure");
          });
          yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()));
          yield* h.service.checkShown;
          assert.notProperty(h.evidence("one"), "seen");
          assert.equal(h.fact("one")!.shown_next, 31);
          spy.mockImplementation(original);
          yield* TestClock.adjust("31 seconds");
          yield* h.service.checkShown;
          assert.equal(h.fact("one")!.shown, "shown");
          // Group error recovery is unknown-only even if persistence fails after a positive write.
          h.seed("three", session, path);
          const record = vi.spyOn(Shown, "served").mockImplementationOnce(() => {
            throw new Error("public group failure");
          });
          yield* h.service.checkShown;
          record.mockRestore();
          assert.equal(h.fact("one")!.shown, "shown");
          assert.isNull(h.fact("one")!.shown_next);
        }),
      ),
  );

  it.effect(
    "a group failure after a positive write leaves that row terminal and clears other observations",
    () =>
      withNode(
        Effect.gen(function* () {
          const h = yield* makeHarness();
          const session = "partial-write";
          const path = NodePath.join(h.config.baseDir, `${session}.jsonl`);
          NodeFS.writeFileSync(path, jsonl(claudeRows(session, "A public rule.", 0)));
          h.seed("proven", session, path);
          h.seed("unwritten", session, path);
          h.db.prepare("UPDATE deliveries SET body = ? WHERE delivery = 'unwritten'").run(
            JSON.stringify({
              hookSpecificOutput: {
                hookEventName: "PostToolUse",
                additionalContext: "A different public rule.",
              },
            }),
          );
          const original = ServingState.prototype.recordShown;
          const spy = vi.spyOn(ServingState.prototype, "recordShown").mockImplementation(function (
            this: ServingState,
            delivery,
            fact,
            json,
            next,
          ) {
            const result = original.call(this, delivery, fact, json, next);
            if (delivery === "proven" && fact === "shown")
              throw new Error("public post-write failure");
            return result;
          });
          yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()));
          yield* TestClock.adjust("1 second");
          yield* h.service.checkShown;
          assert.equal(h.fact("proven")!.shown, "shown");
          assert.isNull(h.fact("proven")!.shown_next);
          assert.equal(h.evidence("unwritten").reason, "unrecognized_format");
          assert.notProperty(h.evidence("unwritten"), "seen");
          assert.equal(h.fact("unwritten")!.shown_next, 31);
          spy.mockRestore();
          yield* TestClock.adjust("31 seconds");
          yield* h.service.checkShown;
          assert.equal(h.fact("proven")!.shown, "shown");
          assert.isNull(h.fact("proven")!.shown_next);
        }),
      ),
  );

  it.effect("50 waiting rows do not starve the next provable row", () =>
    withNode(
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const waiting = NodePath.join(h.config.baseDir, "waiting.jsonl");
        NodeFS.writeFileSync(waiting, jsonl([{ type: "other", sessionId: "waiting" }]));
        for (let i = 0; i < 50; i++) h.seed(`wait-${i}`, "waiting", waiting);
        const ready = NodePath.join(h.config.baseDir, "ready.jsonl");
        NodeFS.writeFileSync(ready, jsonl(claudeRows("ready", "A public rule.", 0)));
        h.seed("ready", "ready", ready);
        yield* TestClock.adjust("1 second");
        yield* h.service.checkShown;
        assert.equal(h.evidence("ready").reason, "not_checked");
        yield* h.service.checkShown;
        assert.equal(h.fact("ready")!.shown, "shown");
      }),
    ),
  );
});
