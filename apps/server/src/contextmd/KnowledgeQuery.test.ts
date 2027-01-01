// oxlint-disable effecttsgo/node-builtin-import -- Synchronous projection and index snapshots use node:sqlite.
import * as NodeCrypto from "node:crypto";
import * as NodePath from "node:path";
import * as NodeFS from "node:fs";
import * as NodeSqlite from "node:sqlite";
import { describe, expect, it } from "@effect/vitest";
import { MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import {
  KnowledgeQuery,
  initClearFloors,
  prepareKnowledgeQueryIndexes,
  recordClear,
} from "./KnowledgeQuery.ts";
import { HookCapture } from "./HookCapture.ts";
import { goalPlusLatest, messageText } from "./KnowledgeQueryText.ts";
import { ServingState } from "./ServingState.ts";

const hook = { session: "s", harness: "codex", epoch: 2, arrival_ms: 10000 };
const tool = { ...hook, kind: "pre_tool", toolUseId: "call" } as const;
const user = { ...hook, kind: "user_message" } as const;
const dispatch = {
  session: "s",
  kind: "start",
  run: "r",
  attempt: "a",
  root: "node:run:r",
  turn: null,
  messageId: "prompt",
} as const;

const items = "orchestration_v2_projection_turn_items";
const attempts = "orchestration_v2_projection_run_attempts";
const turns = "orchestration_v2_projection_provider_turns";
const runs = "orchestration_v2_projection_runs";

function setup(path = ":memory:") {
  const db = new NodeSqlite.DatabaseSync(path);
  db.exec(`CREATE TABLE ${items}(thread_id,turn_item_id TEXT PRIMARY KEY,run_id,node_id,provider_thread_id,provider_turn_id,type,status,ordinal INTEGER,payload_json);
   CREATE TABLE ${attempts}(thread_id,attempt_id TEXT PRIMARY KEY,run_id,root_node_id,provider_thread_id,provider_turn_id,status,payload_json);
   CREATE TABLE ${turns}(thread_id,provider_turn_id TEXT PRIMARY KEY,run_attempt_id,provider_thread_id,node_id,payload_json);
   CREATE TABLE ${runs}(thread_id,payload_json,
     run_id TEXT GENERATED ALWAYS AS (json_extract(payload_json,'$.id')) UNIQUE,
     ordinal INTEGER GENERATED ALWAYS AS (json_extract(payload_json,'$.ordinal')));
   CREATE UNIQUE INDEX run_ordinal ON ${runs}(thread_id,ordinal);
   CREATE INDEX item_key ON ${items}(thread_id,ordinal,turn_item_id);
   CREATE INDEX item_type ON ${items}(thread_id,type,status);
   CREATE INDEX item_run ON ${items}(run_id,ordinal);
   CREATE INDEX turn_attempt ON ${turns}(run_attempt_id);
   CREATE INDEX item_message ON ${items}(thread_id,json_extract(payload_json,'$.messageId'),ordinal)
     WHERE type IN ('user_message','assistant_message') AND json_valid(payload_json);
   CREATE TABLE orchestration_events(sequence INTEGER PRIMARY KEY AUTOINCREMENT,aggregate_kind,stream_id,event_type,payload_json,
    application_event_version INTEGER GENERATED ALWAYS AS (2) VIRTUAL);
   CREATE INDEX idx_orchestration_events_agent_stream_sequence ON orchestration_events(stream_id,sequence)
    WHERE application_event_version=2 AND aggregate_kind='thread';
   INSERT INTO ${attempts} VALUES('thread','a','r','node:run:r','p',null,'running','{"nativeThreadId":"s"}');
   INSERT INTO ${turns} VALUES ('thread','t','a','p','node:run:r','{}');
   INSERT INTO ${runs} VALUES ('thread','{"id":"r","status":"running","ordinal":3,"activeAttemptId":"a","userMessageId":"prompt"}');`);
  initClearFloors(db);
  const statement = db.prepare(
    `INSERT OR REPLACE INTO ${items} VALUES ('thread',?,?,?,?,?,?,?,?,?)`,
  );
  function add(
    ref: string,
    ordinal: number,
    type = "user_message",
    options: {
      time?: number | string | null;
      status?: string;
      turn?: string | null;
      node?: string;
      run?: string;
      text?: string;
      body?: object;
    } = {},
  ) {
    const time = options.time === undefined ? ordinal : options.time;
    const turn = options.turn === undefined ? (type === "user_message" ? null : "t") : options.turn;
    statement.run(
      ref,
      options.run ?? "r",
      options.node ?? (turn ? "node:provider:p" : dispatch.root),
      "p",
      turn,
      type,
      options.status ?? "completed",
      ordinal,
      JSON.stringify({
        messageId: ref,
        text: options.text ?? ref,
        startedAt: typeof time === "number" ? DateTime.formatIso(DateTime.makeUnsafe(time)) : time,
        completedAt: null,
        nativeItemRef: type === "command_execution" ? { nativeId: "call" } : null,
        ...options.body,
      }),
    );
  }
  const q = new KnowledgeQuery(db, db, () => 0);
  return {
    db,
    add,
    q,
    [Symbol.dispose]() {
      db.close();
    },
  };
}

type Fixture = ReturnType<typeof setup>;

function foreignCommands(
  { db, add }: Fixture,
  count: number,
  { output = "", offset = 1, reuse = true } = {},
) {
  for (let i = 1; i <= count; i++) {
    const id = "foreign" + i;
    db.prepare(
      `INSERT INTO ${attempts} VALUES ('thread',?,'r',?,'p',?,'completed','{"nativeThreadId":"other"}')`,
    ).run(id, id, id);
    db.prepare(`INSERT INTO ${turns} VALUES ('thread',?,?,'p','node','{}')`).run(id, id);
    add(id, i + offset, "command_execution", {
      turn: id,
      body: { output, nativeItemRef: { nativeId: reuse ? "call" : id } },
    });
  }
}

function scheduledRuns({ db, add }: Fixture, count: number, offset = 0, priorRuns = 0) {
  db.exec(
    `UPDATE ${runs} SET payload_json=json_set(payload_json,'$.ordinal',${priorRuns + count + 1}) WHERE run_id='r'`,
  );
  for (let i = 1; i <= count; i++) {
    const id = "scheduled" + i;
    db.prepare(`INSERT INTO ${runs} VALUES ('thread',?)`).run(
      JSON.stringify({
        id,
        ordinal: priorRuns + i,
        status: "completed",
        freshContext: true,
        userMessageId: id,
      }),
    );
    db.prepare(
      `INSERT INTO ${attempts} VALUES ('thread',?,?,'side','p',null,'completed','{"nativeThreadId":"side"}')`,
    ).run(id, id);
    add(id, offset + i, "user_message", {
      run: id,
      node: "side",
      body: { inputIntent: "turn_start", scheduledTaskId: id },
    });
  }
}

describe("W4 hook snapshots", () => {
  it("binds the confirmed start, then consumes pre-submission steer requests even on missing or pending inputs", () => {
    using f = setup();
    const { db, add } = f;
    db.exec(`ALTER TABLE ${runs} ADD status DEFAULT 'running';
      ALTER TABLE ${turns} ADD status DEFAULT 'running';
      CREATE TABLE orchestration_v2_effect_outbox(effect_id,thread_id,effect_type,status,attempt_count,payload_json);`);
    const q = new HookCapture(db, db);
    const start = () => q.start({ nativeSessionId: "s", runId: "r" });
    const dispatchSteer = (id: string, turn = "t") =>
      db
        .prepare(
          `INSERT INTO orchestration_v2_effect_outbox VALUES (?, 'thread','provider-turn.steer','running',1,?)`,
        )
        .run(id, JSON.stringify({ messageId: id, providerThreadId: "p", providerTurnId: turn }));
    const current = () => q.build(q.capture(user));
    add("prompt", 1);
    add("unrelated", 2);
    expect(current().query_status).toBe("no_current");
    start();
    expect(current().query).toBe("prompt");
    expect(current().query_status).toBe("no_current");
    dispatchSteer("missing");
    expect(current().query_status).toBe("no_current");
    add("missing", 3, "user_message", { turn: "t" });
    expect(current().query_status).toBe("no_current");
    dispatchSteer("pending");
    add("pending", 4, "user_message", { turn: "t", status: "pending" });
    expect(current().query_status).toBe("no_current");
    add("pending", 4, "user_message", { turn: "t" });
    expect(current().query_status).toBe("no_current");
    dispatchSteer("foreign", "another-turn");
    dispatchSteer("sent");
    add("sent", 5, "user_message", { turn: "t" });
    const snap = q.capture(user);
    add("later", 6);
    expect(snap).toMatchObject({ c: { ref: "sent", ordinal: 6, ts_ms: 6 } });
    expect(q.build(snap).query).toBe("prompt\n\nunrelated\n\nmissing\n\npending\n\nsent");
    expect(current().query_status).toBe("no_current");
    dispatchSteer("one");
    dispatchSteer("two");
    add("one", 7, "user_message", { turn: "t" });
    add("two", 8, "user_message", { turn: "t" });
    expect(current().query_status).toBe("no_current");
    expect(current().query_status).toBe("no_current");
    db.exec(`UPDATE ${turns} SET status='completed'`);
    dispatchSteer("after");
    add("after", 9, "user_message", { turn: "t" });
    expect(current().query_status).toBe("no_current");
    db.exec(`UPDATE ${turns} SET status='running'`);
    expect(current().query_status).toBe("no_current");
  });

  it("consumes the confirmed input even on a failed capture, never the previous prompt", () => {
    using f = setup();
    const { q, add } = f;
    add("prompt", 1);
    const steer = { ...dispatch, kind: "steer", turn: "t", messageId: "steer" } as const;
    const capture = () => q.build(q.capture(user));
    expect(capture().query_status).toBe("no_current");
    q.register(steer);
    expect(capture().query_status).toBe("no_current");
    add("steer", 2, "user_message", { turn: "t", status: "pending" });
    q.register(steer);
    expect(capture().query_status).toBe("no_current");
    add("steer", 2, "user_message", { turn: "t" });
    expect(capture().query_status).toBe("no_current");
    q.register(steer);
    q.register(steer);
    expect(capture().query_status).toBe("no_current");
    q.register(steer);
    const snap = q.capture(user);
    expect(snap).toMatchObject({
      cutoff_source: "user_message",
      c: { ref: "steer", ordinal: 3, ts_ms: 3 },
    });
    expect(q.build(snap).query).toBe("prompt\n\nsteer");
    add("steer", 2, "user_message", { turn: "t", time: 10001 });
    expect(q.build(snap).query_status).toBe("no_current");
    q.register(steer);
    expect(capture().query_status).toBe("no_current");
    q.register(dispatch);
    expect(capture().query).toBe("prompt");
  });
  it.each([false, true])(
    "builds only the dispatched notification from projected text (indexed: %s)",
    (indexed) => {
      using f = setup();
      const { db, q, add } = f;
      const messageId = MessageId.make("wake:monitor/#42");
      const ref = derive.userTurnItem({ messageId });
      db.exec(`CREATE TABLE orchestration_v2_projection_messages (thread_id, message_id TEXT PRIMARY KEY, payload_json);
      UPDATE ${runs} SET payload_json=json_set(payload_json,'$.userMessageId','${messageId}')`);
      add("other", 1, "notification", { turn: null });
      add(ref, 3, "notification", {
        turn: null,
        body: { messageId: undefined, text: undefined, summary: "Not the prompt" },
      });
      add("late", 4);
      if (indexed) prepareKnowledgeQueryIndexes(db);
      const capture = () => {
        q.register({ ...dispatch, messageId });
        return q.capture(user);
      };
      expect(capture()).toMatchObject({ query_status: "no_current" });
      db.prepare(`INSERT INTO orchestration_v2_projection_messages VALUES ('thread',?,?)`).run(
        messageId,
        JSON.stringify({ text: "Checks passed" }),
      );
      const snap = capture();
      expect(snap).toMatchObject({ c: { ref, ordinal: 4, ts_ms: 4 } });
      expect(q.build(snap)).toEqual({ query_status: "ok", query: "Checks passed" });
      add("goal", 2);
      db.exec(
        `UPDATE orchestration_v2_projection_messages SET payload_json='{"text":"Updated token=secret"}'`,
      );
      expect(q.build(snap)).toEqual({ query_status: "ok", query: "goal\n\nUpdated [redacted]" });
      add(ref, 3, "notification", { turn: null, node: "another-root" });
      expect(q.build(snap)).toMatchObject({ query_status: "no_current" });
      expect(capture()).toMatchObject({ query_status: "no_current" });
    },
  );

  it("scopes user capture to the active attempt and freezes historical owners for build", () => {
    using f = setup();
    const { db, add } = f;
    foreignCommands(f, 80);
    add("goal", 1);
    add("prompt", 100);
    prepareKnowledgeQueryIndexes(db);
    let elapsed = 0;
    const q = new KnowledgeQuery(db, db, () => elapsed++);
    q.register(dispatch);
    const snap = q.capture(user);
    if ("query_status" in snap) throw new Error(snap.query_status);
    expect(snap.identities.byId.size).toBe(1);
    expect(snap.history).toBeDefined();
    expect(f.q.build(snap)).toEqual({ query_status: "ok", query: "goal\n\nprompt" });
    add("goal", 1, "user_message", { turn: "t" });
    expect(f.q.build(snap)).toEqual({ query_status: "partial", query: "prompt" });
  });

  it("resolves a projected turn by attempt, accepting a turnless start but not a turnless steer", () => {
    using f = setup();
    const { db, q, add } = f;
    add("prompt", 1);
    q.register(dispatch);
    expect(q.build(q.capture(user)).query).toBe("prompt");
    prepareKnowledgeQueryIndexes(db);
    add("prompt", 1, "user_message", { turn: "t" });
    q.register(dispatch);
    expect(q.build(q.capture(user)).query).toBe("prompt");
    add("reply", 2, "assistant_message");
    q.register({ ...dispatch, kind: "steer" });
    expect(q.capture(user)).toMatchObject({ query_status: "no_current" });
    expect(q.build(q.capture(tool))).toEqual({ query_status: "ok", query: "prompt\n\nreply" });
    add("anchor", 3, "command_execution");
    const snap = q.capture(tool);
    expect(snap).toMatchObject({ cutoff_source: "tool_item" });
    expect(q.build(snap).query).toBe("prompt\n\nreply");
    db.exec(`UPDATE ${attempts} SET provider_turn_id='wrong'`);
    expect(q.capture(tool)).toMatchObject({ query_status: "no_current" });
    expect(q.build(snap).query_status).toBe("no_current");
    db.exec(`UPDATE ${attempts} SET provider_turn_id=NULL;
      INSERT INTO ${turns} VALUES ('thread','other','a','p','node:run:r','{}')`);
    expect(q.capture(tool)).toMatchObject({ query_status: "no_current" });
    expect(q.build(snap).query_status).toBe("no_current");
  });
  it.each(["reassigned message", "uncaptured turn"])(
    "excludes a late %s identically with and without registration indexes",
    (mutation) => {
      for (const indexed of [false, true]) {
        using f = setup();
        const { db, q, add } = f;
        foreignCommands(f, 1);
        add("prompt", 3);
        add("anchor", 6, "command_execution");
        if (mutation === "reassigned message")
          add("foreign", 4, "assistant_message", { turn: "foreign1" });
        if (indexed) prepareKnowledgeQueryIndexes(db);
        const snapshot = q.capture(tool);
        expect(q.build(snapshot)).toEqual({ query_status: "ok", query: "prompt" });
        if (mutation === "reassigned message") add("foreign", 4, "assistant_message");
        else {
          db.exec(`INSERT INTO ${attempts} VALUES ('thread','late','r','late','p','new','completed','{"nativeThreadId":"s"}');
            INSERT INTO ${turns} VALUES ('thread','new','late','p','late','{}')`);
          add("late", 4, "assistant_message", { turn: "new" });
        }
        expect(q.build(snapshot)).toEqual({ query_status: "partial", query: "prompt" });
      }
    },
  );

  it("keeps an unresolved turn ambiguous after assignment to a foreign attempt", () => {
    for (const indexed of [false, true]) {
      using f = setup();
      const { db, q, add } = f;
      db.exec(`INSERT INTO ${attempts} VALUES ('thread','foreign','r','old','p',null,'completed','{"nativeThreadId":"other"}');
        INSERT INTO ${turns} VALUES ('thread','past',NULL,'p','old','{}')`);
      add("prompt", 1);
      add("anchor", 9, "command_execution");
      add("history", 4, "assistant_message", { turn: "past" });
      if (indexed) prepareKnowledgeQueryIndexes(db);
      const snapshot = q.capture(tool);
      db.exec(`UPDATE ${turns} SET run_attempt_id='foreign' WHERE provider_turn_id='past'`);
      expect(q.build(snapshot)).toEqual({ query_status: "partial", query: "prompt" });
    }
  });

  it.each(["above cutoff", "before boundary"])(
    "rejects a message reassigned from %s into the active turn",
    (source) => {
      for (const indexed of [false, true]) {
        using f = setup();
        const { db, q, add } = f;
        const prior = source === "before boundary";
        if (prior) {
          db.exec(`INSERT INTO ${runs} VALUES ('thread','{"id":"old","ordinal":1}'),
            ('thread','{"id":"fresh","ordinal":2,"freshContext":true,"status":"completed"}');
            INSERT INTO ${attempts} VALUES ('thread','fp','fresh','fresh','p',null,'completed','{"nativeThreadId":"s"}')`);
          add("fp", 40, "user_message", { run: "fresh", node: "fresh" });
          add("moved", 3, "assistant_message", { run: "old", turn: "old", time: 65 });
        } else {
          foreignCommands(f, 1);
          add("moved", 101, "assistant_message", { status: "pending", turn: "foreign1", time: 65 });
        }
        add("prompt", 50);
        add("anchor", 99, "command_execution");
        if (indexed) prepareKnowledgeQueryIndexes(db);
        const snapshot = q.capture(tool);
        expect(snapshot).toMatchObject({ context_boundary_run_ordinal: prior ? 2 : 0 });
        const query = prior ? "fp\n\nprompt" : "prompt";
        expect(q.build(snapshot)).toEqual({ query_status: "ok", query });
        db.exec(`UPDATE ${items} SET ordinal=65,run_id='r',provider_turn_id='t',status='completed'
          WHERE turn_item_id='moved'`);
        expect(q.build(snapshot)).toEqual({ query_status: "partial", query });
      }
    },
  );

  it.each([
    { from: 1, to: 3, query: "prompt" },
    { from: 3, to: 5, query: "history\n\nprompt" },
  ])("preserves run membership across ordinal move $from to $to", ({ from, to, query }) => {
    for (const indexed of [false, true]) {
      using f = setup();
      const { db, q, add } = f;
      db.exec(`UPDATE ${runs} SET payload_json=json_set(payload_json,'$.ordinal',4);
        INSERT INTO ${runs} VALUES ('thread','{"id":"old","ordinal":${from}}'),
          ('thread','{"id":"fresh","ordinal":2,"freshContext":true,"status":"completed"}');
        INSERT INTO ${attempts} VALUES ('thread','old','old','old','p',null,'completed','{"nativeThreadId":"s"}')`);
      add("history", 1, "user_message", { run: "old", node: "old" });
      add("prompt", 4);
      add("anchor", 9, "command_execution");
      if (indexed) prepareKnowledgeQueryIndexes(db);
      const snapshot = q.capture(tool);
      expect(snapshot).toMatchObject({ context_boundary_run_ordinal: 2 });
      expect(q.build(snapshot)).toEqual({ query_status: "ok", query });
      db.exec(
        `UPDATE ${runs} SET payload_json=json_set(payload_json,'$.ordinal',${to}) WHERE run_id='old'`,
      );
      expect(q.build(snapshot)).toEqual({ query_status: "ok", query });
    }
  });

  it("classifies foreign turns using only remaps committed at capture", () => {
    using f = setup();
    foreignCommands(f, 1, { reuse: false });
    f.add("prompt", 3);
    f.add("foreign", 4, "assistant_message", { turn: "foreign1" });
    f.add("anchor", 9, "command_execution");
    prepareKnowledgeQueryIndexes(f.db);
    const before = f.q.capture(tool);
    f.db
      .exec(`INSERT INTO orchestration_events VALUES (NULL,'thread','thread','run-attempt.updated',
      '{"id":"foreign1","nativeThreadId":"original"}')`);
    expect(f.q.build(before)).toEqual({ query_status: "ok", query: "prompt" });
    expect(f.q.build(f.q.capture(tool))).toEqual({ query_status: "partial", query: "prompt" });
  });

  it("repairs and backfills owner blocks after losing a projection trigger", () => {
    using f = setup();
    prepareKnowledgeQueryIndexes(f.db);
    f.add("pending", 2, "assistant_message", { status: "pending" });
    f.db.exec("DROP TRIGGER contextmd_owner_insert");
    f.add("prompt", 1);
    f.add("anchor", 9, "command_execution");
    prepareKnowledgeQueryIndexes(f.db);
    const snapshot = f.q.capture(tool);
    expect(snapshot).toHaveProperty("history");
    f.add("prompt", 1, "user_message", { turn: "t" });
    expect(f.q.build(snapshot)).toEqual({ query_status: "partial", query: null });
    expect(f.q.build(f.q.capture(tool))).toEqual({ query_status: "ok", query: "prompt" });
  });

  it("refreshes a replaced run across the WAL boundary with recursive triggers off", () => {
    using dir = NodeFS.mkdtempDisposableSync("query-test-");
    const path = NodePath.join(dir.path, "projection.sqlite");
    using writer = setup(path);
    using full = setup();
    writer.db.exec("PRAGMA journal_mode=WAL; PRAGMA recursive_triggers=OFF");
    for (const f of [writer, full]) {
      f.db.exec(`UPDATE ${runs} SET payload_json=json_set(payload_json,'$.ordinal',4);
        INSERT INTO ${runs} VALUES ('thread','{"id":"old","ordinal":3}');
        INSERT INTO ${runs}(rowid,thread_id,payload_json)
          VALUES (31,'thread','{"id":"fresh","ordinal":2,"freshContext":true,"status":"completed"}');
        INSERT INTO ${attempts} VALUES ('thread','old','old','old','p',null,'completed','{"nativeThreadId":"s"}')`);
      f.add("history", 1, "user_message", { run: "old", node: "old" });
      f.add("prompt", 4);
      f.add("anchor", 9, "command_execution");
    }
    prepareKnowledgeQueryIndexes(writer.db);
    using reader = new NodeSqlite.DatabaseSync(path, { readOnly: true });
    const hooks = new HookCapture(reader, full.db);
    const before = hooks.capture(tool);
    expect(before).toMatchObject({
      context_boundary_run_ordinal: 2,
      history: { maxEventSequence: 0 },
    });
    expect(hooks.build(before)).toEqual({ query_status: "ok", query: "history\n\nprompt" });
    for (const f of [writer, full])
      f.db.exec(`INSERT OR REPLACE INTO ${runs} VALUES ('thread','{"id":"old","ordinal":1}')`);
    const expected = full.q.build(full.q.capture(tool));
    expect(expected).toEqual({ query_status: "ok", query: "prompt" });
    expect(hooks.build(hooks.capture(tool))).toEqual(expected);
    expect(hooks.build(before)).toEqual({ query_status: "ok", query: "history\n\nprompt" });
  });

  it("only advances history revisions for packet changes", () => {
    using f = setup();
    const { db } = f;
    f.add("prompt", 1);
    prepareKnowledgeQueryIndexes(db);
    const rev = () =>
      Number(
        db.prepare("SELECT rev FROM contextmd_history_rev WHERE thread_id='thread'").get()?.rev,
      );
    const initial = rev();
    db.exec(`UPDATE ${runs} SET payload_json=json_set(payload_json,'$.status','completed');
      UPDATE ${attempts} SET status='completed';
      UPDATE ${turns} SET payload_json='{"updatedAt":1}';
      UPDATE ${items} SET ordinal=65,status='pending'`);
    expect(rev()).toBe(initial);
    for (const change of [
      `UPDATE ${runs} SET payload_json=json_set(payload_json,'$.ordinal',4)`,
      `UPDATE ${attempts} SET provider_turn_id='t'`,
      `UPDATE ${attempts} SET payload_json='{"nativeThreadId":"other"}'`,
      `UPDATE ${turns} SET payload_json='{"nativeThreadRef":{"nativeId":"other"}}'`,
      `UPDATE ${items} SET type='assistant_message'`,
    ]) {
      const before = rev();
      db.exec(change);
      expect(rev()).toBe(before + 1);
    }
  });

  it("keeps every WAL capture equivalent to its unindexed snapshot across dirty and emptied buckets", () => {
    using dir = NodeFS.mkdtempDisposableSync("query-test-");
    const path = NodePath.join(dir.path, "projection.sqlite");
    using writer = setup(path);
    using full = setup();
    writer.db.exec("PRAGMA journal_mode=WAL; PRAGMA recursive_triggers=OFF");
    for (const f of [writer, full]) {
      f.add("prompt", 4);
      f.add("anchor", 99, "command_execution");
      f.db.exec(`UPDATE ${attempts} SET provider_turn_id='t'`);
    }
    prepareKnowledgeQueryIndexes(writer.db);
    using reader = new NodeSqlite.DatabaseSync(path, { readOnly: true });
    const q = new HookCapture(reader, full.db);
    const snapshots: [ReturnType<typeof q.capture>, ReturnType<typeof q.capture>][] = [];
    for (const change of [
      "",
      `INSERT INTO ${runs}(rowid,thread_id,payload_json) VALUES(64,'thread','{"id":"old","ordinal":1}')`,
      `INSERT INTO ${attempts}(rowid,thread_id,attempt_id,run_id,root_node_id,provider_thread_id,provider_turn_id,status,payload_json)
        VALUES(32,'thread','old','old','root','p','past','completed','{"nativeThreadId":"s"}')`,
      `INSERT INTO ${turns}(rowid,thread_id,provider_turn_id,run_attempt_id,provider_thread_id,node_id,payload_json)
        VALUES(32,'thread','past','old','p','root','{}')`,
      `INSERT INTO ${items} VALUES ('thread','past','old','root','p','past','user_message','completed',33,
        '{"text":"history","startedAt":"1970-01-01T00:00:00.001Z"}')`,
      `INSERT OR REPLACE INTO ${attempts}(rowid,thread_id,attempt_id,run_id,root_node_id,provider_thread_id,provider_turn_id,status,payload_json)
        VALUES(64,'thread','old','old','new-root','p','past','completed','{"nativeThreadId":"s"}')`,
      `INSERT OR REPLACE INTO ${turns}(rowid,thread_id,provider_turn_id,run_attempt_id,provider_thread_id,node_id,payload_json)
        VALUES(64,'thread','past','old','p','new-root','{}')`,
      `INSERT OR REPLACE INTO ${items} VALUES ('thread','past','old','new-root','p','past','user_message','completed',1,
        '{"text":"history","startedAt":"1970-01-01T00:00:00.001Z"}')`,
      `UPDATE ${runs} SET payload_json='{"id":"old","ordinal":2}' WHERE rowid=64`,
      `UPDATE ${attempts} SET payload_json='{"nativeThreadId":"other"}' WHERE rowid=64`,
      `UPDATE ${turns} SET node_id='changed' WHERE rowid=64`,
      `UPDATE ${items} SET ordinal=65,provider_turn_id=NULL WHERE turn_item_id='past'`,
      `UPDATE ${turns} SET thread_id='other' WHERE rowid=64`,
      `UPDATE ${turns} SET thread_id='thread' WHERE rowid=64`,
      `DELETE FROM ${turns} WHERE rowid=64`,
      `DELETE FROM ${attempts} WHERE rowid=64`,
      `DELETE FROM ${runs} WHERE rowid=64`,
      `DELETE FROM ${items} WHERE turn_item_id='past'`,
      `INSERT OR REPLACE INTO ${items} VALUES ('thread','prompt','r','root','p','t','file_change','completed',4,'{}')`,
    ]) {
      writer.db.exec(change);
      full.db.exec(change);
      snapshots.push([q.capture(tool), full.q.capture(tool)]);
      for (const [actual, expected] of snapshots) {
        if ("query_status" in actual || !actual.history || "query_status" in expected)
          throw new Error("Missing capture");
        expect(actual.c).toEqual(expected.c);
        expect(
          new Set(Array.from(actual.history.rows<[string, number]>("run"), ([id]) => id)),
        ).toEqual(expected.runs);
        expect([...actual.history.rows("attempt")]).toEqual(
          Array.from(expected.identities.byId.values(), (a) => [
            a.id,
            a.run,
            a.root,
            a.provider,
            a.turn,
            a.session,
          ]),
        );
        expect([...actual.history.rows("turn")]).toEqual(
          Array.from(expected.identities.turns.values(), (t) => [
            t.id,
            t.attempt,
            t.node,
            t.provider,
            t.session,
          ]),
        );
        const owners = new Map(actual.owners);
        for (const [refs, ...key] of actual.history.rows<[string[], ...unknown[]]>("owner"))
          for (const ref of refs) {
            expect(owners.has(ref)).toBe(false);
            owners.set(ref, JSON.stringify(key));
          }
        expect(owners).toEqual(expected.owners);
        expect(q.build(actual)).toEqual(full.q.build(expected));
      }
    }
  });

  it("reloads rebuilt history at the same revision and never publishes rolled-back writes", () => {
    using f = setup();
    const { db, q, add } = f;
    add("prompt", 1);
    add("anchor", 9, "command_execution");
    prepareKnowledgeQueryIndexes(db);
    const before = q.capture(tool);
    db.exec(`DROP TRIGGER contextmd_run_insert;
      INSERT INTO ${runs} VALUES ('thread','{"id":"old","ordinal":1}')`);
    prepareKnowledgeQueryIndexes(db);
    const ids = () => {
      const snap = q.capture(tool);
      if ("query_status" in snap || !snap.history) throw new Error("Missing history");
      return Array.from(snap.history.rows<[string, number]>("run"), ([id]) => id).sort();
    };
    expect(ids()).toEqual(["old", "r"]);
    db.exec(`BEGIN; DELETE FROM ${runs} WHERE run_id='old'`);
    expect(ids()).toEqual(["r"]);
    db.exec(
      `ROLLBACK; UPDATE ${runs} SET payload_json='{"id":"new","ordinal":1}' WHERE run_id='old'`,
    );
    expect(ids()).toEqual(["new", "r"]);
    for (const object of [
      "INDEX contextmd_owner_bucket",
      "TABLE contextmd_history_rev",
      "TABLE contextmd_history_blocks",
      "TRIGGER contextmd_turn_update",
      "TRIGGER contextmd_attempt_delete",
    ]) {
      db.exec("DROP " + object);
      prepareKnowledgeQueryIndexes(db);
      expect(ids()).toEqual(["new", "r"]);
    }
    expect(q.build(before)).toEqual({ query_status: "ok", query: "prompt" });
  });

  it("freezes pending owners across block moves and accepts late projections only in captured runs", () => {
    using dir = NodeFS.mkdtempDisposableSync("query-test-");
    const path = dir.path + "/projection.sqlite";
    using f = setup();
    foreignCommands(f, 1);
    f.add("prompt", 1);
    f.add("pending", 33, "assistant_message", { status: "pending", turn: "foreign1" });
    f.add("anchor", 99, "command_execution");
    prepareKnowledgeQueryIndexes(f.db);
    f.db.prepare("VACUUM INTO ?").run(path);
    using reader = new NodeSqlite.DatabaseSync(path, { readOnly: true });
    using writer = new NodeSqlite.DatabaseSync(path);
    const q = new KnowledgeQuery(reader, f.db, () => 0);
    const before = q.capture(tool);
    writer.exec(`UPDATE ${items} SET ordinal=65,provider_turn_id='t',status='completed'
      WHERE turn_item_id='pending'`);
    expect(q.build(before)).toEqual({ query_status: "partial", query: "prompt" });
    expect(q.build(q.capture(tool))).toEqual({ query_status: "ok", query: "prompt\n\npending" });
    writer.exec(`DELETE FROM ${items} WHERE turn_item_id='pending'`);
    const after = q.capture(tool);
    writer.exec(`INSERT INTO ${items} VALUES ('thread','pending','r','new','p','t','assistant_message','completed',65,
      '{"text":"late","startedAt":"1970-01-01T00:00:00.065Z"}');
      INSERT INTO ${runs} VALUES ('thread','{"id":"future","ordinal":4}');
      INSERT INTO ${items} VALUES ('thread','future','future','node','p',null,'user_message','completed',66,
      '{"text":"future","startedAt":"1970-01-01T00:00:00.066Z"}')`);
    expect(q.build(after)).toEqual({ query_status: "ok", query: "prompt\n\nlate" });
  });

  it("drops the wide registration indexes an earlier build left in the database", () => {
    using f = setup();
    f.db.exec(`CREATE INDEX contextmd_arrival ON ${items}(thread_id,ordinal,type);
      CREATE INDEX contextmd_tool_anchor ON ${items}(thread_id,type)`);
    f.add("prompt", 1);
    f.add("anchor", 2, "command_execution");
    prepareKnowledgeQueryIndexes(f.db);
    expect(
      f.db
        .prepare(
          `SELECT name FROM sqlite_schema WHERE name GLOB 'contextmd_arrival*' OR name GLOB 'contextmd_tool_anchor*'`,
        )
        .all(),
    ).toEqual([{ name: "contextmd_tool_anchor_v2" }]);
    const snap = f.q.capture(tool);
    expect(snap).toMatchObject({ cutoff_source: "tool_item", c: { ref: "anchor" } });
    expect(snap).toHaveProperty("history");
  });

  it("finds the active anchor past 17 scheduled fresh runs", () => {
    using f = setup();
    scheduledRuns(f, 17);
    f.add("prompt", 18);
    f.add("anchor", 19, "command_execution");
    prepareKnowledgeQueryIndexes(f.db);
    const snap = f.q.capture(tool);
    expect(snap).toMatchObject({ cutoff_source: "tool_item", c: { ref: "anchor" } });
    expect(f.q.build(snap)).toEqual({ query_status: "ok", query: "prompt" });
  });

  it.each([true, false])("skips 17 foreign commands (active anchor: %s)", (anchored) => {
    using f = setup();
    f.add("prompt", 1);
    foreignCommands(f, 17, { reuse: anchored });
    if (anchored) f.add("anchor", 19, "command_execution");
    prepareKnowledgeQueryIndexes(f.db);
    const snap = f.q.capture(tool);
    expect(snap).toMatchObject(
      anchored
        ? { cutoff_source: "tool_item", c: { ref: "anchor", ordinal: 19, ts_ms: 19 } }
        : { cutoff_source: "arrival", c: { ref: null, ordinal: 2, ts_ms: hook.arrival_ms } },
    );
    expect(f.q.build(snap)).toEqual({ query_status: "ok", query: "prompt" });
  });

  if (process.env.CONTEXTMD_QUERY_BENCH)
    it("bounds indexed registration with 2000 items including large foreign command outputs", () => {
      using f = setup();
      f.db.exec("BEGIN");
      const text = "x".repeat(4096);
      f.add("first", 1, "user_message", { text });
      for (let i = 2; i <= 1968; i++) f.add("history" + i, i, "assistant_message", { text });
      scheduledRuns(f, 15, 1968);
      foreignCommands(f, 15, { output: "x".repeat(64 * 1024), offset: 1983 });
      f.add("prompt", 1999);
      f.add("anchor", 2000, "command_execution");
      f.db.exec("COMMIT");
      prepareKnowledgeQueryIndexes(f.db);
      const hooks = new HookCapture(f.db, f.db);
      for (let i = 0; i < 100; i++) hooks.capture(tool);
      for (let run = 1; run <= 3; run++) {
        const samples = Array.from({ length: 1000 }, () => {
          performance.mark("registration");
          const snapshot = hooks.capture(tool);
          const duration = performance.measure("expanded capture", "registration").duration;
          expect(snapshot).toMatchObject({
            cutoff_source: "tool_item",
            c: { ref: "anchor", ordinal: 2000 },
          });
          return duration;
        }).sort((a, b) => a - b);
        // oxlint-disable-next-line effecttsgo/global-console -- Opt-in benchmark reports timings, not payloads.
        console.info({ run, p50Ms: samples[499], p99Ms: samples[989] });
        expect(samples[989]).toBeLessThanOrEqual(1);
      }
    });

  if (process.env.CONTEXTMD_QUERY_BENCH)
    it.each([
      { threads: 31, count: 3000, messages: 3000, boundary: 0, events: 3 },
      { threads: 1, count: 3000, messages: 3000, boundary: 0, events: 3 },
      { threads: 1, count: 3000, messages: 100, boundary: 0, events: 3 },
      { threads: 1, count: 3000, messages: 100, boundary: 0, events: 10 },
      { threads: 1, count: 1500, messages: 100, boundary: 0, events: 10 },
      { threads: 1, count: 328, messages: 1968, boundary: 0, events: 3 },
      { threads: 1, count: 16, messages: 20000, boundary: 0, events: 3 },
      { threads: 1, count: 16, messages: 20000, boundary: 9, events: 3 },
    ])(
      "UUID WAL: $threads threads, $count runs, $messages messages, boundary $boundary, $events events",
      (fixture) => {
        const { threads, count, messages, boundary, events } = fixture;
        using dir = NodeFS.mkdtempDisposableSync("query-bench-");
        const path = NodePath.join(dir.path, "projection.sqlite");
        using f = setup(path);
        const { db } = f;
        expect(db.prepare("PRAGMA journal_mode=WAL").get()?.journal_mode).toBe("wal");
        db.exec(`BEGIN; DELETE FROM ${attempts}; DELETE FROM ${runs}; DELETE FROM ${turns}`);
        const makeThread = () => ({
          threadId: ThreadId.make(NodeCrypto.randomUUID()),
          session: NodeCrypto.randomUUID(),
          ordinal: 0,
        });
        const target = makeThread();
        const others = Array.from({ length: threads - 1 }, makeThread);
        const driver = ProviderDriverKind.make("codex");
        const request = { ...tool, session: target.session };
        const run = db.prepare(`INSERT INTO ${runs} VALUES (?,?)`);
        const attempt = db.prepare(`INSERT INTO ${attempts} VALUES (?,?,?,?,?,?,?,?)`);
        const turn = db.prepare(`INSERT INTO ${turns} VALUES (?,?,?,?,?,?)`);
        const item = db.prepare(`INSERT INTO ${items} VALUES (?,?,?,?,?,?,?,'completed',?,?)`);
        const distributed = count === 328;
        const history = distributed ? count : count - 1;
        const scheduled = distributed ? 15 : 0;
        const text = "x".repeat(distributed ? 4096 : 32);
        const startedAt = DateTime.formatIso(DateTime.makeUnsafe(1));
        function identity(
          i: number,
          nativeThreadId: string,
          active = false,
          attemptOrdinal = 1,
          threadId = target.threadId,
        ) {
          const runId = derive.run({ threadId, ordinal: i });
          const id = derive.runAttempt({ runId, attemptOrdinal });
          const node =
            attemptOrdinal === 1
              ? derive.rootNode({ runId })
              : derive.rootNodeAttempt({ runId, attemptOrdinal });
          const provider = derive.providerThread({ driver, nativeThreadId });
          const t = derive.providerTurn({ driver, nativeTurnId: NodeCrypto.randomUUID() });
          const status = active ? "running" : "completed";
          attempt.run(
            threadId,
            id,
            runId,
            node,
            provider,
            t,
            status,
            JSON.stringify({ nativeThreadId }),
          );
          turn.run(
            threadId,
            t,
            id,
            provider,
            node,
            JSON.stringify({ nativeThreadRef: { nativeId: nativeThreadId } }),
          );
          return { runId, id, node, provider, t, status };
        }
        function addRun(i: number, n: number, side = false, active = false, thread = target) {
          const { threadId, session } = thread;
          const { runId, id, node, provider, t, status } = identity(
            i,
            side ? NodeCrypto.randomUUID() : session,
            active,
            1,
            threadId,
          );
          const messageId = MessageId.make(NodeCrypto.randomUUID());
          const ref = derive.userTurnItem({ messageId });
          run.run(
            threadId,
            JSON.stringify({
              id: runId,
              ordinal: i,
              status,
              freshContext: side || i === boundary,
              activeAttemptId: id,
              userMessageId: messageId,
            }),
          );
          for (let j = 0; j < n; j++) {
            const nativeItemId = NodeCrypto.randomUUID();
            item.run(
              threadId,
              j ? derive.turnItemFromProviderItem({ driver, nativeItemId }) : ref,
              runId,
              node,
              provider,
              j ? t : null,
              j ? "assistant_message" : "user_message",
              ++thread.ordinal,
              JSON.stringify({
                text,
                startedAt,
                ...(!j && { messageId, inputIntent: "turn_start" }),
                ...(side && { scheduledTaskId: NodeCrypto.randomUUID() }),
              }),
            );
          }
          return { runId, id, node, provider, t, status, ref };
        }
        for (let i = 1; i <= history; i++) {
          const end = Math.floor(((distributed ? messages : messages - 1) * i) / history);
          for (const other of others) addRun(i, 1, false, false, other);
          addRun(i, end - target.ordinal);
        }
        for (let i = 1; i <= scheduled; i++) addRun(history + i, 1, true);
        const last = history + scheduled + 1;
        const command = (
          { runId, node, provider, t }: ReturnType<typeof identity>,
          output: string,
        ) => {
          const ref = derive.turnItemFromProviderItem({
            driver,
            nativeItemId: NodeCrypto.randomUUID(),
          });
          item.run(
            target.threadId,
            ref,
            runId,
            node,
            provider,
            t,
            "command_execution",
            ++target.ordinal,
            JSON.stringify({ startedAt, output, nativeItemRef: { nativeId: tool.toolUseId } }),
          );
          return ref;
        };
        for (let i = 1; i <= scheduled; i++) {
          const foreign = identity(last, NodeCrypto.randomUUID(), false, i + 1);
          command(foreign, "x".repeat(65536));
        }
        for (const other of others) addRun(last, 1, false, false, other);
        const active = addRun(last, 1, false, true);
        const anchor = command(active, "");
        const eventCount = events * (last + scheduled) * threads;
        for (let i = 0; i < events; i++) {
          db.prepare(`INSERT INTO orchestration_events
          SELECT NULL,'thread',thread_id,?,json_set(payload_json,'$.id',attempt_id) FROM ${attempts} ORDER BY rowid`).run(
            i === 0 ? "run-attempt.created" : "run-attempt.updated",
          );
        }
        db.exec("COMMIT");
        prepareKnowledgeQueryIndexes(db);
        if (threads > 1) {
          expect(
            db
              .prepare("SELECT count(*) n FROM contextmd_history_blocks WHERE thread_id=?")
              .get(target.threadId)?.n,
          ).toBeLessThanOrEqual(512);
        }
        using index = new NodeSqlite.DatabaseSync(":memory:");
        initClearFloors(index);
        const mutate = db.prepare(`UPDATE ${items} SET provider_turn_id=? WHERE turn_item_id=?`);
        for (let series = 1; series <= 3; series++) {
          using reader = new NodeSqlite.DatabaseSync(path, { readOnly: true });
          const hooks = new HookCapture(reader, index);
          const measure = (i: number) => {
            expect(mutate.run(i % 2 ? active.t : null, active.ref).changes).toBe(1);
            performance.mark("registration");
            const snapshot = hooks.capture(request);
            const duration = performance.measure("UUID WAL", "registration").duration;
            expect(snapshot).toMatchObject({
              cutoff_source: "tool_item",
              context_boundary_run_ordinal: boundary,
              history: { maxEventSequence: eventCount },
              c: { ref: anchor, ordinal: target.ordinal },
            });
            return duration;
          };
          const coldMs = measure(series % 2);
          for (let i = 0; i < 100; i++) measure(i + series + 1);
          const samples = Array.from({ length: 1000 }, (_, i) => measure(i + series + 1)).sort(
            (a, b) => a - b,
          );
          // oxlint-disable-next-line effecttsgo/global-console -- Opt-in benchmark reports timings, not payloads.
          console.info({ ...fixture, series, coldMs, p50Ms: samples[499], p99Ms: samples[989] });
          expect(samples[989]).toBeLessThanOrEqual(threads > 1 ? 0.5 : 1);
        }
      },
    );

  if (process.env.CONTEXTMD_QUERY_BENCH)
    it.each([
      ...[0, 3].flatMap((events) => [
        { workload: "distributed_328_runs", history: 328, messages: 1968, boundary: 0, events },
        { workload: "many_runs_3000", history: 2999, messages: 99, boundary: 0, events },
        { workload: "many_messages_20000", history: 15, messages: 19999, boundary: 0, events },
        { workload: "many_messages_20000", history: 15, messages: 19999, boundary: 9, events },
      ]),
      { workload: "many_runs_1500", history: 1499, messages: 99, boundary: 0, events: 10 },
      { workload: "many_runs_3000", history: 2999, messages: 99, boundary: 0, events: 10 },
    ])("bounds $workload with boundary $boundary and $events events per attempt", (fixture) => {
      const { workload, history, messages, boundary, events } = fixture;
      using dir = events ? NodeFS.mkdtempDisposableSync("query-bench-") : undefined;
      const path = dir ? NodePath.join(dir.path, "projection.sqlite") : ":memory:";
      using f = setup(path);
      if (dir) expect(f.db.prepare("PRAGMA journal_mode=WAL").get()?.journal_mode).toBe("wal");
      const { db, add } = f;
      const distributed = workload === "distributed_328_runs";
      const text = "x".repeat(4096);
      const run = db.prepare(`INSERT INTO ${runs} VALUES ('thread',?)`);
      const attempt = db.prepare(
        `INSERT INTO ${attempts} VALUES ('thread',?,?,?,'p',?,'completed','{"nativeThreadId":"s"}')`,
      );
      const turn = db.prepare(`INSERT INTO ${turns} VALUES ('thread',?,?,'p',?,'{}')`);
      db.exec(
        `BEGIN; UPDATE ${runs} SET payload_json=json_set(payload_json,'$.ordinal',${history + 1})`,
      );
      let ordinal = 0;
      for (let i = 1; i <= history; i++) {
        const id = "run" + i;
        run.run(
          JSON.stringify({
            id,
            ordinal: i,
            status: "completed",
            freshContext: i === boundary,
            userMessageId: id,
          }),
        );
        attempt.run(id, id, id, id);
        turn.run(id, id, id);
        const end = Math.floor((messages * i) / history);
        const first = ordinal + 1;
        while (ordinal < end) {
          ordinal++;
          const prompt = ordinal === first;
          add(prompt ? id : "m" + ordinal, ordinal, prompt ? "user_message" : "assistant_message", {
            run: id,
            node: id,
            turn: prompt ? null : id,
            ...(prompt ? { body: { inputIntent: "turn_start" } } : {}),
            ...(distributed ? { text } : {}),
          });
        }
      }
      if (distributed) {
        scheduledRuns(f, 15, ordinal, history);
        foreignCommands(f, 15, { output: "x".repeat(64 * 1024), offset: ordinal + 15 });
        ordinal += 30;
      }
      add("prompt", ++ordinal);
      add("anchor", ++ordinal, "command_execution");
      const eventCount = events * (history + 1 + (distributed ? 30 : 0));
      for (let i = 0; i < events; i++) {
        db.prepare(`INSERT INTO orchestration_events
          SELECT NULL,'thread',thread_id,?,json_set(payload_json,'$.id',attempt_id) FROM ${attempts}`).run(
          i === 0 ? "run-attempt.created" : "run-attempt.updated",
        );
      }
      db.exec("COMMIT");
      prepareKnowledgeQueryIndexes(db);
      using reader = dir ? new NodeSqlite.DatabaseSync(path, { readOnly: true }) : undefined;
      using index = new NodeSqlite.DatabaseSync(":memory:");
      initClearFloors(index);
      const hooks = new HookCapture(reader ?? db, index);
      const mutate = db.prepare(
        `UPDATE ${items} SET provider_turn_id=? WHERE turn_item_id='prompt'`,
      );
      for (const cache of reader ? ["wal"] : ["cold", "warm"]) {
        for (let i = 0; i < 100; i++) {
          if (reader) mutate.run(i % 2 ? null : "t");
          hooks.capture(tool);
        }
        const samples = Array.from({ length: 1000 }, (_, i) => {
          // Each standalone UPDATE autocommits before the read-only capture.
          if (cache !== "warm") expect(mutate.run(i % 2 ? null : "t").changes).toBe(1);
          performance.mark("registration");
          const snapshot = hooks.capture(tool);
          const duration = performance.measure(workload, "registration").duration;
          expect(snapshot).toMatchObject({
            cutoff_source: "tool_item",
            context_boundary_run_ordinal: boundary,
            history: { maxEventSequence: eventCount },
            c: { ref: "anchor", ordinal },
          });
          return duration;
        }).sort((a, b) => a - b);
        // oxlint-disable-next-line effecttsgo/global-console -- Opt-in benchmark reports timings, not payloads.
        console.info({
          workload,
          boundary,
          events,
          cache,
          p50Ms: samples[499],
          p99Ms: samples[989],
        });
        expect(samples[989]).toBeLessThanOrEqual(distributed && !reader ? 0.5 : 1);
      }
    });

  it("bounds synchronous registration on a 2000-item projection without a tool anchor", () => {
    using f = setup();
    const { db, add } = f;
    const history = db.prepare(
      `INSERT INTO ${attempts} VALUES('thread',?,'r',?,'p',?,'completed','{"nativeThreadId":"other"}')`,
    );
    const turn = db.prepare(`INSERT INTO ${turns} VALUES ('thread',?,?,'p','node','{}')`);
    const event = db.prepare(
      `INSERT INTO orchestration_events VALUES (NULL,'thread','thread','run-attempt.updated',?)`,
    );
    db.exec("BEGIN");
    for (let i = 1; i <= 2000; i++) {
      const id = "old" + i;
      history.run(id, id, id);
      turn.run(id, id);
      event.run(JSON.stringify({ id, nativeThreadId: "other" }));
      add(id, i, i % 2 ? "user_message" : "command_execution", {
        body: { nativeItemRef: { nativeId: id } },
        text: "x".repeat(4096),
      });
    }
    db.exec("COMMIT");
    const hooks = new HookCapture(db, db);
    expect(hooks.capture(tool)).toEqual({ query_status: "partial", query: null });
    prepareKnowledgeQueryIndexes(db);
    const capture = () => hooks.capture(tool);
    const snap = capture();
    expect(snap).toMatchObject({ cutoff_source: "arrival", c: { ordinal: 2001 } });
    if ("query_status" in snap) throw new Error(snap.query_status);
    expect(snap.identities.byId.size).toBe(1);
    expect(snap.owners.size).toBe(0);
    if (process.env.CONTEXTMD_QUERY_BENCH) {
      const samples = Array.from({ length: 1000 }, () => {
        performance.mark("registration");
        const captured = capture();
        const duration = performance.measure("missing anchor", "registration").duration;
        expect(captured).toMatchObject({ cutoff_source: "arrival", c: { ordinal: 2001 } });
        return duration;
      }).sort((a, b) => a - b);
      // oxlint-disable-next-line effecttsgo/global-console -- Opt-in benchmark reports timings, not payloads.
      console.info({ p50Ms: samples[499], p99Ms: samples[989] });
      expect(samples[989]).toBeLessThanOrEqual(1);
    }
  });
  it("tolerates read-only projections without provisioning indexes", () => {
    using dir = NodeFS.mkdtempDisposableSync("query-test-");
    const path = dir.path + "/projection.sqlite";
    using f = setup();
    f.db.prepare("VACUUM INTO ?").run(path);
    using projection = new NodeSqlite.DatabaseSync(path, { readOnly: true });
    prepareKnowledgeQueryIndexes(projection);
    expect(new HookCapture(projection, f.db).capture(tool)).toMatchObject({
      cutoff_source: "arrival",
    });
  });
  if (process.env.CONTEXTMD_QUERY_BENCH)
    it("bounds capture and build separately on 5000 large projected messages", () => {
      using f = setup();
      const { db, add } = f;
      const q = new KnowledgeQuery(db, db);
      prepareKnowledgeQueryIndexes(db);
      const text = "test message".repeat(1000);
      add("prompt", 0);
      performance.mark("small");
      for (let i = 0; i < 100; i++) q.capture(tool);
      const typicalMs = performance.measure("small captures", "small").duration / 100;
      const hooks = new HookCapture(db, db);
      const samples = Array.from({ length: 1000 }, () => {
        performance.mark("hook");
        hooks.capture(tool);
        return performance.measure("pre_tool registration", "hook").duration;
      });
      const p99Ms = samples.sort((a, b) => a - b)[989]!;
      db.exec(`BEGIN; DELETE FROM ${items};`);
      for (let i = 1; i <= 5000; i++)
        add("large" + i, i, i === 1 ? "user_message" : "assistant_message", { text });
      db.exec("COMMIT");
      performance.mark("capture");
      const snap = q.capture(tool);
      performance.mark("build");
      const result = q.build(snap);
      const buildMs = performance.measure("build time", "build").duration;
      const captureMs = performance.measure("capture time", "capture", "build").duration;
      // oxlint-disable-next-line effecttsgo/global-console -- Opt-in benchmark reports timings, not payloads.
      console.info({ typicalMs, p99Ms, captureMs, buildMs, status: result.query_status });
      expect(snap).toMatchObject({ cutoff_source: "arrival", c: { ordinal: 5001 } });
      expect(["ok", "partial"]).toContain(result.query_status);
      expect(typicalMs).toBeLessThanOrEqual(1);
      expect(p99Ms).toBeLessThanOrEqual(1);
      expect(captureMs).toBeLessThan(60);
      expect(buildMs).toBeLessThan(60);
    });
  it("isolates restarted attempts within a run even on a shared provider thread with reused tool ids", () => {
    using f = setup();
    const { db, q, add } = f;
    prepareKnowledgeQueryIndexes(db);
    db.exec(`INSERT INTO ${attempts} VALUES('thread','z','r','old','p','u','completed','{"nativeThreadId":"other"}');
 INSERT INTO ${turns} VALUES('thread','u','z','p','old','{}');`);
    add("foreign", 1, "user_message", { node: "old" });
    add("old-answer", 2, "assistant_message", { turn: "u", node: "old" });
    add("old-call", 3, "command_execution", { turn: "u", node: "old" });
    add("prompt", 4);
    add("same-ms", 5, "assistant_message", { time: 4 });
    add("call", 9, "command_execution", { status: "running" });
    add("late-ts", 7, "assistant_message", { time: 9 });
    add("late-ordinal", 9, "assistant_message", { time: 6 });
    const snap = q.capture(tool);
    expect(snap).toMatchObject({
      cutoff_source: "tool_item",
      c: { ref: "call", ts_ms: 9, ordinal: 9 },
    });
    add("late-projection", 8, "assistant_message");
    expect(q.build(snap)).toEqual({
      query_status: "ok",
      query: "prompt\n\nsame-ms\n\nlate-projection",
    });
    add("call", 9, "command_execution", { node: "old", turn: "u" });
    expect(q.build(snap).query_status).toBe("no_current");
    add("call", 9, "command_execution");
    db.exec(
      `UPDATE ${attempts} SET payload_json='{"nativeThreadId":"elsewhere"}' WHERE attempt_id='a'`,
    );
    expect(q.build(snap).query_status).toBe("no_current");
  });
  it("rejects ambiguous roots, recovery remaps and conflicting provider turns", () => {
    using f = setup();
    const { db, q, add } = f;
    prepareKnowledgeQueryIndexes(db);
    add("prompt", 1);
    db.exec(
      `INSERT INTO ${attempts} VALUES ('thread','z','r','node:run:r','p','u','completed','{"nativeThreadId":"other"}')`,
    );
    q.register(dispatch);
    expect(q.capture(user)).toMatchObject({ query_status: "no_current" });
    db.exec(`DELETE FROM ${attempts} WHERE attempt_id='z';
 INSERT INTO orchestration_events VALUES (NULL,'thread','thread','run-attempt.updated','{"id":"a","nativeThreadId":"original"}')`);
    expect(q.capture(tool)).toMatchObject({ query_status: "no_current" });
    db.exec(`UPDATE ${turns} SET payload_json='{"nativeThreadRef":{"nativeId":"s"}}'`);
    q.register(dispatch);
    expect(q.capture(user)).toMatchObject({ query_status: "no_current" });
    db.exec(`UPDATE ${turns} SET provider_thread_id='different'`);
    expect(q.capture(tool)).toMatchObject({ query_status: "no_current" });
  });
  it.each(["pre_tool", "tool_failure"] as const)(
    "uses arrival only for a missing or uniquely owned untimed %s anchor",
    (kind) => {
      using f = setup();
      const { q, add } = f;
      if (kind === "pre_tool") prepareKnowledgeQueryIndexes(f.db);
      const capture = () => q.capture({ ...tool, kind });
      add("prompt", 1);
      expect(capture()).toMatchObject({
        cutoff_source: "arrival",
        c: { ref: null, ts_ms: 10000, ordinal: 2 },
      });
      add("anchor", 3, "command_execution", { time: null });
      expect(capture()).toMatchObject({
        cutoff_source: "arrival",
        c: { ref: null, ts_ms: 10000, ordinal: 4 },
      });
      add("anchor", 3, "command_execution", {
        time: null,
        body: { completedAt: DateTime.formatIso(DateTime.makeUnsafe(4)) },
      });
      expect(capture()).toMatchObject({
        cutoff_source: "tool_item",
        c: { ref: "anchor", ts_ms: 4, ordinal: 3 },
      });
      add("anchor", 3, "command_execution", { time: null, body: { completedAt: undefined } });
      expect(capture()).toMatchObject({ query_status: "no_current" });
      add("anchor", 3, "command_execution", { time: "nope" });
      expect(capture()).toMatchObject({ query_status: "no_current" });
      add("anchor", 3, "command_execution", { time: null });
      const snapshot = capture();
      add("anchor", 3, "command_execution", { time: null, turn: "missing" });
      expect(q.build(snapshot).query_status).toBe("no_current");
      expect(capture()).toMatchObject({ query_status: "no_current" });
      add("anchor", 3, "command_execution", { time: null });
      add("another", 4, "command_execution");
      expect(capture()).toMatchObject({ query_status: "no_current" });
    },
  );
  it("uses the first prompt of a steered fresh side run but excludes history before a real fresh run", () => {
    using f = setup();
    const { db, q, add } = f;
    prepareKnowledgeQueryIndexes(db);
    db.exec(`INSERT INTO ${runs} VALUES ('thread','{"id":"earlier","ordinal":1}'),('thread','{"id":"side","ordinal":2,"freshContext":true,"userMessageId":"steer"}');
 INSERT INTO ${attempts} VALUES('thread','first','earlier','n1','p',null,'completed','{"nativeThreadId":"s"}')`);
    add("history", 1, "user_message", { node: "n1", run: "earlier" });
    add("early-steer", 1, "user_message", {
      run: "side",
      status: "failed",
      body: { inputIntent: "steer" },
    });
    const sidePrompt = (body: object) =>
      add("task", 2, "user_message", { run: "side", status: "failed", body });
    sidePrompt({ inputIntent: "turn_start", scheduledTaskId: "daily" });
    add("steer", 3, "user_message", {
      run: "side",
      status: "failed",
      body: { inputIntent: "steer" },
    });
    add("prompt", 4);
    const before = q.capture(tool);
    expect(q.build(before).query).toBe("history\n\nprompt");
    add("z-tie", 2, "user_message", {
      run: "side",
      status: "failed",
      body: { inputIntent: "turn_start" },
    });
    expect(q.build(q.capture(tool)).query).toBe("history\n\nprompt");
    db.exec(`DELETE FROM ${items} WHERE turn_item_id='z-tie'`);
    sidePrompt({ inputIntent: "queued_turn", scheduledTaskId: "daily" });
    expect(q.build(q.capture(tool)).query).toBe("history\n\nprompt");
    sidePrompt({ inputIntent: "steer", scheduledTaskId: "daily" });
    expect(q.build(q.capture(tool)).query).toBe("prompt");
    sidePrompt({ inputIntent: "turn_start" });
    expect(q.build(q.capture(tool)).query).toBe("prompt");
    expect(q.build(before).query).toBe("history\n\nprompt");
  });
  it("seeds a monotonic clear floor surviving serving-log pruning and process restart", () => {
    using f = setup();
    const { db, add } = f;
    const state = new ServingState(db);
    db.exec(`INSERT INTO moments(harness,session,kind,source,received_at,status)
 VALUES ('codex','s','session_start','clear',2,'ok'),('codex','s','session_start','compact',7,'ok')`);
    add("removed", 1);
    add("kept", 2000);
    using dir = NodeFS.mkdtempDisposableSync("floor-test-");
    const file = dir.path + "/contextmd-index.sqlite";
    {
      using index = new NodeSqlite.DatabaseSync(file);
      initClearFloors(index, db);
      recordClear(index, "codex", "s", 1);
      expect(state.pruneOld(16 * 86400)).toBe(2);
    }
    using index = new NodeSqlite.DatabaseSync(file);
    initClearFloors(index, db);
    const q = new KnowledgeQuery(db, index);
    const snap = q.capture(tool);
    expect(snap).toMatchObject({ clear_floor_ms: 2000 });
    recordClear(index, "codex", "s", 3);
    expect(q.build(snap).query).toBe("kept");
    expect(q.build(q.capture(tool)).query_status).toBe("no_window");
  });
  it("takes only completed messages, re-reading edits and streaming completion on each build", () => {
    using f = setup();
    const { q, add, db } = f;
    const statuses = [
      "idle",
      "pending",
      "running",
      "waiting",
      "failed",
      "cancelled",
      "interrupted",
      "completed",
      "unknown",
    ];
    for (const [i, status] of statuses.entries()) {
      add(status, i, "user_message", { status });
      add("reply-" + status, 20 + i, "assistant_message", { status });
    }
    const snap = q.capture(tool);
    expect(q.build(snap).query).toBe("completed\n\nreply-completed");
    add("reply-running", 22, "assistant_message");
    add("idle", 0);
    expect(q.build(snap).query).toBe("idle\n\ncompleted\n\nreply-running\n\nreply-completed");
    add("idle", 0, "user_message", { text: "<instructions>" });
    add("pending", 1, "user_message", { body: { textOmitted: true } });
    add("failed", 4, "user_message", { time: null });
    db.exec(`UPDATE ${items} SET payload_json='broken' WHERE turn_item_id='reply-running'`);
    expect(q.build(snap)).toEqual({
      query_status: "partial",
      query: "completed\n\nreply-completed",
    });
    let tick = 0;
    expect(new KnowledgeQuery(db, db, () => (tick += 51)).build(snap)).toEqual({
      query_status: "partial",
      query: null,
    });
  });
  it("pages past empty heads and 400 short tail rows, ordering same-ms ties by code point", () => {
    using f = setup();
    const { q, add } = f;
    for (let i = 0; i < 101; i++) add("empty" + i, i, "user_message", { text: "keep-warm ping" });
    add("😀", 102, "user_message", { text: "goal" });
    add("\uE000", 102, "assistant_message", { text: "🧭".repeat(1600) });
    for (let i = 103; i < 703; i++) add("item" + i, i, "assistant_message", { text: "z" });
    const snapshot = q.capture(tool);
    const result = q.build(snapshot);
    let elapsed = 0;
    const slow = new KnowledgeQuery(f.db, f.db, () => elapsed++);
    expect(slow.capture(tool)).toEqual({ query_status: "partial", query: null });
    expect(slow.build(snapshot)).toEqual({ query_status: "partial", query: null });
    expect(result.query).toBe(
      "🧭".repeat(995) + "\n[…]\n" + "🧭".repeat(194) + "\n\ngoal" + "\n\nz".repeat(600),
    );
  });
});

it("matches Python 3.11 extract and clean before any code-point slicing", () => {
  for (const [raw, expected] of [
    [
      "\x85<USER_REQUEST>Zażółć 👀😀 Łódź 王ß \u0345abcde12\u1c89\x1cKİıſX12 [assistant-quote-٣]</USER_REQUEST>\n",
      "Zażółć 👀😀 Łódź 王ß \u0345[id]\u1c89\x1c[id]",
    ],
    ["a\u0345abcde12\u0345b🪴👽<t3_context\u0345x", "a\u0345[id]\u0345b🪴👽"],
    ["éé\u1c89a@b.İſ\x85bearer\x1cP00\r\n\ufeff", "éé\u1c89[email]\x85[redacted]\r\n\ufeff"],
    ["A<SKİLL>👀\n👽\r\n</skill>B\n\nProvider context handoff. hide", "A B"],
    [
      "👀\n[T3 Code: not the user]\x1c[From thread example]\x85hey\u2028[T3 Code: yes]\n",
      "👀\nhey\u2028[T3 Code: yes]",
    ],
    ["ß\u1c89a@b.İſ\ufeff xoxp-hmm\n", "ß\u1c89[email]\ufeff [redacted]"],
  ] as const)
    expect(messageText(raw)).toBe(expected);
});

// Optional local inputs: raw AO intervention/event rows by id and independent
// projection samples. Compare ids and digests only so failures cannot print text.
const scratch = process.env.CONTEXTMD_REPLAY;
const ao = process.env.CONTEXTMD_AO_DEV;
const projection = process.env.CONTEXTMD_AO_PROJECTION;
const digest = (s: string) => NodeCrypto.createHash("sha256").update(s).digest("hex");
interface NativeRow {
  id: string | number;
  status: string;
  text: string;
}
if (scratch && ao)
  it("rebuilds each frozen dev context from the corresponding native AO messages", () => {
    const native = JSON.parse(NodeFS.readFileSync(ao, "utf8")) as NativeRow[];
    const byId = new Map(native.map((row) => [String(row.id), row]));
    const read = (name: string) =>
      JSON.parse(
        NodeFS.readFileSync(NodePath.join(scratch, "w4_observer_search", name), "utf8"),
      ) as {
        context_sources: { ref: string | number }[];
        gold_doc_ids: string[];
        context_sha256: string;
        source_group?: string;
      }[];
    const rows = [
      ...read("w4_dev.json").filter((r) => r.gold_doc_ids.length),
      ...read("w4_clean_negatives_dev.json"),
    ];
    expect(rows).toHaveLength(103);
    const nativeDigests = [];
    for (const row of rows) {
      const texts = row.context_sources.map(({ ref }) => {
        const source = byId.get(String(ref));
        expect(source?.status).toBe("ok");
        return messageText(source!.text);
      });
      const raw = digest(goalPlusLatest(texts[0]!, texts));
      nativeDigests.push(raw);
      // The supplementary missed-knowledge export masks numeric IDs and URLs
      // before cropping. An organic row even uses the same native prompt
      // without that mask. Never apply this fixture convention to live queries.
      if (row.source_group === "missed_knowledge") {
        const exported = texts.map((text) =>
          text.replace(/\b[0-9]{12,}\b/gu, "[id]").replace(/https?:\/\/\S+/gu, "[url]"),
        );
        expect(digest(goalPlusLatest(exported[0]!, exported))).toBe(row.context_sha256);
      } else expect(raw).toBe(row.context_sha256);
    }
    // Independent Python 3.11 W4 extract -> clean -> goal-plus-latest oracle
    // over all 513 native sources, in dev then control order, BEFORE export masks.
    expect(digest(nativeDigests.join("\n"))).toBe(
      "042a48ba728854a745e8ee8f51a7eb250e6f53e9ef5218fd949e94d86e6f5dbc",
    );
  });
if (projection)
  it("compares eligible projection messages with AO by native id", () => {
    const rows = JSON.parse(NodeFS.readFileSync(projection, "utf8")) as {
      native: NativeRow;
      projection: NativeRow;
    }[];
    expect(rows.length).toBeGreaterThan(0);
    const normalized = (row: NativeRow, status: string) => {
      const text = row.status === status ? messageText(row.text) : "";
      return text ? [[row.id, digest(text)]] : [];
    };
    expect(rows.flatMap((r) => normalized(r.projection, "completed"))).toEqual(
      rows.flatMap((r) => normalized(r.native, "ok")),
    );
  });
