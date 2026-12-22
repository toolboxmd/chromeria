// oxlint-disable effecttsgo/node-builtin-import -- Synchronous projection and index snapshots use node:sqlite.
import * as NodeCrypto from "node:crypto";
import * as NodePath from "node:path";
import * as NodeFS from "node:fs";
import * as NodeSqlite from "node:sqlite";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import { KnowledgeQuery, initClearFloors, recordClear } from "./KnowledgeQuery.ts";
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
  root: "root",
  turn: "t",
  messageId: "prompt",
} as const;

const items = "orchestration_v2_projection_turn_items";
const attempts = "orchestration_v2_projection_run_attempts";
const turns = "orchestration_v2_projection_provider_turns";
const runs = "orchestration_v2_projection_runs";

function setup() {
  const db = new NodeSqlite.DatabaseSync(":memory:");
  db.exec(`CREATE TABLE ${items}(thread_id,turn_item_id TEXT PRIMARY KEY,run_id,node_id,provider_thread_id,provider_turn_id,type,status,ordinal INTEGER,payload_json);
   CREATE TABLE ${attempts}(thread_id,attempt_id,run_id,root_node_id,provider_thread_id,provider_turn_id,status,payload_json);
   CREATE TABLE ${turns}(thread_id,provider_turn_id,run_attempt_id,provider_thread_id,node_id,payload_json);
   CREATE TABLE ${runs}(thread_id,payload_json);
   CREATE TABLE orchestration_events(aggregate_kind,stream_id,event_type,payload_json);
   INSERT INTO ${attempts} VALUES('thread','a','r','root','p','t','running','{"nativeThreadId":"s"}');
   INSERT INTO ${turns} VALUES ('thread','t','a','p','root','{}');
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
      options.node ?? "root",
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

describe("W4 hook snapshots", () => {
  it("consumes the confirmed input even on a failed capture, never the previous prompt", () => {
    using f = setup();
    const { q, add } = f;
    add("prompt", 1);
    const steer = { ...dispatch, kind: "steer", messageId: "steer" } as const;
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
  it("isolates restarted attempts within a run even on a shared provider thread with reused tool ids", () => {
    using f = setup();
    const { db, q, add } = f;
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
    add("prompt", 1);
    db.exec(
      `INSERT INTO ${attempts} VALUES ('thread','z','r','root','p','u','completed','{"nativeThreadId":"other"}')`,
    );
    q.register(dispatch);
    expect(q.capture(user)).toMatchObject({ query_status: "no_current" });
    db.exec(`DELETE FROM ${attempts} WHERE attempt_id='z';
 INSERT INTO orchestration_events VALUES ('thread','thread','run-attempt.updated','{"id":"a","nativeThreadId":"original"}')`);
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
    db.exec(`INSERT INTO ${runs} VALUES ('thread','{"id":"earlier","ordinal":1}'),('thread','{"id":"side","ordinal":2,"freshContext":true,"userMessageId":"steer"}');
 INSERT INTO ${attempts} VALUES('thread','first','earlier','n1','p',null,'completed','{"nativeThreadId":"s"}')`);
    add("history", 1, "user_message", { node: "n1", run: "earlier" });
    add("task", 2, "user_message", {
      run: "side",
      status: "failed",
      body: { scheduledTaskId: "daily" },
    });
    add("steer", 3, "user_message", { run: "side", status: "failed" });
    add("prompt", 4);
    const before = q.capture(tool);
    expect(q.build(before).query).toBe("history\n\nprompt");
    add("task", 2, "user_message", { run: "side", status: "failed" });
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
    const result = q.build(q.capture(tool));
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
        context_sources: { ref: string }[];
        gold_doc_ids: string[];
        context_sha256: string;
      }[];
    const rows = [
      ...read("w4_dev.json").filter((r) => r.gold_doc_ids.length),
      ...read("w4_clean_negatives_dev.json"),
    ];
    expect(rows).toHaveLength(103);
    for (const row of rows) {
      const texts = row.context_sources.map(({ ref }) => {
        const source = byId.get(ref);
        expect(source?.status).toBe("ok");
        return messageText(source!.text);
      });
      expect(digest(goalPlusLatest(texts[0]!, texts))).toBe(row.context_sha256);
    }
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
