// oxlint-disable effecttsgo/node-builtin-import -- Disposable SQLite and disk fixtures for backup privacy.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import { expect, it } from "@effect/vitest";
import { ingestSanitizedExport, ObsSink } from "./ObsSink.ts";

const moment = {
  obs_id: "one",
  source_kind: "hook",
  host: "host",
  harness: "cli",
  session_id: "s",
  epoch: 7,
  kind: "user_message",
  mode: "serve",
  holdout: 0,
  received_at: 1,
  exclusive_cutoff_ts: 1,
  exclusive_cutoff_ordinal: 1,
};
const built = {
  query_builder_version: "1",
  query_hash: "q",
  query_chars: 1,
  snapshot_fingerprint: "fp",
  embedder_id: "e",
  dense_degraded: 0,
  k: 3,
  matched_source: "lexical_window",
  cand_codec: "packed-v1",
  cand_count: 1,
  cand_blob: Buffer.alloc(10),
};
const ok = { ...moment, ...built, query_status: "ok" };
const doc = { wire_id: "doc", canonical_id: "library/doc.md", blob_sha: "A" };
const snapshot = Buffer.from(JSON.stringify({ docs: [doc] }));
const owner = { runId: "r", attemptId: "a", providerTurnId: "t" };
const read = {
  harness: "cli",
  session: "s",
  epoch: 7,
  kind: "shell_full",
  momentId: 8,
  path: "/doc",
  readAt: 10,
  toolUseId: null,
  ...owner,
};
const pending = { ...read, toolUseId: "u" };
const lookup = () => doc;

it("admits only the three disjoint moment shapes, including when SQLite would return NULL", () => {
  using sink = new ObsSink(":memory:");
  const db = sink.db;
  expect(db.prepare("PRAGMA busy_timeout").get()?.timeout).toBe(5000);
  db.prepare("INSERT INTO obs_snapshot VALUES('fp',1,?)").run(snapshot);
  const insert = (values: Record<string, NodeSqlite.SQLInputValue>) => {
    const fields = Object.keys(values);
    db.prepare(
      `INSERT INTO obs_moment (${fields.join(",")}) VALUES (${fields.map(() => "?").join(",")})`,
    ).run(...Object.values(values));
    db.exec("DELETE FROM obs_moment");
  };
  for (const status of ["ok", "partial"]) {
    const valid = { ...ok, query_status: status };
    insert(valid);
    for (const key of Object.keys(built))
      expect(() => insert({ ...valid, [key]: null })).toThrow(/CHECK/);
    expect(() => insert({ ...valid, cancel_reason: "reply_write_failed" })).toThrow(/CHECK/);
  }
  for (const cancel_reason of [
    "reply_write_failed",
    "pre_return_timeout",
    "pre_return_error",
    "tool_failure_drop",
    "slot_expired",
    "slot_replaced",
  ]) {
    const valid = { ...moment, cancel_reason };
    insert(valid);
    for (const invalid of [
      { query_status: "no_current" },
      { snapshot_fingerprint: "fp" },
      { cand_blob: Buffer.alloc(0) },
      { query_hash: "q" },
    ]) {
      expect(() => insert({ ...valid, ...invalid })).toThrow(/CHECK/);
    }
  }
  for (const query_status of ["no_window", "no_current", "build_failed", "partial"]) {
    const valid = { ...moment, query_status, query_builder_version: "1" };
    insert(valid);
    for (const invalid of [
      { query_builder_version: null },
      { snapshot_fingerprint: "fp" },
      { cand_blob: Buffer.alloc(0) },
      { query_hash: "q" },
      { cancel_reason: "slot_replaced" },
    ]) {
      expect(() => insert({ ...valid, ...invalid })).toThrow(/CHECK/);
    }
  }
  for (const invalid of [
    moment,
    { ...moment, query_builder_version: "1" },
    { ...moment, cancel_reason: "unknown" },
    { ...moment, query_status: "unknown", query_builder_version: "1" },
    { ...ok, query_status: null },
    { ...ok, cand_blob: Buffer.alloc(601) },
    { ...ok, cand_codec: "packed-v2" },
  ]) {
    expect(() => insert(invalid)).toThrow(/CHECK/);
  }
});

it("upgrades the partial check without losing linked observations", () => {
  using tmp = NodeFS.mkdtempDisposableSync("obs-");
  const file = NodePath.join(tmp.path, "obs.sqlite");
  const partial = {
    ...moment,
    obs_id: "timeout",
    query_builder_version: "1",
    query_status: "partial",
  };
  {
    using first = new ObsSink(file);
    const sql = String(
      first.db.prepare("SELECT sql FROM sqlite_schema WHERE name='obs_moment'").get()?.sql,
    );
    first.db.exec(
      "DROP TABLE obs_moment; " + sql.replace("'build_failed','partial'", "'build_failed'"),
    );
    first.insertMoment(ok, snapshot);
    first.createCarry("one", 10, 2, 1, "doc", "12", true, 7, 1);
    first.insertMoment(partial);
    expect(first.counters.get("obs_error")).toBe(1);
  }
  using next = new ObsSink(file);
  next.insertMoment(partial);
  expect(next.db.prepare("SELECT query_status FROM obs_moment ORDER BY obs_id").all()).toEqual([
    { query_status: "ok" },
    { query_status: "partial" },
  ]);
  expect(next.db.prepare("PRAGMA foreign_keys").get()?.foreign_keys).toBe(1);
  expect(
    next.db.prepare("SELECT obs_id FROM obs_carry JOIN obs_delivery USING(obs_id)").all(),
  ).toEqual([{ obs_id: "one" }]);
  next.db.exec("DELETE FROM obs_moment");
  expect(
    next.db.prepare("SELECT 1 FROM obs_carry UNION ALL SELECT 1 FROM obs_delivery").get(),
  ).toBeUndefined();
});

it("settles only the original observation across release, retry and compaction; no credit until after settlement", () => {
  using sink = new ObsSink(":memory:", lookup);
  sink.insertMoment(ok, snapshot);
  sink.attach("one", 1, 7);
  sink.createCarry("one", 10, 2, 1, "doc", "12", true, 7, 1);
  sink.reserveCarry(10, 2, 4, 3, "x", 7, 2);
  sink.settle(3, "doc", "released", 3);
  const carry = () => sink.db.prepare("SELECT * FROM obs_carry").get();
  expect(carry()).toMatchObject({
    state: "waiting",
    attempts: 1,
    print_delivery: null,
    delivery_epoch: null,
    settled_at: null,
  });
  sink.reserveCarry(10, 2, 6, 5, "y", 8, 4);
  sink.settle(3, "doc", "settled", 4);
  expect(carry()).toMatchObject({ state: "reserved", delivery_epoch: 8 });
  sink.read({ ...read, readAt: 4, epoch: 8 });
  sink.settle(5, "doc", "settled", 5);
  sink.endCarry(10, 2, "expired", 6);
  sink.settle(5, "doc", "released", 7);
  expect(carry()).toMatchObject({
    state: "printed",
    attempts: 2,
    origin_epoch: 7,
    delivery_epoch: 8,
    print_delivery: "y",
    settled_at: 5,
  });
  expect(sink.db.prepare("SELECT * FROM obs_delivery").get()).toMatchObject({
    obs_id: "one",
    canonical_id: doc.canonical_id,
    settlement_state: "settled",
    via_carry: 1,
    updated_at: 5,
  });
  sink.read({ ...read, readAt: 5, epoch: 8 });
  sink.read({ ...read, readAt: 6 });
  sink.read({ ...read, readAt: 7, epoch: 8 });
  expect(
    sink.db
      .prepare("SELECT read_kind,attributed_obs_id,delay_s FROM obs_read ORDER BY read_at")
      .all(),
  ).toEqual([
    ...Array.from({ length: 3 }, () => ({
      read_kind: "organic",
      attributed_obs_id: null,
      delay_s: null,
    })),
    { read_kind: "post_injection", attributed_obs_id: "one", delay_s: 2 },
  ]);
  expect(sink.counters.size).toBe(0);
});

it("does not reserve, release or settle another origin under a reused carry id", () => {
  using sink = new ObsSink(":memory:");
  for (const id of [1, 2]) {
    sink.insertMoment({ ...ok, obs_id: String(id) }, snapshot);
    sink.createCarry(String(id), 10, id, id, "doc", "12", true, 7, 1);
  }
  const states = () =>
    sink.db
      .prepare("SELECT state FROM obs_carry ORDER BY origin_candidate_id")
      .all()
      .map((row) => row.state);
  sink.reserveCarry(10, 1, 4, 3, "x", 7, 2);
  expect(states()).toEqual(["reserved", "waiting"]);
  sink.reserveCarry(10, 2, 6, 5, "y", 7, 3);
  sink.settle(3, "doc", "released", 4);
  expect(states()).toEqual(["waiting", "reserved"]);
  sink.reserveCarry(10, 1, 8, 7, "z", 7, 5);
  sink.settle(5, "doc", "settled", 6);
  expect(states()).toEqual(["reserved", "printed"]);
});

it("retains terminal carry outcomes against late reserve, release and duplicate end events", () => {
  using sink = new ObsSink(":memory:");
  for (const [i, state] of (["superseded", "expired", "cut_budget"] as const).entries()) {
    sink.insertMoment({ ...ok, obs_id: state }, snapshot);
    sink.createCarry(state, i, 2, 1, "doc", "12", false, 7, 1);
    sink.reserveCarry(i, 2, 2, 3, "x", 7, 2);
    sink.settle(3, "doc", "expired", 3);
    sink.endCarry(i, 2, state, 4);
    sink.endCarry(i, 2, "superseded", 5);
    sink.reserveCarry(i, 2, 2, 3, "x", 7, 6);
    expect(sink.db.prepare("SELECT * FROM obs_carry WHERE carry_id=?").get(i)).toMatchObject({
      state,
      attempts: 1,
      updated_at: 4,
    });
    expect(sink.db.prepare("SELECT * FROM obs_delivery WHERE obs_id=?").get(state)).toMatchObject({
      delivery_form: state === "cut_budget" ? "cut_budget" : "inline",
      settlement_state: state === "cut_budget" ? null : state,
      updated_at: 4,
    });
  }
});

it("credits the latest settled direct delivery of the captured blob in its delivery epoch with deterministic ties", () => {
  using sink = new ObsSink(":memory:", lookup, undefined, undefined, "host");
  for (const [momentId, [obs_id, at, host, sha]] of (
    [
      ["older", 1, "host", "A"],
      ["b", 2, "host", "A"],
      ["a", 2, "host", "A"],
      ["wrong", 3, "host", "B"],
      ["foreign", 4, "elsewhere", "A"],
    ] as const
  ).entries()) {
    sink.insertMoment(
      { ...ok, obs_id, host, snapshot_fingerprint: sha },
      Buffer.from(JSON.stringify({ docs: [{ ...doc, blob_sha: sha }] })),
    );
    sink.attach(obs_id, momentId, 8);
    sink.delivery(obs_id, "doc", "inline", 0);
    sink.settle(momentId, "doc", "settled", at);
    sink.settle(momentId, "doc", "expired", 12);
  }
  sink.read({ ...read, epoch: 8 });
  expect(sink.db.prepare("SELECT * FROM obs_read").get()).toMatchObject({
    attributed_obs_id: "a",
    delay_s: 8,
  });
});

it("settles surviving voice deliveries by id, dedupes filtered entries and expires only unsent matches", () => {
  using sink = new ObsSink(":memory:");
  for (const obs_id of ["first", "second"]) {
    sink.insertMoment({ ...ok, source_kind: "voice", obs_id }, snapshot);
    sink.delivery(obs_id, "doc", "inline", 1);
    sink.delivery(obs_id, "agentsmd-test", "pointer", 1);
  }
  sink.voice("first", ["doc"], 2);
  sink.voice("first", [], 3, true);
  sink.voice("second", [], 4, true);
  expect(
    sink.db
      .prepare(
        "SELECT settlement_state,delivery_form FROM obs_delivery ORDER BY obs_id,canonical_id",
      )
      .all(),
  ).toEqual([
    { settlement_state: null, delivery_form: "deduped" },
    { settlement_state: "settled", delivery_form: "inline" },
    { settlement_state: "expired", delivery_form: "pointer" },
    { settlement_state: "expired", delivery_form: "inline" },
  ]);
});

it("freezes read-time versions durably and never promotes late, rejected, foreign or mismatched proofs", () => {
  using tmp = NodeFS.mkdtempDisposableSync(NodePath.join(process.cwd(), "read-proof-"));
  const file = NodePath.join(tmp.path, "obs.sqlite");
  {
    using initial = new ObsSink(file, lookup);
    initial.read(pending);
    expect(initial.db.prepare("SELECT 1 FROM obs_read").get()).toBeUndefined();
  }
  using sink = new ObsSink(file, () => ({ ...doc, blob_sha: "B" }));
  const prove = (now: number, valid: boolean | null) =>
    sink.proof("cli", "s", "u", now, valid, owner);
  sink.proof("cli", "s", "u", 20, true, { ...owner, attemptId: "x" });
  sink.proof("cli", "other", "u", 20, true, owner);
  prove(21, null);
  expect(sink.db.prepare("SELECT * FROM obs_read_pending").get()).toMatchObject({ blob_sha: "A" });
  prove(69, true);
  sink.read({ ...pending, readAt: 70 });
  prove(131, true);
  sink.read({ ...pending, readAt: 132 });
  prove(133, false);
  sink.read({ ...pending, readAt: 134 });
  sink.expireReads(195);
  sink.insertMoment({ ...ok, moment_id: 123 }, snapshot);
  sink.read({ ...pending, readAt: 196, momentId: 123, epoch: 9 });
  prove(197, true);
  expect(sink.db.prepare("SELECT 1 FROM obs_read_pending").get()).toBeUndefined();
  expect(sink.db.prepare("SELECT read_at,blob_sha,verified_by FROM obs_read").all()).toEqual([
    { read_at: 10, blob_sha: "A", verified_by: "exit_code" },
  ]);
  expect(Object.fromEntries(sink.counters)).toEqual({
    read_expired: 2,
    read_rejected: 1,
    read_inconsistent: 1,
  });
});

it("merges whole committed reads in total evidence order under every arrival permutation and replay", () => {
  let current = doc;
  using sink = new ObsSink(":memory:", () => current);
  const stable = {
    ...read,
    toolUseId: null as string | null,
    momentId: 1 as number | null,
    capturedAt: 11,
    ...doc,
  };
  const publish = (e: typeof stable) => {
    current = e;
    sink.read(e);
    if (e.toolUseId) sink.proof("cli", "s", e.toolUseId, 11, true, owner);
  };
  const checked = { ...stable, toolUseId: "u" };
  const partial = { ...stable, kind: "shell_partial", blob_sha: "0", capturedAt: 10, epoch: 6 };
  const losers = [
    partial,
    { ...stable, capturedAt: 12 },
    { ...stable, blob_sha: "B" },
    checked,
    { ...stable, epoch: 8 },
    { ...stable, canonical_id: "z" },
    { ...stable, momentId: 2 },
    { ...stable, momentId: null },
  ];
  for (const loser of losers) {
    const rows = [stable, partial, loser];
    for (const [a, b, c] of [
      [0, 1, 2],
      [0, 2, 1],
      [1, 0, 2],
      [1, 2, 0],
      [2, 0, 1],
      [2, 1, 0],
    ] as const) {
      sink.db.exec("DELETE FROM obs_read");
      for (const i of [a, b, c, c, a, b]) publish(rows[i]!);
      expect(sink.db.prepare("SELECT * FROM obs_read").get()).toMatchObject({
        blob_sha: "A",
        canonical_id: doc.canonical_id,
        full_read: 1,
        read_moment_id: 1,
        epoch: 7,
        verified_by: "immediate",
        captured_at: 11,
      });
    }
  }
  expect(sink.counters.get("read_epoch_collision")).toBeGreaterThan(0);
  expect(sink.counters.has("obs_error")).toBe(false);
});

it("reconciles competing pending reads as whole evidence tuples before proof in either order", () => {
  const best = { ...pending, ...doc, epoch: 2, momentId: 2, capturedAt: 12 };
  for (const worse of [
    { ...best, kind: "shell_partial", epoch: 1, momentId: 1, capturedAt: 11 },
    { ...best, capturedAt: 13 },
    { ...best, blob_sha: "B" },
    { ...best, epoch: 3 },
    { ...best, canonical_id: "z" },
    { ...best, momentId: 3 },
  ]) {
    const other = { ...worse, runId: "other", attemptId: "other", providerTurnId: "other" };
    for (const order of [
      [best, other],
      [other, best],
    ]) {
      let current = doc;
      using sink = new ObsSink(":memory:", () => current);
      for (const item of order) {
        current = item;
        sink.read(item);
      }
      expect(sink.counters.get("read_epoch_collision") ?? 0).toBe(
        worse.epoch === best.epoch ? 0 : 1,
      );
      sink.proof("cli", "s", "u", 13, true, other);
      expect(sink.db.prepare("SELECT 1 FROM obs_read").get()).toBeUndefined();
      sink.proof("cli", "s", "u", 14, true, owner, [
        { path: "/doc", kind: "shell_full", epoch: 2, moment_id: 2, read_at: 10 },
      ]);
      expect(sink.db.prepare("SELECT * FROM obs_read").get()).toMatchObject({
        full_read: 1,
        captured_at: 12,
        blob_sha: "A",
        epoch: 2,
        canonical_id: doc.canonical_id,
        read_moment_id: 2,
      });
    }
  }
});

it("retains a full pending read against partial siblings and validates the captured evidence at proof", () => {
  for (const kinds of [
    ["shell_partial", "shell_full"],
    ["shell_full", "shell_partial"],
  ]) {
    let current = doc;
    using sink = new ObsSink(":memory:", () => current);
    for (const kind of kinds) {
      current = { ...doc, blob_sha: kind };
      sink.read({ ...pending, kind });
    }
    sink.proof(
      "cli",
      "s",
      "u",
      70,
      true,
      owner,
      kinds.map((kind) => ({ kind, epoch: 7, path: "/doc", read_at: 10, moment_id: 8 })),
    );
    expect(sink.db.prepare("SELECT * FROM obs_read").get()).toMatchObject({
      blob_sha: "shell_full",
      full_read: 1,
    });
    sink.read({ ...pending, readAt: 80 });
    sink.proof("cli", "s", "u", 90, true, owner, [
      { kind: "shell_full", epoch: 8, path: "/doc", read_at: 80, moment_id: 8 },
    ]);
    expect(sink.counters.get("read_inconsistent")).toBe(1);
    expect(sink.db.prepare("SELECT 1 FROM obs_read WHERE read_at=80").get()).toBeUndefined();
  }
});

it("exports only a vacuumed private copy with no pending rows, journals or pending-only bytes", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(NodePath.join(process.cwd(), "export-"));
  const directory = NodePath.join(tmp.path, "obs-export");
  using sink = new ObsSink(NodePath.join(tmp.path, "obs.sqlite"), lookup);
  const toolUseId = "pending-only-tool-293047562";
  const path = "/pending-only-path-9304852";
  sink.read({ ...pending, path, toolUseId });
  sink.read(read);
  const file = await sink.export(directory, "host", "20270108");
  expect(NodeFS.readdirSync(directory)).toEqual(["host-20270108.sqlite"]);
  const bytes = NodeFS.readFileSync(file);
  for (const sentinel of [toolUseId, path, "obs_read_pending"])
    expect(bytes.includes(sentinel)).toBe(false);
  using copy = new NodeSqlite.DatabaseSync(file, { readOnly: true });
  expect(copy.prepare("PRAGMA journal_mode").get()?.journal_mode).toBe("delete");
  expect(copy.prepare("SELECT * FROM obs_read").get()?.path).toBe("/doc");
  expect(
    copy.prepare("SELECT 1 FROM sqlite_schema WHERE name='obs_read_pending'").get(),
  ).toBeUndefined();
  expect(sink.db.prepare("SELECT * FROM obs_read_pending").get()?.path).toBe(path);
  sink.insertMoment({ ...ok, obs_id: toolUseId }, snapshot);
  await expect(sink.export(directory, "host", "20270109")).rejects.toThrow("Unsafe");
  expect(NodeFS.readdirSync(directory)).toHaveLength(1);
});

it("ages rows and their orphan snapshots independently of pressure and vacuums only 256 free pages", () => {
  using sink = new ObsSink(":memory:", lookup, 300000);
  sink.insertMoment(ok, snapshot);
  sink.delivery("one", "doc", "inline", 1);
  sink.read(read);
  const now = 14 * 86400 + 11;
  sink.insertMoment(
    { ...ok, obs_id: "last", snapshot_fingerprint: "last", received_at: now },
    snapshot,
  );
  sink.db.exec(
    "INSERT INTO obs_snapshot VALUES('orphan',1,zeroblob(4000000)); DELETE FROM obs_snapshot WHERE snapshot_fingerprint='orphan'",
  );
  const free = () => Number(sink.db.prepare("PRAGMA freelist_count").get()?.freelist_count);
  expect(sink.db.prepare("PRAGMA auto_vacuum").get()?.auto_vacuum).toBe(2);
  expect(sink.liveBytes()).toBeLessThan(300000);
  const before = free();
  expect(before).toBeGreaterThan(256);
  sink.prune(now);
  expect(before - free()).toBe(256);
  expect(sink.counters.has("size_pruned")).toBe(false);
  expect(sink.db.prepare("SELECT 1 FROM obs_read").get()).toBeUndefined();
  expect(sink.db.prepare("SELECT 1 FROM obs_delivery").get()).toBeUndefined();
  expect(sink.db.prepare("SELECT obs_id FROM obs_moment").all()).toEqual([{ obs_id: "last" }]);
  expect(sink.db.prepare("SELECT snapshot_fingerprint FROM obs_snapshot").all()).toEqual([
    { snapshot_fingerprint: "last" },
  ]);
});

it("signals another cleanup tick until age backlogs drain independently of the size limit", () => {
  using sink = new ObsSink(":memory:", lookup);
  const now = 14 * 86400 + 600;
  for (let i = 0; i < 513; i++) {
    if (i < 257) sink.insertMoment({ ...ok, obs_id: String(i), received_at: i }, snapshot);
    sink.read({ ...read, readAt: i });
  }
  sink.insertMoment({ ...ok, obs_id: "current", received_at: 600 }, snapshot);
  const counts = () =>
    sink.db
      .prepare(
        "SELECT (SELECT count(*) FROM obs_read) reads,(SELECT count(*) FROM obs_moment) moments",
      )
      .get();
  expect(sink.prune(now).backlog).toBe(true);
  expect(counts()).toEqual({ reads: 257, moments: 2 });
  expect(sink.prune(now).backlog).toBe(true);
  expect(counts()).toEqual({ reads: 1, moments: 1 });
  expect(sink.prune(now).backlog).toBe(false);
  expect(counts()).toEqual({ reads: 0, moments: 1 });
  expect(sink.counters.has("size_pruned")).toBe(false);
});

it("reports pre-tool sampling coverage separately across UTC midnight", () => {
  using sink = new ObsSink(":memory:", lookup, 1000000);
  sink.prune(86399);
  expect(sink.samplePreTool(1, 0.5, 86399.99)).toBe(false);
  expect(sink.samplePreTool(1, 0.499, 86400)).toBe(true);
  expect(sink.samplePreTool(0.1, 0.3, 86401)).toBe(false);
  expect(sink.prune(86402).dailyCoverage).toEqual([
    { day: "1970-01-01", eligible: 1, sampled_out: 1, coverage: 0 },
    { day: "1970-01-02", eligible: 2, sampled_out: 1, coverage: 0.5 },
  ]);
});

it("preserves an oversized newest snapshot, throttles, and stops on a no-progress batch", () => {
  using sink = new ObsSink(":memory:", lookup, 100000);
  sink.insertMoment(ok, snapshot);
  sink.insertMoment(
    { ...ok, obs_id: "new", received_at: 2, snapshot_fingerprint: "new" },
    Buffer.alloc(500000),
  );
  sink.prune(3);
  expect(sink.db.prepare("SELECT obs_id FROM obs_moment").all()).toEqual([{ obs_id: "new" }]);
  expect(sink.liveBytes()).toBeGreaterThan(100000);
  expect(sink.preToolSample(1)).toBe(0.5);
  sink.insertMoment({ ...ok, obs_id: "later" }, snapshot);
  expect(sink.counters.get("obs_throttled")).toBe(1);
  expect(sink.counters.get("obs_over_cap")).toBe(1);
  using blocked = new ObsSink(":memory:", lookup, 1);
  for (let i = 0; i < 300; i++) blocked.insertMoment({ ...ok, obs_id: String(i) }, snapshot);
  blocked.db.exec(
    "CREATE TRIGGER blocked BEFORE DELETE ON obs_moment BEGIN SELECT RAISE(IGNORE); END;",
  );
  blocked.prune(4);
  expect(blocked.counters.get("size_pruned")).toBe(0);
  expect(blocked.counters.get("obs_over_cap")).toBe(1);
  expect(blocked.db.prepare("SELECT count(*) AS n FROM obs_moment").get()?.n).toBe(300);
});

it("publishes one sanitized nightly export per date rollover and reports projection pressure", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(NodePath.join(process.cwd(), "nightly-"));
  using sink = new ObsSink(NodePath.join(tmp.path, "obs.sqlite"), lookup, 500000, 14, "host");
  sink.insertMoment(ok, snapshot);
  const stats = sink.prune(1);
  expect(stats.projectedBytes).toBeGreaterThan(500000);
  expect(stats.liveBytes).toEqual(sink.liveBytes());
  expect(stats.throttled).toBe(false);
  expect(sink.nightly).toBeUndefined();
  sink.prune(86400);
  await sink.nightly;
  const after = sink.prune(86500);
  expect(after.counters.exported).toBe(1);
  expect(after.counters.export_failed).toBeUndefined();
  expect(NodeFS.readdirSync(NodePath.join(tmp.path, "obs-export"))).toEqual([
    "host-19700102.sqlite",
  ]);
});

it("retries a failed nightly export after a midnight restart without advancing its day", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(NodePath.join(process.cwd(), "nightly-"));
  const file = NodePath.join(tmp.path, "obs.sqlite");
  const directory = NodePath.join(tmp.path, "obs-export");
  const open = () => new ObsSink(file, lookup, undefined, 14, "host");
  {
    using first = open();
    first.insertMoment(ok, snapshot);
    first.prune(86399);
  }
  {
    using next = open();
    NodeFS.writeFileSync(directory, "blocked");
    next.prune(86400);
    await next.nightly;
    expect(next.counters.get("export_failed")).toBe(1);
    NodeFS.unlinkSync(directory);
    next.prune(86401);
    next.prune(86402);
    await next.nightly;
    expect(next.counters.get("exported")).toBe(1);
    expect(next.counters.get("export_failed")).toBe(1);
  }
  using again = open();
  again.prune(86403);
  expect(again.nightly).toBeUndefined();
  expect(NodeFS.readdirSync(directory)).toEqual(["host-19700102.sqlite"]);
});

it("ingests sanitized SQLite files by obs_id and refuses pending data and sidecars", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(NodePath.join(process.cwd(), "ingest-"));
  using sink = new ObsSink(NodePath.join(tmp.path, "obs.sqlite"), lookup);
  sink.insertMoment(ok, snapshot);
  sink.createCarry("one", 10, 2, 1, "doc", "12", true, 7, 1);
  sink.read({ ...read, kind: "shell_partial" });
  sink.read(pending);
  const file = await sink.export(NodePath.join(tmp.path, "obs-export"), "host", "20270108");
  using dest = new NodeSqlite.DatabaseSync(":memory:");
  for (const ext of ["-wal", "-shm", "-journal"]) {
    NodeFS.writeFileSync(file + ext, "journal");
    await expect(ingestSanitizedExport(file, dest)).rejects.toThrow("Unsafe");
    await expect(ingestSanitizedExport(file + ext, dest)).rejects.toThrow("Unsafe");
    NodeFS.unlinkSync(file + ext);
  }
  await ingestSanitizedExport(file, dest);
  await ingestSanitizedExport(file, dest);
  expect(dest.prepare("SELECT obs_id FROM obs_moment").all()).toEqual([{ obs_id: "one" }]);
  expect(dest.prepare("SELECT obs_id FROM obs_delivery").all()).toEqual([{ obs_id: "one" }]);
  expect(dest.prepare("SELECT path FROM obs_read").all()).toEqual([{ path: "/doc" }]);
  expect(
    dest.prepare("SELECT 1 FROM sqlite_schema WHERE name='obs_read_pending'").get(),
  ).toBeUndefined();
  sink.reserveCarry(10, 2, 4, 3, "x", 7, 2);
  sink.settle(3, "doc", "settled", 3);
  sink.read(read);
  await ingestSanitizedExport(await sink.export(NodePath.dirname(file), "host", "20270109"), dest);
  using other = new ObsSink(":memory:");
  other.insertMoment({ ...ok, obs_id: "two", host: "other" }, snapshot);
  other.createCarry("two", 10, 2, 1, "doc", "12", true, 7, 1);
  await ingestSanitizedExport(
    await other.export(NodePath.dirname(file), "other", "20270109"),
    dest,
  );
  await ingestSanitizedExport(file, dest);
  expect(dest.prepare("SELECT obs_id,state FROM obs_carry ORDER BY obs_id").all()).toEqual([
    { obs_id: "one", state: "printed" },
    { obs_id: "two", state: "waiting" },
  ]);
  expect(dest.prepare("SELECT full_read FROM obs_read").get()?.full_read).toBe(1);
  {
    using unsafe = new NodeSqlite.DatabaseSync(file);
    unsafe.exec("CREATE TABLE obs_read_pending (path TEXT)");
  }
  await expect(ingestSanitizedExport(file, dest)).rejects.toThrow("Unsafe");
});
