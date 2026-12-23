// oxlint-disable effecttsgo/node-builtin-import -- Real inode changes, SQLite and restart durability in a disposable directory.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import { vi } from "vite-plus/test";
import { expect, it } from "@effect/vitest";
import * as NodeCryptoServices from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { load } from "./Store.ts";
import { Embedder } from "./Embedder.ts";
import { contract } from "./Embedder.canaries.ts";
import type { KnowledgeConfig } from "./KnowledgeConfig.ts";
import {
  expansion,
  initialize,
  loadVector,
  loadVectors,
  saveVector,
  transaction,
} from "./KnowledgeDatabase.ts";
import { KnowledgeIndex } from "./KnowledgeIndex.ts";
import { rank, Ranking, postings, type RankedDocument } from "./KnowledgeRanking.ts";
import { knowledgeRecord } from "./KnowledgeRecord.ts";

const id = "bge-m3-cls-v1";
const model = {
  model: "bge-m3",
  url: "https://example.test/v1",
  dims: 1024,
  pooling: "cls",
  query_prefix: "",
  doc_prefix: "",
  max_tokens: 8192,
  timeout_ms: 200,
  canary: id,
};
function config(root: string): KnowledgeConfig {
  return {
    mode: "log",
    index: NodePath.join(root, "contextmd-index.sqlite"),
    sidecar: NodePath.join(root, "sidecar.sqlite"),
    procedures: { source: root, deck_id: "test" },
    k: { user_message: 32, tool_failure: 3, pre_tool: 32, voice: 32 },
    matched_source: "lexical_window",
    section_hint: false,
    embedders: { [id]: model },
    active_embedder: id,
    shadow_embedder: null,
    asks: { allowed_generators: ["a", "b"] },
    policy: null,
    telemetry: {
      path: "",
      max_bytes: 1,
      retention_days: 1,
      pre_tool_sample: 1,
      log_stage2_sample: 0,
    },
    sources: [{ name: "runbook", root, recursive: true }],
  };
}
function sidecar(db: NodeSqlite.DatabaseSync) {
  db.exec(`CREATE TABLE asks(source,rel_path,blob_sha,generator_id,asks_pl_json,asks_en_json,created_at,status);
 CREATE TABLE approved_applies(source,rel_path,blob_sha,applies);`);
  return (generator: string, sha: string, status: string, created: number, text: string) => {
    db.prepare("INSERT INTO asks VALUES ('runbook','one.md',?,?,?,'[]',?,?)").run(
      sha,
      generator,
      text,
      created,
      status,
    );
  };
}
it("filters status and generator in SQL before decoding, prioritizing exact then time and list order", () => {
  using db = new NodeSqlite.DatabaseSync(":memory:");
  const insert = sidecar(db);
  const doc = { source: "runbook", rel_path: "one.md", blob_sha: "now" };
  const lookup = () => expansion(db, doc, ["a", "b"]);
  for (const sha of ["now", "old"]) {
    insert("a", sha, "candidate", 99, "invalid");
    insert("b", sha, "rejected", 99, "invalid");
    insert("c", sha, "promoted", 99, "invalid");
  }
  expect(lookup().asks_source).toBe("none");
  insert("a", "older", "promoted", 1, '["old"]');
  insert("b", "old2", "promoted", 2, '["latest"]');
  expect(lookup()).toMatchObject({ asks_source: "path_stale", asks: ["latest"] });
  insert("a", "old2", "seed_v1_audited", 2, '["first"]');
  expect(lookup().asks).toEqual(["first"]);
  insert("b", "now", "promoted", 0, '["exact"]');
  expect(lookup()).toMatchObject({ asks_source: "exact", asks: ["exact"] });
  insert("a", "now", "promoted", -1, '["winner"]');
  expect(lookup().asks).toEqual(["winner"]);
  expect(expansion(db, doc, []).asks_source).toBe("none");
});
it("matches a full rebuild after each edit, delete, rename and reversion and keeps old versions", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(".index-");
  const root = NodeFS.realpathSync(tmp.path);
  const cfg = config(root);
  using incremental = new KnowledgeIndex(cfg, root);
  const results = async (index: KnowledgeIndex) =>
    (await index.shortlist("żółty alpha beta", "voice")).candidates.map((c) => [
      c.id,
      c.score,
      c.matched,
    ]);
  let seed = 1472;
  const random = () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed;
  };
  for (let i = 0; i < 60; i++) {
    const file = NodePath.join(root, (random() % 6) + ".md");
    const other = NodePath.join(root, (random() % 6) + ".md");
    const changes = new Set([file]);
    const op = random() % 5;
    if (op === 0) NodeFS.rmSync(file, { force: true });
    else if (op === 1 && NodeFS.existsSync(file)) {
      NodeFS.renameSync(file, other);
      changes.add(other);
    } else
      NodeFS.writeFileSync(file, op === 2 ? "alpha" : "## heading\n" + "beta żółty ".repeat(i + 1));
    incremental.reconcile(changes);
    using full = new KnowledgeIndex({ ...cfg, index: ":memory:" }, root);
    full.reconcile();
    expect(await results(incremental)).toEqual(await results(full));
  }
  const expected = await results(incremental);
  for (let i = 0; i < 100; i++) expect(await results(incremental)).toEqual(expected);
  expect(
    incremental.db.prepare("SELECT count(*) n FROM record WHERE deleted_at IS NULL").get()?.n,
  ).toBe(expected.length);
  expect(
    incremental.db.prepare("SELECT count(*) n FROM record WHERE deleted_at IS NOT NULL").get()?.n,
  ).toBeGreaterThan(0);
  using restarted = new KnowledgeIndex(cfg, root);
  restarted.reconcile();
  expect(await results(restarted)).toEqual(expected);
});
it("combines only the selected project with global IDF and uses exhaustive damped top two asks", () => {
  const docs = new Map<string, RankedDocument>();
  for (const [name, source, values] of [
    ["one", "library", [0.1, 0.2, 0.9, 0.8]],
    ["two", "project:one", [0.8]],
    ["three", "project:two", []],
  ] as const) {
    const record = knowledgeRecord(source, name + ".md", Buffer.from("sample"))!;
    const dense = { centroid: Float32Array.of(0.4), asks: values.map((x) => Float32Array.of(x)) };
    docs.set(name, {
      record,
      lexical: postings(record, []),
      dense: new Map([[id, dense]]),
      asks_source: "exact",
    });
  }
  const index = new Ranking(docs);
  expect(index.lexical("sample")).toHaveLength(1);
  const rows = rank(index.lexical("sample", "project:one"), id, Float32Array.of(1));
  expect(rows.map((r) => r.id)).toEqual(["one", "two"]);
  expect(rows[0]!.dense).toBeCloseTo(0.625);
  expect(rows[1]!.dense).toBeCloseTo(0.4);
});

it("publishes only canary-verified vectors, reuses text, rejects store identity drift and corrupted dimensions", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(".vectors-");
  const root = NodeFS.realpathSync(tmp.path);
  const cfg = config(root);
  NodeFS.writeFileSync(NodePath.join(root, "one.md"), "alpha");
  NodeFS.writeFileSync(NodePath.join(root, "two.md"), "beta");
  const fixture = contract(id, model)!;
  const create = () =>
    new Embedder(id, model, async (_, body) => {
      const { input } = JSON.parse(body!) as { input: string[] };
      const data = input.map((text, index) => ({
        index,
        embedding: (fixture.canaries.find((c) => c.text === text) ?? fixture.canaries[0]!).vector,
      }));
      return { status: 200, body: JSON.stringify({ data }) };
    });
  using index = new KnowledgeIndex(cfg, root, undefined, create);
  await index.start();
  await index.drain();
  const result = await index.shortlist("alpha", "voice");
  expect(result.dense_degraded).toBe(false);
  expect(result.candidates.map((c) => c.dense)).toEqual([expect.closeTo(1), expect.closeTo(1)]);
  const db = index.db;
  expect(db.prepare("SELECT count(*) n FROM embedding").get()?.n).toBe(2);
  const allKeys = db
    .prepare("SELECT text_sha FROM embedding ORDER BY text_sha")
    .all()
    .map((r) => String(r.text_sha));
  expect(loadVectors(db, id, [], 1024).size).toBe(0);
  expect(loadVectors(db, id, [allKeys[0]!], 1024).get(allKeys[0]!)).toHaveLength(1024);
  const batched = loadVectors(db, id, [...allKeys, "missing"], 1024);
  expect([...batched.keys()].toSorted()).toEqual(allKeys);
  expect(() => saveVector(db, id, "bad", 1792, new Float32Array(1024))).toThrow();
  db.exec("UPDATE embedding SET vec=x'00' WHERE text_sha=(SELECT min(text_sha) FROM embedding)");
  const key = String(db.prepare("SELECT min(text_sha) k FROM embedding").get()?.k);
  expect(loadVector(db, id, key, 1024)).toBeNull();
  expect(loadVectors(db, id, allKeys, 1024).has(key)).toBe(false);
  expect(loadVectors(db, id, allKeys, 1024).size).toBe(1);
  db.exec("UPDATE embedder SET contract_sha='changed'");
  using reopened = new KnowledgeIndex(cfg, root, undefined, create);
  reopened.reconcile();
  expect((await reopened.shortlist("alpha", "voice")).dense_reason).toBe("embedder_contract");
});

it("loads vectors across 500-key chunks without dropping boundary keys or leaking other embedders", () => {
  using db = new NodeSqlite.DatabaseSync(":memory:");
  initialize(db);
  const insertEmbedder = db.prepare("INSERT INTO embedder VALUES(?,?,?,?,?,?,?,?,?,unixepoch())");
  insertEmbedder.run("chunk-emb", "test-model", 2, "cls", "", "", 512, "v1", "sha-chunk");
  insertEmbedder.run("other-emb", "test-model", 2, "cls", "", "", 512, "v1", "sha-other");

  const total = 1005;
  const corruptIndex = 750;
  const keys: string[] = [];
  transaction(db, () => {
    for (let i = 0; i < total; i++) {
      const key = `k-${String(i).padStart(4, "0")}`;
      keys.push(key);
      saveVector(db, "chunk-emb", key, 2, Float32Array.of(i, -i - 0.5));
    }
    saveVector(db, "other-emb", keys[500]!, 2, Float32Array.of(-999, -999));
  });
  db.prepare("UPDATE embedding SET vec=x'00' WHERE embedder_id=? AND text_sha=?").run(
    "chunk-emb",
    keys[corruptIndex]!,
  );

  const loaded = loadVectors(db, "chunk-emb", [...keys, "missing-key"], 2);
  expect(loaded.size).toBe(total - 1);
  expect(loaded.has(keys[corruptIndex]!)).toBe(false);
  expect(loaded.has("missing-key")).toBe(false);
  for (let i = 0; i < total; i++) {
    if (i === corruptIndex) continue;
    const vec = loaded.get(keys[i]!);
    expect(vec).toBeInstanceOf(Float32Array);
    expect(vec![0]).toBe(i);
    expect(vec![1]).toBe(-i - 0.5);
  }
});

it("reopens a replaced sidecar and drops stale approval without dropping the path fallback", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(".sidecar-");
  const root = NodeFS.realpathSync(tmp.path);
  const cfg = config(root);
  const path = NodePath.join(root, "one.md");
  NodeFS.writeFileSync(path, "alpha");
  using index = new KnowledgeIndex(cfg, root);
  index.reconcile();
  const read = async () => (await index.shortlist("bursztyn", "voice")).candidates[0]!;
  const before = await read();
  expect(before.asks_source).toBe("none");
  function replace(status: string) {
    const next = cfg.sidecar + ".new";
    {
      using db = new NodeSqlite.DatabaseSync(next);
      sidecar(db)("a", before.record.blob_sha, status, 100, '["bursztyn"]');
      db.prepare("INSERT INTO approved_applies VALUES('runbook','one.md',?,'reviewed text')").run(
        before.record.blob_sha,
      );
    }
    NodeFS.renameSync(next, cfg.sidecar);
    index.reconcile(new Set());
  }
  replace("promoted");
  expect(await read()).toMatchObject({
    asks_source: "exact",
    record: { reviewed: true, card_applies: "reviewed text" },
  });
  expect((await read()).score).toBeGreaterThan(0);
  const writes = () => index.db.prepare("SELECT total_changes() n").get()?.n;
  const count = writes();
  index.reconcile(new Set());
  expect(writes()).toBe(count);
  NodeFS.writeFileSync(path, "updated content");
  index.reconcile(new Set([path]));
  expect(await read()).toMatchObject({ asks_source: "path_stale", record: { reviewed: false } });
  expect(index.regeneration).toEqual(["runbook/one.md"]);
  {
    using lock = new NodeSqlite.DatabaseSync(cfg.index);
    lock.exec("BEGIN IMMEDIATE");
    expect(() => replace("rejected")).toThrow(/locked/u);
    lock.exec("ROLLBACK");
  }
  expect((await read()).asks_source).toBe("path_stale");
  index.reconcile(new Set());
  expect(await read()).toMatchObject({ asks_source: "none", score: 0 });
});

it("bounds repeated sidecar and reconcile errors until recovery", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(".poll-");
  const root = NodeFS.realpathSync(tmp.path);
  const cfg = { ...config(root), sources: [], active_embedder: "" };
  vi.useFakeTimers();
  try {
    using index = new KnowledgeIndex(cfg, root);
    await index.start();
    NodeFS.symlinkSync(cfg.sidecar, cfg.sidecar);
    vi.advanceTimersByTime(10_000);
    NodeFS.unlinkSync(cfg.sidecar);
    using db = new NodeSqlite.DatabaseSync(cfg.sidecar);
    sidecar(db);
    using lock = new NodeSqlite.DatabaseSync(cfg.index);
    lock.exec("BEGIN IMMEDIATE");
    vi.advanceTimersByTime(10_000);
    expect(index.lint).toEqual(["embedder_contract", "sidecar_error", "reconcile_error"]);
    lock.exec("ROLLBACK");
    vi.advanceTimersByTime(5000);
    expect(index.lint).toEqual(["embedder_contract"]);
  } finally {
    vi.useRealTimers();
  }
});

it("refreshes target aliases without changing the Markdown or mutating old snapshots", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(".target-");
  const root = NodeFS.realpathSync(tmp.path);
  const link = NodePath.join(root, "current");
  NodeFS.writeFileSync(NodePath.join(root, "one.md"), "---\ntarget: current\n---\nalpha");
  using index = new KnowledgeIndex(config(root), root);
  const snapshots = [];
  for (const name of ["first", "second", "third"]) {
    const path = NodePath.join(root, name);
    NodeFS.writeFileSync(path, "");
    NodeFS.rmSync(link, { force: true });
    NodeFS.symlinkSync(path, link);
    index.reconcile(name === "second" ? new Set() : undefined);
    snapshots.push((await index.shortlist("alpha", "voice")).candidates[0]!.record);
    expect(index.db.prepare("SELECT target FROM record").get()?.target).toBe(path);
  }
  expect(snapshots.map((r) => NodePath.basename(r.target!))).toEqual(["first", "second", "third"]);
});

it("keeps overlapping Runbook and project records distinct across incremental walks", async () => {
  using tmp = NodeFS.mkdtempDisposableSync(".overlap-");
  const root = NodeFS.realpathSync(tmp.path);
  const library = NodePath.join(root, "repo/library");
  NodeFS.mkdirSync(library, { recursive: true });
  const file = NodePath.join(library, "deploy.md");
  NodeFS.writeFileSync(file, "alpha");
  using index = new KnowledgeIndex(config(root), root);
  index.setProjects([library]);
  const read = async (value: KnowledgeIndex) => {
    const source = value.db
      .prepare("SELECT source FROM record WHERE source LIKE 'project:%' AND deleted_at IS NULL")
      .get()?.source;
    return (await value.shortlist("alpha", "voice", String(source))).candidates;
  };
  for (const changed of [new Set<string>(), new Set([file]), undefined]) {
    if (changed?.size) NodeFS.writeFileSync(file, "alpha bravo");
    index.reconcile(changed);
    using cold = new KnowledgeIndex({ ...config(root), index: ":memory:" }, root);
    cold.setProjects([library]);
    const expected = await read(cold);
    expect(expected).toHaveLength(2);
    expect(await read(index)).toEqual(expected);
  }
});

it.effect("gives a colliding project wire id Store precedence only in its own scope", () =>
  Effect.gen(function* () {
    using tmp = NodeFS.mkdtempDisposableSync(".scope-");
    const root = NodeFS.realpathSync(tmp.path);
    const library = NodePath.join(root, "promachos/library");
    const project = NodePath.join(root, "repo/library");
    for (const dir of [library, project]) {
      NodeFS.mkdirSync(dir, { recursive: true });
      NodeFS.writeFileSync(
        NodePath.join(dir, "deploy.md"),
        "---\nname: Deploy\napplies: deployment\n---\n" + (dir === project ? "local" : "global"),
      );
    }
    const store = yield* load([{ directory: project, registered: false }, library], new Map()).pipe(
      Effect.provide(Layer.merge(NodeServices.layer, NodeCryptoServices.layer)),
    );
    expect(store.cue.map((e) => e.file)).toEqual([NodePath.join(project, "deploy.md")]);
    using index = new KnowledgeIndex(
      { ...config(root), sources: [{ name: "library", root: library, recursive: false }] },
      root,
    );
    index.setProjects([project]);
    const source = index.db
      .prepare("SELECT source FROM record WHERE source LIKE 'project:%'")
      .get()?.source;
    const read = async (scope?: string) =>
      (await index.shortlist("global", "voice", scope)).candidates.map((c) => [
        c.record.wire_id,
        c.record.file,
      ]);
    expect(yield* Effect.promise(() => read(String(source)))).toEqual([
      ["deploy", store.cue[0]!.file],
    ]);
    for (const scope of [undefined, "project:other"])
      expect(yield* Effect.promise(() => read(scope))).toEqual([
        ["deploy", NodePath.join(library, "deploy.md")],
      ]);
  }),
);

it("skips SQLite write transactions on idle reconcile and keeps resolveRead indexed across edits and deletes", () => {
  using tmp = NodeFS.mkdtempDisposableSync(".idle-reconcile-");
  const root = NodeFS.realpathSync(tmp.path);
  const cfg = config(root);
  const file = NodePath.join(root, "guide.md");
  NodeFS.writeFileSync(file, "alpha");
  using index = new KnowledgeIndex(cfg, root);
  index.reconcile();
  const initial = index.resolveRead(file);
  expect(initial?.file).toBe(file);
  expect(index.resolveRead("guide.md")).toBeNull();

  using execSpy = vi.spyOn(index.db, "exec");
  index.reconcile();
  expect(execSpy).not.toHaveBeenCalled();

  {
    using db = new NodeSqlite.DatabaseSync(cfg.sidecar);
    sidecar(db);
    db.prepare("INSERT INTO approved_applies VALUES('runbook','guide.md',?,'reviewed text')").run(
      initial!.blob_sha,
    );
  }
  index.reconcile();
  expect(execSpy).toHaveBeenCalledWith("BEGIN IMMEDIATE");
  expect(index.resolveRead(file)).toMatchObject({ reviewed: true, card_applies: "reviewed text" });

  execSpy.mockClear();
  index.reconcile();
  expect(execSpy).not.toHaveBeenCalled();
  expect(index.resolveRead(file)).toMatchObject({ reviewed: true, card_applies: "reviewed text" });

  NodeFS.writeFileSync(file, "alpha beta");
  index.reconcile(new Set([file]));
  expect(execSpy).toHaveBeenCalledWith("BEGIN IMMEDIATE");
  expect(index.resolveRead(file)).toMatchObject({ file, reviewed: false });

  NodeFS.rmSync(file);
  index.reconcile(new Set([file]));
  expect(index.resolveRead(file)).toBeNull();
});
