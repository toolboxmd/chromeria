// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-timers -- Background index owns its file watchers and SQLite lifecycle independently of serving.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import { Embedder } from "./Embedder.ts";
import { sha256 } from "./Embedder.canaries.ts";
import { lexicalWindow, redact } from "./KnowledgeCard.ts";
import type { KnowledgeConfig } from "./KnowledgeConfig.ts";
import * as Database from "./KnowledgeDatabase.ts";
import { statement } from "./KnowledgeQuery.ts";
import {
  centroid,
  postings,
  rank,
  Ranking,
  type Dense,
  type RankedDocument,
} from "./KnowledgeRanking.ts";
import {
  real,
  walkKey,
  walkKnowledge,
  type KnowledgeSource,
  type WalkFile,
} from "./KnowledgeRecord.ts";

interface Block extends RankedDocument {
  readonly asksHash: string;
  readonly texts: ReadonlyMap<string, string>;
  readonly passages: readonly string[];
  readonly asks: readonly string[];
}
type Model = {
  client: Embedder;
  pending: Map<string, string>;
  vectors: Map<string, Float32Array>;
  skipped: Set<string>;
};
function complete(block: Block, model: Model) {
  const passages = block.passages.map((key) => model.vectors.get(key));
  const asks = block.asks.map((key) => model.vectors.get(key));
  if (!passages.every((v) => v !== undefined) || !asks.every((v) => v !== undefined)) return null;
  return { centroid: centroid(passages), asks };
}

export class KnowledgeIndex {
  readonly db: NodeSqlite.DatabaseSync;
  readonly #config: KnowledgeConfig;
  readonly #home: string;
  readonly #models = new Map<string, Model>();
  readonly #watchers = new Map<string, NodeFS.FSWatcher>();
  #sources: readonly KnowledgeSource[];
  #sidecar: NodeSqlite.DatabaseSync | null = null;
  #signature = "";
  #sidecarPending = false;
  #files = new Map<string, WalkFile>();
  #blocks = new Map<string, Block>();
  #byPath = new Map<string, Block["record"]>();
  #hasReconciled = false;
  #ranking = new Ranking(this.#blocks);
  #changed = new Set<string>();
  #debounce: NodeJS.Timeout | undefined;
  #poll: NodeJS.Timeout | undefined;
  #reconcile: NodeJS.Timeout | undefined;
  #worker: Promise<void> | undefined;
  #closed = false;
  lint: readonly string[] = [];
  regeneration: readonly string[] = [];

  constructor(
    config: KnowledgeConfig,
    home: string,
    serving?: NodeSqlite.DatabaseSync,
    create = (id: string) => new Embedder(id, config.embedders[id]!),
  ) {
    this.#config = config;
    this.#home = home;
    this.#sources = config.sources;
    this.db = new NodeSqlite.DatabaseSync(config.index);
    Database.initialize(this.db, serving);
    for (const role of ["active_embedder", "shadow_embedder"] as const) {
      const id = config[role];
      this.db.prepare("INSERT OR REPLACE INTO meta VALUES (?,?)").run(role, id ?? "");
      if (!id) continue;
      const client = create(id);
      if (!Database.register(this.db, client)) {
        this.#addLint("embedder_contract");
        client.close();
        continue;
      }
      this.#models.set(id, { client, pending: new Map(), vectors: new Map(), skipped: new Set() });
    }
  }

  #sidecarStamp() {
    const stat = NodeFS.statSync(this.#config.sidecar, { bigint: true, throwIfNoEntry: false });
    return stat ? [stat.dev, stat.ino, stat.mtimeNs].join(":") : "";
  }
  #refreshSidecar() {
    const signature = this.#sidecarStamp();
    if (signature === this.#signature) return this.#sidecarPending;
    const next = signature
      ? new NodeSqlite.DatabaseSync(this.#config.sidecar, { readOnly: true })
      : null;
    this.#sidecar?.close();
    this.#sidecar = next;
    this.#signature = signature;
    this.#sidecarPending = true;
    return true;
  }

  reconcile(changed?: ReadonlySet<string>) {
    const sidecarChanged = this.#refreshSidecar();
    const { files, records, lint } = walkKnowledge(this.#sources, this.#files, changed, this.#home);
    if (
      this.#hasReconciled &&
      !sidecarChanged &&
      files.size === this.#files.size &&
      records.length === this.#blocks.size
    ) {
      let unchanged = true;
      for (const [key, item] of files) {
        if (this.#files.get(key) !== item) {
          unchanged = false;
          break;
        }
      }
      if (unchanged) {
        this.lint = this.#models.has(this.#config.active_embedder)
          ? lint
          : [...lint, "embedder_contract"];
        if (this.#poll) this.#schedule();
        return;
      }
    }
    const blocks = new Map<string, Block>();
    const needed = new Map<string, string>();
    for (const record of records) {
      const id = record.canonical_id,
        old = this.#blocks.get(id);
      let block: Block;
      if (
        !old ||
        this.#files.get(walkKey(record.source, record.file))?.record !== record ||
        sidecarChanged
      ) {
        const { asks, asks_source, applies } = Database.expansion(
          this.#sidecar,
          record,
          this.#config.asks.allowed_generators,
        );
        const texts = new Map(record.passages.map((p) => [p.text_sha, p.text]));
        const keys = asks.map((t) => {
          const key = sha256(t);
          texts.set(key, t);
          return key;
        });
        const reviewed =
          applies === null
            ? record
            : { ...record, reviewed: true, displayApplies: applies, card_applies: redact(applies) };
        block = {
          record: reviewed,
          lexical: postings(record, asks),
          asks_source,
          dense: new Map(),
          texts,
          passages: record.passages.map((p) => p.text_sha),
          asks: keys,
          asksHash: sha256(JSON.stringify([keys, applies])),
        };
      } else block = old;
      blocks.set(id, block);
      for (const [key, text] of block.texts) needed.set(key, text);
    }
    Database.persist(
      this.db,
      [...blocks.values()].map((b) => b.record),
      files,
      sidecarChanged ? new Map() : this.#files,
      Number(statement(this.db, "SELECT unixepoch('subsec') AS now").get()!.now),
    );
    for (const [id, model] of this.#models) {
      model.pending.clear();
      for (const key of model.vectors.keys()) if (!needed.has(key)) model.vectors.delete(key);
      const missing: string[] = [];
      for (const key of needed.keys()) {
        if (!model.vectors.has(key) && !model.skipped.has(key)) missing.push(key);
      }
      if (missing.length === 0) continue;
      const loaded = Database.loadVectors(this.db, id, missing, model.client.config.dims);
      for (const key of missing) {
        const v = loaded.get(key);
        if (v) model.vectors.set(key, v);
        else model.pending.set(key, needed.get(key)!);
      }
    }
    this.#publish(blocks);
    this.#files = files;
    this.#hasReconciled = true;
    this.#sidecarPending = false;
    this.lint = this.#models.has(this.#config.active_embedder)
      ? lint
      : [...lint, "embedder_contract"];
    this.regeneration = [...blocks]
      .filter(([, b]) => b.asks_source !== "exact")
      .map(([key]) => key);
    if (this.#poll) this.#schedule();
  }

  #publish(blocks: Map<string, Block>) {
    for (const [key, doc] of blocks) {
      let dense: Map<string, Dense> | undefined;
      for (const [id, model] of this.#models) {
        if (doc.dense.has(id)) continue;
        const value = complete(doc, model);
        if (value) {
          dense ??= new Map(doc.dense);
          dense.set(id, value);
        }
      }
      if (dense) blocks.set(key, { ...doc, dense });
    }
    this.#blocks = blocks;
    const byPath = new Map<string, Block["record"]>();
    for (const { record } of blocks.values()) {
      if (!byPath.has(record.self)) byPath.set(record.self, record);
      if (!byPath.has(record.file)) byPath.set(record.file, record);
    }
    this.#byPath = byPath;
    this.#ranking = new Ranking(blocks, this.#ranking);
  }

  async #fill(model: Model) {
    const { client, pending } = model;
    while (!this.#closed && !client.dense_degraded && pending.size) {
      const batch = [...pending].slice(0, 32);
      const vectors = await client.batch(batch.map(([, text]) => text));
      if (this.#closed || client.dense_degraded || vectors.includes(null)) return;
      Database.transaction(this.db, () => {
        if (!Database.register(this.db, client)) throw new Error("embedder_contract");
        vectors.forEach((v, i) => {
          if (v && v !== "over_length")
            Database.saveVector(this.db, client.id, batch[i]![0], client.config.dims, v);
        });
      });
      for (const [i, [key]] of batch.entries()) {
        const vector = vectors[i];
        if (!pending.delete(key)) continue;
        if (vector === "over_length") model.skipped.add(key);
        else if (vector) model.vectors.set(key, vector);
      }
      this.#publish(new Map(this.#blocks));
    }
  }
  #schedule() {
    if (!this.#worker)
      this.#worker = Promise.all([...this.#models.values()].map((m) => this.#fill(m)))
        .then(
          () => {},
          () => {
            this.#addLint("embedding_batch");
          },
        )
        .finally(() => {
          this.#worker = undefined;
        });
  }

  resolveRead(path: string) {
    return this.#byPath.get(path) ?? null;
  }

  async shortlist(query: string, kind: keyof KnowledgeConfig["k"], project?: string) {
    const snapshot = this.#ranking;
    const blocks = this.#blocks;
    const active = this.#config.active_embedder,
      shadow = this.#config.shadow_embedder;
    const client = this.#models.get(active)?.client;
    const start = performance.now();
    const pending = client?.query(query);
    const other = shadow ? this.#models.get(shadow)?.client.query(query) : null;
    const rows = snapshot.lexical(query, project);
    const vector = (await pending) ?? null;
    const embed_ms = performance.now() - start;
    const ranked = rank(rows, active, vector);
    const candidates = ranked.slice(0, this.#config.k[kind]).map(({ doc, ...row }) => ({
      ...row,
      record: doc.record,
      asks_source: doc.asks_source,
      ...lexicalWindow(doc.record.card, query),
    }));
    return {
      candidates,
      embed_ms,
      dictionary: rows.map(({ id, doc }) => ({
        record: doc.record,
        asks_source: doc.asks_source,
        asks_hash: blocks.get(id)!.asksHash,
      })),
      dense_degraded: !vector,
      dense_reason: client ? client.dense_reason : "embedder_contract",
      shadow: shadow
        ? rank(rows, shadow, (await other) ?? null).map(({ id, score, dense }) => ({
            id,
            score,
            dense,
          }))
        : null,
    };
  }

  #addLint(reason: string) {
    if (!this.lint.includes(reason)) this.lint = [...this.lint, reason];
  }

  #safeRefresh(paths?: ReadonlySet<string>) {
    try {
      this.reconcile(paths);
    } catch {
      this.#addLint("reconcile_error");
    }
  }
  #watch() {
    for (const { root } of this.#sources) {
      try {
        const canonical = NodeFS.realpathSync(root);
        if (this.#watchers.has(canonical)) continue;
        const watcher = NodeFS.watch(
          canonical,
          { recursive: true, persistent: false },
          (_, path) => {
            if (this.#closed) return;
            if (!path) {
              this.#safeRefresh();
              return;
            }
            this.#changed.add(NodePath.resolve(canonical, path));
            clearTimeout(this.#debounce);
            this.#debounce = setTimeout(() => {
              const changed = this.#changed;
              this.#changed = new Set();
              this.#safeRefresh(changed);
            }, 250).unref();
          },
        );
        this.#watchers.set(canonical, watcher);
        watcher.on("error", () => {
          watcher.close();
          this.#watchers.delete(canonical);
          if (!this.#closed) this.#safeRefresh();
        });
      } catch {
        this.#addLint("watch_error");
      }
    }
  }
  setProjects(roots: readonly string[]) {
    this.#sources = [
      ...this.#config.sources,
      ...roots.map((root) => ({ name: "project" as const, root, recursive: false })),
    ];
    const retained = new Set(this.#sources.map((s) => real(s.root)));
    for (const [root, watcher] of this.#watchers)
      if (!retained.has(root)) {
        watcher.close();
        this.#watchers.delete(root);
      }
    if (this.#poll) this.#watch();
    this.reconcile();
  }

  async start() {
    if (this.#poll || this.#closed) return;
    this.#watch();
    this.reconcile();
    this.#poll = setInterval(() => {
      try {
        if (this.#sidecarPending || this.#signature !== this.#sidecarStamp())
          this.#safeRefresh(new Set());
        else this.#schedule();
      } catch {
        this.#addLint("sidecar_error");
      }
    }, 5000).unref();
    this.#reconcile = setInterval(() => {
      this.#watch();
      this.#safeRefresh();
    }, 60000).unref();
    await Promise.all([...this.#models.values()].map((m) => m.client.start()));
    this.#schedule();
  }

  [Symbol.dispose]() {
    this.close();
  }
  async drain() {
    await this.#worker;
  }
  close() {
    if (this.#closed) return;
    this.#closed = true;
    clearInterval(this.#poll);
    clearInterval(this.#reconcile);
    clearTimeout(this.#debounce);
    for (const watcher of this.#watchers.values()) watcher.close();
    for (const model of this.#models.values()) model.client.close();
    this.#sidecar?.close();
    this.db.close();
  }
}
