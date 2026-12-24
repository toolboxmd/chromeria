// oxlint-disable effecttsgo/node-builtin-import -- Share one resident index and observation database across hook and voice scoring.
import * as NodeCrypto from "node:crypto";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import {
  scoreEntry,
  type CancelReason,
  type CueClient,
  type CueReply,
  type CueRequest,
} from "./Cue.ts";
import { sha256 } from "./Embedder.canaries.ts";
import { HookCapture } from "./HookCapture.ts";
import { invalidWireText, prepareCard, redact } from "./KnowledgeCard.ts";
import { loadKnowledgeConfig, type KnowledgeConfig } from "./KnowledgeConfig.ts";
import { prepareKnowledgeQueryIndexes, recordClear } from "./KnowledgeQuery.ts";
import { KnowledgeIndex } from "./KnowledgeIndex.ts";
import { real, type KnowledgeRecord } from "./KnowledgeRecord.ts";
import { ObsSink } from "./ObsSink.ts";
import { resolvePolicy, type LegacyThresholds, type Policy } from "./Policy.ts";
import { packCandidates } from "./PackedCandidates.ts";
import { procedures } from "./Stage1.deck.ts";
import type { CueEntry, Library } from "./Store.ts";

type Kind = keyof KnowledgeConfig["k"];
type Ranked = Awaited<ReturnType<KnowledgeIndex["shortlist"]>>;
type Hit = Ranked["candidates"][number];

export function knowledgeEntry(
  record: KnowledgeRecord,
  matched: string,
  start: number,
  hint: boolean,
): CueEntry {
  const runbook = record.source === "runbook";
  const { card, doc } = prepareCard(
    runbook ? "runbook" : "library",
    record.card_title,
    runbook ? NodePath.posix.dirname(record.canonical_id) : "library",
    record.card_applies,
    matched,
  );
  const section =
    hint && runbook
      ? record.passages.find((p) => p.end > start && p.start < start + 320)?.section
      : undefined;
  return {
    id: record.wire_id,
    version: record.version12,
    name: record.card_title,
    applies: record.reviewed ? record.displayApplies : "",
    reviewed: record.reviewed,
    text: record.text,
    file: record.file,
    self: record.self,
    target: record.target,
    long: record.long,
    legacy: null,
    card,
    doc,
    ...(section ? { section: redact(section) } : {}),
  };
}

type Position = {
  session: string;
  harness: string;
  epoch: number;
  receivedAt: number;
  kind: Kind;
  holdout: boolean;
  c: { ts_ms: number; ordinal: number; ref: string | null };
  cutoff_source: "voice" | "tool_item" | "arrival" | "user_message";
  build: () => {
    query: string | null;
    query_status: "ok" | "no_window" | "partial" | "no_current";
  };
};
type Plan = {
  position: Position;
  sampled?: boolean;
  pins: readonly CueEntry[];
  project: string | null;
  legacy: LegacyThresholds;
};

const skipped: CueReply = { status: "not_called", ms: null, waitMs: 0 };
const numeric = (n: unknown) => (typeof n === "number" && Number.isFinite(n) ? n : null);
const host = NodeOS.hostname().split(".")[0]!;
const version = "w4_q_goal_plus_latest_3k/1";

function dictionary({ dictionary }: Ranked, pins: readonly CueEntry[]) {
  const docs = dictionary.map(({ record: r, asks_source, asks_hash }) => ({
    canonical_id: r.canonical_id,
    wire_id: r.wire_id,
    blob_sha: r.blob_sha,
    asks_source,
    asks_hash,
    body_offset: r.card.bodyOffset,
    passages: r.passages.map((p) => [p.start, p.end]),
  }));
  const deck = pins.map((e) => ({
    canonical_id: e.id,
    wire_id: e.id,
    doc_sha256: sha256(scoreEntry(e).doc),
  }));
  return Buffer.from(JSON.stringify({ pins: deck, docs }));
}

function packed(
  sink: ObsSink,
  ranked: Ranked,
  pins: readonly CueEntry[],
  hits: Hit[],
  reply: CueReply,
  entries: readonly CueEntry[],
  policy: Policy,
) {
  const meta = reply.cardMeta?.card_meta as Record<string, { wrapped_tokens?: number }> | undefined;
  const flags = (entry: CueEntry) => {
    const { id } = entry;
    const collection = policy.collection(entry);
    const score = numeric(reply.scores?.[id]);
    const excluded = reply.scoredIds !== undefined && !reply.scoredIds.includes(id);
    const state =
      reply.status === "rejected"
        ? "rejected"
        : excluded
          ? "not_admitted"
          : score === null
            ? "not_scored"
            : "scored";
    const fired =
      state === "scored" &&
      score !== null &&
      policy.admitted(collection, id) &&
      policy.fire(collection, score);
    return { score, state, fired } as const;
  };
  const indices = new Map(
    ranked.dictionary.map(({ record }, index) => [record.canonical_id, index]),
  );
  const shadowDense = ranked.shadow
    ? new Map(ranked.shadow.map((s) => [s.id, s.dense] as const))
    : null;
  return packCandidates(
    {
      pins: pins.map(flags),
      knowledge: hits.map((h, i) => ({
        ...flags(entries[i]!),
        index: indices.get(h.id)!,
        bm25: h.bm25f,
        dense_doc: h.dense_doc,
        dense_ask: h.dense_ask,
        fused: h.score,
        shadow_dense: shadowDense?.get(h.id) ?? null,
        locator: h.end === h.start ? 0 : 1 + (h.start - h.record.card.bodyOffset) / 256,
        tokens: meta?.[h.record.wire_id]?.wrapped_tokens ?? 0,
      })),
    },
    { dictionarySize: ranked.dictionary.length, shadow: ranked.shadow !== null },
    () => sink.count("half_overflow"),
  );
}

export class Stage1 {
  readonly config: KnowledgeConfig;
  readonly index: KnowledgeIndex;
  readonly obs: ObsSink;
  readonly hooks: HookCapture;
  readonly #projection: NodeSqlite.DatabaseSync;
  readonly #projects = new Map<string, number>();
  #mismatch: string | null = null;
  #closed = false;
  readonly #overhead = new Uint32Array(1002);

  paired(key: string) {
    const sample = this.config.telemetry.log_stage2_sample;
    return (
      this.config.mode === "log" &&
      sample > 0 &&
      Number.parseInt(sha256(key).slice(0, 8), 16) / 2 ** 32 < sample
    );
  }

  registration(ms: number) {
    const bin = Math.min(1001, Math.ceil(ms * 100));
    this.#overhead[bin] = this.#overhead[bin]! + 1;
  }

  static open(file: string, home: string, projection: string, serving: NodeSqlite.DatabaseSync) {
    const config = loadKnowledgeConfig(file, home);
    if (!config) return null;
    const root = NodePath.dirname(projection);
    if (
      config.index !== NodePath.join(root, "contextmd-index.sqlite") ||
      config.telemetry.path !== NodePath.join(root, "contextmd-obs.sqlite")
    )
      throw new Error("ContextMD databases must be isolated under the active state directory");
    return new Stage1(config, home, projection, serving);
  }
  constructor(
    config: KnowledgeConfig,
    home: string,
    projection: string,
    serving: NodeSqlite.DatabaseSync,
  ) {
    this.config = config;
    this.#projection = new NodeSqlite.DatabaseSync(projection, { readOnly: true });
    let index: KnowledgeIndex | undefined;
    try {
      try {
        // Provision off the hook path. Keep the long-lived reader strictly read-only.
        using writer = new NodeSqlite.DatabaseSync(projection);
        writer.exec("PRAGMA busy_timeout = 5000");
        prepareKnowledgeQueryIndexes(writer);
      } catch {
        process.emitWarning("ContextMD projection indexes unavailable");
      }
      index = new KnowledgeIndex(config, home, serving);
      this.index = index;
      this.hooks = new HookCapture(this.#projection, this.index.db);
      const t = config.telemetry;
      this.obs = new ObsSink(
        t.path,
        (path) => this.index.resolveRead(path),
        t.max_bytes,
        t.retention_days,
        host,
      );
    } catch (error) {
      index?.close();
      this.#projection.close();
      throw error;
    }
  }
  close() {
    this.#closed = true;
    this.#projection.close();
    this.index.close();
    this.obs.close();
  }
  procedures(library: Library) {
    const deck = procedures(library, this.config.procedures);
    if (deck.deck_status === "mismatch") {
      this.obs.count("deck_mismatch");
      this.obs.count("deck_mismatch_" + deck.reason);
      if (this.#mismatch !== deck.reason)
        process.emitWarning("ContextMD deck_mismatch: " + deck.reason);
      this.#mismatch = deck.reason;
      return null;
    }
    this.#mismatch = null;
    return deck.entries;
  }
  clear(harness: string, session: string, at: number) {
    try {
      recordClear(this.index.db, harness, session, at);
    } catch {
      this.obs.count("clear_error");
    }
  }
  prune(now: number) {
    let expired = false;
    for (const [root, last] of this.#projects)
      if (now - last >= 86400) {
        this.#projects.delete(root);
        expired = true;
      }
    if (expired) {
      try {
        this.index.setProjects([...this.#projects.keys()]);
      } catch {
        this.obs.count("project_error");
      }
    }
    const stats = this.obs.prune(now);
    let remaining = Math.ceil(this.#overhead.reduce((n, x) => n + x, 0) * 0.99);
    const p99 = this.#overhead.findIndex((x) => (remaining -= x) <= 0) / 100;
    const pairs = stats.counters.trial_collect ?? 0;
    return {
      ...stats,
      registration_p99_ms: p99,
      legacy_rate: pairs ? (stats.counters.trial_legacy_ok ?? 0) / pairs : null,
      shadow_rate: pairs ? (stats.counters.trial_shadow_ok ?? 0) / pairs : null,
    };
  }
  async shortlist(query: string, kind: Kind, project: string | null, at: number) {
    let source: string | undefined;
    if (project) {
      const root = real(project);
      if (!this.config.sources.some((s) => real(s.root) === root)) {
        source = "project:" + sha256(root).slice(0, 12);
        const fresh = !this.#projects.delete(root);
        this.#projects.set(root, at);
        if (this.#projects.size > 16) this.#projects.delete(this.#projects.keys().next().value!);
        if (fresh) this.index.setProjects([...this.#projects.keys()]);
      }
    }
    const ranked = await this.index.shortlist(query, kind, source);
    const entries: CueEntry[] = [];
    const hits: Hit[] = [];
    for (const hit of ranked.candidates) {
      const entry = knowledgeEntry(hit.record, hit.matched, hit.start, this.config.section_hint);
      if ([entry.id, entry.doc!, ...Object.values(entry.card!)].some(invalidWireText)) {
        this.obs.count("bad_card");
        continue;
      }
      entries.push(entry);
      hits.push(hit);
    }
    return { ranked, entries, hits, source };
  }

  plan({ position: p, pins, project, legacy, sampled = true }: Plan) {
    const { config, obs } = this;
    // Node 26 provides UUIDv7 ahead of the workspace's @types/node.
    const obsId = (NodeCrypto as typeof NodeCrypto & { randomUUIDv7(): string }).randomUUIDv7();
    const row = {
      obs_id: obsId,
      moment_id: null as number | null,
      source_kind: p.kind === "voice" ? "voice" : "hook",
      host,
      session_id: p.session,
      epoch: p.epoch,
      harness: p.harness,
      kind: p.kind,
      mode: config.mode,
      holdout: Number(p.holdout),
      received_at: p.receivedAt,
      exclusive_cutoff_ordinal: p.c.ordinal,
      exclusive_cutoff_ts: p.c.ts_ms / 1000,
      cutoff_ref: p.c.ref,
      cutoff_source: p.cutoff_source,
    };
    const identity = sampled ? { obsId } : {};
    const cancel = (reason: CancelReason) => {
      if (sampled) obs.insertMoment({ ...row, cue_status: "not_called", cancel_reason: reason });
    };
    const fail = (status: string) => {
      if (sampled)
        obs.insertMoment({
          ...row,
          cue_status: "not_called",
          query_builder_version: version,
          query_status: status,
        });
      return {
        ...skipped,
        snapshot: { cueSet: [], policy: resolvePolicy(skipped, legacy), ...identity },
      };
    };
    const score = async (
      base: CueRequest,
      client: CueClient | null,
      budget: number,
      signal?: AbortSignal,
    ): Promise<CueReply> => {
      const start = performance.now();
      try {
        if (this.#closed) return skipped;
        const { query, query_status } = p.build();
        if (!query) {
          if (query_status === "partial") obs.count("partial");
          return fail(
            query_status === "no_current" || query_status === "no_window"
              ? query_status
              : "build_failed",
          );
        }
        const { ranked, entries, hits, source } = await this.shortlist(
          query,
          p.kind,
          project,
          p.receivedAt,
        );
        const cueSet = [...pins, ...entries];
        const req: CueRequest = {
          ...base,
          prefilter_top_k: 0,
          entries: cueSet.map((e) =>
            e.card ? { id: e.id, doc: e.doc!, card: e.card } : scoreEntry(e),
          ),
        };
        const stage1_ms = performance.now() - start;
        const left = Math.floor(budget - stage1_ms);
        const reply =
          !client || signal?.aborted || !req.items.some(([kind]) => kind === "user")
            ? skipped
            : left <= 0
              ? { ...skipped, status: "timeout" as const }
              : await client.score(req, left, signal);
        const policy = resolvePolicy(reply, legacy, { config, cueSet });
        if (policy.mismatch) obs.count("policy_mismatch_" + policy.mismatch);
        const snapshot = { cueSet, policy, ...identity };
        const meta = reply.cardMeta;
        const card_v1 =
          entries.length && reply.status === "ok" ? Number(meta?.card_v1 === true) : null;
        if (card_v1 === 0) obs.count("card_version=fallback_title_applies");
        if ((numeric(reply.detail?.sequences) ?? 0) > 1) obs.count("multiple_sequences");
        if (String(reply.detail?.error ?? "").includes("fixed_pack_oversize"))
          obs.count("fixed_pack_oversize");
        if (card_v1 === 1 && (numeric(meta?.cards_admitted) ?? 0) < config.k[p.kind])
          obs.count("admission_shortfall");
        if (!sampled) return { ...reply, snapshot };
        try {
          const docs = dictionary(ranked, pins);
          const cand_blob = packed(obs, ranked, pins, hits, reply, entries, policy);
          obs.insertMoment(
            {
              ...row,
              project_scope: source ?? null,
              stage1_ms,
              embed_ms: ranked.embed_ms,
              stage2_http_ms: reply.ms,
              stage2_scorer_ms: numeric(reply.detail?.ms),
              queue_ms: numeric(reply.detail?.queue_ms),
              hook_wait_ms:
                config.mode === "log" || p.kind === "pre_tool" ? 0 : performance.now() - start,
              query_builder_version: version,
              query_status,
              query_hash: sha256(query),
              query_chars: Array.from(query).length,
              snapshot_fingerprint: sha256(docs),
              embedder_id: config.active_embedder,
              shadow_embedder_id: config.shadow_embedder,
              dense_degraded: Number(ranked.dense_degraded),
              dense_reason: ranked.dense_reason ?? null,
              k: config.k[p.kind],
              matched_source: config.matched_source,
              adapter: reply.adapter ?? null,
              backend: reply.backend ?? null,
              instruction_sha: reply.instruction_sha ?? null,
              policy_id: policy.policyId,
              cue_status: policy.mismatch ? "policy_mismatch" : reply.status,
              card_v1,
              pack_tokens: numeric(meta?.pack_tokens),
              cards_admitted: numeric(meta?.cards_admitted),
              cards_capped: numeric(meta?.cards_capped),
              sequences: numeric(reply.detail?.sequences),
              cand_codec: "packed-v1",
              cand_count: cueSet.length,
              cand_blob,
            },
            docs,
          );
        } catch {
          obs.count("packed_rejected");
        }
        return { ...reply, snapshot };
      } catch {
        return fail("build_failed");
      }
    };
    return {
      obsId,
      cancel,
      score,
      attach: (id: number) => {
        row.moment_id = id;
      },
    };
  }
}
