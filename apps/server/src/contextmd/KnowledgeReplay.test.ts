// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-console -- Opt-in offline Git and NumPy replay prints aggregate metrics only.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeCrypto from "node:crypto";
import * as NodeChildProcess from "node:child_process";
import * as NodeOS from "node:os";
import { it, expect } from "@effect/vitest";
import { knowledgeRecord, type KnowledgeRecord } from "./KnowledgeRecord.ts";
import { centroid, postings, rank, Ranking, type RankedDocument } from "./KnowledgeRanking.ts";
import { casefold, compare } from "./Unicode.ts";

const sha = (v: Uint8Array | string) => NodeCrypto.createHash("sha256").update(v).digest("hex");
const ascii = (obj: unknown) =>
  JSON.stringify(obj).replace(
    /[^\x00-\x7f]/g,
    (c) => "\\u" + c.charCodeAt(0).toString(16).padStart(4, "0"),
  );
interface Input {
  query_id: string;
  q_goal_plus_latest_3k: string;
  gold_doc_ids: string[];
}
interface Snapshot {
  id: string;
  git: Record<string, { commit: string; ts: number }>;
  cutoff: number;
  query_sha256: string;
}
interface Ask {
  doc_id: string;
  blob_sha: string;
  asks_pl: string[];
  asks_en: string[];
}
interface Cache {
  key: string;
  count: number;
  sha256: string;
}
const read = <T>(p: string, hash?: string): T => {
  const buf = NodeFS.readFileSync(p);
  if (hash) expect(sha(buf)).toBe(hash);
  return JSON.parse(buf.toString());
};
function normalized(v: Float32Array) {
  const norm = Math.sqrt(v.reduce((a, x) => a + x * x, 0));
  return v.map((x) => x / norm);
}
function vectors(dir: string, kind: string, texts: string[], meta: Cache) {
  const order = [...new Set(texts)]
    .map((t) => ({ t, n: Array.from(t).length }))
    .sort((a, b) => a.n - b.n || compare(a.t, b.t));
  expect(order.length).toBe(meta.count);
  const bytes = NodeFS.readFileSync(
    NodePath.join(dir, "cache_bge_v2", kind + "_" + meta.key + ".npy"),
  );
  expect(sha(bytes)).toBe(meta.sha256);
  const offset = 10 + bytes.readUInt16LE(8);
  expect(bytes.length - offset).toBe(order.length * 4096);
  const data = new Float32Array(
    bytes.buffer.slice(bytes.byteOffset + offset, bytes.byteOffset + bytes.length),
  );
  return new Map(order.map(({ t }, i) => [t, normalized(data.subarray(i * 1024, (i + 1) * 1024))]));
}
function history(rows: Snapshot[]) {
  const docs = new Map<string, Map<string, string>>();
  const versions = new Map<string, KnowledgeRecord>();
  for (const repo of ["promachos", "runbook"]) {
    const git = (args: string[], input?: string) =>
      NodeChildProcess.execFileSync(
        "git",
        [
          "--no-optional-locks",
          "--no-lazy-fetch",
          "-C",
          NodePath.join(
            process.env.CONTEXTMD_HISTORY ?? NodePath.join(NodeOS.homedir(), "dev"),
            repo,
          ),
          ...args,
        ],
        { input, maxBuffer: 256000000 },
      );
    const trees = new Map<string, Map<string, string>>();
    const ids = new Set<string>();
    for (const row of rows) {
      const { commit, ts } = row.git[repo]!;
      expect(ts).toBeLessThan(row.cutoff);
      let tree = trees.get(commit);
      if (!tree) {
        tree = new Map();
        for (const entry of git(["ls-tree", "-rz", commit]).toString().split("\0")) {
          const [info, path] = entry.split("\t");
          if (!path?.endsWith(".md") || (repo === "promachos" && !/^library\/[^/]+$/u.test(path)))
            continue;
          const oid = info!.split(" ")[2]!;
          ids.add(oid);
          tree.set(repo === "promachos" ? path : "runbook/" + path, oid);
        }
        trees.set(commit, tree);
      }
      docs.set(row.id, new Map([...(docs.get(row.id) ?? []), ...tree]));
    }
    const batch = git(["cat-file", "--batch"], [...ids].join("\n") + "\n");
    const blobs = new Map<string, Buffer>();
    let offset = 0;
    for (const oid of ids) {
      const end = batch.indexOf(10, offset);
      const [id, kind, length] = batch.toString("utf8", offset, end).split(" ");
      if (id !== oid || kind !== "blob") throw new Error("Missing historical blob");
      blobs.set(oid, batch.subarray(end + 1, end + 1 + Number(length)));
      offset = end + 2 + Number(length);
    }
    for (const tree of trees.values())
      for (const [id, oid] of tree) {
        if (versions.has(id + oid)) continue;
        const slash = id.indexOf("/");
        const record = knowledgeRecord(id.slice(0, slash), id.slice(slash + 1), blobs.get(oid)!)!;
        expect(record.blob_sha).toBe(oid);
        versions.set(id + oid, record);
      }
  }
  return { docs, versions };
}

const scratch = process.env.CONTEXTMD_REPLAY;
if (scratch)
  it("replays only the Step 0 dev snapshots and both pinned rankings", () => {
    const ref = NodePath.join(scratch, "stage_a3_design/r_ref"),
      w4 = NodePath.join(scratch, "w4_observer_search");
    const v1 = NodePath.join(w4, "p2_bilingual_asks_dev"),
      v2 = NodePath.join(w4, "p2_v2_dev");
    const summary = read<{
      query_vectors_file: { query_ids: string[] };
      provenance: {
        rebuilt_per_query: Record<
          string,
          { snapshot_sha256: string; effective_asks_sha256: string }
        >;
      };
    }>(NodePath.join(ref, "r_ref_summary.json"));
    const golden = read<Record<string, [string, number][]>>(
      NodePath.join(ref, "r_ref_golden_top32.json"),
    );
    const ids = summary.query_vectors_file.query_ids;
    const queries = NodeFS.readFileSync(NodePath.join(ref, "r_ref_query_vectors.f32le"));
    expect(sha(queries)).toBe("cc3ba4266c54565f9dd7da1ac6c43058da684dccf089d5d48fc807a1097061cc");
    const inputs = read<Input[]>(
      NodePath.join(w4, "w4_dev.json"),
      "24504fdc3338fe33f9e8dc28d29d23870de7c577c4ecfa2ead38aae723f5eb64",
    );
    const { rows, models, files } = read<{
      rows: Snapshot[];
      models: { bge: { passages: Cache; asks: Cache } };
      files: Record<string, string>;
    }>(
      NodePath.join(v2, "p2_v2_results.json"),
      "61932b2565bd91cccac15a51265d65c960af49ab6184ecbedd50ea89cf2021b2",
    );
    const askTexts = (a: Ask) => [...a.asks_pl, ...a.asks_en];
    const seed = read<Ask[]>(NodePath.join(v1, "asks_all_248.json"), files["asks_all_248.json"]);
    const asks = new Map(seed.map((a) => [a.doc_id, askTexts(a)]));
    const { docs, versions } = history(rows);
    const pv = vectors(
      v2,
      "passages",
      [...versions.values()].flatMap((r) => r.passages.map((p) => p.text)),
      models.bge.passages,
    );
    const av = vectors(
      v2,
      "asks",
      read<Ask[]>(NodePath.join(v2, "asks_v2_all_248.json"), files["asks_v2_all_248.json"]).flatMap(
        askTexts,
      ),
      models.bge.asks,
    );
    const first = new Map<string, string>();
    for (const row of rows.toSorted((a, b) => a.cutoff - b.cutoff))
      for (const [id, oid] of docs.get(row.id)!) if (!first.has(id)) first.set(id, oid);
    for (const a of seed) expect(first.get(a.doc_id)).toBe(a.blob_sha);
    const blocks = new Map<string, RankedDocument>();
    const hybrid: Record<string, string[]> = {},
      lexical: Record<string, string[]> = {};
    let positives = 0,
      hits = 0,
      lexHits = 0,
      hits64 = 0;
    let ranking: Ranking | undefined;
    expect(ids).toHaveLength(103);
    for (const [i, key] of ids.entries()) {
      const { q_goal_plus_latest_3k: text, gold_doc_ids: gold } = inputs.find(
        (q) => q.query_id === key,
      )!;
      expect(sha(text)).toBe(rows.find((r) => r.id === key)!.query_sha256);
      const snapshot = [...docs.get(key)!]
        .filter(
          ([id]) =>
            !id.split("/").some((part) => part === "archive" || part === "_archive") &&
            casefold(NodePath.basename(id)) !== "changes.md",
        )
        .sort(([a], [b]) => compare(a, b));
      const hashes = summary.provenance.rebuilt_per_query[key]!;
      expect(sha(ascii(Object.fromEntries(snapshot)))).toBe(hashes.snapshot_sha256);
      expect(sha(ascii(Object.fromEntries(snapshot.map(([id]) => [id, asks.get(id) ?? []]))))).toBe(
        hashes.effective_asks_sha256,
      );
      const corpus = new Map<string, RankedDocument>();
      for (const [id, oid] of snapshot) {
        let doc = blocks.get(id + oid);
        if (!doc) {
          const record = versions.get(id + oid)!;
          const group = asks.get(id) ?? [];
          const dense = {
            centroid: centroid(record.passages.map((p) => pv.get(p.text)!)),
            asks: group.map((t) => av.get(t)!),
          };
          doc = {
            record,
            dense: new Map([["cls", dense]]),
            lexical: postings(record, group),
            asks_source: "exact",
          };
          blocks.set(id + oid, doc);
        }
        corpus.set(id, doc);
      }
      ranking = new Ranking(corpus, ranking);
      const bm = ranking.lexical(text);
      const q = normalized(new Float32Array(queries.buffer, queries.byteOffset + i * 4096, 1024));
      const ranked = rank(bm, "cls", q).map((r) => r.id);
      hybrid[key] = ranked.slice(0, 32);
      lexical[key] = rank(bm, "cls", null)
        .slice(0, 32)
        .map((r) => r.id);
      const expected = golden[key]!.map(([id]) => id);
      expect(hybrid[key], key).toEqual(expected);
      if (gold.length) {
        positives++;
        const recall = (list: string[]) =>
          gold.filter((d) => list.includes(d)).length / gold.length;
        hits += recall(hybrid[key]);
        lexHits += recall(lexical[key]);
        hits64 += recall(ranked.slice(0, 64));
      }
    }
    expect(positives).toBe(73);
    expect(sha(ascii(hybrid))).toBe(
      "4b64232f537b006684d51c76ee16103da0f95e26cd2405e033c70b8be15a371c",
    );
    expect(sha(ascii(lexical))).toBe(
      "bca0c8633110e24d159a1f2f6b5c832f3bf6e8b680e22fc69e7a9f1d64318887",
    );
    const recalls = [hits, lexHits, hits64].map((x) => (100 * x) / positives);
    console.info("Step 0 dev hybrid@32, lexical@32, hybrid@64", recalls);
    expect(recalls.map((n) => n.toFixed(2))).toEqual(["75.74", "70.79", "90.53"]);
  });
it("keeps the centroid magnitude for orthogonal passages", () => {
  expect(centroid([Float32Array.of(0, 1), Float32Array.of(1, 0)])).toEqual(
    Float32Array.of(0.5, 0.5),
  );
});
