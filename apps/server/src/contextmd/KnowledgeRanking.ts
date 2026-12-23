import { ALNUM, casefold, compare, nfc } from "./Unicode.ts";
import type { KnowledgeRecord } from "./KnowledgeRecord.ts";

const token = new RegExp(`[${ALNUM}]{2,}`, "gu");
const stops = new Set(
  "the and for that this with from are was were been have has had not but you your our its they their them can will would should could may might must into onto over under about when where what which who how why then than also only just more most some any all each other such does did doing done being here there these those very too none".split(
    " ",
  ),
);
const polish = "owego owej ami ach ego owie ów em om ie ą ę u a y i".split(" ");
// Python 3.11 Unicode 14 numbers: the non-alpha subset of ALNUM.
const numeric =
  /[\u{30}-\u{39}\u{b2}-\u{b3}\u{b9}-\u{b9}\u{bc}-\u{be}\u{660}-\u{669}\u{6f0}-\u{6f9}\u{7c0}-\u{7c9}\u{966}-\u{96f}\u{9e6}-\u{9ef}\u{9f4}-\u{9f9}\u{a66}-\u{a6f}\u{ae6}-\u{aef}\u{b66}-\u{b6f}\u{b72}-\u{b77}\u{be6}-\u{bf2}\u{c66}-\u{c6f}\u{c78}-\u{c7e}\u{ce6}-\u{cef}\u{d58}-\u{d5e}\u{d66}-\u{d78}\u{de6}-\u{def}\u{e50}-\u{e59}\u{ed0}-\u{ed9}\u{f20}-\u{f33}\u{1040}-\u{1049}\u{1090}-\u{1099}\u{1369}-\u{137c}\u{16ee}-\u{16f0}\u{17e0}-\u{17e9}\u{17f0}-\u{17f9}\u{1810}-\u{1819}\u{1946}-\u{194f}\u{19d0}-\u{19da}\u{1a80}-\u{1a89}\u{1a90}-\u{1a99}\u{1b50}-\u{1b59}\u{1bb0}-\u{1bb9}\u{1c40}-\u{1c49}\u{1c50}-\u{1c59}\u{2070}-\u{2070}\u{2074}-\u{2079}\u{2080}-\u{2089}\u{2150}-\u{2182}\u{2185}-\u{2189}\u{2460}-\u{249b}\u{24ea}-\u{24ff}\u{2776}-\u{2793}\u{2cfd}-\u{2cfd}\u{3007}-\u{3007}\u{3021}-\u{3029}\u{3038}-\u{303a}\u{3192}-\u{3195}\u{3220}-\u{3229}\u{3248}-\u{324f}\u{3251}-\u{325f}\u{3280}-\u{3289}\u{32b1}-\u{32bf}\u{a620}-\u{a629}\u{a6e6}-\u{a6ef}\u{a830}-\u{a835}\u{a8d0}-\u{a8d9}\u{a900}-\u{a909}\u{a9d0}-\u{a9d9}\u{a9f0}-\u{a9f9}\u{aa50}-\u{aa59}\u{abf0}-\u{abf9}\u{ff10}-\u{ff19}\u{10107}-\u{10133}\u{10140}-\u{10178}\u{1018a}-\u{1018b}\u{102e1}-\u{102fb}\u{10320}-\u{10323}\u{10341}-\u{10341}\u{1034a}-\u{1034a}\u{103d1}-\u{103d5}\u{104a0}-\u{104a9}\u{10858}-\u{1085f}\u{10879}-\u{1087f}\u{108a7}-\u{108af}\u{108fb}-\u{108ff}\u{10916}-\u{1091b}\u{109bc}-\u{109bd}\u{109c0}-\u{109cf}\u{109d2}-\u{109ff}\u{10a40}-\u{10a48}\u{10a7d}-\u{10a7e}\u{10a9d}-\u{10a9f}\u{10aeb}-\u{10aef}\u{10b58}-\u{10b5f}\u{10b78}-\u{10b7f}\u{10ba9}-\u{10baf}\u{10cfa}-\u{10cff}\u{10d30}-\u{10d39}\u{10e60}-\u{10e7e}\u{10f1d}-\u{10f26}\u{10f51}-\u{10f54}\u{10fc5}-\u{10fcb}\u{11052}-\u{1106f}\u{110f0}-\u{110f9}\u{11136}-\u{1113f}\u{111d0}-\u{111d9}\u{111e1}-\u{111f4}\u{112f0}-\u{112f9}\u{11450}-\u{11459}\u{114d0}-\u{114d9}\u{11650}-\u{11659}\u{116c0}-\u{116c9}\u{11730}-\u{1173b}\u{118e0}-\u{118f2}\u{11950}-\u{11959}\u{11c50}-\u{11c6c}\u{11d50}-\u{11d59}\u{11da0}-\u{11da9}\u{11fc0}-\u{11fd4}\u{12400}-\u{1246e}\u{16a60}-\u{16a69}\u{16ac0}-\u{16ac9}\u{16b50}-\u{16b59}\u{16b5b}-\u{16b61}\u{16e80}-\u{16e96}\u{1d2e0}-\u{1d2f3}\u{1d360}-\u{1d378}\u{1d7ce}-\u{1d7ff}\u{1e140}-\u{1e149}\u{1e2f0}-\u{1e2f9}\u{1e8c7}-\u{1e8cf}\u{1e950}-\u{1e959}\u{1ec71}-\u{1ecab}\u{1ecad}-\u{1ecaf}\u{1ecb1}-\u{1ecb4}\u{1ed01}-\u{1ed2d}\u{1ed2f}-\u{1ed3d}\u{1f100}-\u{1f10c}\u{1fbf0}-\u{1fbf9}]/u;
const hasSurrogate = /[\ud800-\udfff]/;
function english(t: string) {
  if (!hasSurrogate.test(t)) {
    const n = t.length;
    if (n >= 5 && t.endsWith("ies")) return t.slice(0, -3) + "y";
    if (n >= 5 && /(?:sses|xes|zes|ches|shes)$/u.test(t)) return t.slice(0, -2);
    if ((n >= 6 && t.endsWith("ing")) || (n >= 5 && t.endsWith("ed"))) {
      const baseEnd = t.endsWith("ed") ? n - 2 : n - 3;
      if (
        baseEnd >= 4 &&
        t.charCodeAt(baseEnd - 2) === t.charCodeAt(baseEnd - 1) &&
        !numeric.test(t[baseEnd - 1]!)
      ) {
        return t.slice(0, baseEnd - 1);
      }
      return t.slice(0, baseEnd);
    }
    return n >= 4 && t.endsWith("s") && !/(?:ss|us|is)$/u.test(t) ? t.slice(0, -1) : t;
  }
  const chars = Array.from(t),
    n = chars.length;
  if (n >= 5 && t.endsWith("ies")) return t.slice(0, -3) + "y";
  if (n >= 5 && /(?:sses|xes|zes|ches|shes)$/u.test(t)) return t.slice(0, -2);
  if ((n >= 6 && t.endsWith("ing")) || (n >= 5 && t.endsWith("ed"))) {
    const base = chars.slice(0, t.endsWith("ed") ? -2 : -3);
    if (base.length >= 4 && base.at(-2) === base.at(-1) && !numeric.test(base.at(-1)!)) base.pop();
    return base.join("");
  }
  return n >= 4 && t.endsWith("s") && !/(?:ss|us|is)$/u.test(t) ? t.slice(0, -1) : t;
}
export function terms(text: string) {
  const counts = new Map<string, number>();
  const split = casefold(nfc(text).replace(/([a-z0-9])([A-Z])/gu, "$1 $2"));
  for (const raw of split.match(token) ?? []) {
    if (stops.has(raw)) continue;
    let t = english(raw);
    if (stops.has(t)) continue;
    if (/[ąćęłńóśźż]/u.test(t)) {
      const suffix = polish.find((s) => t.endsWith(s) && Array.from(t).length >= 4 + s.length);
      if (suffix) t = t.slice(0, -suffix.length);
    }
    counts.set(t, (counts.get(t) ?? 0) + 1);
  }
  return counts;
}
interface Posting {
  ix: number;
  lengths: number[];
  frequencies: number[];
}
export function postings(record: KnowledgeRecord, asks: readonly string[]) {
  const index = new Map<string, Posting[]>(),
    totals = [0, 0, 0, 0];
  for (const { title, header, body, ix } of record.passages) {
    const fields = [title, header, body, ix === 0 ? asks.join("\n") : ""].map(terms);
    const lengths = fields.map((field, k) => {
      let n = 0;
      for (const c of field.values()) n += c;
      totals[k] = totals[k]! + n;
      return n;
    });
    for (const term of new Set(fields.flatMap((field) => [...field.keys()]))) {
      const rows = index.get(term) ?? [];
      rows.push({ ix, lengths, frequencies: fields.map((field) => field.get(term) ?? 0) });
      index.set(term, rows);
    }
  }
  return { index, totals, n: record.passages.length };
}
type Block = ReturnType<typeof postings>;
export interface Dense {
  centroid: Float32Array;
  asks: readonly Float32Array[];
}
export function centroid(vectors: readonly Float32Array[]) {
  const sum = new Float64Array(vectors[0]!.length);
  for (const v of vectors) {
    if (v.length !== sum.length) throw new RangeError("centroid dimensions");
    for (let i = 0; i < v.length; i++) sum[i] = sum[i]! + v[i]!;
  }
  return Float32Array.from(sum, (x) => x / vectors.length);
}
function dot(q: Float32Array, v: Float32Array) {
  if (q.length !== v.length) throw new RangeError("query dimensions");
  let s = 0;
  for (let i = 0; i < v.length; i++) s += q[i]! * v[i]!;
  return s;
}
function expanded(q: Float32Array, d: Dense) {
  const doc = dot(q, d.centroid);
  if (!d.asks.length) return { dense: doc, dense_doc: doc, dense_ask: null };
  let first = -Infinity,
    second = -Infinity;
  for (const v of d.asks) {
    // Step 0 materializes float32 ask cosines before the top-two reduction.
    const x = Math.fround(dot(q, v));
    if (x > first) {
      second = first;
      first = x;
    } else if (x > second) second = x;
  }
  const ask = (first + (d.asks.length === 1 ? 0 : second)) / 2;
  return { dense: (doc + ask) / 2, dense_doc: doc, dense_ask: ask };
}
export interface RankedDocument {
  record: KnowledgeRecord;
  lexical: Block;
  dense: ReadonlyMap<string, Dense>;
  asks_source: "exact" | "path_stale" | "none";
}
interface Stats {
  n: number;
  totals: number[];
  df: Map<string, number>;
}
function adjust(stats: Stats, block: Block, sign: number) {
  stats.n += sign * block.n;
  block.totals.forEach((v, i) => {
    stats.totals[i] = stats.totals[i]! + sign * v;
  });
  for (const [term, rows] of block.index) {
    const n = (stats.df.get(term) ?? 0) + sign * rows.length;
    if (n) stats.df.set(term, n);
    else stats.df.delete(term);
  }
}
function sum(values: Float64Array) {
  let s = 0,
    correction = 0;
  for (const x of values) {
    const t = s + x;
    correction += s >= x ? s - t + x : x - t + s;
    s = t;
  }
  return s + correction;
}
const stats = (): Stats => ({ n: 0, totals: [0, 0, 0, 0], df: new Map() });
const scope = (d: RankedDocument) =>
  d.record.source.startsWith("project:") ? d.record.source : "global";

export class Ranking {
  readonly #hidden = new Map<string, { ids: Set<string>; removed: Stats }>();
  readonly #stats = new Map<string, Stats>();
  readonly documents: ReadonlyMap<string, RankedDocument>;
  constructor(documents: ReadonlyMap<string, RankedDocument>, previous?: Ranking) {
    this.documents = documents;
    const globals = new Map<string, RankedDocument>();
    for (const doc of documents.values())
      if (scope(doc) === "global") globals.set(doc.record.wire_id, doc);
    for (const doc of documents.values()) {
      const key = scope(doc);
      if (key === "global") continue;
      const shadowed = globals.get(doc.record.wire_id);
      if (!shadowed) continue;
      const hidden = this.#hidden.get(key) ?? { ids: new Set<string>(), removed: stats() };
      hidden.ids.add(doc.record.wire_id);
      adjust(hidden.removed, shadowed.lexical, 1);
      this.#hidden.set(key, hidden);
    }
    const dirty = new Set<string>();
    if (previous) for (const [key, value] of previous.#stats) this.#stats.set(key, value);
    const update = (doc: RankedDocument, sign: number) => {
      const key = scope(doc);
      if (!dirty.has(key)) {
        const old = this.#stats.get(key) ?? stats();
        this.#stats.set(key, { n: old.n, totals: [...old.totals], df: new Map(old.df) });
        dirty.add(key);
      }
      adjust(this.#stats.get(key)!, doc.lexical, sign);
    };
    if (previous)
      for (const [id, d] of previous.documents)
        if (documents.get(id)?.lexical !== d.lexical) update(d, -1);
    for (const [id, d] of documents)
      if (previous?.documents.get(id)?.lexical !== d.lexical) update(d, 1);
  }
  lexical(query: string, project?: string) {
    const hidden = project ? this.#hidden.get(project) : undefined;
    // Subtract shadowed postings from this query's statistics only.
    const a = this.#stats.get("global") ?? stats();
    const removed = hidden?.removed;
    const b = project?.startsWith("project:") ? this.#stats.get(project) : undefined;
    const n = a.n + (b?.n ?? 0) - (removed?.n ?? 0);
    const norm0 =
      0.25 / ((a.totals[0]! + (b?.totals[0] ?? 0) - (removed?.totals[0] ?? 0)) / n || 1);
    const norm1 = 0.4 / ((a.totals[1]! + (b?.totals[1] ?? 0) - (removed?.totals[1] ?? 0)) / n || 1);
    const norm2 =
      0.75 / ((a.totals[2]! + (b?.totals[2] ?? 0) - (removed?.totals[2] ?? 0)) / n || 1);
    const norm3 =
      0.75 / ((a.totals[3]! + (b?.totals[3] ?? 0) - (removed?.totals[3] ?? 0)) / n || 1);
    const weights = Array.from(terms(query), ([t, c]) => {
      const df = (a.df.get(t) ?? 0) + (b?.df.get(t) ?? 0) - (removed?.df.get(t) ?? 0);
      return [t, (1 + Math.log(c)) * Math.log((n + 1) / (df + 0.5))] as const;
    });
    const out = [];
    for (const [id, doc] of this.documents) {
      if (scope(doc) === "global" ? hidden?.ids.has(doc.record.wire_id) : scope(doc) !== project)
        continue;
      const docIndex = doc.lexical.index;
      let scores: Float64Array | null = null;
      for (let wi = 0; wi < weights.length; wi++) {
        const [term, weight] = weights[wi]!;
        const postingsForTerm = docIndex.get(term);
        if (postingsForTerm === undefined) continue;
        scores ??= new Float64Array(doc.lexical.n);
        for (let pi = 0; pi < postingsForTerm.length; pi++) {
          const { ix, lengths: l, frequencies: f } = postingsForTerm[pi]!;
          const tf =
            (3 * f[0]!) / (0.75 + l[0]! * norm0) +
            (2 * f[1]!) / (0.6 + l[1]! * norm1) +
            f[2]! / (0.25 + l[2]! * norm2) +
            f[3]! / (0.25 + l[3]! * norm3);
          scores[ix] = scores[ix]! + (weight * 2.5 * tf) / (1.5 + tf);
        }
      }
      out.push({
        id,
        doc,
        bm25f:
          scores === null ? (doc.lexical.n === 0 ? Number.NaN : 0) : sum(scores) / scores.length,
      });
    }
    return out;
  }
}
function scale(values: number[]) {
  if (values.length === 0) return () => Number.NaN;
  let min = values[0]!;
  let max = values[0]!;
  for (let i = 1; i < values.length; i++) {
    const v = values[i]!;
    if (Number.isNaN(v)) {
      min = Number.NaN;
      max = Number.NaN;
      break;
    }
    if (v < min) min = v;
    if (v > max) max = v;
  }
  const span = max - min || 1;
  return (x: number) => (x - min) / span;
}
export function rank(
  rows: ReturnType<Ranking["lexical"]>,
  embedder_id: string,
  q: Float32Array | null,
) {
  const scored = rows.map((row) => {
    const dense = row.doc.dense.get(embedder_id);
    return {
      ...row,
      ...(q && dense ? expanded(q, dense) : { dense: null, dense_doc: null, dense_ask: null }),
    };
  });
  const available = scored.flatMap((r) => (r.dense === null ? [] : [r.dense]));
  const lexical = scale(rows.map((r) => r.bm25f)),
    semantic = scale(available);
  return scored
    .map((row) => ({
      ...row,
      score: available.length
        ? lexical(row.bm25f) + (row.dense === null ? 0 : semantic(row.dense))
        : row.bm25f,
    }))
    .sort((a, b) => b.score - a.score || compare(a.id, b.id));
}
