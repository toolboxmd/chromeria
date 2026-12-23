import * as NodeOS from "node:os";
import type * as NodeSqlite from "node:sqlite";
import { walkKey, type KnowledgeRecord, type WalkFile } from "./KnowledgeRecord.ts";
import { passage_format, type Embedder } from "./Embedder.ts";
import { initClearFloors, statement } from "./KnowledgeQuery.ts";

const IS_LITTLE_ENDIAN = NodeOS.endianness() === "LE";

function allFinite(values: Float32Array): boolean {
  for (let i = 0; i < values.length; i++) {
    if (!Number.isFinite(values[i]!)) return false;
  }
  return true;
}

export function initialize(db: NodeSqlite.DatabaseSync, serving?: NodeSqlite.DatabaseSync) {
  db.exec(`
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS record (
  source        TEXT NOT NULL,
  rel_path      TEXT NOT NULL,
  blob_sha      TEXT NOT NULL,
  canonical_id  TEXT NOT NULL,
  wire_id       TEXT NOT NULL,
  version12     TEXT NOT NULL,
  retrieval_title TEXT NOT NULL,
  card_title    TEXT NOT NULL,
  card_applies  TEXT NOT NULL,
  reviewed      INTEGER NOT NULL DEFAULT 0,
  target TEXT, bytes INTEGER NOT NULL, body_bytes INTEGER NOT NULL,
  front_matter  TEXT CHECK (front_matter IN ('none','ok','lint')), lint TEXT,
  first_seen REAL NOT NULL, last_seen REAL NOT NULL, deleted_at REAL,
  PRIMARY KEY (source, rel_path, blob_sha));
CREATE TABLE IF NOT EXISTS stamp (source TEXT, rel_path TEXT, mtime_ns INTEGER, size INTEGER, ino INTEGER,
                    blob_sha TEXT, PRIMARY KEY (source, rel_path));
CREATE TABLE IF NOT EXISTS passage (source TEXT, rel_path TEXT, blob_sha TEXT, ix INTEGER, text_sha TEXT NOT NULL,
                      start INTEGER, end INTEGER, header_sha TEXT,
                      PRIMARY KEY (source, rel_path, blob_sha, ix));
CREATE TABLE IF NOT EXISTS embedder (embedder_id TEXT PRIMARY KEY, model TEXT NOT NULL, dims INTEGER NOT NULL,
                       pooling TEXT NOT NULL, query_prefix TEXT NOT NULL, doc_prefix TEXT NOT NULL,
                       max_tokens INTEGER NOT NULL, passage_format TEXT NOT NULL,
                       contract_sha TEXT NOT NULL, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS embedding (embedder_id TEXT NOT NULL REFERENCES embedder, text_sha TEXT NOT NULL,
                        vec BLOB NOT NULL, PRIMARY KEY (embedder_id, text_sha));
 INSERT OR IGNORE INTO meta VALUES('schema_version','1');
 `);
  if (db.prepare("SELECT value FROM meta WHERE key='schema_version'").get()?.value !== "1")
    throw new Error("Unsupported knowledge schema");
  initClearFloors(db, serving);
}

export function transaction(db: NodeSqlite.DatabaseSync, write: () => void) {
  db.exec("BEGIN IMMEDIATE");
  try {
    write();
    db.exec("COMMIT");
  } catch (error) {
    db.exec("ROLLBACK");
    throw error;
  }
}

export function register(db: NodeSqlite.DatabaseSync, client: Embedder) {
  const { id, contract_sha, config: c } = client;
  if (!contract_sha) return false;
  statement(db, "INSERT OR IGNORE INTO embedder VALUES(?,?,?,?,?,?,?,?,?,unixepoch())").run(
    id,
    c.model,
    c.dims,
    c.pooling,
    c.query_prefix,
    c.doc_prefix,
    c.max_tokens,
    passage_format,
    contract_sha,
  );
  return (
    statement(db, "SELECT contract_sha FROM embedder WHERE embedder_id=? AND dims=?").get(
      id,
      c.dims,
    )?.contract_sha === contract_sha
  );
}

const LOAD_VECTOR_SQL = "SELECT vec FROM embedding WHERE embedder_id=? AND text_sha=?";
const LOAD_VECTORS_SQL =
  "SELECT text_sha, vec FROM embedding WHERE embedder_id=? AND text_sha IN (SELECT value FROM json_each(?))";
const LOAD_VECTORS_CHUNK_SIZE = 500;

function decodeVector(vec: unknown, dims: number): Float32Array | null {
  if (!(vec instanceof Uint8Array) || vec.length !== dims * 4) return null;
  let out: Float32Array;
  if (IS_LITTLE_ENDIAN) {
    if (vec.byteOffset % 4 === 0 && vec.buffer.byteLength === vec.byteLength) {
      out = new Float32Array(vec.buffer, vec.byteOffset, dims);
    } else {
      out = new Float32Array(dims);
      new Uint8Array(out.buffer).set(vec);
    }
  } else {
    out = new Float32Array(dims);
    const view = Buffer.from(vec.buffer, vec.byteOffset, vec.byteLength);
    for (let i = 0; i < dims; i++) out[i] = view.readFloatLE(i * 4);
  }
  return allFinite(out) ? out : null;
}

export function loadVector(db: NodeSqlite.DatabaseSync, id: string, key: string, dims: number) {
  return decodeVector(statement(db, LOAD_VECTOR_SQL).get(id, key)?.vec, dims);
}

export function loadVectors(
  db: NodeSqlite.DatabaseSync,
  id: string,
  keys: readonly string[],
  dims: number,
): Map<string, Float32Array> {
  const out = new Map<string, Float32Array>();
  if (keys.length === 0) return out;
  if (keys.length === 1) {
    const vec = loadVector(db, id, keys[0]!, dims);
    if (vec) out.set(keys[0]!, vec);
    return out;
  }
  const stmt = statement(db, LOAD_VECTORS_SQL);
  for (let start = 0; start < keys.length; start += LOAD_VECTORS_CHUNK_SIZE) {
    const slice =
      start === 0 && keys.length <= LOAD_VECTORS_CHUNK_SIZE
        ? keys
        : keys.slice(start, start + LOAD_VECTORS_CHUNK_SIZE);
    for (const row of stmt.iterate(id, JSON.stringify(slice))) {
      const vec = decodeVector(row.vec, dims);
      if (vec) out.set(String(row.text_sha), vec);
    }
  }
  return out;
}
export function saveVector(
  db: NodeSqlite.DatabaseSync,
  id: string,
  key: string,
  dims: number,
  v: Float32Array,
) {
  if (v.length !== dims || !allFinite(v)) throw new RangeError("Invalid embedding");
  let payload: Uint8Array;
  if (IS_LITTLE_ENDIAN) {
    payload = new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
  } else {
    const buf = Buffer.alloc(v.byteLength);
    for (let i = 0; i < dims; i++) buf.writeFloatLE(v[i]!, i * 4);
    payload = buf;
  }
  statement(db, "INSERT OR REPLACE INTO embedding VALUES(?,?,?)").run(id, key, payload);
}

type Version = Pick<KnowledgeRecord, "source" | "rel_path" | "blob_sha">;
const APPROVED_APPLIES_SQL =
  "SELECT applies FROM approved_applies WHERE source=? AND rel_path=? AND blob_sha=?";
const ASKS_EXPANSION_SQL = `SELECT asks_pl_json,asks_en_json,blob_sha=? AS exact
 FROM asks JOIN json_each(?) AS allowed ON generator_id=allowed.value
 WHERE status IN ('seed_v1_audited', 'promoted') AND source=? AND rel_path=?
 ORDER BY exact DESC, CASE WHEN blob_sha<>? THEN created_at END DESC, allowed.key, blob_sha`;

export function expansion(
  db: NodeSqlite.DatabaseSync | null,
  r: Version,
  allowed: readonly string[],
) {
  const params = [r.source, r.rel_path, r.blob_sha];
  const approved = db ? statement(db, APPROVED_APPLIES_SQL).get(...params)?.applies : undefined;
  const applies = typeof approved === "string" ? approved : null;
  // Filter inside SQLite, including for path fallback. Never deserialize unapproved rows.
  const row =
    db && allowed.length
      ? statement(db, ASKS_EXPANSION_SQL).get(r.blob_sha, JSON.stringify(allowed), ...params)
      : undefined;
  if (!row) return { asks_source: "none" as const, asks: [], applies };
  const decode = (json: string) => {
    const texts: unknown = JSON.parse(json);
    if (!Array.isArray(texts) || !texts.every((t) => typeof t === "string"))
      throw new Error("Invalid asks");
    return texts as string[];
  };
  return {
    asks_source: row.exact ? ("exact" as const) : ("path_stale" as const),
    asks: [...decode(String(row.asks_pl_json)), ...decode(String(row.asks_en_json))],
    applies,
  };
}

export function persist(
  db: NodeSqlite.DatabaseSync,
  records: readonly KnowledgeRecord[],
  files: ReadonlyMap<string, WalkFile>,
  previous: ReadonlyMap<string, WalkFile>,
  now: number,
) {
  const live = new Map(records.map((r) => [r.canonical_id, r]));
  transaction(db, () => {
    const tombstone = statement(
      db,
      "UPDATE record SET deleted_at=? WHERE source=? AND rel_path=? AND blob_sha=?",
    );
    const remove = statement(db, "DELETE FROM stamp WHERE source=? AND rel_path=?");
    const existing = new Map<string, string>();
    for (const row of statement(
      db,
      "SELECT canonical_id,source,rel_path,blob_sha FROM record WHERE deleted_at IS NULL",
    ).all()) {
      const id = String(row.canonical_id);
      existing.set(id, String(row.blob_sha));
      if (live.get(id)?.blob_sha === row.blob_sha) continue;
      tombstone.run(now, row.source!, row.rel_path!, row.blob_sha!);
      remove.run(row.source!, row.rel_path!);
    }
    const save = statement(
      db,
      `INSERT INTO record VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL)
 ON CONFLICT(source,rel_path,blob_sha) DO UPDATE SET last_seen=excluded.last_seen, deleted_at=NULL,
 reviewed=excluded.reviewed, card_applies=excluded.card_applies,target=excluded.target`,
    );
    const passage = statement(db, "INSERT OR REPLACE INTO passage VALUES(?,?,?,?,?,?,?,?)");
    const stamp = statement(db, "INSERT OR REPLACE INTO stamp VALUES(?,?,?,?,?,?)");
    for (const r of records) {
      const key = walkKey(r.source, r.file);
      const item = files.get(key)!;
      const { mtime_ns, size, ino } = item.stamp;
      const same = existing.get(r.canonical_id) === r.blob_sha;
      if (!same || item !== previous.get(key))
        stamp.run(r.source, r.rel_path, mtime_ns, size, ino, r.blob_sha);
      if (same && previous.get(key)?.record === item.record) continue;
      const keys = [r.source, r.rel_path, r.blob_sha];
      save.run(
        ...keys,
        r.canonical_id,
        r.wire_id,
        r.version12,
        r.retrieval_title,
        r.card_title,
        r.card_applies,
        Number(r.reviewed),
        r.target,
        r.bytes,
        r.body_bytes,
        r.front_matter,
        r.lint,
        now,
        now,
      );
      if (!same)
        for (const p of r.passages)
          passage.run(...keys, p.ix, p.text_sha, p.start, p.end, p.header_sha);
    }
  });
}
