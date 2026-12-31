// oxlint-disable effecttsgo/node-builtin-import -- Synchronous SQLite post-commit observer with private file backups.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import * as NodeURL from "node:url";
import * as DateTime from "effect/DateTime";
import { transaction } from "./KnowledgeDatabase.ts";
import { statement } from "./KnowledgeQuery.ts";
import type { ReadOwner } from "./ServingState.ts";

const momentColumns = `
  obs_id TEXT PRIMARY KEY,
  moment_id INTEGER,
  source_kind TEXT NOT NULL CHECK (source_kind IN ('hook','voice')),
  host TEXT NOT NULL, session_id TEXT NOT NULL, epoch INTEGER, project_scope TEXT, harness TEXT,
  kind TEXT NOT NULL, mode TEXT NOT NULL, holdout INTEGER NOT NULL,
  received_at REAL NOT NULL, stage1_ms REAL, embed_ms REAL, stage2_http_ms REAL, stage2_scorer_ms REAL,
  queue_ms REAL, hook_wait_ms REAL,
  exclusive_cutoff_ordinal INTEGER NOT NULL, exclusive_cutoff_ts REAL NOT NULL,
  cutoff_ref TEXT, cutoff_source TEXT CHECK (cutoff_source IN ('user_message','tool_item','arrival','voice')),
  cancel_reason TEXT NULL CHECK (cancel_reason IS NULL OR cancel_reason IN (
    'reply_write_failed','pre_return_timeout','pre_return_error','tool_failure_drop','slot_expired','slot_replaced')),
  query_builder_version TEXT,
  query_status TEXT CHECK (query_status IS NULL OR query_status IN (
    'ok','partial','no_window','no_current','build_failed')),
  query_hash TEXT,
  query_chars INTEGER, snapshot_fingerprint TEXT REFERENCES obs_snapshot,
  embedder_id TEXT, shadow_embedder_id TEXT, dense_degraded INTEGER, dense_reason TEXT,
  k INTEGER, matched_source TEXT, adapter TEXT, backend TEXT, instruction_sha TEXT,
  policy_id TEXT, cue_status TEXT, card_v1 INTEGER, pack_tokens INTEGER, cards_admitted INTEGER,
  cards_capped INTEGER, sequences INTEGER,
  cand_codec TEXT CHECK (cand_codec = 'packed-v1'), cand_count INTEGER,
  cand_blob BLOB CHECK (length(cand_blob) <= 600),
  CHECK (COALESCE(
    (cancel_reason IS NOT NULL AND query_status IS NULL AND query_hash IS NULL
      AND snapshot_fingerprint IS NULL AND cand_blob IS NULL)
    OR (cancel_reason IS NULL AND query_builder_version IS NOT NULL
      AND query_status IS NOT NULL AND query_status IN ('no_window','no_current','build_failed','partial')
      AND query_hash IS NULL AND snapshot_fingerprint IS NULL AND cand_blob IS NULL)
    OR (cancel_reason IS NULL AND query_builder_version IS NOT NULL
      AND query_status IS NOT NULL AND query_status IN ('ok','partial') AND query_hash IS NOT NULL
      AND query_chars IS NOT NULL AND snapshot_fingerprint IS NOT NULL AND embedder_id IS NOT NULL
      AND dense_degraded IS NOT NULL AND k IS NOT NULL AND matched_source IS NOT NULL
      AND cand_codec IS NOT NULL AND cand_count IS NOT NULL AND cand_blob IS NOT NULL),
    0))`;

const momentIndexes = `
CREATE INDEX IF NOT EXISTS obs_moment_time ON obs_moment(received_at);
CREATE INDEX IF NOT EXISTS obs_moment_mid ON obs_moment(moment_id) WHERE moment_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS obs_moment_snapshot ON obs_moment(snapshot_fingerprint);`;

// Older sinks only allowed partial with a query. Rebuild the CHECK atomically;
// disabling cascades during the swap preserves deliveries and carries.
function migratePartial(db: NodeSqlite.DatabaseSync) {
  const sql = db.prepare("SELECT sql FROM sqlite_schema WHERE name='obs_moment'").get()?.sql;
  if (
    typeof sql !== "string" ||
    !sql.includes("query_status IN ('no_window','no_current','build_failed')")
  )
    return;
  const foreignKeys = db.prepare("PRAGMA foreign_keys").get()?.foreign_keys;
  if (foreignKeys) db.exec("PRAGMA foreign_keys=OFF");
  try {
    transaction(db, () => {
      db.exec(`
        CREATE TABLE obs_moment_new (${momentColumns});
        INSERT INTO obs_moment_new SELECT * FROM obs_moment;
        DROP TABLE obs_moment;
        ALTER TABLE obs_moment_new RENAME TO obs_moment;
        ${momentIndexes}
      `);
      if (db.prepare("PRAGMA foreign_key_check").get())
        throw new Error("Invalid observation reference");
    });
  } finally {
    if (foreignKeys) db.exec("PRAGMA foreign_keys=ON");
  }
}

// Carry ids are local to the source database. Archives can contain multiple hosts.
const observations = (archive: boolean) => `
CREATE TABLE IF NOT EXISTS obs_moment (${momentColumns});
${momentIndexes}
CREATE TABLE IF NOT EXISTS obs_snapshot (
  snapshot_fingerprint TEXT PRIMARY KEY, created_at REAL NOT NULL, docs_blob BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS obs_delivery (
  obs_id TEXT NOT NULL REFERENCES obs_moment ON DELETE CASCADE, canonical_id TEXT NOT NULL,
  delivery_form TEXT NOT NULL CHECK (delivery_form IN
    ('none','pointer','inline','cut_budget','suppressed_read','deduped')),
  settlement_state TEXT CHECK (settlement_state IN ('pending','settled','released','expired','superseded')),
  via_carry INTEGER NOT NULL DEFAULT 0,
  updated_at REAL NOT NULL, PRIMARY KEY (obs_id, canonical_id));
CREATE TABLE IF NOT EXISTS obs_carry (
  carry_id INTEGER NOT NULL,
  origin_candidate_id INTEGER NOT NULL,
  origin_moment_id INTEGER NOT NULL,
  obs_id TEXT NOT NULL REFERENCES obs_moment ON DELETE CASCADE,
  canonical_id TEXT NOT NULL, version TEXT NOT NULL,
  origin_epoch INTEGER NOT NULL, delivery_epoch INTEGER, settled_at REAL,
  state TEXT NOT NULL CHECK (state IN
    ('waiting','reserved','printed','superseded','expired','cut_budget')),
  print_candidate_id INTEGER, print_moment_id INTEGER, print_delivery TEXT, attempts INTEGER NOT NULL DEFAULT 0,
  updated_at REAL NOT NULL, PRIMARY KEY (${archive ? "obs_id, " : ""}carry_id, origin_candidate_id),
  CHECK (state != 'printed' OR (delivery_epoch IS NOT NULL AND settled_at IS NOT NULL)));
CREATE TABLE IF NOT EXISTS obs_read (
  harness TEXT NOT NULL, session_id TEXT NOT NULL, path TEXT NOT NULL, read_at REAL NOT NULL,
  epoch INTEGER NOT NULL, canonical_id TEXT NOT NULL, blob_sha TEXT NOT NULL, captured_at REAL NOT NULL,
  full_read INTEGER NOT NULL, read_moment_id INTEGER, attributed_obs_id TEXT, delay_s REAL,
  read_kind TEXT NOT NULL CHECK (read_kind IN ('post_injection','organic')),
  verified_by TEXT NOT NULL CHECK (verified_by IN ('immediate','exit_code')),
  PRIMARY KEY (harness, session_id, path, read_at));
CREATE INDEX IF NOT EXISTS obs_carry_origin ON obs_carry(obs_id);
CREATE INDEX IF NOT EXISTS obs_carry_print ON obs_carry(print_moment_id) WHERE state='reserved';
CREATE INDEX IF NOT EXISTS obs_delivery_document ON obs_delivery(canonical_id) WHERE settlement_state='settled';
CREATE INDEX IF NOT EXISTS obs_read_time ON obs_read(read_at);
`;

const schema = `
PRAGMA busy_timeout = 5000;
PRAGMA auto_vacuum = INCREMENTAL;
PRAGMA foreign_keys = ON;
PRAGMA journal_mode = WAL;
${observations(false)}
CREATE TABLE IF NOT EXISTS obs_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS obs_read_pending (
  harness TEXT NOT NULL, session_id TEXT NOT NULL, epoch INTEGER NOT NULL, path TEXT NOT NULL,
  read_at REAL NOT NULL, pending_tool_use_id TEXT NOT NULL, kind TEXT NOT NULL, read_moment_id INTEGER NOT NULL,
  run_id TEXT, attempt_id TEXT, provider_turn_id TEXT,
  canonical_id TEXT NOT NULL, blob_sha TEXT NOT NULL, captured_at REAL NOT NULL,
  PRIMARY KEY (harness, session_id, path, read_at, pending_tool_use_id));
`;

type Input = NodeSqlite.SQLInputValue;
type Form = "none" | "pointer" | "inline" | "cut_budget" | "suppressed_read" | "deduped";
type Identity = { canonical_id: string; blob_sha: string };
type Read = {
  harness: string;
  session: string;
  epoch: number;
  path: string;
  kind: string;
  momentId: number | null;
  capturedAt?: number;
  readAt: number;
  toolUseId: string | null;
  runId: string | null;
  attemptId: string | null;
  providerTurnId: string | null;
};
type Proof = Identity & {
  harness: string;
  session_id: string;
  epoch: number;
  path: string;
  kind: string;
  read_moment_id: number | null;
  read_at: number;
  captured_at: number;
};
const full = (kind: string) => kind === "read_tool" || kind === "shell_full";
// All pending evidence awaits exit-code verification, so its verification rank is constant.
function evidenceOrder(prefix: "" | "excluded.", pending: boolean) {
  const fullRead = pending
    ? "(" + prefix + "kind IN ('read_tool','shell_full'))"
    : prefix + "full_read";
  const exitCode = pending ? "1" : prefix + "verified_by='exit_code'";
  return `(-${fullRead},${prefix}captured_at,${prefix}blob_sha,${exitCode},
   ${prefix}epoch,${prefix}canonical_id,${prefix}read_moment_id IS NULL,${prefix}read_moment_id)`;
}

const mergeRead = ` ON CONFLICT DO UPDATE SET epoch=excluded.epoch,canonical_id=excluded.canonical_id,
 blob_sha=excluded.blob_sha,captured_at=excluded.captured_at,full_read=excluded.full_read,
 read_moment_id=excluded.read_moment_id,attributed_obs_id=excluded.attributed_obs_id,
 delay_s=excluded.delay_s,read_kind=excluded.read_kind,verified_by=excluded.verified_by
 WHERE ${evidenceOrder("excluded.", false)} < ${evidenceOrder("", false)}`;

const MAX_BYTES = 512 * 1024 * 1024;

export class ObsSink {
  readonly db: NodeSqlite.DatabaseSync;
  readonly counters = new Map<string, number>();
  readonly #resolve: (path: string) => Identity | null;
  readonly #host: string | null;
  readonly #limit: number;
  readonly #days: number;
  #throttled = false;
  #pressure = false;
  readonly #daily = new Map<number, { eligible: number; sampled_out: number }>();
  readonly #momentInserts = new Map<string, NodeSqlite.StatementSync>();
  readonly #directory: string | null;
  nightly: Promise<void> | undefined;

  constructor(
    path: string,
    resolve: (path: string) => Identity | null = () => null,
    maxBytes = MAX_BYTES,
    retentionDays = 14,
    host?: string,
  ) {
    this.#resolve = resolve;
    this.#directory = path === ":memory:" ? null : NodePath.dirname(path);
    this.#limit = Math.min(MAX_BYTES, maxBytes);
    this.#days = Math.min(14, retentionDays);
    this.#host = host ?? null;
    this.db = new NodeSqlite.DatabaseSync(path);
    try {
      this.db.exec(schema);
      migratePartial(this.db);
    } catch (error) {
      this.db.close();
      throw error;
    }
  }

  close() {
    this.db.close();
  }
  [Symbol.dispose]() {
    this.close();
  }
  count(key: string, n = 1) {
    this.counters.set(key, (this.counters.get(key) ?? 0) + n);
  }
  #observe(fn: () => void) {
    try {
      fn();
    } catch {
      this.count("obs_error");
    }
  }
  #write(fn: () => void) {
    this.#observe(() => transaction(this.db, fn));
  }
  #run(sql: string, ...args: Input[]) {
    return Number(statement(this.db, sql).run(...args).changes);
  }
  #insertMomentStatement(keys: readonly string[]) {
    const cacheKey = keys.join(",");
    let stmt = this.#momentInserts.get(cacheKey);
    if (!stmt) {
      stmt = this.db.prepare(
        `INSERT INTO obs_moment (${cacheKey}) VALUES (${keys.map(() => "?").join(",")})`,
      );
      if (this.#momentInserts.size >= 32) {
        this.#momentInserts.delete(this.#momentInserts.keys().next().value!);
      }
      this.#momentInserts.set(cacheKey, stmt);
    }
    return stmt;
  }
  preToolSample(configured: number) {
    return this.#pressure ? Math.min(configured, 0.5) : configured;
  }

  samplePreTool(configured: number, draw: number, receivedAt: number) {
    const day = Math.floor(receivedAt / 86400);
    const counts = this.#daily.get(day) ?? { eligible: 0, sampled_out: 0 };
    this.#daily.set(day, counts);
    counts.eligible++;
    if (draw < this.preToolSample(configured)) return true;
    counts.sampled_out++;
    this.count("sampled_out");
    return false;
  }

  insertMoment(row: Record<string, Input>, snapshot?: Uint8Array) {
    if (this.#throttled) {
      this.count("obs_throttled");
      return;
    }
    this.#write(() => {
      if (snapshot)
        this.#run(
          "INSERT OR IGNORE INTO obs_snapshot VALUES(?,?,?)",
          row.snapshot_fingerprint!,
          row.received_at!,
          snapshot,
        );
      const keys = Object.keys(row);
      if (!keys.every((key) => /^[a-z][a-z0-9_]*$/.test(key)))
        throw new Error("Invalid observation field");
      this.#insertMomentStatement(keys).run(...Object.values(row));
    });
  }
  attach(obsId: string, momentId: number, epoch?: number) {
    this.#observe(() =>
      this.#run(
        "UPDATE obs_moment SET moment_id=?,epoch=coalesce(?,epoch) WHERE obs_id=? AND moment_id IS NULL AND source_kind='hook'",
        momentId,
        epoch ?? null,
        obsId,
      ),
    );
  }
  #canonical(obsId: string, entry: string) {
    const row = statement(
      this.db,
      `SELECT doc.value->>'canonical_id' AS id
 FROM obs_moment JOIN obs_snapshot USING(snapshot_fingerprint),
 json_each(CAST(docs_blob AS TEXT),'$.docs') doc
 WHERE obs_id=? AND doc.value->>'wire_id'=?`,
    ).get(obsId, entry);
    return String(row?.id ?? entry);
  }

  delivery(obsId: string, entry: string, form: Form, now: number) {
    this.#observe(() =>
      this.#run(
        `INSERT INTO obs_delivery VALUES (?,?,?,?,0,?)
 ON CONFLICT DO NOTHING`,
        obsId,
        this.#canonical(obsId, entry),
        form,
        form === "pointer" || form === "inline" ? "pending" : null,
        now,
      ),
    );
  }
  voice(obsId: string, served: readonly string[], now: number, expire = false) {
    this.#write(() => {
      for (const entry of served) {
        this.#run(
          `UPDATE obs_delivery SET settlement_state='settled',updated_at=?
 WHERE obs_id=? AND canonical_id=? AND settlement_state='pending'`,
          now,
          obsId,
          this.#canonical(obsId, entry),
        );
      }
      this.#run(
        `UPDATE obs_delivery SET ${expire ? "settlement_state='expired'" : "delivery_form='deduped',settlement_state=NULL"},updated_at=?
 WHERE obs_id=? AND settlement_state='pending'`,
        now,
        obsId,
      );
    });
  }

  createCarry(
    obsId: string,
    carryId: number,
    originCandidateId: number,
    originMomentId: number,
    entry: string,
    version: string,
    pointerOnly: boolean,
    originEpoch: number,
    now: number,
  ) {
    this.#write(() => {
      const id = this.#canonical(obsId, entry);
      if (
        !this.#run(
          `INSERT INTO obs_carry (carry_id,origin_candidate_id,origin_moment_id,obs_id,canonical_id,version,origin_epoch,state,updated_at)
 VALUES(?,?,?,?,?,?,?,'waiting',?) ON CONFLICT DO NOTHING`,
          carryId,
          originCandidateId,
          originMomentId,
          obsId,
          id,
          version,
          originEpoch,
          now,
        )
      )
        return;
      this.#run(
        `INSERT INTO obs_delivery VALUES(?,?,?,'pending',1,?)
 ON CONFLICT DO UPDATE SET via_carry=1,delivery_form=excluded.delivery_form,settlement_state='pending',updated_at=excluded.updated_at
 WHERE settlement_state IS NULL OR settlement_state='pending'`,
        obsId,
        id,
        pointerOnly ? "pointer" : "inline",
        now,
      );
    });
  }

  reserveCarry(
    carryId: number,
    originCandidateId: number,
    candidateId: number,
    momentId: number,
    delivery: string,
    epoch: number,
    now: number,
  ) {
    this.#observe(() =>
      this.#run(
        `UPDATE obs_carry SET state='reserved',print_candidate_id=?,print_moment_id=?,print_delivery=?,
 delivery_epoch=?,attempts=attempts+1,updated_at=? WHERE carry_id=? AND origin_candidate_id=? AND state='waiting'`,
        candidateId,
        momentId,
        delivery,
        epoch,
        now,
        carryId,
        originCandidateId,
      ),
    );
  }

  endCarry(
    carryId: number,
    originCandidateId: number,
    state: "superseded" | "expired" | "cut_budget",
    now: number,
  ) {
    this.#write(() => {
      const row = statement(
        this.db,
        `UPDATE obs_carry SET state=?,updated_at=?
 WHERE carry_id=? AND origin_candidate_id=? AND state='waiting' RETURNING obs_id,canonical_id`,
      ).get(state, now, carryId, originCandidateId);
      if (row)
        this.#run(
          `UPDATE obs_delivery SET
 delivery_form=CASE WHEN ?='cut_budget' THEN 'cut_budget' ELSE delivery_form END,
 settlement_state=?,updated_at=? WHERE obs_id=? AND canonical_id=? AND via_carry=1 AND settlement_state='pending'`,
          state,
          state === "cut_budget" ? null : state,
          now,
          row.obs_id!,
          row.canonical_id!,
        );
    });
  }

  settle(momentId: number, entry: string, state: "settled" | "released" | "expired", now: number) {
    this.#write(() => {
      for (const row of statement(
        this.db,
        "SELECT obs_id FROM obs_moment WHERE moment_id=? AND mode='serve'",
      ).all(momentId)) {
        const obsId = String(row.obs_id);
        this.#run(
          `UPDATE obs_delivery SET settlement_state=?,updated_at=? WHERE obs_id=? AND canonical_id=?
 AND via_carry=0 AND settlement_state='pending'`,
          state,
          now,
          obsId,
          this.#canonical(obsId, entry),
        );
      }
      for (const row of statement(
        this.db,
        `SELECT obs_id,canonical_id,carry_id,origin_candidate_id FROM obs_carry WHERE print_moment_id=? AND state='reserved'`,
      ).all(momentId)) {
        const obsId = String(row.obs_id);
        if (this.#canonical(obsId, entry) !== row.canonical_id) continue;
        if (state !== "settled") {
          this.#run(
            `UPDATE obs_carry SET state='waiting',print_candidate_id=NULL,print_moment_id=NULL,print_delivery=NULL,
 delivery_epoch=NULL,settled_at=NULL,updated_at=? WHERE carry_id=? AND origin_candidate_id=? AND state='reserved'`,
            now,
            row.carry_id!,
            row.origin_candidate_id!,
          );
        } else {
          this.#run(
            "UPDATE obs_carry SET state='printed',settled_at=?,updated_at=? WHERE carry_id=? AND origin_candidate_id=? AND state='reserved'",
            now,
            now,
            row.carry_id!,
            row.origin_candidate_id!,
          );
          this.#run(
            `UPDATE obs_delivery SET settlement_state='settled',updated_at=? WHERE obs_id=? AND canonical_id=? AND via_carry=1 AND settlement_state='pending'`,
            now,
            obsId,
            row.canonical_id!,
          );
        }
      }
    });
  }

  read(read: Read) {
    if (this.#throttled) {
      this.count("obs_throttled");
      return;
    }
    this.#write(() => {
      const id = this.#resolve(read.path);
      if (!id) return;
      const captured: Proof = {
        ...id,
        harness: read.harness,
        session_id: read.session,
        epoch: read.epoch,
        path: read.path,
        read_at: read.readAt,
        kind: read.kind,
        read_moment_id: read.momentId,
        captured_at: read.capturedAt ?? read.readAt,
      };
      if (read.toolUseId === null) {
        this.#publish(captured, "immediate");
        return;
      }
      const prev = statement(
        this.db,
        `SELECT epoch FROM obs_read_pending WHERE harness=? AND session_id=?
 AND path=? AND read_at=? AND pending_tool_use_id=?`,
      ).get(read.harness, read.session, read.path, read.readAt, read.toolUseId);
      if (prev && prev.epoch !== read.epoch) this.count("read_epoch_collision");
      this.#run(
        `INSERT INTO obs_read_pending VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
 ON CONFLICT DO UPDATE SET epoch=excluded.epoch,kind=excluded.kind,read_moment_id=excluded.read_moment_id,
 run_id=excluded.run_id,attempt_id=excluded.attempt_id,provider_turn_id=excluded.provider_turn_id,
 canonical_id=excluded.canonical_id,blob_sha=excluded.blob_sha,captured_at=excluded.captured_at
 WHERE ${evidenceOrder("excluded.", true)} < ${evidenceOrder("", true)}`,
        read.harness,
        read.session,
        read.epoch,
        read.path,
        read.readAt,
        read.toolUseId,
        read.kind,
        read.momentId,
        read.runId,
        read.attemptId,
        read.providerTurnId,
        id.canonical_id,
        id.blob_sha,
        captured.captured_at,
      );
    });
  }

  proof(
    harness: string,
    session: string,
    toolUseId: string,
    now: number,
    ok: boolean | null,
    owner: ReadOwner,
    verified?: ReadonlyArray<{
      path: string;
      kind: string;
      epoch: number;
      read_at: number;
      moment_id: number;
    }>,
  ) {
    this.#write(() => {
      const where = "harness=? AND session_id=? AND pending_tool_use_id=?";
      const key = [harness, session, toolUseId];
      const expired = this.#run(
        `DELETE FROM obs_read_pending WHERE ${where} AND read_at<?`,
        ...key,
        now - 60,
      );
      if (expired) this.count("read_expired", expired);
      if (ok === null) return;
      const rows = statement(
        this.db,
        `DELETE FROM obs_read_pending WHERE ${where} AND run_id=? AND attempt_id=? AND provider_turn_id=? RETURNING *`,
      ).all(...key, owner.runId, owner.attemptId, owner.providerTurnId);
      if (!ok) {
        this.count("read_rejected", rows.length);
        return;
      }
      for (const row of rows) {
        if (
          verified &&
          !verified.some(
            (v) =>
              v.path === row.path &&
              v.kind === row.kind &&
              v.epoch === row.epoch &&
              v.read_at === row.read_at &&
              v.moment_id === row.read_moment_id,
          )
        ) {
          this.count("read_inconsistent");
          continue;
        }
        this.#publish(row as Proof, "exit_code");
      }
    });
  }
  expireReads(now: number) {
    this.#observe(() => {
      const n = this.#run("DELETE FROM obs_read_pending WHERE read_at<?", now - 60);
      if (n) this.count("read_expired", n);
    });
  }

  #publish(r: Proof, by: "immediate" | "exit_code") {
    if (
      statement(
        this.db,
        `SELECT 1 FROM obs_moment WHERE moment_id=?
 AND (epoch IS NOT ? OR harness IS NOT ? OR session_id IS NOT ?)`,
      ).get(r.read_moment_id, r.epoch, r.harness, r.session_id)
    ) {
      this.count("read_inconsistent");
      return;
    }
    const key = [r.harness, r.session_id, r.path, r.read_at];
    const prev = statement(
      this.db,
      "SELECT epoch FROM obs_read WHERE harness=? AND session_id=? AND path=? AND read_at=?",
    ).get(...key);
    if (prev && prev.epoch !== r.epoch) this.count("read_epoch_collision");
    const attributed = statement(
      this.db,
      `SELECT m.obs_id,coalesce(c.settled_at,d.updated_at) AS settled
 FROM obs_delivery d JOIN obs_moment m USING(obs_id) JOIN obs_snapshot s USING(snapshot_fingerprint)
 LEFT JOIN obs_carry c ON d.via_carry=1 AND c.obs_id=d.obs_id AND c.canonical_id=d.canonical_id AND c.state='printed'
 WHERE d.canonical_id=? AND d.settlement_state='settled' AND m.host=coalesce(?,m.host)
 AND m.harness=? AND m.session_id=? AND m.source_kind='hook'
 AND CASE WHEN d.via_carry THEN c.delivery_epoch ELSE m.epoch END=?
 AND coalesce(c.settled_at,d.updated_at)<?
 AND EXISTS(SELECT 1 FROM json_each(CAST(s.docs_blob AS TEXT),'$.docs') doc
 WHERE doc.value->>'canonical_id'=d.canonical_id AND doc.value->>'blob_sha'=?)
 ORDER BY settled DESC,m.obs_id LIMIT 1`,
    ).get(r.canonical_id, this.#host, r.harness, r.session_id, r.epoch, r.read_at, r.blob_sha);

    // Compare complete evidence tuples, never splice fields from two reads sharing a PK.
    this.#run(
      `INSERT INTO obs_read VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
 ${mergeRead}`,
      ...key,
      r.epoch,
      r.canonical_id,
      r.blob_sha,
      r.captured_at,
      Number(full(r.kind)),
      r.read_moment_id,
      attributed?.obs_id ?? null,
      attributed ? r.read_at - Number(attributed.settled) : null,
      attributed ? "post_injection" : "organic",
      by,
    );
  }

  liveBytes() {
    const pages = (name: string) => Number(statement(this.db, "PRAGMA " + name).get()?.[name]);
    return (pages("page_count") - pages("freelist_count")) * pages("page_size");
  }
  prune(now: number) {
    let backlog = false;
    let liveBytes = 0,
      projectedBytes = 0;
    this.#observe(() => {
      this.expireReads(now);
      const cutoff = now - this.#days * 86400;
      const orphans = () =>
        this.#run(
          "DELETE FROM obs_snapshot WHERE NOT EXISTS (SELECT 1 FROM obs_moment m WHERE m.snapshot_fingerprint=obs_snapshot.snapshot_fingerprint)",
        );
      transaction(this.db, () => {
        this.#run(
          "DELETE FROM obs_moment WHERE rowid IN (SELECT rowid FROM obs_moment WHERE received_at<? ORDER BY received_at LIMIT 256)",
          cutoff,
        );
        this.#run(
          "DELETE FROM obs_read WHERE rowid IN (SELECT rowid FROM obs_read WHERE read_at<? ORDER BY read_at LIMIT 256)",
          cutoff,
        );
        orphans();
      });
      let bytes = this.liveBytes();
      const oldest = statement(this.db, "SELECT min(received_at) AS t FROM obs_moment").get()?.t;
      projectedBytes = Math.ceil(
        (bytes * this.#days * 86400) / Math.max(86400, now - Number(oldest ?? now)),
      );
      this.#pressure = projectedBytes >= 0.75 * this.#limit;
      for (let batch = 0; batch < 10 && bytes > this.#limit; batch++) {
        transaction(this.db, () => {
          const rows = this.#run(`DELETE FROM obs_moment WHERE rowid IN
 (SELECT rowid FROM obs_moment WHERE rowid != (SELECT rowid FROM obs_moment ORDER BY received_at DESC,rowid DESC LIMIT 1)
 ORDER BY received_at,rowid LIMIT 256)`);
          this.count("size_pruned", rows);
          this.#run(
            "DELETE FROM obs_read WHERE rowid IN (SELECT rowid FROM obs_read ORDER BY read_at LIMIT 256)",
          );
          orphans();
        });
        const previous = bytes;
        bytes = this.liveBytes();
        if (bytes >= previous) break;
      }
      this.#throttled = bytes > this.#limit;
      if (this.#throttled) this.count("obs_over_cap");
      this.db.exec("PRAGMA incremental_vacuum(256)");
      liveBytes = this.liveBytes();
      backlog =
        statement(
          this.db,
          `SELECT 1 WHERE EXISTS (SELECT 1 FROM obs_moment WHERE received_at<?)
      OR EXISTS (SELECT 1 FROM obs_read WHERE read_at<?)`,
        ).get(cutoff, cutoff) !== undefined;
      if (backlog || this.nightly || !this.#host || !this.#directory) return;
      const day = Math.floor(now / 86400);
      const previous = statement(
        this.db,
        `SELECT value FROM obs_meta
 WHERE key IN ('last_exported_day','first_day') ORDER BY key DESC LIMIT 1`,
      ).get();
      const baseline = previous
        ? Number(previous.value)
        : Math.floor(Number(oldest ?? now) / 86400);
      if (!previous) this.#run("INSERT INTO obs_meta VALUES ('first_day',?)", String(baseline));
      if (day <= baseline) return;

      const date = String(
        statement(this.db, "SELECT strftime('%Y%m%d',?,'unixepoch') as day").get(now)?.day,
      );
      this.nightly = this.export(NodePath.join(this.#directory, "obs-export"), this.#host, date)
        .then(() => {
          this.#run("INSERT OR REPLACE INTO obs_meta VALUES ('last_exported_day',?)", String(day));
          this.count("exported");
        })
        .catch(() => this.count("export_failed"))
        .finally(() => {
          this.nightly = undefined;
        });
    });
    for (const day of this.#daily.keys())
      if (day < Math.floor(now / 86400) - this.#days) this.#daily.delete(day);
    return {
      dailyCoverage: Array.from(this.#daily, ([day, counts]) => ({
        day: DateTime.formatIsoDate(DateTime.makeUnsafe(day * 86400000)),
        ...counts,
        coverage: (counts.eligible - counts.sampled_out) / counts.eligible,
      })),
      liveBytes,
      projectedBytes,
      backlog,
      throttled: this.#throttled,
      counters: Object.fromEntries(this.counters),
    };
  }

  async export(directory: string, host: string, day: string) {
    if (!/^[a-zA-Z0-9._-]+$/.test(host) || !/^\d{8}$/.test(day))
      throw new Error("Invalid observation export name");
    // Only the sanitized main file is ever linked into the sync tree.
    const parent = NodePath.dirname(NodePath.resolve(directory));
    NodeFS.mkdirSync(parent, { recursive: true, mode: 0o700 });
    using tmp = NodeFS.mkdtempDisposableSync(NodePath.join(parent, ".private-obs-"));
    const file = NodePath.join(tmp.path, "backup.sqlite");
    await NodeSqlite.backup(this.db, file);
    const needles = new Set(["obs_read_pending"]);
    {
      using copy = new NodeSqlite.DatabaseSync(file);
      copy.exec("PRAGMA journal_mode=DELETE");
      for (const row of copy
        .prepare(`SELECT DISTINCT pending_tool_use_id AS token FROM obs_read_pending
 UNION SELECT path FROM obs_read_pending EXCEPT SELECT path FROM obs_read`)
        .all()) {
        if (typeof row.token === "string" && row.token.length >= 12) needles.add(row.token);
      }
      copy.exec("DROP TABLE IF EXISTS obs_read_pending; DROP TABLE obs_meta; VACUUM;");
    }
    {
      using check = new NodeSqlite.DatabaseSync(file, { readOnly: true });
      if (check.prepare("SELECT 1 FROM sqlite_schema WHERE name='obs_read_pending'").get())
        throw new Error("Unsafe observation backup");
    }
    await scanExport(file, needles);
    NodeFS.mkdirSync(directory, { recursive: true, mode: 0o700 });
    const target = NodePath.join(directory, host + "-" + day + ".sqlite");
    NodeFS.chmodSync(file, 0o600);
    NodeFS.linkSync(file, target);
    return target;
  }
}

async function scanExport(file: string, needles: Set<string>) {
  const sentinels = Array.from(needles, (s) => Buffer.from(s));
  const overlap = Math.max(...sentinels.map((s) => s.length)) - 1;
  let tail = Buffer.alloc(0);
  for await (const part of NodeFS.createReadStream(file)) {
    // SQLite header bytes 18 and 19 must both indicate rollback mode, not WAL.
    if (!tail.length && (part[18] !== 1 || part[19] !== 1))
      throw new Error("Unsafe observation export");
    const bytes = Buffer.concat([tail, part]);
    if (sentinels.some((s) => bytes.includes(s))) throw new Error("Unsafe observation export");
    tail = bytes.subarray(-overlap);
  }
}

/** Offline only: import the sanitized main file, never a live database or its journal. */
export async function ingestSanitizedExport(file: string, destination: NodeSqlite.DatabaseSync) {
  if (
    !/^[a-zA-Z0-9._-]+-\d{8}\.sqlite$/.test(NodePath.basename(file)) ||
    !NodeFS.lstatSync(file).isFile() ||
    ["-wal", "-shm", "-journal"].some((ext) => NodeFS.existsSync(file + ext))
  ) {
    throw new Error("Unsafe observation export");
  }
  await scanExport(file, new Set(["obs_read_pending"]));
  migratePartial(destination);
  const source = NodeURL.pathToFileURL(file);
  source.search = "?mode=ro&immutable=1";
  destination.prepare("ATTACH ? AS sanitized").run(source.href);
  try {
    transaction(destination, () => {
      if (
        destination
          .prepare(`SELECT 1 FROM sanitized.sqlite_schema WHERE
 type IN ('view','trigger') OR (type='table' AND name NOT IN
 ('obs_moment','obs_snapshot','obs_delivery','obs_carry','obs_read'))`)
          .get()
      )
        throw new Error("Unsafe observation export");
      destination.exec(observations(true));
      destination.exec(`
INSERT INTO obs_snapshot SELECT * FROM sanitized.obs_snapshot WHERE true ON CONFLICT DO NOTHING;
INSERT INTO obs_moment SELECT * FROM sanitized.obs_moment WHERE true ON CONFLICT(obs_id) DO UPDATE SET
 moment_id=excluded.moment_id, epoch=excluded.epoch WHERE moment_id IS NULL;
INSERT INTO obs_delivery SELECT * FROM sanitized.obs_delivery WHERE true ON CONFLICT DO UPDATE SET
 delivery_form=excluded.delivery_form,settlement_state=excluded.settlement_state,
 via_carry=excluded.via_carry,updated_at=excluded.updated_at WHERE excluded.updated_at>updated_at;
INSERT INTO obs_carry SELECT * FROM sanitized.obs_carry WHERE true ON CONFLICT DO UPDATE SET
 delivery_epoch=excluded.delivery_epoch,settled_at=excluded.settled_at,state=excluded.state,
 print_candidate_id=excluded.print_candidate_id,print_moment_id=excluded.print_moment_id,
 print_delivery=excluded.print_delivery,attempts=excluded.attempts,updated_at=excluded.updated_at
 WHERE excluded.updated_at>updated_at;
INSERT INTO obs_read SELECT * FROM sanitized.obs_read WHERE true ${mergeRead};`);
    });
  } finally {
    destination.exec("DETACH sanitized");
  }
}
