/**
 * One environment's ContextMD serving state in `<base>/userdata/contextmd.sqlite`, per ContextMD
 * Spec #3. Each method is one short synchronous transaction, so hooks serialize on the event loop.
 * Budgets key by run; replies stay reserved until settled; must-know denies lift on a full read.
 */
import type * as NodeSqlite from "node:sqlite";

import type { ObsSink } from "./ObsSink.ts";
import type { CueReply } from "./Cue.ts";
import { resolvePolicy, type Collection, type Policy } from "./Policy.ts";
import { tooLateAfterAction, type Candidate, type Selection } from "./Selection.ts";

export const SERVE_BUDGET_BYTES = 8_000;
export const DENY_BUDGET_BYTES = 2_000;
/**
 * Serve budget that targets inlined in denies leave for Cue and Library cards. In 336 Claude runs
 * with a deny (rocky, December 2026) none served more than this after its first deny.
 */
const INLINE_KEEPS_SERVE_BYTES = 2_000;
const DENY_CAP = 3;
/** A denied call is projected within seconds; after this a deny without its item stays unproven. */
const CHECK_GIVE_UP_SECONDS = 60;
/** Read kinds that lift a pointer rule: the agent saw the whole target. */
const FULL_READS: ReadonlySet<string> = new Set(["read_tool", "shell_full"]);

const SCHEMA = `
CREATE TABLE IF NOT EXISTS sessions (harness TEXT NOT NULL, session TEXT NOT NULL, epoch INTEGER NOT NULL,
  PRIMARY KEY (harness, session));
CREATE TABLE IF NOT EXISTS budgets (run_id TEXT PRIMARY KEY, serve_used INTEGER NOT NULL DEFAULT 0,
  deny_used INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS deliveries (delivery TEXT PRIMARY KEY, harness TEXT NOT NULL, moment_id INTEGER,
  stage TEXT NOT NULL, status INTEGER NOT NULL, body TEXT, run_id TEXT, serve_bytes INTEGER NOT NULL DEFAULT 0,
  deny_bytes INTEGER NOT NULL DEFAULT 0, created_at REAL NOT NULL, expires_at REAL NOT NULL, settled_at REAL);
CREATE INDEX IF NOT EXISTS deliveries_reserved ON deliveries(expires_at) WHERE stage = 'reserved';
CREATE INDEX IF NOT EXISTS deliveries_applying ON deliveries(created_at) WHERE stage = 'applying';
CREATE TABLE IF NOT EXISTS claims (delivery TEXT NOT NULL, kind TEXT NOT NULL, harness TEXT NOT NULL,
  session TEXT NOT NULL, epoch INTEGER NOT NULL, run_id TEXT, entry TEXT NOT NULL, version TEXT NOT NULL,
  rule TEXT, whole INTEGER NOT NULL, settled INTEGER NOT NULL DEFAULT 0, candidate_id INTEGER NOT NULL,
  evidence TEXT, tool_use_id TEXT, probe TEXT, checked TEXT);
CREATE INDEX IF NOT EXISTS claims_delivery ON claims(delivery);
CREATE INDEX IF NOT EXISTS claims_session_epoch ON claims(harness, session, epoch);
CREATE INDEX IF NOT EXISTS claims_entry ON claims(run_id, epoch, entry, version) WHERE settled = 1;
-- A session can resume after the serving log expires. Keep only the current epoch's dedup keys.
CREATE TABLE IF NOT EXISTS pruned_claims (harness TEXT NOT NULL, session TEXT NOT NULL,
  epoch INTEGER NOT NULL, entry TEXT NOT NULL, version TEXT NOT NULL,
  PRIMARY KEY (harness, session, epoch, entry, version)) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS forget_pruned_claims AFTER UPDATE OF epoch ON sessions
WHEN NEW.epoch != OLD.epoch
BEGIN
  DELETE FROM pruned_claims WHERE harness = OLD.harness AND session = OLD.session AND epoch = OLD.epoch;
END;
CREATE TABLE IF NOT EXISTS deny_state (harness TEXT NOT NULL, session TEXT NOT NULL, epoch INTEGER NOT NULL,
  entry TEXT NOT NULL, version TEXT NOT NULL, rule_kind TEXT NOT NULL, target TEXT,
  denies INTEGER NOT NULL DEFAULT 0, lifted INTEGER NOT NULL DEFAULT 0, lift_outcome TEXT,
  first_denied_at REAL, lifted_at REAL, PRIMARY KEY (harness, session, epoch, entry, version));
CREATE TABLE IF NOT EXISTS reads (harness TEXT NOT NULL, session TEXT NOT NULL, epoch INTEGER NOT NULL,
  path TEXT NOT NULL, kind TEXT NOT NULL, moment_id INTEGER NOT NULL, read_at REAL NOT NULL,
  pending_tool_use_id TEXT, pending_run_id TEXT, pending_attempt_id TEXT, pending_provider_turn_id TEXT);
CREATE INDEX IF NOT EXISTS reads_path ON reads(harness, session, epoch, path);
CREATE TABLE IF NOT EXISTS carries (id INTEGER PRIMARY KEY, harness TEXT NOT NULL, session TEXT NOT NULL,
  run_id TEXT NOT NULL, entry TEXT NOT NULL, version TEXT NOT NULL, text TEXT NOT NULL,
  candidate_id INTEGER NOT NULL, state TEXT NOT NULL, delivery TEXT, created_at REAL NOT NULL);
CREATE INDEX IF NOT EXISTS carries_session ON carries(harness, session, state);
CREATE TABLE IF NOT EXISTS moments (id INTEGER PRIMARY KEY, received_at REAL NOT NULL, harness TEXT,
  kind TEXT, session TEXT, thread_id TEXT, run_id TEXT, tool_use_id TEXT, epoch INTEGER,
  holdout INTEGER, status TEXT NOT NULL, reason TEXT, owners_json TEXT,
  cue_adapter TEXT, server_ms REAL, delivery TEXT);
CREATE INDEX IF NOT EXISTS moments_thread ON moments(thread_id, received_at);
CREATE INDEX IF NOT EXISTS moments_session ON moments(harness, session, received_at);
CREATE TABLE IF NOT EXISTS candidates (id INTEGER PRIMARY KEY, moment_id INTEGER NOT NULL,
  matcher TEXT NOT NULL, entry TEXT, version TEXT, key TEXT, seam TEXT, stage TEXT, outcome TEXT NOT NULL,
  reason TEXT, score REAL, bytes INTEGER, extra_json TEXT, served_at REAL);
CREATE INDEX IF NOT EXISTS candidates_moment ON candidates(moment_id);
CREATE INDEX IF NOT EXISTS candidates_entry ON candidates(entry, served_at);
CREATE TABLE IF NOT EXISTS heartbeats (at REAL PRIMARY KEY);
CREATE TABLE IF NOT EXISTS cue_down (url TEXT PRIMARY KEY, since REAL NOT NULL);
CREATE TABLE IF NOT EXISTS installations (
  harness TEXT NOT NULL, session TEXT NOT NULL, thread_id TEXT, site TEXT NOT NULL,
  text TEXT NOT NULL, entry TEXT NOT NULL, version TEXT NOT NULL, bytes INTEGER NOT NULL,
  owners_json TEXT, created_at REAL NOT NULL, consumed_run TEXT, consumed_candidate INTEGER,
  PRIMARY KEY (harness, session));
`;

/** Columns added after a table first shipped: created on open when an older state file lacks them. */
const ADDED_COLUMNS: ReadonlyArray<readonly [table: string, column: string, type: string]> = [
  ["reads", "pending_run_id", "TEXT"],
  ["reads", "pending_attempt_id", "TEXT"],
  ["reads", "pending_provider_turn_id", "TEXT"],
  ["moments", "cue_status", "TEXT"],
  ["moments", "cue_ms", "REAL"],
  ["moments", "cue_wait_ms", "REAL"],
  ["moments", "cue_json", "TEXT"],
  ["moments", "source", "TEXT"],
  ["claims", "pointer_only", "INTEGER NOT NULL DEFAULT 0"],
  ["pruned_claims", "pointer_only", "INTEGER NOT NULL DEFAULT 0"],
  ["carries", "pointer_only", "INTEGER NOT NULL DEFAULT 0"],
  ["carries", "matcher", "TEXT"],
  ["carries", "score", "REAL"],
  ["carries", "target", "TEXT"],
  ["deliveries", "transcript_path", "TEXT"],
  ["deliveries", "native_turn", "TEXT"],
  ["deliveries", "shown", "TEXT"],
  ["deliveries", "shown_json", "TEXT"],
  ["deliveries", "shown_next", "REAL"],
  ["candidates", "delivery", "TEXT"],
];

/** Cue's part of one moment: its reply, and the candidate each scored entry would be. */
export interface CueMoment {
  readonly obsId?: string;
  readonly reply: CueReply;
  readonly policy?: Policy;
  readonly candidates: ReadonlyArray<Candidate & { collection: Collection }>;
}

/** How the moment joined to Chromeria: a running run, or why it did not. */
export type RunJoin =
  | { readonly type: "run"; readonly runId: string; readonly threadId: string }
  | { readonly type: "unjoined" }
  | { readonly type: "ambiguous" };

export interface MomentInput {
  readonly deliveryMode?: "hook" | "retained_startup";
  readonly harness: string;
  readonly delivery: string;
  readonly pointerDelivery?: string;
  readonly selection: Selection;
  readonly join: RunJoin;
  /**
   * The join is the finished run a late call began in, while the session runs another: the call is
   * logged there but neither expires nor queues the session's carries.
   */
  readonly historical?: boolean;
  readonly readOwner?: ReadOwner | null;
  /** Projected exit status of earlier calls whose reads are pending (Codex). */
  readonly readChecks?: ReadonlyArray<ReadCheck>;
  /** Cue's reply for this moment, when Cue was asked. */
  readonly cue?: CueMoment | null;
  readonly now: number;
  readonly startedAt: number;
}

export type Reply = ({ readonly status: 200; readonly body: string } | { readonly status: 204 }) & {
  readonly momentId?: number;
};

/** Immutable bytes installed into a native Grok session, rather than a transient hook reply. */
export interface SessionInstructions {
  readonly entry: string;
  readonly version: string;
  readonly text: string;
  readonly bytes: number;
  readonly owners: Readonly<Record<string, string | null>>;
}

interface NativeForkInput {
  readonly harness: "codex" | "claude" | "opencode";
  readonly source: string;
  readonly target: string;
  readonly threadId: string;
  readonly runId: string;
  readonly line: Candidate;
  readonly boundaryAt: number;
  readonly compactions: ReadonlyArray<{
    readonly runId: string | null;
    readonly startedAt: number;
  }>;
  readonly reverted: ReadonlySet<string>;
  readonly now: number;
  readonly delivery: string;
}

interface InstallationRow {
  readonly entry: string;
  readonly version: string;
  readonly text: string;
  readonly bytes: number;
  readonly owners_json: string | null;
  readonly consumed_run: string | null;
}

/** A moment that was not served: why, and what of it was known by then, for the log. */
export interface Unserved {
  readonly harness: string | null;
  readonly delivery: string | null;
  readonly status:
    | "unjoined"
    | "ambiguous"
    | "unmapped"
    | "bad_config"
    | "bad_event"
    | "oversize"
    | "unauthorized"
    | "bad_request"
    | "over_budget";
  readonly reason?: string;
  readonly source?: string | null;
  readonly kind?: string;
  readonly session?: string;
  readonly toolUseId?: string | null;
  readonly threadId?: string | null;
  readonly runId?: string | null;
  readonly now: number;
  readonly startedAt: number;
}

const utf8 = (text: string) => Buffer.byteLength(text, "utf8");
const nativeField = (value: string | null | undefined) =>
  value && utf8(value) <= 4096 ? value : null;

/** A harness's cut mark: Grok ends a clipped hook reason with `… [+N chars]`. */
const CUT_MARK = /…\s*\[\+\d+ chars\]/u;
/**
 * The model saw the start of this deny, cut by the harness: before the cut mark the text
 * holds the probe's opening and then only more of the probe.
 */
const shownCut = (text: string, probe: string) => {
  const mark = CUT_MARK.exec(text);
  if (mark === null) return false;
  const seen = text.slice(0, mark.index);
  const start = seen.indexOf(probe.slice(0, Math.min(40, probe.length)));
  return start >= 0 && probe.startsWith(seen.slice(start));
};

/** The longest prefix of `text` within `bytes` UTF-8 bytes, never splitting a character. */
const cutBytes = (text: string, bytes: number) => {
  const buf = Buffer.from(text, "utf8").subarray(0, Math.max(0, bytes));
  return buf.toString("utf8").replace(/�$/u, "");
};

/** 10% of sessions are the Cue holdout arm, fixed per harness and session (FNV-1a). */
export const isHoldout = (harness: string, session: string) => {
  let hash = 0x811c9dc5;
  for (const byte of Buffer.from(`${harness}\0${session}`, "utf8")) {
    hash = Math.imul(hash ^ byte, 0x01000193) >>> 0;
  }
  return hash % 10 === 0;
};

/** Fill a profile template: string leaves `{{text}}` and `{{event}}` take the values. */
const renderTemplate = (template: unknown, values: { text: string; event: string }): unknown => {
  if (template === "{{text}}") return values.text;
  if (template === "{{event}}") return values.event;
  if (Array.isArray(template)) return template.map((t) => renderTemplate(t, values));
  if (template !== null && typeof template === "object") {
    return Object.fromEntries(
      Object.entries(template).map(([k, v]) => [k, renderTemplate(v, values)]),
    );
  }
  return template;
};

interface CandidateRow {
  readonly delivery?: string;
  readonly matcher: string;
  readonly entry?: string | null;
  readonly version?: string | null;
  readonly key?: string | null;
  readonly seam?: string | null;
  readonly stage?: string | null;
  readonly outcome: string;
  readonly reason?: string | null;
  readonly score?: number | null;
  readonly bytes?: number | null;
  readonly extra?: Record<string, unknown>;
}

/** Collects the parts of one output under the per-output byte limit and one budget. */
class Composer {
  readonly parts: Array<{ text: string; claim: Claim; startup: boolean }> = [];
  private head: string;
  private readonly limit: number;
  private budgetLeft: number;
  private used: number;
  private startupUsed = 0;
  private readonly startupLimit: number;
  constructor(head: string, limit: number, budgetLeft: number, startupLimit = limit) {
    this.head = head;
    this.limit = limit;
    this.startupLimit = Math.max(limit, startupLimit);
    this.budgetLeft = budgetLeft;
    this.used = utf8(head);
  }
  private cost = (text: string) => utf8(text) + 2;
  private outputLimit = (startup: boolean) =>
    startup || this.startupUsed > 0 ? this.startupLimit : this.limit;
  private budgetCost = (text: string) =>
    this.cost(text) + (this.parts.some((p) => !p.startup) ? 0 : utf8(this.head));
  fits = (text: string, startup = false) =>
    !this.overLimit(text, startup) && (startup || this.budgetCost(text) <= this.budgetLeft);
  overLimit = (text: string, startup = false) =>
    this.used + this.cost(text) > this.outputLimit(startup) ||
    (!startup && this.used - this.startupUsed + this.cost(text) > this.limit);
  exceedsLimitAlone = (text: string, startup = false) =>
    utf8(this.head) + this.cost(text) > (startup ? this.startupLimit : this.limit);
  add = (text: string, claim: Claim, startup = false) => {
    if (startup) this.startupUsed += this.cost(text);
    else this.budgetLeft -= this.budgetCost(text);
    this.used += this.cost(text);
    this.parts.push({ text, claim, startup });
  };
  /** Startup files keep their budget exemption even when carried to a later hook. */
  budgetBytes = () => {
    const normal = this.parts.filter((p) => !p.startup);
    if (normal.length === 0) return 0;
    return utf8((this.head ? this.head + "\n\n" : "") + normal.map((p) => p.text).join("\n\n"));
  };
  /** Room left for one more part under the output limit. */
  room = () => this.limit - this.used - 2;
  /** Ordinary text leaves the configured whole pointer's headroom intact. */
  keepBack = (bytes: number) => {
    this.budgetLeft -= bytes;
  };
  /** Give up the head for a first part that cannot fit beside it. */
  dropHead = () => {
    if (this.parts.length > 0) return;
    this.used -= utf8(this.head);
    this.head = "";
  };
  text = () => {
    if (this.parts.length === 0) return null;
    const body = this.parts.map((p) => p.text).join("\n\n");
    return this.head ? `${this.head}\n\n${body}` : body;
  };
}

export interface ReadOwner {
  readonly runId: string;
  readonly attemptId: string;
  readonly providerTurnId: string;
}

export interface PendingRead extends ReadOwner {
  readonly toolUseId: string;
}

/** Whether a call with pending reads finished successfully: null while unknown. */
export interface ReadCheck extends PendingRead {
  readonly ok: boolean | null;
}

/** What the projection showed for one settled deny. */
export interface DenyCheck {
  readonly claim: number;
  readonly toolUseId: string;
  readonly probe: string;
}

/** A delivery and its moment, independent of claims that release may remove. */
export interface ShownCheck {
  readonly delivery: string;
  readonly harness: string;
  readonly session: string;
  readonly body: string;
  readonly call: string | null;
  readonly turn: string | null;
  readonly path: string | null;
  readonly createdAt: number;
  readonly settledAt: number | null;
  readonly shownJson: string | null;
}

const SHOWN_SELECT = `SELECT d.delivery, d.harness, m.session, d.body, m.tool_use_id AS call,
  d.native_turn AS turn, d.transcript_path AS path, d.created_at AS createdAt,
  d.settled_at AS settledAt, d.shown_json AS shownJson
  FROM deliveries d JOIN moments m ON m.id = d.moment_id`;

interface Claim {
  readonly kind: "serve" | "deny" | "start";
  readonly entry: string;
  readonly version: string;
  readonly rule: string | null;
  readonly whole: boolean;
  candidateId: number;
  readonly pointerOnly?: boolean;
  readonly carry?: { id: number; candidate_id: number };
  readonly probe?: string;
}

/** Batched deletes `pruneOld` runs on the event loop; each must find its rows through an index. */
export const PRUNE_OLD_SQL = {
  candidates: `DELETE FROM candidates
   WHERE id IN (
     SELECT c.id FROM candidates c
     JOIN moments m ON m.id = c.moment_id
     WHERE m.received_at < ?
       AND (c.matcher != 'great_library' OR c.stage = 'expired')
       AND (c.stage IS NULL OR c.stage NOT IN ('reserved', 'applying'))
     LIMIT ?
   )`,
  claims: `DELETE FROM claims
   WHERE delivery IN (
     SELECT d.delivery FROM deliveries d
     WHERE d.created_at < ?
       AND d.stage NOT IN ('reserved', 'applying')
       AND NOT EXISTS (
         SELECT 1 FROM claims c JOIN candidates k ON k.id = c.candidate_id
         WHERE c.delivery = d.delivery AND k.matcher = 'great_library'
       )
     LIMIT ?
   )`,
  deliveries: `DELETE FROM deliveries
   WHERE rowid IN (
     SELECT d.rowid FROM deliveries d
     WHERE d.created_at < ?
       AND d.stage NOT IN ('reserved', 'applying')
       AND NOT EXISTS (
         SELECT 1 FROM claims c JOIN candidates k ON k.id = c.candidate_id
         WHERE c.delivery = d.delivery AND k.matcher = 'great_library'
       )
     LIMIT ?
   )`,
  moments: `DELETE FROM moments
   WHERE id IN (
     SELECT m.id FROM moments m
     WHERE m.received_at < ?
       AND NOT EXISTS (SELECT 1 FROM candidates c WHERE c.moment_id = m.id)
       AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.moment_id = m.id)
     LIMIT ?
   )`,
  reads: `DELETE FROM reads
   WHERE rowid IN (
     SELECT rowid FROM reads WHERE read_at < ? AND pending_tool_use_id IS NULL LIMIT ?
   )`,
} as const;

type Observer = Pick<
  ObsSink,
  | "attach"
  | "delivery"
  | "settle"
  | "createCarry"
  | "reserveCarry"
  | "endCarry"
  | "read"
  | "proof"
  | "expireReads"
>;

export class ServingState {
  private observer: Observer | undefined;
  private notices: Array<(sink: Observer) => void> = [];
  private deciding: { now: number; momentId: number; obsId: string | undefined } | undefined;

  setObserver(observer: Observer) {
    this.observer = observer;
  }

  private notify(event: (sink: Observer) => void) {
    if (this.observer) this.notices.push(event);
  }

  private readonly db: NodeSqlite.DatabaseSync;
  private readonly stmts = new Map<string, NodeSqlite.StatementSync>();
  private readonly recent204 = new Set<string>();
  private lastOwnersJson: string | null = null;
  constructor(db: NodeSqlite.DatabaseSync) {
    this.db = db;
    // Takes effect only while the file is empty. `t3 doctor --fix` converts an existing file.
    db.exec("PRAGMA auto_vacuum = INCREMENTAL");
    db.exec("PRAGMA journal_mode = WAL");
    db.exec("PRAGMA synchronous = NORMAL");
    db.exec("PRAGMA temp_store = MEMORY");
    db.exec("PRAGMA busy_timeout = 100");
    db.exec(SCHEMA);
    for (const [table, column, type] of ADDED_COLUMNS) {
      const has = (
        db.prepare(`SELECT name FROM pragma_table_info('${table}')`).all() as Array<{
          name: string;
        }>
      ).some((c) => c.name === column);
      if (!has) db.exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${type}`);
    }
    db.exec(`CREATE INDEX IF NOT EXISTS deliveries_shown_due
      ON deliveries(shown_next) WHERE shown_next IS NOT NULL`);
    db.exec(`CREATE INDEX IF NOT EXISTS candidates_delivery
      ON candidates(delivery) WHERE delivery IS NOT NULL`);
    db.exec(`CREATE INDEX IF NOT EXISTS candidates_moment_reserved
      ON candidates(moment_id) WHERE stage = 'reserved'`);
    db.exec(`CREATE INDEX IF NOT EXISTS reads_pending
      ON reads(pending_tool_use_id, read_at) WHERE pending_tool_use_id IS NOT NULL`);
    db.exec(`CREATE INDEX IF NOT EXISTS claims_pending_deny
      ON claims(harness, session) WHERE kind = 'deny' AND settled = 1 AND evidence = 'projection' AND checked IS NULL`);
    db.exec("CREATE INDEX IF NOT EXISTS claims_candidate ON claims(candidate_id)");
    db.exec(`CREATE INDEX IF NOT EXISTS moments_received_at
      ON moments(received_at)`);
    // pruneOld runs on the event loop; without these it scans deliveries once per old moment.
    db.exec("CREATE INDEX IF NOT EXISTS deliveries_moment ON deliveries(moment_id)");
    db.exec("CREATE INDEX IF NOT EXISTS deliveries_created ON deliveries(created_at)");
    db.exec(`CREATE INDEX IF NOT EXISTS reads_settled_at
      ON reads(read_at) WHERE pending_tool_use_id IS NULL`);
    // Before user_version 1, moments.server_ms held seconds; convert those rows once.
    this.tx(() => {
      const { user_version } = this.get<{ user_version: number }>("PRAGMA user_version")!;
      if (user_version < 1) {
        db.exec("UPDATE moments SET server_ms = server_ms * 1000");
      }
      if (user_version < 2) {
        // A body claim outranks a pointer regardless of pruning order.
        db.exec(`
          DROP TRIGGER IF EXISTS retain_settled_claim;
          CREATE TRIGGER retain_settled_claim AFTER DELETE ON claims
          WHEN OLD.settled = 1 AND EXISTS (
            SELECT 1 FROM sessions WHERE harness = OLD.harness AND session = OLD.session AND epoch = OLD.epoch
          )
          BEGIN
            INSERT INTO pruned_claims (harness, session, epoch, entry, version, pointer_only)
              VALUES (OLD.harness, OLD.session, OLD.epoch, OLD.entry, OLD.version, OLD.pointer_only)
              ON CONFLICT DO UPDATE SET pointer_only = min(pointer_only, excluded.pointer_only);
          END;
          PRAGMA user_version = 2;
        `);
      }
    });
  }

  private stmt(sql: string): NodeSqlite.StatementSync {
    let prepared = this.stmts.get(sql);
    if (prepared === undefined) {
      prepared = this.db.prepare(sql);
      this.stmts.set(sql, prepared);
    }
    return prepared;
  }

  private remember204(delivery: string) {
    if (this.recent204.size >= 4096) {
      const oldest = this.recent204.values().next().value;
      if (oldest !== undefined) this.recent204.delete(oldest);
    }
    this.recent204.add(delivery);
  }

  private tx<A>(f: () => A): A {
    this.db.exec("BEGIN IMMEDIATE");
    const notices = this.notices;
    let result: A;
    try {
      result = f();
      this.db.exec("COMMIT");
    } catch (cause) {
      this.db.exec("ROLLBACK");
      throw cause;
    } finally {
      this.notices = [];
      this.deciding = undefined;
    }
    const observer = this.observer;
    if (observer) {
      for (const event of notices) {
        try {
          event(observer);
        } catch {
          // A telemetry failure must not change a committed hook reply.
        }
      }
    }
    return result;
  }

  private get<T>(sql: string, ...params: Array<string | number | null>): T | undefined {
    return this.stmt(sql).get(...params) as T | undefined;
  }

  private all<T>(sql: string, ...params: Array<string | number | null>): T[] {
    return this.stmt(sql).all(...params) as T[];
  }

  private run(sql: string, ...params: Array<string | number | null>) {
    return this.stmt(sql).run(...params);
  }

  /** The stored reply of a delivery id already handled, so a repeated delivery is not charged twice. */
  replayed(delivery: string, pointerDelivery?: string): Reply | undefined {
    const row = this.get<{ status: number; body: string | null }>(
      "SELECT status, body FROM deliveries WHERE delivery = ?",
      delivery,
    );
    const pointer =
      pointerDelivery === undefined
        ? undefined
        : this.get<{ status: number; body: string | null }>(
            "SELECT status, body FROM deliveries WHERE delivery = ?",
            pointerDelivery,
          );
    if (!row) {
      if (pointer?.status === 200 && pointer.body !== null) {
        return { status: 200, body: pointer.body };
      }
      return this.recent204.has(delivery) ? { status: 204 } : undefined;
    }
    const ordinary: Reply =
      row.status === 200 && row.body !== null ? { status: 200, body: row.body } : { status: 204 };
    return pointer?.status === 200 && pointer.body !== null
      ? {
          status: 200,
          body: JSON.stringify({
            ...(ordinary.status === 200 ? JSON.parse(ordinary.body) : {}),
            ...JSON.parse(pointer.body),
          }),
        }
      : ordinary;
  }

  heartbeat(now: number) {
    const updated = this.run(
      "UPDATE heartbeats SET at = ? WHERE rowid = (SELECT MIN(rowid) FROM heartbeats)",
      now,
    );
    if (Number(updated.changes) === 0) {
      this.run("INSERT OR IGNORE INTO heartbeats (at) VALUES (?)", now);
    }
  }

  /**
   * Prune historical serving log rows older than `retentionDays` in bounded batches so the DB
   * stays compact without stalling the event loop. Preserves active reservations, unchecked shown
   * rows, and Great Library receipts. Returns the number of rows deleted in this batch.
   */
  pruneOld(now: number, retentionDays = 14, batchLimit = 2000): number {
    const cutoff = now - retentionDays * 86_400;
    const pruned = this.tx(() => {
      let deleted = 0;
      for (const sql of Object.values(PRUNE_OLD_SQL)) {
        deleted += Number(this.run(sql, cutoff, batchLimit).changes);
      }
      deleted += Number(
        this.run("DELETE FROM heartbeats WHERE at < (SELECT MAX(at) FROM heartbeats)").changes,
      );
      return deleted;
    });
    this.returnFreePages();
    return pruned;
  }

  /** Bounded, because it runs on the event loop: 256 pages is 1 MiB. */
  private returnFreePages() {
    const { auto_vacuum } = this.get<{ auto_vacuum: number }>("PRAGMA auto_vacuum")!;
    if (auto_vacuum !== 2) return;
    const { freelist_count } = this.get<{ freelist_count: number }>("PRAGMA freelist_count")!;
    if (freelist_count > 0) this.db.exec("PRAGMA incremental_vacuum(256)");
  }

  /** Whether this machine last saw Cue's connect fail and has not had a health document since. */
  cueDown(url: string): boolean {
    return this.get<{ url: string }>("SELECT url FROM cue_down WHERE url = ?", url) !== undefined;
  }

  /** Remember a connect failure so the next process skips Cue until health returns. */
  markCueDown(url: string, now: number) {
    this.run("INSERT OR REPLACE INTO cue_down (url, since) VALUES (?, ?)", url, now);
  }

  clearCueDown(url: string) {
    this.run("DELETE FROM cue_down WHERE url = ?", url);
  }

  /** Log a moment that was not served for a reason outside selection. */
  logUnserved(u: Unserved) {
    this.tx(() => {
      this.insertMoment({
        harness: u.harness,
        status: u.status,
        delivery: u.delivery,
        reason: u.reason ?? null,
        now: u.now,
        startedAt: u.startedAt,
        ...(u.kind === undefined ? {} : { kind: u.kind }),
        ...(u.session === undefined ? {} : { session: u.session }),
        source: u.source ?? null,
        toolUseId: u.toolUseId ?? null,
        threadId: u.threadId ?? null,
        runId: u.runId ?? null,
      });
    });
  }

  /**
   * The hook dropped this reply before the model saw it. Release that one
   * reservation now, the same way a missed settle deadline does. A settled,
   * already released, or unknown delivery is left alone.
   */
  releaseReservation(delivery: string, now?: number): boolean {
    return this.tx(() => {
      const d = this.get<{ stage: string }>(
        "SELECT stage FROM deliveries WHERE delivery = ?",
        delivery,
      );
      if (d?.stage !== "reserved" || this.isPointerDelivery(delivery)) return false;
      this.release(delivery, now);
      return true;
    });
  }

  /** Release overdue reservations and expire abandoned pointer saves. */
  releaseStale(now: number) {
    this.tx(() => {
      // OpenCode can save a pointer well past the hook deadline. Allow a day for confirmation.
      const stale = this.all<{ delivery: string }>(
        `SELECT delivery FROM deliveries WHERE stage = 'reserved' AND expires_at < ?
         UNION ALL SELECT delivery FROM deliveries WHERE stage = 'applying' AND created_at < ?`,
        now,
        now - 86_400,
      );
      for (const { delivery } of stale) this.release(delivery, now, "expired");
      this.expireChecks(now);
      this.notify((sink) => sink.expireReads(now));
      this.run(
        "DELETE FROM reads WHERE pending_tool_use_id IS NOT NULL AND read_at < ?",
        now - CHECK_GIVE_UP_SECONDS,
      );
    });
  }

  /**
   * A settled deny whose evidence never arrived (no projected item, an unknown item type,
   * no tool-use id) stops waiting after `CHECK_GIVE_UP_SECONDS`: logged `unverified` and
   * counted toward the cap, so an agent is never denied forever.
   */
  private expireChecks(now: number) {
    const overdue = this.all<{ claim: number; candidate_id: number }>(
      `SELECT c.rowid AS claim, c.candidate_id FROM claims c JOIN deliveries d ON d.delivery = c.delivery
       WHERE c.kind = 'deny' AND c.settled = 1 AND c.evidence = 'projection' AND c.checked IS NULL
         AND d.created_at < ?`,
      now - CHECK_GIVE_UP_SECONDS,
    );
    for (const o of overdue) {
      if (!this.adjudicate(o.claim, "unverified")) continue;
      this.run("UPDATE candidates SET outcome = 'unverified' WHERE id = ?", o.candidate_id);
      this.denyShown(o.claim, now, { lift: false });
    }
  }

  private notifySettlement(
    delivery: string,
    momentId: number,
    state: "settled" | "released" | "expired",
    now: number,
  ) {
    if (!this.observer) return;
    const entries = this.all<{ entry: string }>(
      `SELECT c.entry FROM claims c JOIN candidates k ON k.id = c.candidate_id
       WHERE c.delivery = ? AND k.matcher = 'intent'`,
      delivery,
    );
    for (const { entry } of entries)
      this.notify((sink) => sink.settle(momentId, entry, state, now));
  }

  private release(delivery: string, now?: number, state: "released" | "expired" = "released") {
    const d = this.get<{
      run_id: string | null;
      serve_bytes: number;
      deny_bytes: number;
      moment_id: number;
      stage: string;
    }>(
      "SELECT run_id, serve_bytes, deny_bytes, moment_id, stage FROM deliveries WHERE delivery = ?",
      delivery,
    );
    if (!d) return;
    const expiredPointer = d.stage === "applying" && state === "expired";
    this.run(
      "UPDATE deliveries SET stage = ? WHERE delivery = ?",
      expiredPointer ? "expired" : "released",
      delivery,
    );
    if (d.run_id !== null) {
      this.run(
        "UPDATE budgets SET serve_used = serve_used - ?, deny_used = deny_used - ? WHERE run_id = ?",
        d.serve_bytes,
        d.deny_bytes,
        d.run_id,
      );
    }
    if (this.observer) {
      const at = now ?? this.get<{ now: number }>("SELECT unixepoch('subsec') AS now")!.now;
      this.notifySettlement(delivery, d.moment_id, state, at);
    }
    this.run("DELETE FROM claims WHERE delivery = ?", delivery);
    this.run("UPDATE carries SET state = 'waiting', delivery = NULL WHERE delivery = ?", delivery);
    if (expiredPointer) {
      this.run(
        "UPDATE candidates SET stage = 'expired', outcome = 'expired' WHERE delivery = ?",
        delivery,
      );
      return;
    }
    this.run(
      `UPDATE candidates SET stage = 'released', outcome = 'delivery_unverified'
       WHERE moment_id = ? AND stage = 'reserved'
         AND coalesce(delivery, (SELECT delivery FROM moments WHERE id = ?)) = ?`,
      d.moment_id,
      d.moment_id,
      delivery,
    );
  }

  /**
   * Settle a delivery after the hook wrote the reply. Returns false when the
   * delivery is unknown, has nothing reserved, or was already released; a settle
   * that arrives after the deadline releases the reservation instead.
   */
  settle(delivery: string, now: number): boolean {
    return this.tx(() => {
      const d = this.get<{ stage: string; moment_id: number; expires_at: number }>(
        "SELECT stage, moment_id, expires_at FROM deliveries WHERE delivery = ?",
        delivery,
      );
      if (!d || d.stage !== "reserved" || this.isPointerDelivery(delivery)) return false;
      if (d.expires_at < now) {
        this.release(delivery, now, "expired");
        return false;
      }
      this.run(
        "UPDATE deliveries SET stage = 'settled', settled_at = ? WHERE delivery = ?",
        now,
        delivery,
      );
      this.run("UPDATE claims SET settled = 1 WHERE delivery = ?", delivery);
      this.run("UPDATE carries SET state = 'printed' WHERE delivery = ?", delivery);
      this.notifySettlement(delivery, d.moment_id, "settled", now);
      this.run(
        `UPDATE candidates SET stage = 'settled', served_at = ?,
           outcome = CASE WHEN outcome = 'reserved_truncated' THEN 'truncated' ELSE 'injected' END
         WHERE moment_id = ? AND stage = 'reserved'
           AND coalesce(delivery, (SELECT delivery FROM moments WHERE id = ?)) = ?`,
        now,
        d.moment_id,
        d.moment_id,
        delivery,
      );
      this.run(
        `UPDATE deliveries SET shown = 'unknown', shown_json = ?, shown_next = ?
         WHERE delivery = ? AND EXISTS (SELECT 1 FROM candidates c WHERE c.moment_id = ?
           AND c.stage = 'settled' AND c.seam IN ('context', 'carry_print'))`,
        '{"v":1,"source":null,"reason":"not_checked"}',
        now,
        delivery,
        d.moment_id,
      );
      // Without projection evidence the hook's settle is the proof the model was shown the
      // deny: it counts toward the cap, and an inline rule delivered whole was read. Where
      // the projection can show what the model saw, both wait for that evidence instead,
      // because another hook denying the same call can replace this reason (obedience test).
      const shown = this.all<{ rowid: number }>(
        "SELECT rowid FROM claims WHERE delivery = ? AND kind = 'deny' AND coalesce(evidence, 'none') = 'none'",
        delivery,
      );
      for (const c of shown) this.denyShown(c.rowid, now);
      this.run(
        `UPDATE candidates SET outcome = 'awaiting_evidence' WHERE id IN
           (SELECT candidate_id FROM claims WHERE delivery = ? AND kind = 'deny' AND evidence = 'projection')`,
        delivery,
      );
      return true;
    });
  }

  dueShown(now: number, limit: number): ShownCheck[] {
    return this.all<ShownCheck>(
      `${SHOWN_SELECT} WHERE d.shown = 'unknown' AND d.shown_next IS NOT NULL
        AND d.shown_next <= ? ORDER BY d.shown_next, d.created_at, d.rowid LIMIT ?`,
      now,
      limit,
    );
  }

  /** Every 200 reply, including released and reserved rivals outside the current batch. */
  shownRivals(harness: string, session: string): ShownCheck[] {
    return this.all<ShownCheck>(
      `${SHOWN_SELECT} WHERE d.status = 200 AND d.harness = ? AND m.session = ?`,
      harness,
      session,
    );
  }

  recordShown(delivery: string, fact: "shown" | "unknown", json: string, next: number | null) {
    return (
      Number(
        this.run(
          `UPDATE deliveries SET shown = ?, shown_json = ?, shown_next = ?
       WHERE delivery = ? AND shown = 'unknown'`,
          fact,
          json,
          fact === "shown" ? null : next,
          delivery,
        ).changes,
      ) === 1
    );
  }

  deferShown(delivery: string, next: number) {
    this.run(
      "UPDATE deliveries SET shown_next = ? WHERE delivery = ? AND shown = 'unknown'",
      next,
      delivery,
    );
  }

  /** Independent OpenCode pointer receipts cannot be moved by generic context closures. */
  isPointerDelivery(delivery: string): boolean {
    return (
      this.get(
        "SELECT 1 FROM candidates WHERE delivery = ? AND matcher = 'great_library'",
        delivery,
      ) !== undefined
    );
  }

  markPointerApplying(delivery: string, now: number): boolean {
    return this.tx(() => {
      if (!this.isPointerDelivery(delivery)) return false;
      const d = this.get<{ stage: string; expires_at: number }>(
        "SELECT stage, expires_at FROM deliveries WHERE delivery = ?",
        delivery,
      );
      if (d?.stage === "applying") return true;
      if (d?.stage !== "reserved" || d.expires_at < now) return false;
      this.run("UPDATE deliveries SET stage = 'applying' WHERE delivery = ?", delivery);
      this.run(
        "UPDATE candidates SET stage = 'applying', outcome = 'applying' WHERE delivery = ?",
        delivery,
      );
      return true;
    });
  }

  settlePointer(delivery: string, now: number): boolean {
    return this.tx(() => {
      if (!this.isPointerDelivery(delivery)) return false;
      const d = this.get<{ stage: string; expires_at: number }>(
        "SELECT stage, expires_at FROM deliveries WHERE delivery = ?",
        delivery,
      );
      if (d?.stage === "settled") return true;
      if (d?.stage !== "applying" && !(d?.stage === "reserved" && d.expires_at >= now))
        return false;
      this.run(
        "UPDATE deliveries SET stage = 'settled', settled_at = ? WHERE delivery = ?",
        now,
        delivery,
      );
      this.run("UPDATE claims SET settled = 1 WHERE delivery = ?", delivery);
      this.run(
        "UPDATE candidates SET stage = 'settled', outcome = 'injected', served_at = ? WHERE delivery = ?",
        now,
        delivery,
      );
      return true;
    });
  }

  releasePointer(delivery: string, reason: string): boolean {
    return this.tx(() => {
      if (!this.isPointerDelivery(delivery)) return false;
      const d = this.get<{ stage: string }>(
        "SELECT stage FROM deliveries WHERE delivery = ?",
        delivery,
      );
      if (d?.stage === "released") return true;
      if (d?.stage !== "reserved" && d?.stage !== "applying") return false;
      this.release(delivery);
      this.run(
        "UPDATE candidates SET stage = 'released', outcome = 'released', reason = ? WHERE delivery = ?",
        reason,
        delivery,
      );
      return true;
    });
  }

  greatLibraryOwed(harness: string, session: string, epoch: number): boolean {
    return (
      this.get(
        `SELECT 1 FROM claims c JOIN candidates k ON k.id = c.candidate_id
      WHERE c.harness = ? AND c.session = ? AND c.epoch = ? AND k.matcher = 'great_library'`,
        harness,
        session,
        epoch,
      ) === undefined
    );
  }

  /** Reserve before opening a Grok session. Its native id does not exist yet, so no claim is written. */
  stageSessionInstructions(input: {
    readonly threadId: string;
    readonly runId: string;
    readonly delivery: string;
    readonly current: SessionInstructions | null;
    readonly now: number;
    readonly missing?: string;
  }): string | null {
    return this.tx(() => {
      const { current, now } = input;
      if (current === null && input.missing === undefined) return null;
      const moment = this.insertMoment({
        harness: "grok",
        kind: "session_start",
        threadId: input.threadId,
        runId: input.runId,
        delivery: input.delivery,
        status: "ok",
        now,
        startedAt: now,
        ...(current === null ? {} : { owners: current.owners }),
      });
      if (current === null) {
        this.insertCandidate(moment, {
          matcher: "great_library",
          entry: input.missing ?? null,
          outcome: "not_on_machine",
        });
        return null;
      }
      if (current.bytes > this.budgetLeft(input.runId).serve) {
        this.insertCandidate(moment, {
          matcher: "great_library",
          entry: current.entry,
          version: current.version,
          seam: "context",
          outcome: "cut_budget",
          reason: "turn",
        });
        return null;
      }
      this.insertCandidate(moment, {
        matcher: "great_library",
        entry: current.entry,
        version: current.version,
        seam: "context",
        stage: "reserved",
        outcome: "reserved",
        bytes: current.bytes,
      });
      this.charge(input.runId, current.bytes, 0);
      this.run(
        `INSERT INTO deliveries (delivery, harness, moment_id, stage, status, body, run_id, serve_bytes, created_at, expires_at)
        VALUES (?, 'grok', ?, 'reserved', 200, ?, ?, ?, ?, ?)`,
        input.delivery,
        moment,
        current.text,
        input.runId,
        current.bytes,
        now,
        now + 120,
      );
      return input.delivery;
    });
  }

  recordInstallation(
    input: SessionInstructions & {
      readonly session: string;
      readonly threadId: string;
      readonly site: string;
      readonly now: number;
    },
  ) {
    this.tx(() => {
      const existing = this.get<InstallationRow>(
        "SELECT * FROM installations WHERE harness = 'grok' AND session = ?",
        input.session,
      );
      if (existing !== undefined) {
        if (existing.text !== input.text)
          throw new Error("Conflicting immutable Grok installation receipt");
        return;
      }
      this.run(
        `INSERT INTO installations (harness, session, thread_id, site, text, entry, version, bytes, owners_json, created_at)
        VALUES ('grok', ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        input.session,
        input.threadId,
        input.site,
        input.text,
        input.entry,
        input.version,
        input.bytes,
        JSON.stringify(input.owners),
        input.now,
      );
    });
  }

  /** Charge the actual immutable head once, before a run can persist its running state or prompt. */
  attachSessionInstructions(input: {
    readonly session: string;
    readonly threadId: string;
    readonly runId: string;
    readonly reservation: string | null;
    readonly delivery: string;
    readonly current: SessionInstructions | null;
    readonly now: number;
  }) {
    this.tx(() => {
      const { session, runId, now, current, reservation } = input;
      const inst = this.get<InstallationRow>(
        "SELECT * FROM installations WHERE harness = 'grok' AND session = ?",
        session,
      );
      const stage =
        reservation === null
          ? undefined
          : this.get<{ stage: string; moment_id: number; expires_at: number }>(
              "SELECT stage, moment_id, expires_at FROM deliveries WHERE delivery = ? AND harness = 'grok' AND run_id = ?",
              reservation,
              runId,
            );
      const live = stage?.stage === "reserved" && stage.expires_at >= now;
      const release = () => {
        if (stage?.stage === "reserved" && reservation !== null) this.release(reservation);
      };
      if (inst?.consumed_run != null) {
        release();
        return;
      }
      const epoch =
        this.get<{ epoch: number }>(
          "SELECT epoch FROM sessions WHERE harness = 'grok' AND session = ?",
          session,
        )?.epoch ?? 0;
      if (inst === undefined) {
        release();
        this.run(
          "INSERT OR IGNORE INTO sessions (harness, session, epoch) VALUES ('grok', ?, ?)",
          session,
          epoch,
        );
        if (
          current === null ||
          this.get(
            `SELECT 1 FROM candidates c JOIN moments m ON m.id = c.moment_id
          WHERE m.harness = 'grok' AND m.session = ? AND m.epoch = ? AND c.matcher = 'great_library' AND c.outcome = 'not_installed'`,
            session,
            epoch,
          )
        )
          return;
        const moment = this.insertMoment({
          harness: "grok",
          session,
          epoch,
          kind: "session_start",
          threadId: input.threadId,
          runId,
          delivery: input.delivery,
          status: "ok",
          now,
          startedAt: now,
          owners: current.owners,
        });
        this.insertCandidate(moment, {
          matcher: "great_library",
          entry: current.entry,
          version: current.version,
          outcome: "not_installed",
          bytes: 0,
        });
        return;
      }
      const same = current?.version === inst.version;
      const confirm = same && live;
      if (!confirm) release();
      if (!confirm && inst.bytes > this.budgetLeft(runId).serve)
        throw new Error("Grok installation exceeds the attaching run's serve budget");
      const delivery = confirm ? reservation! : input.delivery;
      const moment =
        stage?.moment_id ??
        this.insertMoment({
          harness: "grok",
          session,
          epoch,
          kind: "session_start",
          threadId: input.threadId,
          runId,
          delivery,
          status: "ok",
          now,
          startedAt: now,
        });
      this.run(
        "UPDATE moments SET session = ?, epoch = ?, owners_json = ? WHERE id = ?",
        session,
        epoch,
        inst.owners_json,
        moment,
      );
      let candidate: number;
      if (confirm) {
        candidate = this.get<{ id: number }>(
          "SELECT id FROM candidates WHERE moment_id = ? AND matcher = 'great_library' AND stage = 'reserved'",
          moment,
        )!.id;
        this.run(
          "UPDATE candidates SET outcome = 'injected', stage = 'settled', served_at = ? WHERE id = ?",
          now,
          candidate,
        );
        this.run(
          "UPDATE deliveries SET stage = 'settled', settled_at = ? WHERE delivery = ?",
          now,
          delivery,
        );
      } else {
        candidate = this.insertCandidate(moment, {
          matcher: "great_library",
          entry: inst.entry,
          version: inst.version,
          delivery,
          seam: "context",
          stage: "settled",
          outcome: same ? "injected" : "installed_stale",
          bytes: inst.bytes,
          ...(same ? {} : { extra: { current_version: current?.version ?? null } }),
        });
        this.run("UPDATE candidates SET served_at = ? WHERE id = ?", now, candidate);
        this.charge(runId, inst.bytes, 0);
        this.run(
          `INSERT INTO deliveries (delivery, harness, moment_id, stage, status, run_id, serve_bytes, created_at, expires_at, settled_at)
          VALUES (?, 'grok', ?, 'settled', 204, ?, ?, ?, ?, ?)`,
          delivery,
          moment,
          runId,
          inst.bytes,
          now,
          now,
          now,
        );
      }
      if (same) {
        this.writeClaims(delivery, "grok", session, epoch, runId, [
          {
            kind: "serve",
            entry: inst.entry,
            version: inst.version,
            rule: null,
            whole: true,
            candidateId: candidate,
          },
        ]);
        this.run("UPDATE claims SET settled = 1 WHERE delivery = ?", delivery);
      }
      this.run(
        "INSERT OR IGNORE INTO sessions (harness, session, epoch) VALUES ('grok', ?, ?)",
        session,
        epoch,
      );
      this.run(
        "UPDATE installations SET consumed_run = ?, consumed_candidate = ? WHERE harness = 'grok' AND session = ?",
        runId,
        candidate,
        session,
      );
    });
  }

  private retainInstallation(
    sel: Selection,
    epoch: number,
    moment: number,
    runId: string,
    delivery: string,
    now: number,
  ) {
    const current = sel.greatLibrary;
    if (current == null || !this.greatLibraryOwed("grok", sel.moment.session, epoch)) return;
    const inst = this.get<InstallationRow>(
      "SELECT * FROM installations WHERE harness = 'grok' AND session = ?",
      sel.moment.session,
    );
    if (inst === undefined) {
      this.insertCandidate(moment, { ...this.base(current), outcome: "not_installed", bytes: 0 });
      return;
    }
    const same = current.version === inst.version;
    this.run("UPDATE moments SET owners_json = ? WHERE id = ?", inst.owners_json, moment);
    const candidate = this.insertCandidate(moment, {
      matcher: "great_library",
      entry: inst.entry,
      version: inst.version,
      seam: "context",
      stage: same ? "settled" : null,
      outcome: same ? "retained" : "retained_stale",
      bytes: 0,
      extra: {
        owners: inst.owners_json === null ? {} : JSON.parse(inst.owners_json),
        ...(same ? {} : { current_version: current.version }),
      },
    });
    if (same) {
      this.run("UPDATE candidates SET served_at = ? WHERE id = ?", now, candidate);
      this.writeClaims(delivery, "grok", sel.moment.session, epoch, runId, [
        {
          kind: "serve",
          entry: inst.entry,
          version: inst.version,
          rule: null,
          whole: true,
          candidateId: candidate,
        },
      ]);
      this.run("UPDATE claims SET settled = 1 WHERE candidate_id = ?", candidate);
    }
  }

  /** A native fork inherits only settled current evidence in its surviving prefix. */
  recordNativeFork(fork: NativeForkInput) {
    return this.tx(() => {
      if (
        this.get(
          "SELECT 1 FROM moments WHERE harness = ? AND session = ?",
          fork.harness,
          fork.target,
        )
      )
        return "skipped";
      const delivered = this.all<{
        delivery: string;
        version: string;
        bytes: number;
        outcome: string;
        received_at: number;
        run_id: string;
        moment_id: number;
        epoch: number;
      }>(
        `SELECT c.delivery, c.version, k.bytes, k.outcome, m.received_at, m.run_id, m.id AS moment_id, m.epoch FROM claims c
         JOIN candidates k ON k.id = c.candidate_id AND k.matcher = 'great_library'
         JOIN moments m ON m.id = k.moment_id
         WHERE c.harness = ? AND c.session = ? AND c.settled = 1 AND m.received_at <= ?`,
        fork.harness,
        fork.source,
        fork.boundaryAt,
      ).filter((row) => row.outcome === "inherited" || !fork.reverted.has(row.run_id));
      const compactions = fork.compactions.filter(
        (c) => c.startedAt <= fork.boundaryAt && (c.runId === null || !fork.reverted.has(c.runId)),
      );
      const compactedAt =
        compactions.length === 0 ? null : Math.max(...compactions.map((c) => c.startedAt));
      const epochMoments =
        fork.harness === "claude"
          ? this.all<{
              id: number;
              epoch: number;
              run_id: string | null;
              source: string;
            }>(
              `SELECT id, epoch, run_id, source FROM moments
          WHERE harness = ? AND session = ? AND kind = 'session_start' AND source IN ('compact', 'clear')
            AND epoch IS NOT NULL AND received_at <= ? ORDER BY id`,
              fork.harness,
              fork.source,
              fork.boundaryAt,
            ).filter((m) => m.run_id === null || !fork.reverted.has(m.run_id))
          : [];
      const sourceEpoch = epochMoments.at(-1)?.epoch;
      const latest = compactions.filter((c) => c.startedAt === compactedAt);
      const compactRun = latest[0]?.runId;
      let compactHookId: number | null = null;
      if (compactRun != null && latest.every((c) => c.runId === compactRun)) {
        const hooks = epochMoments.filter((m) => m.run_id === compactRun && m.source === "compact");
        // Claude emits SessionStart(compact) before compact_boundary reaches its SDK stream.
        // Pair the last hook with the last surviving compaction only when that run's counts agree.
        // A missing or failed last re-serve cannot borrow an older epoch's settled copy.
        if (hooks.length === compactions.filter((c) => c.runId === compactRun).length)
          compactHookId = hooks.at(-1)?.id ?? null;
      }
      const retained = delivered.filter(
        (row) =>
          (sourceEpoch === undefined || row.epoch === sourceEpoch) &&
          (compactedAt === null ||
            row.received_at > compactedAt ||
            row.moment_id === compactHookId),
      );
      const from = retained.find((row) => row.version === fork.line.version);
      const reason =
        from !== undefined
          ? null
          : retained.length > 0
            ? "stale_version"
            : delivered.length > 0
              ? "compacted"
              : "no_delivery";
      const moment = this.insertMoment({
        harness: fork.harness,
        session: fork.target,
        epoch: 0,
        kind: "native_fork",
        threadId: fork.threadId,
        runId: fork.runId,
        delivery: fork.delivery,
        status: "none",
        now: fork.now,
        startedAt: fork.now,
      });
      const candidate = this.insertCandidate(moment, {
        ...this.base(fork.line),
        seam: "context",
        outcome: from === undefined ? "not_inherited" : "inherited",
        stage: from === undefined ? null : "settled",
        reason,
        bytes: 0,
        extra: {
          source: fork.source,
          source_delivery: from?.delivery ?? null,
          source_bytes: from?.bytes ?? null,
          boundary_at: fork.boundaryAt,
          compacted_at: compactedAt,
          compact_hook_moment_id: from?.moment_id === compactHookId ? compactHookId : null,
        },
      });
      this.run(
        `INSERT INTO deliveries (delivery, harness, moment_id, stage, status, run_id, created_at, expires_at)
        VALUES (?, ?, ?, 'none', 204, ?, ?, ?)`,
        fork.delivery,
        fork.harness,
        moment,
        fork.runId,
        fork.now,
        fork.now,
      );
      this.run(
        "INSERT OR IGNORE INTO sessions (harness, session, epoch) VALUES (?, ?, 0)",
        fork.harness,
        fork.target,
      );
      if (from !== undefined) {
        this.writeClaims(fork.delivery, fork.harness, fork.target, 0, fork.runId, [
          {
            kind: "serve",
            entry: fork.line.entry,
            version: fork.line.version,
            rule: null,
            whole: true,
            candidateId: candidate,
          },
        ]);
        this.run("UPDATE claims SET settled = 1 WHERE candidate_id = ?", candidate);
        this.run("UPDATE candidates SET served_at = ? WHERE id = ?", fork.now, candidate);
      }
      return from === undefined ? reason! : "inherited";
    });
  }

  /**
   * Settled denies of this session whose delivery the projection can still prove or
   * disprove: the caller looks up each denied call's projected turn item.
   */
  pendingChecks(harness: string, session: string): DenyCheck[] {
    return this.all<{ claim: number; tool_use_id: string; probe: string }>(
      `SELECT rowid AS claim, tool_use_id, probe FROM claims
       WHERE harness = ? AND session = ? AND kind = 'deny' AND settled = 1 AND evidence = 'projection'
         AND checked IS NULL AND tool_use_id IS NOT NULL AND probe IS NOT NULL
       ORDER BY rowid DESC LIMIT 8`,
      harness,
      session,
    ).map((r) => ({ claim: r.claim, toolUseId: r.tool_use_id, probe: r.probe }));
  }

  /**
   * Records what the projection showed for settled denies: `shown` lifts an inline rule; `hidden`
   * (another hook's deny replaced it) keeps the rule armed without counting toward the cap or dedupe.
   * A deny with no projected item after `CHECK_GIVE_UP_SECONDS` stays armed, logged `unverified`.
   */
  applyChecks(
    results: ReadonlyArray<{
      readonly claim: number;
      /** Every string in the projected item's `output`, or null when there is no item yet. */
      readonly output: ReadonlyArray<string> | null;
    }>,
    now: number,
  ) {
    this.tx(() => {
      for (const r of results) {
        const c = this.get<{ probe: string; candidate_id: number; created_at: number }>(
          `SELECT c.probe, c.candidate_id, d.created_at FROM claims c
           JOIN deliveries d ON d.delivery = c.delivery WHERE c.rowid = ? AND c.checked IS NULL`,
          r.claim,
        );
        if (!c) continue; // already adjudicated by a concurrent moment
        if (r.output === null) continue; // no finished item yet; `expireChecks` ends the wait
        // The whole delivered rule must be in what the model saw; the call's input does not count.
        if (r.output.some((text) => text.includes(c.probe))) {
          if (this.adjudicate(r.claim, "shown")) {
            this.run(
              `UPDATE candidates SET outcome = CASE WHEN (SELECT whole FROM claims WHERE rowid = ?) = 1
                 THEN 'injected' ELSE 'truncated' END WHERE id = ?`,
              r.claim,
              c.candidate_id,
            );
            this.denyShown(r.claim, now);
          }
          continue;
        }
        // Grok shows a deny reason only up to a length, then `… [+N chars]`: the model
        // saw the rule cut, so the deny counts toward the cap but the rule is not read.
        if (r.output.some((text) => shownCut(text, c.probe))) {
          if (this.adjudicate(r.claim, "shown")) {
            this.run("UPDATE claims SET whole = 0 WHERE rowid = ?", r.claim);
            this.run("UPDATE candidates SET outcome = 'truncated' WHERE id = ?", c.candidate_id);
            this.denyShown(r.claim, now);
          }
          continue;
        }
        if (this.adjudicate(r.claim, "hidden")) {
          this.run("UPDATE claims SET settled = 0 WHERE rowid = ?", r.claim);
          this.run("UPDATE candidates SET outcome = 'hidden' WHERE id = ?", c.candidate_id);
        }
      }
    });
  }

  /** Claim the one verdict a deny gets; only the winning transition may change counts or lifts. */
  private adjudicate(claim: number, verdict: "shown" | "hidden" | "unverified") {
    return (
      Number(
        this.run(
          "UPDATE claims SET checked = ? WHERE rowid = ? AND checked IS NULL",
          verdict,
          claim,
        ).changes,
      ) === 1
    );
  }

  /**
   * A deny the model was shown counts toward the cap, and an inline rule shown whole is
   * read. An unproven deny also counts (`lift: false`), so an agent is never denied forever.
   */
  private denyShown(claim: number, now: number, options: { lift: boolean } = { lift: true }) {
    const c = this.get<{
      harness: string;
      session: string;
      epoch: number;
      entry: string;
      version: string;
      rule: string | null;
      whole: number;
    }>(
      "SELECT harness, session, epoch, entry, version, rule, whole FROM claims WHERE rowid = ?",
      claim,
    );
    if (!c) return;
    const key = [c.harness, c.session, c.epoch, c.entry, c.version] as const;
    this.run(
      `UPDATE deny_state SET denies = denies + 1
       WHERE harness = ? AND session = ? AND epoch = ? AND entry = ? AND version = ?`,
      ...key,
    );
    if (options.lift && c.rule === "inline" && c.whole === 1) {
      this.run(
        `UPDATE deny_state SET lifted = 1, lift_outcome = 'delivered_inline', lifted_at = ?
         WHERE harness = ? AND session = ? AND epoch = ? AND entry = ? AND version = ? AND lifted = 0`,
        now,
        ...key,
      );
    }
  }

  /** Decide and reserve the reply to one selected moment. */
  decide(input: MomentInput): Reply {
    return this.tx(() => this.decideTx(input));
  }

  private insertMoment(m: {
    harness: string | null;
    status: string;
    delivery: string | null;
    reason?: string | null;
    now: number;
    startedAt: number;
    kind?: string;
    source?: string | null;
    session?: string;
    threadId?: string | null;
    runId?: string | null;
    toolUseId?: string | null;
    epoch?: number | null;
    holdout?: boolean | null;
    owners?: Record<string, string | null>;
    cue?: CueReply | null;
  }) {
    const cue = m.cue ?? null;
    const result = this.run(
      `INSERT INTO moments (received_at, harness, kind, session, thread_id, run_id, tool_use_id, epoch, holdout,
         status, reason, owners_json, cue_adapter, server_ms, delivery, cue_status, cue_ms, cue_wait_ms, cue_json, source)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      // Restart seeds the clear floor from received_at, including recovered startups.
      m.kind === "session_start" && m.source === "clear" ? m.startedAt : m.now,
      m.harness,
      m.kind ?? null,
      m.session ?? null,
      m.threadId ?? null,
      m.runId ?? null,
      m.toolUseId ?? null,
      m.epoch ?? null,
      m.holdout === undefined || m.holdout === null ? null : m.holdout ? 1 : 0,
      m.status,
      m.reason ?? null,
      m.owners ? JSON.stringify(m.owners) : null,
      cue?.adapter ?? null,
      (m.now - m.startedAt) * 1000,
      m.delivery,
      cue?.status ?? null,
      cue?.ms ?? null,
      cue?.waitMs ?? null,
      cue?.detail ? JSON.stringify(cue.detail) : null,
      m.source ?? null,
    );
    return Number(result.lastInsertRowid);
  }

  private insertCandidate(momentId: number, c: CandidateRow) {
    const result = this.run(
      `INSERT INTO candidates (moment_id, matcher, entry, version, key, seam, stage, outcome, reason, score, bytes, extra_json, delivery)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      momentId,
      c.matcher,
      c.entry ?? null,
      c.version ?? null,
      c.key ?? null,
      c.seam ?? null,
      c.stage ?? null,
      c.outcome,
      c.reason ?? null,
      c.score ?? null,
      c.bytes ?? null,
      c.extra ? JSON.stringify(c.extra) : null,
      c.delivery ?? null,
    );
    return Number(result.lastInsertRowid);
  }

  currentEpoch(harness: string, session: string): number {
    return (
      this.get<{ epoch: number }>(
        "SELECT epoch FROM sessions WHERE harness = ? AND session = ?",
        harness,
        session,
      )?.epoch ?? 0
    );
  }

  epochAfter(harness: string, sel: Selection): number {
    const row = this.get<{ epoch: number }>(
      "SELECT epoch FROM sessions WHERE harness = ? AND session = ?",
      harness,
      sel.moment.session,
    );
    const bump =
      row !== undefined &&
      ((sel.profile.new_epoch_sources.length === 0 && sel.moment.kind === "compaction") ||
        (sel.moment.kind === "session_start" &&
          sel.moment.source !== null &&
          sel.profile.new_epoch_sources.includes(sel.moment.source)));
    const epoch = row === undefined ? 0 : row.epoch + (bump ? 1 : 0);
    return epoch;
  }

  private epochFor(harness: string, sel: Selection): number {
    const epoch = this.epochAfter(harness, sel);
    this.run(
      "INSERT INTO sessions (harness, session, epoch) VALUES (?, ?, ?) ON CONFLICT (harness, session) DO UPDATE SET epoch = excluded.epoch",
      harness,
      sel.moment.session,
      epoch,
    );
    return epoch;
  }

  private budgetLeft(runId: string) {
    const row = this.get<{ serve_used: number; deny_used: number }>(
      "SELECT serve_used, deny_used FROM budgets WHERE run_id = ?",
      runId,
    );
    return {
      serve: SERVE_BUDGET_BYTES - (row?.serve_used ?? 0),
      deny: DENY_BUDGET_BYTES - (row?.deny_used ?? 0),
    };
  }

  private settledIn(
    sel: Selection,
    epoch: number,
    c: { readonly entry: string; readonly version: string; readonly matcher: string | null },
  ) {
    const key = [
      sel.profile.harness,
      sel.moment.session,
      epoch,
      c.entry,
      c.version,
      c.matcher === "intent" ? 1 : 0,
    ];
    return (
      this.get(
        `SELECT 1 FROM claims WHERE harness = ? AND session = ? AND epoch = ? AND entry = ? AND version = ? AND pointer_only <= ? AND settled = 1
         UNION ALL
         SELECT 1 FROM pruned_claims WHERE harness = ? AND session = ? AND epoch = ? AND entry = ? AND version = ? AND pointer_only <= ?`,
        ...key,
        ...key,
      ) !== undefined
    );
  }

  private decideTx(input: MomentInput): Reply {
    // A delivery id decided while this moment was selecting gets that same reply.
    const replay = this.replayed(input.delivery, input.pointerDelivery);
    if (replay !== undefined) return replay;
    const { harness, now } = input;
    let sel = input.selection;
    const m = sel.moment;
    const epoch = this.epochFor(harness, sel);
    const holdout = isHoldout(harness, m.session);
    const joined = input.join.type === "run" ? input.join : null;
    const status = input.join.type === "run" ? "ok" : input.join.type;
    const ownersJson = sel.owners ? JSON.stringify(sel.owners) : null;
    const ownersChanged = ownersJson !== null && ownersJson !== this.lastOwnersJson;
    if (ownersChanged) this.lastOwnersJson = ownersJson;
    const momentId = this.insertMoment({
      harness,
      status,
      delivery: input.delivery,
      now,
      startedAt: input.startedAt,
      kind: m.kind,
      source: m.source,
      session: m.session,
      threadId: joined?.threadId ?? null,
      runId: joined?.runId ?? null,
      toolUseId: m.tool_use_id,
      epoch,
      holdout,
      ...(ownersChanged ? { owners: sel.owners } : {}),
      cue: input.cue?.reply ?? null,
    });
    const obsId = input.cue?.obsId;
    this.deciding = { now, momentId, obsId };
    if (obsId) this.notify((sink) => sink.attach(obsId, momentId, epoch));
    for (const note of sel.notes) {
      if (note.matcher === "exact_key" && note.outcome === "unsupported_key") continue;
      this.insertCandidate(momentId, {
        matcher: note.matcher,
        entry: note.entry ?? null,
        outcome: note.outcome,
        reason: note.reason ?? null,
      });
    }
    const finish = (reply: Reply, reserved?: { runId: string; serve: number; deny: number }) => {
      if (reply.status === 200) {
        if (!ownersChanged && ownersJson !== null) {
          this.run("UPDATE moments SET owners_json = ? WHERE id = ?", ownersJson, momentId);
        }
        this.run(
          `INSERT INTO deliveries (delivery, harness, moment_id, stage, status, body, run_id, serve_bytes, deny_bytes,
             created_at, expires_at, transcript_path, native_turn)
           VALUES (?, ?, ?, 'reserved', 200, ?, ?, ?, ?, ?, ?, ?, ?)`,
          input.delivery,
          harness,
          momentId,
          reply.body,
          reserved?.runId ?? null,
          reserved?.serve ?? 0,
          reserved?.deny ?? 0,
          now,
          now + sel.profile.settle_within_ms / 1000,
          nativeField(m.transcript_path),
          nativeField(m.native_turn),
        );
      } else {
        this.remember204(input.delivery);
      }
      const result = this.replayed(input.delivery, input.pointerDelivery) ?? {
        status: 204 as const,
      };
      return Object.defineProperty(result, "momentId", { value: momentId });
    };
    if (joined === null) {
      for (const c of sel.candidates) {
        this.insertCandidate(momentId, { ...this.base(c), outcome: status });
      }
      return finish({ status: 204 });
    }
    const fires = this.cueFires(input.cue ?? null, holdout, momentId);
    if (fires.length > 0) sel = { ...sel, candidates: [...sel.candidates, ...fires] };
    if (!input.historical) this.expireCarries(harness, m.session, joined.runId);
    if (input.deliveryMode === "retained_startup") {
      if (
        sel.profile.delivering.includes(m.kind) ||
        (m.kind === "user_message" && sel.profile.carry_to !== null)
      ) {
        this.carry(
          harness,
          {
            ...sel,
            candidates: [
              ...(sel.greatLibrary == null ? [] : [sel.greatLibrary]),
              ...(m.kind === "user_message"
                ? this.dropAfterAction(sel, momentId).candidates
                : sel.candidates),
            ],
          },
          epoch,
          momentId,
          joined.runId,
          now,
        );
      } else {
        for (const c of sel.candidates)
          this.insertCandidate(momentId, { ...this.base(c), outcome: "no_seam" });
      }
      // This hook already replied. Account for its join without reserving an undeliverable reply.
      return finish({ status: 204 });
    }
    if (harness === "grok" && m.kind === "compaction")
      this.retainInstallation(sel, epoch, momentId, joined.runId, input.delivery, now);
    if (
      sel.profile.templates.pointer !== undefined &&
      (m.kind === "user_message" || m.kind === "compaction") &&
      sel.greatLibrary !== null &&
      sel.greatLibrary !== undefined &&
      this.greatLibraryOwed(harness, m.session, epoch)
    ) {
      if (input.pointerDelivery === undefined) {
        this.insertCandidate(momentId, { matcher: "great_library", outcome: "client_unsupported" });
      } else {
        this.reservePointer(sel, epoch, momentId, joined.runId, input.pointerDelivery, now);
      }
    }
    if (input.readChecks !== undefined && input.readChecks.length > 0) {
      this.applyReadChecks(harness, m.session, input.readChecks, momentId, now);
    }
    if ((m.kind === "tool_result" || m.kind === "tool_failure") && m.failed !== true) {
      this.recordReads(harness, sel, epoch, momentId, now, input.readOwner ?? null);
    }
    const delivering = sel.profile.delivering.includes(m.kind);
    switch (m.kind) {
      case "session_start":
        return finish(
          ...this.sessionStart(sel, epoch, momentId, joined.runId, input.delivery, delivering),
        );
      case "pre_tool":
        return finish(
          ...this.preTool(harness, sel, epoch, momentId, joined.runId, input.delivery, now),
        );
      case "user_message":
      case "tool_result":
      case "tool_failure": {
        const after = this.dropAfterAction(sel, momentId);
        if (
          after.candidates.length === 0 &&
          this.eligiblePointer(after, epoch) === null &&
          !this.hasCarries(harness, m.session, joined.runId)
        )
          return finish({ status: 204 });
        if (!delivering && after.profile.carry_to !== null && input.historical) {
          // Its run has no next seam, and another run's carries are not this call's to replace.
          for (const c of after.candidates)
            this.insertCandidate(momentId, {
              ...this.base(c),
              outcome: "no_seam",
              reason: "finished_run",
            });
          return finish({ status: 204 });
        }
        if (!delivering && after.profile.carry_to !== null) {
          this.carry(harness, after, epoch, momentId, joined.runId, now);
          return finish({ status: 204 });
        }
        if (!delivering) {
          for (const c of after.candidates) {
            this.insertCandidate(momentId, { ...this.base(c), outcome: "no_seam" });
          }
          return finish({ status: 204 });
        }
        return finish(...this.serveContext(after, epoch, momentId, joined.runId, input.delivery));
      }
      default:
        if (delivering && (sel.profile.carry_to === null || sel.profile.carry_to === m.kind))
          return finish(
            ...this.printCarries(harness, sel, epoch, momentId, joined.runId, input.delivery),
          );
        return finish({ status: 204 });
    }
  }

  /**
   * A must-know rule matched by a command or path key governs that very call, which has
   * now run: serving it as context would remind the agent after the action. Rules
   * keyed on an error only exist after the call and stay.
   */
  private dropAfterAction(sel: Selection, momentId: number): Selection {
    for (const c of sel.candidates.filter(tooLateAfterAction)) {
      this.insertCandidate(momentId, {
        ...this.base(c),
        outcome: "suppressed",
        reason: "after_action",
      });
    }
    return { ...sel, candidates: sel.candidates.filter((c) => !tooLateAfterAction(c)) };
  }

  private base(c: Pick<Candidate, "matcher" | "entry" | "version" | "key" | "score">) {
    return {
      matcher: c.matcher,
      entry: c.entry,
      version: c.version,
      key: c.key,
      score: c.score ?? null,
    };
  }

  private cueFires(cue: CueMoment | null, holdout: boolean, momentId: number): Candidate[] {
    const reply = cue?.reply;
    if (cue === null || reply === undefined || reply.status !== "ok") return [];
    const policy = reply.snapshot?.policy ?? cue.policy ?? resolvePolicy(reply);
    const fires: Array<Candidate & { collection: Collection; score: number }> = [];
    const misses: Array<Candidate & { score: number }> = [];
    for (const c of cue.candidates) {
      // cue_json already records the shortlist. A row per excluded entry would scale with the Library.
      if (!policy.admitted(c.collection, c.entry)) continue;
      const score = reply.scores?.[c.entry];
      if (score === undefined || !Number.isFinite(score)) {
        this.insertCandidate(momentId, { ...this.base(c), outcome: "not_scored" });
        continue;
      }
      const scored = { ...c, score };
      if (!policy.fire(c.collection, score)) {
        if (score >= 0.2) misses.push(scored);
      } else if (holdout) {
        this.insertCandidate(momentId, { ...this.base(scored), outcome: "holdout" });
      } else {
        fires.push(scored);
      }
    }
    for (const miss of misses.sort((a, b) => b.score - a.score).slice(0, 5)) {
      this.insertCandidate(momentId, { ...this.base(miss), outcome: "near_miss" });
    }
    // Library scores are not calibrated against procedure scores yet.
    return fires.sort(
      (a, b) =>
        Number(b.collection === "procedure") - Number(a.collection === "procedure") ||
        b.score - a.score,
    );
  }

  /**
   * Record the files a successful call read. Where the harness reports no failure (Codex),
   * a read waits for proof: it stays pending until the projected command item shows the
   * call finished with exit code 0 (`pendingReads`, `applyReadChecks`).
   */
  private recordReads(
    harness: string,
    sel: Selection,
    epoch: number,
    momentId: number,
    now: number,
    owner: ReadOwner | null,
  ) {
    // Without a failure signal a read waits for the projected exit code, which needs the
    // call's tool-use id; a read that can never be checked does not count at all.
    if (sel.moment.failed === null && sel.moment.tool_use_id === null) return;
    const pending = sel.moment.failed === null ? sel.moment.tool_use_id : null;
    for (const read of sel.moment.reads) {
      this.run(
        `INSERT INTO reads (harness, session, epoch, path, kind, moment_id, read_at, pending_tool_use_id,
         pending_run_id, pending_attempt_id, pending_provider_turn_id)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        harness,
        sel.moment.session,
        epoch,
        read.path,
        read.kind,
        momentId,
        now,
        pending,
        pending === null ? null : (owner?.runId ?? null),
        pending === null ? null : (owner?.attemptId ?? null),
        pending === null ? null : (owner?.providerTurnId ?? null),
      );
      this.notify((sink) =>
        sink.read({
          harness,
          session: sel.moment.session,
          epoch,
          path: read.path,
          kind: read.kind,
          momentId,
          readAt: now,
          toolUseId: pending,
          runId: owner?.runId ?? null,
          attemptId: owner?.attemptId ?? null,
          providerTurnId: owner?.providerTurnId ?? null,
        }),
      );
      if (pending === null)
        this.liftOnRead(harness, sel.moment.session, epoch, read, momentId, now);
    }
  }

  /** Lift every pointer rule waiting on this file in this session and epoch, on a full read. */
  private liftOnRead(
    harness: string,
    session: string,
    epoch: number,
    read: { readonly path: string; readonly kind: string },
    momentId: number,
    now: number,
    readAt = now,
  ) {
    if (!FULL_READS.has(read.kind)) return;
    const waiting = this.all<{
      entry: string;
      version: string;
      denies: number;
      first_denied_at: number | null;
    }>(
      `SELECT entry, version, denies, first_denied_at FROM deny_state
       WHERE harness = ? AND session = ? AND epoch = ? AND target = ? AND lifted = 0
       AND (rule_kind != 'entry' OR first_denied_at < ?)`,
      harness,
      session,
      epoch,
      read.path,
      readAt,
    );
    for (const w of waiting) {
      this.run(
        `UPDATE deny_state SET lifted = 1, lift_outcome = 'read', lifted_at = ?
         WHERE harness = ? AND session = ? AND epoch = ? AND entry = ? AND version = ?`,
        now,
        harness,
        session,
        epoch,
        w.entry,
        w.version,
      );
      const calls = this.get<{ n: number }>(
        `SELECT count(*) AS n FROM moments WHERE harness = ? AND session = ? AND kind = 'pre_tool' AND received_at > ?`,
        harness,
        session,
        w.first_denied_at ?? now,
      );
      this.insertCandidate(momentId, {
        matcher: "exact_key",
        entry: w.entry,
        version: w.version,
        outcome: "lifted",
        reason: "read",
        extra: { denies: w.denies, calls: calls?.n ?? 0, read_kind: read.kind },
      });
    }
  }

  /** The runs whose PreToolUse moment carried this call; two or more say nothing. */
  callRuns(harness: string, session: string, toolUseId: string) {
    return this.all<{ runId: string; threadId: string }>(
      `SELECT DISTINCT run_id AS runId, thread_id AS threadId FROM moments
       WHERE harness = ? AND session = ? AND kind = 'pre_tool' AND tool_use_id = ?
         AND run_id IS NOT NULL AND thread_id IS NOT NULL
       LIMIT 2`,
      harness,
      session,
      toolUseId,
    );
  }

  /** Calls whose reads wait for the projected exit status, newest first. */
  pendingReads(harness: string, session: string): PendingRead[] {
    return this.all<PendingRead>(
      `SELECT DISTINCT pending_tool_use_id AS toolUseId, pending_run_id AS runId,
              pending_attempt_id AS attemptId, pending_provider_turn_id AS providerTurnId FROM reads
       WHERE harness = ? AND session = ? AND pending_tool_use_id IS NOT NULL
         AND pending_run_id IS NOT NULL AND pending_attempt_id IS NOT NULL AND pending_provider_turn_id IS NOT NULL
       ORDER BY rowid DESC LIMIT 8`,
      harness,
      session,
    );
  }

  /**
   * Settle pending reads from the projected command items: a call that finished with exit
   * code 0 proves its reads (and lifts their rules); a call that failed discards them.
   * `ok: null` (not finished, or no item) keeps them waiting for up to `CHECK_GIVE_UP_SECONDS`.
   */
  private applyReadChecks(
    harness: string,
    session: string,
    results: ReadonlyArray<ReadCheck>,
    momentId: number,
    now: number,
  ) {
    const key = "harness = ? AND session = ? AND pending_tool_use_id = ?";
    const owned =
      key + " AND pending_run_id = ? AND pending_attempt_id = ? AND pending_provider_turn_id = ?";
    const cutoff = now - CHECK_GIVE_UP_SECONDS;
    for (const r of results) {
      this.run(
        `DELETE FROM reads WHERE ${key} AND read_at < ?`,
        harness,
        session,
        r.toolUseId,
        cutoff,
      );
      const params = [harness, session, r.toolUseId, r.runId, r.attemptId, r.providerTurnId];
      if (r.ok !== true) {
        if (r.ok === false) this.run(`DELETE FROM reads WHERE ${owned}`, ...params);
        this.notify((sink) => sink.proof(harness, session, r.toolUseId, now, r.ok, r));
        continue;
      }
      const proven = this.all<{
        path: string;
        kind: string;
        epoch: number;
        read_at: number;
        moment_id: number;
      }>(
        `SELECT path, kind, epoch, read_at, moment_id FROM reads WHERE ${owned} AND read_at >= ?`,
        ...params,
        cutoff,
      );
      this.run(
        `UPDATE reads SET pending_tool_use_id = NULL WHERE ${owned} AND read_at >= ?`,
        ...params,
        cutoff,
      );
      this.notify((sink) => sink.proof(harness, session, r.toolUseId, now, true, r, proven));
      for (const read of proven)
        this.liftOnRead(harness, session, read.epoch, read, momentId, now, read.read_at);
    }
  }

  /** A full read of the file, or a deny proven to have shown the model its full text. */
  private wasRead(harness: string, session: string, epoch: number, target: string) {
    const key = [harness, session, epoch, target];
    return (
      this.get(
        `SELECT 1 FROM reads WHERE harness = ? AND session = ? AND epoch = ? AND path = ?
         AND pending_tool_use_id IS NULL AND kind IN (${[...FULL_READS].map((k) => `'${k}'`).join(", ")})
         UNION ALL
         SELECT 1 FROM deny_state WHERE harness = ? AND session = ? AND epoch = ? AND target = ?
         AND lift_outcome = 'delivered_inline'`,
        ...key,
        ...key,
      ) !== undefined
    );
  }

  /** Whether a deny already carried this target in full, unless another hook's reason hid it. */
  private inlinedBefore(harness: string, session: string, epoch: number, target: string) {
    return (
      this.get(
        `SELECT 1 FROM claims c JOIN deny_state s USING (harness, session, epoch, entry, version)
         WHERE c.harness = ? AND c.session = ? AND c.epoch = ? AND s.target = ?
         AND c.kind = 'deny' AND c.rule = 'inline' AND coalesce(c.checked, '') != 'hidden'`,
        harness,
        session,
        epoch,
        target,
      ) !== undefined
    );
  }

  private sessionStart(
    sel: Selection,
    epoch: number,
    momentId: number,
    runId: string,
    delivery: string,
    delivering: boolean,
  ): [Reply, { runId: string; serve: number; deny: number }?] {
    const pointer = this.eligiblePointer(sel, epoch);
    if (!delivering && pointer === null) {
      for (const c of sel.candidates)
        this.insertCandidate(momentId, { ...this.base(c), outcome: "no_seam" });
      return [{ status: 204 }];
    }
    const limit = delivering ? sel.profile.session_start_limit_bytes : sel.profile.limit_bytes;
    const carryOutput = new Composer("", limit, Math.max(this.budgetLeft(runId).serve, 0));
    let charged = 0;
    const carried: Claim[] = [];
    this.appendCarries(
      sel.profile.harness,
      sel,
      epoch,
      momentId,
      runId,
      carryOutput,
      carried,
      delivering ? sel.candidates.filter((c) => c.matcher === "session_start") : [],
    );
    const carriedBytes = carryOutput.budgetBytes();
    if (carriedBytes > 0) {
      this.charge(runId, carriedBytes, 0);
      charged += carriedBytes;
    }
    this.writeClaims(delivery, sel.profile.harness, sel.moment.session, epoch, runId, carried);
    // Files share the output limit; only ordinary carries spend the serve budget.
    const out = new Composer("", limit, Number.POSITIVE_INFINITY);
    for (const part of carryOutput.parts) out.add(part.text, part.claim, part.startup);
    if (
      pointer !== null &&
      !carried.some((claim) => claim.entry === pointer.entry && claim.version === pointer.version)
    ) {
      const text = this.pointerText(sel, pointer);
      const bytes = utf8(text);
      if (bytes > this.budgetLeft(runId).serve) {
        this.insertCandidate(momentId, {
          ...this.base(pointer),
          seam: "context",
          outcome: "cut_budget",
          reason: "turn",
        });
      } else if (!out.fits(text)) {
        this.insertCandidate(momentId, {
          ...this.base(pointer),
          seam: "context",
          outcome: "cut_budget",
          reason: "moment",
        });
      } else {
        const claim = this.pointerClaim(pointer, momentId, bytes);
        out.add(text, claim);
        this.writeClaims(delivery, sel.profile.harness, sel.moment.session, epoch, runId, [claim]);
        this.charge(runId, bytes, 0);
        charged += bytes;
      }
    }
    for (const c of sel.candidates) {
      if (carried.some((claim) => claim.entry === c.entry && claim.version === c.version)) continue;
      if (!delivering) {
        this.insertCandidate(momentId, { ...this.base(c), outcome: "no_seam" });
        continue;
      }
      if (!out.fits(c.text)) {
        this.insertCandidate(momentId, {
          ...this.base(c),
          outcome: "cut_budget",
          reason: "moment",
        });
        continue;
      }
      const id = this.insertCandidate(momentId, {
        ...this.base(c),
        seam: "context",
        stage: "reserved",
        outcome: "reserved",
        bytes: utf8(c.text),
      });
      const carry = this.get<{ id: number; candidate_id: number }>(
        "SELECT id, candidate_id FROM carries WHERE harness = ? AND session = ? AND run_id = ? AND entry = ? AND version = ? AND state = 'waiting'",
        sel.profile.harness,
        sel.moment.session,
        runId,
        c.entry,
        c.version,
      );
      const claim: Claim = {
        kind: "start",
        entry: c.entry,
        version: c.version,
        rule: null,
        whole: true,
        candidateId: id,
        ...(carry === undefined ? {} : { carry }),
      };
      out.add(c.text, claim);
      // Use the fresh file's exemption and the existing carry reservation/release lifecycle.
      if (carry !== undefined)
        this.writeClaims(delivery, sel.profile.harness, sel.moment.session, epoch, runId, [claim]);
    }
    const text = out.text();
    if (text === null) return [{ status: 204 }];
    return [this.render(sel, "context", text), { runId, serve: charged, deny: 0 }];
  }

  private render(sel: Selection, template: "context" | "deny" | "pointer", text: string): Reply {
    const body = renderTemplate(sel.profile.templates[template], {
      text,
      event: sel.moment.event ?? "",
    });
    return { status: 200, body: JSON.stringify(body) };
  }

  private pointerText(sel: Selection, pointer: Candidate) {
    return `${sel.profile.heads.context}\n\n${pointer.text}`;
  }

  private pointerClaim(c: Candidate, momentId: number, bytes: number, delivery?: string): Claim {
    const candidateId = this.insertCandidate(momentId, {
      ...this.base(c),
      seam: "context",
      stage: "reserved",
      outcome: "reserved",
      bytes,
      ...(delivery === undefined ? {} : { delivery }),
    });
    return {
      kind: "serve",
      entry: c.entry,
      version: c.version,
      rule: null,
      whole: true,
      candidateId,
    };
  }

  private eligiblePointer(sel: Selection, epoch: number): Candidate | null {
    const m = sel.moment;
    const eligible =
      (m.kind === "user_message" && sel.profile.delivering.includes(m.kind)) ||
      (m.kind === "session_start" &&
        m.source !== null &&
        sel.profile.new_epoch_sources.includes(m.source));
    return eligible &&
      sel.profile.templates.pointer === undefined &&
      sel.greatLibrary != null &&
      this.greatLibraryOwed(sel.profile.harness, m.session, epoch)
      ? sel.greatLibrary
      : null;
  }

  private reservePointer(
    sel: Selection,
    epoch: number,
    momentId: number,
    runId: string,
    delivery: string,
    now: number,
  ) {
    const c = sel.greatLibrary!;
    const text = this.pointerText(sel, c);
    const bytes = utf8(text);
    if (bytes > this.budgetLeft(runId).serve || bytes > sel.profile.limit_bytes) {
      this.insertCandidate(momentId, {
        ...this.base(c),
        seam: "context",
        outcome: "cut_budget",
        reason: bytes > sel.profile.limit_bytes ? "moment" : "turn",
      });
      return;
    }
    const claim = this.pointerClaim(c, momentId, bytes, delivery);
    this.writeClaims(delivery, sel.profile.harness, sel.moment.session, epoch, runId, [claim]);
    this.charge(runId, bytes, 0);
    const reply = this.render(sel, "pointer", text);
    this.run(
      `INSERT INTO deliveries (delivery, harness, moment_id, stage, status, body, run_id, serve_bytes, created_at, expires_at)
      VALUES (?, ?, ?, 'reserved', 200, ?, ?, ?, ?, ?)`,
      delivery,
      sel.profile.harness,
      momentId,
      reply.status === 200 ? reply.body : null,
      runId,
      bytes,
      now,
      now + sel.profile.settle_within_ms / 1000,
    );
  }

  private writeClaims(
    delivery: string,
    harness: string,
    session: string,
    epoch: number,
    runId: string,
    claims: Claim[],
    evidence: { readonly kind: string; readonly toolUseId: string | null } = {
      kind: "none",
      toolUseId: null,
    },
  ) {
    for (const c of claims) {
      this.run(
        `INSERT INTO claims (delivery, kind, harness, session, epoch, run_id, entry, version, rule, whole, candidate_id,
           evidence, tool_use_id, probe, pointer_only)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        delivery,
        c.kind,
        harness,
        session,
        epoch,
        runId,
        c.entry,
        c.version,
        c.rule,
        c.whole ? 1 : 0,
        c.candidateId,
        c.kind === "deny" ? evidence.kind : "none",
        evidence.toolUseId,
        c.probe ?? null,
        c.pointerOnly ? 1 : 0,
      );
      const carry = c.carry;
      if (carry !== undefined) {
        this.run(
          "UPDATE carries SET state = 'reserved', delivery = ? WHERE id = ?",
          delivery,
          carry.id,
        );
        if (this.deciding) {
          const { momentId, now } = this.deciding;
          this.notify((sink) =>
            sink.reserveCarry(
              carry.id,
              carry.candidate_id,
              c.candidateId,
              momentId,
              delivery,
              epoch,
              now,
            ),
          );
        }
      }
    }
  }

  private charge(runId: string, serve: number, deny: number) {
    this.run(
      `INSERT INTO budgets (run_id, serve_used, deny_used) VALUES (?, ?, ?)
       ON CONFLICT (run_id) DO UPDATE SET serve_used = serve_used + excluded.serve_used,
         deny_used = deny_used + excluded.deny_used`,
      runId,
      serve,
      deny,
    );
  }

  private preTool(
    harness: string,
    sel: Selection,
    epoch: number,
    momentId: number,
    runId: string,
    delivery: string,
    now: number,
  ): [Reply, { runId: string; serve: number; deny: number }?] {
    const session = sel.moment.session;
    const denyQueue: Candidate[] = [];
    for (const c of sel.candidates) {
      if (!c.must_know) {
        this.insertCandidate(momentId, {
          ...this.base(c),
          outcome: "selected",
          seam: "tool_result",
        });
        continue;
      }
      const state = this.get<{ denies: number; lifted: number; lift_outcome: string | null }>(
        "SELECT denies, lifted, lift_outcome FROM deny_state WHERE harness = ? AND session = ? AND epoch = ? AND entry = ? AND version = ?",
        harness,
        session,
        epoch,
        c.entry,
        c.version,
      );
      if (state?.lifted === 1) {
        this.insertCandidate(momentId, {
          ...this.base(c),
          outcome: "passed",
          reason: state.lift_outcome,
        });
        continue;
      }
      if (
        c.rule === "pointer" &&
        c.target !== null &&
        this.wasRead(harness, session, epoch, c.target)
      ) {
        this.liftWithout(harness, session, epoch, c, "read", now);
        this.insertCandidate(momentId, {
          ...this.base(c),
          outcome: "lifted",
          reason: "read",
          extra: { denies: state?.denies ?? 0 },
        });
        continue;
      }
      if ((state?.denies ?? 0) >= DENY_CAP) {
        this.liftWithout(harness, session, epoch, c, "not_read_capped", now);
        this.insertCandidate(momentId, {
          ...this.base(c),
          outcome: "lifted",
          reason: "not_read_capped",
          extra: { denies: state?.denies ?? 0 },
        });
        continue;
      }
      denyQueue.push(c);
    }
    if (denyQueue.length > 0) {
      return this.deny(harness, sel, epoch, momentId, runId, delivery, denyQueue, now);
    }
    // Antigravity shows a pre-tool deny but no pre-tool context; carries wait for their seam.
    if (!sel.profile.delivering.includes("pre_tool")) return [{ status: 204 }];
    return this.printCarries(harness, sel, epoch, momentId, runId, delivery);
  }

  private liftWithout(
    harness: string,
    session: string,
    epoch: number,
    c: Candidate,
    outcome: string,
    now: number,
  ) {
    this.run(
      `INSERT INTO deny_state (harness, session, epoch, entry, version, rule_kind, target, denies, lifted, lift_outcome, lifted_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, 0, 1, ?, ?)
       ON CONFLICT (harness, session, epoch, entry, version) DO UPDATE SET lifted = 1,
         lift_outcome = excluded.lift_outcome, lifted_at = excluded.lifted_at`,
      harness,
      session,
      epoch,
      c.entry,
      c.version,
      c.rule ?? "inline",
      c.target,
      outcome,
      now,
    );
  }

  /**
   * A deny carries every whole matching rule that fits the deny budget and the
   * output limit, and always the first, cut only when it alone exceeds the
   * output limit. The others stay `deferred` and deny their next matching call.
   * A pointer rule alone on its target carries it in full once, on spare serve budget; else its read line.
   */
  private deny(
    harness: string,
    sel: Selection,
    epoch: number,
    momentId: number,
    runId: string,
    delivery: string,
    queue: Candidate[],
    now: number,
  ): [Reply, { runId: string; serve: number; deny: number }?] {
    const left = this.budgetLeft(runId);
    const out = new Composer(
      sel.profile.heads.deny,
      Math.min(sel.profile.limit_bytes, sel.profile.deny_limit_bytes ?? sel.profile.limit_bytes),
      Math.max(left.deny, 0),
      sel.profile.deny_limit_bytes,
    );
    // Inlined targets are exempt from the deny budget and charged to the serve budget instead.
    let inlineRoom =
      left.serve -
      (sel.greatLibraryBytes ?? 0) -
      INLINE_KEEPS_SERVE_BYTES -
      utf8(sel.profile.heads.deny);
    // A first rule may overspend the deny budget; that comes off the room, so the turn total holds.
    const overspent = () => Math.max(0, out.budgetBytes() - left.deny);
    /** Shown whole, a target counts as read for every rule on it, so a deferred one would pass unseen. */
    const shared = (target: string) =>
      queue.filter((c) => c.rule === "pointer" && c.target === target).length > 1;
    const claims: Claim[] = [];
    queue.forEach((c, i) => {
      const full = c.rule === "pointer" ? (c.deny_inline ?? null) : null;
      const inline =
        full !== null &&
        c.target !== null &&
        utf8(full) + 2 <= inlineRoom - overspent() &&
        !out.overLimit(full, true) &&
        !shared(c.target) &&
        !this.inlinedBefore(harness, sel.moment.session, epoch, c.target);
      if (inline) inlineRoom -= utf8(full) + 2;
      const text = inline ? full : (c.deny_text ?? c.text);
      const rule = inline ? "inline" : c.rule;
      let part = text;
      let whole = true;
      if (inline) {
        // It fits whole, checked above.
      } else if (i === 0) {
        if (out.overLimit(text)) {
          // A pointer's deny opens with "Read <target> in full", which must never be cut:
          // cut what follows, then give up the head; if that still cannot fit, deny nothing.
          // Built from the entry's own target, never found by searching the text: a path may
          // itself contain " in full".
          const opening =
            (c.rule === "pointer" || c.rule === "entry") && c.target !== null
              ? (c.opening ?? `Read ${c.target} in full`)
              : "";
          const readLine = text.startsWith(opening) ? opening : "";
          if (utf8(readLine) > out.room()) out.dropHead();
          if (utf8(readLine) > out.room()) {
            this.insertCandidate(momentId, {
              ...this.base(c),
              seam: "deny",
              outcome: "cut_budget",
              reason: "target",
            });
            return;
          }
          part = cutBytes(text, out.room());
          whole = part === text;
        }
      } else if (!out.fits(text)) {
        this.insertCandidate(momentId, {
          ...this.base(c),
          seam: "deny",
          outcome: "deferred",
          reason: out.overLimit(text) ? "moment" : "turn",
        });
        return;
      }
      const id = this.insertCandidate(momentId, {
        ...this.base(c),
        seam: "deny",
        stage: "reserved",
        outcome: whole ? "reserved" : "reserved_truncated",
        reason: rule,
        bytes: utf8(part),
      });
      const claim: Claim = {
        kind: "deny",
        entry: c.entry,
        version: c.version,
        rule,
        whole,
        candidateId: id,
        probe: part,
      };
      out.add(part, claim, inline);
      claims.push(claim);
      // A deny counts toward the cap once shown (on settle or projection evidence), so
      // outstanding and dropped deliveries never spend it and parallel calls stay denied.
      this.run(
        `INSERT INTO deny_state (harness, session, epoch, entry, version, rule_kind, target, denies, first_denied_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)
         ON CONFLICT (harness, session, epoch, entry, version) DO UPDATE
         SET rule_kind = excluded.rule_kind, target = excluded.target
         WHERE deny_state.lifted = 0 AND excluded.rule_kind = 'entry'`,
        harness,
        sel.moment.session,
        epoch,
        c.entry,
        c.version,
        c.rule ?? "inline",
        c.target,
        now,
      );
    });
    const text = out.text();
    if (text === null) return [{ status: 204 }];
    const deny = out.budgetBytes();
    const serve = utf8(text) - deny;
    this.charge(runId, serve, deny);
    this.writeClaims(delivery, harness, sel.moment.session, epoch, runId, claims, {
      kind: sel.profile.deny_evidence ?? "none",
      toolUseId: sel.moment.tool_use_id,
    });
    return [this.render(sel, "deny", text), { runId, serve, deny }];
  }

  private notifyDelivery(
    c: Pick<Candidate, "matcher" | "entry">,
    form: Parameters<Observer["delivery"]>[2],
  ) {
    if (c.matcher !== "intent" || !this.deciding?.obsId) return;
    const { obsId, now } = this.deciding;
    this.notify((sink) => sink.delivery(obsId, c.entry, form, now));
  }

  private suppressReadCue(
    sel: Selection,
    epoch: number,
    momentId: number,
    c: Pick<Candidate, "matcher" | "entry" | "version" | "key" | "score" | "target">,
  ) {
    if (
      c.matcher !== "intent" ||
      c.target === null ||
      !this.wasRead(sel.profile.harness, sel.moment.session, epoch, c.target)
    )
      return false;
    this.insertCandidate(momentId, {
      ...this.base(c),
      outcome: "suppressed",
      reason: "already_read",
    });
    return true;
  }

  /** Serve matching entries as context: first fit in the serve budget and the output limit. */
  private serveContext(
    sel: Selection,
    epoch: number,
    momentId: number,
    runId: string,
    delivery: string,
  ): [Reply, { runId: string; serve: number; deny: number }?] {
    const left = this.budgetLeft(runId);
    const out = new Composer(
      sel.profile.heads.context,
      sel.profile.limit_bytes,
      Math.max(left.serve, 0),
      sel.profile.session_start_limit_bytes,
    );
    const claims: Claim[] = [];
    const pointer = this.eligiblePointer(sel, epoch);
    if (pointer !== null) {
      if (out.fits(pointer.text)) {
        const claim = this.pointerClaim(pointer, momentId, utf8(this.pointerText(sel, pointer)));
        out.add(pointer.text, claim);
        claims.push(claim);
      } else {
        this.insertCandidate(momentId, {
          ...this.base(pointer),
          seam: "context",
          outcome: "cut_budget",
          reason: out.overLimit(pointer.text) ? "moment" : "turn",
        });
      }
    }
    out.keepBack(sel.greatLibraryBytes ?? 0);
    // Carries wait for their own seam, as a moment without candidates does in `decideTx`.
    if (sel.profile.carry_to === null || sel.profile.carry_to === sel.moment.kind)
      this.appendCarries(
        sel.profile.harness,
        sel,
        epoch,
        momentId,
        runId,
        out,
        claims,
        sel.candidates.filter((c) => c.matcher === "exact_key"),
      );
    for (const c of sel.candidates) {
      if (claims.some((claim) => claim.entry === c.entry && claim.version === c.version)) {
        this.notifyDelivery(c, "deduped");
        continue;
      }
      if (this.settledIn(sel, epoch, c)) {
        this.notifyDelivery(c, "deduped");
        this.insertCandidate(momentId, { ...this.base(c), outcome: "deduped" });
        continue;
      }
      if (this.suppressReadCue(sel, epoch, momentId, c)) {
        this.notifyDelivery(c, "suppressed_read");
        continue;
      }
      if (!out.fits(c.text)) {
        this.notifyDelivery(c, "cut_budget");
        this.insertCandidate(momentId, {
          ...this.base(c),
          seam: "context",
          outcome: "cut_budget",
          reason: out.overLimit(c.text) ? "moment" : "turn",
        });
        continue;
      }
      const id = this.insertCandidate(momentId, {
        ...this.base(c),
        seam: "context",
        stage: "reserved",
        outcome: "reserved",
        bytes: utf8(c.text),
      });
      const claim: Claim = {
        kind: "serve",
        entry: c.entry,
        version: c.version,
        rule: null,
        whole: true,
        candidateId: id,
        pointerOnly: c.pointerOnly === true,
      };
      this.notifyDelivery(c, c.pointerOnly ? "pointer" : "inline");
      out.add(c.text, claim);
      claims.push(claim);
    }
    const text = out.text();
    if (text === null) return [{ status: 204 }];
    const bytes = out.budgetBytes();
    this.charge(runId, bytes, 0);
    this.writeClaims(delivery, sel.profile.harness, sel.moment.session, epoch, runId, claims);
    return [this.render(sel, "context", text), { runId, serve: bytes, deny: 0 }];
  }

  /** Keep context until the session's next applicable hook, including startup hooks that timed out. */
  private carry(
    harness: string,
    sel: Selection,
    epoch: number,
    momentId: number,
    runId: string,
    now: number,
  ) {
    for (const c of sel.candidates) {
      if (this.settledIn(sel, epoch, c)) {
        this.notifyDelivery(c, "deduped");
        this.insertCandidate(momentId, { ...this.base(c), outcome: "deduped" });
        continue;
      }
      if (this.suppressReadCue(sel, epoch, momentId, c)) {
        this.notifyDelivery(c, "suppressed_read");
        const waiting =
          "harness = ? AND session = ? AND entry = ? AND state = 'waiting' AND matcher = 'intent'";
        const key = [harness, sel.moment.session, c.entry];
        if (this.observer) {
          const stale = this.all<{ id: number; candidate_id: number }>(
            `SELECT id,candidate_id FROM carries WHERE ${waiting}`,
            ...key,
          );
          for (const carry of stale) this.notifyCarryEnd(carry, "expired");
        }
        this.run(`UPDATE carries SET state = 'expired' WHERE ${waiting}`, ...key);
        continue;
      }
      const older = this.all<{
        id: number;
        candidate_id: number;
        version: string;
        matcher: string | null;
      }>(
        "SELECT id, candidate_id, version, matcher FROM carries WHERE harness = ? AND session = ? AND run_id = ? AND entry = ? AND state = 'waiting'",
        harness,
        sel.moment.session,
        runId,
        c.entry,
      );
      if (
        older.some(
          (o) => o.version === c.version && !(o.matcher === "intent" && c.matcher === "exact_key"),
        )
      ) {
        this.notifyDelivery(c, "deduped");
        this.insertCandidate(momentId, { ...this.base(c), outcome: "deduped", reason: "carried" });
        continue;
      }
      for (const o of older) this.supersedeCarry(o);
      const id = this.insertCandidate(momentId, {
        ...this.base(c),
        seam: "carry",
        outcome: "carried",
      });
      const inserted = this.run(
        `INSERT INTO carries (harness, session, run_id, entry, version, text, candidate_id, state, created_at,
           matcher, score, target, pointer_only)
         VALUES (?, ?, ?, ?, ?, ?, ?, 'waiting', ?, ?, ?, ?, ?)`,
        harness,
        sel.moment.session,
        runId,
        c.entry,
        c.version,
        c.text,
        id,
        now,
        c.matcher,
        c.score ?? null,
        c.target,
        c.pointerOnly ? 1 : 0,
      );
      const obsId = this.deciding?.obsId;
      if (obsId && c.matcher === "intent") {
        this.notify((sink) =>
          sink.createCarry(
            obsId,
            Number(inserted.lastInsertRowid),
            id,
            momentId,
            c.entry,
            c.version,
            c.pointerOnly === true,
            epoch,
            now,
          ),
        );
      }
    }
  }

  private notifyCarryEnd(
    carry: { id: number; candidate_id: number },
    state: "superseded" | "expired" | "cut_budget",
  ) {
    if (!this.deciding) return;
    const { now } = this.deciding;
    this.notify((sink) => sink.endCarry(carry.id, carry.candidate_id, state, now));
  }

  private supersedeCarry(carry: { id: number; candidate_id: number }) {
    this.run("UPDATE carries SET state = 'superseded' WHERE id = ?", carry.id);
    this.notifyCarryEnd(carry, "superseded");
    this.run("UPDATE candidates SET outcome = 'superseded' WHERE id = ?", carry.candidate_id);
  }

  private expireCarries(harness: string, session: string, runId: string) {
    const stale = this.all<{ id: number; candidate_id: number }>(
      "SELECT id, candidate_id FROM carries WHERE harness = ? AND session = ? AND state = 'waiting' AND run_id != ?",
      harness,
      session,
      runId,
    );
    for (const s of stale) {
      this.run("UPDATE carries SET state = 'expired' WHERE id = ?", s.id);
      this.notifyCarryEnd(s, "expired");
      this.run("UPDATE candidates SET outcome = 'carry_expired' WHERE id = ?", s.candidate_id);
    }
  }

  private printCarries(
    harness: string,
    sel: Selection,
    epoch: number,
    momentId: number,
    runId: string,
    delivery: string,
  ): [Reply, { runId: string; serve: number; deny: number }?] {
    const left = this.budgetLeft(runId);
    const out = new Composer(
      sel.profile.heads.context,
      sel.profile.limit_bytes,
      Math.max(left.serve - (sel.greatLibraryBytes ?? 0), 0),
      sel.profile.session_start_limit_bytes,
    );
    const claims: Claim[] = [];
    this.appendCarries(harness, sel, epoch, momentId, runId, out, claims);
    const text = out.text();
    if (text === null) return [{ status: 204 }];
    const bytes = out.budgetBytes();
    this.charge(runId, bytes, 0);
    this.writeClaims(delivery, harness, sel.moment.session, epoch, runId, claims);
    return [this.render(sel, "context", text), { runId, serve: bytes, deny: 0 }];
  }

  private hasCarries(harness: string, session: string, runId: string) {
    return (
      this.get(
        "SELECT 1 FROM carries WHERE harness = ? AND session = ? AND run_id = ? AND state = 'waiting' LIMIT 1",
        harness,
        session,
        runId,
      ) !== undefined
    );
  }

  private appendCarries(
    harness: string,
    sel: Selection,
    epoch: number,
    momentId: number,
    runId: string,
    out: Composer,
    claims: Claim[],
    preferred: ReadonlyArray<Candidate> = [],
  ) {
    // A released reservation can restore an older intent after exact guidance was queued.
    const waiting = this.all<{
      id: number;
      candidate_id: number;
      entry: string;
      version: string;
      text: string;
      matcher: string | null;
      score: number | null;
      target: string | null;
      pointer_only: number;
      superseded: number;
      body_reserved: number;
    }>(
      `SELECT id, candidate_id, entry, version, text, matcher, score, target, pointer_only,
         EXISTS (
           SELECT 1 FROM carries e
           WHERE e.harness = w.harness AND e.session = w.session AND e.run_id = w.run_id
             AND e.state IN ('waiting', 'reserved') AND e.matcher = 'exact_key'
             AND e.entry = w.entry AND e.version = w.version AND w.matcher = 'intent'
         ) AS superseded,
         EXISTS (
           SELECT 1 FROM claims c
           JOIN deliveries d ON d.delivery = c.delivery
           JOIN moments m ON m.id = ?
           WHERE w.matcher = 'intent' AND c.harness = w.harness AND c.session = w.session
             AND c.epoch = m.epoch AND c.entry = w.entry AND c.version = w.version
             AND c.pointer_only = 0 AND c.settled = 0
             AND d.stage = 'reserved' AND d.expires_at >= m.received_at
         ) AS body_reserved
       FROM carries w WHERE harness = ? AND session = ? AND run_id = ? AND state = 'waiting'
       ORDER BY id`,
      momentId,
      harness,
      sel.moment.session,
      runId,
    );
    for (const w of waiting) {
      if (w.superseded) {
        this.supersedeCarry(w);
        continue;
      }
      if (
        preferred.some(
          (c) =>
            c.entry === w.entry &&
            c.version === w.version &&
            (c.matcher === "session_start" || w.matcher === "intent"),
        )
      )
        continue;
      if (claims.some((c) => c.entry === w.entry && c.version === w.version)) continue;
      if (
        this.settledIn(sel, epoch, w) ||
        (w.matcher === "great_library" &&
          !this.greatLibraryOwed(harness, sel.moment.session, epoch))
      ) {
        this.run("UPDATE carries SET state = 'expired' WHERE id = ?", w.id);
        this.notifyCarryEnd(w, "expired");
        continue;
      }
      const base = {
        matcher: w.matcher ?? "exact_key",
        entry: w.entry,
        version: w.version,
        score: w.score,
      };
      if (this.suppressReadCue(sel, epoch, momentId, { ...base, key: null, target: w.target })) {
        this.run("UPDATE carries SET state = 'expired' WHERE id = ?", w.id);
        this.notifyCarryEnd(w, "expired");
        continue;
      }
      // Direct guidance has no carry to retry if released. Keep the intent waiting until settlement.
      if (w.body_reserved) continue;
      const startup = w.matcher === "session_start" && sel.profile.session_start_limit_bytes > 0;
      if (
        startup &&
        out.exceedsLimitAlone(w.text, true) &&
        utf8(w.text) + 2 <= sel.profile.session_start_limit_bytes
      )
        out.dropHead();
      if (!out.fits(w.text, startup)) {
        this.insertCandidate(momentId, {
          ...base,
          seam: "carry_print",
          outcome: "cut_budget",
          reason: out.overLimit(w.text, startup) ? "moment" : "turn",
        });
        // Startup files have no heading of their own. Other hook content can only defer them.
        if (
          startup
            ? utf8(w.text) + 2 > sel.profile.session_start_limit_bytes
            : out.exceedsLimitAlone(w.text)
        ) {
          this.run("UPDATE carries SET state = 'cut_budget' WHERE id = ?", w.id);
          this.notifyCarryEnd(w, "cut_budget");
          this.run(
            "UPDATE candidates SET outcome = 'cut_budget', reason = 'moment' WHERE id = (SELECT candidate_id FROM carries WHERE id = ?)",
            w.id,
          );
        }
        continue;
      }
      const id = this.insertCandidate(momentId, {
        ...base,
        seam: "carry_print",
        stage: "reserved",
        outcome: "reserved",
        bytes: utf8(w.text),
      });
      const claim: Claim = {
        kind: "serve",
        entry: w.entry,
        version: w.version,
        rule: null,
        whole: true,
        candidateId: id,
        carry: { id: w.id, candidate_id: w.candidate_id },
        pointerOnly: w.pointer_only === 1,
      };
      out.add(w.text, claim, startup);
      claims.push(claim);
    }
  }
}
