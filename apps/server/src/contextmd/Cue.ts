// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-timers -- the Cue client times the TCP connect apart from the reply, which fetch cannot, and runs outside Effect beside the synchronous serving state.
/**
 * Asks the Cue service to score a moment's window without holding a local lane: `pre_tool` starts a
 * request its `tool_result` collects; others score at once. A connect failure skips Cue machine-wide
 * until a health probe passes; timeouts, 4xx rejections and lost collects affect one call only.
 */
import type { Policy } from "./Policy.ts";
import type { CueEntry } from "./Store.ts";
import * as NodeHttp from "node:http";
import { KEEP_WARM_PING_TEXT } from "@t3tools/contracts/threadIdleMode";

/** At most how long a tool result waits for the score its pre-tool moment started. */
export const COLLECT_MS = 300;
/** The service drops a request still queued after this. */
const DEADLINE_MS = 1500;
const CONNECT_MS = 500;
export const PROBE_SECONDS = 30;
const PENDING_SECONDS = 600;
const MAX_PENDING = 256;

export type CueStatus =
  | "ok"
  | "started"
  | "not_called"
  | "no_window"
  | "timeout"
  | "connect_failed"
  | "overload"
  | "rejected"
  | "lost"
  | "error";

export interface CueRequest {
  readonly items: ReadonlyArray<readonly [kind: "user" | "asst" | "tool", text: string]>;
  readonly moment: { readonly kind: string; readonly call?: string; readonly output?: string };
  readonly prefilter_top_k?: 0;
  readonly entries: ReadonlyArray<{
    readonly card?: CueEntry["card"];
    readonly id: string;
    readonly doc: string;
    readonly pinned?: boolean;
  }>;
}

export const isProcedure = (id: string) => id.startsWith("agentsmd-");

export const scoreEntry = (e: {
  readonly id: string;
  readonly name: string;
  readonly applies: string;
}) => ({
  id: e.id,
  doc: `${e.name}: ${e.applies}`,
  ...(isProcedure(e.id) ? { pinned: true } : {}),
});

export interface CueReply {
  readonly status: CueStatus;
  /** Round trip as this caller saw it, from request start to reply or failure. */
  readonly ms: number | null;
  /** How long the moment itself waited for it. */
  readonly waitMs: number | null;
  readonly adapter?: string;
  readonly backend?: string;
  readonly instruction_sha?: string;
  readonly cardMeta?: Readonly<Record<string, unknown>>;
  readonly snapshot?: {
    readonly cueSet: readonly CueEntry[];
    readonly policy: Policy;
    readonly obsId?: string;
  };
  readonly threshold?: number;
  readonly scoredIds?: ReadonlyArray<string>;
  readonly scores?: Readonly<Record<string, number>>;
  /** Service-side timing and window size, for the log (never the text). */
  readonly detail?: Readonly<Record<string, unknown>>;
}

/** One HTTP exchange with the service: resolves, never rejects. */
export type Transport = (
  method: "GET" | "POST",
  path: string,
  body: string | null,
  timeoutMs: number,
  signal?: AbortSignal,
) => Promise<
  | { readonly kind: "reply"; readonly status: number; readonly body: string }
  | {
      readonly kind: "connect_failed" | "timeout";
    }
>;

export const httpTransport =
  (base: string): Transport =>
  (method, path, body, timeoutMs, signal) =>
    new Promise((resolve) => {
      if (signal?.aborted) {
        resolve({ kind: "timeout" });
        return;
      }
      let url: URL;
      try {
        url = new URL(path, base);
      } catch {
        resolve({ kind: "connect_failed" });
        return;
      }
      // Only plain HTTP over the tailnet: any other scheme can never connect.
      if (url.protocol !== "http:") {
        resolve({ kind: "connect_failed" });
        return;
      }
      let done = false;
      const onAbort = () => finish({ kind: "timeout" });
      const finish = (r: Awaited<ReturnType<Transport>>) => {
        if (done) return;
        done = true;
        clearTimeout(connectTimer);
        clearTimeout(totalTimer);
        signal?.removeEventListener("abort", onAbort);
        req.destroy();
        resolve(r);
      };
      let req: NodeHttp.ClientRequest;
      try {
        req = NodeHttp.request(url, {
          method,
          headers: body === null ? {} : { "content-type": "application/json" },
        });
      } catch {
        resolve({ kind: "connect_failed" });
        return;
      }
      const connectTimer = setTimeout(() => finish({ kind: "connect_failed" }), CONNECT_MS);
      const totalTimer = setTimeout(() => finish({ kind: "timeout" }), timeoutMs);
      signal?.addEventListener("abort", onAbort, { once: true });
      req.on("socket", (socket) => {
        if (!socket.connecting) clearTimeout(connectTimer);
        else socket.once("connect", () => clearTimeout(connectTimer));
      });
      req.on("error", (cause: NodeJS.ErrnoException) =>
        finish({
          kind: ["ECONNREFUSED", "EHOSTUNREACH", "ENETUNREACH", "ENOTFOUND", "EAI_AGAIN"].includes(
            cause.code ?? "",
          )
            ? "connect_failed"
            : "timeout",
        }),
      );
      req.on("response", (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (c: Buffer) => chunks.push(c));
        res.on("end", () =>
          finish({
            kind: "reply",
            status: res.statusCode ?? 0,
            body: Buffer.concat(chunks).toString("utf8"),
          }),
        );
        res.on("error", () => finish({ kind: "timeout" }));
      });
      req.end(body ?? undefined);
    });

export type CancelReason =
  | "reply_write_failed"
  | "pre_return_timeout"
  | "pre_return_error"
  | "tool_failure_drop"
  | "slot_expired"
  | "slot_replaced";
export interface AfterReply {
  readonly run: () => void;
  readonly cancel: (reason: CancelReason) => void;
}
interface Pending {
  readyAt?: number;
  readonly startedAt: number;
  readonly result: Promise<CueReply>;
  readonly abort?: AbortController;
}

interface Reservation extends Pending {
  collecting: boolean;
  readonly invalidate: (reason: CancelReason) => void;
}

const parseScore = (status: number, body: string, ms: number, request: CueRequest): CueReply => {
  if (status === 503) return { status: "overload", ms, waitMs: null };
  if (status >= 400 && status < 500) {
    let reason = "";
    try {
      const error = (JSON.parse(body) as Record<string, unknown>)["error"];
      // The service names the problem (`NoMessage: no user message`); keep it short, it is not window text.
      reason = typeof error === "string" ? error.slice(0, 120) : "";
    } catch {
      reason = "";
    }
    return { status: "rejected", ms, waitMs: null, detail: { http: status, error: reason } };
  }
  if (status !== 200) return { status: "error", ms, waitMs: null, detail: { http: status } };
  try {
    const out = JSON.parse(body) as Record<string, unknown>;
    const scores = out["scores"];
    const scoredIds = out["scored_ids"] ?? undefined;
    if (
      (typeof out["adapter"] !== "string" && !request.entries.some((e) => e.card)) ||
      typeof out["threshold"] !== "number" ||
      (scoredIds !== undefined &&
        (!Array.isArray(scoredIds) || !scoredIds.every((id) => typeof id === "string"))) ||
      typeof scores !== "object" ||
      scores === null ||
      !Object.values(scores).every((s) => typeof s === "number" && Number.isFinite(s))
    ) {
      return { status: "error", ms, waitMs: null, detail: { reply: "shape" } };
    }
    const { adapter, threshold, scores: _scores, backend: _backend, ...detail } = out;
    const cardMeta: Record<string, unknown> = {};
    for (const key of [
      "card_v1",
      "pack_tokens",
      "cards_admitted",
      "cards_capped",
      "card_meta",
      "instruction_sha",
      "stage2_contract",
      "policies",
    ]) {
      if (Object.hasOwn(detail, key)) {
        cardMeta[key] = detail[key];
        delete detail[key];
      }
    }
    const sha = cardMeta["instruction_sha"];
    if (scoredIds === undefined) delete detail["scored_ids"];
    return {
      status: "ok",
      ms,
      waitMs: null,
      ...(typeof adapter === "string" ? { adapter } : {}),
      ...(typeof detail["attention"] === "string" ? { backend: detail["attention"] } : {}),
      ...(typeof sha === "string" && /^[0-9a-f]{64}$/u.test(sha) ? { instruction_sha: sha } : {}),
      ...(Object.keys(cardMeta).length ? { cardMeta } : {}),
      threshold: threshold as number,
      ...(scoredIds === undefined ? {} : { scoredIds }),
      scores: scores as Record<string, number>,
      detail,
    };
  } catch {
    return { status: "error", ms, waitMs: null, detail: { reply: "json" } };
  }
};

/** What `/health` returns while Cue is actually serving. A status line alone is not enough. */
const healthDocument = (body: string): boolean => {
  try {
    const v = JSON.parse(body) as Record<string, unknown>;
    return v["ok"] === true && typeof v["adapter"] === "string" && v["adapter"] !== "";
  } catch {
    return false;
  }
};

export class CueClient {
  private available: boolean;
  private probing = false;
  private readonly reservations = new Map<string, Reservation>();
  private readonly pending = new Map<string, Pending>();
  private readonly transport: Transport;
  private readonly clock: () => number;
  private readonly onAvailability: ((available: boolean) => void) | undefined;

  constructor(
    transport: Transport,
    clock: () => number = Date.now,
    initiallyAvailable = true,
    onAvailability?: (available: boolean) => void,
  ) {
    this.transport = transport;
    this.clock = clock;
    this.available = initiallyAvailable;
    this.onAvailability = onAvailability;
  }

  private setAvailable(available: boolean) {
    if (this.available === available) return;
    this.available = available;
    // Recording the belief is best-effort: a disk error must not fail the moment.
    try {
      this.onAvailability?.(available);
    } catch {
      return;
    }
  }

  /** Whether the service is believed reachable (false between a connect failure and a good probe). */
  isAvailable() {
    return this.available;
  }

  /** Never rejects: a transport that throws counts as an error for this call. */
  private request(
    req: CueRequest,
    signal?: AbortSignal,
    deadlineMs = DEADLINE_MS,
  ): Promise<CueReply> {
    const t0 = this.clock();
    return Promise.resolve()
      .then(() =>
        this.transport(
          "POST",
          "/score",
          JSON.stringify({ ...req, deadline_ms: deadlineMs }),
          deadlineMs + 100,
          signal,
        ),
      )
      .then((r) => {
        const ms = this.clock() - t0;
        if (r.kind !== "reply") {
          if (r.kind === "connect_failed") this.setAvailable(false);
          return { status: r.kind, ms, waitMs: null } satisfies CueReply;
        }
        return parseScore(r.status, r.body, ms, req);
      })
      .catch((): CueReply => ({ status: "error", ms: this.clock() - t0, waitMs: null }));
  }

  /** One health probe; marks the service available again only for a Cue health document. */
  async probe(): Promise<boolean> {
    if (this.probing) return this.available;
    this.probing = true;
    try {
      const r = await this.transport("GET", "/health", null, 2000);
      if (r.kind === "reply" && r.status === 200 && healthDocument(r.body)) this.setAvailable(true);
      return this.available;
    } catch {
      return this.available;
    } finally {
      this.probing = false;
    }
  }

  private remove(key: string, reason: CancelReason) {
    const token = this.reservations.get(key);
    this.reservations.delete(key);
    token?.invalidate(reason);
  }

  prune(now = this.clock()) {
    for (const [key, token] of this.reservations) {
      if (now - token.startedAt > PENDING_SECONDS * 1000 || this.reservations.size > MAX_PENDING)
        this.remove(key, "slot_expired");
    }
  }

  dropReserved(key: string) {
    this.remove(key, "tool_failure_drop");
  }

  hasReserved(key: string) {
    return this.reservations.has(key);
  }

  reserve(
    key: string,
    build: (signal: AbortSignal) => Promise<CueReply>,
    cancelled: (reason: CancelReason) => void,
    collectable = true,
  ): AfterReply {
    this.remove(key, "slot_replaced");
    const abort = new AbortController();
    const { promise, resolve } = Promise.withResolvers<CueReply>();
    let started = false;
    const token: Reservation = {
      startedAt: this.clock(),
      result: promise,
      collecting: false,
      invalidate: (reason) => {
        abort.abort();
        resolve({ status: "lost", ms: null, waitMs: null });
        if (!started) cancelled(reason);
      },
    };
    this.reservations.set(key, token);
    this.prune();
    const cancel = (reason: CancelReason) => {
      if (!started && this.reservations.get(key) === token) this.remove(key, reason);
    };
    const run = () => {
      if (started || !this.valid(key, token, this.clock())) return;
      started = true;
      const runPending = async () => {
        try {
          const reply = await build(abort.signal);
          token.readyAt = this.clock();
          resolve(reply);
        } catch {
          resolve({ status: "error", ms: null, waitMs: null });
        } finally {
          if (!collectable && this.reservations.get(key) === token) this.reservations.delete(key);
        }
      };
      void runPending();
    };
    return { run, cancel };
  }

  private valid(key: string, token: Reservation, now: number) {
    if (this.reservations.get(key) !== token) return false;
    if (now - token.startedAt <= PENDING_SECONDS * 1000) return true;
    this.remove(key, "slot_expired");
    return false;
  }

  async collectReserved(key: string, waitMs = COLLECT_MS): Promise<CueReply> {
    const token = this.reservations.get(key);
    const start = this.clock();
    if (!token || token.collecting || !this.valid(key, token, start)) {
      return { status: "lost", ms: null, waitMs: 0 };
    }
    // Keep the claimed token visible so replacement, drop and expiry can invalidate the waiter.
    token.collecting = true;
    const reply = await this.within(token.result, waitMs);
    const now = this.clock();
    const waited = now - start;
    if (!this.valid(key, token, now)) return { status: "lost", ms: null, waitMs: waited };
    if (reply === null) {
      this.remove(key, "slot_expired");
      return { status: "timeout", ms: null, waitMs: waited };
    }
    this.reservations.delete(key);
    return { ...reply, waitMs: waited };
  }

  // A shadow collection uses the live deadline but never blocks the live response.
  observe(key: string, deadline: number, record: (ok: boolean) => void) {
    const token = this.reservations.get(key);
    void this.collectReserved(key, Math.max(0, deadline - this.clock())).then((reply) => {
      record(reply.status === "ok" && (token?.readyAt ?? Infinity) <= deadline);
    });
  }

  /** Start scoring for a call; its tool result collects it. Never waits. */
  start(key: string, req: CueRequest, trackReadiness = false): CueReply {
    const now = this.clock();
    for (const [k, p] of this.pending) {
      if (now - p.startedAt > PENDING_SECONDS * 1000 || this.pending.size > MAX_PENDING) {
        p.abort?.abort();
        this.pending.delete(k);
      }
    }
    if (!this.available) {
      const skipped: CueReply = { status: "not_called", ms: null, waitMs: null };
      this.pending.set(key, { startedAt: now, result: Promise.resolve(skipped) });
      return skipped;
    }
    const abort = new AbortController();
    const pending: Pending = { startedAt: now, result: this.request(req, abort.signal), abort };
    this.pending.set(key, pending);
    if (trackReadiness) {
      void pending.result.then(() => {
        pending.readyAt = this.clock();
      });
    }
    return { status: "started", ms: null, waitMs: 0 };
  }

  /** The score a pre-tool moment started, waiting at most `waitMs` for it. */
  async collect(
    key: string,
    waitMs: number = COLLECT_MS,
    trial?: { deadline: number; record: (ok: boolean) => void },
  ): Promise<CueReply> {
    const p = this.pending.get(key);
    if (p === undefined) {
      trial?.record(false);
      return { status: this.available ? "lost" : "not_called", ms: null, waitMs: 0 };
    }
    const t0 = this.clock();
    const r = await this.within(p.result, waitMs);
    const waited = this.clock() - t0;
    this.pending.delete(key);
    trial?.record(r?.status === "ok" && (p.readyAt ?? Infinity) <= trial.deadline);
    if (r === null) {
      p.abort?.abort();
      return { status: "timeout", ms: null, waitMs: waited };
    }
    return { ...r, waitMs: waited };
  }

  /** Drop a started request whose call failed: the failure is rescored with its output. */
  drop(key: string) {
    const p = this.pending.get(key);
    p?.abort?.abort();
    this.pending.delete(key);
  }

  /** Score now and wait at most `waitMs`. */
  async score(req: CueRequest, waitMs = DEADLINE_MS, signal?: AbortSignal): Promise<CueReply> {
    if (!this.available) return { status: "not_called", ms: null, waitMs: 0 };
    const t0 = this.clock();
    const abort = new AbortController();
    const deadlineMs = Math.max(100, Math.floor(waitMs));
    const r = await this.within(
      this.request(
        req,
        signal ? AbortSignal.any([signal, abort.signal]) : abort.signal,
        deadlineMs,
      ),
      waitMs,
    );
    const waited = this.clock() - t0;
    if (r === null) {
      abort.abort();
      return { status: "timeout", ms: null, waitMs: waited };
    }
    return { ...r, waitMs: waited };
  }

  private within<A>(promise: Promise<A>, ms: number): Promise<A | null> {
    return new Promise((resolve) => {
      const timer = setTimeout(() => resolve(null), ms);
      void promise.then((a) => {
        clearTimeout(timer);
        resolve(a);
      });
    });
  }
}

/** A projected turn item, as the serving module reads it for the window. */
export interface TranscriptRow {
  readonly ordinal: number;
  readonly type: string;
  readonly payload_json: string;
}

const ITEM_CHARS = 12_000;
const TOOL_CHARS = 300;

const clip = (text: string, max: number) =>
  text.length <= max ? text : `${text.slice(0, max / 2)}[...]${text.slice(text.length - max / 2)}`;

/**
 * The window items for a thread's projected turn items, oldest first: user and agent messages, and one short
 * line per tool call. Each text is capped; the service's window budget trims further.
 */
export const transcriptItems = (rows: ReadonlyArray<TranscriptRow>): CueRequest["items"] => {
  const out: Array<readonly ["user" | "asst" | "tool", string]> = [];
  for (const row of rows) {
    let p: Record<string, unknown>;
    try {
      p = JSON.parse(row.payload_json) as Record<string, unknown>;
    } catch {
      continue;
    }
    const str = (v: unknown) => (typeof v === "string" ? v : v == null ? "" : JSON.stringify(v));
    if (row.type === "user_message" && typeof p["text"] === "string") {
      if (p["text"] === KEEP_WARM_PING_TEXT) continue;
      const author = p["createdBy"];
      const prefix = author === "agent" || author === "system" ? `[Message from ${author}] ` : "";
      out.push(["user", clip(prefix + p["text"], ITEM_CHARS)]);
    } else if (row.type === "assistant_message" && typeof p["text"] === "string") {
      if (p["text"].trim()) out.push(["asst", clip(p["text"], ITEM_CHARS)]);
    } else if (
      ["command_execution", "dynamic_tool", "file_change", "file_search", "web_search"].includes(
        row.type,
      )
    ) {
      const name = str(p["toolName"]) || row.type;
      const what = str(p["input"]) || str(p["fileName"]) || str(p["pattern"]) || str(p["patterns"]);
      out.push(["tool", clip(`${name}: ${what}`, TOOL_CHARS)]);
    }
  }
  return out;
};
