// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-timers -- Node Agents give the index explicit socket limits, TLS reuse and cancellation including queue time.
import * as NodeHttp from "node:http";
import * as NodeHttps from "node:https";
import type * as NodeNet from "node:net";
import { contract, type EmbedderConfig } from "./Embedder.canaries.ts";
export { type EmbedderConfig, passage_format } from "./Embedder.canaries.ts";

interface Response {
  status: number;
  body: string;
  socket?: NodeNet.Socket;
  reconnected?: boolean;
}
type Transport = (url: URL, body: string | null, signal: AbortSignal) => Promise<Response>;

export function transport(agent: NodeHttp.Agent): Transport {
  return (url, body, signal) =>
    new Promise((resolve, reject) => {
      const protocol = url.protocol === "https:" ? NodeHttps : NodeHttp;
      const req = protocol.request(
        url,
        {
          agent,
          signal,
          method: body === null ? "GET" : "POST",
          headers:
            body === null
              ? {}
              : { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) },
        },
        (res) => {
          // A new connection after idle expiry is normal. Compare sockets only
          // within a single three-request verification, not across user queries.
          const socket = res.socket;
          let result = "";
          res.setEncoding("utf8");
          res.on("data", (data: string) => {
            result += data;
            if (result.length > 8 * 1024 * 1024) res.destroy(new Error("oversized response"));
          });
          res.on("error", reject);
          res.on("end", () => resolve({ status: res.statusCode ?? 0, body: result, socket }));
        },
      );
      req.on("error", reject);
      req.end(body ?? undefined);
    });
}

function normalize(vector: unknown, dims: number) {
  if (!Array.isArray(vector) || vector.length !== dims || !vector.every(Number.isFinite))
    return null;
  const length = Math.sqrt((vector as number[]).reduce((sum, x) => sum + x * x, 0));
  return length > 0 && Number.isFinite(length)
    ? Float32Array.from(vector as number[], (x) => x / length)
    : null;
}

function vectors(body: string, count: number, dims: number) {
  const { data } = JSON.parse(body) as { data: { index: number; embedding: unknown }[] };
  if (!Array.isArray(data) || data.length !== count) throw new Error("invalid_response");
  const result: Float32Array[] = [];
  for (const row of data) {
    const { index, embedding } = row;
    if (!Number.isInteger(index) || index < 0 || index >= count || result[index])
      throw new Error("invalid_response");
    const v = normalize(embedding, dims);
    if (!v) throw new Error("invalid_vector");
    result[index] = v;
  }
  return result;
}

type BatchItem = Float32Array | "over_length" | null;

export class Embedder {
  readonly id: string;
  readonly config: EmbedderConfig;
  readonly contract_sha: string | null;
  private readonly pin: ReturnType<typeof contract>;
  private readonly agent: NodeHttp.Agent;
  private readonly send: Transport;
  private readonly probeAgent: NodeHttp.Agent;
  private readonly sendProbe: Transport;
  private readonly warn: (reason: string) => void;
  private readonly base: URL;
  private reason: string | null;
  private enabled = false;
  private keepWarm?: NodeJS.Timeout;
  private periodic?: NodeJS.Timeout;
  private backoff: NodeJS.Timeout | null = null;
  private probe: Promise<void> | null = null;
  private generation = 0;

  constructor(
    id: string,
    config: EmbedderConfig,
    send?: Transport,
    warn: (reason: string) => void = (reason) =>
      process.emitWarning(`ContextMD embedder ${id}: ${reason}`),
  ) {
    this.id = id;
    this.config = Object.freeze({ ...config });
    this.base = new URL(config.url.replace(/\/*$/u, "/"));
    const https = this.base.protocol === "https:";
    if (
      !https &&
      !(
        this.base.protocol === "http:" &&
        ["localhost", "127.0.0.1", "[::1]"].includes(this.base.hostname)
      )
    )
      throw new Error("HTTPS required outside loopback");
    const Client = https ? NodeHttps : NodeHttp;
    this.agent = new Client.Agent({ keepAlive: true, maxSockets: 2 });
    this.send = send ?? transport(this.agent);
    // Keep all three canaries on one socket even when queries fill the regular pool.
    this.probeAgent = new Client.Agent({ keepAlive: true, maxSockets: 1 });
    this.sendProbe = send ?? transport(this.probeAgent);
    this.warn = warn;
    this.pin = contract(id, config);
    this.contract_sha = this.pin?.contract_sha ?? null;
    this.reason = this.pin ? "not_ready" : "embedder_contract";
  }

  get dense_reason() {
    return this.reason;
  }
  get dense_degraded() {
    return this.reason !== null;
  }

  private async request(input: string[] | null, background = false, send = this.send) {
    const url = new URL(input ? "embeddings" : "models", this.base);
    // The 32-document background batch alone measures 217 ms, above both query ceilings.
    const timeout = background
      ? 2_000
      : Math.min(this.config.timeout_ms, url.protocol === "https:" ? 200 : 150);
    const body = input
      ? JSON.stringify({
          model: this.config.model,
          input,
          truncation: false,
          max_length: this.config.max_tokens,
        })
      : null;
    const controller = new AbortController();
    const expired = Promise.withResolvers<never>();
    const timer = setTimeout(() => {
      controller.abort();
      expired.reject(new Error("timeout"));
    }, timeout);
    try {
      return await Promise.race([send(url, body, controller.signal), expired.promise]);
    } catch {
      throw new Error(controller.signal.aborted ? "timeout" : "connect_failed");
    } finally {
      clearTimeout(timer);
    }
  }

  private degrade(reason: string) {
    if (!this.enabled || this.backoff) return;
    if (this.reason !== reason) this.warn(reason);
    this.reason = reason;
    this.generation++;
    this.backoff = setTimeout(() => {
      this.backoff = null;
      void this.verify();
    }, 30_000).unref();
  }

  private async check(retry = true): Promise<void> {
    if (!this.pin) return;
    const generation = this.generation;
    let previous: Response | undefined;
    const restart = () => {
      if (!retry) return this.degrade("canary_error");
      this.reason = "reconnect";
      this.generation++;
      return this.check(false);
    };
    try {
      for (const { text, vector } of this.pin.canaries) {
        const response = await this.request([text], false, this.sendProbe);
        if (!this.enabled || generation !== this.generation) return;
        if (response.reconnected || (previous && response.socket !== previous.socket))
          return restart();
        if (response.status !== 200) return this.degrade("canary_error");
        const [live] = vectors(response.body, 1, this.config.dims);
        const cosine = vector.reduce((sum, x, i) => sum + x * live![i]!, 0);
        if (cosine < 0.999) return this.degrade("canary_mismatch");
        previous = response;
      }
      this.reason = null;
    } catch (error) {
      if (!this.enabled || generation !== this.generation) return;
      if (previous && error instanceof Error && error.message === "connect_failed")
        return restart();
      this.degrade(
        error instanceof Error && error.message === "invalid_vector"
          ? "canary_mismatch"
          : "canary_error",
      );
    }
  }

  private verify() {
    if (!this.enabled || this.backoff) return Promise.resolve();
    this.probe ??= this.check().finally(() => {
      this.probe = null;
    });
    return this.probe;
  }

  private async warm() {
    if (this.probe || this.backoff) return;
    try {
      const response = await this.request(null);
      if (response.status !== 200) this.degrade("http_error");
      else if (response.reconnected) this.reconnect();
    } catch {
      this.degrade("connect_failed");
    }
  }

  private async freshVerification() {
    // An in-flight probe may predate a reconnect or a model swap during the batch.
    if (this.probe) await this.probe;
    await this.verify();
  }

  private reconnect() {
    if (!this.enabled || this.backoff) return;
    this.reason = "reconnect";
    this.generation++;
    void this.freshVerification();
  }

  async start() {
    if (this.enabled) return this.probe ?? undefined;
    this.enabled = true;
    if (!this.pin) return this.warn("embedder_contract");
    this.keepWarm = setInterval(() => void this.warm(), 20_000).unref();
    this.periodic = setInterval(() => void this.verify(), 30 * 60_000).unref();
    await this.verify();
  }

  close() {
    this.enabled = false;
    this.generation++;
    this.reason = "closed";
    clearInterval(this.keepWarm);
    clearInterval(this.periodic);
    if (this.backoff) clearTimeout(this.backoff);
    this.backoff = null;
    this.agent.destroy();
    this.probeAgent.destroy();
  }

  private async embed(input: string[], background: boolean): Promise<BatchItem[]> {
    const empty = input.map(() => null);
    if (!input.length || !this.enabled || this.dense_degraded) return empty;
    try {
      const response = await this.request(input, background);
      if (response.reconnected) {
        this.reconnect();
        return empty;
      }
      // Do not permanently skip a document for an unrelated 400, an
      // interrupted generation, or an error applying to the batch as a whole.
      if (
        response.status === 400 &&
        background &&
        /(?:too long|too many tokens|context_length_exceeded|maximum context length is|exceed[^.]{0,80}(?:length|tokens|token[_ ]limit))/iu.test(
          response.body,
        )
      ) {
        if (input.length === 1) {
          this.warn("over_length");
          return ["over_length"];
        }
        const individual: BatchItem[] = [];
        for (const text of input) {
          const [result] = await this.embed([text], true);
          if (!result) return empty;
          individual.push(result);
        }
        return individual;
      }
      if (response.status !== 200) throw new Error("http_error");
      return vectors(response.body, input.length, this.config.dims);
    } catch (error) {
      this.degrade(
        error instanceof Error &&
          [
            "http_error",
            "invalid_response",
            "invalid_vector",
            "timeout",
            "connect_failed",
          ].includes(error.message)
          ? error.message
          : "invalid_response",
      );
      return empty;
    }
  }

  async query(text: string) {
    const generation = this.generation;
    const [vector] = await this.embed([this.config.query_prefix + text], false);
    return generation === this.generation && vector instanceof Float32Array ? vector : null;
  }

  async batch(texts: readonly string[]) {
    if (texts.length > 32) throw new RangeError("At most 32 background inputs");
    if (!texts.length || !this.enabled || this.dense_degraded) return texts.map(() => null);
    await this.freshVerification();
    if (this.dense_degraded) return texts.map(() => null);
    const generation = this.generation;
    const vectors = await this.embed(
      texts.map((text) => this.config.doc_prefix + text),
      true,
    );
    // Do not publish even a successful batch until the endpoint still proves its identity.
    if (vectors.some((v) => v instanceof Float32Array)) await this.freshVerification();
    return generation === this.generation && !this.dense_degraded ? vectors : texts.map(() => null);
  }
}
