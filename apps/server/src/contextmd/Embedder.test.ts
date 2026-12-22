// oxlint-disable effecttsgo/node-builtin-import -- Exercise real keep-alive sockets on loopback.
import * as NodeHttp from "node:http";
import { expect, it, vi } from "vite-plus/test";
import { Embedder, type EmbedderConfig, transport } from "./Embedder.ts";
import { contract, contractSha } from "./Embedder.canaries.ts";

const id = "bge-m3-cls-v1";
const config: EmbedderConfig = {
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
const fixture = contract(id, config)!;

function setup(url = config.url) {
  const calls: {
    path: string;
    payload: { model: string; input: string[]; max_length: number; truncation: boolean } | null;
  }[] = [];
  const warnings: string[] = [];
  const state = { failure: "" };
  const client = new Embedder(
    id,
    { ...config, url },
    async (endpoint, body, signal) => {
      const payload = body
        ? (JSON.parse(body) as NonNullable<(typeof calls)[number]["payload"]>)
        : null;
      calls.push({ path: endpoint.pathname, payload });
      if (!payload) return { status: 200, body: "{}" };
      const { input } = payload;
      if (state.failure === "tls") throw new Error("CERT_HAS_EXPIRED");
      if (state.failure === "timeout")
        return new Promise<never>((_, reject) => signal.addEventListener("abort", () => reject()));
      if (state.failure === "error") return { status: 500, body: "" };
      if (input.includes("long"))
        return { status: 400, body: '{"detail":"Input exceeds max_length"}' };
      if (input.includes("bad")) return { status: 400, body: "model unavailable" };
      if (input.includes("interrupt")) state.failure = "post_batch";
      const data = input.map((text, index) => {
        const expected = fixture.canaries.find((row) => row.text === text);
        let embedding = expected?.vector ?? [3, 4, ...new Array<number>(1022).fill(0)];
        if (state.failure === "dims") embedding = [0];
        if (state.failure === "nan") embedding = [NaN, ...embedding.slice(1)];
        if (state.failure === "mismatch" && expected) embedding = embedding.map((x) => -x);
        return { embedding, index };
      });
      const interrupted = state.failure === "post_batch" && input[0] === fixture.canaries[1]!.text;
      if (interrupted) state.failure = "";
      const reconnected = interrupted || state.failure === "reconnect";
      return { status: 200, body: JSON.stringify({ data: data.reverse() }), reconnected };
    },
    (reason) => warnings.push(reason),
  );
  return { client, calls, warnings, state };
}

it("binds the revision and reference together, fails closed for missing pins or incompatible configuration", () => {
  expect(fixture.contract_sha).toHaveLength(64);
  expect(
    contractSha({
      ...config,
      model_revision: "new revision",
      model_repo: "mlx-community/bge-m3-mlx-8bit",
      weights_sha256: "57b597e5aa8c102c2698cc0915760a839e4c1a30bff0a46d7883d27d3f010720",
      canary_reference_sha256: "a".repeat(64),
    }),
  ).not.toBe(fixture.contract_sha);
  expect(contract(id, { ...config, max_tokens: 8191 })).toBeNull();
  expect(contract("poldense-1b-v1", { ...config, model: "PolDense-1B", dims: 1792 })).toBeNull();
  expect(() => new Embedder(id, { ...config, url: "http://example.test/" })).toThrow("HTTPS");
});

it("checks three singleton canaries, normalizes float32 outputs, and isolates overlength documents", async () => {
  const { client, calls, warnings, state } = setup();
  try {
    expect(await client.query("not started")).toBeNull();
    await client.start();
    expect(calls).toEqual(
      fixture.canaries.map((row) => ({
        path: "/v1/embeddings",
        payload: { model: "bge-m3", input: [row.text], max_length: 8192, truncation: false },
      })),
    );
    expect(client.dense_degraded).toBe(false);
    const [ok, long] = await client.batch(["ok", "long"]);
    expect(ok?.slice(0, 2)).toEqual(Float32Array.from([0.6, 0.8]));
    expect(long).toBe("over_length");
    expect(calls.slice(3, 6)).toEqual(calls.slice(0, 3));
    expect(warnings).toEqual(["over_length"]);
    expect(calls.slice(-3)).toEqual(calls.slice(0, 3));
    expect((await client.query("ready"))?.length).toBe(1024);
    state.failure = "mismatch";
    expect(await client.batch(["a", "b"])).toEqual([null, null]);
    expect(client.dense_reason).toBe("canary_mismatch");
    expect(await client.query("during backoff")).toBeNull();
  } finally {
    client.close();
  }
});

it("blocks startup on a canary mismatch or transport error and fails closed on malformed queries", async () => {
  for (const failure of ["mismatch", "tls", "dims", "nan", "error"]) {
    const { client, state, warnings } = setup();
    try {
      state.failure = failure;
      await client.start();
      expect(client.dense_reason).toBe(
        ["tls", "error"].includes(failure) ? "canary_error" : "canary_mismatch",
      );
      expect(await client.batch(["x"])).toEqual([null]);
      expect(warnings.length).toBe(1);
    } finally {
      client.close();
    }
    if (failure === "mismatch") continue;
    const healthy = setup();
    try {
      await healthy.client.start();
      healthy.state.failure = failure;
      expect(await healthy.client.query("a")).toBeNull();
      expect(healthy.client.dense_degraded).toBe(true);
    } finally {
      healthy.client.close();
    }
  }
});

it("applies the local and remote deadlines then retries exactly once, with canaries", async () => {
  vi.useFakeTimers();
  try {
    for (const [url, deadline] of [
      [config.url, 200],
      ["http://127.0.0.1:8000/v1", 150],
    ] as const) {
      const { client, calls, state } = setup(url);
      try {
        await client.start();
        state.failure = "timeout";
        const pending = client.query("timeout");
        await vi.advanceTimersByTimeAsync(deadline - 1);
        expect(client.dense_degraded).toBe(false);
        await vi.advanceTimersByTimeAsync(1);
        expect(await pending).toBeNull();
        expect(client.dense_reason).toBe("timeout");
        state.failure = "";
        await vi.advanceTimersByTimeAsync(29_999);
        expect(calls.length).toBe(4);
        await vi.advanceTimersByTimeAsync(1);
        expect(calls.length).toBe(7);
        expect(client.dense_degraded).toBe(false);
        await vi.advanceTimersByTimeAsync(10_000);
        expect(calls.at(-1)?.path).toBe("/v1/models");
        state.failure = "reconnect";
        expect(await client.query("new socket")).toBeNull();
        state.failure = "";
        await vi.advanceTimersByTimeAsync(0);
        expect(calls.slice(-3)).toEqual(calls.slice(0, 3));
        expect(client.dense_degraded).toBe(false);
      } finally {
        client.close();
      }
    }
  } finally {
    vi.useRealTimers();
  }
});

it("never marks aborted or unrelated 400 batches as over-length", async () => {
  const { client, warnings } = setup();
  try {
    await client.start();
    expect(await client.batch(["ok", "interrupt"])).toEqual([null, null]);
    expect(client.dense_degraded).toBe(false);
    expect((await client.batch(["ok"]))[0]).toBeInstanceOf(Float32Array);
    expect(await client.batch(["ok", "bad"])).toEqual([null, null]);
    expect(client.dense_reason).toBe("http_error");
    expect(warnings).toEqual(["http_error"]);
  } finally {
    client.close();
  }
});

async function loopback(mode: "idle" | "replace" | "reset" | "unstable" | "concurrent") {
  const inputs: string[] = [];
  const degraded: boolean[] = [];
  const secondQuery = Promise.withResolvers<void>();
  const releaseQuery = Promise.withResolvers<void>();
  const closed = Promise.withResolvers<void>();
  const agent = new NodeHttp.Agent({ keepAlive: true, maxSockets: 2 });
  const server = NodeHttp.createServer((request, response) => {
    let body = "";
    request.setEncoding("utf8");
    request.on("data", (chunk: string) => {
      body += chunk;
    });
    request.on("end", () => {
      const {
        input: [text],
      } = JSON.parse(body) as { input: [string] };
      inputs.push(text);
      degraded.push(client.dense_degraded);
      if (mode === "reset" && inputs.length === 2) {
        request.socket.destroy();
        return;
      }
      if ((mode === "replace" && inputs.length === 1) || mode === "unstable") {
        response.setHeader("Connection", "close");
      } else {
        response.setHeader("Keep-Alive", "timeout=5");
      }
      const embedding =
        fixture.canaries.find((c) => c.text === text)?.vector ?? fixture.canaries[0]!.vector;
      if (mode === "idle" && inputs.length === 3) server.keepAliveTimeout = 30;
      const reply = () => response.end(JSON.stringify({ data: [{ index: 0, embedding }] }));
      if (text === "first") void secondQuery.promise.then(reply);
      else if (text === "second") {
        secondQuery.resolve();
        void releaseQuery.promise.then(reply);
      } else reply();
    });
  });
  if (mode === "idle") {
    server.keepAliveTimeoutBuffer = 0;
    agent.once("free", (socket) => socket.once("close", () => closed.resolve()));
  }
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Missing port");
  const warnings: string[] = [];
  const client = new Embedder(
    id,
    { ...config, url: "http://127.0.0.1:" + address.port + "/v1" },
    mode === "idle" ? transport(agent) : undefined,
    (reason) => warnings.push(reason),
  );
  return {
    client,
    inputs,
    degraded,
    warnings,
    closed: closed.promise,
    releaseQuery: releaseQuery.resolve,
    async [Symbol.asyncDispose]() {
      client.close();
      agent.destroy();
      await server[Symbol.asyncDispose]();
    },
  };
}

it("keeps sparse queries dense after a real HTTP keep-alive idle timeout", async () => {
  await using http = await loopback("idle");
  await http.client.start();
  await http.closed;
  expect(await http.client.query("after idle")).toHaveLength(config.dims);
  expect(http.inputs).toEqual([...fixture.canaries.map((c) => c.text), "after idle"]);
  expect(http.client.dense_degraded).toBe(false);
});

it("keeps the canary socket while concurrent queries fill the pool", async () => {
  await using http = await loopback("concurrent");
  await http.client.start();
  // With a shared two-socket pool the second query takes C1's socket before C2.
  const batch = http.client.batch(["doc"]);
  const first = http.client.query("first");
  const second = http.client.query("second");
  const result = await batch;
  http.releaseQuery();
  expect(await first).toHaveLength(config.dims);
  expect(await second).toHaveLength(config.dims);
  expect(result[0]).toHaveLength(config.dims);
  const trio = fixture.canaries.map((c) => c.text);
  expect(http.inputs.filter((text) => trio.includes(text))).toEqual([...trio, ...trio, ...trio]);
});

it("restarts at C1 on socket replacement or reset mid-verification and bounds retries", async () => {
  const trio = fixture.canaries.map((c) => c.text);
  for (const mode of ["replace", "reset", "unstable"] as const) {
    await using http = await loopback(mode);
    await http.client.start();
    expect(http.degraded.every(Boolean)).toBe(true);
    if (mode === "unstable") {
      expect(http.inputs.length).toBeLessThanOrEqual(6);
      expect(http.warnings).toEqual(["canary_error"]);
      expect(http.client.dense_degraded).toBe(true);
    } else {
      expect(http.inputs).toEqual([...trio.slice(0, 2), ...trio]);
      expect(http.client.dense_degraded).toBe(false);
    }
  }
});
