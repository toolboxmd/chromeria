// oxlint-disable effecttsgo/node-builtin-import -- the transport test runs a real local HTTP server.
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";

import { resolvePolicy } from "./Policy.ts";
import { KEEP_WARM_PING_TEXT } from "@t3tools/contracts/threadIdleMode";
import { assert, describe, it } from "@effect/vitest";

import {
  CueClient,
  httpTransport,
  transcriptItems,
  type CueReply,
  type CueRequest,
  type Transport,
} from "./Cue.ts";

/** A wait long enough for a fake transport that answers at once. */
const WAIT = 500;

const REQ: CueRequest = {
  items: [["user", "Open the PR"]],
  moment: { kind: "user_message" },
  entries: [{ id: "a", doc: "A: when" }],
};

const OK = JSON.stringify({
  adapter: "v1",
  threshold: 0.5,
  scores: { a: 1.25 },
  ms: 300,
  queue_ms: 0,
});

/** A transport that answers from a queue and records each call. */
const scripted = (
  answers: Array<Awaited<ReturnType<Transport>> | Promise<Awaited<ReturnType<Transport>>>>,
) => {
  const calls: Array<{ method: string; path: string; body: string | null; timeoutMs: number }> = [];
  const transport: Transport = (method, path, body, timeoutMs) => {
    calls.push({ method, path, body, timeoutMs });
    const next = answers.shift();
    if (next === undefined) throw new Error("unexpected call");
    return Promise.resolve(next);
  };
  return { transport, calls };
};

describe("Cue client", () => {
  it.each([{ scoredIds: undefined }, { scoredIds: null }, { scoredIds: ["a"] }, { scoredIds: [] }])(
    "scores a message with shortlist %j",
    async ({ scoredIds }) => {
      const body = JSON.stringify({ ...JSON.parse(OK), scored_ids: scoredIds });
      const { transport, calls } = scripted([{ kind: "reply", status: 200, body }]);
      const r = await new CueClient(transport).score(REQ, WAIT);
      assert.strictEqual(r.status, "ok");
      assert.deepStrictEqual([r.adapter, r.threshold, r.scores], ["v1", 0.5, { a: 1.25 }]);
      assert.deepStrictEqual(r.scoredIds, scoredIds ?? undefined);
      assert.deepStrictEqual(r.detail, {
        ms: 300,
        queue_ms: 0,
        ...(scoredIds ? { scored_ids: scoredIds } : {}),
      });
      assert.strictEqual(calls[0]!.path, "/score");
      assert.deepStrictEqual(JSON.parse(calls[0]!.body!).entries, REQ.entries);
    },
  );

  it("leaves a missing adapter for policy fallback only on card requests", async () => {
    const body = JSON.stringify({ threshold: 1, scores: { a: 2 } });
    const answer = { kind: "reply", status: 200, body } as const;
    const client = new CueClient(scripted([answer, answer]).transport);
    const card = {
      type: "library",
      title: "Test",
      scope: "library",
      applies: "",
      matched: "",
    } as const;
    const reply = await client.score({
      ...REQ,
      entries: [...REQ.entries, { id: "b", doc: "b", card }],
    });
    assert.equal(reply.status, "ok");
    assert.isUndefined(reply.adapter);
    assert.equal((await client.score(REQ)).status, "error");
  });

  it("rejects a non-array shortlist", async () => {
    const body = JSON.stringify({ ...JSON.parse(OK), scored_ids: "a" });
    const { transport } = scripted([{ kind: "reply", status: 200, body }]);
    const reply = await new CueClient(transport).score(REQ, WAIT);
    assert.equal(reply.status, "error");
    assert.deepStrictEqual(reply.detail, { reply: "shape" });
  });

  it.each([
    ["user_message", 1600, 1600],
    ["tool_failure", 889.9, 889],
    ["tool_failure", 30, 100],
  ] as const)(
    "sends the %s wait of %d ms to Cue with 100 ms transport grace",
    async (kind, wait, deadline) => {
      const { transport, calls } = scripted([{ kind: "reply", status: 200, body: OK }]);
      await new CueClient(transport).score({ ...REQ, moment: { kind } }, wait);
      const call = calls[0]!;
      assert.deepStrictEqual(
        [JSON.parse(call.body!).deadline_ms, call.timeoutMs],
        [deadline, deadline + 100],
      );
    },
  );

  it("marks the service unavailable on a connect failure, skips it, and returns after a good probe", async () => {
    const { transport, calls } = scripted([
      { kind: "connect_failed" },
      { kind: "connect_failed" },
      { kind: "reply", status: 200, body: "ok" },
      { kind: "reply", status: 200, body: JSON.stringify({ ok: true, adapter: "v1" }) },
      { kind: "reply", status: 200, body: OK },
    ]);
    const changes: boolean[] = [];
    const c = new CueClient(transport, Date.now, true, (up) => changes.push(up));
    assert.strictEqual((await c.score(REQ, WAIT)).status, "connect_failed");
    assert.isFalse(c.isAvailable());
    assert.deepStrictEqual(changes, [false]);
    assert.strictEqual((await c.score(REQ, WAIT)).status, "not_called");
    assert.strictEqual(c.start("k", REQ).status, "not_called");
    assert.strictEqual((await c.collect("k")).status, "not_called");
    assert.strictEqual((await c.collect("no-start-while-down")).status, "not_called");
    assert.strictEqual(calls.length, 1);
    assert.isFalse(await c.probe());
    assert.isFalse(await c.probe());
    assert.isTrue(await c.probe());
    assert.deepStrictEqual(changes, [false, true]);
    assert.strictEqual((await c.score(REQ, WAIT)).status, "ok");
  });

  it("stays skipped when constructed down, until a health document arrives", async () => {
    const { transport, calls } = scripted([
      { kind: "reply", status: 200, body: JSON.stringify({ ok: true, adapter: "v1" }) },
      { kind: "reply", status: 200, body: OK },
    ]);
    const c = new CueClient(transport, Date.now, false);
    assert.strictEqual((await c.score(REQ, WAIT)).status, "not_called");
    assert.strictEqual(c.start("k", REQ).status, "not_called");
    assert.strictEqual(calls.length, 0);
    assert.isTrue(await c.probe());
    assert.strictEqual(calls.at(-1)!.path, "/health");
    assert.strictEqual((await c.score(REQ, WAIT)).status, "ok");
  });

  it("logs a slow or refused reply for that call only", async () => {
    const { transport } = scripted([
      { kind: "timeout" },
      { kind: "reply", status: 503, body: "{}" },
      { kind: "reply", status: 200, body: "not json" },
    ]);
    const c = new CueClient(transport);
    assert.strictEqual((await c.score(REQ, WAIT)).status, "timeout");
    assert.strictEqual((await c.score(REQ, WAIT)).status, "overload");
    assert.strictEqual((await c.score(REQ, WAIT)).status, "error");
    assert.isTrue(c.isAvailable());
  });

  it("logs a refused request as rejected with the service's reason, and keeps the service available", async () => {
    const { transport } = scripted([
      { kind: "reply", status: 400, body: JSON.stringify({ error: "NoMessage: no user message" }) },
      { kind: "reply", status: 200, body: OK },
    ]);
    const c = new CueClient(transport);
    const r = await c.score(REQ, WAIT);
    assert.strictEqual(r.status, "rejected");
    assert.deepStrictEqual(r.detail, { http: 400, error: "NoMessage: no user message" });
    assert.isTrue(c.isAvailable());
    assert.strictEqual((await c.score(REQ, WAIT)).status, "ok");
  });

  it("collects what a pre-tool moment started, aborts on timeout, and calls a missing start lost", async () => {
    let aborted = false;
    const pending = new Promise<Awaited<ReturnType<Transport>>>(() => {});
    const transport: Transport = (_m, _p, _b, _t, signal) => {
      signal?.addEventListener("abort", () => {
        aborted = true;
      });
      return pending;
    };
    const c = new CueClient(transport);
    assert.strictEqual(c.start("call-1", REQ).status, "started");
    // Timed-out collect aborts the HTTP request and drops the pending slot so GPU work stops.
    assert.strictEqual((await c.collect("call-1", 20)).status, "timeout");
    assert.isTrue(aborted);
    assert.strictEqual((await c.collect("call-1", 20)).status, "lost");
    assert.strictEqual((await c.collect("never-started", 20)).status, "lost");

    // Fast reply is collected once, then lost.
    const { transport: fast } = scripted([{ kind: "reply", status: 200, body: OK }]);
    const c2 = new CueClient(fast);
    assert.strictEqual(c2.start("call-2", REQ).status, "started");
    const r = await c2.collect("call-2", 20);
    assert.strictEqual(r.status, "ok");
    assert.isAtMost(r.waitMs!, 20);
    assert.strictEqual((await c2.collect("call-2", 20)).status, "lost");
  });

  it.each([600_000, 600_001])("preserves legacy start pruning at %d ms", async (age) => {
    let now = 0;
    const client = new CueClient(
      async () => ({ kind: "reply", status: 200, body: OK }),
      () => now,
    );
    client.start("old", REQ);
    now = age;
    client.start("next", REQ);
    assert.equal((await client.collect("old")).status, age === 600_000 ? "ok" : "lost");
  });

  it("preserves legacy deletion even if a new start replaces the key while collecting", async () => {
    const first = Promise.withResolvers<Awaited<ReturnType<Transport>>>();
    const { transport } = scripted([first.promise, { kind: "timeout" }]);
    const client = new CueClient(transport);
    client.start("key", REQ);
    const collecting = client.collect("key");
    client.start("key", REQ);
    first.resolve({ kind: "reply", status: 200, body: OK });
    assert.equal((await collecting).status, "ok");
    assert.equal((await client.collect("key")).status, "lost");
  });

  it("never rejects or throws when the transport does, so the server keeps running", async () => {
    const throwing: Transport = () => {
      throw new Error("boom");
    };
    const c = new CueClient(throwing);
    assert.strictEqual((await c.score(REQ, WAIT)).status, "error");
    assert.strictEqual(c.start("k", REQ).status, "started");
    assert.strictEqual((await c.collect("k", 50)).status, "error");
    assert.isTrue(await c.probe());
  });

  it("waits at most the given time for a score it needs now", async () => {
    const { transport } = scripted([new Promise(() => {})]);
    // The transport never answers, so returning at all proves the wait is bounded.
    const r = await new CueClient(transport).score(REQ, 30);
    assert.strictEqual(r.status, "timeout");
  });
});

describe("Cue HTTP transport", () => {
  const listen = (handler: NodeHttp.RequestListener) =>
    new Promise<{ url: string; close: () => void }>((resolve) => {
      const server = NodeHttp.createServer(handler);
      server.listen(0, "127.0.0.1", () => {
        const { port } = server.address() as NodeNet.AddressInfo;
        resolve({ url: `http://127.0.0.1:${port}`, close: () => server.close() });
      });
    });

  it("tells a refused connection from a slow reply", async () => {
    const closed = await listen(() => {});
    closed.close();
    assert.deepStrictEqual(await httpTransport(closed.url)("GET", "/health", null, 1000), {
      kind: "connect_failed",
    });
    const slow = await listen(() => {});
    try {
      assert.deepStrictEqual(await httpTransport(slow.url)("GET", "/health", null, 100), {
        kind: "timeout",
      });
    } finally {
      slow.close();
    }
  });

  it("treats a URL that is not plain HTTP as unreachable instead of throwing", async () => {
    for (const base of ["https://127.0.0.1:1", "ftp://example", "not a url"]) {
      assert.deepStrictEqual(await httpTransport(base)("GET", "/health", null, 1000), {
        kind: "connect_failed",
      });
    }
  });

  it("posts the body and returns status and reply", async () => {
    const s = await listen((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ echo: Buffer.concat(chunks).toString("utf8"), path: req.url }));
      });
    });
    try {
      const r = await httpTransport(s.url)("POST", "/score", '{"x":1}', 1000);
      assert.strictEqual(r.kind, "reply");
      if (r.kind === "reply") {
        assert.strictEqual(r.status, 200);
        assert.deepStrictEqual(JSON.parse(r.body), { echo: '{"x":1}', path: "/score" });
      }
    } finally {
      s.close();
    }
  });
});

describe("transcript items", () => {
  it("keeps user and agent text and one short line per tool call, in order", () => {
    let ordinal = 0;
    const row = (type: string, payload: Record<string, unknown>) => ({
      ordinal: ++ordinal,
      type,
      payload_json: JSON.stringify(payload),
    });
    const quote = "[Assistant quote](t3-citation://thread/message) please explain";
    const items = transcriptItems([
      row("user_message", { text: quote, createdBy: "user" }),
      row("user_message", { text: KEEP_WARM_PING_TEXT, createdBy: "agent" }),
      row("user_message", { text: "Report", createdBy: "agent" }),
      row("user_message", { text: "Notice", createdBy: "system" }),
      row("user_message", { text: "Fix the bug" }),
      row("assistant_message", { text: "   " }),
      row("command_execution", { input: "pytest -q" }),
      row("dynamic_tool", { toolName: "mcp__t3__task_status", input: { taskId: "t1" } }),
      row("file_change", { fileName: "/repo/a.ts", diffStr: "huge diff" }),
      row("assistant_message", { text: "Done." }),
      row("reasoning", { text: "hidden" }),
      { ordinal: 99, type: "user_message", payload_json: "{not json" },
    ]);
    assert.deepStrictEqual(items, [
      ["user", quote],
      ["user", "[Message from agent] Report"],
      ["user", "[Message from system] Notice"],
      ["user", "Fix the bug"],
      ["tool", "command_execution: pytest -q"],
      ["tool", 'mcp__t3__task_status: {"taskId":"t1"}'],
      ["tool", "file_change: /repo/a.ts"],
      ["asst", "Done."],
    ]);
  });
});

it("keeps all card fields outside legacy detail, exposing only validated SHA and backend", async () => {
  const keys = {
    card_v1: true,
    pack_tokens: 500,
    cards_admitted: 1,
    cards_capped: 1,
    card_meta: { a: { wrapped_tokens: 90 } },
    instruction_sha: "a".repeat(64),
    stage2_contract: "cue-score/2",
    policies: [],
  };
  const { transport } = scripted(
    [keys, { ...keys, instruction_sha: "invalid" }].map((meta) => ({
      kind: "reply",
      status: 200,
      body: JSON.stringify({ ...JSON.parse(OK), attention: "flex", ...meta }),
    })),
  );
  const client = new CueClient(transport);
  const reply = await client.score(REQ);
  assert.deepEqual(reply.detail, { ms: 300, queue_ms: 0, attention: "flex" });
  assert.deepEqual(reply.cardMeta, keys);
  assert.equal(reply.backend, "flex");
  assert.equal(reply.instruction_sha, keys.instruction_sha);
  assert.isUndefined((await client.score(REQ)).instruction_sha);
});

describe("deferred Cue collection", () => {
  const snapshot = (obsId: string): CueReply => ({
    status: "ok",
    ms: 1,
    waitMs: 0,
    snapshot: { cueSet: [], obsId, policy: resolvePolicy({ status: "ok", ms: 1, waitMs: 0 }) },
  });

  it("keeps a legacy request and reservation with the same key independent", async () => {
    const client = new CueClient(async () => ({ kind: "reply", status: 200, body: OK }));
    client
      .reserve(
        "k",
        async () => snapshot("reserved"),
        () => {},
      )
      .run();
    client.start("k", REQ);
    assert.deepEqual((await client.collect("k")).scores, { a: 1.25 });
    assert.equal((await client.collect("k")).status, "lost");
    assert.equal((await client.collectReserved("k")).snapshot?.obsId, "reserved");
  });

  it.each([600_000, 600_001])(
    "checks ready slot age at collection without pruning at %d ms",
    async (age) => {
      let now = 0;
      const client = new CueClient(
        async () => ({ kind: "timeout" }),
        () => now,
      );
      client
        .reserve(
          "k",
          async () => snapshot("old"),
          () => {},
        )
        .run();
      await Promise.resolve();
      now = age;
      const reply = await client.collectReserved("k");
      assert.equal(reply.status, age === 600_000 ? "ok" : "lost");
      assert.equal(reply.snapshot?.obsId, age === 600_000 ? "old" : undefined);
    },
  );

  it.each(["claimed", "replaced", "expired"])(
    "rejects duplicate or stale snapshots while awaiting a reservation: %s",
    async (action) => {
      let now = 0;
      const client = new CueClient(
        async () => ({ kind: "timeout" }),
        () => now,
      );
      const build = Promise.withResolvers<CueReply>();
      client
        .reserve(
          "k",
          () => build.promise,
          () => {},
        )
        .run();
      const first = client.collectReserved("k");
      const second = client.collectReserved("k");
      if (action === "expired") now = 600_001;
      if (action === "replaced")
        client
          .reserve(
            "k",
            async () => snapshot("new"),
            () => {},
          )
          .run();
      build.resolve(snapshot("old"));
      const [a, b] = await Promise.all([first, second]);
      assert.equal(a.status, action === "claimed" ? "ok" : "lost");
      assert.equal(a.snapshot?.obsId, action === "claimed" ? "old" : undefined);
      assert.equal(b.status, "lost");
      assert.isUndefined(b.snapshot);
      if (action === "replaced")
        assert.equal((await client.collectReserved("k")).snapshot?.obsId, "new");
    },
  );
});

it("never revives dropped, expired or replaced deferred jobs and keeps the new slot", async () => {
  let now = 0;
  const client = new CueClient(
    async () => ({ kind: "timeout" }),
    () => now,
  );
  const events: string[] = [];
  const reserve = () =>
    client.reserve(
      "k",
      async () => {
        events.push("built");
        return { status: "ok", ms: 1, waitMs: 0 };
      },
      (reason) => events.push(reason),
    );
  const first = reserve();
  client.dropReserved("k");
  first.run();
  const second = reserve();
  now = 601000;
  second.run();
  const third = reserve();
  const fourth = reserve();
  third.run();
  third.cancel("pre_return_error");
  fourth.run();
  fourth.run();
  fourth.cancel("pre_return_error");
  assert.equal((await client.collectReserved("k")).status, "ok");
  assert.deepEqual(events, ["tool_failure_drop", "slot_expired", "slot_replaced", "built"]);
});

it("measures both trial results at the arrival deadline without changing legacy delivery", async () => {
  for (const ready of [299, 300, 301]) {
    const client = new CueClient(
      async () => ({ kind: "reply", status: 200, body: OK }),
      () => ready,
    );
    client.start("live", REQ, true);
    client
      .reserve(
        "shadow",
        async () => ({ status: "ok", ms: 1, waitMs: 0 }),
        () => {},
      )
      .run();
    const trial = Promise.withResolvers<boolean>();
    client.observe("shadow", 300, trial.resolve);
    const results: boolean[] = [];
    assert.equal(
      (await client.collect("live", 300, { deadline: 300, record: (ok) => results.push(ok) }))
        .status,
      "ok",
    );
    assert.deepEqual(results, [ready <= 300]);
    assert.equal(await trial.promise, ready <= 300);
  }
});
