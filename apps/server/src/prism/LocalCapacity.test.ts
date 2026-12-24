import { assert, describe, it, vi } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as Database from "../persistence/Sqlite.ts";
import {
  checkLocalCapacity,
  countLiveLocalRuns,
  defaultProbeLocalCapacity,
  LOCAL_CAPACITY_LEASE_TTL_MS,
  LOCAL_CAPACITY_PROBE_TIMEOUT,
  LocalCapacityProbe,
  LocalCapacityRegistry,
  makeLocalCapacityState,
  openCodeUpstreamPrefix,
  parseOmlxStatusBody,
  type LocalCapacityProbeResult,
} from "./LocalCapacity.ts";

const opencodeId = ProviderInstanceId.make("opencode");
const statusUrl = "http://127.0.0.1:8000/api/status";

const insertRun = (input: {
  readonly runId: string;
  readonly instanceId?: ProviderInstanceId;
  readonly status: string;
  readonly model: string;
}) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`INSERT INTO orchestration_v2_projection_runs (
      run_id, thread_id, ordinal, provider, provider_instance_id, status, requested_at, completed_at, payload_json
    ) VALUES (
      ${input.runId}, ${`thread:${input.runId}`}, 1, 'opencode', ${input.instanceId ?? opencodeId}, ${input.status},
      '2026-12-24T22:00:00.000Z', NULL, ${JSON.stringify({ modelSelection: { model: input.model } })}
    )`;
  });

describe("LocalCapacity", () => {
  it("extracts OpenCode upstream prefixes only for opencode driver", () => {
    assert.strictEqual(openCodeUpstreamPrefix("opencode", "omlx/qwen4"), "omlx");
    assert.strictEqual(openCodeUpstreamPrefix("opencode", "bestia-vllm/muse/1.5"), "bestia-vllm");
    assert.strictEqual(openCodeUpstreamPrefix("opencode", "qwen4"), undefined);
    assert.strictEqual(openCodeUpstreamPrefix("opencode", "/leading"), undefined);
    assert.strictEqual(openCodeUpstreamPrefix("codex", "omlx/qwen4"), undefined);
  });

  it("parses oMLX status bodies strictly", () => {
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 0 }), {
      kind: "ok",
      activeRequests: 0,
    });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 3, extra: true }), {
      kind: "ok",
      activeRequests: 3,
    });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: -1 }), { kind: "unreachable" });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 1.5 }), { kind: "unreachable" });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: "1" }), { kind: "unreachable" });
    assert.deepStrictEqual(parseOmlxStatusBody({}), { kind: "unreachable" });
    assert.deepStrictEqual(parseOmlxStatusBody(null), { kind: "unreachable" });
  });

  it.effect(
    "counts only preparing/starting/running rows for exact prefix without SQL LIKE wildcards",
    () =>
      Effect.gen(function* () {
        yield* insertRun({ runId: "r1", status: "preparing", model: "om_x/qwen4" });
        yield* insertRun({ runId: "r2", status: "starting", model: "om_x/qwen4" });
        yield* insertRun({ runId: "r3", status: "running", model: "om_x/qwen4" });
        // Excluded statuses
        yield* insertRun({ runId: "r4", status: "waiting", model: "om_x/qwen4" });
        yield* insertRun({ runId: "r5", status: "queued", model: "om_x/qwen4" });
        yield* insertRun({ runId: "r6", status: "completed", model: "om_x/qwen4" });
        yield* insertRun({ runId: "r7", status: "failed", model: "om_x/qwen4" });
        // Must NOT match underscore as wildcard or another prefix/instance
        yield* insertRun({ runId: "r8", status: "running", model: "omAx/qwen4" });
        yield* insertRun({ runId: "r9", status: "running", model: "om_x2/qwen4" });
        yield* insertRun({
          runId: "r10",
          instanceId: ProviderInstanceId.make("opencode-2"),
          status: "running",
          model: "om_x/qwen4",
        });

        assert.strictEqual(yield* countLiveLocalRuns(opencodeId, "om_x"), 3);
      }).pipe(Effect.provide(Database.layerMemory)),
  );

  it.effect(
    "enforces atomic leases, idempotent release, TTL expiry, reserve:false, and single probe per cache",
    () =>
      Effect.gen(function* () {
        const state = makeLocalCapacityState();
        let probeCalls = 0;
        const probe = () =>
          Effect.sync((): LocalCapacityProbeResult => {
            probeCalls += 1;
            return { kind: "ok", activeRequests: 0 };
          });
        const config = { statusUrl, slots: 2 };

        const runCheck = (
          pass: "onPace" | "localBusy",
          reserve: boolean,
          probeCache = new Map<string, LocalCapacityProbeResult>(),
        ) =>
          checkLocalCapacity({
            instanceId: opencodeId,
            prefix: "omlx",
            config,
            pass,
            reserve,
            probeCache,
          }).pipe(
            Effect.provideService(LocalCapacityRegistry, state),
            Effect.provideService(LocalCapacityProbe, probe),
          );

        // Read-only check leaves zero leases.
        const preview = yield* runCheck("onPace", false);
        assert.strictEqual(preview.kind, "admitted");
        assert.strictEqual(state.leases.size, 0);

        // Two parallel reservations succeed; third sees busy.
        const [first, second] = yield* Effect.all(
          [runCheck("onPace", true), runCheck("onPace", true)],
          { concurrency: "unbounded" },
        );
        assert.strictEqual(first.kind, "admitted");
        assert.strictEqual(second.kind, "admitted");
        const third = yield* runCheck("onPace", true);
        assert.strictEqual(third.kind, "busy");

        // Reusing probeCache across passes only probes once.
        const sharedCache = new Map<string, LocalCapacityProbeResult>();
        const beforeCalls = probeCalls;
        const busyInPass1 = yield* runCheck("onPace", true, sharedCache);
        assert.strictEqual(busyInPass1.kind, "busy");
        const admittedInLocalBusy = yield* runCheck("localBusy", true, sharedCache);
        assert.strictEqual(admittedInLocalBusy.kind, "admitted");
        assert.strictEqual(probeCalls - beforeCalls, 1);

        // Release is idempotent and frees seats.
        if (first.kind === "admitted") {
          yield* first.release;
          yield* first.release;
        }
        if (second.kind === "admitted") yield* second.release;
        if (admittedInLocalBusy.kind === "admitted") yield* admittedInLocalBusy.release;
        assert.strictEqual(state.leases.size, 0);

        // Safety-net TTL expires leaked leases under TestClock.
        const leaked1 = yield* runCheck("onPace", true);
        const leaked2 = yield* runCheck("onPace", true);
        assert.strictEqual(leaked1.kind, "admitted");
        assert.strictEqual(leaked2.kind, "admitted");
        assert.strictEqual((yield* runCheck("onPace", false)).kind, "busy");
        yield* TestClock.adjust(LOCAL_CAPACITY_LEASE_TTL_MS);
        assert.strictEqual((yield* runCheck("onPace", false)).kind, "admitted");
        assert.strictEqual(state.leases.size, 0);
      }).pipe(Effect.provide(Database.layerMemory)),
  );

  it.effect("defaultProbeLocalCapacity maps 200, non-200, network error, and timeout", () =>
    Effect.gen(function* () {
      const fetchSpy = vi.spyOn(globalThis, "fetch");
      try {
        fetchSpy.mockResolvedValueOnce(
          new Response(JSON.stringify({ active_requests: 2 }), { status: 200 }),
        );
        assert.deepStrictEqual(yield* defaultProbeLocalCapacity(statusUrl), {
          kind: "ok",
          activeRequests: 2,
        });

        fetchSpy.mockResolvedValueOnce(new Response("error", { status: 503 }));
        assert.deepStrictEqual(yield* defaultProbeLocalCapacity(statusUrl), {
          kind: "unreachable",
        });

        fetchSpy.mockRejectedValueOnce(new TypeError("ECONNREFUSED"));
        assert.deepStrictEqual(yield* defaultProbeLocalCapacity(statusUrl), {
          kind: "unreachable",
        });

        fetchSpy.mockImplementationOnce(
          (_url, init) =>
            new Promise((_resolve, reject) => {
              init?.signal?.addEventListener("abort", () => {
                const err = new Error("Aborted");
                err.name = "AbortError";
                reject(err);
              });
            }),
        );
        const fiber = yield* Effect.forkChild(defaultProbeLocalCapacity(statusUrl));
        yield* TestClock.adjust(LOCAL_CAPACITY_PROBE_TIMEOUT);
        assert.deepStrictEqual(yield* Fiber.join(fiber), { kind: "timeout" });
      } finally {
        fetchSpy.mockRestore();
      }
    }),
  );
});
