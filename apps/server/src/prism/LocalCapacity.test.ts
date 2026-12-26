import { assert, describe, it, vi } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Logger from "effect/Logger";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as Database from "../persistence/Sqlite.ts";
import {
  checkLocalCapacity,
  countLocalRunActivity,
  DEFAULT_LOCAL_CAPACITY_MAX_RUNS,
  defaultProbeLocalCapacity,
  LOCAL_CAPACITY_LEASE_TTL_MS,
  LOCAL_CAPACITY_PREPARING_MAX_AGE_MS,
  LOCAL_CAPACITY_PROBE_TIMEOUT,
  LOCAL_CAPACITY_STARTING_WINDOW_MS,
  LocalCapacityProbe,
  LocalCapacityRegistry,
  makeLocalCapacityState,
  openCodeUpstreamPrefix,
  parseOmlxStatusBody,
  type LocalCapacityProbeResult,
} from "./LocalCapacity.ts";

const opencodeId = ProviderInstanceId.make("opencode");
const statusUrl = "http://127.0.0.1:8000/api/status";
const baseNowMs = Date.parse("2026-12-24T22:00:00.000Z");
const isoAt = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

const insertRun = (input: {
  readonly runId: string;
  readonly instanceId?: ProviderInstanceId;
  readonly status: string;
  readonly model: string;
  readonly requestedAt?: string;
  readonly startedAt?: string;
}) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const payload = {
      modelSelection: { model: input.model },
      ...(input.startedAt !== undefined ? { startedAt: input.startedAt } : {}),
    };
    yield* sql`INSERT INTO orchestration_v2_projection_runs (
      run_id, thread_id, ordinal, provider, provider_instance_id, status, requested_at, completed_at, payload_json
    ) VALUES (
      ${input.runId}, ${`thread:${input.runId}`}, 1, 'opencode', ${input.instanceId ?? opencodeId}, ${input.status},
      ${input.requestedAt ?? isoAt(baseNowMs)}, NULL, ${JSON.stringify(payload)}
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

  it("parses oMLX status bodies strictly using active_requests and models_loading", () => {
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 0, models_loading: 0 }), {
      kind: "free",
    });
    assert.deepStrictEqual(
      parseOmlxStatusBody({ active_requests: 0, models_loading: 0, extra: true }),
      { kind: "free" },
    );
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 2, models_loading: 0 }), {
      kind: "busy",
    });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 0, models_loading: 1 }), {
      kind: "busy",
    });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 1, models_loading: 1 }), {
      kind: "busy",
    });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 0 }), { kind: "unreachable" });
    assert.deepStrictEqual(parseOmlxStatusBody({ models_loading: 0 }), { kind: "unreachable" });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: -1, models_loading: 0 }), {
      kind: "unreachable",
    });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 0, models_loading: -1 }), {
      kind: "unreachable",
    });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 1.5, models_loading: 0 }), {
      kind: "unreachable",
    });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: 0, models_loading: 0.5 }), {
      kind: "unreachable",
    });
    assert.deepStrictEqual(parseOmlxStatusBody({ active_requests: "0", models_loading: 0 }), {
      kind: "unreachable",
    });
    assert.deepStrictEqual(parseOmlxStatusBody({}), { kind: "unreachable" });
    assert.deepStrictEqual(parseOmlxStatusBody(null), { kind: "unreachable" });
  });

  it.effect(
    "counts startingRuns and totalRunning by exact prefix and time cutoffs without SQL LIKE wildcards",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(baseNowMs);
        const withinStarting = isoAt(baseNowMs - LOCAL_CAPACITY_STARTING_WINDOW_MS + 1_000);
        const olderThanStarting = isoAt(baseNowMs - LOCAL_CAPACITY_STARTING_WINDOW_MS - 1_000);
        const withinPreparing = isoAt(baseNowMs - LOCAL_CAPACITY_PREPARING_MAX_AGE_MS + 1_000);
        const stalePreparing = isoAt(baseNowMs - LOCAL_CAPACITY_PREPARING_MAX_AGE_MS - 1_000);

        // Fresh preparing & starting -> counted in both startingRuns and totalRunning
        yield* insertRun({
          runId: "r1",
          status: "preparing",
          model: "om_x/qwen4",
          requestedAt: withinPreparing,
        });
        yield* insertRun({
          runId: "r2",
          status: "starting",
          model: "om_x/qwen4",
          requestedAt: withinPreparing,
        });
        // Stale preparing & starting (> 120s) -> ignored in both
        yield* insertRun({
          runId: "r3",
          status: "preparing",
          model: "om_x/qwen4",
          requestedAt: stalePreparing,
        });
        yield* insertRun({
          runId: "r4",
          status: "starting",
          model: "om_x/qwen4",
          requestedAt: stalePreparing,
        });
        // Recent running (startedAt within 15s) -> counted in both
        yield* insertRun({
          runId: "r5",
          status: "running",
          model: "om_x/qwen4",
          requestedAt: stalePreparing,
          startedAt: withinStarting,
        });
        // Long-running running (startedAt older than 15s) -> totalRunning only
        yield* insertRun({
          runId: "r6",
          status: "running",
          model: "om_x/qwen4",
          requestedAt: olderThanStarting,
          startedAt: olderThanStarting,
        });
        // Running without startedAt falls back to requested_at (older than 15s -> totalRunning only)
        yield* insertRun({
          runId: "r7",
          status: "running",
          model: "om_x/qwen4",
          requestedAt: olderThanStarting,
        });
        // Excluded statuses
        yield* insertRun({
          runId: "r8",
          status: "waiting",
          model: "om_x/qwen4",
          requestedAt: withinStarting,
        });
        yield* insertRun({
          runId: "r9",
          status: "queued",
          model: "om_x/qwen4",
          requestedAt: withinStarting,
        });
        yield* insertRun({
          runId: "r10",
          status: "completed",
          model: "om_x/qwen4",
          requestedAt: withinStarting,
        });
        yield* insertRun({
          runId: "r11",
          status: "failed",
          model: "om_x/qwen4",
          requestedAt: withinStarting,
        });
        // Must NOT match underscore as wildcard or another prefix/instance
        yield* insertRun({
          runId: "r12",
          status: "running",
          model: "omAx/qwen4",
          requestedAt: withinStarting,
        });
        yield* insertRun({
          runId: "r13",
          status: "running",
          model: "om_x2/qwen4",
          requestedAt: withinStarting,
        });
        yield* insertRun({
          runId: "r14",
          instanceId: ProviderInstanceId.make("opencode-2"),
          status: "running",
          model: "om_x/qwen4",
          requestedAt: withinStarting,
        });

        assert.deepStrictEqual(yield* countLocalRunActivity(opencodeId, "om_x", baseNowMs), {
          startingRuns: 3,
          totalRunning: 5,
        });
      }).pipe(Effect.provide(Database.layerMemory)),
  );

  it.effect(
    "admits extra agents when existing running agents are older than 15s, blocks recent/preparing runs, enforces maxRuns and cross-prefix statusUrl leases",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(baseNowMs);
        const state = makeLocalCapacityState();
        let probeCalls = 0;
        const probe = () =>
          Effect.sync((): LocalCapacityProbeResult => {
            probeCalls += 1;
            return { kind: "free" };
          });

        const runCheck = (options: {
          readonly prefix?: string;
          readonly config?: { readonly statusUrl: string; readonly maxRuns?: number };
          readonly pass?: "onPace" | "aheadOfPace" | "localBusy";
          readonly reserve?: boolean;
          readonly probeCache?: Map<string, LocalCapacityProbeResult>;
        }) =>
          checkLocalCapacity({
            instanceId: opencodeId,
            prefix: options.prefix ?? "omlx",
            config: options.config ?? { statusUrl },
            pass: options.pass ?? "onPace",
            reserve: options.reserve ?? false,
            probeCache: options.probeCache ?? new Map<string, LocalCapacityProbeResult>(),
          }).pipe(
            Effect.provideService(LocalCapacityRegistry, state),
            Effect.provideService(LocalCapacityProbe, probe),
          );

        const olderThanStarting = isoAt(baseNowMs - LOCAL_CAPACITY_STARTING_WINDOW_MS - 5_000);
        const stalePreparing = isoAt(baseNowMs - LOCAL_CAPACITY_PREPARING_MAX_AGE_MS - 5_000);

        // 2 long-running agents (>15s) + stale preparing (>120s) still admit a 3rd when GPU is free.
        yield* insertRun({
          runId: "long-1",
          status: "running",
          model: "omlx/qwen4",
          requestedAt: olderThanStarting,
          startedAt: olderThanStarting,
        });
        yield* insertRun({
          runId: "long-2",
          status: "running",
          model: "omlx/qwen4",
          requestedAt: olderThanStarting,
          startedAt: olderThanStarting,
        });
        yield* insertRun({
          runId: "stale-prep",
          status: "preparing",
          model: "omlx/qwen4",
          requestedAt: stalePreparing,
        });

        // Read-only preview leaves zero leases and admits.
        const preview = yield* runCheck({ reserve: false });
        assert.strictEqual(preview.kind, "admitted");
        assert.strictEqual(state.leases.size, 0);

        // Two parallel reservations on the same statusUrl: first admits, second sees busy (leaseCount > 0).
        const [first, second] = yield* Effect.all(
          [runCheck({ reserve: true }), runCheck({ reserve: true })],
          { concurrency: "unbounded" },
        );
        const kinds = [first.kind, second.kind].toSorted();
        assert.deepStrictEqual(kinds, ["admitted", "busy"]);
        const admittedLease = first.kind === "admitted" ? first : second;

        // Cross-prefix coordination on the same statusUrl: a different prefix sharing statusUrl sees busy.
        const otherPrefix = yield* runCheck({ prefix: "omlx-fast", reserve: false });
        assert.strictEqual(otherPrefix.kind, "busy");

        // Reusing probeCache across passes only probes once, and localBusy still admits.
        const sharedCache = new Map<string, LocalCapacityProbeResult>();
        const beforeCalls = probeCalls;
        assert.strictEqual(
          (yield* runCheck({ pass: "aheadOfPace", reserve: false, probeCache: sharedCache })).kind,
          "busy",
        );
        assert.strictEqual(
          (yield* runCheck({ pass: "localBusy", reserve: false, probeCache: sharedCache })).kind,
          "admitted",
        );
        assert.strictEqual(probeCalls - beforeCalls, 1);

        // Release is idempotent and frees admission.
        if (admittedLease.kind === "admitted") {
          yield* admittedLease.release;
          yield* admittedLease.release;
        }
        assert.strictEqual(state.leases.size, 0);
        assert.strictEqual((yield* runCheck({ reserve: false })).kind, "admitted");

        // Configured maxRuns ceiling (2 long-running runs == maxRuns: 2) blocks even when GPU is free.
        assert.strictEqual(
          (yield* runCheck({ config: { statusUrl, maxRuns: 2 }, reserve: false })).kind,
          "busy",
        );
        assert.strictEqual(
          (yield* runCheck({
            config: { statusUrl, maxRuns: 2 },
            pass: "localBusy",
            reserve: false,
          })).kind,
          "admitted",
        );

        // Default maxRuns ceiling (4): adding 2 more long-running runs hits default maxRuns=4.
        assert.strictEqual(DEFAULT_LOCAL_CAPACITY_MAX_RUNS, 4);
        yield* insertRun({
          runId: "long-3",
          status: "running",
          model: "omlx/qwen4",
          requestedAt: olderThanStarting,
          startedAt: olderThanStarting,
        });
        yield* insertRun({
          runId: "long-4",
          status: "running",
          model: "omlx/qwen4",
          requestedAt: olderThanStarting,
          startedAt: olderThanStarting,
        });
        assert.strictEqual((yield* runCheck({ reserve: false })).kind, "busy");

        // Safety-net TTL expires leaked leases under TestClock.
        const leaked = yield* runCheck({
          config: { statusUrl, maxRuns: 10 },
          reserve: true,
        });
        assert.strictEqual(leaked.kind, "admitted");
        assert.strictEqual(
          (yield* runCheck({ config: { statusUrl, maxRuns: 10 }, reserve: false })).kind,
          "busy",
        );
        yield* TestClock.adjust(LOCAL_CAPACITY_LEASE_TTL_MS);
        assert.strictEqual(
          (yield* runCheck({ config: { statusUrl, maxRuns: 10 }, reserve: false })).kind,
          "admitted",
        );
        assert.strictEqual(state.leases.size, 0);
      }).pipe(Effect.provide(Database.layerMemory)),
  );

  it.effect(
    "defaultProbeLocalCapacity maps free/busy, cancels non-200 bodies, warns on 401/403, and maps errors/timeout",
    () =>
      Effect.gen(function* () {
        const fetchSpy = vi.spyOn(globalThis, "fetch");
        const warnings: Array<unknown> = [];
        const captureLogger = Logger.make(({ logLevel, message }) => {
          if (logLevel === "Warn") {
            warnings.push(message);
          }
        });

        try {
          fetchSpy.mockResolvedValueOnce(
            new Response(JSON.stringify({ active_requests: 0, models_loading: 0 }), {
              status: 200,
            }),
          );
          assert.deepStrictEqual(
            yield* defaultProbeLocalCapacity(statusUrl).pipe(
              Effect.provide(Logger.layer([captureLogger], { mergeWithExisting: false })),
            ),
            { kind: "free" },
          );

          fetchSpy.mockResolvedValueOnce(
            new Response(JSON.stringify({ active_requests: 0, models_loading: 1 }), {
              status: 200,
            }),
          );
          assert.deepStrictEqual(
            yield* defaultProbeLocalCapacity(statusUrl).pipe(
              Effect.provide(Logger.layer([captureLogger], { mergeWithExisting: false })),
            ),
            { kind: "busy" },
          );

          const cancelledStatuses: Array<number> = [];
          const mockNon200 = (status: number) => {
            const response = new Response("error", { status });
            const cancelSpy = vi.spyOn(response.body!, "cancel").mockImplementation(async () => {
              cancelledStatuses.push(status);
            });
            fetchSpy.mockResolvedValueOnce(response);
            return cancelSpy;
          };

          mockNon200(503);
          assert.deepStrictEqual(
            yield* defaultProbeLocalCapacity(statusUrl).pipe(
              Effect.provide(Logger.layer([captureLogger], { mergeWithExisting: false })),
            ),
            { kind: "unreachable" },
          );
          assert.strictEqual(warnings.length, 0);

          mockNon200(401);
          assert.deepStrictEqual(
            yield* defaultProbeLocalCapacity(statusUrl).pipe(
              Effect.provide(Logger.layer([captureLogger], { mergeWithExisting: false })),
            ),
            { kind: "unreachable" },
          );
          assert.strictEqual(warnings.length, 1);

          mockNon200(403);
          assert.deepStrictEqual(
            yield* defaultProbeLocalCapacity(statusUrl).pipe(
              Effect.provide(Logger.layer([captureLogger], { mergeWithExisting: false })),
            ),
            { kind: "unreachable" },
          );
          assert.strictEqual(warnings.length, 2);
          assert.deepStrictEqual(cancelledStatuses, [503, 401, 403]);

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
