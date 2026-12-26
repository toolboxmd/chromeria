import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { PrismLocalCapacityEntry } from "@t3tools/contracts/settings";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";

export const LOCAL_CAPACITY_PROBE_TIMEOUT = Duration.millis(800);
export const LOCAL_CAPACITY_LEASE_TTL_MS = 60_000;
export const DEFAULT_LOCAL_CAPACITY_MAX_RUNS = 4;
export const LOCAL_CAPACITY_STARTING_WINDOW_MS = 15_000;
export const LOCAL_CAPACITY_PREPARING_MAX_AGE_MS = 120_000;

export type LocalCapacityProbeResult =
  | { readonly kind: "free" }
  | { readonly kind: "busy" }
  | { readonly kind: "timeout" }
  | { readonly kind: "unreachable" };

export type LocalCapacityProbeFn = (statusUrl: string) => Effect.Effect<LocalCapacityProbeResult>;

export type LocalCapacityDecision =
  | { readonly kind: "admitted"; readonly release: Effect.Effect<void> }
  | { readonly kind: "busy" }
  | { readonly kind: "unreachable" };

export type LocalCapacityPass = "onPace" | "aheadOfPace" | "localBusy" | "credits";

export interface LocalCapacityState {
  readonly semaphores: Map<string, Semaphore.Semaphore>;
  readonly leases: Map<string, Map<symbol, number>>;
}

export function makeLocalCapacityState(): LocalCapacityState {
  return {
    semaphores: new Map(),
    leases: new Map(),
  };
}

/** Shared per-server admission locks and in-flight launch leases across Prism callers. */
export class LocalCapacityRegistry extends Context.Reference<LocalCapacityState>(
  "t3/prism/LocalCapacityRegistry",
  { defaultValue: () => makeLocalCapacityState() },
) {}

/** Extract the OpenCode upstream prefix (before the first `/`), or undefined for other drivers. */
export function openCodeUpstreamPrefix(driver: string, model: string): string | undefined {
  if (driver !== "opencode") return undefined;
  const slash = model.indexOf("/");
  if (slash <= 0) return undefined;
  return model.slice(0, slash);
}

function isNonNegativeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 0;
}

/** Isolated parser for oMLX `/api/status` JSON so future backends (e.g. vLLM) can plug in here. */
export function parseOmlxStatusBody(raw: unknown): LocalCapacityProbeResult {
  if (
    typeof raw !== "object" ||
    raw === null ||
    !("active_requests" in raw) ||
    !("models_loading" in raw)
  ) {
    return { kind: "unreachable" };
  }
  const active = (raw as { readonly active_requests: unknown }).active_requests;
  const loading = (raw as { readonly models_loading: unknown }).models_loading;
  if (!isNonNegativeInteger(active) || !isNonNegativeInteger(loading)) {
    return { kind: "unreachable" };
  }
  return active === 0 && loading === 0 ? { kind: "free" } : { kind: "busy" };
}

type FetchLocalStatusResult =
  | LocalCapacityProbeResult
  | { readonly kind: "http_error"; readonly status: number };

async function fetchLocalStatus(
  statusUrl: string,
  signal: AbortSignal,
): Promise<FetchLocalStatusResult> {
  try {
    // oxlint-disable-next-line effecttsgo/global-fetch -- Bounded local status probe isolated behind LocalCapacityProbe so PrismService.layer needs no HttpClient dependency.
    const response = await fetch(statusUrl, {
      method: "GET",
      headers: { accept: "application/json" },
      signal,
    });
    if (response.status !== 200) {
      void response.body?.cancel().catch(() => undefined);
      return { kind: "http_error", status: response.status };
    }
    const body: unknown = await response.json();
    return parseOmlxStatusBody(body);
  } catch (error) {
    const name =
      typeof error === "object" && error !== null && "name" in error
        ? String((error as { readonly name: unknown }).name)
        : "";
    if (name === "AbortError" || name === "TimeoutError") {
      return { kind: "timeout" };
    }
    return { kind: "unreachable" };
  }
}

export const defaultProbeLocalCapacity: LocalCapacityProbeFn = Effect.fn(
  "LocalCapacity.probeStatus",
)(function* (statusUrl: string) {
  const result = yield* Effect.promise((signal) => fetchLocalStatus(statusUrl, signal)).pipe(
    Effect.timeoutOption(LOCAL_CAPACITY_PROBE_TIMEOUT),
  );
  if (Option.isNone(result)) {
    return { kind: "timeout" } satisfies LocalCapacityProbeResult;
  }
  if (result.value.kind === "http_error") {
    if (result.value.status === 401 || result.value.status === 403) {
      yield* Effect.logWarning("Local capacity status probe rejected with authorization error.", {
        status: result.value.status,
      });
    }
    return { kind: "unreachable" } satisfies LocalCapacityProbeResult;
  }
  return result.value;
});

export class LocalCapacityProbe extends Context.Reference<LocalCapacityProbeFn>(
  "t3/prism/LocalCapacityProbe",
  { defaultValue: () => defaultProbeLocalCapacity },
) {}

/**
 * Count local runs in SQLite for an instance/prefix:
 * - `startingRuns`: fresh preparing/starting rows (< 120s) or recently started running rows (< 15s)
 * - `totalRunning`: all running rows plus fresh preparing/starting rows (< 120s)
 */
export const countLocalRunActivity = Effect.fn("LocalCapacity.countLocalRunActivity")(function* (
  instanceId: ProviderInstanceId,
  prefix: string,
  nowMs: number,
) {
  const sql = yield* SqlClient.SqlClient;
  const modelPrefix = `${prefix}/`;
  const startingCutoffIso = DateTime.formatIso(
    DateTime.makeUnsafe(nowMs - LOCAL_CAPACITY_STARTING_WINDOW_MS),
  );
  const preparingCutoffIso = DateTime.formatIso(
    DateTime.makeUnsafe(nowMs - LOCAL_CAPACITY_PREPARING_MAX_AGE_MS),
  );
  const rows = yield* sql<{ readonly startingRuns: number; readonly totalRunning: number }>`
    SELECT
      COALESCE(SUM(CASE
        WHEN (status IN ('preparing', 'starting') AND requested_at >= ${preparingCutoffIso})
          OR (status = 'running' AND COALESCE(json_extract(payload_json, '$.startedAt'), requested_at) >= ${startingCutoffIso})
        THEN 1 ELSE 0 END), 0) AS startingRuns,
      COALESCE(SUM(CASE
        WHEN status = 'running'
          OR (status IN ('preparing', 'starting') AND requested_at >= ${preparingCutoffIso})
        THEN 1 ELSE 0 END), 0) AS totalRunning
    FROM orchestration_v2_projection_runs
    WHERE provider_instance_id = ${instanceId}
      AND status IN ('preparing', 'starting', 'running')
      AND json_valid(payload_json)
      AND substr(json_extract(payload_json, '$.modelSelection.model'), 1, ${modelPrefix.length}) = ${modelPrefix}
  `;
  return {
    startingRuns: Number(rows[0]?.startingRuns ?? 0),
    totalRunning: Number(rows[0]?.totalRunning ?? 0),
  };
});

function pruneAndCountLeases(state: LocalCapacityState, leaseKey: string, nowMs: number): number {
  const bucket = state.leases.get(leaseKey);
  if (bucket === undefined) return 0;
  for (const [token, expiresAt] of bucket) {
    if (expiresAt <= nowMs) {
      bucket.delete(token);
    }
  }
  if (bucket.size === 0) {
    state.leases.delete(leaseKey);
    return 0;
  }
  return bucket.size;
}

/**
 * Evaluate local inference capacity for an OpenCode upstream prefix and, when admitted on a
 * launching call (`reserve: true`), acquire an idempotent lease released once dispatch commits.
 */
export const checkLocalCapacity = Effect.fn("LocalCapacity.check")(function* (input: {
  readonly instanceId: ProviderInstanceId;
  readonly prefix: string;
  readonly config: PrismLocalCapacityEntry;
  readonly pass: LocalCapacityPass;
  readonly reserve: boolean;
  readonly probeCache: Map<string, LocalCapacityProbeResult>;
}) {
  const serverKey = input.config.statusUrl;
  let probe = input.probeCache.get(serverKey);
  if (probe === undefined) {
    const probeFn = yield* LocalCapacityProbe;
    probe = yield* probeFn(input.config.statusUrl);
    input.probeCache.set(serverKey, probe);
  }
  if (probe.kind === "unreachable") {
    return { kind: "unreachable" } satisfies LocalCapacityDecision;
  }

  const state = yield* LocalCapacityRegistry;
  let semaphore = state.semaphores.get(serverKey);
  if (semaphore === undefined) {
    semaphore = Semaphore.makeUnsafe(1);
    state.semaphores.set(serverKey, semaphore);
  }
  const resolvedProbe = probe;

  return yield* semaphore.withPermits(1)(
    Effect.gen(function* () {
      // Strict order: read in-memory leases before querying SQLite so a concurrent release + commit
      // cannot slip past both counts.
      const nowMs = yield* Clock.currentTimeMillis;
      const leaseCount = pruneAndCountLeases(state, serverKey, nowMs);
      const { startingRuns, totalRunning } = yield* countLocalRunActivity(
        input.instanceId,
        input.prefix,
        nowMs,
      );
      const maxRuns = input.config.maxRuns ?? DEFAULT_LOCAL_CAPACITY_MAX_RUNS;
      const busy =
        resolvedProbe.kind === "timeout" ||
        resolvedProbe.kind === "busy" ||
        leaseCount > 0 ||
        startingRuns > 0 ||
        totalRunning + leaseCount >= maxRuns;
      if (input.pass !== "localBusy" && busy) {
        return { kind: "busy" } satisfies LocalCapacityDecision;
      }
      if (!input.reserve) {
        return { kind: "admitted", release: Effect.void } satisfies LocalCapacityDecision;
      }
      const token = Symbol("local-capacity-lease");
      let bucket = state.leases.get(serverKey);
      if (bucket === undefined) {
        bucket = new Map();
        state.leases.set(serverKey, bucket);
      }
      bucket.set(token, nowMs + LOCAL_CAPACITY_LEASE_TTL_MS);
      const release = Effect.sync(() => {
        const current = state.leases.get(serverKey);
        if (current === undefined) return;
        current.delete(token);
        if (current.size === 0) {
          state.leases.delete(serverKey);
        }
      });
      return { kind: "admitted", release } satisfies LocalCapacityDecision;
    }),
  );
});
