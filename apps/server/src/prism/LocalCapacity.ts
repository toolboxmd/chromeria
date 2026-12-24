import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { PrismLocalCapacityEntry } from "@t3tools/contracts/settings";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";

export const LOCAL_CAPACITY_PROBE_TIMEOUT = Duration.millis(400);
export const LOCAL_CAPACITY_LEASE_TTL_MS = 60_000;

export type LocalCapacityProbeResult =
  | { readonly kind: "ok"; readonly activeRequests: number }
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

/** Shared per-prefix admission locks and in-flight launch leases across Prism callers. */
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

/** Isolated parser for oMLX `/api/status` JSON so future backends (e.g. vLLM) can plug in here. */
export function parseOmlxStatusBody(raw: unknown): LocalCapacityProbeResult {
  if (typeof raw !== "object" || raw === null || !("active_requests" in raw)) {
    return { kind: "unreachable" };
  }
  const active = (raw as { readonly active_requests: unknown }).active_requests;
  if (typeof active !== "number" || !Number.isInteger(active) || active < 0) {
    return { kind: "unreachable" };
  }
  return { kind: "ok", activeRequests: active };
}

async function fetchLocalStatus(
  statusUrl: string,
  signal: AbortSignal,
): Promise<LocalCapacityProbeResult> {
  try {
    // oxlint-disable-next-line effecttsgo/global-fetch -- Bounded local status probe isolated behind LocalCapacityProbe so PrismService.layer needs no HttpClient dependency.
    const response = await fetch(statusUrl, {
      method: "GET",
      headers: { accept: "application/json" },
      signal,
    });
    if (response.status !== 200) {
      return { kind: "unreachable" };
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
  return Option.getOrElse(result, (): LocalCapacityProbeResult => ({ kind: "timeout" }));
});

export class LocalCapacityProbe extends Context.Reference<LocalCapacityProbeFn>(
  "t3/prism/LocalCapacityProbe",
  { defaultValue: () => defaultProbeLocalCapacity },
) {}

/** Count active local runs in SQLite, excluding `waiting` and `queued` rows. */
export const countLiveLocalRuns = Effect.fn("LocalCapacity.countLiveLocalRuns")(function* (
  instanceId: ProviderInstanceId,
  prefix: string,
) {
  const sql = yield* SqlClient.SqlClient;
  const modelPrefix = `${prefix}/`;
  const rows = yield* sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count
    FROM orchestration_v2_projection_runs
    WHERE provider_instance_id = ${instanceId}
      AND status IN ('preparing', 'starting', 'running')
      AND json_valid(payload_json)
      AND substr(json_extract(payload_json, '$.modelSelection.model'), 1, ${modelPrefix.length}) = ${modelPrefix}
  `;
  return Number(rows[0]?.count ?? 0);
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
  const probeKey = `${input.prefix}\0${input.config.statusUrl}`;
  let probe = input.probeCache.get(probeKey);
  if (probe === undefined) {
    const probeFn = yield* LocalCapacityProbe;
    probe = yield* probeFn(input.config.statusUrl);
    input.probeCache.set(probeKey, probe);
  }
  if (probe.kind === "unreachable") {
    return { kind: "unreachable" } satisfies LocalCapacityDecision;
  }

  const state = yield* LocalCapacityRegistry;
  let semaphore = state.semaphores.get(input.prefix);
  if (semaphore === undefined) {
    semaphore = Semaphore.makeUnsafe(1);
    state.semaphores.set(input.prefix, semaphore);
  }
  const leaseKey = `${input.instanceId}\0${input.prefix}`;
  const resolvedProbe = probe;

  return yield* semaphore.withPermits(1)(
    Effect.gen(function* () {
      // Strict order: read in-memory leases before querying SQLite so a concurrent release + commit
      // cannot slip past both counts.
      const nowMs = yield* Clock.currentTimeMillis;
      const leaseCount = pruneAndCountLeases(state, leaseKey, nowMs);
      const sqlCount = yield* countLiveLocalRuns(input.instanceId, input.prefix);
      const occupied =
        resolvedProbe.kind === "ok"
          ? Math.max(sqlCount + leaseCount, resolvedProbe.activeRequests)
          : Number.POSITIVE_INFINITY;
      const busy = resolvedProbe.kind === "timeout" || occupied >= input.config.slots;
      if (input.pass !== "localBusy" && busy) {
        return { kind: "busy" } satisfies LocalCapacityDecision;
      }
      if (!input.reserve) {
        return { kind: "admitted", release: Effect.void } satisfies LocalCapacityDecision;
      }
      const token = Symbol("local-capacity-lease");
      let bucket = state.leases.get(leaseKey);
      if (bucket === undefined) {
        bucket = new Map();
        state.leases.set(leaseKey, bucket);
      }
      bucket.set(token, nowMs + LOCAL_CAPACITY_LEASE_TTL_MS);
      const release = Effect.sync(() => {
        const current = state.leases.get(leaseKey);
        if (current === undefined) return;
        current.delete(token);
        if (current.size === 0) {
          state.leases.delete(leaseKey);
        }
      });
      return { kind: "admitted", release } satisfies LocalCapacityDecision;
    }),
  );
});
