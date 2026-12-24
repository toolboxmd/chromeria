import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
import type { ProviderClearRedeemedResetResult } from "@t3tools/contracts/prism";
import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderConsumeResetCreditOutcome } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { ServerSettingsError } from "@t3tools/contracts/settings";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

/** Prism's capacity query reads this table and index, so its layer creates them too. */
export const initializeResetRedemptions = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE IF NOT EXISTS fork_prism_reset_voided_failures (
    turn_item_id TEXT NOT NULL, provider_instance_id TEXT NOT NULL, driver TEXT NOT NULL,
    redeemed_at TEXT NOT NULL, PRIMARY KEY (turn_item_id, provider_instance_id, driver)
  )`;
  const runsTable = yield* sql<{ readonly name: string }>`
    SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'orchestration_v2_projection_runs'
  `;
  if (runsTable.length > 0) {
    yield* sql`CREATE INDEX IF NOT EXISTS fork_prism_completed_runs_instance_started_idx
      ON orchestration_v2_projection_runs(
        provider_instance_id,
        julianday(COALESCE(json_extract(payload_json, '$.startedAt'), requested_at))
      )
      WHERE status = 'completed' AND provider_instance_id IS NOT NULL AND json_valid(payload_json)`;
  }
});

export interface UsageLimitFailure {
  readonly turn_item_id: string;
  readonly provider_instance_id: string;
  readonly driver: string | null;
  /** The failed run's selected model. */
  readonly model: string | null;
  readonly run_id: string;
  readonly failed_at: string;
  /** Grok reports exhausted balance without a reset time. */
  readonly reset_at: string | null;
}

/**
 * Whether every usage window that could have set the failure's reset time restarted after the
 * failure: the limit was reset early, in Chromeria or anywhere else. A window's own times prove
 * it; `checkedAt` does not, as an update to one window renews it for all of them.
 */
export function limitRestarted(
  provider: Pick<ServerProvider, "usageLimits"> | undefined,
  failure: Pick<UsageLimitFailure, "failed_at" | "reset_at">,
) {
  const resetAt = failure.reset_at;
  if (resetAt === null) return false;
  const failedAt = Date.parse(failure.failed_at);
  const started = (resetsAt: string | undefined, minutes: number | undefined) =>
    Date.parse(resetsAt ?? "") - (minutes ?? Number.NaN) * 60_000;
  const suspects = (provider?.usageLimits?.windows ?? []).filter(
    (window) =>
      // A bucket the provider explicitly reported as unstarted cannot hold a prior limit.
      !(window.unstarted === true && window.resetsAt === undefined && window.usedPercent === 0) &&
      !(started(resetAt, window.windowDurationMins) > failedAt),
  );
  return (
    suspects.length > 0 &&
    suspects.every((window) => started(window.resetsAt, window.windowDurationMins) > failedAt)
  );
}

/**
 * Whether a recorded failure limits `model`. OpenCode routes each `provider/model` prefix to its
 * own upstream credentials, as `launchKey` in DelegateLaunches does. Other drivers, and failures
 * recorded without a prefix, limit the whole instance.
 */
export function failureCoversModel(
  driver: string,
  failure: Pick<UsageLimitFailure, "model">,
  model: string,
) {
  const slash = failure.model?.indexOf("/") ?? -1;
  return driver !== "opencode" || slash < 0 || model.startsWith(failure.model!.slice(0, slash + 1));
}

/**
 * Unexpired usage-limit failures that still block their instance: each failed run's latest root
 * error, by the executing run's instance, minus those voided by a confirmed reset or a later
 * completed run on that instance (on OpenCode, one under the same model prefix).
 */
export const blockingUsageLimitFailures = Effect.fn("ResetRedemptions.blockingFailures")(function* (
  now: DateTime.DateTime,
) {
  const sql = yield* SqlClient.SqlClient;
  return yield* sql<UsageLimitFailure>`
      SELECT item.turn_item_id, r.provider_instance_id, thread.driver, r.run_id,
        json_extract(r.payload_json, '$.modelSelection.model') AS model,
        item.updated_at AS failed_at,
        CASE WHEN json_extract(item.payload_json, '$.failure.class') = 'usage_limit'
          THEN json_extract(item.payload_json, '$.failure.resetAt') END AS reset_at
      FROM orchestration_v2_projection_turn_items item
      INNER JOIN orchestration_v2_projection_runs r ON r.run_id = item.run_id
      LEFT JOIN orchestration_v2_projection_provider_threads thread
        ON thread.provider_thread_id = r.provider_thread_id
      WHERE r.status = 'failed' AND r.provider_instance_id IS NOT NULL
        AND item.type = 'error' AND item.status = 'failed'
        AND item.turn_item_id = (
          SELECT error.turn_item_id FROM orchestration_v2_projection_turn_items error
          WHERE error.thread_id = r.thread_id AND error.run_id = r.run_id
            AND error.type = 'error' AND error.status = 'failed'
            AND error.node_id IS json_extract(r.payload_json, '$.rootNodeId')
          ORDER BY error.updated_at DESC, error.ordinal DESC, error.turn_item_id DESC
          LIMIT 1
        )
        AND (
          (json_extract(item.payload_json, '$.failure.class') = 'usage_limit'
            AND julianday(json_extract(item.payload_json, '$.failure.resetAt')) > julianday(${DateTime.formatIso(now)}))
          OR (thread.driver = 'grok'
            AND json_extract(item.payload_json, '$.failure.class') = 'provider_error'
            AND json_extract(item.payload_json, '$.failure.message') LIKE '%status 402 Payment Required%usage balance exhausted%')
        )
        AND NOT EXISTS (
          SELECT 1 FROM fork_prism_reset_voided_failures voided
          WHERE voided.turn_item_id = item.turn_item_id
            AND voided.provider_instance_id = r.provider_instance_id
            AND voided.driver IS thread.driver
        )
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs later
          LEFT JOIN orchestration_v2_projection_provider_threads later_thread
            ON later_thread.provider_thread_id = later.provider_thread_id
          WHERE later.status = 'completed'
            AND later.provider_instance_id = r.provider_instance_id
            AND json_valid(later.payload_json)
            AND (thread.driver IS NULL OR later_thread.driver IS NULL OR later_thread.driver = thread.driver)
            -- The SQL form of failureCoversModel: the prefix is everything through the first slash.
            AND (COALESCE(thread.driver, later_thread.driver) IS NOT 'opencode'
              OR COALESCE(instr(json_extract(r.payload_json, '$.modelSelection.model'), '/'), 0) = 0
              OR substr(json_extract(later.payload_json, '$.modelSelection.model'), 1,
                  instr(json_extract(r.payload_json, '$.modelSelection.model'), '/'))
                = substr(json_extract(r.payload_json, '$.modelSelection.model'), 1,
                  instr(json_extract(r.payload_json, '$.modelSelection.model'), '/')))
            AND julianday(COALESCE(json_extract(later.payload_json, '$.startedAt'), later.requested_at)) > julianday(item.updated_at)
            AND julianday(COALESCE(later.completed_at, later.requested_at)) > julianday(item.updated_at)
        )
    `;
});

const voidFailures = Effect.fnUntraced(function* (
  failures: ReadonlyArray<UsageLimitFailure>,
  redeemedAt: DateTime.DateTime,
) {
  const sql = yield* SqlClient.SqlClient;
  yield* Effect.forEach(
    failures,
    (failure) =>
      sql`INSERT OR IGNORE INTO fork_prism_reset_voided_failures
        (turn_item_id, provider_instance_id, driver, redeemed_at)
        VALUES (${failure.turn_item_id}, ${failure.provider_instance_id}, ${failure.driver},
          ${DateTime.formatIso(redeemedAt)})`,
    { discard: true },
  );
});

/** Claude's CLI answers a usage read from a stored copy up to this old, as if it were new. */
const OLDEST_READING_MS = 60 * 60_000;

/**
 * Whether a usage reading taken at `readAt` would be newer than the failure, and the window that
 * set the failure's reset time shows room.
 */
export function limitShowsRoom(
  provider: Pick<ServerProvider, "usageLimits"> | undefined,
  failure: Pick<UsageLimitFailure, "failed_at" | "reset_at">,
  readAt: number,
) {
  const resetAt = failure.reset_at;
  if (resetAt === null) {
    const limits = provider?.usageLimits;
    return (
      limits !== undefined &&
      !limits.unavailable &&
      Date.parse(limits.checkedAt) > Date.parse(failure.failed_at) &&
      limits.windows.some((window) => window.id === "subscription" && window.usedPercent < 100)
    );
  }
  // Providers report one reset a few milliseconds to a minute apart.
  const limiting = (provider?.usageLimits?.windows ?? []).filter(
    (window) => Math.abs(Date.parse(window.resetsAt ?? "") - Date.parse(resetAt)) <= 60_000,
  );
  return (
    readAt - Date.parse(failure.failed_at) > OLDEST_READING_MS &&
    limiting.length > 0 &&
    limiting.every((window) => window.usedPercent < 100)
  );
}

/** Voids the failures whose window a new usage reading shows refilled, as Claude's resets do. */
export const clearRefilled = Effect.fn("ResetRedemptions.clearRefilled")(function* (
  failures: ReadonlyArray<UsageLimitFailure>,
  readUsage: Effect.Effect<ServerProvider | undefined>,
) {
  const started = yield* DateTime.now;
  const startedAt = DateTime.toEpochMillis(started);
  const provider = yield* readUsage;
  const limits = provider?.usageLimits;
  if (!limits || limits.unavailable || !(Date.parse(limits.checkedAt) >= startedAt)) return [];
  const refilled = failures.filter((failure) => limitShowsRoom(provider, failure, startedAt));
  yield* voidFailures(refilled, started);
  return refilled;
});

/**
 * A confirmed reset-credit redemption voids exactly the failures that blocked its instance when
 * it started, by identity, so clocks and later rewrites of those failures do not matter.
 */
export class ResetRedemptions extends Context.Service<
  ResetRedemptions,
  {
    readonly redeem: <E, R>(
      instance: { readonly instanceId: ProviderInstanceId; readonly driver: ProviderDriverKind },
      consume: Effect.Effect<ProviderConsumeResetCreditOutcome, E, R>,
    ) => Effect.Effect<ProviderConsumeResetCreditOutcome, E, R>;
    /**
     * A reset redeemed for this login elsewhere: refresh its usage, then void the failures that
     * block it now, so a stale window cannot admit it. Runs to its end once started: its bound is
     * the sum of the provider's checks (Claude about a minute, two behind a running check). A
     * server stop inside it waits for it; the desktop ends its backend after 5 s, clear undone.
     */
    readonly clearRedeemed: (
      instance: { readonly instanceId: ProviderInstanceId; readonly driver: ProviderDriverKind },
      usage: {
        readonly getSnapshot: Effect.Effect<ServerProvider>;
        readonly refreshUsage?:
          | ((options?: { readonly fresh?: boolean }) => Effect.Effect<void, ServerSettingsError>)
          | undefined;
      },
    ) => Effect.Effect<ProviderClearRedeemedResetResult>;
  }
>()("t3/prism/ResetRedemptions") {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* initializeResetRedemptions;
  // The reset happened either way; without the record the old block holds until it expires.
  const unrecorded = (instanceId: ProviderInstanceId) => (cause: unknown) =>
    Effect.logWarning("Unable to record a confirmed reset-credit redemption.", {
      instanceId,
      cause,
    });
  const blockingOn = (
    instance: { readonly instanceId: ProviderInstanceId; readonly driver: ProviderDriverKind },
    at: DateTime.DateTime,
  ) =>
    blockingUsageLimitFailures(at).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
      Effect.map((failures) =>
        failures.filter(
          (f) => f.provider_instance_id === instance.instanceId && f.driver === instance.driver,
        ),
      ),
    );
  const redeem = Effect.fn("ResetRedemptions.redeem")(function* <E, R>(
    instance: { readonly instanceId: ProviderInstanceId; readonly driver: ProviderDriverKind },
    consume: Effect.Effect<ProviderConsumeResetCreditOutcome, E, R>,
  ) {
    const started = yield* DateTime.now;
    // Read before the call: a failure recorded while the reset is confirmed is not in the set.
    const blocking: ReadonlyArray<UsageLimitFailure> = yield* blockingOn(instance, started).pipe(
      Effect.catchCause((cause) =>
        unrecorded(instance.instanceId)(cause).pipe(
          Effect.as<ReadonlyArray<UsageLimitFailure>>([]),
        ),
      ),
    );
    const outcome = yield* consume;
    if (outcome === "reset")
      yield* voidFailures(blocking, started).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.catchCause(unrecorded(instance.instanceId)),
      );
    return outcome;
  });
  const clearRedeemed = Effect.fn("ResetRedemptions.clearRedeemed")(function* (
    instance: { readonly instanceId: ProviderInstanceId; readonly driver: ProviderDriverKind },
    usage: {
      readonly getSnapshot: Effect.Effect<ServerProvider>;
      readonly refreshUsage?:
        | ((options?: { readonly fresh?: boolean }) => Effect.Effect<void, ServerSettingsError>)
        | undefined;
    },
  ) {
    const refreshed = yield* (usage.refreshUsage?.() ?? Effect.void).pipe(
      Effect.as(true),
      Effect.catchCause((cause) =>
        Effect.logWarning("Unable to refresh usage after a reset redeemed elsewhere.", {
          instanceId: instance.instanceId,
          cause,
        }).pipe(Effect.as(false)),
      ),
    );
    const now = yield* DateTime.now;
    const blocking = yield* blockingOn(instance, now).pipe(
      Effect.tap((failures) =>
        voidFailures(failures, now).pipe(Effect.provideService(SqlClient.SqlClient, sql)),
      ),
      Effect.catchCause((cause) =>
        unrecorded(instance.instanceId)(cause).pipe(
          Effect.as<ReadonlyArray<UsageLimitFailure>>([]),
        ),
      ),
    );
    const snapshot = yield* usage.getSnapshot;
    const readFailed = !refreshed || snapshot.usageLimits?.unavailable?.reason === "probeFailed";
    return {
      voided: blocking.length,
      usage: !exhaustedUsageWindow(snapshot, DateTime.toEpochMillis(now))
        ? "headroom"
        : readFailed
          ? "unread"
          : "exhausted",
    } satisfies ProviderClearRedeemedResetResult;
  }, Effect.uninterruptible);
  return ResetRedemptions.of({ redeem, clearRedeemed });
});

export const layer = Layer.effect(ResetRedemptions, make);
