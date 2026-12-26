import { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { ServerSettings } from "@t3tools/contracts/settings";
import {
  awaitsLimitRecovery,
  isKeepWarmPingOf,
  keepWarmSchedule,
  supportsKeepWarm,
  type KeepWarmMode,
  type KeepWarmStopReason,
  type ThreadIdleMode,
} from "@t3tools/contracts/threadIdleMode";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import { wightIdle, type WightThread } from "../wight/wightMode.ts";

export type KeepWarmThread = WightThread &
  Pick<OrchestrationV2ThreadShell, "settledOverride"> & {
    /** When the latest-started request started, pings and other runs the shell hides included. */
    readonly latestRunAt: string | null;
    /** When that request completed, if it has finished; cache liveness runs from its end. */
    readonly latestRunCompletedAt: string | null;
    /** When the shell's presented run started; clients schedule from it. */
    readonly shownRunAt: string | null;
    readonly latestUserMessageAt: string | null;
    /** The latest-started run's prompt, and its failure class when it failed. */
    readonly latestRunPromptId: string | null;
    readonly latestRunFailureClass: string | null;
  };

/** A ping the provider refused is retried after this, under the same command id. */
const PING_RETRY_MS = 60_000;
/** A bound scheduled run warms its thread once it is within this window. */
export const SCHEDULED_RUN_KEEP_WARM_WINDOW_MS = 12 * 60 * 60_000;
/** Claude's 1-hour prompt cache expires after this; pinging a cold thread costs more than skipping. */
const CLAUDE_CACHE_TTL_MS = 60 * 60_000;

const scheduledCacheCold = (thread: KeepWarmThread | undefined, now: number): boolean => {
  if (thread?.latestRunAt == null) return true;
  if (!wightIdle(thread)) return false;
  const startedMs = Date.parse(thread.latestRunAt);
  const completedMs =
    thread.latestRunCompletedAt == null ? Number.NaN : Date.parse(thread.latestRunCompletedAt);
  const lastActivityMs = Number.isFinite(completedMs)
    ? Number.isFinite(startedMs)
      ? Math.max(startedMs, completedMs)
      : completedMs
    : startedMs;
  return !Number.isFinite(lastActivityMs) || now > lastActivityMs + CLAUDE_CACHE_TTL_MS;
};

const usageLimitReached = (provider: ServerProvider | undefined): boolean =>
  (provider?.usageLimits?.windows ?? []).some((window) => window.usedPercent >= 100);

/** A ping needs a known, enabled provider with quota left. */
export const keepWarmPaused = (provider: ServerProvider | undefined): boolean =>
  provider === undefined || !provider.enabled || usageLimitReached(provider);

export type KeepWarmDecision =
  | { readonly type: "remove" }
  | { readonly type: "stop"; readonly reason: KeepWarmStopReason }
  | { readonly type: "wait"; readonly until: number | null }
  | { readonly type: "ping"; readonly dueMs: number };

export function decideKeepWarm(input: {
  readonly mode: KeepWarmMode;
  readonly thread: KeepWarmThread | undefined;
  readonly retired: boolean;
  readonly provider: ServerProvider | undefined;
  readonly now: number;
}): KeepWarmDecision {
  const { mode, thread, provider, now } = input;
  if (thread === undefined || thread.deletedAt !== null) return { type: "remove" };
  if (thread.archivedAt !== null) return { type: "stop", reason: "archived" };
  if (input.retired || thread.settledOverride === "settled")
    return { type: "stop", reason: "settled" };
  // Providers load after startup; an unknown instance is not yet a reason to stop.
  if (provider !== undefined && !supportsKeepWarm(provider.driver))
    return { type: "stop", reason: "unsupportedProvider" };
  if (
    awaitsLimitRecovery(thread) ||
    thread.lastErrorClass === "usage_limit" ||
    // Only this activation's ping: an earlier one's failure must not stop a fresh activation.
    (thread.latestRunFailureClass === "usage_limit" &&
      thread.latestRunPromptId !== null &&
      isKeepWarmPingOf(thread.latestRunPromptId, thread.id, mode)) ||
    usageLimitReached(provider)
  )
    return { type: "stop", reason: "usageLimit" };
  const { nextPingAt, stopsAt } = keepWarmSchedule(mode, thread);
  if (now >= stopsAt) return { type: "stop", reason: "userAway" };
  if (nextPingAt === null || nextPingAt >= stopsAt) return { type: "wait", until: stopsAt };
  if (now < nextPingAt) return { type: "wait", until: nextPingAt };
  // Run, queue and provider changes wake the reconciler again.
  if (!wightIdle(thread) || keepWarmPaused(provider)) return { type: "wait", until: stopsAt };
  return { type: "ping", dueMs: nextPingAt };
}

/**
 * Why a thread is warmed: the user's switch (a settings entry), a bound scheduled run due within
 * 12 hours, or open delegated tasks it owns (the latter two derived on every pass, never written,
 * so they end by themselves).
 */
type KeepWarmActivation = {
  readonly id: ThreadId;
  readonly mode: KeepWarmMode;
  readonly trigger: "switch" | "delegatedTasks" | "scheduledTask";
};

/** Derived triggers warm a thread only when it has no active idle choice of its own. */
export const warmsForDelegatedTasks = (own: ThreadIdleMode | undefined): boolean =>
  own === undefined || (own.type === "keepWarm" && own.stopped !== null);

const keepWarmActivations = (
  settings: ServerSettings,
  delegating: ReadonlyArray<DelegatingThread>,
  scheduled: ReadonlyArray<ScheduledWarmThread>,
  now: number,
): {
  readonly activations: ReadonlyArray<KeepWarmActivation>;
  readonly nextWindowAt: number | null;
} => {
  const activations: Array<KeepWarmActivation> = [];
  let nextWindowAt: number | null = null;

  for (const [id, mode] of Object.entries(settings.threadIdleModes)) {
    if (mode.type === "keepWarm" && mode.stopped === null) {
      activations.push({ id: ThreadId.make(id), mode, trigger: "switch" });
    }
  }

  for (const { id, nextRunAt } of scheduled) {
    if (!warmsForDelegatedTasks(settings.threadIdleModes[id])) continue;
    const nextRunMs = Date.parse(nextRunAt);
    if (!Number.isFinite(nextRunMs) || nextRunMs <= now) continue;
    const windowStart = nextRunMs - SCHEDULED_RUN_KEEP_WARM_WINDOW_MS;
    if (windowStart > now) {
      nextWindowAt = nextWindowAt === null ? windowStart : Math.min(nextWindowAt, windowStart);
      continue;
    }
    // Anchor at max(0, nextRunMs - 12h) with maxAwayMs reaching nextRunMs so the 24-hour cap
    // never stops warming before the run and stopsAt lands on the run itself.
    const enabledMs = Math.max(0, windowStart);
    activations.push({
      id,
      mode: {
        type: "keepWarm",
        enabledAt: DateTime.formatIso(DateTime.makeUnsafe(enabledMs)),
        hiddenRequestAt: null,
        maxAwayMs: nextRunMs - enabledMs,
        stopped: null,
      },
      trigger: "scheduledTask",
    });
  }

  for (const { id, delegatedAt } of delegating) {
    if (!warmsForDelegatedTasks(settings.threadIdleModes[id])) continue;
    activations.push({
      id,
      // The 24 hours run from the latest delegation, as from turning the switch on.
      mode: {
        type: "keepWarm",
        enabledAt: delegatedAt,
        hiddenRequestAt: null,
        stopped: null,
      },
      trigger: "delegatedTasks",
    });
  }

  return { activations, nextWindowAt };
};

/** A thread that owns at least one open delegated task, and when it last delegated work. */
export type DelegatingThread = { readonly id: ThreadId; readonly delegatedAt: string };

/** A thread with an enabled bound non-fresh-session timer task and its earliest future run. */
export type ScheduledWarmThread = { readonly id: ThreadId; readonly nextRunAt: string };

/** One serialized reconciler, driven by domain/settings/provider/schedule changes, with one deadline wake. */
export const makeKeepWarm = Effect.fnUntraced(function* <E, R>(deps: {
  readonly settings: Effect.Effect<ServerSettings, E, R>;
  readonly providers: Effect.Effect<ReadonlyArray<ServerProvider>, E, R>;
  readonly delegating: (
    threadId?: ThreadId,
  ) => Effect.Effect<ReadonlyArray<DelegatingThread>, E, R>;
  readonly scheduled: (
    threadId?: ThreadId,
  ) => Effect.Effect<ReadonlyArray<ScheduledWarmThread>, E, R>;
  readonly retired: (id: ThreadId) => Effect.Effect<boolean, E, R>;
  readonly thread: (id: ThreadId) => Effect.Effect<KeepWarmThread | undefined, E, R>;
  /** Writes `stopped`, or removes the entry when `reason` is null, if `mode` is still current. */
  readonly end: (
    id: ThreadId,
    mode: KeepWarmMode,
    reason: KeepWarmStopReason | null,
  ) => Effect.Effect<void, E, R>;
  /** Replaces `mode` with `next` if `mode` is still current. */
  readonly record: (
    id: ThreadId,
    mode: KeepWarmMode,
    next: KeepWarmMode,
  ) => Effect.Effect<void, E, R>;
  readonly ping: (
    thread: KeepWarmThread,
    mode: KeepWarmMode,
    dueMs: number,
    trigger: KeepWarmActivation["trigger"],
  ) => Effect.Effect<void, E, R>;
}) {
  const scope = yield* Scope.Scope;
  const lock = yield* Semaphore.make(1);
  let deadline: number | null = null;
  let timer: Fiber.Fiber<void, never> | undefined;
  const reconcileUnlocked = Effect.fn("KeepWarm.reconcile")(function* (
    threadId?: ThreadId,
  ): Effect.fn.Return<void, E, R> {
    const startNow = yield* Clock.currentTimeMillis;
    const { activations, nextWindowAt } = keepWarmActivations(
      yield* deps.settings,
      yield* deps.delegating(threadId),
      yield* deps.scheduled(threadId),
      startNow,
    );
    const providers = activations.length === 0 ? [] : yield* deps.providers;
    let nextDeadline: number | null = nextWindowAt;
    const handled = new Set<ThreadId>();
    for (const { id, mode: activation, trigger } of activations) {
      if (threadId !== undefined && id !== threadId) continue;
      if (handled.has(id)) continue;
      const thread = yield* deps.thread(id);
      const fromSwitch = trigger === "switch";
      let mode = activation;
      // Clients schedule from the shell's presented run, which hides pings and idle compactions
      // and can be older than a queued turn that started later: record the later start.
      const hidden = thread?.latestRunAt ?? null;
      if (
        fromSwitch &&
        hidden !== null &&
        hidden > (thread?.shownRunAt ?? "") &&
        hidden > (mode.hiddenRequestAt ?? "")
      ) {
        mode = { ...mode, hiddenRequestAt: hidden };
        yield* deps.record(id, activation, mode);
      }
      const now = yield* Clock.currentTimeMillis;
      // A scheduled run only saves tokens by keeping a live cache warm; pinging an already-cold
      // thread pays a full cache write plus pings. Skipping without marking handled lets an open
      // delegatedTasks activation on the same thread still warm it.
      if (trigger === "scheduledTask" && scheduledCacheCold(thread, now)) continue;
      handled.add(id);
      const decision = decideKeepWarm({
        mode,
        // Derived warming counts its 24 hours from the delegation alone: a user message to the
        // parent must not renew warming for a task that may never settle.
        thread:
          fromSwitch || thread === undefined ? thread : { ...thread, latestUserMessageAt: null },
        retired: thread === undefined ? false : yield* deps.retired(id),
        provider: providers.find((entry) => entry.instanceId === thread?.providerInstanceId),
        now,
      });
      let wake: number | null = null;
      // A derived activation has no entry to end: it simply stops pinging.
      if (decision.type === "remove") {
        if (fromSwitch) yield* deps.end(id, mode, null);
      } else if (decision.type === "stop") {
        if (fromSwitch) yield* deps.end(id, mode, decision.reason);
      } else if (decision.type === "wait") wake = decision.until;
      else if (thread !== undefined) {
        // The ping's run is a new hidden request, recorded when its events reconcile again.
        yield* deps.ping(thread, mode, decision.dueMs, trigger);
        wake = now + PING_RETRY_MS;
      }
      if (wake !== null) nextDeadline = nextDeadline === null ? wake : Math.min(nextDeadline, wake);
    }
    // A scoped event can bring the shared wake forward, but cannot postpone another thread.
    if (
      threadId !== undefined &&
      deadline !== null &&
      (nextDeadline === null || deadline <= nextDeadline)
    )
      return;
    if (deadline === nextDeadline) return;
    deadline = nextDeadline;
    if (timer) yield* Fiber.interrupt(timer);
    timer = undefined;
    if (nextDeadline === null) return;
    const now = yield* Clock.currentTimeMillis;
    timer = yield* Effect.sleep(Math.max(0, nextDeadline - now)).pipe(
      Effect.andThen(
        Effect.sync(() => {
          deadline = null;
          timer = undefined;
        }),
      ),
      Effect.andThen(Effect.suspend(() => reconcile())),
      Effect.catchCause((cause) => Effect.logWarning("Keep-warm timer failed", { cause })),
      Effect.forkIn(scope),
    );
  });
  const reconcile = (id?: ThreadId): Effect.Effect<void, E, R> =>
    lock.withPermits(1)(reconcileUnlocked(id));
  return { reconcile };
});
