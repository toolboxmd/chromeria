import { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { ServerSettings } from "@t3tools/contracts/settings";
import { awaitsLimitRecovery } from "@t3tools/contracts/threadIdleMode";
import { DEFAULT_WIGHT_LIMIT_PERCENT, type WightMode } from "@t3tools/contracts/wight";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

/** Quota readings never predict a reset: only a fresh below-threshold reading permits work. */
export function wightPaused(provider: ServerProvider | undefined, limit: number): boolean {
  return (
    provider === undefined ||
    !provider.enabled ||
    limit === 0 ||
    (provider.usageLimits?.windows ?? []).some((window) => window.usedPercent >= limit)
  );
}

export type WightThread = Pick<
  OrchestrationV2ThreadShell,
  | "id"
  | "providerInstanceId"
  | "modelSelection"
  | "runtimeMode"
  | "interactionMode"
  | "archivedAt"
  | "deletedAt"
  | "status"
  | "activeRunId"
  | "latestRunId"
  | "updatedAt"
  | "pendingRuntimeRequest"
  | "hasActionableProposedPlan"
  | "lastErrorClass"
  | "limitRecovery"
> & { readonly hasPendingRuns: boolean };

/** Reset recovery owns usage-limit failures; Wight only continues successfully idle work. */
export function wightIdle(thread: WightThread): boolean {
  return (
    thread.archivedAt === null &&
    thread.deletedAt === null &&
    thread.pendingRuntimeRequest === null &&
    !thread.hasActionableProposedPlan &&
    thread.activeRunId === null &&
    !thread.hasPendingRuns &&
    !awaitsLimitRecovery(thread) &&
    (thread.status === "idle" || thread.status === "completed")
  );
}

const wightActivations = (settings: ServerSettings): Array<readonly [string, WightMode]> =>
  Object.entries(settings.threadIdleModes).flatMap(([id, mode]) =>
    mode.type === "wight" ? [[id, mode] as const] : [],
  );

const wightActivation = (settings: ServerSettings, id: string): WightMode | undefined => {
  const mode = settings.threadIdleModes[ThreadId.make(id)];
  return mode?.type === "wight" ? mode : undefined;
};

/** An ended activation stays in the settings, so a saved mode alone does not mean Wight is on. */
export const wightEnded = (mode: WightMode, now: number): boolean =>
  mode.expiresAt !== null && mode.expiresAt <= now;

/** The thread's activation while it runs: Wight is on and its end time has not passed. */
export const runningWight = (
  settings: ServerSettings,
  id: string,
  now: number,
): WightMode | undefined => {
  const mode = wightActivation(settings, id);
  return mode === undefined || wightEnded(mode, now) ? undefined : mode;
};

/** New inputs already reach the provider through normal user/report/answer delivery. */
const wightContinueText = (now: string) =>
  `Continue. Current date and time: ${now}. (Wight mode.)\nConsider any new user messages, child reports and answers in this conversation since your last turn.`;

/** One serialized reconciler, driven by domain/settings/provider changes, with one deadline wake. */
export const makeWightMode = Effect.fnUntraced(function* <E, R>(deps: {
  readonly settings: Effect.Effect<ServerSettings, E, R>;
  readonly providers: Effect.Effect<ReadonlyArray<ServerProvider>, E, R>;
  readonly retired: (id: string) => Effect.Effect<boolean, E, R>;
  readonly thread: (id: string) => Effect.Effect<WightThread | undefined, E, R>;
  readonly resume: (
    thread: WightThread,
    text: string,
    activation: WightMode,
    admission: Effect.Effect<boolean, E, R>,
  ) => Effect.Effect<void, E, R>;
}) {
  const scope = yield* Scope.Scope;
  const lock = yield* Semaphore.make(1);
  let deadline: number | null = null;
  let timer: Fiber.Fiber<void, never> | undefined;
  const reconcileUnlocked = Effect.fn("WightMode.reconcile")(function* (
    threadId?: ThreadId,
  ): Effect.fn.Return<void, E, R> {
    const settings = yield* deps.settings;
    const now = yield* Clock.currentTimeMillis;
    const selected = threadId === undefined ? undefined : wightActivation(settings, threadId);
    const activations: Array<readonly [string, WightMode]> =
      threadId === undefined ? wightActivations(settings) : selected ? [[threadId, selected]] : [];
    if (threadId === undefined) {
      const nextDeadline = activations
        .flatMap(([, mode]) =>
          mode.expiresAt !== null && !wightEnded(mode, now) ? [mode.expiresAt] : [],
        )
        .reduce<number | null>(
          (earliest, time) => (earliest === null ? time : Math.min(earliest, time)),
          null,
        );
      if (deadline !== nextDeadline) {
        deadline = nextDeadline;
        if (timer) yield* Fiber.interrupt(timer);
        timer = undefined;
        if (nextDeadline !== null) {
          timer = yield* Effect.sleep(nextDeadline - now).pipe(
            Effect.andThen(
              Effect.sync(() => {
                deadline = null;
                timer = undefined;
              }),
            ),
            Effect.andThen(Effect.suspend(() => reconcile())),
            Effect.catchCause((cause) => Effect.logWarning("Wight timer failed", { cause })),
            Effect.forkIn(scope),
          );
        }
      }
    }
    if (activations.length === 0) return;
    const providers = yield* deps.providers;
    for (const [id, activation] of activations) {
      if (wightEnded(activation, now)) continue;
      if (yield* deps.retired(id)) continue;
      const thread = yield* deps.thread(id);
      if (!thread || !wightIdle(thread)) continue;
      const instance = thread.providerInstanceId;
      const provider = providers.find((entry) => entry.instanceId === instance);
      const limit =
        settings.providerInstances[instance]?.wightLimitPercent ?? DEFAULT_WIGHT_LIMIT_PERCENT;
      if (wightPaused(provider, limit)) continue;
      // Inputs may have changed while reading the shell; the dispatch also compares the live thread.
      const currentSettings = yield* deps.settings;
      const sendAt = yield* Clock.currentTimeMillis;
      const current = runningWight(currentSettings, thread.id, sendAt);
      if (current?.enabledAt !== activation.enabledAt) continue;
      const freshProvider = (yield* deps.providers).find((entry) => entry.instanceId === instance);
      if (
        wightPaused(
          freshProvider,
          currentSettings.providerInstances[instance]?.wightLimitPercent ??
            DEFAULT_WIGHT_LIMIT_PERCENT,
        )
      )
        continue;
      yield* deps.resume(
        thread,
        wightContinueText(DateTime.formatIso(DateTime.makeUnsafe(sendAt))),
        activation,
        Effect.gen(function* () {
          const current = yield* deps.settings;
          const active = wightActivation(current, thread.id);
          if (
            !active ||
            active.enabledAt !== activation.enabledAt ||
            (yield* deps.retired(thread.id))
          )
            return false;
          const fresh = (yield* deps.providers).find((entry) => entry.instanceId === instance);
          const now = yield* Clock.currentTimeMillis;
          return (
            !wightEnded(active, now) &&
            !wightPaused(
              fresh,
              current.providerInstances[instance]?.wightLimitPercent ?? DEFAULT_WIGHT_LIMIT_PERCENT,
            )
          );
        }),
      );
    }
  });
  const reconcile = (id?: ThreadId): Effect.Effect<void, E, R> =>
    lock.withPermits(1)(reconcileUnlocked(id));
  return { reconcile };
});
