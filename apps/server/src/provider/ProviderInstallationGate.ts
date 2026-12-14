import type { ProviderInstanceId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

// Executions share `room` and an update drains it. A Semaphore lets a smaller request overtake a
// waiting larger one, so an update first holds `turnstile` and new executions queue behind it.
interface InstanceGate {
  readonly turnstile: Semaphore.Semaphore;
  readonly room: Semaphore.Semaphore;
  readonly healthyStartMs: number[];
}

const ROOM_PERMITS = Number.MAX_SAFE_INTEGER;

// Twice the observed p99 (22.143 s) for 1,105 completed first delegated starts, rounded up.
const FALLBACK_START_MS = 45_000;
const MAX_START_WAIT_MS = 180_000;

export class ProviderUpdateWaitEnded extends Schema.TaggedError<ProviderUpdateWaitEnded>()(
  "ProviderUpdateWaitEnded",
  { reason: Schema.Literals(["expired", "retired", "stopped"]) },
) {
  override get message() {
    switch (this.reason) {
      case "expired":
        return "Waiting for provider update exceeded the startup budget.";
      case "retired":
        return "The provider instance was retired while waiting for its update.";
      case "stopped":
        return "Provider startup was stopped while waiting for its update.";
    }
  }
}

export const failWhenRetired = (retired: Effect.Effect<void> | undefined) =>
  retired?.pipe(Effect.andThen(Effect.fail(new ProviderUpdateWaitEnded({ reason: "retired" }))));

export type InstallationWait<E> = (
  permit: Effect.Effect<void, ProviderUpdateWaitEnded>,
) => Effect.Effect<void, E>;

export class TurnInstallationWait extends Context.Reference<InstallationWait<Error>>(
  "t3/provider/TurnInstallationWait",
  { defaultValue: () => (permit) => permit },
) {}

export class ProviderInstallationGate extends Context.Service<
  ProviderInstallationGate,
  {
    /** Runs provider work once no update of the instance's installation is running or waiting. */
    readonly execute: <A, E, R, WaitError = never>(
      instanceId: ProviderInstanceId,
      effect: Effect.Effect<A, E, R>,
      wait?: InstallationWait<WaitError>,
      retired?: Effect.Effect<never, WaitError>,
      retryOpen?: (error: E) => Effect.Effect<boolean>,
    ) => Effect.Effect<A, E | WaitError, R>;
    /** Runs an installation update after the instances' in-flight work, excluding new work. */
    readonly update: <A, E, R>(
      instanceIds: ReadonlyArray<ProviderInstanceId>,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
  }
>()("t3/provider/ProviderInstallationGate") {}

export const layer = Layer.effect(
  ProviderInstallationGate,
  Effect.gen(function* () {
    const clock = yield* Clock.Clock;
    // Instances are few and configured, so their gates are kept for the server's lifetime.
    const gates = new Map<ProviderInstanceId, InstanceGate>();
    const gateFor = (instanceId: ProviderInstanceId) =>
      Effect.sync(() => {
        const existing = gates.get(instanceId);
        if (existing) return existing;
        const gate = {
          turnstile: Semaphore.makeUnsafe(1),
          room: Semaphore.makeUnsafe(ROOM_PERMITS),
          healthyStartMs: [],
        };
        gates.set(instanceId, gate);
        return gate;
      });

    const execute = Effect.fn("ProviderInstallationGate.execute")(function* <
      A,
      E,
      R,
      WaitError = never,
    >(
      instanceId: ProviderInstanceId,
      effect: Effect.Effect<A, E, R>,
      wait?: InstallationWait<WaitError>,
      retired?: Effect.Effect<never, WaitError>,
      retryOpen?: (error: E) => Effect.Effect<boolean>,
    ) {
      const gate = yield* gateFor(instanceId);
      const open = Effect.scopedWith((scope) =>
        Effect.gen(function* () {
          const room = Scope.provide(scope)(gate.room.takeScoped(1));
          if (!wait) {
            yield* gate.turnstile.withPermit(room);
            return yield* effect;
          }
          const started = clock.monotonicTimeNanosUnsafe();
          let retryDeadline: bigint | undefined;
          if (Option.isNone(yield* gate.turnstile.withPermitsIfAvailable(1)(room))) {
            const budget = Math.min(
              MAX_START_WAIT_MS,
              Math.max(FALLBACK_START_MS, ...gate.healthyStartMs.map((ms) => ms * 2)),
            );
            retryDeadline = started + BigInt(Math.ceil(budget * 1e6));
            const permit = gate.turnstile.withPermit(room).pipe(
              Effect.timeoutOrElse({
                duration: budget,
                orElse: () => Effect.fail(new ProviderUpdateWaitEnded({ reason: "expired" })),
              }),
              Effect.provideService(Clock.Clock, clock),
            );
            yield* wait(permit);
          }
          const deadline = retryDeadline;
          const opened = yield* deadline === undefined || retryOpen === undefined
            ? effect
            : effect.pipe(
                Effect.catch((error) =>
                  Effect.gen(function* () {
                    if (
                      !(yield* retryOpen(error)) ||
                      clock.monotonicTimeNanosUnsafe() >= deadline ||
                      Option.isNone(yield* gate.turnstile.withPermitsIfAvailable(1)(Effect.void))
                    )
                      return yield* Effect.fail(error);
                    // The original permit still pins this installation and selection.
                    return yield* effect;
                  }),
                ),
              );
          gate.healthyStartMs.push(Number(clock.monotonicTimeNanosUnsafe() - started) / 1e6);
          if (gate.healthyStartMs.length > 32) gate.healthyStartMs.shift();
          return opened;
        }),
      );
      return yield* retired === undefined ? open : Effect.raceFirst(retired, open);
    });

    const update = Effect.fn("ProviderInstallationGate.update")(function* <A, E, R>(
      instanceIds: ReadonlyArray<ProviderInstanceId>,
      effect: Effect.Effect<A, E, R>,
    ) {
      // A stable order keeps two updates that share instances from deadlocking.
      const instanceGates = yield* Effect.forEach(Array.from(new Set(instanceIds)).sort(), gateFor);
      const drained = instanceGates.reduceRight(
        (inner, gate) => gate.room.withPermits(ROOM_PERMITS)(inner),
        effect,
      );
      return yield* instanceGates.reduceRight(
        (inner, gate) => gate.turnstile.withPermits(1)(inner),
        drained,
      );
    });

    return ProviderInstallationGate.of({ execute, update });
  }),
);
