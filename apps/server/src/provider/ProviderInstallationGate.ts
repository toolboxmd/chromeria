import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenanceResolver";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import { fileInstallingMarker } from "./providerMaintenanceCommandCoordinator.ts";

interface RunningSession {
  readonly scope: Scope.Scope;
  readonly requestIdleRelease: Deferred.Deferred<void>;
  readonly closed: Deferred.Deferred<void>;
}

// Executions share `room` and an update drains it. A Semaphore lets a smaller request overtake a
// waiting larger one, so an update first holds `turnstile` and new executions queue behind it.
interface InstanceGate {
  readonly turnstile: Semaphore.Semaphore;
  readonly room: Semaphore.Semaphore;
  readonly sessions: Set<RunningSession>;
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

/** One driver's CLI at one location; a `null` location matches the driver's CLI anywhere. */
export interface Installation {
  readonly provider: string;
  readonly location: string | null;
}

/** An installation an update replaces, which always has a location. */
export type LocatedInstallation = Installation & { readonly location: string };

/** Tells other T3 servers on this machine that an installation is being replaced. */
export interface InstallingMarker {
  readonly isInstalling: (installation: Installation) => Effect.Effect<boolean>;
  readonly hold: (installation: LocatedInstallation) => Effect.Effect<void, never, Scope.Scope>;
}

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
      session?: RunningSession,
    ) => Effect.Effect<A, E | WaitError, R>;
    /**
     * Runs an installation update after the instances' in-flight work, excluding new work. Naming
     * the `installation` also holds back new work on other T3 servers on this machine.
     */
    readonly update: <A, E, R>(
      instanceIds: ReadonlyArray<ProviderInstanceId>,
      effect: Effect.Effect<A, E, R>,
      installation?: LocatedInstallation | null,
      options?: {
        readonly drainTimeout: Duration.Input;
        readonly onTimeout: Effect.Effect<A, E, R>;
      },
    ) => Effect.Effect<A, E, R>;
    /** Names the installation an instance runs, so `execute` can wait for another server's update. */
    readonly setInstallationResolver: (
      resolve: (instanceId: ProviderInstanceId) => Effect.Effect<Installation | null>,
    ) => Effect.Effect<void>;
  }
>()("t3/provider/ProviderInstallationGate") {}

type MaintenanceIdentity = Pick<
  ProviderMaintenanceCapabilities,
  "provider" | "update" | "commandPath"
>;

// Keyed by driver, not package: a driver whose version probe fails cannot name its package.
const installation = <Location extends string | null>(
  capabilities: MaintenanceIdentity,
  location: Location,
) => ({ provider: capabilities.provider, location });

/** The installation a command update replaces, named as the resolver names its command. */
export const installingIdentity = (capabilities: MaintenanceIdentity): LocatedInstallation | null =>
  capabilities.update
    ? installation(capabilities, capabilities.commandPath ?? capabilities.update.lockKey)
    : null;

/**
 * The installation an instance launches. A CLI not found now may be one an update is replacing, so
 * it waits on that package at any location: its launch would fail anyway.
 */
export const launchedInstallation = (
  capabilities: MaintenanceIdentity &
    Pick<ProviderMaintenanceCapabilities, "managedUpdate" | "installPath">,
): Installation | null => {
  if (capabilities.commandPath !== undefined) {
    return installation(capabilities, capabilities.commandPath);
  }
  const found =
    capabilities.update !== null ||
    capabilities.managedUpdate !== undefined ||
    capabilities.installPath !== undefined;
  return found ? installingIdentity(capabilities) : installation(capabilities, null);
};

export const make = (marker: InstallingMarker) => {
  // Instances are few and configured, so their gates are kept for the server's lifetime.
  const gates = new Map<ProviderInstanceId, InstanceGate>();
  const gateFor = (instanceId: ProviderInstanceId) =>
    Effect.sync(() => {
      const existing = gates.get(instanceId);
      if (existing) return existing;
      const gate = {
        turnstile: Semaphore.makeUnsafe(1),
        room: Semaphore.makeUnsafe(ROOM_PERMITS),
        sessions: new Set<RunningSession>(),
        healthyStartMs: [],
      };
      gates.set(instanceId, gate);
      return gate;
    });
  let resolveInstallation = (_instanceId: ProviderInstanceId): Effect.Effect<Installation | null> =>
    Effect.succeed(null);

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
    session?: RunningSession,
  ) {
    const clock = yield* Clock.Clock;
    const gate = yield* gateFor(instanceId);
    const tracked =
      session === undefined
        ? effect
        : Effect.gen(function* () {
            gate.sessions.add(session);
            yield* Scope.addFinalizer(
              session.scope,
              Effect.sync(() => gate.sessions.delete(session)),
            );
            return yield* effect;
          });
    const open = Effect.scopedWith((scope) =>
      Effect.gen(function* () {
        // Waited for before taking a permit, so this server's own update can still drain its work.
        const installation = yield* resolveInstallation(instanceId);
        const markerHeld =
          installation === null ? Effect.succeed(false) : marker.isInstalling(installation);
        const installing = yield* markerHeld;
        const room = Scope.provide(scope)(gate.room.takeScoped(1));
        const acquire = gate.turnstile.withPermit(room);
        const permitAfterUpdate = installing
          ? markerHeld.pipe(
              Effect.delay("1 second"),
              Effect.repeat({ while: (held) => held }),
              Effect.andThen(acquire),
            )
          : acquire;
        if (!wait) {
          yield* permitAfterUpdate;
          return yield* tracked;
        }
        let retryDeadline: bigint | undefined;
        if (installing || Option.isNone(yield* gate.turnstile.withPermitsIfAvailable(1)(room))) {
          const budget = Math.min(
            MAX_START_WAIT_MS,
            Math.max(FALLBACK_START_MS, ...gate.healthyStartMs.map((ms) => ms * 2)),
          );
          retryDeadline = clock.monotonicTimeNanosUnsafe() + BigInt(Math.ceil(budget * 1e6));
          const permit = permitAfterUpdate.pipe(
            Effect.interruptible,
            Effect.timeoutOrElse({
              duration: budget,
              orElse: () => Effect.fail(new ProviderUpdateWaitEnded({ reason: "expired" })),
            }),
            Effect.provideService(Clock.Clock, clock),
          );
          yield* wait(permit);
        }
        const started = clock.monotonicTimeNanosUnsafe();
        const deadline = retryDeadline;
        const opened = yield* deadline === undefined || retryOpen === undefined
          ? tracked
          : tracked.pipe(
              Effect.catch((error) =>
                Effect.gen(function* () {
                  if (
                    !(yield* retryOpen(error)) ||
                    clock.monotonicTimeNanosUnsafe() >= deadline ||
                    Option.isNone(yield* gate.turnstile.withPermitsIfAvailable(1)(Effect.void))
                  )
                    return yield* Effect.fail(error);
                  // The original permit still pins this installation and selection.
                  return yield* tracked;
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
    installation?: LocatedInstallation | null,
    options?: {
      readonly drainTimeout: Duration.Input;
      readonly onTimeout: Effect.Effect<A, E, R>;
    },
  ) {
    // A stable order keeps two updates that share instances from deadlocking.
    const instanceGates = yield* Effect.forEach(Array.from(new Set(instanceIds)).sort(), gateFor);
    return yield* Effect.scoped(
      Effect.gen(function* () {
        for (const gate of instanceGates) yield* gate.turnstile.takeScoped(1);
        const drain = Effect.gen(function* () {
          for (const gate of instanceGates) yield* gate.room.takeScoped(ROOM_PERMITS);
          // No launch can register another session while all rooms are held. Wake every idle
          // check before waiting, so a busy session doesn't delay teardown of its siblings.
          const sessions = instanceGates.flatMap((gate) => [...gate.sessions]);
          for (const session of sessions)
            yield* Deferred.succeed(session.requestIdleRelease, undefined);
          for (const session of sessions) yield* Deferred.await(session.closed);
        });
        if (options !== undefined) {
          if (Option.isNone(yield* drain.pipe(Effect.timeoutOption(options.drainTimeout))))
            return yield* options.onTimeout;
        } else {
          yield* drain;
        }
        // Marked only once this server's own work has drained, so other servers wait for the
        // install alone.
        if (installation) yield* marker.hold(installation);
        return yield* effect;
      }),
    );
  });

  const setInstallationResolver = (
    resolve: (instanceId: ProviderInstanceId) => Effect.Effect<Installation | null>,
  ) =>
    Effect.sync(() => {
      resolveInstallation = resolve;
    });

  return ProviderInstallationGate.of({ execute, update, setInstallationResolver });
};

export const layer = Layer.sync(ProviderInstallationGate, () => make(fileInstallingMarker()));
