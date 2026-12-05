import { ProviderInstanceId } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";
import * as Fiber from "effect/Fiber";

import * as ProviderInstallationGate from "./ProviderInstallationGate.ts";

const INSTANCE_ID = ProviderInstanceId.make("codex");

it.effect("queues work that starts while an update waits for in-flight work", () =>
  Effect.gen(function* () {
    const gate = yield* ProviderInstallationGate.ProviderInstallationGate;
    const inFlightStarted = yield* Deferred.make<void>();
    const releaseInFlight = yield* Deferred.make<void>();
    const log: Array<string> = [];

    const inFlight = yield* gate
      .execute(
        INSTANCE_ID,
        Deferred.succeed(inFlightStarted, undefined).pipe(
          Effect.andThen(Deferred.await(releaseInFlight)),
          Effect.andThen(Effect.sync(() => log.push("in-flight work finished"))),
        ),
      )
      .pipe(Effect.forkScoped);
    yield* Deferred.await(inFlightStarted);
    // Starting immediately runs each fiber until it blocks: the update while draining in-flight
    // work, by which point it holds the turnstile, and later work at the gate.
    const update = yield* gate
      .update(
        [INSTANCE_ID],
        Effect.sync(() => log.push("update ran")),
      )
      .pipe(Effect.forkScoped({ startImmediately: true }));
    const later = yield* gate
      .execute(
        INSTANCE_ID,
        Effect.sync(() => log.push("later work ran")),
      )
      .pipe(Effect.forkScoped({ startImmediately: true }));
    yield* Deferred.succeed(releaseInFlight, undefined);
    yield* Fiber.join(inFlight);
    yield* Fiber.join(update);
    yield* Fiber.join(later);

    assert.deepStrictEqual(log, ["in-flight work finished", "update ran", "later work ran"]);
  }).pipe(Effect.provide(ProviderInstallationGate.layer)),
);

it.effect("expires only a blocked startup and never launches it after the update exits", () =>
  Effect.gen(function* () {
    const gate = yield* ProviderInstallationGate.ProviderInstallationGate;
    const release = yield* Deferred.make<void>();
    const update = yield* gate
      .update([INSTANCE_ID], Deferred.await(release))
      .pipe(Effect.forkScoped({ startImmediately: true }));
    const log: string[] = [];
    const start = () =>
      gate.execute(
        INSTANCE_ID,
        Effect.sync(() => log.push("opened")),
        (permit) => Effect.sync(() => log.push("waiting")).pipe(Effect.andThen(permit)),
      );
    const expired = yield* start().pipe(
      Effect.result,
      Effect.forkScoped({ startImmediately: true }),
    );
    assert.deepStrictEqual(log, ["waiting"]);
    yield* TestClock.adjust("45 seconds");
    assert.equal((yield* Fiber.join(expired))._tag, "Failure");
    const stopped = yield* start().pipe(Effect.forkScoped({ startImmediately: true }));
    yield* Fiber.interrupt(stopped);
    const admitted = yield* start().pipe(Effect.forkScoped({ startImmediately: true }));
    yield* Deferred.succeed(release, undefined);
    yield* Fiber.join(update);
    yield* Fiber.join(admitted);
    assert.deepStrictEqual(log, ["waiting", "waiting", "waiting", "opened"]);
  }).pipe(Effect.provide(ProviderInstallationGate.layer)),
);

it.effect("learns from healthy starts and lets admitted work outlive the wait budget", () =>
  Effect.gen(function* () {
    const gate = yield* ProviderInstallationGate.ProviderInstallationGate;
    const identity = <E>(permit: Effect.Effect<void, E>) => permit;
    const healthy = yield* gate
      .execute(INSTANCE_ID, Effect.sleep("1 minute"), identity)
      .pipe(Effect.forkScoped({ startImmediately: true }));
    yield* TestClock.adjust("1 minute");
    yield* Fiber.join(healthy);
    const update = yield* gate
      .update([INSTANCE_ID], Effect.sleep("50 seconds"))
      .pipe(Effect.forkScoped({ startImmediately: true }));
    const work = yield* gate
      .execute(INSTANCE_ID, Effect.sleep("5 minutes"), identity)
      .pipe(Effect.forkScoped({ startImmediately: true }));
    yield* TestClock.adjust("6 minutes");
    yield* Fiber.join(update);
    yield* Fiber.join(work);
  }).pipe(Effect.provide(ProviderInstallationGate.layer)),
);

it.effect.each(["budget spent", "next update"] as const)(
  "does not retry an admitted open after %s",
  (ending) =>
    Effect.gen(function* () {
      const gate = yield* ProviderInstallationGate.ProviderInstallationGate;
      const release = yield* Deferred.make<void>();
      const opening = yield* Deferred.make<void>();
      const failOpen = yield* Deferred.make<void>();
      let attempts = 0;
      const update = yield* gate
        .update([INSTANCE_ID], Deferred.await(release))
        .pipe(Effect.forkScoped({ startImmediately: true }));
      const start = yield* gate
        .execute(
          INSTANCE_ID,
          Effect.gen(function* () {
            attempts++;
            yield* Deferred.succeed(opening, undefined);
            yield* Deferred.await(failOpen);
            return yield* Effect.fail("open failed");
          }),
          (permit) => permit,
          undefined,
          () => Effect.succeed(true),
        )
        .pipe(Effect.result, Effect.forkScoped({ startImmediately: true }));
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(update);
      yield* Deferred.await(opening);
      if (ending === "budget spent") yield* TestClock.adjust("45 seconds");
      else
        yield* gate
          .update([INSTANCE_ID], Effect.void)
          .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* Deferred.succeed(failOpen, undefined);
      yield* Fiber.join(start);
      assert.equal(attempts, 1);
    }).pipe(Effect.provide(ProviderInstallationGate.layer)),
);
