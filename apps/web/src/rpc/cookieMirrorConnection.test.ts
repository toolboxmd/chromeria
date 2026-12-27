import { describe, expect, it } from "@effect/vitest";
import type { CookieMirrorConnectionInput } from "@t3tools/contracts/browserCookieMirror";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";

import { keepCookieMirrorConnected } from "./cookieMirrorConnection.ts";

const environmentId = EnvironmentId.make("environment-mirror");

const start = Effect.fn("start")(function* () {
  const desktop = { connected: false, accepts: false };
  const calls: Array<CookieMirrorConnectionInput> = [];
  const connectedAt: Array<number> = [];
  let seconds = 0;
  yield* keepCookieMirrorConnected(
    environmentId,
    (input) =>
      Effect.suspend(() => {
        calls.push(input);
        if (input.action === "connect") {
          connectedAt.push(seconds);
          if (!desktop.accepts) return Effect.fail(undefined);
          desktop.connected = true;
        }
        return Effect.succeed({
          connected: desktop.connected,
          generation: 3,
          profiles: [],
          limitations: [],
        });
      }),
    () => Effect.void,
  ).pipe(Effect.forkScoped({ startImmediately: true }));
  const advanceTo = Effect.fn("advanceTo")(function* (target: number) {
    while (seconds < target) {
      seconds += 5;
      yield* TestClock.adjust("5 seconds");
    }
  });
  return { desktop, calls, connectedAt, advanceTo };
});

describe("keepCookieMirrorConnected", () => {
  it.effect("backs off failed connects up to five minutes", () =>
    Effect.gen(function* () {
      const mirror = yield* start();
      yield* mirror.advanceTo(915);

      expect(mirror.connectedAt).toEqual([0, 5, 15, 35, 75, 155, 315, 615, 915]);
    }),
  );

  it.effect("resets the backoff once connected and disconnects when released", () =>
    Effect.gen(function* () {
      const calls = yield* Effect.scoped(
        Effect.gen(function* () {
          const mirror = yield* start();
          yield* mirror.advanceTo(20);
          // The attempt at 35s succeeds; status polls continue without connecting.
          mirror.desktop.accepts = true;
          yield* mirror.advanceTo(50);
          expect(mirror.connectedAt).toEqual([0, 5, 15, 35]);

          mirror.desktop.accepts = false;
          mirror.desktop.connected = false;
          yield* mirror.advanceTo(70);
          expect(mirror.connectedAt).toEqual([0, 5, 15, 35, 55, 60, 70]);

          // Status alone reporting connected also resets it.
          mirror.desktop.connected = true;
          yield* mirror.advanceTo(75);
          mirror.desktop.connected = false;
          yield* mirror.advanceTo(85);
          expect(mirror.connectedAt.slice(7)).toEqual([80, 85]);
          return mirror.calls;
        }),
      );

      expect(calls.at(-1)).toEqual({ action: "disconnect", environmentId, generation: 3 });
    }),
  );
});
