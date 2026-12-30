import * as Effect from "effect/Effect";
import * as Semaphore from "effect/Semaphore";

import * as EventSink from "./EventSink.ts";

/**
 * Lets every observer of one delivery share a single write. A result is reused only while the
 * transaction holding it is open or after it committed; a failure or rollback forgets it, so the
 * next observer or retry writes again. Weak keys release results once the delivery is consumed.
 */
export const make = Effect.fnUntraced(function* <A, E>() {
  const remembered = new WeakMap<object, Effect.Effect<A, E>>();
  const lock = yield* Semaphore.make(1);
  return (delivery: object, write: Effect.Effect<A, E>): Effect.Effect<A, E> =>
    Effect.gen(function* () {
      const previous = remembered.get(delivery);
      if (previous !== undefined) return previous;
      const forget = () => {
        // A late failure must not drop the entry a newer write left.
        if (remembered.get(delivery) === shared) remembered.delete(delivery);
      };
      const shared: Effect.Effect<A, E> = yield* Effect.cached(
        EventSink.onProviderBatchRollback(forget).pipe(
          Effect.andThen(write),
          Effect.onError(() => Effect.sync(forget)),
        ),
      );
      remembered.set(delivery, shared);
      return shared;
    }).pipe(lock.withPermits(1), Effect.flatten);
});
