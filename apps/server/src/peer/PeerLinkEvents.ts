import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import type * as Scope from "effect/Scope";

/** Wake secret retirement after a request, session or link changes. Each subscriber rescans its own rows. */
export class PeerLinkEvents extends Context.Service<
  PeerLinkEvents,
  {
    readonly changed: Effect.Effect<void>;
    readonly subscribe: Effect.Effect<PubSub.Subscription<void>, never, Scope.Scope>;
  }
>()("t3/peer/PeerLinkEvents") {}
export const layer = Layer.effect(
  PeerLinkEvents,
  Effect.gen(function* () {
    const changes = yield* PubSub.sliding<void>(1);
    return PeerLinkEvents.of({
      changed: PubSub.publish(changes, undefined).pipe(Effect.asVoid),
      subscribe: PubSub.subscribe(changes),
    });
  }),
);
