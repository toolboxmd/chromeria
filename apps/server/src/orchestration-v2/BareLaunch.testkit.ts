import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as BareLaunch from "./BareLaunch.ts";

/** For toolkit tests that never launch a bare thread: the service the orchestrator tools declare. */
export const layerUnused = Layer.succeed(
  BareLaunch.BareLaunch,
  BareLaunch.BareLaunch.of({
    validate: () => Effect.die("unused bare launch"),
    resolve: () => Effect.die("unused bare launch"),
    prepare: () => Effect.die("unused bare launch"),
    deliveryText: () => Effect.die("unused bare launch"),
  }),
);
