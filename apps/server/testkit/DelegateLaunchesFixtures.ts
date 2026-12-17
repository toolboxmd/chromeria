import * as Layer from "effect/Layer";

import * as DelegateLaunches from "../src/orchestration-v2/DelegateLaunches.ts";
import * as ProviderInstanceRegistry from "../src/provider/ProviderInstanceRegistry.ts";

export const layerDelegateLaunchesTest = DelegateLaunches.layer.pipe(
  Layer.provide(ProviderInstanceRegistry.layerEmpty),
);
