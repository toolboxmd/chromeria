import { type M, mSource } from "gt-react";
import { planPrismKitsReset } from "./PrismSettings.logic";

export function planPromachosReset(
  scope: Parameters<typeof planPrismKitsReset>[0],
  environments: Parameters<typeof planPrismKitsReset>[1],
  m: M = mSource,
): ReturnType<typeof planPrismKitsReset> {
  return planPrismKitsReset(scope, environments, ["promachos"], m);
}
