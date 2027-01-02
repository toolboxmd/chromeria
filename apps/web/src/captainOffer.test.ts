import { ProjectId } from "@t3tools/contracts/baseSchemas";
import { expect, it } from "vite-plus/test";

import { offersCaptain } from "./captainOffer";

it("offers captains only where the server accepts one", () => {
  const home = ProjectId.make("home");
  const work = ProjectId.make("work");
  const settings = { captainsEnabled: true, promachosHome: home };
  expect(offersCaptain(settings, work)).toBe(true);
  // A draft moved to the Promachos home, or switched to Bare, starts an ordinary thread.
  expect(offersCaptain(settings, home)).toBe(false);
  expect(offersCaptain(settings, work, true)).toBe(false);
  expect(offersCaptain({ ...settings, captainsEnabled: false }, work)).toBe(false);
  expect(offersCaptain(undefined, work)).toBe(false);
});
