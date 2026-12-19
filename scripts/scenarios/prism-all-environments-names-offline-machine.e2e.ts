import { expect } from "e2e";

import { pairSecondServer, startSecondServer } from "./second-server.ts";
import { test, WEB } from "./t3.ts";

test(
  "A Prism save for All environments names an offline machine instead of skipping it",
  WEB,
  async ({ t3, app, screen }) => {
    await t3.project("demo");
    const server = startSecondServer(app.baseUrl ?? "");
    try {
      await t3.open("/settings/connections");
      await pairSecondServer(screen, await server.ready);
      await server.stop();
      await screen.getByText("T3 Code on Scenario did not answer", { exact: true }).waitFor();

      await app.open("/settings/prism");
      await screen.getByRole("button", "Reset role settings", { exact: true }).tap();
      await expect(screen.getByText(/^Nothing was saved\..*: Scenario\./)).toBeVisible();
      await app.screenshot("prism-reset-with-offline-machine");
    } finally {
      await server.stop();
    }
  },
);
