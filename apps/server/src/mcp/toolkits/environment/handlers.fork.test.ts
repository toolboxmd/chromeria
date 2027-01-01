import { expect, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as Schema from "effect/Schema";

import * as EnvironmentHandlers from "./handlers.ts";
import { EnvironmentToolkit } from "./tools.ts";

const environmentId = EnvironmentId.make("environment:preferences");

it("accepts a linked environment's read that predates host resources and Auto balance", () => {
  const decode = Schema.decodeUnknownSync(
    EnvironmentToolkit.tools.t3_environment_read.successSchema,
  );
  const { loadBalancing, ...olderPreferences } =
    EnvironmentHandlers.preferences(DEFAULT_SERVER_SETTINGS);
  expect(loadBalancing).toEqual({ enabled: false, weights: {} });
  const identity = {
    environmentId,
    label: "Test",
    serverVersion: "0.0.0",
    platform: { os: "linux", arch: "x64" },
    preferences: olderPreferences,
  };
  const older = decode(identity);
  expect(older.hostResources).toBeUndefined();
  expect(older.preferences.loadBalancing).toBeUndefined();
  const hostResources = {
    sampledAt: 1_700_000_000_000,
    cpuUtilization: null,
    cpuCount: 4,
    availableMemoryBytes: 1024,
    totalMemoryBytes: 2048,
  };
  expect(decode({ ...identity, hostResources }).hostResources).toEqual(hostResources);
});
