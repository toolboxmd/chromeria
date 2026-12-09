import { EnvironmentId, ProjectId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { selectPromachosStartHome } from "./promachosStartHome";

describe("selectPromachosStartHome", () => {
  const offlineHome = {
    environmentId: EnvironmentId.make("env-offline"),
    projectId: ProjectId.make("proj-offline"),
  };
  const connectedHome = {
    environmentId: EnvironmentId.make("env-connected"),
    projectId: ProjectId.make("proj-connected"),
  };

  it("prefers a connected home environment over an earlier offline home", () => {
    expect(
      selectPromachosStartHome([offlineHome, connectedHome], [connectedHome.environmentId]),
    ).toEqual(connectedHome);
  });

  it("falls back to the first home when no home environment is connected", () => {
    expect(selectPromachosStartHome([offlineHome, connectedHome], [])).toEqual(offlineHome);
  });

  it("returns null when no homes exist", () => {
    expect(selectPromachosStartHome([], [connectedHome.environmentId])).toBeNull();
  });
});
