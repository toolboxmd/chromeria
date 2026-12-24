import { EnvironmentId, ProjectId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";

import { resolvePromachosDraftPresentation, selectPromachosStartHome } from "./promachosStartHome";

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

describe("resolvePromachosDraftPresentation", () => {
  const homeProject = {
    environmentId: EnvironmentId.make("env-1"),
    projectId: ProjectId.make("proj-home"),
  };
  const otherProject = {
    environmentId: EnvironmentId.make("env-1"),
    projectId: ProjectId.make("proj-other"),
  };
  const otherMachineProject = {
    environmentId: EnvironmentId.make("env-2"),
    projectId: ProjectId.make("proj-2"),
  };

  it("treats a reopened saved Promachos draft as an ordinary thread once home is cleared or changed", () => {
    expect(
      resolvePromachosDraftPresentation({
        promachosModels: null,
        promachosDraftRoute: true,
        draftId: "new-task:saved-1",
        initialProjectApplied: true,
        requestedInitialProjectAvailable: false,
        selectedProject: otherProject,
        initialProjectRef: undefined,
      }),
    ).toEqual({ promachos: false, awaitingInitialProject: false });
  });

  it("waits when a fresh Promachos draft route has not yet switched from a fallback project", () => {
    expect(
      resolvePromachosDraftPresentation({
        promachosModels: null,
        promachosDraftRoute: true,
        draftId: undefined,
        initialProjectApplied: false,
        requestedInitialProjectAvailable: true,
        selectedProject: otherProject,
        initialProjectRef: {
          environmentId: String(homeProject.environmentId),
          projectId: String(homeProject.projectId),
        },
      }),
    ).toEqual({ promachos: false, awaitingInitialProject: true });
  });

  it("does not blank a fresh Promachos draft after retargeting to another machine", () => {
    expect(
      resolvePromachosDraftPresentation({
        promachosModels: null,
        promachosDraftRoute: true,
        draftId: undefined,
        initialProjectApplied: true,
        requestedInitialProjectAvailable: true,
        selectedProject: otherMachineProject,
        initialProjectRef: {
          environmentId: String(homeProject.environmentId),
          projectId: String(homeProject.projectId),
        },
      }),
    ).toEqual({ promachos: false, awaitingInitialProject: false });
  });

  it("renders as Promachos once the resolved project is in Promachos home", () => {
    expect(
      resolvePromachosDraftPresentation({
        promachosModels: [],
        promachosDraftRoute: true,
        draftId: undefined,
        initialProjectApplied: true,
        requestedInitialProjectAvailable: true,
        selectedProject: homeProject,
        initialProjectRef: {
          environmentId: String(homeProject.environmentId),
          projectId: String(homeProject.projectId),
        },
      }),
    ).toEqual({ promachos: true, awaitingInitialProject: false });
  });
});
