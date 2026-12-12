import { promachosMembership } from "@t3tools/client-runtime/promachos/conversations";
import { EnvironmentId, ProjectId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  followCodeSidebarRoute,
  NO_PROMACHOS_VIEW_PLACES,
  promachosOpenPlaceView,
  promachosViewPath,
  recordPromachosPlace,
  type PromachosViewPlaces,
} from "./promachosViewSwitch";

const chat = (path: string) => ({ view: "promachos" as const, path });
const code = (path: string) => ({ view: "code" as const, path });

function remember(
  places: PromachosViewPlaces,
  place: Parameters<typeof promachosOpenPlaceView>[0],
  path: string,
): PromachosViewPlaces {
  const view = promachosOpenPlaceView(place);
  return view === null ? places : recordPromachosPlace(places, { view, path }, true);
}

const cachedPhone = {
  ownSettingsLive: false,
  ownProjectsLive: true,
  inHome: false,
  namedHomeMissing: false,
};
const knownHome = {
  ownSettingsLive: true,
  ownProjectsLive: true,
  inHome: true,
  namedHomeMissing: false,
};
const outsideHome = {
  ownSettingsLive: true,
  ownProjectsLive: true,
  inHome: false,
  namedHomeMissing: false,
};

function switchToCode(places: PromachosViewPlaces): string {
  return promachosViewPath({ to: "code", places, path: "/", openThreadView: null });
}

describe("Promachos view places", () => {
  it("returns each view to the thread last open in it, however that thread was opened", () => {
    // Promachos view: chat-1, then chat-2, then a link to a Code thread.
    let places = recordPromachosPlace(NO_PROMACHOS_VIEW_PLACES, chat("/env/chat-1"), true);
    places = recordPromachosPlace(places, chat("/env/chat-2"), true);
    places = recordPromachosPlace(places, code("/env/code-1"), true);
    // Code's sidebar has not shown that thread, so a switch that restores it must reveal it.
    expect(places.codeShownInCode).toBe(false);

    // Entering Code keeps the Code thread that is already open.
    expect(
      promachosViewPath({ to: "code", places, path: "/env/code-1", openThreadView: "code" }),
    ).toBe("/env/code-1");
    places = recordPromachosPlace(places, code("/env/code-1"), false);
    expect(places.codeShownInCode).toBe(true);
    // Back in Promachos, the chat opened last returns, not the one from an earlier switch.
    expect(
      promachosViewPath({ to: "promachos", places, path: "/env/code-1", openThreadView: "code" }),
    ).toBe("/env/chat-2");

    // A chat opened from the Code sidebar's shelf does not replace Code's own place.
    places = recordPromachosPlace(places, chat("/env/chat-3"), false);
    expect(
      promachosViewPath({ to: "code", places, path: "/env/chat-3", openThreadView: "promachos" }),
    ).toBe("/env/code-1");

    // The same Code thread opened again by link from Promachos mode was last seen outside Code.
    expect(recordPromachosPlace(places, code("/env/code-1"), true).codeShownInCode).toBe(false);
  });

  it("stops counting a thread as Code's place once it turns out to be a home conversation", () => {
    // Its home is named by a machine that had not answered yet, so it first read as Code's.
    const early = recordPromachosPlace(NO_PROMACHOS_VIEW_PLACES, code("/env/chat-1"), true);
    const known = recordPromachosPlace(early, chat("/env/chat-1"), true);
    expect(known).toMatchObject({ code: null, promachos: "/env/chat-1" });
    expect(
      promachosViewPath({
        to: "code",
        places: known,
        path: "/env/chat-1",
        openThreadView: "promachos",
      }),
    ).toBe("/");
  });

  it("does not reopen a conversation left before the home on another environment was known", () => {
    // The phone's environment still shows a cached copy that names no home. The conversation
    // was created there. This client must not treat it as Code, or leaving it and switching
    // to Code navigates back to it.
    const phone = {
      environmentId: EnvironmentId.make("env-phone"),
      projectId: ProjectId.make("home-phone"),
    };
    const desktop = {
      environmentId: EnvironmentId.make("env-desktop"),
      projectId: ProjectId.make("home-desktop"),
    };
    const project = (ref: typeof phone) => ({
      environmentId: ref.environmentId,
      id: ref.projectId,
      workspaceRoot: `/${ref.environmentId}/promachos`,
      repositoryIdentity: {
        canonicalKey: "github.com/me/promachos",
        locator: {
          source: "git-remote" as const,
          remoteName: "origin",
          remoteUrl: "github.com/me/promachos",
        },
      },
    });
    const named = (projectId: string | null) => ({
      settings: { promachosHome: projectId === null ? null : ProjectId.make(projectId) },
    });
    const grouping = {
      sidebarProjectGroupingMode: "repository" as const,
      sidebarProjectGroupingOverrides: {},
    };
    const projects = [project(desktop), project(phone)];
    // The phone's settings are still the launch cache, so membership cannot say "out".
    expect(
      promachosMembership({
        projectRef: phone,
        configs: new Map([
          [desktop.environmentId, named("home-desktop")],
          [phone.environmentId, named(null)],
        ]),
        projects,
        grouping,
        environments: [
          { settingsLive: true, projectsLive: true },
          { settingsLive: false, projectsLive: true },
        ],
      }),
    ).toBe("unknown");
    const path = "/env-phone/phone-chat";
    let places = remember(NO_PROMACHOS_VIEW_PLACES, cachedPhone, path);
    // The user leaves the conversation. Nothing records it again.
    expect(switchToCode(places)).toBe("/");

    // A Code thread already open stays Code's place; the unknown conversation must not replace it.
    places = remember(
      recordPromachosPlace(NO_PROMACHOS_VIEW_PLACES, code("/env-desktop/code-1"), false),
      cachedPhone,
      path,
    );
    expect(switchToCode(places)).toBe("/env-desktop/code-1");

    // Once the phone answers live and the open conversation is in the home, Code does not keep it.
    places = remember(NO_PROMACHOS_VIEW_PLACES, knownHome, path);
    expect(promachosViewPath({ to: "code", places, path, openThreadView: "promachos" })).toBe("/");
  });

  it("still returns Code to a thread that is outside the home", () => {
    // Another environment still on its cache does not erase this. Code keeps its own thread.
    const places = remember(NO_PROMACHOS_VIEW_PLACES, outsideHome, "/env-desktop/code-1");
    expect(switchToCode(places)).toBe("/env-desktop/code-1");
    expect(
      switchToCode(
        remember(NO_PROMACHOS_VIEW_PLACES, { ...outsideHome, namedHomeMissing: true }, "/env/x"),
      ),
    ).toBe("/");
  });

  it("opens the landing page in Code, and stays put in Promachos, when nothing is remembered", () => {
    expect(
      promachosViewPath({
        to: "code",
        places: NO_PROMACHOS_VIEW_PLACES,
        path: "/env/chat-1",
        openThreadView: "promachos",
      }),
    ).toBe("/");
    expect(
      promachosViewPath({
        to: "promachos",
        places: NO_PROMACHOS_VIEW_PLACES,
        path: "/pull-requests",
        openThreadView: null,
      }),
    ).toBe("/pull-requests");
  });
});

describe("followCodeSidebarRoute", () => {
  const keyOf = (target: string | null) => target;
  const NEW = { shown: null, restoredKey: null };
  const follow = (
    state: Parameters<typeof followCodeSidebarRoute<string>>[0],
    target: string | null,
    flags: { frozen?: boolean; restoring?: boolean } = {},
  ) =>
    followCodeSidebarRoute(state, {
      target,
      keyOf,
      frozen: flags.frozen ?? false,
      restoring: flags.restoring ?? false,
    });

  it("never takes a Promachos conversation as the open thread, even on its first mount", () => {
    // The window loaded in Promachos mode, and the sidebar mounts while a switch is still on a chat.
    const held = follow(NEW, "chat-1", { frozen: true });
    expect(held.target).toBeNull();
    // Its first thread was never shown in Code, so the switch does not restore it in place.
    expect(follow(held.state, "code-1")).toMatchObject({
      target: "code-1",
      restoredInPlace: false,
    });
  });

  it("keeps the list still only for a thread the switch put back", () => {
    const inCode = follow(NEW, "code-1").state;
    // Promachos mode: conversations pass by unseen.
    const hidden = follow(inCode, "chat-1", { frozen: true });
    expect(hidden.target).toBe("code-1");

    // The user had opened chat-2 from the Code shelf; the switch back restores code-1.
    const restored = follow(follow(hidden.state, "chat-2").state, "code-1", { restoring: true });
    expect(restored.restoredInPlace).toBe(true);
    // It stays in place on later renders, until another thread opens.
    expect(follow(restored.state, "code-1").restoredInPlace).toBe(true);
    expect(follow(restored.state, "code-2").restoredInPlace).toBe(false);

    // A thread that arrives without being restored in place is revealed.
    expect(follow(hidden.state, "code-9").restoredInPlace).toBe(false);
  });
});
