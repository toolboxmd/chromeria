import { describe, expect, it } from "vite-plus/test";

import {
  followCodeSidebarRoute,
  NO_PROMACHOS_VIEW_PLACES,
  promachosViewPath,
  recordPromachosPlace,
} from "./promachosViewSwitch";

const chat = (path: string) => ({ view: "promachos" as const, path });
const code = (path: string) => ({ view: "code" as const, path });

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
