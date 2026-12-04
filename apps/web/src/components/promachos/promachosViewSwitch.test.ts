import { describe, expect, it } from "vite-plus/test";

import {
  followCodeSidebarRoute,
  NO_PROMACHOS_VIEW_PLACES,
  promachosViewPath,
  recordPromachosPlace,
} from "./promachosViewSwitch";

describe("Promachos view places", () => {
  it("returns each view to the thread last open in it, however that thread was opened", () => {
    // Promachos view: chat-1, then chat-2, then a link to a Code thread.
    let places = recordPromachosPlace(NO_PROMACHOS_VIEW_PLACES, "promachos", "/env/chat-1");
    places = recordPromachosPlace(places, "promachos", "/env/chat-2");
    places = recordPromachosPlace(places, "code", "/env/code-1");

    // Entering Code keeps the Code thread that is already open.
    expect(
      promachosViewPath({ to: "code", places, path: "/env/code-1", openThreadView: "code" }),
    ).toBe("/env/code-1");
    // Back in Promachos, the chat opened last returns, not the one from an earlier switch.
    expect(
      promachosViewPath({ to: "promachos", places, path: "/env/code-1", openThreadView: "code" }),
    ).toBe("/env/chat-2");

    // A chat opened from the Code sidebar's shelf does not replace Code's own place.
    places = recordPromachosPlace(places, "promachos", "/env/chat-3");
    expect(
      promachosViewPath({ to: "code", places, path: "/env/chat-3", openThreadView: "promachos" }),
    ).toBe("/env/code-1");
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
    // The window loaded in Promachos mode: the Code sidebar has followed nothing yet.
    const loaded = { shown: null, followedBefore: false, restoredKey: null };
    // Mounted while a switch to Code is still on the conversation.
    const held = follow(loaded, "chat-1", { frozen: true });
    expect(held.target).toBeNull();
    // Its first thread is revealed: there is no earlier scroll position to keep.
    const first = follow(held.state, "code-1", { restoring: true });
    expect(first).toMatchObject({ target: "code-1", restoredInPlace: false });
  });

  it("keeps the list still for a thread the switch put back, and reveals one the user opened", () => {
    const inCode = follow(
      { shown: null, followedBefore: false, restoredKey: null },
      "code-1",
    ).state;
    // Promachos mode: conversations pass by unseen.
    const hidden = follow(inCode, "chat-1", { frozen: true });
    expect(hidden.target).toBe("code-1");

    // From the Code shelf the user had opened chat-2; the switch back restores code-1's successor.
    const shelf = follow(hidden.state, "chat-2").state;
    const restored = follow(shelf, "code-1", { restoring: true });
    expect(restored.restoredInPlace).toBe(true);
    // It stays in place on later renders, until another thread opens.
    expect(follow(restored.state, "code-1").restoredInPlace).toBe(true);
    expect(follow(restored.state, "code-2").restoredInPlace).toBe(false);

    // A Code thread opened by link in Promachos mode, then a switch that keeps it: revealed.
    expect(follow(hidden.state, "code-9").restoredInPlace).toBe(false);
  });
});
