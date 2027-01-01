import { describe, expect, it } from "vite-plus/test";

import {
  followCodeSidebarRoute,
  NO_PROMACHOS_VIEW_PLACES,
  promachosViewPath,
  recordPromachosPlace,
  syncPromachosOpenPlace,
} from "./promachosViewSwitch";

const chat = (path: string) => ({ view: "promachos" as const, path });
const code = (path: string) => ({ view: "code" as const, path });

describe("Promachos view places", () => {
  it("returns each view to the thread last open while that view was active", () => {
    let places = recordPromachosPlace(NO_PROMACHOS_VIEW_PLACES, chat("/env/chat-1"), true);
    places = recordPromachosPlace(places, chat("/env/chat-2"), true);
    // A Code thread opened while Promachos is the view is not Code's place.
    places = recordPromachosPlace(places, code("/env/code-1"), true);
    expect(places.code).toBeNull();
    expect(places.codeShownInCode).toBe(false);

    // It is still open, so entering Code keeps it.
    expect(
      promachosViewPath({ to: "code", places, path: "/env/code-1", openThreadView: "code" }),
    ).toBe("/env/code-1");
    places = recordPromachosPlace(places, code("/env/code-1"), false);
    expect(places.codeShownInCode).toBe(true);
    // Back in Promachos, the chat opened last in that view returns.
    expect(
      promachosViewPath({ to: "promachos", places, path: "/env/code-1", openThreadView: "code" }),
    ).toBe("/env/chat-2");

    // A chat opened while Code is the view does not become Promachos's place or replace Code's.
    places = recordPromachosPlace(places, chat("/env/chat-3"), false);
    expect(places).toMatchObject({ code: "/env/code-1", promachos: "/env/chat-2" });
    expect(
      promachosViewPath({ to: "code", places, path: "/env/chat-3", openThreadView: "promachos" }),
    ).toBe("/env/code-1");

    // The same Code thread opened again from Promachos was not shown in the Code sidebar.
    expect(recordPromachosPlace(places, code("/env/code-1"), true)).toMatchObject({
      code: "/env/code-1",
      codeShownInCode: false,
    });
  });

  it("does not store a conversation opened in Promachos mode as Code's place", () => {
    // No Code place yet. Membership has not settled, so the open conversation reads as Code.
    const early = recordPromachosPlace(NO_PROMACHOS_VIEW_PLACES, code("/env/chat-1"), true);
    expect(early.code).toBeNull();
    // The user left it. Switching to Code opens the landing page.
    expect(
      promachosViewPath({
        to: "code",
        places: early,
        path: "/env",
        openThreadView: null,
      }),
    ).toBe("/");

    // A Code place already remembered stays put through the same misread.
    const remembered = recordPromachosPlace(
      recordPromachosPlace(NO_PROMACHOS_VIEW_PLACES, code("/env/code-1"), false),
      code("/env/chat-1"),
      true,
    );
    expect(remembered.code).toBe("/env/code-1");
    expect(
      promachosViewPath({
        to: "code",
        places: remembered,
        path: "/env",
        openThreadView: null,
      }),
    ).toBe("/env/code-1");

    // Once the conversation is known, and Promachos is the view, it is that view's place.
    const known = recordPromachosPlace(remembered, chat("/env/chat-1"), true);
    expect(known).toMatchObject({ code: "/env/code-1", promachos: "/env/chat-1" });
    expect(
      promachosViewPath({
        to: "code",
        places: known,
        path: "/env/chat-1",
        openThreadView: "promachos",
      }),
    ).toBe("/env/code-1");

    // Switching to Code while that conversation is still open must not adopt it.
    const stayed = syncPromachosOpenPlace(
      remembered,
      code("/env/chat-1"),
      code("/env/chat-1"),
      false,
    );
    expect(stayed.places.code).toBe("/env/code-1");
    expect(stayed.open).toEqual(code("/env/chat-1"));
    const left = syncPromachosOpenPlace(stayed.places, stayed.open, null, false);
    expect(left.places.code).toBe("/env/code-1");
    expect(
      promachosViewPath({
        to: "code",
        places: left.places,
        path: "/",
        openThreadView: null,
      }),
    ).toBe("/env/code-1");

    // The same path, once classified as Promachos while that view is active, is Promachos's place.
    const settled = syncPromachosOpenPlace(
      remembered,
      code("/env/chat-1"),
      chat("/env/chat-1"),
      true,
    );
    expect(settled.places).toMatchObject({ code: "/env/code-1", promachos: "/env/chat-1" });
    // A different thread opened in Code is that view's place.
    const opened = syncPromachosOpenPlace(remembered, null, code("/env/code-2"), false);
    expect(opened.places.code).toBe("/env/code-2");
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
