import { describe, expect, it } from "vite-plus/test";

import { NO_PROMACHOS_VIEW_PLACES, switchPromachosView } from "./promachosViewSwitch";

describe("switchPromachosView", () => {
  it("returns each view to the thread last open in it", () => {
    const toPromachos = switchPromachosView({
      to: "promachos",
      places: { code: null, promachos: "/env/chat-1" },
      path: "/env/code-1",
      openThreadView: "code",
    });
    expect(toPromachos).toEqual({
      places: { code: "/env/code-1", promachos: "/env/chat-1" },
      path: "/env/chat-1",
    });

    const backToCode = switchPromachosView({
      to: "code",
      places: toPromachos.places,
      path: "/env/chat-2",
      openThreadView: "promachos",
    });
    expect(backToCode).toEqual({
      places: { code: "/env/code-1", promachos: "/env/chat-2" },
      path: "/env/code-1",
    });
  });

  it("keeps a thread that belongs to the view being entered, without remembering it for the other", () => {
    const places = { code: "/env/code-1", promachos: "/env/chat-1" };
    expect(
      switchPromachosView({
        to: "promachos",
        places,
        path: "/env/chat-9",
        openThreadView: "promachos",
      }),
    ).toEqual({ places, path: "/env/chat-9" });
  });

  it("opens the landing page in Code, and stays put in Promachos, when nothing is remembered", () => {
    expect(
      switchPromachosView({
        to: "code",
        places: NO_PROMACHOS_VIEW_PLACES,
        path: "/env/chat-1",
        openThreadView: "promachos",
      }),
    ).toEqual({ places: { code: null, promachos: "/env/chat-1" }, path: "/" });
    expect(
      switchPromachosView({
        to: "promachos",
        places: NO_PROMACHOS_VIEW_PLACES,
        path: "/pull-requests",
        openThreadView: null,
      }),
    ).toEqual({ places: { code: "/pull-requests", promachos: null }, path: "/pull-requests" });
  });
});
