import { describe, expect, it } from "vite-plus/test";

import { DEFAULT_THREAD_ROW_PERMISSIONS } from "../../state/thread-row-permissions";
import { promachosConversationSwipes } from "./promachosSwipe";

describe("promachosConversationSwipes", () => {
  it.each([
    // The host has not answered the session lookup: offline, reconnecting, or just opened.
    { name: "unanswered session", permissions: DEFAULT_THREAD_ROW_PERMISSIONS, expected: true },
    { name: "environment not listed yet", permissions: undefined, expected: true },
    {
      name: "operate scope granted",
      permissions: { ...DEFAULT_THREAD_ROW_PERMISSIONS, canOperateThread: true, triageOnly: false },
      expected: true,
    },
    {
      name: "host answered without the scope",
      permissions: { ...DEFAULT_THREAD_ROW_PERMISSIONS, triageOnly: false },
      expected: false,
    },
  ])("$name", ({ permissions, expected }) => {
    expect(promachosConversationSwipes({ permissions, supported: true })).toBe(expected);
  });

  it("waits for the server's config", () => {
    expect(
      promachosConversationSwipes({
        permissions: DEFAULT_THREAD_ROW_PERMISSIONS,
        supported: false,
      }),
    ).toBe(false);
  });
});
