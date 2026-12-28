import { describe, expect, it } from "vite-plus/test";

import { DEFAULT_THREAD_ROW_PERMISSIONS } from "../../state/thread-row-permissions";
import {
  promachosConversationSwipeResetKey,
  promachosConversationSwipes,
  resolvePromachosSwipeSides,
  shouldResetPromachosSwipesOnFocusChange,
} from "./promachosSwipe";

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

describe("promachosConversationSwipeResetKey", () => {
  it("changes when resetGeneration increments or the group changes", () => {
    const base = {
      environmentId: "env-1",
      threadId: "thread-1",
      group: "active" as const,
      resetGeneration: 0,
    };
    expect(promachosConversationSwipeResetKey(base)).not.toBe(
      promachosConversationSwipeResetKey({ ...base, resetGeneration: 1 }),
    );
    expect(promachosConversationSwipeResetKey(base)).not.toBe(
      promachosConversationSwipeResetKey({ ...base, group: "settled" }),
    );
  });
});

describe("shouldResetPromachosSwipesOnFocusChange", () => {
  it("resets on leaving or returning to the list, and stays stable otherwise", () => {
    expect(shouldResetPromachosSwipesOnFocusChange(true, false)).toBe(true);
    expect(shouldResetPromachosSwipesOnFocusChange(false, true)).toBe(true);
    expect(shouldResetPromachosSwipesOnFocusChange(true, true)).toBe(false);
    expect(shouldResetPromachosSwipesOnFocusChange(false, false)).toBe(false);
  });
});

describe("resolvePromachosSwipeSides", () => {
  it.each([
    {
      name: "active snoozable row maps right swipe to Snooze and left swipe to Settle",
      input: { group: "active" as const, snoozable: true },
      expected: { left: "snooze", right: "settle" },
    },
    {
      name: "active non-snoozable row (e.g. pending approval) drops left tray and keeps Settle on right",
      input: { group: "active" as const, snoozable: false },
      expected: { left: null, right: "settle" },
    },
    {
      name: "snoozed row drops left tray and maps left swipe to Wake",
      input: { group: "snoozed" as const, snoozable: false },
      expected: { left: null, right: "unsnooze" },
    },
    {
      name: "settled row drops left tray and maps left swipe to Un-settle",
      input: { group: "settled" as const, snoozable: false },
      expected: { left: null, right: "unsettle" },
    },
  ])("$name", ({ input, expected }) => {
    expect(resolvePromachosSwipeSides(input)).toEqual(expected);
  });
});
