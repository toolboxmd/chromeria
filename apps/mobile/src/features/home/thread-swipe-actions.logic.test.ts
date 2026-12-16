import { describe, expect, it } from "vite-plus/test";

import { shouldResetSwipeRowOnActionChange } from "./thread-swipe-actions.logic";

describe("shouldResetSwipeRowOnActionChange", () => {
  it.each([
    {
      name: "closed row does not reset when left action is absent",
      input: { openSide: null, hasLeftAction: false },
      expected: false,
    },
    {
      name: "open left tray resets when left action (Snooze) becomes unavailable",
      input: { openSide: "left" as const, hasLeftAction: false },
      expected: true,
    },
    {
      name: "open left tray stays open while left action remains available",
      input: { openSide: "left" as const, hasLeftAction: true },
      expected: false,
    },
    {
      name: "open right tray stays open when left action becomes unavailable",
      input: { openSide: "right" as const, hasLeftAction: false },
      expected: false,
    },
  ])("$name", ({ input, expected }) => {
    expect(shouldResetSwipeRowOnActionChange(input)).toBe(expected);
  });
});
