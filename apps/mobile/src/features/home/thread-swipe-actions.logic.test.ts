import { describe, expect, it } from "vite-plus/test";

import { shouldResetSwipeRowOnActionChange } from "./thread-swipe-actions.logic";

describe("shouldResetSwipeRowOnActionChange", () => {
  it.each([
    {
      name: "closed row does not reset when left action vanishes",
      input: {
        openSide: null,
        hasLeftAction: false,
        prevHasSecondaryAction: false,
        hasSecondaryAction: false,
        enabled: true,
      },
      expected: false,
    },
    {
      name: "open left tray resets when left action (Snooze) becomes unavailable",
      input: {
        openSide: "left" as const,
        hasLeftAction: false,
        prevHasSecondaryAction: false,
        hasSecondaryAction: false,
        enabled: true,
      },
      expected: true,
    },
    {
      name: "open left tray stays open while left action remains available",
      input: {
        openSide: "left" as const,
        hasLeftAction: true,
        prevHasSecondaryAction: false,
        hasSecondaryAction: false,
        enabled: true,
      },
      expected: false,
    },
    {
      name: "open right tray stays open when left action vanishes on the other side",
      input: {
        openSide: "right" as const,
        hasLeftAction: false,
        prevHasSecondaryAction: false,
        hasSecondaryAction: false,
        enabled: true,
      },
      expected: false,
    },
    {
      name: "open right tray resets when its secondary action vanishes",
      input: {
        openSide: "right" as const,
        hasLeftAction: false,
        prevHasSecondaryAction: true,
        hasSecondaryAction: false,
        enabled: true,
      },
      expected: true,
    },
    {
      name: "open right tray stays open when its secondary action remains present",
      input: {
        openSide: "right" as const,
        hasLeftAction: false,
        prevHasSecondaryAction: true,
        hasSecondaryAction: true,
        enabled: true,
      },
      expected: false,
    },
    {
      name: "any open tray resets when swiping is disabled",
      input: {
        openSide: "left" as const,
        hasLeftAction: true,
        prevHasSecondaryAction: false,
        hasSecondaryAction: false,
        enabled: false,
      },
      expected: true,
    },
  ])("$name", ({ input, expected }) => {
    expect(shouldResetSwipeRowOnActionChange(input)).toBe(expected);
  });
});
