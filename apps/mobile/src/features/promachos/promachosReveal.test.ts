import { createMessageTimeFormatter } from "@t3tools/shared/messageTimestamp";
import { describe, expect, it } from "vite-plus/test";

import {
  PROMACHOS_REVEAL_WIDTH,
  promachosRevealGutterPlacement,
  promachosRevealOffset,
  promachosRevealTime,
} from "./promachosReveal";

describe("promachosRevealOffset", () => {
  it("follows a leftward drag and ignores a rightward one", () => {
    expect(promachosRevealOffset(0)).toBe(0);
    expect(promachosRevealOffset(40)).toBe(0);
    expect(promachosRevealOffset(-30)).toBe(-30);
    expect(promachosRevealOffset(-PROMACHOS_REVEAL_WIDTH)).toBe(-PROMACHOS_REVEAL_WIDTH);
  });

  it("resists a drag past the gutter without stopping or jumping", () => {
    const atCap = promachosRevealOffset(-PROMACHOS_REVEAL_WIDTH);
    const justPast = promachosRevealOffset(-PROMACHOS_REVEAL_WIDTH - 1);
    const farPast = promachosRevealOffset(-PROMACHOS_REVEAL_WIDTH - 100);
    expect(atCap - justPast).toBeGreaterThan(0);
    expect(atCap - justPast).toBeLessThan(1);
    expect(farPast).toBeLessThan(justPast);
    expect(farPast).toBeGreaterThan(-PROMACHOS_REVEAL_WIDTH - 100);
  });
});

describe("promachosRevealTime", () => {
  // Long before "now", so the feed formatter alone would lead with the date.
  const createdAt = new Date(2020, 2, 5, 13, 4).toISOString();

  it("shows only the time of day, in the 12 or 24 hour clock the feed uses", () => {
    expect(promachosRevealTime(createMessageTimeFormatter(false, "en-US"), createdAt)).toMatch(
      /^1:04\sPM$/,
    );
    expect(promachosRevealTime(createMessageTimeFormatter(true, "en-US"), createdAt)).toBe("13:04");
  });

  it("is empty for an unreadable time", () => {
    expect(promachosRevealTime(createMessageTimeFormatter(true, "en-US"), "nope")).toBe("");
  });
});

describe("promachosRevealGutterPlacement", () => {
  it("keeps the gutter on the physical right, its text against the outer edge", () => {
    expect(promachosRevealGutterPlacement({ isRTL: false, swapsLeftAndRight: true })).toEqual({
      right: -PROMACHOS_REVEAL_WIDTH,
      alignItems: "flex-end",
    });
    // Mirrored: `left` lands on the physical right, and so does `flex-start`.
    expect(promachosRevealGutterPlacement({ isRTL: true, swapsLeftAndRight: true })).toEqual({
      left: -PROMACHOS_REVEAL_WIDTH,
      alignItems: "flex-start",
    });
    // Right-to-left without the swap: `right` stays physical, flex alignment still mirrors.
    expect(promachosRevealGutterPlacement({ isRTL: true, swapsLeftAndRight: false })).toEqual({
      right: -PROMACHOS_REVEAL_WIDTH,
      alignItems: "flex-start",
    });
  });
});
