/** How far a full swipe shifts the message rows, which is also the width of the time gutter. */
export const PROMACHOS_REVEAL_WIDTH = 72;
/** The share of a drag past the gutter that still moves the rows. */
const OVERDRAG_RESISTANCE = 0.2;

/** The rows' horizontal offset for a pan's `translationX`: leftward only, resisting past the gutter. */
export function promachosRevealOffset(translationX: number): number {
  "worklet";
  if (translationX >= 0) return 0;
  const drag = -translationX;
  if (drag <= PROMACHOS_REVEAL_WIDTH) return -drag;
  return -(PROMACHOS_REVEAL_WIDTH + (drag - PROMACHOS_REVEAL_WIDTH) * OVERDRAG_RESISTANCE);
}

/**
 * A message's time of day in the feed's own format. The feed formatter drops the date for a
 * message sent "today", so the message's own instant stands in for now.
 */
export function promachosRevealTime(
  formatMessageTime: (input: string, nowMs?: number) => string,
  createdAt: string,
): string {
  return formatMessageTime(createdAt, Date.parse(createdAt));
}

/**
 * Where the time gutter sits so it is on the physical right, the side a left swipe opens. React
 * Native mirrors `left`/`right` when it swaps them in a right-to-left layout, and always mirrors
 * flex alignment there, while the rows' `translateX` stays physical.
 */
export function promachosRevealGutterPlacement(layout: {
  readonly isRTL: boolean;
  readonly swapsLeftAndRight: boolean;
}) {
  const edge = layout.isRTL && layout.swapsLeftAndRight ? "left" : "right";
  return {
    [edge]: -PROMACHOS_REVEAL_WIDTH,
    alignItems: layout.isRTL ? "flex-start" : "flex-end",
  } as const;
}
