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
