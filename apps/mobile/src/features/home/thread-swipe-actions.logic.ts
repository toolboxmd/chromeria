export type SwipeOpenSide = "left" | "right" | null;

/**
 * Whether an open swipe row must close and reset because the optional left tray became
 * unavailable (for example, Snooze disappearing on an active row when a pending approval arrives).
 * The right tray always keeps its primary action, so losing a secondary action there does not
 * leave a blank tray.
 */
export function shouldResetSwipeRowOnActionChange(input: {
  readonly openSide: SwipeOpenSide;
  readonly hasLeftAction: boolean;
}): boolean {
  return input.openSide === "left" && !input.hasLeftAction;
}
