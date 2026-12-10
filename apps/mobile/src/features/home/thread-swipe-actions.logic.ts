export type SwipeOpenSide = "left" | "right" | null;

/**
 * Whether an open swipe row must close and reset because its exposed tray lost an action
 * (for example, Snooze becoming unavailable on an active row when a pending approval arrives)
 * or because swiping was disabled while open.
 */
export function shouldResetSwipeRowOnActionChange(input: {
  readonly openSide: SwipeOpenSide;
  readonly hasLeftAction: boolean;
  readonly prevHasSecondaryAction: boolean;
  readonly hasSecondaryAction: boolean;
  readonly enabled: boolean;
}): boolean {
  if (input.openSide === null) return false;
  if (!input.enabled) return true;
  if (input.openSide === "left") return !input.hasLeftAction;
  return input.prevHasSecondaryAction && !input.hasSecondaryAction;
}
