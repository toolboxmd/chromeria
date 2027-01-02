/**
 * A wheel or trackpad swipe has no release and carries momentum, so it arms far out: this much
 * sideways travel past the shown trailing action, more than a sidebar row is wide.
 */
export const WHEEL_ARM_PX = 240;

const LINE_PX = 16;

interface WheelDelta {
  readonly x: number;
  readonly y: number;
  /** WheelEvent.deltaMode: pixels, lines (1) or pages (2). */
  readonly mode: number;
}

function pixels(delta: WheelDelta, pagePx: number) {
  const unit = delta.mode === 1 ? LINE_PX : delta.mode === 2 ? pagePx : 1;
  return { x: delta.x * unit, y: delta.y * unit };
}

/** How far one wheel or trackpad gesture has travelled on each axis, wherever it landed. */
export interface WheelGesture {
  readonly travelX: number;
  readonly travelY: number;
}

export const NO_WHEEL_TRAVEL: WheelGesture = { travelX: 0, travelY: 0 };

export function stepWheelGesture(
  gesture: WheelGesture,
  delta: WheelDelta,
  pagePx: number,
): WheelGesture {
  const { x, y } = pixels(delta, pagePx);
  return { travelX: gesture.travelX + Math.abs(x), travelY: gesture.travelY + Math.abs(y) };
}

/** A gesture that is mostly a vertical scroll is no swipe, however far it drifts sideways. */
export function isSidewaysGesture(gesture: WheelGesture): boolean {
  return gesture.travelX >= gesture.travelY;
}

/**
 * A wheel swipe on one row: where the row stands, and how far the swipe has pulled past its
 * trailing stop since the row last reached it. Armed at `WHEEL_ARM_PX`.
 */
export interface WheelSwipe {
  readonly position: number;
  readonly pull: number;
}

export function startWheelSwipe(scrollLeft: number): WheelSwipe {
  return { position: scrollLeft, pull: 0 };
}

/**
 * Adds one wheel event. The row scrolls no further than its trailing stop, `open`; travel
 * beyond it is the pull. Anything that moves the row off the stop ends the pull, and reaching
 * the stop again starts it from nothing.
 */
export function stepWheelSwipe(
  swipe: WheelSwipe,
  delta: WheelDelta,
  row: { readonly open: number; readonly width: number },
): WheelSwipe {
  const { x } = pixels(delta, row.width);
  const target = swipe.position + x;
  return {
    position: Math.min(row.open, Math.max(0, target)),
    // No sideways travel leaves the row where it stands, pull included.
    pull:
      x === 0
        ? swipe.pull
        : x > 0 && target > row.open
          ? Math.min(WHEEL_ARM_PX, swipe.pull + target - row.open)
          : 0,
  };
}
