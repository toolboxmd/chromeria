import { describe, expect, it } from "vite-plus/test";

import {
  isSidewaysGesture,
  NO_WHEEL_TRAVEL,
  startWheelSwipe,
  stepWheelGesture,
  stepWheelSwipe,
  WHEEL_ARM_PX,
} from "./promachosSwipeWheel";

// A row at rest past its leading action: rest 64, the trailing action shown at 128.
const row = { open: 128, width: 240 };
const PIXEL = 0;
const LINE = 1;
const PAGE = 2;

// The pull a row would show: its own, unless the gesture as a whole is a vertical scroll.
function pullAfter(
  deltas: ReadonlyArray<readonly [x: number, y: number, mode?: number]>,
  from = 64,
) {
  let swipe = startWheelSwipe(from);
  let gesture = NO_WHEEL_TRAVEL;
  for (const [x, y, mode = PIXEL] of deltas) {
    swipe = stepWheelSwipe(swipe, { x, y, mode }, row);
    gesture = stepWheelGesture(gesture, { x, y, mode }, row.width);
  }
  return isSidewaysGesture(gesture) ? swipe.pull : 0;
}

describe("wheel swipe over a Promachos row", () => {
  // `pull` is null where only arming matters; armed means the pull reached WHEEL_ARM_PX.
  it.each([
    { name: "a short swipe", deltas: [[100, 0]], armed: false, pull: null },
    { name: "a modest swipe", deltas: [[150, 0]], armed: false, pull: null },
    {
      name: "a long swipe",
      deltas: [
        [150, 0],
        [150, 6],
        [150, 0],
      ],
      armed: true,
      pull: null,
    },
    {
      name: "three plain steps",
      deltas: [
        [150, 0],
        [150, 0],
        [150, 0],
      ],
      armed: true,
      pull: null,
    },
    // An event with no sideways travel leaves the row at its stop, so the pull stays.
    {
      name: "armed, then a still event",
      deltas: [
        [150, 0],
        [150, 0],
        [150, 0],
        [0, 0],
      ],
      armed: true,
      pull: null,
    },
    {
      name: "armed, then a slight vertical nudge",
      deltas: [
        [150, 0],
        [150, 0],
        [150, 0],
        [0, 2],
      ],
      armed: true,
      pull: null,
    },
    {
      name: "one long step, then a vertical nudge",
      deltas: [
        [400, 0],
        [0, 1],
      ],
      armed: true,
      pull: null,
    },
    {
      name: "far and back",
      deltas: [
        [200, 0],
        [200, 0],
        [-250, 0],
        [5, 0],
      ],
      armed: false,
      pull: null,
    },
    // The row cannot scroll past its stop, and a pull lasts only while it stands there.
    {
      name: "past the stop and back",
      deltas: [
        [400, 0],
        [400, 0],
        [-300, 0],
      ],
      armed: false,
      pull: 0,
    },
    {
      name: "past the stop, a little back",
      deltas: [
        [800, 0],
        [-150, 0],
      ],
      armed: false,
      pull: 0,
    },
    {
      name: "past the stop, back to the leading action",
      deltas: [
        [800, 0],
        [-500, 0],
      ],
      armed: false,
      pull: 0,
    },
    // Coming back to the stop starts the pull over; the swipe before does not count again.
    {
      name: "past the stop, back and forth",
      deltas: [
        [800, 0],
        [-150, 0],
        [150, 0],
      ],
      armed: false,
      pull: null,
    },
    {
      name: "twice past the stop with a way back between",
      deltas: [
        [400, 0],
        [400, 0],
        [-300, 0],
        [300, 0],
      ],
      armed: false,
      pull: null,
    },
    {
      name: "a vertical scroll that drifts",
      deltas: [
        [100, 240],
        [100, 240],
        [100, 240],
        [100, 240],
      ],
      armed: false,
      pull: 0,
    },
    // The vertical events that begin a swipe count against it, on a row already at its stop too.
    {
      name: "a vertical scroll turning sideways late",
      deltas: [
        [0, 400],
        [125, 80],
        [125, 80],
      ],
      from: 128,
      armed: false,
      pull: 0,
    },
    { name: "a wheel that reports lines", deltas: [[20, 0, LINE]], armed: true, pull: null },
    { name: "a wheel that reports pages", deltas: [[2, 0, PAGE]], armed: true, pull: null },
  ] as const)("$name", ({ deltas, armed, pull, ...at }) => {
    const reached = pullAfter(deltas, "from" in at ? at.from : undefined);
    expect(reached >= WHEEL_ARM_PX).toBe(armed);
    if (pull !== null) expect(reached).toBe(pull);
  });
});
