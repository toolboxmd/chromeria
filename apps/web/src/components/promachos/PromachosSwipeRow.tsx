import { createElement } from "react";
import type {
  DragEvent,
  MouseEvent,
  PointerEvent as ReactPointerEvent,
  ReactNode,
  TouchEvent,
  UIEvent,
  WheelEvent,
} from "react";

import { observeResize } from "~/lib/observeResize";
import { cn } from "~/lib/utils";

import {
  isSidewaysGesture,
  NO_WHEEL_TRAVEL,
  startWheelSwipe,
  stepWheelGesture,
  stepWheelSwipe,
  WHEEL_ARM_PX,
  type WheelGesture,
  type WheelSwipe,
} from "./promachosSwipeWheel";

export interface PromachosSwipeAction {
  readonly label: string;
  readonly icon: ReactNode;
  readonly tone: "primary" | "secondary";
  readonly onAct: (button: HTMLButtonElement) => void;
}

const ACTION_WIDTH_PX = 64;
// How far past the shown trailing action a mouse drag must pull before letting go runs the
// action instead of only showing it, and where the pull stops growing.
const FULL_SWIPE_ARM_PX = 80;
const FULL_SWIPE_MAX_PX = 120;
// With no wheel input for this long, the swipe is over and the row decides.
const WHEEL_QUIET_MS = 180;

// One row is open at a time, as in Messages: opening another, or pressing anywhere else, closes it.
let openRow: HTMLElement | null = null;

const restLeft = (row: HTMLElement) => Number(row.dataset.restLeft);

// A row scrolling back to rest still reads as open on the way; it must not count as the open row
// then, or it would close the row whose opening closed it. The user's own swipe ends that.
const closingRows = new WeakSet<HTMLElement>();

function closeRow(row: HTMLElement) {
  // A row being closed has nothing left to decide, by wheel or by drag.
  if (wheelSwipe?.row === row) endWheelSwipe("cut");
  if (drag?.row === row) endDrag();
  closingRows.add(row);
  row.scrollTo({ left: restLeft(row), behavior: "smooth" });
}

function closeOnOutsidePress(event: PointerEvent) {
  if (openRow === null) return;
  if (event.target instanceof Node && openRow.contains(event.target)) return;
  // A row that left the list while open (it was settled or snoozed) fires no closing scroll.
  if (openRow.isConnected) closeRow(openRow);
  else forgetOpenRow();
}

function forgetOpenRow() {
  openRow = null;
  window.removeEventListener("pointerdown", closeOnOutsidePress, true);
}

// What a full swipe runs: the row's trailing action, which can change with every render.
const fullSwipeActs = new WeakMap<HTMLElement, () => void>();

function bindFullSwipe(trailing: PromachosSwipeAction | null) {
  return (row: HTMLElement | null) => {
    if (row === null) return;
    if (trailing === null) {
      // The actions are gone: a swipe under way has nothing to run.
      fullSwipeActs.delete(row);
      dropSwipes(row);
      return;
    }
    fullSwipeActs.set(row, () => {
      const button = row.querySelector<HTMLButtonElement>("[data-promachos-trailing] button");
      if (button) trailing.onAct(button);
    });
  };
}

// A row that leaves, or loses its actions, takes its unfinished swipes with it.
function dropSwipes(row: HTMLElement) {
  if (wheelGesture?.origin === row) wheelGesture.origin = null;
  if (wheelSwipe?.row === row) endWheelSwipe("cut");
  if (drag?.row === row) endDrag();
}

// The row's content and its trailing action follow the pull; the action lights up once letting
// go would run it.
function showPull(row: HTMLElement, pull: number) {
  const shown = pull > 0 ? `${pull}px` : "";
  if (row.style.getPropertyValue("--promachos-pull") === shown) return;
  if (pull > 0) row.style.setProperty("--promachos-pull", shown);
  else row.style.removeProperty("--promachos-pull");
  const content = row.querySelector<HTMLElement>("[data-promachos-content]");
  if (content) content.style.transform = pull > 0 ? `translateX(${-pull}px)` : "";
  row.toggleAttribute("data-armed", pull >= FULL_SWIPE_ARM_PX);
}

function trackOpenRow(row: HTMLElement) {
  const open = Math.abs(row.scrollLeft - restLeft(row)) > 1;
  if (closingRows.has(row)) {
    if (open) return;
    closingRows.delete(row);
    if (openRow === row) forgetOpenRow();
    return;
  }
  if (open && openRow !== row) {
    if (openRow?.isConnected) closeRow(openRow);
    else window.addEventListener("pointerdown", closeOnOutsidePress, true);
    openRow = row;
  } else if (!open && openRow === row) {
    forgetOpenRow();
  }
}

// The wheel or trackpad gesture under way anywhere in the window: its travel on each axis, and
// the swipe row its first event landed on, if any. Wheel events closer together than the quiet
// time are one gesture; a press ends it.
interface TrackedWheelGesture {
  origin: Element | null;
  travel: WheelGesture;
  lastAt: number;
}
let wheelGesture: TrackedWheelGesture | null = null;

function trackWheelGesture(event: globalThis.WheelEvent) {
  const begins = wheelGesture === null || event.timeStamp - wheelGesture.lastAt > WHEEL_QUIET_MS;
  // A wheel event that is not part of the pending swipe calls it off: one that lands outside
  // its row, or one that begins a new gesture.
  if (
    wheelSwipe !== null &&
    (begins || !(event.target instanceof Node && wheelSwipe.row.contains(event.target)))
  ) {
    endWheelSwipe("cut");
  }
  if (wheelGesture === null || begins) {
    const target = event.target instanceof Element ? event.target : null;
    wheelGesture = {
      origin: target?.closest("[data-promachos-swipe-row]") ?? null,
      travel: NO_WHEEL_TRAVEL,
      lastAt: event.timeStamp,
    };
  }
  wheelGesture.lastAt = event.timeStamp;
  wheelGesture.travel = stepWheelGesture(
    wheelGesture.travel,
    { x: event.deltaX, y: event.deltaY, mode: event.deltaMode },
    window.innerWidth,
  );
}

function endWheelGesture() {
  wheelGesture = null;
}

// One listener each for the whole window, ahead of every row: a gesture counts from its first
// event, wherever that lands.
if (typeof window !== "undefined") {
  window.addEventListener("wheel", trackWheelGesture, { capture: true, passive: true });
  window.addEventListener("pointerdown", endWheelGesture, { capture: true, passive: true });
}

// The wheel swipe pending on a row, from its first sideways event to the quiet after its last.
interface PendingWheelSwipe {
  readonly row: HTMLElement;
  readonly gesture: TrackedWheelGesture;
  state: WheelSwipe;
  timer: number;
  /** Times the decision waited for the row's own scroll to arrive at its stop. */
  waits: number;
}
let wheelSwipe: PendingWheelSwipe | null = null;
// The browser eases a wheel scroll, so the row can still be on its way when the input goes quiet.
const WHEEL_ARRIVE_MS = 60;
const WHEEL_ARRIVE_WAITS = 5;

const openLeft = (row: HTMLElement) => restLeft(row) + ACTION_WIDTH_PX;

// The pull of the pending swipe; none while its gesture is mostly a vertical scroll.
const wheelPull = (swipe: PendingWheelSwipe) =>
  isSidewaysGesture(swipe.gesture.travel) ? swipe.state.pull : 0;

// The quiet timer decides on what the last input left, and only once. Anything else that ends
// the swipe (a press anywhere, a close, another row, the row leaving) only clears it.
function endWheelSwipe(cut?: "cut") {
  if (wheelSwipe === null) return;
  const { row, timer } = wheelSwipe;
  const armed = wheelPull(wheelSwipe) >= WHEEL_ARM_PX;
  // Armed, but the row is not at its trailing stop yet: give its scroll a moment to get there.
  if (
    cut === undefined &&
    armed &&
    row.scrollLeft < openLeft(row) - 1 &&
    wheelSwipe.waits < WHEEL_ARRIVE_WAITS
  ) {
    wheelSwipe.waits += 1;
    wheelSwipe.timer = window.setTimeout(endWheelSwipe, WHEEL_ARRIVE_MS);
    return;
  }
  wheelSwipe = null;
  window.clearTimeout(timer);
  window.removeEventListener("pointerdown", cutWheelSwipe, true);
  row.removeAttribute("data-wheel-swipe");
  showPull(row, 0);
  const act = fullSwipeActs.get(row);
  if (cut !== undefined || act === undefined || !row.isConnected) return;
  // The action runs only for a row that really stands at its trailing stop.
  if (!armed || row.scrollLeft < openLeft(row) - 1) return;
  act();
  closeRow(row);
}

function cutWheelSwipe() {
  endWheelSwipe("cut");
}

function trackScroll(event: UIEvent<HTMLElement>) {
  trackOpenRow(event.currentTarget);
  if (wheelSwipe?.row === event.currentTarget) paintWheelPull();
}

function trackWheel(event: WheelEvent<HTMLElement>) {
  const row = event.currentTarget;
  if (event.deltaX !== 0) closingRows.delete(row);
  if (!fullSwipeActs.has(row) || drag !== null) return;
  // Only the row a gesture began on can be pulled by it. A row that a scroll of the list
  // brings under the pointer still opens and closes, but shows no pull and runs nothing.
  if (wheelGesture === null || wheelGesture.origin !== row) return;
  if (wheelSwipe !== null && wheelSwipe.row !== row) endWheelSwipe("cut");
  if (wheelSwipe === null) {
    // A vertical scroll over the row starts no swipe; its travel is in the gesture already.
    if (event.deltaX === 0) return;
    wheelSwipe = {
      row,
      gesture: wheelGesture,
      state: startWheelSwipe(row.scrollLeft),
      timer: 0,
      waits: 0,
    };
    row.setAttribute("data-wheel-swipe", "");
    window.addEventListener("pointerdown", cutWheelSwipe, true);
  }
  window.clearTimeout(wheelSwipe.timer);
  wheelSwipe.timer = window.setTimeout(endWheelSwipe, WHEEL_QUIET_MS);
  wheelSwipe.waits = 0;
  wheelSwipe.state = stepWheelSwipe(
    wheelSwipe.state,
    { x: event.deltaX, y: event.deltaY, mode: event.deltaMode },
    { open: openLeft(row), width: row.clientWidth },
  );
  paintWheelPull();
}

// The cue shows only on a row that really stands at its trailing stop: the browser eases the
// scroll there, so the swipe can be ahead of the row. Scaled to arm exactly where the wheel does.
function paintWheelPull() {
  if (wheelSwipe === null) return;
  const { row } = wheelSwipe;
  const atStop = row.scrollLeft >= openLeft(row) - 1;
  showPull(row, atStop ? wheelPull(wheelSwipe) * (FULL_SWIPE_ARM_PX / WHEEL_ARM_PX) : 0);
}

// A mouse has no sideways scroll, so a press dragged sideways moves the row as a finger would.
const DRAG_START_PX = 6;
let drag: {
  readonly row: HTMLElement;
  readonly pointerId: number;
  readonly startX: number;
  readonly startY: number;
  readonly startLeft: number;
  moved: boolean;
  /** How far the drag has pulled past the shown trailing action. */
  pull: number;
} | null = null;
// The click that ends a drag belongs to the drag, not to the conversation under it. The mark
// is the dragging pointer's own: only its next press, or the click itself, takes it away.
let dragged: { readonly row: HTMLElement; readonly pointerId: number } | null = null;

// The mark lasts until its pointer has come up and the click that follows has passed, so it
// cannot sit on the row and swallow some later click.
function expireDragged(event: PointerEvent) {
  const mark = dragged;
  if (mark !== null && event.pointerId !== mark.pointerId) return;
  window.removeEventListener("pointerup", expireDragged, true);
  window.removeEventListener("pointercancel", expireDragged, true);
  if (mark === null) return;
  window.setTimeout(() => {
    if (dragged === mark) dragged = null;
  }, 0);
}

function startDrag(event: ReactPointerEvent<HTMLElement>) {
  // Another pointer pressing the row leaves the mouse's drag alone.
  if (drag !== null && event.pointerId !== drag.pointerId) return;
  if (dragged?.pointerId === event.pointerId) dragged = null;
  endWheelSwipe("cut");
  if (drag !== null) endDrag();
  if (event.pointerType !== "mouse" || event.button !== 0) return;
  drag = {
    row: event.currentTarget,
    pointerId: event.pointerId,
    startX: event.clientX,
    startY: event.clientY,
    startLeft: event.currentTarget.scrollLeft,
    moved: false,
    pull: 0,
  };
  // The release can land anywhere, the row included once it holds the capture.
  window.addEventListener("pointerup", endDrag, true);
  window.addEventListener("pointercancel", endDrag, true);
}

function moveDrag(event: ReactPointerEvent<HTMLElement>) {
  if (drag === null || drag.pointerId !== event.pointerId || drag.row !== event.currentTarget) {
    return;
  }
  // A release this window never saw (over another window) leaves no button held.
  if ((event.buttons & 1) === 0) return endDrag();
  const { row } = drag;
  const dx = event.clientX - drag.startX;
  if (!drag.moved) {
    if (Math.abs(dx) < DRAG_START_PX) return;
    drag.moved = true;
    closingRows.delete(row);
    // Snap points would pull every step of the drag to an edge.
    row.style.scrollSnapType = "none";
    row.style.userSelect = "none";
    row.setPointerCapture(event.pointerId);
  }
  const left = drag.startLeft - dx;
  row.scrollLeft = left;
  // The scroller stops at the shown action; a drag that goes on pulls past it.
  const open = restLeft(row) + ACTION_WIDTH_PX;
  drag.pull = fullSwipeActs.has(row) ? Math.min(FULL_SWIPE_MAX_PX, Math.max(0, left - open)) : 0;
  showPull(row, drag.pull);
}

function endDrag(event?: PointerEvent) {
  // Another pointer coming up or being cancelled is not this drag's release.
  if (event !== undefined && drag !== null && event.pointerId !== drag.pointerId) return;
  window.removeEventListener("pointerup", endDrag, true);
  window.removeEventListener("pointercancel", endDrag, true);
  if (drag === null) return;
  const { row, moved, pointerId, pull } = drag;
  drag = null;
  if (!moved) return;
  // The mouse coming up after a drag clicks, also when the drag was ended early by the row
  // being closed; only a press the browser cancelled has no click to swallow.
  dragged = event?.type === "pointercancel" ? null : { row, pointerId };
  if (dragged !== null) {
    // Ended early, the pointer is still down; ended by its release, this is that release.
    if (event?.type === "pointerup") expireDragged(event);
    else {
      window.addEventListener("pointerup", expireDragged, true);
      window.addEventListener("pointercancel", expireDragged, true);
    }
  }
  if (row.hasPointerCapture(pointerId)) row.releasePointerCapture(pointerId);
  const rest = restLeft(row);
  const act = fullSwipeActs.get(row);
  const half = ACTION_WIDTH_PX / 2;
  const open = act === undefined ? rest : rest + ACTION_WIDTH_PX;
  const target = row.scrollLeft > rest + half ? open : row.scrollLeft < rest - half ? 0 : rest;
  row.style.scrollSnapType = "";
  row.style.userSelect = "";
  showPull(row, 0);
  // Only the release of an armed drag runs the action; nothing after it can.
  if (
    event?.type === "pointerup" &&
    pull >= FULL_SWIPE_ARM_PX &&
    act !== undefined &&
    row.isConnected
  ) {
    act();
    closeRow(row);
  } else {
    row.scrollTo({ left: target, behavior: "smooth" });
  }
}

// The browser would take a pressed move over the row's link as a link drag and cancel the
// pointer. A sideways one is the swipe; one that starts up or down still drags the link out.
function keepSidewaysDrag(event: DragEvent<HTMLElement>) {
  if (drag === null || drag.row !== event.currentTarget) return;
  const dx = Math.abs(event.clientX - drag.startX);
  const dy = Math.abs(event.clientY - drag.startY);
  if (dx >= dy) event.preventDefault();
  else endDrag();
}

function swallowDragClick(event: MouseEvent<HTMLElement>) {
  if (dragged?.row !== event.currentTarget) return;
  // Enter on the row's link is a click with no pointer behind it, and a click from another
  // pointer is not the drag's: both go through and leave the mark for the click it is for.
  if (event.detail === 0) return;
  const { pointerId } = event.nativeEvent as PointerEvent;
  if (pointerId !== undefined && pointerId !== dragged.pointerId) return;
  dragged = null;
  event.preventDefault();
  event.stopPropagation();
}

const ROW_TAG = "promachos-swipe-row";

// React reorders a list by re-inserting its rows, and a re-inserted scroller is back at offset 0,
// its leading action. Only the element itself hears each insertion, so the row rests itself.
if (typeof customElements !== "undefined" && customElements.get(ROW_TAG) === undefined) {
  customElements.define(
    ROW_TAG,
    class extends HTMLElement {
      #stopWaiting: (() => void) | undefined;

      connectedCallback() {
        // After the commit that inserted it, so a reorder lays out once and not once per row.
        queueMicrotask(() => {
          if (!this.isConnected) return;
          this.#stopWaiting?.();
          if (this.getClientRects().length > 0) {
            this.scrollLeft = restLeft(this);
            return;
          }
          // A row inserted hidden (the closed narrow sheet) cannot scroll yet, so it waits for a box.
          this.#stopWaiting = observeResize(this, () => {
            if (this.getClientRects().length === 0) return;
            this.#stopWaiting?.();
            this.scrollLeft = restLeft(this);
          });
        });
      }

      // A row that leaves while open (settled, snoozed, hidden behind the other view) is forgotten.
      disconnectedCallback() {
        this.#stopWaiting?.();
        dropSwipes(this);
        closingRows.delete(this);
        if (openRow === this) forgetOpenRow();
      }
    },
  );
}

function SwipeAction({
  action,
  snap,
  trailing = false,
}: {
  action: PromachosSwipeAction;
  snap: string;
  trailing?: boolean;
}) {
  return (
    <div
      {...(trailing ? { "data-promachos-trailing": "" } : {})}
      // The trailing action grows from the row's edge into the room a pull opens.
      className={cn(
        "flex shrink-0 items-center",
        trailing ? "justify-end pr-3" : "justify-center",
        snap,
      )}
      style={{ width: ACTION_WIDTH_PX }}
    >
      <button
        type="button"
        // The row's menu is the keyboard path, so the list keeps one tab stop per row.
        tabIndex={-1}
        aria-label={action.label}
        onClick={(event: MouseEvent<HTMLButtonElement>) => {
          const row = event.currentTarget.closest<HTMLElement>("[data-promachos-swipe-row]");
          action.onAct(event.currentTarget);
          if (row) closeRow(row);
        }}
        className={cn(
          "inline-flex h-10 shrink-0 cursor-pointer items-center justify-center rounded-full focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring [&_svg]:size-4.5",
          trailing
            ? "w-[calc(2.5rem+var(--promachos-pull,0px))] group-data-[armed]/swipe:ring-2 group-data-[armed]/swipe:ring-ring"
            : "w-10",
          action.tone === "primary"
            ? "bg-primary text-primary-foreground hover:bg-primary/90"
            : "border bg-secondary text-secondary-foreground hover:bg-accent",
        )}
      >
        {action.icon}
      </button>
    </div>
  );
}

/**
 * A list row that swipes sideways as in Messages or Mail, one action behind each edge: a real
 * scroller with snap points, which the desktop history swipe leaves alone. A mouse, having no
 * sideways scroll, drags it. Pulling well past the trailing action and letting go runs it.
 */
export function PromachosSwipeRow({
  leading,
  trailing,
  children,
}: {
  leading: PromachosSwipeAction | null;
  trailing: PromachosSwipeAction | null;
  children: ReactNode;
}) {
  if (leading === null && trailing === null) return children;
  return createElement(
    ROW_TAG,
    {
      // The rest position depends on the leading action, so a row that gains or loses it starts over.
      key: leading === null ? "trailing" : "leading",
      "data-promachos-swipe-row": "",
      "data-rest-left": leading === null ? 0 : ACTION_WIDTH_PX,
      ref: bindFullSwipe(trailing),
      onScroll: trackScroll,
      onWheel: trackWheel,
      onTouchStart: (event: TouchEvent<HTMLElement>) => closingRows.delete(event.currentTarget),
      onPointerDown: startDrag,
      onPointerMove: moveDrag,
      onDragStart: keepSidewaysDrag,
      onClickCapture: swallowDragClick,
      className:
        "group/swipe flex snap-x snap-mandatory overflow-x-auto overflow-y-hidden overscroll-x-contain [scrollbar-width:none] [&::-webkit-scrollbar]:hidden",
    },
    leading ? <SwipeAction action={leading} snap="snap-start" /> : null,
    <div className="w-full min-w-0 shrink-0 snap-start">
      {/* The pull shifts this box, not the snap target around it, which must stay put. */}
      <div data-promachos-content="">{children}</div>
    </div>,
    trailing ? <SwipeAction action={trailing} snap="snap-end" trailing /> : null,
  );
}
