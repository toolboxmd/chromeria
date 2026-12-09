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

export interface PromachosSwipeAction {
  readonly label: string;
  readonly icon: ReactNode;
  readonly tone: "primary" | "secondary";
  readonly onAct: (button: HTMLButtonElement) => void;
}

const ACTION_WIDTH_PX = 64;

// One row is open at a time, as in Messages: opening another, or pressing anywhere else, closes it.
let openRow: HTMLElement | null = null;

const restLeft = (row: HTMLElement) => Number(row.dataset.restLeft);

// A row scrolling back to rest still reads as open on the way; it must not count as the open row
// then, or it would close the row whose opening closed it. The user's own swipe ends that.
const closingRows = new WeakSet<HTMLElement>();

function closeRow(row: HTMLElement) {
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

// A mouse has no sideways scroll, so a press dragged sideways moves the row as a finger would.
const DRAG_START_PX = 6;
let drag: {
  readonly row: HTMLElement;
  readonly pointerId: number;
  readonly startX: number;
  readonly startY: number;
  readonly startLeft: number;
  moved: boolean;
} | null = null;
// The click that ends a drag belongs to the drag, not to the conversation under it.
let draggedRow: HTMLElement | null = null;

function startDrag(event: ReactPointerEvent<HTMLElement>) {
  draggedRow = null;
  if (drag !== null) endDrag();
  if (event.pointerType !== "mouse" || event.button !== 0) return;
  drag = {
    row: event.currentTarget,
    pointerId: event.pointerId,
    startX: event.clientX,
    startY: event.clientY,
    startLeft: event.currentTarget.scrollLeft,
    moved: false,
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
  row.scrollLeft = drag.startLeft - dx;
}

function endDrag(event?: PointerEvent) {
  window.removeEventListener("pointerup", endDrag, true);
  window.removeEventListener("pointercancel", endDrag, true);
  if (drag === null) return;
  const { row, moved, pointerId } = drag;
  drag = null;
  if (!moved) return;
  // Only a release is followed by a click to swallow; a cancelled press is not.
  draggedRow = event?.type === "pointerup" ? row : null;
  if (row.hasPointerCapture(pointerId)) row.releasePointerCapture(pointerId);
  const rest = restLeft(row);
  const max = row.scrollWidth - row.clientWidth;
  const half = ACTION_WIDTH_PX / 2;
  const target = row.scrollLeft > rest + half ? max : row.scrollLeft < rest - half ? 0 : rest;
  row.style.scrollSnapType = "";
  row.style.userSelect = "";
  row.scrollTo({ left: target, behavior: "smooth" });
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
  if (draggedRow !== event.currentTarget) return;
  draggedRow = null;
  // Enter on the row's link is a click with no pointer behind it.
  if (event.detail === 0) return;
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
        closingRows.delete(this);
        if (openRow === this) forgetOpenRow();
      }
    },
  );
}

function SwipeAction({ action, snap }: { action: PromachosSwipeAction; snap: string }) {
  return (
    <div
      className={cn("flex shrink-0 items-center justify-center", snap)}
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
          "inline-flex size-10 cursor-pointer items-center justify-center rounded-full focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring [&_svg]:size-4.5",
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
 * A list row that swipes sideways as in Messages or Mail, one action behind each edge. It is a
 * real horizontal scroller with snap points, so trackpad, touch and momentum are the browser's
 * own and the desktop history swipe (which ignores horizontal scrollers) leaves it alone. A
 * mouse has no sideways scroll, so it drags the row.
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
      onScroll: (event: UIEvent<HTMLElement>) => trackOpenRow(event.currentTarget),
      onWheel: (event: WheelEvent<HTMLElement>) => {
        if (event.deltaX !== 0) closingRows.delete(event.currentTarget);
      },
      onTouchStart: (event: TouchEvent<HTMLElement>) => closingRows.delete(event.currentTarget),
      onPointerDown: startDrag,
      onPointerMove: moveDrag,
      onDragStart: keepSidewaysDrag,
      onClickCapture: swallowDragClick,
      className:
        "flex snap-x snap-mandatory overflow-x-auto overflow-y-hidden overscroll-x-contain [scrollbar-width:none] [&::-webkit-scrollbar]:hidden",
    },
    leading ? <SwipeAction action={leading} snap="snap-start" /> : null,
    <div className="w-full min-w-0 shrink-0 snap-start">{children}</div>,
    trailing ? <SwipeAction action={trailing} snap="snap-end" /> : null,
  );
}
