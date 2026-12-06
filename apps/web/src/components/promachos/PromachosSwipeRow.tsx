import { createElement } from "react";
import type { MouseEvent, ReactNode, TouchEvent, UIEvent, WheelEvent } from "react";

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
 * A list row that swipes sideways as a row in Messages or Mail does, with one action behind each
 * edge. It is a real horizontal scroller with snap points: the trackpad, touch and momentum are the
 * browser's own, vertical scrolling passes through to the list, and the desktop back/forward swipe
 * leaves it alone because that swipe ignores horizontal scrollers.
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
      className:
        "flex snap-x snap-mandatory overflow-x-auto overflow-y-hidden overscroll-x-contain [scrollbar-width:none] [&::-webkit-scrollbar]:hidden",
    },
    leading ? <SwipeAction action={leading} snap="snap-start" /> : null,
    <div className="w-full min-w-0 shrink-0 snap-start">{children}</div>,
    trailing ? <SwipeAction action={trailing} snap="snap-end" /> : null,
  );
}
