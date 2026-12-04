/**
 * The thread last open in each of the two views, so switching views returns to it. The Code
 * sidebar never sees a Promachos thread as the open route, which keeps its scroll and its
 * shelves where they were.
 */
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { AnyRouter } from "@tanstack/react-router";

import {
  buildDraftThreadRouteParams,
  buildThreadRouteParams,
  type ThreadRouteTarget,
} from "../../threadRoutes";

export type PromachosView = "code" | "promachos";

export const threadRouteTargetKey = (target: ThreadRouteTarget | null): string | null =>
  target === null
    ? null
    : target.kind === "server"
      ? scopedThreadKey(target.threadRef)
      : target.draftId;

/**
 * A thread's own path. Built from the route's thread, not read from the location, which the
 * router commits before its matches: the two can name different threads for a moment.
 */
export function threadRouteTargetHref(router: AnyRouter, target: ThreadRouteTarget): string {
  return target.kind === "server"
    ? router.buildLocation({
        to: "/$environmentId/$threadId",
        params: buildThreadRouteParams(target.threadRef),
      }).href
    : router.buildLocation({
        to: "/draft/$draftId",
        params: buildDraftThreadRouteParams(target.draftId),
      }).href;
}

export interface PromachosViewPlaces {
  readonly code: string | null;
  readonly promachos: string | null;
}

export const NO_PROMACHOS_VIEW_PLACES: PromachosViewPlaces = { code: null, promachos: null };

/**
 * Remembers an open thread or draft as the place of the view it belongs to. It is recorded as
 * threads open, not at the switch, so a thread opened from the other view (a link, the Code
 * sidebar's Promachos shelf) still counts as the last one open in its own view.
 */
export function recordPromachosPlace(
  places: PromachosViewPlaces,
  view: PromachosView,
  path: string,
): PromachosViewPlaces {
  return places[view] === path ? places : { ...places, [view]: path };
}

/**
 * The page to show after switching to `to`. `openThreadView` is the view the open thread or
 * draft belongs to, null when the page is not a thread.
 */
export function promachosViewPath(input: {
  readonly to: PromachosView;
  readonly places: PromachosViewPlaces;
  readonly path: string;
  readonly openThreadView: PromachosView | null;
}): string {
  const { to, places, path, openThreadView } = input;
  // A thread of the view being entered goes along.
  if (openThreadView === to) return path;
  // With nothing remembered, Code opens its landing page rather than a Promachos thread.
  return places[to] ?? (to === "code" ? "/" : path);
}

/** What the Code sidebar treats as the open thread, kept by the app shell across view switches. */
export interface CodeSidebarRouteState<T> {
  /** The thread the Code sidebar last followed. */
  readonly shown: T | null;
  /** Whether the Code sidebar has followed the route in this window before. */
  readonly followedBefore: boolean;
  /** The thread a switch put back; the list stays where it was instead of scrolling to it. */
  readonly restoredKey: string | null;
}

/**
 * The Code sidebar follows the route only while Code is the view and no switch to it is still
 * navigating (`frozen`), so a Promachos conversation is never its open thread. `restoring` says
 * the route just moved because a switch put Code's remembered thread back: that thread is not
 * scrolled to, unlike one the user opened, and unlike the first thread a new sidebar shows.
 */
export function followCodeSidebarRoute<T>(
  state: CodeSidebarRouteState<T>,
  input: {
    readonly target: T | null;
    readonly keyOf: (target: T | null) => string | null;
    readonly frozen: boolean;
    readonly restoring: boolean;
  },
): {
  readonly state: CodeSidebarRouteState<T>;
  readonly target: T | null;
  readonly restoredInPlace: boolean;
} {
  if (input.frozen) return { state, target: state.shown, restoredInPlace: false };
  const key = input.keyOf(input.target);
  const moved = input.keyOf(state.shown) !== key;
  const next =
    moved || !state.followedBefore
      ? {
          shown: input.target,
          followedBefore: true,
          restoredKey: moved && input.restoring && state.followedBefore ? key : null,
        }
      : state;
  return {
    state: next,
    target: input.target,
    restoredInPlace: next.restoredKey !== null && next.restoredKey === key,
  };
}
