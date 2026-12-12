/**
 * The thread last open in each of the two views, so switching views returns to it. The Code
 * sidebar never sees a Promachos thread as the open route, which keeps its scroll and its
 * shelves where they were.
 */
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import { promachosMembership } from "@t3tools/client-runtime/promachos/conversations";
import type { AnyRouter } from "@tanstack/react-router";

import {
  buildDraftThreadRouteParams,
  buildThreadRouteParams,
  type ThreadRouteTarget,
} from "../../threadRoutes";

export type PromachosView = "code" | "promachos";

/**
 * Which view an open thread belongs to. Null while membership is unknown: a cached "no" on any
 * connected environment can hide a home another device chose, and leaving the page would never
 * correct a Code place recorded from that. "in" and "out" are the two views.
 */
export function promachosOpenPlaceView(
  input: Parameters<typeof promachosMembership>[0],
): PromachosView | null {
  const membership = promachosMembership(input);
  if (membership === "unknown") return null;
  return membership === "in" ? "promachos" : "code";
}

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
  /** Whether Code's place was open while Code was the view, so its sidebar has shown it. */
  readonly codeShownInCode: boolean;
}

export const NO_PROMACHOS_VIEW_PLACES: PromachosViewPlaces = {
  code: null,
  promachos: null,
  codeShownInCode: false,
};

/**
 * Remembers an open thread or draft as the place of the view it belongs to. It is recorded as
 * threads open, not at the switch, so a thread opened from the other view still counts. A thread
 * first taken for the other view (its home was not known yet) stops being that view's place.
 */
export function recordPromachosPlace(
  places: PromachosViewPlaces,
  open: { readonly view: PromachosView; readonly path: string },
  promachosMode: boolean,
): PromachosViewPlaces {
  const other = open.view === "code" ? "promachos" : "code";
  return {
    ...places,
    [open.view]: open.path,
    [other]: places[other] === open.path ? null : places[other],
    codeShownInCode: open.view === "code" ? !promachosMode : places.codeShownInCode,
  };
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
  /** The thread a switch put back; the list stays where it was instead of scrolling to it. */
  readonly restoredKey: string | null;
}

/**
 * The Code sidebar follows the route only while Code is the view and no switch to it is still
 * navigating (`frozen`), so a Promachos conversation is never its open thread. `restoring` says the
 * route arrived at a thread a switch put back that this sidebar already showed: it is not scrolled to.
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
  const next =
    input.keyOf(state.shown) === key
      ? state
      : { shown: input.target, restoredKey: input.restoring ? key : null };
  return {
    state: next,
    target: input.target,
    restoredInPlace: next.restoredKey !== null && next.restoredKey === key,
  };
}
