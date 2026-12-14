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
  /** Whether Code's place was open while Code was the view, so its sidebar has shown it. */
  readonly codeShownInCode: boolean;
}

export const NO_PROMACHOS_VIEW_PLACES: PromachosViewPlaces = {
  code: null,
  promachos: null,
  codeShownInCode: false,
};

/**
 * Remembers the open thread as the place of the view that is active. A thread opened in the
 * other view is not that view's place, including while its home is still unknown.
 */
export function recordPromachosPlace(
  places: PromachosViewPlaces,
  open: { readonly view: PromachosView; readonly path: string },
  promachosMode: boolean,
): PromachosViewPlaces {
  const active: PromachosView = promachosMode ? "promachos" : "code";
  if (open.view !== active) {
    // The same Code thread, opened again from Promachos, was not shown in the Code sidebar.
    if (open.view === "code" && places.code === open.path) {
      return { ...places, codeShownInCode: false };
    }
    return places;
  }
  const other: PromachosView = active === "code" ? "promachos" : "code";
  return {
    ...places,
    [active]: open.path,
    [other]: places[other] === open.path ? null : places[other],
    codeShownInCode: active === "code" ? true : places.codeShownInCode,
  };
}

/**
 * Records `next` only when the open thread changes. Switching views under the same thread
 * does not store it, so a loading misread cannot become Code's place on the way to Code.
 */
export function syncPromachosOpenPlace(
  places: PromachosViewPlaces,
  open: { readonly view: PromachosView; readonly path: string } | null,
  next: { readonly view: PromachosView; readonly path: string } | null,
  promachosMode: boolean,
): {
  readonly places: PromachosViewPlaces;
  readonly open: { readonly view: PromachosView; readonly path: string } | null;
} {
  if (next !== null && (open === null || open.view !== next.view || open.path !== next.path)) {
    return { places: recordPromachosPlace(places, next, promachosMode), open: next };
  }
  return { places, open: next };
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
