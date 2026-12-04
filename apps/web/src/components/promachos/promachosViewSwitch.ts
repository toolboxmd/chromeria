/**
 * The thread last open in each of the two views, so switching views returns to it. The Code
 * sidebar never sees a Promachos thread as the open route, which keeps its scroll and its
 * shelves where they were.
 */
export type PromachosView = "code" | "promachos";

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
