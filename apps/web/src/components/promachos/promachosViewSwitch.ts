/**
 * Where each of the two views was left, so switching views returns to it. The Code sidebar never
 * sees a Promachos thread as the open route, which keeps its scroll and its shelves where they were.
 */
import * as Schema from "effect/Schema";

export type PromachosView = "code" | "promachos";

export const PromachosViewPlaces = Schema.Struct({
  code: Schema.NullOr(Schema.String),
  promachos: Schema.NullOr(Schema.String),
});
export type PromachosViewPlaces = typeof PromachosViewPlaces.Type;

export const NO_PROMACHOS_VIEW_PLACES: PromachosViewPlaces = { code: null, promachos: null };

/**
 * The page to show after switching to `to`, and the places to remember. `openThreadView` is the
 * view the open thread or draft belongs to, null when the page is not a thread.
 */
export function switchPromachosView(input: {
  readonly to: PromachosView;
  readonly places: PromachosViewPlaces;
  readonly path: string;
  readonly openThreadView: PromachosView | null;
}): { readonly places: PromachosViewPlaces; readonly path: string } {
  const { to, places, path, openThreadView } = input;
  // A thread of the view being entered goes along; it was never the other view's place.
  if (openThreadView === to) return { places, path };
  const from: PromachosView = to === "code" ? "promachos" : "code";
  return {
    places: { ...places, [from]: path },
    // With nothing remembered, Code opens its landing page rather than a Promachos thread.
    path: places[to] ?? (to === "code" ? "/" : path),
  };
}
