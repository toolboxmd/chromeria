import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import { useState } from "react";

import type { ThreadRouteTarget } from "../../threadRoutes";

const targetKey = (target: ThreadRouteTarget | null) =>
  target === null
    ? null
    : target.kind === "server"
      ? scopedThreadKey(target.threadRef)
      : target.draftId;

/**
 * The open thread as the Code sidebar sees it. Hidden behind Promachos mode it keeps the thread
 * it last showed, so the conversations opened there never scroll it or open its shelves. When it
 * returns on another thread, `returnedInPlace` says the user did not go looking for that thread,
 * so the list stays where it was instead of scrolling to it.
 */
export function useRouteTargetWhileShown(
  target: ThreadRouteTarget | null,
  hidden: boolean,
): { readonly target: ThreadRouteTarget | null; readonly returnedInPlace: boolean } {
  const [state, setState] = useState({
    shown: target,
    wasHidden: hidden,
    inPlaceKey: null as string | null,
  });
  if (hidden) {
    if (!state.wasHidden) setState({ ...state, wasHidden: true });
    return { target: state.shown, returnedInPlace: false };
  }
  const key = targetKey(target);
  const changed = targetKey(state.shown) !== key;
  const inPlaceKey = state.wasHidden ? (changed ? key : null) : changed ? null : state.inPlaceKey;
  if (state.wasHidden || changed) setState({ shown: target, wasHidden: false, inPlaceKey });
  return { target, returnedInPlace: inPlaceKey !== null && inPlaceKey === key };
}
