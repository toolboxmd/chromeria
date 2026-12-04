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
 * The open thread as the Code sidebar last saw it while shown. Hidden behind Promachos mode it
 * keeps that thread, so the conversations opened there never scroll it or open its shelves.
 */
export function useRouteTargetWhileShown(
  target: ThreadRouteTarget | null,
  hidden: boolean,
): ThreadRouteTarget | null {
  const [shown, setShown] = useState(target);
  if (!hidden && targetKey(shown) !== targetKey(target)) setShown(target);
  return hidden ? shown : target;
}
