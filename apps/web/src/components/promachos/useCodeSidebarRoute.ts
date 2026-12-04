import { useRouter } from "@tanstack/react-router";
import { useEffect, useState } from "react";

import { useShownThreadRouteTarget } from "../../hooks/useShownThreadRouteTarget";
import type { ThreadRouteTarget } from "../../threadRoutes";
import { settleCodeSwitch, usePendingCodeSwitch } from "./promachosMode";
import {
  followCodeSidebarRoute,
  threadRouteTargetHref,
  threadRouteTargetKey,
  type CodeSidebarRouteState,
} from "./promachosViewSwitch";

/**
 * The open thread as the Code sidebar sees it, held by the app shell so a sidebar mounted in the
 * middle of a switch gets it too. See `followCodeSidebarRoute`.
 */
export function useCodeSidebarRoute(promachosMode: boolean): {
  readonly target: ThreadRouteTarget | null;
  readonly restoredInPlace: boolean;
} {
  const target = useShownThreadRouteTarget().shownTarget;
  const key = threadRouteTargetKey(target);
  const pending = usePendingCodeSwitch();
  const router = useRouter();
  // A switch to Code holds the sidebar until the route leaves the thread it started on.
  const switching = pending !== null && pending.fromKey === key;
  const frozen = promachosMode || switching;
  const [state, setState] = useState<CodeSidebarRouteState<ThreadRouteTarget>>(() => ({
    shown: frozen ? null : target,
    seenKeys: new Set(frozen || key === null ? [] : [key]),
    restoredKey: null,
  }));
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- clears the pending switch in module state once the route has moved, so the same thread opened later is followed
  useEffect(() => {
    if (pending !== null && !switching) settleCodeSwitch(pending);
  }, [pending, switching]);
  const followed = followCodeSidebarRoute(state, {
    target,
    keyOf: threadRouteTargetKey,
    frozen,
    restoring:
      pending !== null &&
      target !== null &&
      threadRouteTargetHref(router, target) === pending.toHref,
  });
  if (followed.state !== state) setState(followed.state);
  return { target: followed.target, restoredInPlace: followed.restoredInPlace };
}
