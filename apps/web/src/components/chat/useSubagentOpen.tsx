import { use, useState } from "react";
import { useNavigate } from "@tanstack/react-router";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { OrchestrationV2Subagent } from "@t3tools/contracts/orchestrationV2";
import { resolveSubagentOpen } from "@t3tools/client-runtime/state/remote-tasks";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
import {
  subagentChildTarget,
  type SubagentChildTarget,
} from "@t3tools/client-runtime/state/thread-relationships";
import { SideThreadsOpenContext } from "../../hooks/useSideThreadTrigger";
import { openLinkedThreadRead } from "../../lib/sideChatPane";
import { useConnectedEnvironmentIds } from "../../state/environments";
import { RemoteTaskViewer } from "./RemoteTaskViewer";

export function useSubagentOpen(
  parentRef: ScopedThreadRef | null,
  agent: Pick<
    OrchestrationV2Subagent,
    "id" | "threadId" | "title" | "result" | "childThreadId" | "remoteChild"
  > | null,
  onOpenThread: (threadId: ThreadId, environmentId?: EnvironmentId) => void,
  fallback: SubagentChildTarget | null = null,
) {
  const [viewing, setViewing] = useState(false);
  const navigate = useNavigate();
  const connectedEnvironmentIds = useConnectedEnvironmentIds();
  const route = resolveSubagentOpen(
    agent === null ? fallback : subagentChildTarget(agent),
    agent?.remoteChild,
    parentRef?.environmentId,
    (id) => connectedEnvironmentIds.includes(id),
  );
  // Read-only timelines (guest page, linked pane) cannot open another thread.
  const canOpen = use(SideThreadsOpenContext) && route !== null;
  const openWithIntent = (intent: SideThreadOpenIntent) => {
    if (route?.kind === "direct") {
      if (route.target.environmentId === null) onOpenThread(route.target.threadId);
      else onOpenThread(route.target.threadId, route.target.environmentId);
    } else if (route?.kind === "source") {
      setViewing(true);
    } else if (route?.kind === "linked" && parentRef !== null) {
      openLinkedThreadRead({
        panelRef: parentRef,
        target: { ...route.target, title: agent?.title ?? null },
        intent,
        navigate,
      });
    }
  };
  return {
    canOpen,
    /** Whether a click opens the read-only view, which can open in the side panel. */
    readOnly: route?.kind === "linked",
    source: route?.kind === "source",
    open: () => openWithIntent("primary"),
    openWithIntent,
    viewer:
      viewing && agent !== null && parentRef !== null ? (
        <RemoteTaskViewer
          environmentId={parentRef.environmentId}
          task={agent}
          onClose={() => setViewing(false)}
        />
      ) : null,
  };
}
