import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { PreviewSessionSnapshot } from "@t3tools/contracts/preview";
import { useGT, useMessages } from "gt-react";

import { toastManager } from "~/components/ui/toast";
import {
  setActivePreviewTab,
  updatePreviewServerSnapshot,
  useThreadPreviewState,
} from "~/previewStateStore";
import { useRightPanelStore } from "~/rightPanelStore";
import { previewEnvironment } from "~/state/preview";
import { useAtomCommand } from "~/state/use-atom-command";

import { dockFloatingPreviewInPanel } from "./agentOpenedPreviews";
import { SiteHoldBanner } from "./SiteHoldBanner";

/** The thread's Site holds in its chat, so a waiting check is seen without opening the browser. */
export function SiteHoldChatCards({ threadRef }: { readonly threadRef: ScopedThreadRef | null }) {
  // The cards read the thread ref in their handlers, so they mount only with one.
  return threadRef ? <ThreadSiteHoldCards threadRef={threadRef} /> : null;
}

function ThreadSiteHoldCards({ threadRef }: { readonly threadRef: ScopedThreadRef }) {
  const gt = useGT();
  const m = useMessages();
  const sessions = useThreadPreviewState(threadRef).sessions;
  const adjust = useAtomCommand(previewEnvironment.adjust, "browser tab change");
  const held = Object.values(sessions).filter((tab) => tab.siteHold !== undefined);
  if (held.length === 0) return null;

  const open = (tab: PreviewSessionSnapshot) => {
    useRightPanelStore.getState().openBrowser(threadRef, tab.tabId);
    setActivePreviewTab(threadRef, tab.tabId);
    dockFloatingPreviewInPanel(threadRef);
  };
  const done = async (tab: PreviewSessionSnapshot) => {
    const result = await adjust({
      environmentId: threadRef.environmentId,
      input: { threadId: threadRef.threadId, tabId: tab.tabId, clear: "siteHold" },
    });
    if (result._tag === "Failure") {
      toastManager.add({
        type: "error",
        title: gt`Unable to change the browser tab`,
        description:
          thrownErrorMessage(squashAtomCommandFailure(result), m) ?? gt`An error occurred.`,
      });
      return;
    }
    updatePreviewServerSnapshot(threadRef, result.value);
  };

  return held.map((tab) =>
    tab.siteHold ? (
      <SiteHoldBanner
        key={tab.tabId}
        hold={tab.siteHold}
        className="mb-2"
        onOpen={() => open(tab)}
        onDone={() => void done(tab)}
      />
    ) : null,
  );
}
