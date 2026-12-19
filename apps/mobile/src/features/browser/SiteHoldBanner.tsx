import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { PreviewAdjustInput, PreviewSessionSnapshot } from "@t3tools/contracts/preview";
import { msg, useGT, useMessages } from "gt-react-native";
import { View } from "react-native";

import { Button } from "../../components/ui/Button";
import * as Dialog from "../../components/ui/Dialog";
import { Notice } from "../../components/ui/Notice";
import { previewEnvironment, useThreadServerBrowserTabs } from "../../state/preview";
import { useAtomCommand } from "../../state/use-atom-command";

/** Agents stopped on this site; the person passes its check in this tab, then says so. */
export function SiteHoldBanner({
  environmentId,
  tab,
  onOpen,
}: {
  readonly environmentId: EnvironmentId;
  readonly tab: PreviewSessionSnapshot;
  /** Set where the tab is not already in view, such as the chat. */
  readonly onOpen?: () => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const adjust = useAtomCommand(previewEnvironment.adjust, "browser tab change");
  const hold = tab.siteHold;
  if (!hold) return null;
  const done = async () => {
    const input: PreviewAdjustInput = {
      threadId: tab.threadId as PreviewAdjustInput["threadId"],
      tabId: tab.tabId,
      clear: "siteHold",
    };
    const result = await adjust({ environmentId, input });
    if (result._tag === "Failure") Dialog.alert(m(msg("Could not change this browser tab")));
  };
  return (
    <View className="gap-2 px-3 py-2">
      <Notice
        icon="exclamationmark.triangle"
        message={
          hold.kind === "challenge"
            ? gt`${{ site: hold.site }} asks for a human check. Agents stopped acting on this site. Take control, pass the check, release control, then tell the agent to continue.`
            : gt`${{ site: hold.site }} blocked this browser. Agents stopped acting on this site.`
        }
      />
      <View className="flex-row flex-wrap gap-2">
        {onOpen ? <Button size="compact" label={gt`Open tab`} onPress={onOpen} /> : null}
        <Button
          size="compact"
          tone={onOpen ? "primary" : "secondary"}
          label={
            hold.kind === "challenge"
              ? gt({ context: "finished a site check" })`Done`
              : gt`Clear hold`
          }
          onPress={() => void done()}
        />
      </View>
    </View>
  );
}

/** The thread's Site holds in its chat, so a waiting check is seen without opening the browser. */
export function SiteHoldChatCards(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  /** Whether the environment serves browser tabs. */
  readonly enabled: boolean;
  readonly onOpen: (tabId: string) => void;
}) {
  const { tabs } = useThreadServerBrowserTabs(props);
  return tabs.map((tab) =>
    tab.siteHold ? (
      <SiteHoldBanner
        key={tab.tabId}
        environmentId={props.environmentId}
        tab={tab}
        onOpen={() => props.onOpen(tab.tabId)}
      />
    ) : null,
  );
}
