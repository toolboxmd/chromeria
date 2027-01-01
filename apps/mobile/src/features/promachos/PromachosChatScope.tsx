import { useAtomValue } from "@effect/atom-react";
import { useIsFocused } from "@react-navigation/native";
import type { AssistantCitation } from "@t3tools/contracts/assistantCitations";
import type { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useEffect, useMemo, type ReactNode } from "react";

import { mobilePreferencesAtom, saveMobilePreferences } from "../../state/preferences";
import { useAtomCommand } from "../../state/use-atom-command";
import { useWorkspaceTabsSelector } from "../layout/workspace/WorkspaceTabsContext";
import { PromachosChatContext } from "./PromachosChatContext";
import { PromachosQuoteThreadContext, PromachosReplyContext } from "./PromachosReplyContext";
import { usePromachosChatModels } from "./promachosHome";
import { promachosConversationMembershipAtom } from "./promachosLaunch";

/**
 * Marks a thread of the Promachos home as his chat, so its replies render as bubbles, and
 * remembers it as the conversation the Promachos tab shows while that tab opened it. Once loaded
 * settings show the thread left the home, as after another device moved it, it is forgotten.
 */
export function PromachosChatScope(props: {
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId;
  readonly threadId: ThreadId;
  readonly onReplyToBubble: ((citation: AssistantCitation) => void) | null;
  readonly children: ReactNode;
}) {
  const chat =
    usePromachosChatModels({ environmentId: props.environmentId, projectId: props.projectId }) !==
    null;
  const promachosTab =
    useWorkspaceTabsSelector((state) => state.selectedTab === "promachos") === true;
  const focused = useIsFocused();
  const remember = chat && promachosTab && focused;
  const preferences = useAtomValue(mobilePreferencesAtom);
  const saved = AsyncResult.isSuccess(preferences)
    ? preferences.value.promachosConversation
    : undefined;
  const save = useAtomCommand(saveMobilePreferences);
  const current = saved?.environmentId === props.environmentId && saved.threadId === props.threadId;
  const outside =
    useAtomValue(
      promachosConversationMembershipAtom({
        environmentId: props.environmentId,
        threadId: props.threadId,
      }),
    ) === "out";
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- persists the shown conversation so a cold start reopens it, and forgets it once it left the home
  useEffect(() => {
    if (current && outside) {
      void save({ promachosConversation: undefined });
      return;
    }
    if (!remember || current) return;
    void save({
      promachosConversation: { environmentId: props.environmentId, threadId: props.threadId },
    });
  }, [remember, current, outside, save, props.environmentId, props.threadId]);
  const quoteThread = useMemo(
    () => ({ environmentId: props.environmentId, threadId: props.threadId }),
    [props.environmentId, props.threadId],
  );
  return (
    <PromachosChatContext value={chat}>
      <PromachosQuoteThreadContext value={quoteThread}>
        <PromachosReplyContext value={props.onReplyToBubble}>
          {props.children}
        </PromachosReplyContext>
      </PromachosQuoteThreadContext>
    </PromachosChatContext>
  );
}
