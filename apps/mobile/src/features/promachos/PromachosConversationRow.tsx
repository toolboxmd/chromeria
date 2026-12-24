import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { msg, useGT, useLocale, useMessages, type Msg } from "gt-react-native";
import { Pressable, View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import {
  resolveThreadListRowStatus,
  threadHasUnseenCompletion,
  type ThreadListStatus,
} from "@t3tools/client-runtime/state/thread-list";

// Where the conversation stands, for rows that quote no message.
const PREVIEW: Record<ThreadListStatus, string | Msg> = {
  connecting: msg({ context: "connection status" })`Connecting`,
  reconnecting: msg({ context: "connection status" })`Reconnecting`,
  offline: msg({ context: "connection status" })`Offline`,
  approval: msg({ context: "Promachos conversation preview" })`Needs your approval`,
  input: msg({ context: "Promachos conversation preview" })`Waiting for your answer`,
  action: msg({ context: "Promachos conversation preview" })`Needs you to act`,
  request: msg({ context: "Promachos conversation preview" })`A request is waiting`,
  preparing: msg({ context: "Promachos conversation preview" })`Working…`,
  working: msg({ context: "Promachos conversation preview" })`Working…`,
  waiting: msg({ context: "Promachos conversation preview" })`Waiting`,
  failed: msg({ context: "Promachos conversation preview" })`Something went wrong`,
  limited: msg({ context: "Promachos conversation preview" })`Reached a usage limit`,
  ready: msg({ context: "Promachos conversation preview" })`Replied`,
};

/** Today's time of day, or the date for an older conversation. */
function rowTime(input: string, nowMs: number, locale: string) {
  const at = new Date(input);
  if (Number.isNaN(at.getTime())) return "";
  return at.toDateString() === new Date(nowMs).toDateString()
    ? at.toLocaleTimeString(locale, { hour: "numeric", minute: "2-digit" })
    : at.toLocaleDateString(locale, { month: "short", day: "numeric" });
}

/** One conversation in the Promachos list: title, time, where it stands, unread dot. */
export function PromachosConversationRow(props: {
  readonly thread: EnvironmentThreadShell;
  readonly nowMs: number;
  readonly onPress: () => void;
}) {
  const m = useMessages();
  const gt = useGT();
  const locale = useLocale();
  const status = resolveThreadListRowStatus(props.thread);
  const unread =
    status !== "ready" ? status !== "working" : threadHasUnseenCompletion(props.thread);
  // While he works or something needs the user, the row says so instead of quoting.
  const latest = status === "ready" ? props.thread.source.latestVisibleMessage : null;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={props.thread.title}
      className="h-20 flex-row items-center px-4 active:opacity-60"
      onPress={props.onPress}
    >
      <View className="min-w-0 flex-1 gap-0.5">
        <View className="flex-row items-baseline gap-2">
          <Text numberOfLines={1} className="min-w-0 flex-1 font-t3-medium text-xl text-foreground">
            {props.thread.title}
          </Text>
          <Text className="text-sm text-foreground-tertiary">
            {rowTime(
              props.thread.latestUserMessageAt ?? props.thread.updatedAt,
              props.nowMs,
              locale,
            )}
          </Text>
        </View>
        <View className="flex-row items-center gap-2">
          <Text numberOfLines={1} className="min-w-0 flex-1 text-base text-foreground-secondary">
            {latest === null
              ? m(PREVIEW[status])
              : latest.noReply
                ? m(msg("No reply"))
                : latest.role === "user"
                  ? gt({
                      context: "Promachos conversation preview of the user's own message",
                    })`You: ${{ text: latest.text }}`
                  : latest.text}
          </Text>
          {unread ? <View className="size-2.5 rounded-full bg-primary" /> : null}
        </View>
      </View>
    </Pressable>
  );
}
