import { promachosStatusText } from "@t3tools/client-runtime/promachos/status";
import { useGT, useLocale } from "gt-react-native";
import { use } from "react";
import { View, type ColorValue } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import { cn } from "../../lib/cn";
import { ShimmeringWorkContent } from "../threads/thread-work-log";
import { PromachosChatContext } from "./PromachosBubbles";

/** One line under the user's message while he works, naming his current step. */
export function PromachosStatusLine(props: {
  readonly label: string | undefined;
  readonly iconSubtleColor: ColorValue;
  /** Just before his reply: dots and "Typing…" in place of his step. */
  readonly typing?: boolean;
}) {
  const gt = useGT();
  return (
    <View className="flex-row items-center gap-2.5">
      {props.typing ? (
        <View className="flex-row items-center gap-1 px-1">
          <View className="size-1.5 rounded-full bg-foreground-tertiary opacity-40" />
          <View className="size-1.5 rounded-full bg-foreground-tertiary opacity-70" />
          <View className="size-1.5 rounded-full bg-foreground-tertiary" />
        </View>
      ) : null}
      <ShimmeringWorkContent
        className="min-w-0 flex-1"
        textClassName="text-base text-foreground-secondary"
        icon="brain"
        iconSubtleColor={props.iconSubtleColor}
        label={props.typing ? gt`Typing…` : (promachosStatusText(props.label) ?? gt`Working`)}
        showIcon={false}
      />
    </View>
  );
}

function lineTime(input: string, locale: string, today: string, yesterday: string) {
  const at = new Date(input);
  if (Number.isNaN(at.getTime())) return "";
  const time = at.toLocaleTimeString(locale, { hour: "numeric", minute: "2-digit" });
  const now = new Date();
  const dayBefore = new Date(now);
  dayBefore.setDate(now.getDate() - 1);
  if (at.toDateString() === now.toDateString()) return `${today} ${time}`;
  if (at.toDateString() === dayBefore.toDateString()) return `${yesterday} ${time}`;
  return `${at.toLocaleDateString(locale, { month: "short", day: "numeric" })} ${time}`;
}

/** A centered gray line between groups: the time they start, or an event without a message. */
export function PromachosLine(
  props:
    | { readonly kind: "time"; readonly at: string }
    | { readonly kind: "notice"; readonly label: string },
) {
  const gt = useGT();
  const locale = useLocale();
  const promachos = use(PromachosChatContext);
  return (
    <View
      // A Promachos chat spaces its rows itself; in an ordinary chat the line keeps its own room.
      className={cn("flex-row items-center justify-center", !promachos && "py-2")}
    >
      <Text numberOfLines={1} className="shrink text-sm text-foreground-tertiary">
        {props.kind === "time"
          ? lineTime(
              props.at,
              locale,
              gt({ context: "time line in a chat, before a time of day" })`Today`,
              gt({ context: "time line in a chat, before a time of day" })`Yesterday`,
            )
          : props.label}
      </Text>
    </View>
  );
}
