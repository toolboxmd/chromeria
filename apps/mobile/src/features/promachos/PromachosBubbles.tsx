import { createContext, useMemo, type ReactNode } from "react";
import { View } from "react-native";

import { PromachosBubbleReplySwipe } from "./PromachosBubbleReplySwipe";
import { promachosBubbleFragments } from "./promachosBubbleFragments";

/** Whether the thread on screen is a Promachos chat, whose replies render as bubbles. */
export const PromachosChatContext = createContext(false);

/**
 * One assistant reply as Promachos bubbles; `renderText` renders each bubble's Markdown, and a
 * right swipe on a bubble calls `onReply` with that bubble's Markdown and the Markdown before it.
 */
export function PromachosBubbles(props: {
  readonly markdown: string;
  readonly renderText: (markdown: string) => ReactNode;
  readonly onReply?: ((markdown: string, markdownBefore: string) => void) | undefined;
}) {
  const { onReply } = props;
  const fragments = useMemo(() => promachosBubbleFragments(props.markdown), [props.markdown]);
  return (
    <View className="items-start gap-2">
      {fragments.map((fragment) =>
        fragment.kind === "break" ? (
          <View key={fragment.offset} className="my-2 h-px self-stretch bg-separator" />
        ) : fragment.kind === "outside" ? (
          <View key={fragment.offset} className="self-stretch">
            {props.renderText(fragment.markdown)}
          </View>
        ) : (
          <PromachosBubbleReplySwipe
            key={fragment.offset}
            className={
              fragment.card
                ? "min-w-0 max-w-[82%]"
                : "min-w-0 max-w-[82%] rounded-[18px] bg-promachos-inbound px-3.5 py-2.5"
            }
            onReply={
              onReply
                ? () => onReply(fragment.markdown, props.markdown.slice(0, fragment.offset))
                : undefined
            }
          >
            {props.renderText(fragment.markdown)}
          </PromachosBubbleReplySwipe>
        ),
      )}
    </View>
  );
}
