import { createContext, useMemo, type ReactNode } from "react";
import { View } from "react-native";

import { promachosBubbleFragments } from "./promachosBubbleFragments";

/** Whether the thread on screen is a Promachos chat, whose replies render as bubbles. */
export const PromachosChatContext = createContext(false);

/** The one gap of a Promachos chat: under every row, and between the bubbles of one reply. */
export const PROMACHOS_ROW_GAP = 8;

/**
 * Owns the spacing of Promachos chat rows: the same gap between the rows it holds and under the
 * last one. A child that renders nothing takes no gap, so an empty group has no height.
 */
export function PromachosFeedRow(props: { readonly children: ReactNode }) {
  return (
    <View style={{ gap: PROMACHOS_ROW_GAP }}>
      {props.children}
      <View />
    </View>
  );
}

/**
 * The class of a feed row that ordinary chats share: `outer`, its own spacing to the next row,
 * applies only outside a Promachos chat, where `PromachosFeedRow` spaces the rows instead.
 */
export function feedRowClassName(promachos: boolean, outer: string, rest: string): string {
  return promachos ? rest : rest === "" ? outer : `${outer} ${rest}`;
}

/** One assistant reply as Promachos bubbles; `renderText` renders each bubble's Markdown. */
export function PromachosBubbles(props: {
  readonly markdown: string;
  readonly renderText: (markdown: string) => ReactNode;
}) {
  const fragments = useMemo(() => promachosBubbleFragments(props.markdown), [props.markdown]);
  return (
    <View className="items-start" style={{ gap: PROMACHOS_ROW_GAP }}>
      {fragments.map((fragment) =>
        fragment.kind === "break" ? (
          <View key={fragment.offset} className="my-2 h-px self-stretch bg-separator" />
        ) : (
          <View
            key={fragment.offset}
            className={
              fragment.kind === "outside"
                ? "self-stretch"
                : fragment.card
                  ? "min-w-0 max-w-[82%]"
                  : "min-w-0 max-w-[82%] rounded-[18px] bg-promachos-inbound px-3.5 py-2.5"
            }
          >
            {props.renderText(fragment.markdown)}
          </View>
        ),
      )}
    </View>
  );
}
