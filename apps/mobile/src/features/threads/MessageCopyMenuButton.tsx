import { markdownToPlainText } from "@t3tools/shared/markdownPlainText";
import { msg, useGT, useMessages } from "gt-react-native";
import { memo, useState } from "react";
import { Pressable, type ColorValue } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import * as Dialog from "../../components/ui/Dialog";
import { Menu } from "../../components/ui/Menu";
import { useDeadlinePassed } from "../../lib/clock";
import { tryCopyTextWithHaptic } from "../../lib/copyTextWithHaptic";

const COPY_FEEDBACK_DURATION_MS = 1200;

const MESSAGE_COPY_MENU_ACTIONS = [
  { id: "copy-plain-text", title: msg("Copy as plain text"), image: "doc.plaintext" },
  {
    id: "copy-markdown",
    title: msg("Copy as Markdown"),
    image: "chevron.left.forwardslash.chevron.right",
  },
];

/** Fork: copies a message as plain text or as its Markdown (toolboxmd/chromeria#1446). */
export const MessageCopyMenuButton = memo(function MessageCopyMenuButton(props: {
  readonly text: string;
  readonly onBeforeCopy?: () => void;
  readonly tintColor?: ColorValue;
  readonly iconSize?: number;
  readonly buttonSize?: number;
}) {
  const gt = useGT();
  const m = useMessages();
  const [copiedAtMs, setCopiedAtMs] = useState<number | null>(null);
  const feedbackEnded = useDeadlinePassed(
    copiedAtMs === null ? null : copiedAtMs + COPY_FEEDBACK_DURATION_MS,
  );
  const copied = copiedAtMs !== null && !feedbackEnded;
  const label = copied ? gt`Copied` : gt`Copy message`;

  const copy = async (text: string) => {
    props.onBeforeCopy?.();
    if (!(await tryCopyTextWithHaptic(text))) {
      Dialog.alert(gt`Could not copy`, gt`Try again.`);
      return;
    }
    setCopiedAtMs(Date.now());
  };

  return (
    <Menu
      accessible
      accessibilityLabel={label}
      accessibilityRole="button"
      actions={MESSAGE_COPY_MENU_ACTIONS.map((action) => ({ ...action, title: m(action.title) }))}
      onPressAction={({ nativeEvent }) => {
        if (nativeEvent.event === "copy-plain-text") void copy(markdownToPlainText(props.text));
        else if (nativeEvent.event === "copy-markdown") void copy(props.text);
      }}
    >
      <Pressable
        accessibilityLabel={label}
        accessibilityRole="button"
        hitSlop={8}
        style={({ pressed }) => ({
          width: props.buttonSize ?? 30,
          height: props.buttonSize ?? 30,
          alignItems: "center",
          justifyContent: "center",
          borderRadius: 9,
          opacity: pressed ? 0.52 : 1,
        })}
      >
        <SymbolView
          name={
            copied
              ? { ios: "checkmark", android: "check" }
              : { ios: "doc.on.doc", android: "content_copy" }
          }
          size={props.iconSize ?? 13}
          tintColor={props.tintColor}
          tintColorClassName={props.tintColor ? undefined : "accent-foreground"}
          type="monochrome"
        />
      </Pressable>
    </Menu>
  );
});
