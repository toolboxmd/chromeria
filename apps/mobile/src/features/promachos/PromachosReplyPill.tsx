import type { AssistantCitation } from "@t3tools/contracts/assistantCitations";
import { assistantCitationLabel } from "@t3tools/shared/assistantCitations";
import { useGT } from "gt-react-native";
import { Pressable, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";

/** The bubble the next message replies to, shown above the composer until sent or dismissed. */
export function PromachosReplyPill(props: {
  readonly reply: AssistantCitation;
  /** Scrolls the feed to the bubble's message. */
  readonly onPress: () => void;
  readonly onDismiss: () => void;
}) {
  const gt = useGT();
  const quote = assistantCitationLabel(props.reply);
  return (
    <View className="flex-row items-center gap-2 px-4 pb-2">
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={gt`Replying to: ${{ quote }}`}
        onPress={props.onPress}
        className="min-h-8 min-w-0 flex-1 flex-row items-center gap-2 rounded-full bg-promachos-inbound px-3 active:opacity-60"
      >
        <SymbolView
          name="arrow.uturn.backward"
          size={12}
          tintColorClassName="accent-foreground-muted"
        />
        <Text className="min-w-0 flex-1 text-xs text-foreground-muted" numberOfLines={1}>
          {quote}
        </Text>
      </Pressable>
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={gt`Cancel reply`}
        onPress={props.onDismiss}
        hitSlop={10}
        className="min-h-6 min-w-6 items-center justify-center active:opacity-60"
      >
        <SymbolView name="xmark" size={14} tintColorClassName="accent-icon-muted" />
      </Pressable>
    </View>
  );
}
