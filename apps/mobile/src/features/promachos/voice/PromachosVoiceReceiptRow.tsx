import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { VoiceCallReceipt } from "@t3tools/contracts/promachosVoice";
import { useGT } from "gt-react-native";
import { useState } from "react";
import { Pressable, View } from "react-native";

import { SymbolView } from "../../../components/ui/AppSymbol";
import { AppText as Text } from "../../../components/ui/AppText";
import { formatVoiceReceiptLabel } from "./promachosVoiceOptions";
import { PromachosVoiceTranscriptSheet } from "./PromachosVoiceTranscriptSheet";

export function PromachosVoiceReceiptRow(props: {
  readonly receipt: VoiceCallReceipt;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}) {
  const gt = useGT();
  const [open, setOpen] = useState(false);
  const label = formatVoiceReceiptLabel(props.receipt, gt`Voice chat`);

  return (
    <>
      <View className="min-w-0 max-w-full flex-row items-center justify-center py-1">
        <Pressable
          accessibilityRole="button"
          accessibilityLabel={label}
          onPress={() => setOpen(true)}
          className="min-w-0 max-w-full flex-row items-center gap-1.5 rounded-full px-3 py-1 active:opacity-70"
        >
          <SymbolView
            name="waveform"
            size={12}
            tintColorClassName="accent-foreground-tertiary"
            type="monochrome"
          />
          <Text
            numberOfLines={1}
            ellipsizeMode="tail"
            className="min-w-0 shrink text-xs font-t3-medium text-foreground-tertiary"
          >
            {label}
          </Text>
          <SymbolView
            name="chevron.right"
            size={11}
            tintColorClassName="accent-foreground-tertiary"
            type="monochrome"
          />
        </Pressable>
      </View>

      <PromachosVoiceTranscriptSheet
        visible={open}
        environmentId={props.environmentId}
        threadId={props.threadId}
        receipt={props.receipt}
        onClose={() => setOpen(false)}
      />
    </>
  );
}
