import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  PromachosVoiceCallTranscript,
  VoiceCallReceipt,
} from "@t3tools/contracts/promachosVoice";
import { useGT } from "gt-react-native";
import { useEffect, useState } from "react";
import { Modal, Pressable, ScrollView, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { AppActivityIndicator } from "../../../components/ui/AppActivityIndicator";
import { SymbolView } from "../../../components/ui/AppSymbol";
import { AppText as Text } from "../../../components/ui/AppText";
import { Button } from "../../../components/ui/Button";
import { cn } from "../../../lib/cn";
import { fetchPromachosVoiceCallTranscript } from "./promachosVoiceClient";
import { formatVoiceCallDuration, formatVoiceReceiptTitle } from "./promachosVoiceOptions";

export function PromachosVoiceTranscriptSheet(props: {
  readonly visible: boolean;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly receipt: VoiceCallReceipt;
  readonly onClose: () => void;
}) {
  const gt = useGT();
  const insets = useSafeAreaInsets();
  const [reloadCount, setReloadCount] = useState(0);
  const requestKey = `${props.environmentId}:${props.threadId}:${props.receipt.callId}:${reloadCount}`;
  const [loadedState, setLoadedState] = useState<
    | {
        readonly key: string;
        readonly kind: "loaded";
        readonly transcript: PromachosVoiceCallTranscript;
      }
    | { readonly key: string; readonly kind: "error"; readonly message: string | null }
    | null
  >(null);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- loads voice call transcript on demand when the sheet opens
  useEffect(() => {
    if (!props.visible) return;
    let cancelled = false;
    void fetchPromachosVoiceCallTranscript(props.environmentId, {
      threadId: props.threadId,
      callId: props.receipt.callId,
    }).then(
      (transcript) => {
        if (!cancelled) {
          setLoadedState({ key: requestKey, kind: "loaded", transcript });
        }
      },
      (error) => {
        if (!cancelled) {
          const message =
            error instanceof Error && error.message.trim().length > 0 ? error.message : null;
          setLoadedState({ key: requestKey, kind: "error", message });
        }
      },
    );
    return () => {
      cancelled = true;
    };
  }, [props.visible, props.environmentId, props.threadId, props.receipt.callId, requestKey]);

  const state =
    loadedState !== null && loadedState.key === requestKey
      ? loadedState
      : { kind: "loading" as const };

  const title = formatVoiceReceiptTitle(
    state.kind === "loaded" ? state.transcript.title : props.receipt.title,
    gt`Voice chat`,
  );
  const duration = formatVoiceCallDuration(
    state.kind === "loaded" ? state.transcript.durationSeconds : props.receipt.durationSeconds,
  );

  return (
    <Modal
      visible={props.visible}
      animationType="slide"
      presentationStyle="pageSheet"
      onRequestClose={props.onClose}
    >
      <View
        testID="voice-transcript-sheet"
        className="flex-1 bg-screen"
        style={{ paddingTop: insets.top > 0 ? 12 : 16, paddingBottom: Math.max(insets.bottom, 16) }}
      >
        {/* Header: Title + duration + round X close button */}
        <View className="flex-row items-center gap-3 border-b border-border-subtle px-5 pb-3.5">
          <View className="min-w-0 flex-1">
            <Text className="text-lg font-t3-bold text-foreground" numberOfLines={1}>
              {title}
            </Text>
            <Text className="font-mono text-xs text-foreground-muted">{duration}</Text>
          </View>
          <Pressable
            accessibilityRole="button"
            accessibilityLabel={gt`Close transcript`}
            onPress={props.onClose}
            className="size-9 shrink-0 items-center justify-center rounded-full bg-grouped-card active:opacity-70"
          >
            <SymbolView
              name="xmark"
              size={14}
              weight="semibold"
              tintColorClassName="accent-icon"
              type="monochrome"
            />
          </Pressable>
        </View>

        {state.kind === "loading" ? (
          <View className="flex-1 items-center justify-center gap-3 px-6">
            <AppActivityIndicator size="small" colorClassName="accent-icon-muted" />
            <Text className="text-sm text-foreground-muted">{gt`Loading transcript…`}</Text>
          </View>
        ) : state.kind === "error" ? (
          <View className="flex-1 items-center justify-center gap-4 px-6">
            <Text className="text-center text-sm text-foreground-muted">
              {state.message ?? gt`Transcript is unavailable for this call.`}
            </Text>
            <Button
              label={gt`Try again`}
              size="compact"
              onPress={() => setReloadCount((count) => count + 1)}
            />
          </View>
        ) : state.transcript.entries.length === 0 ? (
          <View className="flex-1 items-center justify-center px-6">
            <Text className="text-center text-sm text-foreground-muted">
              {gt`No spoken transcript was recorded for this call.`}
            </Text>
          </View>
        ) : (
          <ScrollView className="flex-1" contentContainerClassName="gap-3 px-4 py-4">
            {state.transcript.entries.map((entry) => {
              const isUser = entry.speaker === "user";
              return (
                <View
                  key={entry.id}
                  className={cn("max-w-[84%]", isUser ? "self-end" : "self-start")}
                >
                  <View
                    className={cn(
                      "rounded-2xl px-3.5 py-2.5",
                      isUser ? "bg-promachos-outbound" : "bg-promachos-inbound",
                    )}
                  >
                    <Text
                      className={cn(
                        "text-base",
                        isUser ? "text-promachos-outbound-foreground" : "text-foreground",
                      )}
                    >
                      {entry.text}
                    </Text>
                  </View>
                </View>
              );
            })}
          </ScrollView>
        )}
      </View>
    </Modal>
  );
}
