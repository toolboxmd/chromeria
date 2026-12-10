import { useGT } from "gt-react-native";
import { useEffect, useMemo, useState } from "react";
import { Modal, Pressable, ScrollView, View } from "react-native";
import { Gesture, GestureDetector } from "react-native-gesture-handler";
import { scheduleOnRN } from "react-native-worklets";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { SymbolView } from "../../../components/ui/AppSymbol";
import { AppText as Text } from "../../../components/ui/AppText";
import { ListActionRow } from "../../../components/ui/ListActionRow";
import { ListChoiceRow } from "../../../components/ui/ListChoiceRow";
import { ListSection } from "../../../components/ui/ListSection";
import { Sheet } from "../../../components/ui/Sheet";
import { useFormattingLocale } from "../../../i18n/formattingLocale";
import { cn } from "../../../lib/cn";
import { usePromachosVoiceCall } from "./promachosVoiceClient";
import {
  PROMACHOS_VOICE_CHOICES,
  PROMACHOS_VOICE_LANGUAGE_OPTIONS,
  PROMACHOS_VOICE_SPEED_OPTIONS,
  formatVoiceCallDuration,
  languageDisplayName,
} from "./promachosVoiceOptions";

const WAVE_BARS = [
  { id: "b0", multiplier: 0.35 },
  { id: "b1", multiplier: 0.72 },
  { id: "b2", multiplier: 1.0 },
  { id: "b3", multiplier: 0.85 },
  { id: "b4", multiplier: 0.55 },
  { id: "b5", multiplier: 0.9 },
  { id: "b6", multiplier: 0.45 },
] as const;

function createExpandPanGesture(onExpand: () => void) {
  return Gesture.Pan().onEnd((event) => {
    if (event.translationY > 36 || event.velocityY > 400) {
      scheduleOnRN(onExpand);
    }
  });
}

function LiveCallWaveform(props: { readonly level: number; readonly speaking: boolean }) {
  const clamped = Math.max(0.08, Math.min(1, props.level));
  return (
    <View className="flex-row items-center gap-1" accessibilityElementsHidden>
      {WAVE_BARS.map((bar) => {
        const height = Math.max(4, Math.round(4 + clamped * bar.multiplier * 16));
        return (
          <View
            key={bar.id}
            className={cn(
              "w-[3px] rounded-full",
              props.speaking ? "bg-promachos-outbound" : "bg-foreground",
            )}
            style={{ height }}
          />
        );
      })}
    </View>
  );
}

function VoiceErrorBanner(props: { readonly message: string; readonly onDismiss: () => void }) {
  const gt = useGT();
  return (
    <View
      accessibilityRole="alert"
      className="mx-4 mt-2 flex-row items-center gap-2 rounded-2xl border border-danger/30 bg-surface px-3.5 py-2.5 shadow-sm"
    >
      <SymbolView
        name="exclamationmark.triangle"
        size={15}
        tintColorClassName="accent-danger"
        type="monochrome"
      />
      <Text className="min-w-0 flex-1 text-xs font-t3-medium text-foreground" numberOfLines={3}>
        {props.message}
      </Text>
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={gt`Dismiss voice call error`}
        onPress={props.onDismiss}
        className="size-7 items-center justify-center rounded-full bg-subtle active:opacity-70"
      >
        <SymbolView name="xmark" size={12} tintColorClassName="accent-icon" type="monochrome" />
      </Pressable>
    </View>
  );
}

function useElapsedSeconds(startedAtMs: number | null, active: boolean): number {
  const [now, setNow] = useState(() => Date.now());

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- 1 Hz wall-clock tick for active call duration display
  useEffect(() => {
    if (!active || startedAtMs === null) return;
    const interval = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(interval);
  }, [active, startedAtMs]);

  if (!active || startedAtMs === null) return 0;
  return Math.max(0, Math.floor((Math.max(now, startedAtMs) - startedAtMs) / 1_000));
}

export function PromachosVoiceCallOverlay() {
  const gt = useGT();
  const insets = useSafeAreaInsets();
  const speedFormat = new Intl.NumberFormat(useFormattingLocale());
  const { snapshot, isActive, controller } = usePromachosVoiceCall();
  const [pickerState, setPickerState] = useState<{
    readonly sessionSeq: number;
    readonly kind: "voice" | "speed" | "language";
  } | null>(null);
  const picker =
    isActive && pickerState !== null && pickerState.sessionSeq === snapshot.sessionSeq
      ? pickerState.kind
      : null;
  const openPicker = (kind: "voice" | "speed" | "language") =>
    setPickerState({ sessionSeq: snapshot.sessionSeq, kind });
  const closePicker = () => setPickerState(null);
  const elapsedSeconds = useElapsedSeconds(snapshot.startedAtMs, isActive);

  const expandToFullscreen = () => controller.setViewMode("fullscreen");
  const panGesture = useMemo(
    () => createExpandPanGesture(() => controller.setViewMode("fullscreen")),
    [controller],
  );

  if (!isActive && snapshot.errorBanner === null) {
    return null;
  }

  const level = Math.max(snapshot.inputLevel, snapshot.outputLevel);
  const phaseLabel =
    snapshot.phase === "connecting"
      ? gt`Connecting…`
      : snapshot.phase === "reconnecting"
        ? gt`Reconnecting…`
        : snapshot.phase === "speaking"
          ? gt`Speaking`
          : snapshot.muted
            ? gt`Muted`
            : gt`Listening`;

  if (!isActive && snapshot.errorBanner !== null) {
    return (
      <View
        pointerEvents="box-none"
        className="absolute inset-x-0 top-0 z-50"
        style={{ paddingTop: insets.top + 6 }}
      >
        <VoiceErrorBanner
          message={snapshot.errorBanner.message}
          onDismiss={() => controller.dismissErrorBanner()}
        />
      </View>
    );
  }

  if (snapshot.viewMode === "fullscreen") {
    return (
      <Modal
        visible
        animationType="slide"
        presentationStyle="fullScreen"
        onRequestClose={() => controller.setViewMode("island")}
      >
        <View
          className="flex-1 bg-background"
          style={{ paddingTop: insets.top + 8, paddingBottom: Math.max(insets.bottom, 20) }}
        >
          {/* Top bar with collapse chevron */}
          <View className="flex-row items-center justify-between px-4 py-2">
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`Minimize voice call`}
              onPress={() => controller.setViewMode("island")}
              className="size-10 items-center justify-center rounded-full bg-subtle active:opacity-70"
            >
              <SymbolView
                name="chevron.down"
                size={18}
                weight="semibold"
                tintColorClassName="accent-icon"
                type="monochrome"
              />
            </Pressable>
            <Text className="text-sm font-t3-medium text-foreground-muted">{phaseLabel}</Text>
            <View className="size-10" />
          </View>

          {snapshot.errorBanner !== null ? (
            <VoiceErrorBanner
              message={snapshot.errorBanner.message}
              onDismiss={() => controller.dismissErrorBanner()}
            />
          ) : null}

          <ScrollView
            className="flex-1"
            contentContainerClassName="items-center gap-6 px-5 pt-6 pb-8"
          >
            {/* Centered Promachos avatar, name, timer & live waveform */}
            <View className="items-center gap-3">
              <View
                className={cn(
                  "size-24 items-center justify-center rounded-full border-2",
                  snapshot.phase === "speaking"
                    ? "border-promachos-outbound bg-promachos-outbound/15"
                    : "border-border-subtle bg-subtle",
                )}
              >
                <SymbolView
                  name="speaker.wave.2"
                  size={34}
                  tintColorClassName={
                    snapshot.phase === "speaking" ? "accent-promachos-outbound" : "accent-icon"
                  }
                  type="monochrome"
                />
              </View>
              <Text className="text-2xl font-t3-semibold text-foreground">{gt`Promachos`}</Text>
              <Text className="font-mono text-base text-foreground-secondary">
                {formatVoiceCallDuration(elapsedSeconds)}
              </Text>
              <View className="h-7 items-center justify-center">
                <LiveCallWaveform level={level} speaking={snapshot.phase === "speaking"} />
              </View>
            </View>

            {/* Voice / Playback Speed / Language pickers */}
            <View className="w-full gap-2">
              <ListSection
                title={gt`Call settings`}
                footer={
                  snapshot.deferredSettingsNotice !== null
                    ? gt`Voice or language changes will apply on the next call.`
                    : undefined
                }
              >
                <ListActionRow
                  label={gt({ context: "Promachos voice call speaker voice" })`Voice`}
                  detail={snapshot.voice}
                  onPress={() => openPicker("voice")}
                />
                <ListActionRow
                  label={gt`Playback speed`}
                  detail={gt`${{ speed: speedFormat.format(snapshot.speed) }}×`}
                  onPress={() => openPicker("speed")}
                />
                <ListActionRow
                  label={gt`Language`}
                  detail={languageDisplayName(snapshot.language, gt`Auto`)}
                  onPress={() => openPicker("language")}
                />
              </ListSection>
            </View>
          </ScrollView>

          {/* Bottom bar: Mute / Voice call settings / End call */}
          <View className="flex-row items-center justify-center gap-6 px-6 pt-3">
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={snapshot.muted ? gt`Unmute microphone` : gt`Mute microphone`}
              accessibilityState={{ selected: snapshot.muted }}
              onPress={() => controller.toggleMute()}
              className={cn(
                "size-14 items-center justify-center rounded-full active:opacity-70",
                snapshot.muted ? "bg-foreground" : "bg-subtle",
              )}
            >
              <SymbolView
                name="mic"
                size={22}
                tintColorClassName={snapshot.muted ? "accent-background" : "accent-icon"}
                type="monochrome"
              />
            </Pressable>

            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`Voice call settings`}
              onPress={() => openPicker("voice")}
              className="size-14 items-center justify-center rounded-full bg-subtle active:opacity-70"
            >
              <SymbolView
                name="slider.horizontal.3"
                size={21}
                tintColorClassName="accent-icon"
                type="monochrome"
              />
            </Pressable>

            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`End voice call`}
              onPress={() => void controller.endCall()}
              className="size-14 items-center justify-center rounded-full bg-danger active:opacity-70"
            >
              <SymbolView
                name="xmark"
                size={22}
                weight="semibold"
                tintColorClassName="accent-white"
                type="monochrome"
              />
            </Pressable>
          </View>

          {picker !== null ? (
            <Sheet
              title={
                picker === "voice"
                  ? gt({ context: "Promachos voice call speaker voice" })`Voice`
                  : picker === "speed"
                    ? gt`Playback speed`
                    : gt`Language`
              }
              onClose={closePicker}
            >
              <ScrollView
                contentInsetAdjustmentBehavior="automatic"
                contentContainerClassName="gap-3 px-5 pt-2 pb-8"
              >
                {picker === "voice" ? (
                  <ListSection>
                    {PROMACHOS_VOICE_CHOICES.map((voice, index) => (
                      <ListChoiceRow
                        key={voice}
                        label={voice}
                        selected={snapshot.voice === voice}
                        separated={index > 0}
                        onPress={() => {
                          controller.updateSettings({ voice });
                          closePicker();
                        }}
                      />
                    ))}
                  </ListSection>
                ) : picker === "speed" ? (
                  <ListSection>
                    {PROMACHOS_VOICE_SPEED_OPTIONS.map((speed, index) => (
                      <ListChoiceRow
                        key={speed}
                        label={gt`${{ speed: speedFormat.format(speed) }}×`}
                        selected={snapshot.speed === speed}
                        separated={index > 0}
                        onPress={() => {
                          controller.updateSettings({ speed });
                          closePicker();
                        }}
                      />
                    ))}
                  </ListSection>
                ) : (
                  <ListSection>
                    {PROMACHOS_VOICE_LANGUAGE_OPTIONS.map((item, index) => (
                      <ListChoiceRow
                        key={item.code}
                        label={item.code === "auto" ? gt`Auto` : item.nativeName}
                        selected={snapshot.language === item.code}
                        separated={index > 0}
                        onPress={() => {
                          controller.updateSettings({ language: item.code });
                          closePicker();
                        }}
                      />
                    ))}
                  </ListSection>
                )}
              </ScrollView>
            </Sheet>
          ) : null}
        </View>
      </Modal>
    );
  }

  // Floating voice-call-island mounted over root navigation (keeps underlying chat scrollable & typeable).
  return (
    <View
      pointerEvents="box-none"
      className="absolute inset-x-0 top-0 z-50"
      style={{ paddingTop: insets.top + 6 }}
    >
      <GestureDetector gesture={panGesture}>
        <View
          testID="voice-call-island"
          className="mx-3 overflow-hidden rounded-3xl border border-border-subtle bg-surface/95 px-3.5 pt-2.5 pb-1.5 shadow-lg"
        >
          <View className="flex-row items-center gap-2.5">
            {/* Avatar + live waveform + status (tapping expands to fullscreen) */}
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`Expand voice call`}
              onPress={expandToFullscreen}
              className="min-w-0 flex-1 flex-row items-center gap-2.5 active:opacity-80"
            >
              <View
                className={cn(
                  "size-9 shrink-0 items-center justify-center rounded-full",
                  snapshot.phase === "speaking" ? "bg-promachos-outbound/20" : "bg-subtle",
                )}
              >
                <SymbolView
                  name="speaker.wave.2"
                  size={17}
                  tintColorClassName={
                    snapshot.phase === "speaking" ? "accent-promachos-outbound" : "accent-icon"
                  }
                  type="monochrome"
                />
              </View>
              <View className="min-w-0 flex-1">
                <Text
                  className="text-sm font-t3-semibold text-foreground"
                  numberOfLines={1}
                >{gt`Promachos`}</Text>
                <View className="flex-row items-center gap-2">
                  <Text className="text-xs text-foreground-muted" numberOfLines={1}>
                    {phaseLabel}
                  </Text>
                  <Text className="font-mono text-xs text-foreground-tertiary">
                    {formatVoiceCallDuration(elapsedSeconds)}
                  </Text>
                </View>
              </View>
              <LiveCallWaveform level={level} speaking={snapshot.phase === "speaking"} />
            </Pressable>

            {/* Settings (opens full-screen call view) */}
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`Voice call settings`}
              onPress={expandToFullscreen}
              className="size-9 shrink-0 items-center justify-center rounded-full bg-subtle active:opacity-70"
            >
              <SymbolView
                name="slider.horizontal.3"
                size={15}
                tintColorClassName="accent-icon"
                type="monochrome"
              />
            </Pressable>

            {/* Mute toggle */}
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={snapshot.muted ? gt`Unmute microphone` : gt`Mute microphone`}
              accessibilityState={{ selected: snapshot.muted }}
              onPress={() => controller.toggleMute()}
              className={cn(
                "size-9 shrink-0 items-center justify-center rounded-full active:opacity-70",
                snapshot.muted ? "bg-foreground" : "bg-subtle",
              )}
            >
              <SymbolView
                name="mic"
                size={15}
                tintColorClassName={snapshot.muted ? "accent-background" : "accent-icon"}
                type="monochrome"
              />
            </Pressable>

            {/* Red end call button */}
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`End voice call`}
              onPress={() => void controller.endCall()}
              className="size-9 shrink-0 items-center justify-center rounded-full bg-danger active:opacity-70"
            >
              <SymbolView
                name="xmark"
                size={15}
                weight="semibold"
                tintColorClassName="accent-white"
                type="monochrome"
              />
            </Pressable>
          </View>

          {/* Bottom drag / tap handle */}
          <Pressable
            accessibilityRole="button"
            accessibilityLabel={gt`Expand voice call`}
            onPress={expandToFullscreen}
            className="mt-1.5 items-center py-1"
          >
            <View className="h-1 w-9 rounded-full bg-foreground/25" />
          </Pressable>
        </View>
      </GestureDetector>

      {snapshot.errorBanner !== null ? (
        <VoiceErrorBanner
          message={snapshot.errorBanner.message}
          onDismiss={() => controller.dismissErrorBanner()}
        />
      ) : null}
    </View>
  );
}
