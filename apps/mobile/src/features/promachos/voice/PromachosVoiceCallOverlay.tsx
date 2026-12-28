import { AuthSettingsWriteScope } from "@t3tools/contracts/auth";
import type { PromachosVoiceSettingsPatch } from "@t3tools/contracts/promachosVoice";
import { useGT } from "gt-react-native";
import { useMemo, useState, useSyncExternalStore } from "react";
import { Modal, Pressable, ScrollView, View } from "react-native";
import { Gesture, GestureDetector } from "react-native-gesture-handler";
import { scheduleOnRN } from "react-native-worklets";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { SymbolView } from "../../../components/ui/AppSymbol";
import { AppText as Text } from "../../../components/ui/AppText";
import { GlassSurface } from "../../../components/ui/GlassSurface";
import { ListActionRow } from "../../../components/ui/ListActionRow";
import { ListChoiceRow } from "../../../components/ui/ListChoiceRow";
import { ListSection } from "../../../components/ui/ListSection";
import { useBarInset } from "../../../components/ui/useBarInset";
import { useFormattingLocale } from "../../../i18n/formattingLocale";
import { cn } from "../../../lib/cn";
import { serverEnvironment } from "../../../state/server";
import { useEnvironmentScope } from "../../../state/session";
import { useAtomCommand } from "../../../state/use-atom-command";
import { usePromachosVoiceCall, usePromachosVoiceLevels } from "./promachosVoiceClient";
import {
  PROMACHOS_VOICE_CHOICES,
  PROMACHOS_VOICE_LANGUAGE_OPTIONS,
  PROMACHOS_VOICE_SPEED_OPTIONS,
  formatVoiceCallDuration,
  formatVoiceSpeed,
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

function LiveCallWaveform(props: { readonly speaking: boolean }) {
  const levels = usePromachosVoiceLevels();
  const clamped = Math.max(0.08, Math.min(1, Math.max(levels.inputLevel, levels.outputLevel)));
  return (
    <View className="flex-row items-center gap-1" accessibilityElementsHidden>
      {WAVE_BARS.map((bar) => {
        const height = Math.max(4, Math.round(4 + clamped * bar.multiplier * 16));
        return (
          <View
            key={bar.id}
            className={cn("w-[3px] rounded-full", props.speaking ? "bg-primary" : "bg-foreground")}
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
      className="mx-4 mt-2 flex-row items-center gap-2 rounded-2xl border border-danger-border bg-grouped-card px-3.5 py-2.5 shadow-sm"
    >
      <SymbolView
        name="exclamationmark.triangle"
        size={15}
        tintColorClassName="accent-danger-foreground"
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

// Shared 1 Hz clock so island expand area and status bar reuse one interval and stay in sync.
const secondClockListeners = new Set<() => void>();
let secondClockNow = Date.now();
let secondClockInterval: ReturnType<typeof setInterval> | null = null;

function subscribeSecondClock(listener: () => void): () => void {
  if (secondClockListeners.size === 0) {
    secondClockNow = Date.now();
    secondClockInterval = setInterval(() => {
      secondClockNow = Date.now();
      for (const notify of secondClockListeners) notify();
    }, 1_000);
  }
  secondClockListeners.add(listener);
  return () => {
    secondClockListeners.delete(listener);
    if (secondClockListeners.size === 0 && secondClockInterval !== null) {
      clearInterval(secondClockInterval);
      secondClockInterval = null;
    }
  };
}

function subscribeInactiveClock(): () => void {
  return () => {};
}

function getSecondClockNow(): number {
  return secondClockNow;
}

function useElapsedSeconds(startedAtMs: number | null, active: boolean): number {
  const running = active && startedAtMs !== null;
  const now = useSyncExternalStore(
    running ? subscribeSecondClock : subscribeInactiveClock,
    getSecondClockNow,
  );
  if (!running) return 0;
  return Math.max(0, Math.floor((Math.max(now, startedAtMs) - startedAtMs) / 1_000));
}

function VoiceCallDurationText(props: {
  readonly startedAtMs: number | null;
  readonly active: boolean;
  readonly className: string;
}) {
  const elapsedSeconds = useElapsedSeconds(props.startedAtMs, props.active);
  return <Text className={props.className}>{formatVoiceCallDuration(elapsedSeconds)}</Text>;
}

function VoiceCallIslandExpandArea(props: {
  readonly startedAtMs: number | null;
  readonly active: boolean;
  readonly phaseLabel: string;
  readonly speaking: boolean;
  readonly onExpand: () => void;
}) {
  const gt = useGT();
  const elapsedSeconds = useElapsedSeconds(props.startedAtMs, props.active);
  const durationLabel = formatVoiceCallDuration(elapsedSeconds);
  const accessibilityValue = {
    text: gt`${{ phase: props.phaseLabel }}, ${{ duration: durationLabel }}`,
  };
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={gt`Expand voice call`}
      accessibilityValue={accessibilityValue}
      onPress={props.onExpand}
      className="min-w-0 flex-1 flex-row items-center gap-3 active:opacity-80"
    >
      <View
        className={cn(
          "size-[44px] shrink-0 items-center justify-center rounded-full",
          props.speaking ? "bg-primary/15" : "bg-subtle",
        )}
      >
        <SymbolView
          name="waveform"
          size={20}
          tintColorClassName={props.speaking ? "accent-primary" : "accent-icon"}
          type="monochrome"
        />
      </View>
      <View className="min-w-0 flex-1 items-center justify-center">
        <LiveCallWaveform speaking={props.speaking} />
      </View>
    </Pressable>
  );
}

function VoiceCallIslandStatusBar(props: {
  readonly startedAtMs: number | null;
  readonly active: boolean;
  readonly phaseLabel: string;
  readonly onExpand: () => void;
}) {
  const gt = useGT();
  const elapsedSeconds = useElapsedSeconds(props.startedAtMs, props.active);
  const durationLabel = formatVoiceCallDuration(elapsedSeconds);
  const accessibilityValue = {
    text: gt`${{ phase: props.phaseLabel }}, ${{ duration: durationLabel }}`,
  };
  return (
    <Pressable
      testID="voice-call-island-status"
      accessibilityRole="button"
      accessibilityLabel={gt`Expand voice call`}
      accessibilityValue={accessibilityValue}
      onPress={props.onExpand}
      className="mt-2 items-center gap-1.5 pt-0.5 active:opacity-80"
    >
      <View className="min-w-0 max-w-full flex-row items-center justify-center gap-1.5 px-2">
        <Text
          className="shrink text-xs font-t3-bold text-foreground"
          numberOfLines={1}
        >{gt`Promachos`}</Text>
        <Text className="text-xs text-foreground-tertiary" accessibilityElementsHidden>
          ·
        </Text>
        <Text className="shrink text-xs text-foreground-muted" numberOfLines={1}>
          {props.phaseLabel}
        </Text>
        <Text className="text-xs text-foreground-tertiary" accessibilityElementsHidden>
          ·
        </Text>
        <Text className="shrink-0 font-mono text-xs text-foreground-tertiary">{durationLabel}</Text>
      </View>
      <View className="h-1 w-10 rounded-full bg-foreground/25" />
    </Pressable>
  );
}

export function PromachosVoiceCallOverlay() {
  const gt = useGT();
  const insets = useSafeAreaInsets();
  const barInset = useBarInset();
  const formattingLocale = useFormattingLocale();
  const { snapshot, isActive, controller } = usePromachosVoiceCall();
  const canPersistSettings = useEnvironmentScope(snapshot.environmentId, AuthSettingsWriteScope);
  const updateServerSettings = useAtomCommand(serverEnvironment.updateSettings, {
    label: "promachos voice call settings update",
    reportFailure: false,
    reportDefect: false,
  });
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

  const applyVoiceSettingPatch = (
    patch: Pick<PromachosVoiceSettingsPatch, "voice" | "speed" | "language">,
  ) => {
    controller.updateSettings(patch);
    closePicker();
    if (snapshot.environmentId !== null && canPersistSettings) {
      void updateServerSettings({
        environmentId: snapshot.environmentId,
        input: { patch: { promachosVoice: patch } },
      }).catch(() => {});
    }
  };

  const expandToFullscreen = () => controller.setViewMode("fullscreen");
  const panGesture = useMemo(
    () => createExpandPanGesture(() => controller.setViewMode("fullscreen")),
    [controller],
  );

  if (!isActive && snapshot.errorBanner === null) {
    return null;
  }

  // Sit cleanly below the navigation header (< back, Promachos title pill, ... menu) using the
  // shared bar inset so scaled Android toolbars and iOS headers stay visible and tappable above.
  const headerClearance = barInset + 12;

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
        style={{ paddingTop: headerClearance }}
      >
        <VoiceErrorBanner
          message={snapshot.errorBanner.message}
          onDismiss={() => controller.dismissErrorBanner()}
        />
      </View>
    );
  }

  if (snapshot.viewMode === "fullscreen") {
    const pickerTitle =
      picker === "voice"
        ? gt({ context: "Promachos voice call speaker voice" })`Voice`
        : picker === "speed"
          ? gt`Playback speed`
          : picker === "language"
            ? gt`Language`
            : "";

    return (
      <Modal
        visible
        animationType="slide"
        presentationStyle="fullScreen"
        onRequestClose={() => {
          if (picker !== null) {
            closePicker();
          } else {
            controller.setViewMode("island");
          }
        }}
      >
        <View
          className="flex-1 bg-screen"
          style={{ paddingTop: insets.top + 8, paddingBottom: Math.max(insets.bottom, 20) }}
        >
          <View
            testID="voice-call-fullscreen-content"
            className="flex-1"
            aria-hidden={picker !== null}
            importantForAccessibility={picker !== null ? "no-hide-descendants" : "auto"}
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
                      ? "border-primary bg-primary/15"
                      : "border-border-subtle bg-subtle",
                  )}
                >
                  <SymbolView
                    name="waveform"
                    size={34}
                    tintColorClassName={
                      snapshot.phase === "speaking" ? "accent-primary" : "accent-icon"
                    }
                    type="monochrome"
                  />
                </View>
                <Text className="text-2xl font-t3-bold text-foreground">{gt`Promachos`}</Text>
                <VoiceCallDurationText
                  startedAtMs={snapshot.startedAtMs}
                  active={isActive}
                  className="font-mono text-base text-foreground-secondary"
                />
                <View className="h-7 items-center justify-center">
                  <LiveCallWaveform speaking={snapshot.phase === "speaking"} />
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
                    detail={gt`${{ speed: formatVoiceSpeed(snapshot.speed, formattingLocale) }}×`}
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
                  tintColorClassName={snapshot.muted ? "accent-screen" : "accent-icon"}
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
                className="size-14 items-center justify-center rounded-full bg-red-500 active:opacity-70"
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
          </View>

          {/* In-modal picker sheet: avoids nesting native FormSheet inside RN fullScreen Modal. */}
          {picker !== null ? (
            <View
              testID="voice-call-picker"
              accessibilityViewIsModal
              className="absolute inset-0 z-20 justify-end"
            >
              <Pressable
                accessibilityRole="button"
                accessibilityLabel={gt`Close ${{ title: pickerTitle }}`}
                onPress={closePicker}
                className="absolute inset-0 bg-black/45"
              />
              <View
                className="max-h-[75%] overflow-hidden rounded-t-[28px] border-t border-border bg-sheet-solid"
                style={{ paddingBottom: Math.max(insets.bottom, 20) }}
              >
                <View className="mt-2.5 mb-1 h-1 w-10 self-center rounded-full bg-foreground/20" />
                <View className="flex-row items-center justify-between border-b border-border-subtle px-5 py-3">
                  <Text className="text-lg font-t3-bold text-foreground">{pickerTitle}</Text>
                  <Pressable
                    accessibilityRole="button"
                    accessibilityLabel={gt`Close ${{ title: pickerTitle }}`}
                    onPress={closePicker}
                    className="size-9 items-center justify-center rounded-full bg-subtle active:opacity-70"
                  >
                    <SymbolView
                      name="xmark"
                      size={15}
                      weight="semibold"
                      tintColorClassName="accent-icon"
                      type="monochrome"
                    />
                  </Pressable>
                </View>
                <ScrollView contentContainerClassName="gap-3 px-5 pt-3 pb-4">
                  {picker === "voice" ? (
                    <ListSection>
                      {PROMACHOS_VOICE_CHOICES.map((voice, index) => (
                        <ListChoiceRow
                          key={voice}
                          label={voice}
                          selected={snapshot.voice === voice}
                          separated={index > 0}
                          onPress={() => applyVoiceSettingPatch({ voice })}
                        />
                      ))}
                    </ListSection>
                  ) : picker === "speed" ? (
                    <ListSection>
                      {PROMACHOS_VOICE_SPEED_OPTIONS.map((speed, index) => (
                        <ListChoiceRow
                          key={speed}
                          label={gt`${{ speed: formatVoiceSpeed(speed, formattingLocale) }}×`}
                          selected={snapshot.speed === speed}
                          separated={index > 0}
                          onPress={() => applyVoiceSettingPatch({ speed })}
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
                          onPress={() => applyVoiceSettingPatch({ language: item.code })}
                        />
                      ))}
                    </ListSection>
                  )}
                </ScrollView>
              </View>
            </View>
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
      style={{ paddingTop: headerClearance }}
    >
      <GestureDetector gesture={panGesture}>
        <GlassSurface
          testID="voice-call-island"
          fallbackClassName="bg-grouped-card"
          className="mx-3 px-3.5 pt-3 pb-2"
          style={{ borderRadius: 32 }}
        >
          {/* Row 1: 44px avatar + dedicated centered live waveform + 44px action buttons */}
          <View className="flex-row items-center gap-2.5">
            <VoiceCallIslandExpandArea
              startedAtMs={snapshot.startedAtMs}
              active={isActive}
              phaseLabel={phaseLabel}
              speaking={snapshot.phase === "speaking"}
              onExpand={expandToFullscreen}
            />

            {/* Settings (opens full-screen call view) */}
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`Voice call settings`}
              onPress={expandToFullscreen}
              className="size-[44px] shrink-0 items-center justify-center rounded-full bg-subtle active:opacity-70"
            >
              <SymbolView
                name="slider.horizontal.3"
                size={18}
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
                "size-[44px] shrink-0 items-center justify-center rounded-full active:opacity-70",
                snapshot.muted ? "bg-foreground" : "bg-subtle",
              )}
            >
              <SymbolView
                name="mic"
                size={18}
                tintColorClassName={snapshot.muted ? "accent-screen" : "accent-icon"}
                type="monochrome"
              />
            </Pressable>

            {/* Red end call button */}
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`End voice call`}
              onPress={() => void controller.endCall()}
              className="size-[44px] shrink-0 items-center justify-center rounded-full bg-red-500 active:opacity-70"
            >
              <SymbolView
                name="xmark"
                size={18}
                weight="semibold"
                tintColorClassName="accent-white"
                type="monochrome"
              />
            </Pressable>
          </View>

          {/* Row 2: full-width status/timer + drag/tap handle (prevents crowding on 375pt widths) */}
          <VoiceCallIslandStatusBar
            startedAtMs={snapshot.startedAtMs}
            active={isActive}
            phaseLabel={phaseLabel}
            onExpand={expandToFullscreen}
          />
        </GlassSurface>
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
