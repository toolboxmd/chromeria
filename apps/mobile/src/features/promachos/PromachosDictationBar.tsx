import type { VoiceInputPhase } from "@t3tools/client-runtime/voice-input";
import { useGT } from "gt-react-native";
import { useEffect, useEffectEvent, useRef, type Ref } from "react";
import { Pressable, View, type ViewInstance } from "react-native";
import Animated, {
  Easing,
  FadeIn,
  FadeOut,
  ReduceMotion,
  useAnimatedStyle,
  useReducedMotion,
  withTiming,
  type SharedValue,
} from "react-native-reanimated";

import { AppActivityIndicator } from "../../components/ui/AppActivityIndicator";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { useAndroidControlSizing } from "../../components/ui/useAndroidControlSizing";
import { cn } from "../../lib/cn";
import { VoiceWaveform } from "../voice-input/ComposerDictationControl";
import {
  BAR_FADE_MS,
  scheduleDictationFocus,
  type PromachosDictationSendAction,
  type PromachosDictationStopAction,
} from "./promachosDictation";

const STATUS_TIMING = {
  duration: 180,
  easing: Easing.out(Easing.cubic),
  reduceMotion: ReduceMotion.System,
} as const;
const ENTERING = FadeIn.duration(BAR_FADE_MS).reduceMotion(ReduceMotion.System);
const EXITING = FadeOut.duration(BAR_FADE_MS).reduceMotion(ReduceMotion.System);

export function PromachosDictationBar({
  sendRef,
  ...props
}: {
  readonly sendRef?: Ref<ViewInstance>;
  readonly visible: boolean;
  readonly height: number;
  readonly size?: "regular" | "large";
  readonly phase: VoiceInputPhase;
  readonly statusLabel: string | null;
  readonly audioLevels: SharedValue<ReadonlyArray<number>>;
  readonly stopAction: PromachosDictationStopAction;
  readonly sendAction: PromachosDictationSendAction;
  readonly onStopToDraft: () => void;
  readonly onCancel: () => void;
  readonly onStopAndSend: () => void;
  readonly onShown?: () => void;
  readonly onHidden?: () => void;
}) {
  const gt = useGT();
  const { scale } = useAndroidControlSizing();
  const reducedMotion = useReducedMotion();
  const wasVisible = useRef(false);
  const reportShown = useEffectEvent(() => props.onShown?.());
  const reportHidden = useEffectEvent(() => props.onHidden?.());

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- hands screen reader focus between the mic button and the active recording bar
  useEffect(() => {
    const restore = wasVisible.current;
    wasVisible.current = props.visible;
    if (props.visible) return scheduleDictationFocus(reportShown);
    if (restore) return scheduleDictationFocus(reportHidden);
  }, [props.visible]);

  const recording = props.phase === "recording";
  const waveformStyle = useAnimatedStyle(() => ({
    opacity: withTiming(recording ? 1 : 0, STATUS_TIMING),
  }));
  const statusStyle = useAnimatedStyle(() => ({
    opacity: withTiming(recording ? 0 : 1, STATUS_TIMING),
  }));

  if (!props.visible) return null;

  const large = props.size === "large";
  const circleSize = Math.round((large ? 44 : 40) * scale);
  const stopIconSize = Math.round((large ? 16 : 14) * scale);
  const sendIconSize = Math.round((large ? 20 : 18) * scale);
  const stopDisabled = props.stopAction === null || props.stopAction === "busy";
  const sendDisabled = props.sendAction !== "send";
  const sendLoading = props.sendAction === "sending";

  return (
    <Animated.View
      entering={reducedMotion ? undefined : ENTERING}
      exiting={reducedMotion ? undefined : EXITING}
      className="flex-row items-center gap-3 px-3"
      style={{ height: props.height }}
    >
      <Pressable
        accessibilityLabel={
          props.stopAction === "cancel" ? gt`Cancel dictation` : gt`Stop dictation`
        }
        accessibilityRole="button"
        accessibilityState={{ busy: props.stopAction === "busy", disabled: stopDisabled }}
        className={cn(
          "size-[44px] shrink-0 items-center justify-center",
          !stopDisabled && "active:opacity-70",
        )}
        disabled={stopDisabled}
        onPress={
          stopDisabled
            ? undefined
            : props.stopAction === "cancel"
              ? props.onCancel
              : props.onStopToDraft
        }
        style={{ opacity: stopDisabled ? 0.45 : 1 }}
      >
        <View
          className="items-center justify-center rounded-full bg-subtle"
          style={{ width: circleSize, height: circleSize }}
        >
          <SymbolView
            name="stop.fill"
            size={stopIconSize}
            weight="semibold"
            tintColorClassName="accent-icon"
            type="monochrome"
          />
        </View>
      </Pressable>

      <View
        accessible
        accessibilityLabel={props.statusLabel ?? undefined}
        accessibilityLiveRegion={recording ? "none" : "polite"}
        className="relative h-10 min-w-0 flex-1 justify-center"
      >
        <Animated.View
          className="absolute inset-0 min-w-0 flex-row items-center"
          style={waveformStyle}
        >
          <VoiceWaveform audioLevels={props.audioLevels} />
        </Animated.View>
        <Animated.View
          className="absolute inset-0 flex-row items-center justify-center gap-2 px-1"
          style={statusStyle}
        >
          <AppActivityIndicator size="small" colorClassName="accent-icon-muted" />
          {props.statusLabel ? (
            <Text className="text-sm font-t3-medium text-foreground-muted" numberOfLines={1}>
              {props.statusLabel}
            </Text>
          ) : null}
        </Animated.View>
      </View>

      <Pressable
        ref={sendRef}
        accessibilityLabel={sendLoading ? gt`Sending dictation` : gt`Send dictation`}
        accessibilityRole="button"
        accessibilityState={{ busy: sendLoading, disabled: sendDisabled && !sendLoading }}
        className={cn(
          "size-[44px] shrink-0 items-center justify-center",
          !sendDisabled && "active:opacity-70",
        )}
        disabled={sendDisabled && !sendLoading}
        onPress={sendDisabled ? undefined : props.onStopAndSend}
      >
        <View
          className={cn(
            "items-center justify-center rounded-full",
            sendDisabled && !sendLoading ? "bg-foreground/12" : "bg-promachos-outbound",
          )}
          style={{ width: circleSize, height: circleSize }}
        >
          {sendLoading ? (
            <AppActivityIndicator
              size="small"
              colorClassName="accent-promachos-outbound-foreground"
            />
          ) : (
            <View
              className={sendDisabled ? "opacity-38" : undefined}
              needsOffscreenAlphaCompositing={sendDisabled}
            >
              <SymbolView
                name="arrow.up"
                size={sendIconSize}
                weight="semibold"
                tintColorClassName={
                  sendDisabled ? "accent-foreground" : "accent-promachos-outbound-foreground"
                }
                type="monochrome"
              />
            </View>
          )}
        </View>
      </Pressable>
    </Animated.View>
  );
}
