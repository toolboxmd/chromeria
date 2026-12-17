import * as Haptics from "expo-haptics";
import type { ReactNode } from "react";
import { I18nManager, StyleSheet } from "react-native";
import { GestureDetector, usePanGesture } from "react-native-gesture-handler";
import Animated, {
  Extrapolation,
  interpolate,
  runOnJS,
  useAnimatedStyle,
  useSharedValue,
  withSpring,
} from "react-native-reanimated";

import { SymbolView } from "../../components/ui/AppSymbol";
import {
  PROMACHOS_REPLY_THRESHOLD,
  promachosReplyArmed,
  promachosReplyOffset,
} from "./promachosReply";

const ICON_SIZE = 18;
const ICON_GAP = 10;
// The bubble's `translateX` is physical, so the icon sits off its physical left edge in every
// layout direction; React Native mirrors `left` only when it swaps the two in a right-to-left one.
const ICON_PLACEMENT = {
  [I18nManager.isRTL && I18nManager.doLeftAndRightSwapInRTL ? "right" : "left"]: -(
    ICON_SIZE + ICON_GAP
  ),
};
const RETURN_SPRING = { damping: 26, stiffness: 260, overshootClamping: true };

function notifyArmed() {
  void Haptics.impactAsync(Haptics.ImpactFeedbackStyle.Light);
}

/**
 * One Promachos bubble, which a right swipe nudges aside to reply to it. The wrapper is the same
 * with and without `onReply`, so a bubble keeps its state when replying comes and goes; only the
 * gesture switches on.
 */
export function PromachosBubbleReplySwipe(props: {
  readonly className: string;
  readonly onReply: (() => void) | undefined;
  readonly children: ReactNode;
}) {
  const { onReply } = props;
  const offset = useSharedValue(0);
  const armed = useSharedValue(false);
  const reply = () => onReply?.();
  const gesture = usePanGesture({
    enabled: onReply !== undefined,
    // Rightward only: a leftward drag fails this pan, leaving it to the feed's timestamp reveal.
    activeOffsetX: 12,
    failOffsetX: -12,
    failOffsetY: [-10, 10],
    onUpdate: (event) => {
      offset.set(promachosReplyOffset(event.translationX));
      const nowArmed = promachosReplyArmed(event.translationX);
      if (nowArmed && !armed.get()) runOnJS(notifyArmed)();
      armed.set(nowArmed);
    },
    onDeactivate: (event) => {
      if (!event.canceled && armed.get()) runOnJS(reply)();
    },
    onFinalize: () => {
      armed.set(false);
      offset.set(withSpring(0, RETURN_SPRING));
    },
  });
  const bubbleStyle = useAnimatedStyle(() => ({ transform: [{ translateX: offset.get() }] }));
  const iconStyle = useAnimatedStyle(() => ({
    opacity: interpolate(
      offset.get(),
      [PROMACHOS_REPLY_THRESHOLD * 0.3, PROMACHOS_REPLY_THRESHOLD],
      [0, 1],
      Extrapolation.CLAMP,
    ),
  }));
  return (
    <GestureDetector gesture={gesture}>
      <Animated.View className={props.className} style={bubbleStyle}>
        <Animated.View
          pointerEvents="none"
          accessibilityElementsHidden
          importantForAccessibility="no-hide-descendants"
          style={[styles.icon, ICON_PLACEMENT, iconStyle]}
        >
          <SymbolView
            name="arrow.uturn.backward"
            size={ICON_SIZE}
            tintColorClassName="accent-icon-muted"
          />
        </Animated.View>
        {props.children}
      </Animated.View>
    </GestureDetector>
  );
}

const styles = StyleSheet.create({
  icon: {
    position: "absolute",
    top: 0,
    bottom: 0,
    width: ICON_SIZE,
    justifyContent: "center",
  },
});
