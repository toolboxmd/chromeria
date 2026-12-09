import { createContext, use, useEffect, type ReactNode } from "react";
import { I18nManager, StyleSheet, View } from "react-native";
import { GestureDetector, usePanGesture } from "react-native-gesture-handler";
import Animated, {
  cancelAnimation,
  Extrapolation,
  interpolate,
  useAnimatedStyle,
  useSharedValue,
  withSpring,
  type SharedValue,
} from "react-native-reanimated";

import { AppText as Text } from "../../components/ui/AppText";
import { PromachosChatContext } from "./PromachosBubbles";
import {
  PROMACHOS_REVEAL_WIDTH,
  promachosRevealGutterPlacement,
  promachosRevealOffset,
} from "./promachosReveal";

// The layout direction is fixed for the life of the app process.
const GUTTER_PLACEMENT = promachosRevealGutterPlacement({
  isRTL: I18nManager.isRTL,
  swapsLeftAndRight: I18nManager.doLeftAndRightSwapInRTL,
});
const RETURN_SPRING = { damping: 26, stiffness: 260, overshootClamping: true };

/** The message rows' shared horizontal offset: 0 at rest, negative while a left swipe shows times. */
const PromachosTimestampRevealContext = createContext<SharedValue<number> | null>(null);

/**
 * In a Promachos chat, a left swipe anywhere on the feed slides every message row aside to show
 * its time, and releasing springs them back. The wrapper is the same in every thread, so the feed
 * stays mounted when the chat turns out to be his; only the gesture and the rows' context switch.
 */
export function PromachosTimestampReveal(props: { readonly children: ReactNode }) {
  const promachos = use(PromachosChatContext);
  const offset = useSharedValue(0);
  const gesture = usePanGesture({
    enabled: promachos,
    // Leftward only: a rightward drag fails this pan, leaving it to a bubble's own gesture.
    activeOffsetX: -12,
    failOffsetX: 12,
    failOffsetY: [-10, 10],
    onUpdate: (event) => {
      offset.set(promachosRevealOffset(event.translationX));
    },
    onFinalize: () => {
      offset.set(withSpring(0, RETURN_SPRING));
    },
  });
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- a swipe cut off by leaving Promachos mode must not leave the rows shifted when the mode returns
  useEffect(() => {
    if (promachos) return;
    cancelAnimation(offset);
    offset.set(0);
  }, [promachos, offset]);
  return (
    <PromachosTimestampRevealContext value={promachos ? offset : null}>
      <GestureDetector gesture={gesture}>
        <View collapsable={false} style={styles.feed}>
          {props.children}
        </View>
      </GestureDetector>
    </PromachosTimestampRevealContext>
  );
}

/** One message row of the feed; `time` is null for a row that shows no time. */
export function PromachosTimestampRow(props: {
  readonly time: string | null;
  readonly children: ReactNode;
}) {
  const offset = use(PromachosTimestampRevealContext);
  if (offset === null || props.time === null) return props.children;
  return (
    <RevealedRow offset={offset} time={props.time}>
      {props.children}
    </RevealedRow>
  );
}

function RevealedRow(props: {
  readonly offset: SharedValue<number>;
  readonly time: string;
  readonly children: ReactNode;
}) {
  const { offset } = props;
  const rowStyle = useAnimatedStyle(() => ({ transform: [{ translateX: offset.get() }] }));
  const timeStyle = useAnimatedStyle(() => ({
    opacity: interpolate(
      -offset.get(),
      [PROMACHOS_REVEAL_WIDTH * 0.25, PROMACHOS_REVEAL_WIDTH],
      [0, 1],
      Extrapolation.CLAMP,
    ),
  }));
  return (
    <Animated.View style={rowStyle}>
      {props.children}
      {/* Outside the row's physical right edge, so it takes no room and covers nothing at rest. */}
      <Animated.View
        pointerEvents="none"
        accessibilityElementsHidden
        importantForAccessibility="no-hide-descendants"
        style={[styles.time, GUTTER_PLACEMENT, timeStyle]}
      >
        <Text
          numberOfLines={1}
          maxFontSizeMultiplier={1.2}
          className="text-xs tabular-nums text-foreground-tertiary"
        >
          {props.time}
        </Text>
      </Animated.View>
    </Animated.View>
  );
}

const styles = StyleSheet.create({
  feed: { flex: 1 },
  time: {
    position: "absolute",
    top: 0,
    bottom: 0,
    width: PROMACHOS_REVEAL_WIDTH,
    justifyContent: "center",
  },
});
