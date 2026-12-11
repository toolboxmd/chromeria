import { useEffect } from "react";
import { AccessibilityInfo, View } from "react-native";
import Animated, {
  FadeInUp,
  FadeOutUp,
  ReduceMotion,
  useReducedMotion,
} from "react-native-reanimated";

import { AppText as Text } from "../../components/ui/AppText";
import { usePromachosDictationNotice } from "./promachosDictation";

const NOTICE_ENTERING = FadeInUp.duration(180).reduceMotion(ReduceMotion.System);
const NOTICE_EXITING = FadeOutUp.duration(180).reduceMotion(ReduceMotion.System);

/**
 * Short transient top pill shown below the Promachos header when a dictation ends with
 * `no-speech` / an empty transcript.
 */
export function PromachosDictationNotice(props: {
  readonly threadKey: string;
  readonly top: number;
}) {
  const notice = usePromachosDictationNotice(props.threadKey);
  const reducedMotion = useReducedMotion();

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- announces the transient no-speech notice for screen readers once per notice
  useEffect(() => {
    if (!notice) return;
    AccessibilityInfo.announceForAccessibility(notice.message);
  }, [notice]);

  if (!notice) return null;

  return (
    <View
      pointerEvents="none"
      className="absolute inset-x-0 z-20 items-center px-4"
      style={{ top: props.top }}
    >
      <Animated.View
        key={notice.id}
        entering={reducedMotion ? undefined : NOTICE_ENTERING}
        exiting={reducedMotion ? undefined : NOTICE_EXITING}
        accessibilityRole="alert"
        accessibilityLiveRegion="polite"
        className="max-w-[280px] flex-row items-center rounded-full border border-border-subtle bg-card px-4 py-2 shadow-sm"
      >
        <Text numberOfLines={1} className="text-sm font-t3-medium text-foreground">
          {notice.message}
        </Text>
      </Animated.View>
    </View>
  );
}
