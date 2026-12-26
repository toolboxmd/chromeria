import { useState } from "react";
import { findNodeHandle } from "react-native";
import { useReanimatedFocusedInput } from "react-native-keyboard-controller";
import { runOnJS, useAnimatedReaction, useSharedValue } from "react-native-reanimated";

type ScrollViewNode = Parameters<typeof findNodeHandle>[0];

/** Whether a text input inside the attached scroll view has focus, such as a mail card field. */
export function useScrollViewInputFocus() {
  const { input } = useReanimatedFocusedInput();
  const scrollViewTag = useSharedValue<number | null>(null);
  const [focused, setFocused] = useState(false);
  useAnimatedReaction(
    () => input.value !== null && input.value.parentScrollViewTarget === scrollViewTag.value,
    (current, previous) => {
      if (current !== previous) runOnJS(setFocused)(current);
    },
  );
  const attachScrollView = (node: ScrollViewNode) => {
    scrollViewTag.set(findNodeHandle(node) ?? null);
  };
  return { focused, attachScrollView };
}
