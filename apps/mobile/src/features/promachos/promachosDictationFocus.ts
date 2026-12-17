import { useRef } from "react";
import { AccessibilityInfo, Platform, type ViewInstance } from "react-native";

function focusForScreenReader(view: ViewInstance | null) {
  if (!view) return;
  // TalkBack ignores a focus event while it has focus elsewhere; it always follows a hover.
  AccessibilityInfo.sendAccessibilityEvent(
    view,
    Platform.OS === "android" ? "viewHoverEnter" : "focus",
  );
}

/**
 * Hiding the draft row and swapping in the Promachos dictation bar drops screen reader focus, and
 * TalkBack then moves it to the header. Hand it to the control that replaced the one activated.
 */
export function useDictationAccessibilityFocus() {
  const startRef = useRef<ViewInstance>(null);
  const finishRef = useRef<ViewInstance>(null);
  return {
    startRef,
    finishRef,
    focusStart: () => focusForScreenReader(startRef.current),
    focusFinish: () => focusForScreenReader(finishRef.current),
  };
}
