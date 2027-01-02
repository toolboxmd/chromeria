import { lazy, Suspense, useSyncExternalStore } from "react";

import {
  isPromachosVoiceOverlayActive,
  subscribePromachosVoiceOverlayActive,
} from "./promachosVoiceOverlayGate";

const LazyOverlay = lazy(() =>
  import("./PromachosVoiceCallOverlay").then((module) => ({
    default: module.GlobalPromachosVoiceCallOverlay,
  })),
);

/**
 * Defers loading the Promachos voice call overlay, controller, WSOLA DSP, and language picker
 * until a voice call is actually started in this session.
 */
export function LazyGlobalPromachosVoiceCallOverlay() {
  const active = useSyncExternalStore(
    subscribePromachosVoiceOverlayActive,
    isPromachosVoiceOverlayActive,
    () => false,
  );
  if (!active) return null;
  return (
    <Suspense fallback={null}>
      <LazyOverlay />
    </Suspense>
  );
}
