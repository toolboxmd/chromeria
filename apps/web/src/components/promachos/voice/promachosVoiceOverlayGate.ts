let active = false;
const listeners = new Set<() => void>();

export function activatePromachosVoiceOverlay(): void {
  if (active) return;
  active = true;
  for (const listener of listeners) {
    listener();
  }
}

export function subscribePromachosVoiceOverlayActive(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function isPromachosVoiceOverlayActive(): boolean {
  return active;
}
