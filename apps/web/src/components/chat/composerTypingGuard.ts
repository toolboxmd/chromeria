export const COMPOSER_TYPING_IDLE_MS = 1500;

export function createComposerTypingGuardState() {
  return {
    seen: new Set<string>(),
    held: new Set<string>(),
    focused: false,
    dictating: false,
    lastTypedAt: -Infinity,
  };
}

type TypingGuardEvent =
  | { type: "requests"; requestIds: readonly string[]; now: number }
  | { type: "type"; now: number }
  | { type: "dictation"; active: boolean; now: number }
  | { type: "focus" | "blur" | "send" | "idle" };

export function updateComposerTypingGuard(
  state: ReturnType<typeof createComposerTypingGuardState>,
  event: TypingGuardEvent,
) {
  switch (event.type) {
    case "requests": {
      const seen = new Set(state.seen);
      const held = new Set([...state.held].filter((id) => event.requestIds.includes(id)));
      for (const id of event.requestIds) {
        if (
          !seen.has(id) &&
          (state.dictating ||
            (state.focused && event.now - state.lastTypedAt < COMPOSER_TYPING_IDLE_MS))
        ) {
          held.add(id);
        }
        seen.add(id);
      }
      return {
        ...state,
        seen,
        held:
          held.size === state.held.size && [...held].every((id) => state.held.has(id))
            ? state.held
            : held,
      };
    }
    case "type":
      return { ...state, lastTypedAt: event.now };
    case "dictation": {
      if (state.dictating === event.active) return state;
      if (event.active) {
        return { ...state, dictating: true, lastTypedAt: -Infinity };
      }
      const keepHeld = event.now - state.lastTypedAt < COMPOSER_TYPING_IDLE_MS;
      return {
        ...state,
        dictating: false,
        held: keepHeld || state.held.size === 0 ? state.held : new Set<string>(),
      };
    }
    case "focus":
      return { ...state, focused: true };
    case "blur":
      return {
        ...state,
        held: state.dictating || state.held.size === 0 ? state.held : new Set<string>(),
        lastTypedAt: -Infinity,
        focused: false,
      };
    case "idle":
      if (state.dictating) return state;
      return {
        ...state,
        held: state.held.size === 0 ? state.held : new Set<string>(),
        lastTypedAt: -Infinity,
      };
    case "send":
      return {
        ...state,
        held: state.held.size === 0 ? state.held : new Set<string>(),
        lastTypedAt: -Infinity,
      };
  }
}
