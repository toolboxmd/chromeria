import { act, type ReactNode, useImperativeHandle } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it, vi } from "vite-plus/test";

interface MockSwipeableHarness {
  offset: number;
  tapToClose: boolean;
  resetCalls: number;
  closeCalls: number;
  methods: {
    close: () => void;
    openLeft: () => void;
    openRight: () => void;
    reset: () => void;
  };
  onSwipeableOpenStartDrag?: (direction: "left" | "right") => void;
  onSwipeableWillOpen?: (direction: "left" | "right") => void;
  onSwipeableOpen?: (direction: "left" | "right") => void;
  onSwipeableClose?: (direction: "left" | "right") => void;
}

const state = {
  harness: null as MockSwipeableHarness | null,
};

function resetHarnessState() {
  state.harness = null;
}

vi.mock("gt-react-native", () => ({
  msg: (strings: TemplateStringsArray) => strings.join(""),
  useMessages: () => (value: unknown) => String(value),
}));

vi.mock("expo-haptics", () => ({
  ImpactFeedbackStyle: { Medium: "medium" },
  impactAsync: vi.fn(),
}));

vi.mock("react-native", () => ({
  Platform: { OS: "ios" },
  StyleSheet: { flatten: (style: unknown) => style },
  Pressable: (props: { children?: ReactNode; onPress?: () => void }) => (
    <button type="button" onClick={props.onPress}>
      {props.children}
    </button>
  ),
  View: (props: { children?: ReactNode }) => <div>{props.children}</div>,
  useWindowDimensions: () => ({ width: 393, height: 852, fontScale: 1, scale: 3 }),
}));

vi.mock("react-native-reanimated", () => {
  const AnimatedView = (props: { children?: ReactNode }) => <div>{props.children}</div>;
  return {
    default: { View: AnimatedView },
    Easing: { out: () => () => 0, cubic: () => 0 },
    Extrapolation: { CLAMP: "clamp" },
    ReduceMotion: { System: "system" },
    cancelAnimation: vi.fn(),
    interpolate: () => 0,
    runOnJS:
      <T extends (...args: never[]) => unknown>(fn: T) =>
      (...args: Parameters<T>) =>
        fn(...args),
    runOnUI:
      <T extends (...args: never[]) => unknown>(fn: T) =>
      (...args: Parameters<T>) =>
        fn(...args),
    useAnimatedReaction: vi.fn(),
    useAnimatedStyle: () => ({}),
    useSharedValue: <T,>(initial: T) => ({
      value: initial,
      set(next: T) {
        this.value = next;
      },
    }),
    withTiming: (toValue: number) => toValue,
  };
});

vi.mock("react-native-gesture-handler/ReanimatedSwipeable", () => {
  const SwipeDirection = { LEFT: "left", RIGHT: "right" } as const;
  function MockReanimatedSwipeable(props: {
    ref?: React.Ref<MockSwipeableHarness["methods"]>;
    children?: ReactNode;
    onSwipeableOpenStartDrag?: (direction: "left" | "right") => void;
    onSwipeableWillOpen?: (direction: "left" | "right") => void;
    onSwipeableOpen?: (direction: "left" | "right") => void;
    onSwipeableClose?: (direction: "left" | "right") => void;
  }) {
    if (state.harness === null) {
      const harness: MockSwipeableHarness = {
        offset: 0,
        tapToClose: false,
        resetCalls: 0,
        closeCalls: 0,
        methods: {
          close() {
            harness.closeCalls += 1;
            harness.offset = 0;
            harness.tapToClose = false;
          },
          openLeft() {
            harness.offset = 58;
            harness.tapToClose = true;
          },
          openRight() {
            harness.offset = -58;
            harness.tapToClose = true;
          },
          reset() {
            harness.resetCalls += 1;
            harness.offset = 0;
          },
        },
      };
      state.harness = harness;
    }
    const harness = state.harness;
    harness.onSwipeableOpenStartDrag = props.onSwipeableOpenStartDrag;
    harness.onSwipeableWillOpen = props.onSwipeableWillOpen;
    harness.onSwipeableOpen = props.onSwipeableOpen;
    harness.onSwipeableClose = props.onSwipeableClose;
    useImperativeHandle(props.ref, () => harness.methods, [harness]);
    return <div>{props.children}</div>;
  }
  return {
    default: MockReanimatedSwipeable,
    SwipeDirection,
  };
});

vi.mock("../../components/ui/AppSymbol", () => ({
  SymbolView: () => null,
}));

vi.mock("../../components/ui/AppText", () => ({
  AppText: (props: { children?: ReactNode }) => <span>{props.children}</span>,
}));

vi.mock("../../components/ui/Menu", () => ({
  Menu: (props: { children?: ReactNode }) => <div>{props.children}</div>,
}));

vi.mock("../settings/appearance/useScaledTextRole", () => ({
  useScaledTextRole: () => ({ lineHeight: 14, fontSize: 11 }),
}));

import { ThreadSwipeable } from "./thread-swipe-actions";

const primaryAction = {
  accessibilityLabel: "Settle Thread",
  icon: "checkmark" as const,
  label: "Settle",
  onPress: vi.fn(),
};

const snoozeAction = {
  accessibilityLabel: "Choose when to snooze Thread",
  icon: "clock" as const,
  label: "Snooze",
  onPress: vi.fn(),
};

function setup() {
  resetHarnessState();
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
  const container = document.createElement("div");
  const root = createRoot(container);
  const onRowPress = vi.fn();
  const onParentWillOpen = vi.fn();

  function renderRow(overrides?: {
    readonly leftAction?: typeof snoozeAction | null;
    readonly secondaryAction?: typeof snoozeAction | null;
  }) {
    act(() => {
      root.render(
        <ThreadSwipeable
          backgroundColor="#000"
          fullSwipeAction="primary"
          fullSwipeWidth={361}
          leftAction={overrides?.leftAction}
          onDelete={vi.fn()}
          onSwipeableWillOpen={onParentWillOpen}
          primaryAction={primaryAction}
          secondaryAction={overrides?.secondaryAction}
          threadKey="env-1:thread-1"
          threadTitle="Thread"
        >
          {() => (
            <button data-row-press="true" type="button" onClick={onRowPress}>
              Row
            </button>
          )}
        </ThreadSwipeable>,
      );
    });
  }

  /** Mirrors RNGH ReanimatedSwipeable: tap closes when tapToClose is true, else reaches child. */
  function tapRow() {
    const harness = state.harness!;
    if (harness.tapToClose) {
      act(() => {
        harness.methods.close();
      });
      return;
    }
    const button = container.querySelector<HTMLButtonElement>("[data-row-press]");
    act(() => {
      button?.click();
    });
  }

  return {
    get harness() {
      return state.harness!;
    },
    onRowPress,
    onParentWillOpen,
    renderRow,
    tapRow,
    [Symbol.dispose]() {
      act(() => root.unmount());
      resetHarnessState();
    },
  };
}

describe("ThreadSwipeable left-tray availability and caller preservation", () => {
  it("resets an open left tray when leftAction becomes null after open callbacks so the next tap reaches the row", () => {
    using view = setup();
    view.renderRow({ leftAction: snoozeAction, secondaryAction: null });

    // Native RNGH opens the left tray and delivers open callbacks to JS.
    act(() => {
      view.harness.offset = 58;
      view.harness.tapToClose = true;
      view.harness.onSwipeableOpenStartDrag?.("right");
      view.harness.onSwipeableWillOpen?.("right");
    });

    // Pending approval arrives: thread stays active, leftAction disappears.
    view.renderRow({ leftAction: null, secondaryAction: null });

    expect(view.harness.resetCalls).toBeGreaterThan(0);
    expect(view.harness.closeCalls).toBeGreaterThan(0);
    expect(view.harness.offset).toBe(0);
    expect(view.harness.tapToClose).toBe(false);

    view.tapRow();
    expect(view.onRowPress).toHaveBeenCalledTimes(1);
  });

  it("resets the row when leftAction becomes null before late WillOpen/Open callbacks arrive", () => {
    using view = setup();
    view.renderRow({ leftAction: snoozeAction, secondaryAction: null });

    // Native RNGH commits the open offset/tap-to-close before JS receives WillOpen.
    view.harness.offset = 58;
    view.harness.tapToClose = true;

    // Pending approval commits first, dropping leftAction while openSide is still null.
    view.renderRow({ leftAction: null, secondaryAction: null });
    expect(view.harness.offset).toBe(58);

    // Late WillOpen arrives for the now-absent left tray and must reset/close the row.
    act(() => {
      view.harness.onSwipeableWillOpen?.("right");
    });

    expect(view.harness.resetCalls).toBeGreaterThan(0);
    expect(view.harness.closeCalls).toBeGreaterThan(0);
    expect(view.harness.offset).toBe(0);
    expect(view.harness.tapToClose).toBe(false);

    view.tapRow();
    expect(view.onRowPress).toHaveBeenCalledTimes(1);
  });

  it("preserves parent notification when dragging right on a closed row without leftAction", () => {
    using view = setup();
    view.renderRow({ leftAction: undefined, secondaryAction: snoozeAction });

    act(() => {
      view.harness.onSwipeableOpenStartDrag?.("right");
    });

    expect(view.onParentWillOpen).toHaveBeenCalledWith(view.harness.methods);
    expect(view.harness.resetCalls).toBe(0);
    expect(view.harness.closeCalls).toBe(0);
  });

  it("keeps an open right tray open when only its secondaryAction disappears", () => {
    using view = setup();
    view.renderRow({ leftAction: undefined, secondaryAction: snoozeAction });

    act(() => {
      view.harness.offset = -116;
      view.harness.tapToClose = true;
      view.harness.onSwipeableOpenStartDrag?.("left");
      view.harness.onSwipeableWillOpen?.("left");
    });

    view.renderRow({ leftAction: undefined, secondaryAction: null });

    expect(view.harness.resetCalls).toBe(0);
    expect(view.harness.closeCalls).toBe(0);
    expect(view.harness.offset).toBe(-116);
  });
});
