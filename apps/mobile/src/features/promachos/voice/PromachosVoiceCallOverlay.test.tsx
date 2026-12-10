import { EnvironmentId, PromachosVoiceCallId, ThreadId } from "@t3tools/contracts";
import { AsyncResult } from "effect/reactivity";
import type { ReactNode } from "react";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";

import type { PromachosVoiceCallSnapshot } from "./promachosVoiceCallController";

const { mocks } = vi.hoisted(() => ({
  mocks: {
    snapshot: {
      sessionSeq: 1,
      phase: "listening",
      viewMode: "fullscreen",
      environmentId: "env-voice" as EnvironmentId,
      threadId: "thread-voice" as ThreadId,
      callId: "call-voice" as PromachosVoiceCallId,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1,
      language: "auto",
      activeServerVoice: "Puck",
      activeServerLanguage: "auto",
      nextCallOverrides: {},
      deferredSettingsNotice: null,
      muted: false,
      aecEnabled: true,
      inputLevel: 0.2,
      outputLevel: 0,
      startedAtMs: 1_000,
      errorBanner: null,
    } as PromachosVoiceCallSnapshot,
    canPersistSettings: true,
    updateSettings: vi.fn(),
    controller: {
      setViewMode: vi.fn(),
      dismissErrorBanner: vi.fn(),
      toggleMute: vi.fn(),
      endCall: vi.fn(() => Promise.resolve()),
      updateSettings: vi.fn(),
    },
  },
}));

vi.mock("react-native", () => {
  const Box = ({
    children,
    testID,
    style,
    className,
  }: {
    children?: ReactNode;
    testID?: string;
    style?: Record<string, unknown>;
    className?: string;
  }) => (
    <div
      data-testid={testID}
      data-classname={className}
      style={style as React.CSSProperties | undefined}
    >
      {children}
    </div>
  );
  return {
    Platform: { OS: "ios" },
    View: Box,
    ScrollView: Box,
    Modal: ({ children, visible }: { children?: ReactNode; visible?: boolean }) =>
      visible ? <div data-testid="voice-modal">{children}</div> : null,
    Pressable: ({
      children,
      onPress,
      accessibilityLabel,
      testID,
    }: {
      children?: ReactNode;
      onPress?: () => void;
      accessibilityLabel?: string;
      testID?: string;
    }) => (
      <button type="button" data-testid={testID} aria-label={accessibilityLabel} onClick={onPress}>
        {children}
      </button>
    ),
  };
});

vi.mock("react-native-gesture-handler", () => ({
  Gesture: {
    Pan: () => ({
      onEnd: () => ({}),
    }),
  },
  GestureDetector: ({ children }: { children?: ReactNode }) => <>{children}</>,
}));

vi.mock("react-native-worklets", () => ({
  scheduleOnRN: (fn: () => void) => fn(),
}));

vi.mock("react-native-safe-area-context", () => ({
  useSafeAreaInsets: () => ({ top: 47, bottom: 34, left: 0, right: 0 }),
}));

vi.mock("../../../components/ui/AppSymbol", () => ({
  SymbolView: ({ name }: { name: string }) => <span data-symbol={name} />,
}));

vi.mock("../../../components/ui/AppText", () => ({
  AppText: ({ children }: { children?: ReactNode }) => <span>{children}</span>,
}));

vi.mock("../../../components/ui/GlassSurface", () => ({
  GlassSurface: ({
    children,
    testID,
    fallbackClassName,
    className,
  }: {
    children?: ReactNode;
    testID?: string;
    fallbackClassName?: string;
    className?: string;
  }) => (
    <div
      data-testid={testID}
      data-glass-surface="true"
      data-fallback-classname={fallbackClassName}
      data-classname={className}
    >
      {children}
    </div>
  ),
}));

vi.mock("../../../components/ui/ListSection", () => ({
  ListSection: ({
    title,
    footer,
    children,
  }: {
    title?: string;
    footer?: string;
    children?: ReactNode;
  }) => (
    <section>
      {title ? <h2>{title}</h2> : null}
      {children}
      {footer ? <p>{footer}</p> : null}
    </section>
  ),
}));

vi.mock("../../../components/ui/ListActionRow", () => ({
  ListActionRow: ({
    label,
    detail,
    onPress,
  }: {
    label: string;
    detail?: string;
    onPress?: () => void;
  }) => (
    <button type="button" onClick={onPress}>
      {label}:{detail}
    </button>
  ),
}));

vi.mock("../../../components/ui/ListChoiceRow", () => ({
  ListChoiceRow: ({
    label,
    selected,
    onPress,
  }: {
    label: string;
    selected?: boolean;
    onPress?: () => void;
  }) => (
    <button type="button" aria-pressed={selected} onClick={onPress}>
      {label}
    </button>
  ),
}));

vi.mock("../../../i18n/formattingLocale", () => ({
  useFormattingLocale: () => "en-US",
}));

vi.mock("../../../state/server", () => ({
  serverEnvironment: { updateSettings: {} },
}));

vi.mock("../../../state/session", () => ({
  useEnvironmentScope: () => mocks.canPersistSettings,
}));

vi.mock("../../../state/use-atom-command", () => ({
  useAtomCommand: () => mocks.updateSettings,
}));

vi.mock("./promachosVoiceClient", () => ({
  usePromachosVoiceCall: () => ({
    snapshot: mocks.snapshot,
    isActive: mocks.snapshot.phase !== "idle",
    controller: mocks.controller,
  }),
}));

import { PromachosVoiceCallOverlay } from "./PromachosVoiceCallOverlay";

describe("PromachosVoiceCallOverlay", () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
    container = document.createElement("div");
    document.body.append(container);
    root = createRoot(container);

    mocks.snapshot = {
      sessionSeq: 1,
      phase: "listening",
      viewMode: "fullscreen",
      environmentId: EnvironmentId.make("env-voice"),
      threadId: ThreadId.make("thread-voice"),
      callId: PromachosVoiceCallId.make("call-voice"),
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1,
      language: "auto",
      activeServerVoice: "Puck",
      activeServerLanguage: "auto",
      nextCallOverrides: {},
      deferredSettingsNotice: null,
      muted: false,
      aecEnabled: true,
      inputLevel: 0.2,
      outputLevel: 0,
      startedAtMs: 1_000,
      errorBanner: null,
    };
    mocks.canPersistSettings = true;
    mocks.updateSettings.mockReset();
    mocks.updateSettings.mockResolvedValue(AsyncResult.success(undefined));
    mocks.controller.setViewMode.mockReset();
    mocks.controller.dismissErrorBanner.mockReset();
    mocks.controller.toggleMute.mockReset();
    mocks.controller.endCall.mockReset();
    mocks.controller.updateSettings.mockReset();
  });

  afterEach(async () => {
    await act(async () => {
      root.unmount();
    });
    container.remove();
  });

  async function renderOverlay() {
    await act(async () => {
      root.render(<PromachosVoiceCallOverlay />);
    });
  }

  function findButtonByText(text: string): HTMLButtonElement {
    const button = Array.from(container.querySelectorAll("button")).find(
      (candidate) => candidate.textContent === text,
    );
    if (!button) {
      throw new Error(`Button not found: ${text}`);
    }
    return button;
  }

  it("opens an in-modal picker inside fullscreen Modal and persists voice, speed, and language changes to server settings", async () => {
    await renderOverlay();

    // Voice picker
    await act(async () => {
      findButtonByText("Voice:Puck").click();
    });
    expect(container.querySelector('[data-testid="voice-call-picker"]')).not.toBeNull();
    await act(async () => {
      findButtonByText("Kore").click();
    });
    expect(container.querySelector('[data-testid="voice-call-picker"]')).toBeNull();
    expect(mocks.controller.updateSettings).toHaveBeenCalledWith({ voice: "Kore" });
    expect(mocks.updateSettings).toHaveBeenCalledWith({
      environmentId: "env-voice",
      input: { patch: { promachosVoice: { voice: "Kore" } } },
    });

    // Playback speed picker
    await act(async () => {
      findButtonByText("Playback speed:1×").click();
    });
    await act(async () => {
      findButtonByText("1.25×").click();
    });
    expect(mocks.controller.updateSettings).toHaveBeenCalledWith({ speed: 1.25 });
    expect(mocks.updateSettings).toHaveBeenCalledWith({
      environmentId: "env-voice",
      input: { patch: { promachosVoice: { speed: 1.25 } } },
    });

    // Language picker
    await act(async () => {
      findButtonByText("Language:Auto").click();
    });
    await act(async () => {
      findButtonByText("Polski").click();
    });
    expect(mocks.controller.updateSettings).toHaveBeenCalledWith({ language: "pl" });
    expect(mocks.updateSettings).toHaveBeenCalledWith({
      environmentId: "env-voice",
      input: { patch: { promachosVoice: { language: "pl" } } },
    });
  });

  it("updates the active call without persisting to server settings when lacking settings:write scope, and ignores persistence rejections", async () => {
    mocks.canPersistSettings = false;
    await renderOverlay();

    await act(async () => {
      findButtonByText("Voice:Puck").click();
    });
    await act(async () => {
      findButtonByText("Fenrir").click();
    });
    expect(mocks.controller.updateSettings).toHaveBeenCalledWith({ voice: "Fenrir" });
    expect(mocks.updateSettings).not.toHaveBeenCalled();

    // Persistence failure must not throw or interrupt the call.
    mocks.canPersistSettings = true;
    mocks.updateSettings.mockRejectedValueOnce(new Error("network offline"));
    await renderOverlay();
    await act(async () => {
      findButtonByText("Voice:Puck").click();
    });
    await act(async () => {
      findButtonByText("Aoede").click();
    });
    expect(mocks.controller.updateSettings).toHaveBeenCalledWith({ voice: "Aoede" });
    expect(mocks.updateSettings).toHaveBeenCalledOnce();
    expect(container.querySelector('[data-testid="voice-call-picker"]')).toBeNull();
  });

  it("renders the floating island inside GlassSurface below the header using the waveform icon", async () => {
    mocks.snapshot = { ...mocks.snapshot, viewMode: "island" };
    await renderOverlay();

    const island = container.querySelector<HTMLElement>('[data-testid="voice-call-island"]');
    expect(island).not.toBeNull();
    expect(island?.getAttribute("data-glass-surface")).toBe("true");
    expect(island?.getAttribute("data-fallback-classname")).toBe("bg-grouped-card");
    // Positioned below safe area (47) + iOS header clearance (56) = 103px.
    const wrapper = island?.parentElement;
    expect(wrapper?.style.paddingTop).toBe("103px");
    expect(container.querySelector('[data-symbol="waveform"]')).not.toBeNull();
    expect(container.querySelector('[data-symbol="speaker.wave.2"]')).toBeNull();
  });
});
