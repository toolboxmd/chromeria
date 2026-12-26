import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PromachosVoiceCallId } from "@t3tools/contracts/promachosVoice";
import * as AsyncResult from "effect/reactivity/AsyncResult";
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
    barInset: 91,
    updateSettings: vi.fn(),
    fetchTranscript: vi.fn(),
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
    accessibilityViewIsModal,
    importantForAccessibility,
    "aria-hidden": ariaHidden,
  }: {
    children?: ReactNode;
    testID?: string;
    style?: Record<string, unknown>;
    className?: string;
    accessibilityViewIsModal?: boolean;
    importantForAccessibility?: string;
    "aria-hidden"?: boolean;
  }) => (
    <div
      data-testid={testID}
      data-classname={className}
      data-accessibility-view-is-modal={
        accessibilityViewIsModal === undefined ? undefined : String(accessibilityViewIsModal)
      }
      data-important-for-accessibility={importantForAccessibility}
      aria-hidden={ariaHidden}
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
      accessibilityValue,
      accessibilityLiveRegion,
      testID,
      className,
    }: {
      children?: ReactNode;
      onPress?: () => void;
      accessibilityLabel?: string;
      accessibilityValue?: { readonly text?: string };
      accessibilityLiveRegion?: string;
      testID?: string;
      className?: string;
    }) => (
      <button
        type="button"
        data-testid={testID}
        data-classname={className}
        data-accessibility-value-text={accessibilityValue?.text}
        data-accessibility-live-region={accessibilityLiveRegion}
        aria-label={accessibilityLabel}
        onClick={onPress}
      >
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
  AppText: ({ children, className }: { children?: ReactNode; className?: string }) => (
    <span data-classname={className}>{children}</span>
  ),
}));

vi.mock("../../../components/ui/AppActivityIndicator", () => ({
  AppActivityIndicator: () => <span data-testid="activity-indicator" />,
}));

vi.mock("../../../components/ui/Button", () => ({
  Button: ({ label, onPress }: { label: string; onPress?: () => void }) => (
    <button type="button" onClick={onPress}>
      {label}
    </button>
  ),
}));

vi.mock("../../../components/ui/useBarInset", () => ({
  useBarInset: () => mocks.barInset,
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
  fetchPromachosVoiceCallTranscript: (...args: unknown[]) => mocks.fetchTranscript(...args),
  usePromachosVoiceLevels: () => ({
    inputLevel: mocks.snapshot.inputLevel,
    outputLevel: mocks.snapshot.outputLevel,
  }),
  usePromachosVoiceCall: () => ({
    snapshot: mocks.snapshot,
    isActive: mocks.snapshot.phase !== "idle",
    controller: mocks.controller,
  }),
}));

import { PromachosVoiceCallOverlay } from "./PromachosVoiceCallOverlay";
import { PromachosVoiceTranscriptSheet } from "./PromachosVoiceTranscriptSheet";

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
    mocks.barInset = 91;
    mocks.updateSettings.mockReset();
    mocks.updateSettings.mockResolvedValue(AsyncResult.success(undefined));
    mocks.fetchTranscript.mockReset();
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

  it("renders the floating island inside GlassSurface using useBarInset clearance and expands from the status row", async () => {
    using _now = vi.spyOn(Date, "now").mockReturnValue(12_000);
    mocks.snapshot = { ...mocks.snapshot, viewMode: "island", startedAtMs: 1_000 };
    await renderOverlay();

    const island = container.querySelector<HTMLElement>('[data-testid="voice-call-island"]');
    expect(island).not.toBeNull();
    expect(island?.getAttribute("data-glass-surface")).toBe("true");
    // Positioned below useBarInset() (91) + 12 = 103px.
    const wrapper = island?.parentElement;
    expect(wrapper?.style.paddingTop).toBe("103px");
    expect(container.querySelector('[data-symbol="waveform"]')).not.toBeNull();
    expect(container.querySelector('[data-symbol="speaker.wave.2"]')).toBeNull();

    // Row 2 carries the status/timer cleanly separated from the waveform row, exposes live phase
    // and duration to screen readers via accessibilityValue without a live region, and expands on press.
    const statusRow = container.querySelector<HTMLButtonElement>(
      '[data-testid="voice-call-island-status"]',
    );
    expect(statusRow?.getAttribute("aria-label")).toBe("Expand voice call");
    expect(statusRow?.getAttribute("data-accessibility-value-text")).toBe("Listening, 00:11");
    expect(statusRow?.getAttribute("data-accessibility-live-region")).toBeNull();
    expect(statusRow?.textContent).toContain("Promachos");
    expect(statusRow?.textContent).toContain("Listening");
    await act(async () => {
      statusRow?.click();
    });
    expect(mocks.controller.setViewMode).toHaveBeenCalledWith("fullscreen");

    // Scaled Android toolbar inset (e.g. 104px) shifts both the floating island and error-banner-only view.
    mocks.barInset = 104;
    await renderOverlay();
    expect(
      container.querySelector<HTMLElement>('[data-testid="voice-call-island"]')?.parentElement
        ?.style.paddingTop,
    ).toBe("116px");

    mocks.snapshot = {
      ...mocks.snapshot,
      phase: "idle",
      errorBanner: { code: "ws_closed", message: "Voice call disconnected." },
    };
    await renderOverlay();
    const errorWrapper = container.firstElementChild as HTMLElement | null;
    expect(errorWrapper?.style.paddingTop).toBe("116px");
  });

  it("uses a single shared 1 Hz interval while the voice call island is mounted", async () => {
    using setIntervalSpy = vi.spyOn(globalThis, "setInterval");
    mocks.snapshot = { ...mocks.snapshot, viewMode: "island", startedAtMs: 1_000 };
    await renderOverlay();
    expect(setIntervalSpy).toHaveBeenCalledTimes(1);
  });

  it("isolates the in-modal picker from screen readers and restores underlying controls on close", async () => {
    await renderOverlay();

    const content = container.querySelector<HTMLElement>(
      '[data-testid="voice-call-fullscreen-content"]',
    );
    expect(content?.getAttribute("data-important-for-accessibility")).toBe("auto");
    expect(content?.getAttribute("aria-hidden")).toBe("false");

    await act(async () => {
      findButtonByText("Voice:Puck").click();
    });

    const picker = container.querySelector<HTMLElement>('[data-testid="voice-call-picker"]');
    expect(picker?.getAttribute("data-accessibility-view-is-modal")).toBe("true");
    expect(content?.getAttribute("data-important-for-accessibility")).toBe("no-hide-descendants");
    expect(content?.getAttribute("aria-hidden")).toBe("true");

    await act(async () => {
      container.querySelector<HTMLButtonElement>('button[aria-label="Close Voice"]')?.click();
    });

    expect(container.querySelector('[data-testid="voice-call-picker"]')).toBeNull();
    expect(content?.getAttribute("data-important-for-accessibility")).toBe("auto");
    expect(content?.getAttribute("aria-hidden")).toBe("false");
  });

  it("renders PromachosVoiceTranscriptSheet with valid theme tokens (bg-screen, font-t3-bold, promachos bubble surfaces)", async () => {
    mocks.fetchTranscript.mockResolvedValue({
      callId: PromachosVoiceCallId.make("call-voice"),
      threadId: ThreadId.make("thread-voice"),
      title: "Morning sync",
      model: "gemini-4-live",
      voice: "Puck",
      startedAt: "2026-12-10T06:00:00.000Z",
      endedAt: "2026-12-10T06:02:15.000Z",
      durationSeconds: 135,
      entries: [
        {
          id: "e-1",
          seq: 1,
          speaker: "user",
          text: "Hello Promachos",
          createdAt: "2026-12-10T06:00:05.000Z",
        },
        {
          id: "e-2",
          seq: 2,
          speaker: "assistant",
          text: "Ready when you are.",
          createdAt: "2026-12-10T06:00:08.000Z",
        },
      ],
    });

    await act(async () => {
      root.render(
        <PromachosVoiceTranscriptSheet
          visible
          environmentId={EnvironmentId.make("env-voice")}
          threadId={ThreadId.make("thread-voice")}
          receipt={{
            callId: PromachosVoiceCallId.make("call-voice"),
            title: "Morning sync",
            durationSeconds: 135,
            startedAt: "2026-12-10T06:00:00.000Z",
            endedAt: "2026-12-10T06:02:15.000Z",
            entryCount: 2,
          }}
          onClose={() => {}}
        />,
      );
    });

    const sheet = container.querySelector<HTMLElement>('[data-testid="voice-transcript-sheet"]');
    expect(sheet?.getAttribute("data-classname")).toContain("bg-screen");
    expect(sheet?.getAttribute("data-classname")).not.toContain("bg-background");

    const allClassNames = Array.from(container.querySelectorAll<HTMLElement>("[data-classname]"))
      .map((node) => node.getAttribute("data-classname") ?? "")
      .join(" ");
    expect(allClassNames).not.toContain("bg-background");
    expect(allClassNames).not.toContain("bg-surface");
    expect(allClassNames).not.toContain("font-t3-semibold");
    expect(allClassNames).toContain("font-t3-bold");
    expect(allClassNames).toContain("bg-promachos-outbound");
    expect(allClassNames).toContain("bg-promachos-inbound");
  });
});
