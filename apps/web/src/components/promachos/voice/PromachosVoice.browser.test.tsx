import { mSource } from "gt-react";
import "~/index.css";

import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  PromachosVoiceCallId,
  type PromachosStartVoiceCallResult,
  type PromachosVoiceCallTranscript,
} from "@t3tools/contracts/promachosVoice";
import {
  DEFAULT_SERVER_SETTINGS,
  type ServerSettings,
  type ServerSettingsPatch,
} from "@t3tools/contracts/settings";
import { CloudSpeechProvider } from "@t3tools/contracts/speech";
import { RegistryContext } from "@effect/atom-react";
import * as Atom from "effect/reactivity/Atom";
import { useState } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { appAtomRegistry } from "../../../rpc/atomRegistry";
import { render } from "../../../../test/render";
import { ComposerPrimaryActions } from "../../chat/ComposerPrimaryActions";
import { PromachosVoiceSettingsSection } from "../../settings/PromachosVoiceSettingsSection";
import { PromachosNoticeLine } from "../PromachosChrome";
import { startPromachosDuplexAudio, type PromachosDuplexAudioSession } from "./duplexAudioEngine";
import { PromachosComposerCallButton } from "./PromachosComposerCallButton";
import { PromachosVoiceCallOverlay } from "./PromachosVoiceCallOverlay";
import {
  PromachosVoiceController,
  type PromachosVoiceSocketLike,
} from "./promachosVoiceController";
import workletUrl from "./promachosVoiceWorklet.ts?worker&url";
import { float32ToPcm16 } from "./wsolaTimeStretch";

const ENV_ID = EnvironmentId.make("env-voice-test");
const THREAD_ID = ThreadId.make("thread-promachos-voice");
const CALL_ID = PromachosVoiceCallId.make("call-browser-1");

const mockServerConfigAtom = Atom.make({
  settings: {
    ...DEFAULT_SERVER_SETTINGS,
    cloudSpeechCredentials: {
      ...DEFAULT_SERVER_SETTINGS.cloudSpeechCredentials,
      gemini: "••••••" as string,
    },
  },
});

const mockState = {
  settings: { ...DEFAULT_SERVER_SETTINGS } as ServerSettings,
  canWrite: true,
  connected: true,
  updateCalls: [] as ServerSettingsPatch[],
};

function setMockGeminiKey(value: string) {
  appAtomRegistry.set(mockServerConfigAtom, {
    settings: {
      ...DEFAULT_SERVER_SETTINGS,
      cloudSpeechCredentials: {
        ...DEFAULT_SERVER_SETTINGS.cloudSpeechCredentials,
        gemini: value,
      },
    },
  });
}

function setupMocks() {
  mockState.settings = {
    ...DEFAULT_SERVER_SETTINGS,
    cloudSpeechCredentials: {
      ...DEFAULT_SERVER_SETTINGS.cloudSpeechCredentials,
      gemini: "",
    },
    promachosVoice: {
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
    },
  };
  mockState.canWrite = true;
  mockState.connected = true;
  mockState.updateCalls = [];
  setMockGeminiKey("••••••");
}

vi.mock("../../settings/SettingsScopeContext", () => ({
  useOptionalSettingsScope: () => ({
    scope: { kind: "environment", environmentId: ENV_ID, label: "Local" },
    environment: {
      environmentId: ENV_ID,
      label: "Local",
      serverConfig: {
        settings: mockState.settings,
        secretReferences: false,
      },
    },
    connectedEnvironments: mockState.connected ? [{ environmentId: ENV_ID }] : [],
    environments: [{ environmentId: ENV_ID }],
    targets: [],
    target: { settings: mockState.settings },
    deviceOnly: false,
  }),
}));

vi.mock("../../settings/useScopedSettings", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../settings/useScopedSettings")>();
  return {
    ...actual,
    useScopedSettings: () => mockState.settings,
    useScopedSettingsWriteAllowed: () => mockState.canWrite,
    useScopedSettingsMixed: () => false,
    useScopedSettingSource: () => null,
    useClearScopedSettings: () => () => {},
    useClearProjectOverrides: () => () => {},
    useUpdateScopedSettings: () => (patch: ServerSettingsPatch) => {
      mockState.updateCalls.push(patch);
      if (patch.cloudSpeechCredentials?.gemini !== undefined) {
        mockState.settings = {
          ...mockState.settings,
          cloudSpeechCredentials: {
            ...mockState.settings.cloudSpeechCredentials,
            gemini: patch.cloudSpeechCredentials.gemini ? "••••••" : "",
          },
        };
      }
      if (patch.promachosVoice !== undefined) {
        mockState.settings = {
          ...mockState.settings,
          promachosVoice: {
            ...mockState.settings.promachosVoice,
            ...patch.promachosVoice,
          },
        };
      }
    },
  };
});

vi.mock("../../../state/session", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../../state/session")>();
  return {
    ...actual,
    useEnvironmentScope: () => true,
    useEnvironmentsWithScope: () => new Set([ENV_ID]),
  };
});

const mockTranscriptRpc =
  vi.fn<
    (
      environmentId: EnvironmentId,
      input: { readonly threadId: ThreadId; readonly callId: PromachosVoiceCallId },
    ) => Promise<PromachosVoiceCallTranscript>
  >();

vi.mock("./promachosVoiceRpc", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./promachosVoiceRpc")>();
  return {
    ...actual,
    getPromachosVoiceCallTranscript: (
      environmentId: EnvironmentId,
      input: { readonly threadId: ThreadId; readonly callId: PromachosVoiceCallId },
    ) => mockTranscriptRpc(environmentId, input),
  };
});

vi.mock("../../../state/server", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../../state/server")>();
  return {
    ...actual,
    serverEnvironment: {
      ...actual.serverEnvironment,
      configValueAtom: () => mockServerConfigAtom,
    },
  };
});

function createFakeSocket() {
  const sent: Array<string | ArrayBuffer> = [];
  const closed: Array<{ code?: number | undefined; reason?: string | undefined }> = [];
  const socket: PromachosVoiceSocketLike = {
    readyState: 1,
    binaryType: "arraybuffer",
    onopen: null,
    onmessage: null,
    onerror: null,
    onclose: null,
    send(data) {
      if (typeof data === "string" || data instanceof ArrayBuffer) {
        sent.push(data);
      }
    },
    close(code, reason) {
      closed.push({ code, reason });
    },
  };
  return {
    socket,
    sent,
    closed,
    receiveJson(frame: unknown) {
      socket.onmessage?.({ data: JSON.stringify(frame) } as MessageEvent);
    },
  };
}

function createFakeAudio() {
  const drainPlayback = vi.fn();
  const flushPlayback = vi.fn();
  const setSpeed = vi.fn();
  const setMuted = vi.fn();
  const dispose = vi.fn();
  const session: PromachosDuplexAudioSession = {
    pushPlaybackPcm24k: vi.fn(),
    drainPlayback,
    flushPlayback,
    setSpeed,
    setMuted,
    dispose,
  };
  return { session, drainPlayback, flushPlayback, setSpeed, setMuted, dispose };
}

describe("Promachos real-time voice call UI", () => {
  it("Settings -> Speech: saves/clears redacted Gemini API key, excludes Gemini from batch STT dropdown, and edits Promachos voice defaults", async () => {
    setupMocks();
    // Gemini must never be listed in batch HTTP STT CloudSpeechProvider
    expect(CloudSpeechProvider.literals).not.toContain("gemini");

    function SettingsHarness() {
      const [tick, setTick] = useState(0);
      return (
        <div data-tick={tick}>
          <PromachosVoiceSettingsSection />
          <button type="button" onClick={() => setTick((t) => t + 1)}>
            Refresh
          </button>
        </div>
      );
    }

    await using screen = await render(<SettingsHarness />);
    const keyInput = screen.getByLabelText("Gemini API key");
    await expect.element(keyInput).toBeVisible();

    await userEvent.type(keyInput, "AIzaSyTestKey1234567890");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    expect(mockState.updateCalls).toContainEqual({
      cloudSpeechCredentials: { gemini: "AIzaSyTestKey1234567890" },
    });
    // Plaintext is cleared from the input after saving
    await expect.element(keyInput).toHaveValue("");

    // Re-render to reflect redacted server state and verify Clear works
    await userEvent.click(screen.getByRole("button", { name: "Refresh" }));
    const clearBtn = screen.getByRole("button", { name: "Clear" });
    await expect.element(clearBtn).toBeVisible();
    await userEvent.click(clearBtn);
    expect(mockState.updateCalls).toContainEqual({
      cloudSpeechCredentials: { gemini: "" },
    });

    // Live model defaults to gemini-4-live and can be edited
    const modelInput = screen.getByLabelText("Promachos Live model");
    await expect.element(modelInput).toHaveValue("gemini-4-live");
    await userEvent.clear(modelInput);
    await userEvent.type(modelInput, "gemini-4-live-preview{Enter}");
    expect(mockState.updateCalls).toContainEqual({
      promachosVoice: { model: "gemini-4-live-preview" },
    });
  });

  it("Promachos composer shows voice-call button when empty, switches to Send when typing, disables cleanly when unconfigured/read-only, and leaves Code mode unchanged", async () => {
    setupMocks();

    function ComposerHarness({
      promachos,
      canOperateThread = true,
    }: {
      promachos: boolean;
      canOperateThread?: boolean;
    }) {
      const [text, setText] = useState("");
      return (
        <RegistryContext.Provider value={appAtomRegistry}>
          <div>
            <input
              aria-label="Draft message"
              value={text}
              onChange={(e) => setText(e.target.value)}
            />
            <ComposerPrimaryActions
              plainSend={promachos}
              compact={false}
              canOperateThread={canOperateThread}
              pendingAction={null}
              isRunning={false}
              canInterrupt={false}
              isSendBusy={false}
              sendDisabledReason={null}
              isEnvironmentUnavailable={false}
              isPreparingWorktree={false}
              hasSendableContent={text.trim().length > 0}
              onPreviousPendingQuestion={() => {}}
              onInterrupt={() => {}}
              emptyPrimaryAction={
                promachos ? (
                  <PromachosComposerCallButton
                    environmentId={ENV_ID}
                    threadId={THREAD_ID}
                    isLocalDraftThread={false}
                    canOperateThread={canOperateThread}
                    isEnvironmentUnavailable={false}
                  />
                ) : undefined
              }
            />
          </div>
        </RegistryContext.Provider>
      );
    }

    await using screen = await render(<ComposerHarness promachos />);
    const callBtn = screen.getByRole("button", { name: "Start voice call" });
    await expect.element(callBtn).toBeEnabled();

    // Typing switches cleanly to Send
    await userEvent.type(screen.getByLabelText("Draft message"), "Hello Promachos");
    await expect.element(screen.getByRole("button", { name: "Submit message" })).toBeVisible();
    expect(screen.container.querySelector("[data-promachos-voice-call-button]")).toBeNull();

    // Read-only disables voice-call button with clear explanation
    await screen.rerender(<ComposerHarness promachos canOperateThread={false} />);
    await userEvent.clear(screen.getByLabelText("Draft message"));
    const readOnlyBtn = screen.getByRole("button", {
      name: "This connection is read-only and cannot start a voice call.",
    });
    await expect.element(readOnlyBtn).toBeDisabled();

    // Unconfigured Gemini API key disables voice-call button with guidance to Settings -> Speech
    setMockGeminiKey("");
    await screen.rerender(<ComposerHarness promachos canOperateThread />);
    const noKeyBtn = screen.getByRole("button", {
      name: "Add a Gemini API key in Settings → Speech to start a Promachos voice call.",
    });
    await expect.element(noKeyBtn).toBeDisabled();

    // Code mode never shows the voice-call button
    setMockGeminiKey("••••••");
    await screen.rerender(<ComposerHarness promachos={false} canOperateThread />);
    expect(screen.container.querySelector("[data-promachos-voice-call-button]")).toBeNull();
    await expect.element(screen.getByRole("button", { name: "Submit message" })).toBeVisible();
  });

  it("renders floating call bar with typeable composer underneath, expands to full-screen settings, flushes on barge-in, and tears down on hangup", async () => {
    setupMocks();
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    const started: PromachosStartVoiceCallResult = {
      callId: CALL_ID,
      threadId: THREAD_ID,
      wsPath: "/ws/promachos-voice",
      token: "tok-browser",
      expiresAt: "2026-12-10T06:00:00.000Z",
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
    };

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockResolvedValue(started),
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-browser",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });

    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      threadTitle: "Voice test",
    });
    fakeSock.receiveJson({ type: "state", state: "speaking" });

    await using screen = await render(
      <div className="relative flex h-[600px] w-[800px] flex-col">
        <PromachosVoiceCallOverlay currentThreadId={THREAD_ID} controller={controller} />
        <div className="flex-1 overflow-y-auto pt-20">
          <p>Chat message underneath</p>
        </div>
        <input aria-label="Chat composer underneath" />
      </div>,
    );

    // Floating call bar visible and composer underneath remains typeable!
    const callBar = screen.container.querySelector("[data-promachos-voice-call-bar]")!;
    expect(callBar).not.toBeNull();
    const underneathInput = screen.getByLabelText("Chat composer underneath");
    await userEvent.type(underneathInput, "Still typeable");
    await expect.element(underneathInput).toHaveValue("Still typeable");

    // Barge-in playback flush immediately flushes audio engine
    fakeSock.receiveJson({ type: "playback_flush", reason: "barge_in" });
    expect(fakeAudio.flushPlayback).toHaveBeenCalledTimes(1);

    // Expand to full-screen call settings view
    await userEvent.click(screen.getByRole("button", { name: "Voice call settings" }));
    await expect
      .element(screen.getByRole("dialog", { name: "Promachos voice call settings" }))
      .toBeVisible();
    await expect.element(screen.getByLabelText("Call voice")).toBeVisible();
    await expect.element(screen.getByLabelText("Call speed")).toBeVisible();
    await expect.element(screen.getByLabelText("Call language")).toBeVisible();

    // Server applyOnNextCall notice surfaces honestly in full-screen view
    fakeSock.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.25,
      language: "auto",
      appliedImmediately: false,
      note: "Voice or language change will apply on the next call.",
    });
    await expect
      .element(screen.getByText("Voice or language change will apply on the next call."))
      .toBeVisible();

    // End call via red hangup button -> tears down audio + socket and closes overlay
    await userEvent.click(screen.getByRole("button", { name: "End voice call" }));
    expect(fakeAudio.dispose).toHaveBeenCalledTimes(1);
    expect(fakeSock.closed).toHaveLength(1);
    expect(screen.container.querySelector("[data-promachos-voice-call-fullscreen]")).toBeNull();
    expect(screen.container.querySelector("[data-promachos-voice-call-bar]")).toBeNull();
  });

  it("loads the real promachosVoiceWorklet in Chromium AudioContext without TextEncoder errors, handles PCM + barge-in flush, and stops mic tracks if addModule fails", async () => {
    // 1. Real Chromium AudioWorklet load + instantiation + PCM/flush/teardown
    const ctx = new AudioContext();
    try {
      await ctx.audioWorklet.addModule(workletUrl);
      const node = new AudioWorkletNode(ctx, "promachos-voice-duplex", {
        numberOfInputs: 1,
        numberOfOutputs: 1,
        outputChannelCount: [1],
        channelCount: 1,
        processorOptions: { speed: 1.25 },
      });
      const pcm = float32ToPcm16(new Float32Array(240));
      node.port.postMessage({ type: "audio", pcm24k: pcm.buffer }, [pcm.buffer]);
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
      node.port.postMessage({ type: "flush" });
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- AudioWorklet MessagePorts do not accept a target origin
      node.port.postMessage({ type: "stop" });
      node.port.close();
      node.disconnect();
    } finally {
      await ctx.close();
    }

    // 2. Regression: if mic is acquired and addModule rejects, mic tracks and AudioContext are both cleaned up
    const stopSpy = vi.fn();
    const fakeTrack = {
      stop: stopSpy,
      addEventListener: vi.fn(),
    } as unknown as MediaStreamTrack;
    const fakeStream = {
      getTracks: () => [fakeTrack],
    } as unknown as MediaStream;

    using _getUserMedia = vi
      .spyOn(navigator.mediaDevices, "getUserMedia")
      .mockResolvedValue(fakeStream);
    using _addModule = vi
      .spyOn(AudioWorklet.prototype, "addModule")
      .mockRejectedValue(new Error("Simulated worklet failure"));
    const closeSpy = vi.spyOn(AudioContext.prototype, "close");

    try {
      await expect(
        startPromachosDuplexAudio({
          resolve: mSource,
          speed: 1.0,
          callbacks: {
            onCapturePcm16: () => {},
            onLevels: () => {},
            onError: () => {},
          },
        }),
      ).rejects.toThrow("Simulated worklet failure");

      expect(stopSpy).toHaveBeenCalledTimes(1);
      expect(closeSpy).toHaveBeenCalled();
      using _resume = vi.spyOn(AudioContext.prototype, "resume").mockResolvedValue(undefined);
      _addModule.mockResolvedValue(undefined);
      const open = () =>
        startPromachosDuplexAudio({
          resolve: mSource,
          speed: 1,
          deviceId: "preferred",
          callbacks: { onCapturePcm16: () => {}, onLevels: () => {}, onError: () => {} },
        });
      for (const name of ["NotAllowedError", "AbortError"]) {
        const error = new DOMException("cancelled", name);
        _getUserMedia.mockClear().mockRejectedValueOnce(error);
        await expect(open()).rejects.toBe(error);
        expect(_getUserMedia).toHaveBeenCalledTimes(1);
      }
      Object.defineProperty(fakeTrack, "readyState", { configurable: true, value: "ended" });
      _getUserMedia.mockClear().mockRejectedValueOnce(new DOMException("gone", "NotFoundError"));
      await expect(open()).rejects.toThrow("The microphone disconnected.");
      expect(_getUserMedia).toHaveBeenCalledTimes(2);
      expect(fakeTrack.addEventListener).not.toHaveBeenCalled();
      Object.defineProperty(fakeTrack, "readyState", { value: "live", configurable: true });
      vi.mocked(fakeTrack.addEventListener).mockImplementationOnce(() => {
        Object.defineProperty(fakeTrack, "readyState", { value: "ended" });
      });
      await expect(open()).rejects.toThrow("The microphone disconnected.");
    } finally {
      closeSpy.mockRestore();
    }
  });

  it("surfaces post-connect abnormal WS 1006 close visibly in the overlay error banner and allows dismissing", async () => {
    setupMocks();
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    const started: PromachosStartVoiceCallResult = {
      callId: CALL_ID,
      threadId: THREAD_ID,
      wsPath: "/ws/promachos-voice",
      token: "tok-1006",
      expiresAt: "2026-12-10T06:00:00.000Z",
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
    };

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockResolvedValue(started),
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-1006",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });

    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });

    await using screen = await render(
      <div className="relative h-[400px] w-[600px]">
        <PromachosVoiceCallOverlay
          currentEnvironmentId={ENV_ID}
          currentThreadId={THREAD_ID}
          controller={controller}
        />
      </div>,
    );

    // Simulate post-connect abnormal WS 1006 drop
    fakeSock.socket.onclose?.({ code: 1006, reason: "Upstream gateway dropped" } as CloseEvent);

    await expect.element(screen.getByRole("alert")).toBeVisible();
    await expect.element(screen.getByText("Upstream gateway dropped")).toBeVisible();
    expect(fakeAudio.dispose).toHaveBeenCalledTimes(1);

    await userEvent.click(screen.getByRole("button", { name: "Dismiss voice call error" }));
    expect(screen.container.querySelector("[data-promachos-voice-call-error]")).toBeNull();
  });

  it("clicks the real <title> · MM:SS receipt button in the timeline to call getVoiceCallTranscript and display left/right Promachos bubbles with round X close", async () => {
    setupMocks();
    mockTranscriptRpc.mockReset();
    const receipt = {
      callId: CALL_ID,
      title: "Morning architecture sync",
      durationSeconds: 125,
      startedAt: "2026-12-10T04:00:00.000Z",
      endedAt: "2026-12-10T04:02:05.000Z",
      entryCount: 2,
    };
    const transcript: PromachosVoiceCallTranscript = {
      callId: CALL_ID,
      threadId: THREAD_ID,
      title: "Morning architecture sync",
      status: "finalized",
      startedAt: receipt.startedAt,
      endedAt: receipt.endedAt,
      durationSeconds: 125,
      model: "gemini-4-live",
      voice: "Puck",
      language: "auto",
      endReason: "hangup",
      entries: [
        {
          id: "e-1",
          speaker: "user",
          text: "Check the PR status for #1225.",
          timestamp: "2026-12-10T04:00:10.000Z",
        },
        {
          id: "e-2",
          speaker: "assistant",
          text: "All unit and browser checks are green.",
          timestamp: "2026-12-10T04:00:15.000Z",
        },
      ],
    };
    mockTranscriptRpc.mockResolvedValue(transcript);

    // Click the ACTUAL rendered receipt button in PromachosNoticeLine (real entry point!)
    await using receiptScreen = await render(
      <PromachosNoticeLine
        notice={{
          label: "Morning architecture sync · 02:05",
          tone: "neutral",
          voiceCallReceipt: receipt,
        }}
        parentRef={{ environmentId: ENV_ID, threadId: THREAD_ID }}
      />,
    );
    const receiptBtn = receiptScreen.getByRole("button", {
      name: "Morning architecture sync · 02:05",
    });
    await expect.element(receiptBtn).toBeVisible();
    await userEvent.click(receiptBtn);

    expect(mockTranscriptRpc).toHaveBeenCalledWith(ENV_ID, {
      threadId: THREAD_ID,
      callId: CALL_ID,
    });
    await expect
      .element(page.getByRole("heading", { name: "Morning architecture sync · 02:05" }))
      .toBeVisible();
    await expect.element(page.getByText("Check the PR status for #1225.")).toBeVisible();
    await expect.element(page.getByText("All unit and browser checks are green.")).toBeVisible();

    const userBubble = document.querySelector('[data-voice-transcript-speaker="user"]');
    const assistantBubble = document.querySelector('[data-voice-transcript-speaker="assistant"]');
    expect(userBubble?.className).toContain("justify-end");
    expect(assistantBubble?.className).toContain("justify-start");

    // Round X close button closes the sheet
    await userEvent.click(page.getByRole("button", { name: "Close transcript" }));
    await expect
      .element(page.getByText("All unit and browser checks are green."))
      .not.toBeInTheDocument();
  });

  it("does not navigate to a materialized draft thread if window.location.hash changes before startRpc resolves", async () => {
    setupMocks();
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    const onOpenThread = vi.fn();
    let resolveRpc!: (value: PromachosStartVoiceCallResult) => void;
    const startRpc = vi.fn(
      () =>
        new Promise<PromachosStartVoiceCallResult>((resolve) => {
          resolveRpc = resolve;
        }),
    );
    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-hash",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });

    const originalHash = window.location.hash;
    window.location.hash = "#/draft/promachos-1";
    try {
      await using screen = await render(
        <RegistryContext.Provider value={appAtomRegistry}>
          <PromachosComposerCallButton
            environmentId={ENV_ID}
            threadId={null}
            isLocalDraftThread={true}
            canOperateThread={true}
            isEnvironmentUnavailable={false}
            onOpenThread={onOpenThread}
            controller={controller}
          />
        </RegistryContext.Provider>,
      );

      await userEvent.click(screen.getByRole("button", { name: "Start voice call" }));
      await vi.waitFor(() => expect(startRpc).toHaveBeenCalledTimes(1));

      // Simulate Electron hash-history navigation away from the draft before startRpc resolves.
      window.location.hash = "#/other-route";
      resolveRpc({
        callId: CALL_ID,
        threadId: THREAD_ID,
        wsPath: "/ws/promachos-voice",
        token: "tok-hash",
        expiresAt: "2026-12-10T06:00:00.000Z",
        model: "gemini-4-live",
        voice: "Puck",
        speed: 1.0,
        language: "auto",
        inputSampleRate: 16_000,
        outputSampleRate: 24_000,
      });

      await vi.waitFor(() => expect(controller.getSnapshot().phase).toBe("connecting"));
      expect(onOpenThread).not.toHaveBeenCalled();
      controller.hangup();
    } finally {
      window.location.hash = originalHash;
    }
  });

  it("preserves the reporting environmentId on the busy-call banner after navigating to another environment", async () => {
    setupMocks();
    const ENV_B = EnvironmentId.make("env-voice-browser-2");
    const BUSY_THREAD = ThreadId.make("thread-busy-env-a");
    const fakeAudio = createFakeAudio();
    const onOpenThread = vi.fn();

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockRejectedValue({
        code: "busy",
        detail: "Another Promachos voice call is already active.",
        activeThreadId: BUSY_THREAD,
      }),
      startAudio: async () => fakeAudio.session,
    });

    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    expect(controller.getSnapshot().error?.activeEnvironmentId).toBe(ENV_ID);

    // Render overlay while the user has navigated to Environment B.
    await using screen = await render(
      <div className="relative h-[400px] w-[600px]">
        <PromachosVoiceCallOverlay
          currentEnvironmentId={ENV_B}
          currentThreadId={null}
          onOpenThread={onOpenThread}
          controller={controller}
        />
      </div>,
    );

    await userEvent.click(screen.getByRole("button", { name: "Open active call" }));
    expect(onOpenThread).toHaveBeenCalledWith(BUSY_THREAD, ENV_ID);
  });

  it("still navigates to the materialized draft thread if typing swaps the call button to Send and back on the same route", async () => {
    setupMocks();
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    const onOpenThread = vi.fn();
    let resolveRpc!: (value: PromachosStartVoiceCallResult) => void;
    const startRpc = vi.fn(
      () =>
        new Promise<PromachosStartVoiceCallResult>((resolve) => {
          resolveRpc = resolve;
        }),
    );
    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-swap",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });

    function DraftComposerSwapHarness() {
      const [draft, setDraft] = useState("");
      return (
        <RegistryContext.Provider value={appAtomRegistry}>
          <input
            aria-label="Draft composer input"
            value={draft}
            onChange={(e) => setDraft(e.target.value)}
          />
          {draft.trim().length === 0 ? (
            <PromachosComposerCallButton
              environmentId={ENV_ID}
              threadId={null}
              isLocalDraftThread={true}
              canOperateThread={true}
              isEnvironmentUnavailable={false}
              onOpenThread={onOpenThread}
              controller={controller}
            />
          ) : (
            <button type="button" aria-label="Send message">
              Send
            </button>
          )}
        </RegistryContext.Provider>
      );
    }

    await using screen = await render(<DraftComposerSwapHarness />);

    await userEvent.click(screen.getByRole("button", { name: "Start voice call" }));
    await vi.waitFor(() => expect(startRpc).toHaveBeenCalledTimes(1));

    // Type text (unmounts PromachosComposerCallButton for Send) then clear it on the same route.
    const input = screen.getByLabelText("Draft composer input");
    await userEvent.fill(input, "hello");
    await expect.element(screen.getByRole("button", { name: "Send message" })).toBeVisible();
    await userEvent.clear(input);
    await expect.element(screen.getByRole("button", { name: "Start voice call" })).toBeVisible();

    resolveRpc({
      callId: CALL_ID,
      threadId: THREAD_ID,
      wsPath: "/ws/promachos-voice",
      token: "tok-swap",
      expiresAt: "2026-12-10T06:00:00.000Z",
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
    });

    await vi.waitFor(() => expect(controller.getSnapshot().phase).toBe("connecting"));
    expect(onOpenThread).toHaveBeenCalledTimes(1);
    expect(onOpenThread).toHaveBeenCalledWith(THREAD_ID, ENV_ID);
    controller.hangup();
  });

  it("allows reselecting the original Voice and Language in the controlled pickers after a deferred reply so redial uses Puck and Auto", async () => {
    setupMocks();
    const sockets = [createFakeSocket(), createFakeSocket()];
    let sockIdx = 0;
    const audios = [createFakeAudio(), createFakeAudio()];
    let audioIdx = 0;

    const started: PromachosStartVoiceCallResult = {
      callId: CALL_ID,
      threadId: THREAD_ID,
      wsPath: "/ws/promachos-voice",
      token: "tok-picker-cancel",
      expiresAt: "2026-12-10T06:00:00.000Z",
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
    };
    const startRpc = vi.fn().mockResolvedValue(started);
    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-picker-cancel",
      createSocket: () => sockets[sockIdx++]!.socket,
      startAudio: async () => audios[audioIdx++]!.session,
    });

    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    sockets[0]!.receiveJson({
      type: "ready",
      callId: CALL_ID,
      threadId: THREAD_ID,
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
      startedAt: "2026-12-10T05:00:00.000Z",
    });
    controller.setExpanded(true);

    await using screen = await render(
      <div className="relative h-[640px] w-[720px]">
        <PromachosVoiceCallOverlay
          currentEnvironmentId={ENV_ID}
          currentThreadId={THREAD_ID}
          controller={controller}
        />
      </div>,
    );

    // 1. Voice: Puck -> Kore -> deferred reply (active still Puck) -> click Puck in picker.
    await userEvent.click(screen.getByRole("combobox", { name: "Call voice" }));
    await userEvent.click(page.getByRole("option", { name: "Kore" }));
    sockets[0]!.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: false,
      note: "Voice change will apply on the next call.",
    });
    await expect
      .element(screen.getByText("Voice change will apply on the next call."))
      .toBeVisible();
    await expect
      .element(screen.getByRole("combobox", { name: "Call voice" }))
      .toHaveTextContent("Kore");

    await userEvent.click(screen.getByRole("combobox", { name: "Call voice" }));
    await userEvent.click(page.getByRole("option", { name: "Puck" }));
    sockets[0]!.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: true,
    });
    await expect
      .element(screen.getByRole("combobox", { name: "Call voice" }))
      .toHaveTextContent("Puck");

    // 2. Language: Auto -> Polish -> deferred reply (active still auto) -> click Auto in picker.
    await userEvent.click(screen.getByRole("combobox", { name: "Call language" }));
    await userEvent.click(page.getByRole("option", { name: "Polish" }));
    sockets[0]!.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: false,
      note: "Language change will apply on the next call.",
    });
    await expect
      .element(screen.getByText("Language change will apply on the next call."))
      .toBeVisible();
    await expect
      .element(screen.getByRole("combobox", { name: "Call language" }))
      .toHaveTextContent("Polish");

    await userEvent.click(screen.getByRole("combobox", { name: "Call language" }));
    await userEvent.click(page.getByRole("option", { name: "Auto" }));
    sockets[0]!.receiveJson({
      type: "settings_applied",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      appliedImmediately: true,
    });
    await expect
      .element(screen.getByRole("combobox", { name: "Call language" }))
      .toHaveTextContent("Auto");

    // 3. Hang up and redial -> must send Puck and auto (neither Kore nor pl).
    await userEvent.click(screen.getByRole("button", { name: "End voice call" }));
    await controller.startCall({
      environmentId: ENV_ID,
      threadId: THREAD_ID,
      voice: "Puck",
      language: "auto",
    });
    expect(startRpc).toHaveBeenLastCalledWith(
      ENV_ID,
      expect.objectContaining({
        voice: "Puck",
        language: "auto",
      }),
    );
    controller.hangup();
  });

  it("expands the floating call bar to full-screen when dragging the bottom handle downward and releasing outside", async () => {
    setupMocks();
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    const started: PromachosStartVoiceCallResult = {
      callId: CALL_ID,
      threadId: THREAD_ID,
      wsPath: "/ws/promachos-voice",
      token: "tok-drag",
      expiresAt: "2026-12-10T06:00:00.000Z",
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
    };

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockResolvedValue(started),
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-drag",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });

    await using screen = await render(
      <div className="relative h-[640px] w-[720px]">
        <PromachosVoiceCallOverlay
          currentEnvironmentId={ENV_ID}
          currentThreadId={THREAD_ID}
          controller={controller}
        />
      </div>,
    );

    const handle = screen.getByRole("button", { name: "Expand voice call view" });
    await expect.element(handle).toBeVisible();
    const handleEl = handle.element();
    const rect = handleEl.getBoundingClientRect();

    // Pointer down on handle, drag downward past 24px, release on window outside the handle button.
    handleEl.dispatchEvent(
      new PointerEvent("pointerdown", {
        bubbles: true,
        pointerId: 7,
        button: 0,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2,
      }),
    );
    window.dispatchEvent(
      new PointerEvent("pointermove", {
        bubbles: true,
        pointerId: 7,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2 + 40,
      }),
    );
    window.dispatchEvent(
      new PointerEvent("pointerup", {
        bubbles: true,
        pointerId: 7,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2 + 40,
      }),
    );

    await expect
      .element(screen.getByRole("dialog", { name: "Promachos voice call settings" }))
      .toBeVisible();
    controller.hangup();
  });

  it("cleans up drag-handle window listeners on pointercancel and on unmount mid-drag", async () => {
    setupMocks();
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    const started: PromachosStartVoiceCallResult = {
      callId: CALL_ID,
      threadId: THREAD_ID,
      wsPath: "/ws/promachos-voice",
      token: "tok-drag-cleanup",
      expiresAt: "2026-12-10T06:00:00.000Z",
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
    };

    const controller = new PromachosVoiceController({
      startRpc: vi.fn().mockResolvedValue(started),
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-drag-cleanup",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });

    let rect!: DOMRect;
    {
      await using screen = await render(
        <div className="relative h-[640px] w-[720px]">
          <PromachosVoiceCallOverlay
            currentEnvironmentId={ENV_ID}
            currentThreadId={THREAD_ID}
            controller={controller}
          />
        </div>,
      );

      const handle = screen.getByRole("button", { name: "Expand voice call view" });
      await expect.element(handle).toBeVisible();
      const handleEl = handle.element();
      rect = handleEl.getBoundingClientRect();

      // 1. pointercancel must cancel cleanly without expanding, even at +40px.
      handleEl.dispatchEvent(
        new PointerEvent("pointerdown", {
          bubbles: true,
          pointerId: 11,
          button: 0,
          clientX: rect.left + rect.width / 2,
          clientY: rect.top + rect.height / 2,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointercancel", {
          bubbles: true,
          pointerId: 11,
          clientX: rect.left + rect.width / 2,
          clientY: rect.top + rect.height / 2 + 40,
        }),
      );
      expect(controller.getSnapshot().expanded).toBe(false);

      // 2. Start another drag and unmount the overlay before releasing.
      handleEl.dispatchEvent(
        new PointerEvent("pointerdown", {
          bubbles: true,
          pointerId: 12,
          button: 0,
          clientX: rect.left + rect.width / 2,
          clientY: rect.top + rect.height / 2,
        }),
      );
    }

    // After unmount, window pointermove (+40px) and pointerup must NOT expand the controller.
    window.dispatchEvent(
      new PointerEvent("pointermove", {
        bubbles: true,
        pointerId: 12,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2 + 40,
      }),
    );
    window.dispatchEvent(
      new PointerEvent("pointerup", {
        bubbles: true,
        pointerId: 12,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2 + 40,
      }),
    );
    expect(controller.getSnapshot().expanded).toBe(false);
    controller.hangup();
  });

  it("cleans up drag-handle window listeners when a call closes remotely while the overlay stays mounted and a new call redials", async () => {
    setupMocks();
    const sockets = [createFakeSocket(), createFakeSocket()];
    let sockIdx = 0;
    const audios = [createFakeAudio(), createFakeAudio()];
    let audioIdx = 0;
    let callIdx = 0;

    const startRpc = vi.fn().mockImplementation(async () => ({
      callId: PromachosVoiceCallId.make(`call-remote-close-${++callIdx}`),
      threadId: THREAD_ID,
      wsPath: "/ws/promachos-voice",
      token: `tok-remote-${callIdx}`,
      expiresAt: "2026-12-10T06:00:00.000Z",
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
    }));

    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-remote",
      createSocket: () => sockets[sockIdx++]!.socket,
      startAudio: async () => audios[audioIdx++]!.session,
    });
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });

    await using screen = await render(
      <div className="relative h-[640px] w-[720px]">
        <PromachosVoiceCallOverlay
          currentEnvironmentId={ENV_ID}
          currentThreadId={THREAD_ID}
          controller={controller}
        />
      </div>,
    );

    const handle = screen.getByRole("button", { name: "Expand voice call view" });
    await expect.element(handle).toBeVisible();
    const handleEl = handle.element();
    const rect = handleEl.getBoundingClientRect();

    // Start dragging the handle, then deliver remote socket close (1000) while overlay stays mounted.
    handleEl.dispatchEvent(
      new PointerEvent("pointerdown", {
        bubbles: true,
        pointerId: 21,
        button: 0,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2,
      }),
    );
    sockets[0]!.socket.onclose?.({ code: 1000, reason: "Remote hangup" } as CloseEvent);
    await expect.element(handle).not.toBeInTheDocument();

    // Redial a new call on the still-mounted overlay, then move/release the old held pointer.
    await controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    await expect
      .element(screen.getByRole("button", { name: "Expand voice call view" }))
      .toBeVisible();

    window.dispatchEvent(
      new PointerEvent("pointermove", {
        bubbles: true,
        pointerId: 21,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2 + 40,
      }),
    );
    window.dispatchEvent(
      new PointerEvent("pointerup", {
        bubbles: true,
        pointerId: 21,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2 + 40,
      }),
    );
    expect(controller.getSnapshot().expanded).toBe(false);
    controller.hangup();
  });

  it("keeps a held drag alive across starting -> connecting when startVoiceCall assigns callId", async () => {
    setupMocks();
    const fakeSock = createFakeSocket();
    const fakeAudio = createFakeAudio();
    let resolveRpc!: (value: PromachosStartVoiceCallResult) => void;
    const startRpc = vi.fn(
      () =>
        new Promise<PromachosStartVoiceCallResult>((resolve) => {
          resolveRpc = resolve;
        }),
    );

    const controller = new PromachosVoiceController({
      startRpc,
      resolveWsUrl: () => "wss://example.test/ws/promachos-voice?token=tok-starting-drag",
      createSocket: () => fakeSock.socket,
      startAudio: async () => fakeAudio.session,
    });

    const startPromise = controller.startCall({ environmentId: ENV_ID, threadId: THREAD_ID });
    await vi.waitFor(() => expect(startRpc).toHaveBeenCalledTimes(1));
    expect(controller.getSnapshot().phase).toBe("starting");

    await using screen = await render(
      <div className="relative h-[640px] w-[720px]">
        <PromachosVoiceCallOverlay
          currentEnvironmentId={ENV_ID}
          currentThreadId={THREAD_ID}
          controller={controller}
        />
      </div>,
    );

    const handle = screen.getByRole("button", { name: "Expand voice call view" });
    await expect.element(handle).toBeVisible();
    const handleEl = handle.element();
    const rect = handleEl.getBoundingClientRect();

    // Press the drag handle while phase === "starting" (callId is still null).
    handleEl.dispatchEvent(
      new PointerEvent("pointerdown", {
        bubbles: true,
        pointerId: 31,
        button: 0,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2,
      }),
    );

    // Resolve startVoiceCall RPC so callId is assigned and phase becomes "connecting".
    resolveRpc({
      callId: CALL_ID,
      threadId: THREAD_ID,
      wsPath: "/ws/promachos-voice",
      token: "tok-starting-drag",
      expiresAt: "2026-12-10T06:00:00.000Z",
      model: "gemini-4-live",
      voice: "Puck",
      speed: 1.0,
      language: "auto",
      inputSampleRate: 16_000,
      outputSampleRate: 24_000,
    });
    expect(await startPromise).toBe(true);
    await vi.waitFor(() => expect(controller.getSnapshot().phase).toBe("connecting"));

    // Drag 40px downward and release outside the handle -> must still expand!
    window.dispatchEvent(
      new PointerEvent("pointermove", {
        bubbles: true,
        pointerId: 31,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2 + 40,
      }),
    );
    window.dispatchEvent(
      new PointerEvent("pointerup", {
        bubbles: true,
        pointerId: 31,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2 + 40,
      }),
    );

    await expect
      .element(screen.getByRole("dialog", { name: "Promachos voice call settings" }))
      .toBeVisible();
    expect(controller.getSnapshot().expanded).toBe(true);
    controller.hangup();
  });
});
