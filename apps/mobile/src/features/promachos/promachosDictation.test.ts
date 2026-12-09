import type { AssistantCitation, EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts";
import type { VoiceInputErrorCode, VoiceInputState } from "@t3tools/client-runtime/voice-input";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import {
  PROMACHOS_DICTATION_AUTO_SEND_IDLE,
  armPromachosDictationSend,
  classifyPromachosDictationError,
  clearPromachosDictationNotice,
  clearPromachosDictationSend,
  currentPromachosDictationNotice,
  reconcilePromachosDictationAutoSend,
  recordPromachosDictationCommit,
  resolvePromachosDictationPresentation,
  showPromachosDictationNotice,
  type PromachosDictationTarget,
} from "./promachosDictation";
import {
  pendingPromachosReply,
  promachosReplyMessageText,
  setPromachosReply,
} from "./promachosReply";

const TARGET: PromachosDictationTarget = {
  ownerKey: "env-1:thread-1",
  draftKey: "env-1:thread-1",
  resetGeneration: 3,
};

const IDLE_VOICE: VoiceInputState = { phase: "idle", error: null, errorAction: null };
const PREPARING_VOICE: VoiceInputState = { phase: "preparing", error: null, errorAction: null };
const RECORDING_VOICE: VoiceInputState = { phase: "recording", error: null, errorAction: null };
const TRANSCRIBING_VOICE: VoiceInputState = {
  phase: "transcribing",
  error: null,
  errorAction: null,
};
const POST_PROCESSING_VOICE: VoiceInputState = {
  phase: "post-processing",
  error: null,
  errorAction: null,
};

function errorVoice(
  errorCode?: VoiceInputErrorCode,
  errorAction: "retry" | "settings" | null = "retry",
): VoiceInputState {
  return errorCode === undefined
    ? { phase: "error", error: "Something went wrong", errorAction }
    : { phase: "error", error: "Voice error", errorAction, errorCode };
}

function baseSnapshot(
  overrides: Partial<Parameters<typeof reconcilePromachosDictationAutoSend>[1]> = {},
): Parameters<typeof reconcilePromachosDictationAutoSend>[1] {
  return {
    promachos: true,
    phase: "idle",
    ownerKey: TARGET.ownerKey,
    draftKey: TARGET.draftKey,
    resetGeneration: TARGET.resetGeneration,
    screenFocused: true,
    hidden: false,
    connectionState: "connected",
    canOperateThread: true,
    canSend: true,
    currentDraftText: "Hello from dictation",
    ...overrides,
  };
}

describe("resolvePromachosDictationPresentation", () => {
  it("keeps Code mode on the standard toolbar across all phases", () => {
    for (const state of [
      IDLE_VOICE,
      PREPARING_VOICE,
      RECORDING_VOICE,
      TRANSCRIBING_VOICE,
      POST_PROCESSING_VOICE,
      errorVoice("no-speech"),
    ]) {
      const presentation = resolvePromachosDictationPresentation({
        promachos: false,
        state,
        autoSend: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
        canSendAfterDictation: true,
      });
      expect(presentation.mode).toBe("standard");
      expect(presentation.showsRecordingBar).toBe(false);
      expect(presentation.stopAction).toBeNull();
      expect(presentation.sendAction).toBeNull();
    }
  });

  it("shows the Promachos recording bar with stop-to-draft and send actions while active", () => {
    expect(
      resolvePromachosDictationPresentation({
        promachos: true,
        state: IDLE_VOICE,
        autoSend: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
        canSendAfterDictation: true,
      }),
    ).toEqual({
      mode: "promachos",
      showsRecordingBar: false,
      stopAction: null,
      sendAction: null,
      errorKind: "none",
    });

    expect(
      resolvePromachosDictationPresentation({
        promachos: true,
        state: PREPARING_VOICE,
        autoSend: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
        canSendAfterDictation: true,
      }),
    ).toEqual({
      mode: "promachos",
      showsRecordingBar: true,
      stopAction: "cancel",
      sendAction: "disabled",
      errorKind: "none",
    });

    expect(
      resolvePromachosDictationPresentation({
        promachos: true,
        state: RECORDING_VOICE,
        autoSend: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
        canSendAfterDictation: true,
      }),
    ).toEqual({
      mode: "promachos",
      showsRecordingBar: true,
      stopAction: "stop-to-draft",
      sendAction: "send",
      errorKind: "none",
    });

    expect(
      resolvePromachosDictationPresentation({
        promachos: true,
        state: RECORDING_VOICE,
        autoSend: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
        canSendAfterDictation: false,
      }).sendAction,
    ).toBe("disabled");

    expect(
      resolvePromachosDictationPresentation({
        promachos: true,
        state: TRANSCRIBING_VOICE,
        autoSend: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
        canSendAfterDictation: true,
      }),
    ).toEqual({
      mode: "promachos",
      showsRecordingBar: true,
      stopAction: "busy",
      sendAction: "disabled",
      errorKind: "none",
    });

    expect(
      resolvePromachosDictationPresentation({
        promachos: true,
        state: POST_PROCESSING_VOICE,
        autoSend: { status: "armed", target: TARGET },
        canSendAfterDictation: true,
      }),
    ).toEqual({
      mode: "promachos",
      showsRecordingBar: true,
      stopAction: "busy",
      sendAction: "sending",
      errorKind: "none",
    });
  });
});

describe("classifyPromachosDictationError", () => {
  it("routes only Promachos no-speech results to the transient top notice", () => {
    expect(classifyPromachosDictationError(true, errorVoice("no-speech"))).toBe("no-speech-notice");
    expect(classifyPromachosDictationError(false, errorVoice("no-speech"))).toBe("inline-error");
  });

  it("keeps real microphone, network, and transcription errors inline and actionable", () => {
    for (const code of [
      "microphone-blocked",
      "unavailable",
      "start-failed",
      "interrupted",
      "finish-failed",
      "transcription-failed",
      "draft-changed",
      "microphone-failed",
      "microphone-disconnected",
      undefined,
    ] as const) {
      expect(classifyPromachosDictationError(true, errorVoice(code, "settings"))).toBe(
        "inline-error",
      );
    }
  });
});

describe("Promachos one-shot send-after-transcribe state machine", () => {
  it("leaves stop-to-draft transcripts in the draft without submitting", () => {
    const cleared = clearPromachosDictationSend();
    const afterCommit = recordPromachosDictationCommit(cleared, {
      ownerKey: TARGET.ownerKey,
      draftKey: TARGET.draftKey,
      resetGeneration: TARGET.resetGeneration,
      text: "Existing draft plus spoken text",
    });
    expect(afterCommit).toEqual(PROMACHOS_DICTATION_AUTO_SEND_IDLE);
    expect(
      reconcilePromachosDictationAutoSend(
        afterCommit,
        baseSnapshot({ currentDraftText: "Existing draft plus spoken text" }),
      ),
    ).toEqual({ nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE, shouldSubmit: false });
  });

  it("submits exactly once when send-after-transcribe finishes on the same draft, even if send later fails", () => {
    const citation: AssistantCitation = {
      version: 1,
      environmentId: "env-1" as EnvironmentId,
      threadId: "thread-1" as ThreadId,
      messageId: "msg-1" as MessageId,
      start: 0,
      end: 12,
      prefix: "",
      suffix: "",
      text: "Quoted reply",
    };
    setPromachosReply(TARGET.ownerKey, citation);

    try {
      const armed = armPromachosDictationSend(TARGET, {
        promachos: true,
        phase: "recording",
        canSendAfterDictation: true,
        screenFocused: true,
        hidden: false,
      });
      expect(armed).toEqual({ status: "armed", target: TARGET });

      // Still transcribing: stay armed and do not submit yet.
      const whileTranscribing = reconcilePromachosDictationAutoSend(
        armed,
        baseSnapshot({ phase: "transcribing", canSend: false, currentDraftText: "Prior draft" }),
      );
      expect(whileTranscribing).toEqual({ nextState: armed, shouldSubmit: false });

      // Transcript commits merged with prior draft text, leaving attachments and reply intact.
      const mergedText = "Prior draft spoken follow-up";
      const ready = recordPromachosDictationCommit(whileTranscribing.nextState, {
        ownerKey: TARGET.ownerKey,
        draftKey: TARGET.draftKey,
        resetGeneration: TARGET.resetGeneration,
        text: mergedText,
      });
      expect(ready).toEqual({
        status: "ready-to-send",
        target: TARGET,
        committedText: mergedText,
      });

      // Voice controller transitions to idle: consume once and submit.
      const decision = reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({ phase: "idle", canSend: true, currentDraftText: mergedText }),
      );
      expect(decision).toEqual({
        nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
        shouldSubmit: true,
      });
      expect(pendingPromachosReply(TARGET.ownerKey)).toEqual(citation);
      expect(promachosReplyMessageText(citation, mergedText)).toContain(mergedText);

      // If the send fails and the draft remains populated, a subsequent reconciliation never retries.
      const afterFailedSend = reconcilePromachosDictationAutoSend(
        decision.nextState,
        baseSnapshot({ phase: "idle", canSend: true, currentDraftText: mergedText }),
      );
      expect(afterFailedSend).toEqual({
        nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
        shouldSubmit: false,
      });
    } finally {
      setPromachosReply(TARGET.ownerKey, null);
    }
  });

  it("clears pending auto-send on route switch, thread switch, draft reset, permission loss, cancel, or empty transcript", () => {
    const armed = armPromachosDictationSend(TARGET, {
      promachos: true,
      phase: "recording",
      canSendAfterDictation: true,
      screenFocused: true,
      hidden: false,
    });
    const ready = recordPromachosDictationCommit(armed, {
      ownerKey: TARGET.ownerKey,
      draftKey: TARGET.draftKey,
      resetGeneration: TARGET.resetGeneration,
      text: "Spoken message",
    });

    // Route switch away clears pending send; returning later must not submit.
    const onBlur = reconcilePromachosDictationAutoSend(
      armed,
      baseSnapshot({ phase: "transcribing", screenFocused: false }),
    );
    expect(onBlur).toEqual({ nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE, shouldSubmit: false });

    // Switching to another thread or draft never submits there.
    expect(
      reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({ ownerKey: "env-1:thread-2", draftKey: "env-1:thread-2" }),
      ),
    ).toEqual({ nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE, shouldSubmit: false });
    expect(
      reconcilePromachosDictationAutoSend(ready, baseSnapshot({ resetGeneration: 4 })),
    ).toEqual({ nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE, shouldSubmit: false });

    // Losing permission or sendability clears pending send.
    expect(
      reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({ canOperateThread: false, canSend: false }),
      ),
    ).toEqual({ nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE, shouldSubmit: false });
    expect(reconcilePromachosDictationAutoSend(ready, baseSnapshot({ canSend: false }))).toEqual({
      nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
      shouldSubmit: false,
    });

    // Cancel without commit (phase returns to idle while prior draft exists) must never submit.
    expect(
      reconcilePromachosDictationAutoSend(
        armed,
        baseSnapshot({ phase: "idle", currentDraftText: "Prior draft" }),
      ),
    ).toEqual({ nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE, shouldSubmit: false });

    // Empty transcript or error clears pending send.
    expect(
      recordPromachosDictationCommit(armed, {
        ownerKey: TARGET.ownerKey,
        draftKey: TARGET.draftKey,
        resetGeneration: TARGET.resetGeneration,
        text: "   ",
      }),
    ).toEqual(PROMACHOS_DICTATION_AUTO_SEND_IDLE);
    expect(reconcilePromachosDictationAutoSend(armed, baseSnapshot({ phase: "error" }))).toEqual({
      nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
      shouldSubmit: false,
    });
  });
});

describe("Promachos no-speech top notice store", () => {
  afterEach(() => {
    clearPromachosDictationNotice("env-1:thread-1");
    clearPromachosDictationNotice("env-1:thread-2");
    vi.useRealTimers();
  });

  it("shows a transient notice per thread and auto-dismisses cleanly", () => {
    vi.useFakeTimers();

    showPromachosDictationNotice("env-1:thread-1", "No speech detected", 2_500);
    expect(currentPromachosDictationNotice("env-1:thread-1")?.message).toBe("No speech detected");
    expect(currentPromachosDictationNotice("env-1:thread-2")).toBeNull();

    vi.advanceTimersByTime(2_499);
    expect(currentPromachosDictationNotice("env-1:thread-1")?.message).toBe("No speech detected");

    vi.advanceTimersByTime(1);
    expect(currentPromachosDictationNotice("env-1:thread-1")).toBeNull();
  });

  it("replaces an active notice timer without prematurely clearing the newer notice", () => {
    vi.useFakeTimers();

    showPromachosDictationNotice("env-1:thread-1", "No speech detected", 2_500);
    const firstId = currentPromachosDictationNotice("env-1:thread-1")?.id;
    vi.advanceTimersByTime(1_500);

    showPromachosDictationNotice("env-1:thread-1", "No speech detected", 2_500);
    const secondId = currentPromachosDictationNotice("env-1:thread-1")?.id;
    expect(secondId).not.toBe(firstId);

    vi.advanceTimersByTime(1_500);
    expect(currentPromachosDictationNotice("env-1:thread-1")?.id).toBe(secondId);

    clearPromachosDictationNotice("env-1:thread-1");
    expect(currentPromachosDictationNotice("env-1:thread-1")).toBeNull();
  });
});
