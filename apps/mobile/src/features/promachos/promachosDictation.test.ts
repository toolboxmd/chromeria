import type { AssistantCitation } from "@t3tools/contracts/assistantCitations";
import {
  type EnvironmentId,
  type MessageId,
  RuntimeRequestId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ComposerContextId } from "@t3tools/contracts/composerContext";
import type { VoiceInputErrorCode, VoiceInputState } from "@t3tools/client-runtime/voice-input";
import { resolveTranscriptCommit } from "../../../../../packages/client-runtime/src/voice-input/controller";
import {
  collectComposerContextReferences,
  formatComposerContextReference,
} from "@t3tools/shared/composerContextReferences";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import {
  PROMACHOS_DICTATION_AUTO_SEND_IDLE,
  applyPromachosComposerTextChange,
  armPromachosDictationSend,
  scheduleDictationFocus,
  classifyPromachosDictationError,
  clearPromachosDictationNotice,
  clearPromachosDictationSend,
  currentPromachosDictationNotice,
  reconcilePromachosDictationAutoSend,
  recordPromachosDictationCommit,
  resolvePromachosDictationPresentation,
  resolvePromachosDictationSelection,
  runPromachosDictationAutoSend,
  showPromachosDictationNotice,
  type PromachosDictationLiveState,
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
  approvals: [{ requestId: RuntimeRequestId.make("seen-approval") }],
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
    hasPendingNativeImages: false,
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
    ).toEqual({
      nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
      shouldSubmit: false,
      target: null,
      expectedText: null,
    });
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
      expect(whileTranscribing).toEqual({
        nextState: armed,
        shouldSubmit: false,
        target: null,
        expectedText: null,
      });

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

      // Voice controller transitions to idle: consume once and submit with exact expected text.
      const decision = reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({ phase: "idle", canSend: true, currentDraftText: mergedText }),
      );
      expect(decision).toEqual({
        nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
        shouldSubmit: true,
        target: TARGET,
        expectedText: mergedText,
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
        target: null,
        expectedText: null,
      });
    } finally {
      setPromachosReply(TARGET.ownerKey, null);
    }
  });

  it("clears pending auto-send on route switch, thread switch, draft reset, permission loss, offline, body edit, pending images, cancel, or empty transcript", () => {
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
    const cleared = {
      nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
      shouldSubmit: false,
      target: null,
      expectedText: null,
    };

    // Route switch away clears pending send; returning later must not submit.
    expect(
      reconcilePromachosDictationAutoSend(
        armed,
        baseSnapshot({ phase: "transcribing", screenFocused: false }),
      ),
    ).toEqual(cleared);

    // Switching to another thread or draft never submits there.
    expect(
      reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({
          ownerKey: "env-1:thread-2",
          draftKey: "env-1:thread-2",
          currentDraftText: "Spoken message",
        }),
      ),
    ).toEqual(cleared);
    expect(
      reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({ resetGeneration: 4, currentDraftText: "Spoken message" }),
      ),
    ).toEqual(cleared);

    // Losing permission, disconnecting, or losing sendability clears pending send.
    expect(
      reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({
          canOperateThread: false,
          canSend: false,
          currentDraftText: "Spoken message",
        }),
      ),
    ).toEqual(cleared);
    expect(
      reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({
          connectionState: "reconnecting",
          canOperateThread: true,
          canSend: true,
          currentDraftText: "Spoken message",
        }),
      ),
    ).toEqual(cleared);
    expect(
      reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({ canSend: false, currentDraftText: "Spoken message" }),
      ),
    ).toEqual(cleared);

    // An intervening draft edit (body mismatch) aborts auto-send and preserves the edit.
    expect(
      reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({ currentDraftText: "Spoken message plus user edit" }),
      ),
    ).toEqual(cleared);

    // Pending native images prevent auto-send so no deferred paste send can outlive the route.
    expect(
      reconcilePromachosDictationAutoSend(
        ready,
        baseSnapshot({
          hasPendingNativeImages: true,
          currentDraftText: "Spoken message",
        }),
      ),
    ).toEqual(cleared);

    // Cancel without commit (phase returns to idle while prior draft exists) must never submit.
    expect(
      reconcilePromachosDictationAutoSend(
        armed,
        baseSnapshot({ phase: "idle", currentDraftText: "Prior draft" }),
      ),
    ).toEqual(cleared);

    // Empty transcript or error clears pending send.
    expect(
      recordPromachosDictationCommit(armed, {
        ownerKey: TARGET.ownerKey,
        draftKey: TARGET.draftKey,
        resetGeneration: TARGET.resetGeneration,
        text: "   ",
      }),
    ).toEqual(PROMACHOS_DICTATION_AUTO_SEND_IDLE);
    expect(reconcilePromachosDictationAutoSend(armed, baseSnapshot({ phase: "error" }))).toEqual(
      cleared,
    );
  });
});

describe("resolvePromachosDictationSelection", () => {
  it("preserves inline file chips when the selection covers or intersects a file reference", () => {
    const fileChip = formatComposerContextReference({
      kind: "file",
      contextId: "ctx-file-1" as ComposerContextId,
      label: "report.pdf",
    });
    const draftText = `Review ${fileChip} soon`;

    // Selection covering the entire draft (including the file chip) collapses after the chip.
    const safeSelection = resolvePromachosDictationSelection(draftText, {
      start: 0,
      end: draftText.length,
    });
    expect(safeSelection).toEqual({ start: draftText.length, end: draftText.length });

    const committed = resolveTranscriptCommit(
      { ownerKey: TARGET.ownerKey, text: draftText, selection: safeSelection },
      { ownerKey: TARGET.ownerKey, text: draftText, selection: safeSelection },
      "please check page two",
      "en-US",
    );
    expect(committed.kind).toBe("commit");
    if (committed.kind === "commit") {
      expect(committed.text).toContain(fileChip);
      expect(committed.text).toContain("please check page two");
      expect(collectComposerContextReferences(committed.text)).toHaveLength(1);
    }

    // Selection partially overlapping the file chip collapses to the chip's end.
    const chipStart = draftText.indexOf(fileChip);
    const chipEnd = chipStart + fileChip.length;
    const partial = resolvePromachosDictationSelection(draftText, {
      start: chipStart - 2,
      end: chipStart + 4,
    });
    expect(partial).toEqual({ start: chipEnd, end: chipEnd });

    // Plain selection away from the chip keeps the user's range intact.
    const plain = resolvePromachosDictationSelection(draftText, { start: 0, end: 6 });
    expect(plain).toEqual({ start: 0, end: 6 });
  });
});

describe("runPromachosDictationAutoSend async handoff", () => {
  function makeLiveState(
    overrides: Partial<PromachosDictationLiveState> = {},
  ): PromachosDictationLiveState {
    return {
      mounted: true,
      promachos: true,
      screenFocused: true,
      hidden: false,
      sendEpoch: 1,
      ownerKey: TARGET.ownerKey,
      draftKey: TARGET.draftKey,
      resetGeneration: TARGET.resetGeneration,
      connectionState: "connected",
      canOperateThread: true,
      hasPendingNativeImages: false,
      holdsOnlyText: true,
      currentDraftText: "Dictated message",
      approvals: TARGET.approvals,
      ...overrides,
    };
  }

  it("invokes dispatchSend synchronously without flushing native editor input", async () => {
    let dispatchedSynchronously = false;
    const live = makeLiveState();

    const run = runPromachosDictationAutoSend({
      target: TARGET,
      expectedText: "Dictated message",
      readLiveState: () => live,
      tryUsageLimitsCommand: () => false,
      dispatchSend: async (stillSendable) => {
        dispatchedSynchronously = stillSendable();
      },
    });

    expect(dispatchedSynchronously).toBe(true);
    expect(await run).toBe("dispatched");
  });

  it.each([
    ["focus lost", { screenFocused: false }],
    ["resetGeneration changed with identical text", { resetGeneration: 4 }],
    ["native image paste started", { hasPendingNativeImages: true }],
    ["permission lost", { canOperateThread: false }],
    ["disconnected", { connectionState: "reconnecting" as const }],
    [
      "another approval arrived",
      { approvals: [{ requestId: RuntimeRequestId.make("new-approval") }] },
    ],
    ["thread switched", { ownerKey: "env-1:thread-2", draftKey: "env-1:thread-2" }],
  ])(
    "aborts before dispatch and invalidates stillSendable mid-dispatch when %s",
    async (_label, mutation) => {
      // 1. Precondition already violated before dispatch -> immediate abort.
      const tryUsageLimitsCommand = vi.fn(() => false);
      const dispatchAborted = vi.fn(async () => {});
      const preResult = await runPromachosDictationAutoSend({
        target: TARGET,
        expectedText: "Dictated message",
        readLiveState: () => makeLiveState(mutation),
        tryUsageLimitsCommand,
        dispatchSend: dispatchAborted,
      });
      expect(preResult).toBe("aborted");
      expect(tryUsageLimitsCommand).not.toHaveBeenCalled();
      expect(dispatchAborted).not.toHaveBeenCalled();

      // 2. Violation happens while dispatchSend is suspended (e.g. approval decline) -> stillSendable() becomes false.
      let live = makeLiveState();
      const pendingDispatch = Promise.withResolvers<void>();
      let sendableBefore = false;
      let sendableAfter = true;

      const inFlight = runPromachosDictationAutoSend({
        target: TARGET,
        expectedText: "Dictated message",
        readLiveState: () => live,
        tryUsageLimitsCommand: () => false,
        dispatchSend: async (stillSendable) => {
          sendableBefore = stillSendable();
          await pendingDispatch.promise;
          sendableAfter = stillSendable();
        },
      });

      live = makeLiveState(mutation);
      pendingDispatch.resolve();

      await inFlight;
      expect(sendableBefore).toBe(true);
      expect(sendableAfter).toBe(false);
    },
  );

  it("checks committed body and live holdsOnlyText before running the /usage-limits local command", async () => {
    // Body mismatch aborts instead of running /usage-limits.
    const tryUsageLimitsCommand = vi.fn(
      (committedText: string, holdsOnlyText: boolean) =>
        committedText === "/usage-limits" && holdsOnlyText,
    );
    const dispatchSend = vi.fn(async () => {});

    expect(
      await runPromachosDictationAutoSend({
        target: TARGET,
        expectedText: "/usage-limits",
        readLiveState: () => makeLiveState({ currentDraftText: "/usage-limits plus my note" }),
        tryUsageLimitsCommand,
        dispatchSend,
      }),
    ).toBe("aborted");
    expect(tryUsageLimitsCommand).not.toHaveBeenCalled();
    expect(dispatchSend).not.toHaveBeenCalled();

    // Reply or attachment present -> dispatches as an ordinary reply instead of /usage-limits.
    expect(
      await runPromachosDictationAutoSend({
        target: TARGET,
        expectedText: "/usage-limits",
        readLiveState: () =>
          makeLiveState({ currentDraftText: "/usage-limits", holdsOnlyText: false }),
        tryUsageLimitsCommand,
        dispatchSend,
      }),
    ).toBe("dispatched");
    expect(tryUsageLimitsCommand).toHaveBeenCalledWith("/usage-limits", false);
    expect(dispatchSend).toHaveBeenCalledTimes(1);

    // Unchanged /usage-limits with only text -> runs local command and does not dispatch a turn.
    dispatchSend.mockClear();
    expect(
      await runPromachosDictationAutoSend({
        target: TARGET,
        expectedText: "/usage-limits",
        readLiveState: () =>
          makeLiveState({ currentDraftText: "/usage-limits", holdsOnlyText: true }),
        tryUsageLimitsCommand,
        dispatchSend,
      }),
    ).toBe("usage-limits");
    expect(tryUsageLimitsCommand).toHaveBeenLastCalledWith("/usage-limits", true);
    expect(dispatchSend).not.toHaveBeenCalled();
  });

  it("invalidates stillSendable permanently across a blur-then-refocus round-trip via the monotonic sendEpoch", async () => {
    let live = makeLiveState({ sendEpoch: 5 });
    const pendingDispatch = Promise.withResolvers<void>();
    let sendableBefore = false;
    let sendableAfter = true;

    const run = runPromachosDictationAutoSend({
      target: TARGET,
      expectedText: "Dictated message",
      readLiveState: () => live,
      tryUsageLimitsCommand: () => false,
      dispatchSend: async (stillSendable) => {
        sendableBefore = stillSendable();
        await pendingDispatch.promise;
        sendableAfter = stillSendable();
      },
    });

    // Blur increments sendEpoch; returning to focus keeps the incremented epoch.
    live = makeLiveState({ screenFocused: false, sendEpoch: 6 });
    live = makeLiveState({ screenFocused: true, sendEpoch: 6 });
    pendingDispatch.resolve();

    await run;
    expect(sendableBefore).toBe(true);
    expect(sendableAfter).toBe(false);
  });

  it("blocks dictation auto-send when a synchronous pending-image delta arrives before React commits", async () => {
    let pendingNativeImagesSync = 0;
    const pendingDispatch = Promise.withResolvers<void>();
    let sendableAfter = true;

    const run = runPromachosDictationAutoSend({
      target: TARGET,
      expectedText: "Dictated message",
      readLiveState: () => makeLiveState({ hasPendingNativeImages: pendingNativeImagesSync > 0 }),
      tryUsageLimitsCommand: () => false,
      dispatchSend: async (stillSendable) => {
        await pendingDispatch.promise;
        sendableAfter = stillSendable();
      },
    });

    // Simulate native onPasteImagesPending(+1) mutating the ref synchronously before re-render.
    pendingNativeImagesSync = Math.max(0, pendingNativeImagesSync + 1);
    pendingDispatch.resolve();

    await run;
    expect(sendableAfter).toBe(false);
  });

  it("invalidates stillSendable on edit-and-undo via applyPromachosComposerTextChange, but keeps it valid on an unchanged editor acknowledgement", async () => {
    // 1. In-flight dispatch + actual edit ("hello" -> "hello!") + undo ("hello!" -> "hello") -> invalidates stillSendable.
    let draftText = "hello";
    let sendEpoch = 1;
    const pendingEditUndo = Promise.withResolvers<void>();
    let sendableAfterEditUndo = true;

    const editUndoRun = runPromachosDictationAutoSend({
      target: TARGET,
      expectedText: "hello",
      readLiveState: () => makeLiveState({ currentDraftText: draftText, sendEpoch }),
      tryUsageLimitsCommand: () => false,
      dispatchSend: async (stillSendable) => {
        await pendingEditUndo.promise;
        sendableAfterEditUndo = stillSendable();
      },
    });

    applyPromachosComposerTextChange({
      currentText: draftText,
      nextText: "hello!",
      isSubmissionLocked: false,
      onChangeDraftMessage: (value) => {
        draftText = value;
      },
      onAdvanceSendEpoch: () => {
        sendEpoch += 1;
      },
    });
    applyPromachosComposerTextChange({
      currentText: draftText,
      nextText: "hello",
      isSubmissionLocked: false,
      onChangeDraftMessage: (value) => {
        draftText = value;
      },
      onAdvanceSendEpoch: () => {
        sendEpoch += 1;
      },
    });
    expect(draftText).toBe("hello");
    pendingEditUndo.resolve();

    await editUndoRun;
    expect(sendableAfterEditUndo).toBe(false);

    // 2. In-flight dispatch + unchanged editor acknowledgement ("hello" -> "hello") -> stillSendable stays true.
    let ackText = "hello";
    let ackEpoch = 1;
    const pendingAck = Promise.withResolvers<void>();
    let sendableAfterAck = false;

    const ackRun = runPromachosDictationAutoSend({
      target: TARGET,
      expectedText: "hello",
      readLiveState: () => makeLiveState({ currentDraftText: ackText, sendEpoch: ackEpoch }),
      tryUsageLimitsCommand: () => false,
      dispatchSend: async (stillSendable) => {
        await pendingAck.promise;
        sendableAfterAck = stillSendable();
      },
    });

    applyPromachosComposerTextChange({
      currentText: ackText,
      nextText: "hello",
      isSubmissionLocked: false,
      onChangeDraftMessage: (value) => {
        ackText = value;
      },
      onAdvanceSendEpoch: () => {
        ackEpoch += 1;
      },
    });
    expect(ackEpoch).toBe(1);
    pendingAck.resolve();

    await ackRun;
    expect(sendableAfterAck).toBe(true);
  });
});

it("cancels focus restoration when dictation reopens during fade-out", () => {
  vi.useFakeTimers();
  try {
    const hidden = vi.fn();
    const shown = vi.fn();
    const cancelHide = scheduleDictationFocus(hidden);
    cancelHide();
    scheduleDictationFocus(shown);
    vi.runAllTimers();
    expect(hidden).not.toHaveBeenCalled();
    expect(shown).toHaveBeenCalledOnce();
  } finally {
    vi.useRealTimers();
  }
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
