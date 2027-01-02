import {
  hasNewApproval,
  type ThreadPendingApproval,
} from "@t3tools/client-runtime/state/thread-requests";
import type { VoiceInputPhase, VoiceInputState } from "@t3tools/client-runtime/voice-input";
import { collectComposerContextReferences } from "@t3tools/shared/composerContextReferences";
import { useSyncExternalStore } from "react";

import type { RemoteClientConnectionState } from "../../lib/connection";

/** Inner bar heights that land the Promachos pill at 76 pt (regular) and 84 pt (large). */
export const PROMACHOS_DICTATION_BAR_HEIGHT_REGULAR = 72;
export const PROMACHOS_DICTATION_BAR_HEIGHT_LARGE = 66;
export const BAR_FADE_MS = 180;

export function scheduleDictationFocus(report: () => void) {
  const timer = setTimeout(report, BAR_FADE_MS);
  return () => clearTimeout(timer);
}

const PROMACHOS_DICTATION_NOTICE_DURATION_MS = 2_500;

type PromachosDictationApprovals = ReadonlyArray<Pick<ThreadPendingApproval, "requestId">>;

export type PromachosDictationTarget = {
  readonly ownerKey: string;
  readonly draftKey: string;
  readonly resetGeneration: number;
  /** The approvals shown when the send was asked for. */
  readonly approvals: PromachosDictationApprovals;
};

export type PromachosDictationAutoSendState =
  | { readonly status: "idle" }
  | { readonly status: "armed"; readonly target: PromachosDictationTarget }
  | {
      readonly status: "ready-to-send";
      readonly target: PromachosDictationTarget;
      readonly committedText: string;
    };

export const PROMACHOS_DICTATION_AUTO_SEND_IDLE: PromachosDictationAutoSendState = {
  status: "idle",
};

export type PromachosDictationErrorKind = "none" | "no-speech-notice" | "inline-error";

export type PromachosDictationStopAction = "cancel" | "stop-to-draft" | "busy" | null;
export type PromachosDictationSendAction = "send" | "sending" | "disabled" | null;

export type PromachosDictationPresentation = {
  readonly mode: "standard" | "promachos";
  readonly showsRecordingBar: boolean;
  readonly stopAction: PromachosDictationStopAction;
  readonly sendAction: PromachosDictationSendAction;
  readonly errorKind: PromachosDictationErrorKind;
};

function isVoiceInputActivePhase(phase: VoiceInputPhase): boolean {
  return (
    phase === "preparing" ||
    phase === "recording" ||
    phase === "transcribing" ||
    phase === "post-processing"
  );
}

/**
 * In Promachos mode, an empty `no-speech` dictation returns cleanly to the pill and drops a short
 * top notice. Real microphone, permission, network, or transcription errors stay inline and
 * actionable. Code mode keeps every error inline.
 */
export function classifyPromachosDictationError(
  promachos: boolean,
  state: VoiceInputState,
): PromachosDictationErrorKind {
  if (state.phase !== "error") return "none";
  if (promachos && state.errorCode === "no-speech") return "no-speech-notice";
  return "inline-error";
}

export function resolvePromachosDictationPresentation(input: {
  readonly promachos: boolean;
  readonly state: VoiceInputState;
  readonly autoSend: PromachosDictationAutoSendState;
  readonly canSendAfterDictation: boolean;
}): PromachosDictationPresentation {
  const errorKind = classifyPromachosDictationError(input.promachos, input.state);
  if (!input.promachos) {
    return {
      mode: "standard",
      showsRecordingBar: false,
      stopAction: null,
      sendAction: null,
      errorKind,
    };
  }

  const phase = input.state.phase;
  if (!isVoiceInputActivePhase(phase)) {
    return {
      mode: "promachos",
      showsRecordingBar: false,
      stopAction: null,
      sendAction: null,
      errorKind,
    };
  }

  if (phase === "preparing") {
    return {
      mode: "promachos",
      showsRecordingBar: true,
      stopAction: "cancel",
      sendAction: "disabled",
      errorKind,
    };
  }

  if (phase === "recording") {
    return {
      mode: "promachos",
      showsRecordingBar: true,
      stopAction: "stop-to-draft",
      sendAction: input.canSendAfterDictation ? "send" : "disabled",
      errorKind,
    };
  }

  return {
    mode: "promachos",
    showsRecordingBar: true,
    stopAction: "busy",
    sendAction: input.autoSend.status !== "idle" ? "sending" : "disabled",
    errorKind,
  };
}

export function armPromachosDictationSend(
  target: PromachosDictationTarget,
  context: {
    readonly promachos: boolean;
    readonly phase: VoiceInputPhase;
    readonly canSendAfterDictation: boolean;
    readonly screenFocused: boolean;
    readonly hidden: boolean;
  },
): PromachosDictationAutoSendState {
  if (
    !context.promachos ||
    context.phase !== "recording" ||
    !context.canSendAfterDictation ||
    !context.screenFocused ||
    context.hidden
  ) {
    return PROMACHOS_DICTATION_AUTO_SEND_IDLE;
  }
  return { status: "armed", target };
}

export function clearPromachosDictationSend(): PromachosDictationAutoSendState {
  return PROMACHOS_DICTATION_AUTO_SEND_IDLE;
}

export function recordPromachosDictationCommit(
  state: PromachosDictationAutoSendState,
  commit: {
    readonly ownerKey: string;
    readonly draftKey: string;
    readonly resetGeneration: number;
    readonly text: string;
  },
): PromachosDictationAutoSendState {
  if (state.status !== "armed") return PROMACHOS_DICTATION_AUTO_SEND_IDLE;
  if (commit.text.trim().length === 0) return PROMACHOS_DICTATION_AUTO_SEND_IDLE;
  if (
    state.target.ownerKey !== commit.ownerKey ||
    state.target.draftKey !== commit.draftKey ||
    state.target.resetGeneration !== commit.resetGeneration
  ) {
    return PROMACHOS_DICTATION_AUTO_SEND_IDLE;
  }
  return {
    status: "ready-to-send",
    target: state.target,
    committedText: commit.text,
  };
}

/**
 * Computes a dictation insertion point that never overwrites an inline file or context chip.
 * When `selection` overlaps any inline reference, collapses to the end of the overlapped range so
 * `setComposerDraftText` preserves every attached file.
 */
export function resolvePromachosDictationSelection(
  draftText: string,
  selection: { readonly start: number; readonly end: number },
): { readonly start: number; readonly end: number } {
  const clampedStart = Math.max(0, Math.min(draftText.length, selection.start));
  const clampedEnd = Math.max(clampedStart, Math.min(draftText.length, selection.end));
  const refs = collectComposerContextReferences(draftText);
  if (refs.length === 0) {
    return { start: clampedStart, end: clampedEnd };
  }
  let insertion = clampedEnd;
  let overlapsRef = false;
  for (const ref of refs) {
    const rangeOverlaps =
      clampedStart < clampedEnd && clampedStart < ref.end && clampedEnd > ref.start;
    const caretInside =
      clampedStart === clampedEnd && clampedStart > ref.start && clampedStart < ref.end;
    if (rangeOverlaps || caretInside) {
      overlapsRef = true;
      if (ref.end > insertion) insertion = ref.end;
    }
  }
  return overlapsRef
    ? { start: insertion, end: insertion }
    : { start: clampedStart, end: clampedEnd };
}

export type PromachosDictationLiveState = {
  readonly mounted: boolean;
  readonly promachos: boolean;
  readonly screenFocused: boolean;
  readonly hidden: boolean;
  readonly sendEpoch: number;
  readonly ownerKey: string;
  readonly draftKey: string;
  readonly resetGeneration: number;
  readonly connectionState: RemoteClientConnectionState;
  readonly canOperateThread: boolean;
  readonly hasPendingNativeImages: boolean;
  readonly holdsOnlyText: boolean;
  readonly currentDraftText: string;
  /** Approvals a send would decline now. */
  readonly approvals: PromachosDictationApprovals;
};

function isPromachosDictationStillSendable(
  target: PromachosDictationTarget,
  expectedText: string,
  expectedEpoch: number,
  live: PromachosDictationLiveState,
): boolean {
  return (
    live.mounted &&
    live.promachos &&
    live.screenFocused &&
    !live.hidden &&
    live.sendEpoch === expectedEpoch &&
    live.ownerKey === target.ownerKey &&
    live.draftKey === target.draftKey &&
    live.resetGeneration === target.resetGeneration &&
    live.connectionState === "connected" &&
    live.canOperateThread &&
    !live.hasPendingNativeImages &&
    !hasNewApproval(target.approvals, live.approvals) &&
    expectedText.trim().length > 0 &&
    live.currentDraftText === expectedText
  );
}

/**
 * Applies a user-initiated composer draft text change and advances the dictation send epoch
 * synchronously whenever the text actually changed, so an edit-and-undo during a pending editor
 * flush permanently cancels the old auto-send while an unchanged editor acknowledgement does not.
 */
export function applyPromachosComposerTextChange(input: {
  readonly currentText: string;
  readonly nextText: string;
  readonly isSubmissionLocked: boolean;
  readonly onChangeDraftMessage: (value: string) => void;
  readonly onAdvanceSendEpoch: () => void;
}): boolean {
  if (input.isSubmissionLocked) return false;
  if (input.nextText !== input.currentText) {
    input.onAdvanceSendEpoch();
  }
  input.onChangeDraftMessage(input.nextText);
  return true;
}

export async function runPromachosDictationAutoSend(input: {
  readonly target: PromachosDictationTarget;
  readonly expectedText: string;
  readonly readLiveState: () => PromachosDictationLiveState;
  readonly tryUsageLimitsCommand: (committedText: string, holdsOnlyText: boolean) => boolean;
  readonly dispatchSend: (stillSendable: () => boolean) => Promise<void>;
}): Promise<"aborted" | "usage-limits" | "dispatched"> {
  const live = input.readLiveState();
  const expectedEpoch = live.sendEpoch;
  const stillSendable = () =>
    isPromachosDictationStillSendable(
      input.target,
      input.expectedText,
      expectedEpoch,
      input.readLiveState(),
    );
  if (!stillSendable()) return "aborted";
  if (input.tryUsageLimitsCommand(live.currentDraftText, live.holdsOnlyText)) {
    return "usage-limits";
  }
  await input.dispatchSend(stillSendable);
  return "dispatched";
}

export function reconcilePromachosDictationAutoSend(
  state: PromachosDictationAutoSendState,
  snapshot: {
    readonly promachos: boolean;
    readonly phase: VoiceInputPhase;
    readonly ownerKey: string;
    readonly draftKey: string;
    readonly resetGeneration: number;
    readonly screenFocused: boolean;
    readonly hidden: boolean;
    readonly connectionState: RemoteClientConnectionState;
    readonly canOperateThread: boolean;
    readonly canSend: boolean;
    readonly hasPendingNativeImages: boolean;
    readonly currentDraftText: string;
  },
): {
  readonly nextState: PromachosDictationAutoSendState;
  readonly shouldSubmit: boolean;
  readonly target: PromachosDictationTarget | null;
  readonly expectedText: string | null;
} {
  if (state.status === "idle") {
    return {
      nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
      shouldSubmit: false,
      target: null,
      expectedText: null,
    };
  }

  const stillOwnsTarget =
    snapshot.promachos &&
    snapshot.screenFocused &&
    !snapshot.hidden &&
    !snapshot.hasPendingNativeImages &&
    snapshot.ownerKey === state.target.ownerKey &&
    snapshot.draftKey === state.target.draftKey &&
    snapshot.resetGeneration === state.target.resetGeneration &&
    snapshot.connectionState === "connected" &&
    snapshot.canOperateThread;

  if (!stillOwnsTarget) {
    return {
      nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
      shouldSubmit: false,
      target: null,
      expectedText: null,
    };
  }

  if (state.status === "armed") {
    if (
      snapshot.phase === "recording" ||
      snapshot.phase === "transcribing" ||
      snapshot.phase === "post-processing"
    ) {
      return { nextState: state, shouldSubmit: false, target: null, expectedText: null };
    }
    return {
      nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
      shouldSubmit: false,
      target: null,
      expectedText: null,
    };
  }

  if (snapshot.phase === "transcribing" || snapshot.phase === "post-processing") {
    return { nextState: state, shouldSubmit: false, target: null, expectedText: null };
  }

  if (
    snapshot.phase === "idle" &&
    snapshot.canSend &&
    snapshot.currentDraftText === state.committedText &&
    state.committedText.trim().length > 0
  ) {
    return {
      nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
      shouldSubmit: true,
      target: state.target,
      expectedText: state.committedText,
    };
  }

  return {
    nextState: PROMACHOS_DICTATION_AUTO_SEND_IDLE,
    shouldSubmit: false,
    target: null,
    expectedText: null,
  };
}

export type PromachosDictationNoticeEntry = {
  readonly id: number;
  readonly message: string;
};

const notices = new Map<string, PromachosDictationNoticeEntry>();
const noticeTimers = new Map<string, ReturnType<typeof setTimeout>>();
const noticeListeners = new Set<() => void>();
let nextNoticeId = 0;

function notifyNoticeListeners(): void {
  for (const listener of noticeListeners) listener();
}

export function showPromachosDictationNotice(
  threadKey: string,
  message: string,
  durationMs: number = PROMACHOS_DICTATION_NOTICE_DURATION_MS,
): void {
  const existingTimer = noticeTimers.get(threadKey);
  if (existingTimer !== undefined) {
    clearTimeout(existingTimer);
    noticeTimers.delete(threadKey);
  }
  const entry: PromachosDictationNoticeEntry = { id: ++nextNoticeId, message };
  notices.set(threadKey, entry);
  notifyNoticeListeners();
  if (durationMs > 0) {
    const timer = setTimeout(() => {
      if (notices.get(threadKey)?.id !== entry.id) return;
      notices.delete(threadKey);
      noticeTimers.delete(threadKey);
      notifyNoticeListeners();
    }, durationMs);
    noticeTimers.set(threadKey, timer);
  }
}

export function clearPromachosDictationNotice(threadKey: string): void {
  const existingTimer = noticeTimers.get(threadKey);
  if (existingTimer !== undefined) {
    clearTimeout(existingTimer);
    noticeTimers.delete(threadKey);
  }
  if (!notices.delete(threadKey)) return;
  notifyNoticeListeners();
}

export function currentPromachosDictationNotice(
  threadKey: string,
): PromachosDictationNoticeEntry | null {
  return notices.get(threadKey) ?? null;
}

function subscribeNotices(listener: () => void): () => void {
  noticeListeners.add(listener);
  return () => {
    noticeListeners.delete(listener);
  };
}

export function usePromachosDictationNotice(
  threadKey: string,
): PromachosDictationNoticeEntry | null {
  return useSyncExternalStore(subscribeNotices, () => currentPromachosDictationNotice(threadKey));
}

const autoSends = new Map<string, PromachosDictationAutoSendState>();
const autoSendListeners = new Set<() => void>();

function notifyAutoSendListeners(): void {
  for (const listener of autoSendListeners) listener();
}

export function currentPromachosDictationAutoSend(
  ownerKey: string,
): PromachosDictationAutoSendState {
  return autoSends.get(ownerKey) ?? PROMACHOS_DICTATION_AUTO_SEND_IDLE;
}

export function setPromachosDictationAutoSend(
  ownerKey: string,
  state: PromachosDictationAutoSendState,
): void {
  const previous = currentPromachosDictationAutoSend(ownerKey);
  if (previous === state) return;
  if (state.status === "idle") {
    if (!autoSends.delete(ownerKey)) return;
  } else {
    autoSends.set(ownerKey, state);
  }
  notifyAutoSendListeners();
}

function subscribeAutoSend(listener: () => void): () => void {
  autoSendListeners.add(listener);
  return () => {
    autoSendListeners.delete(listener);
  };
}

export function usePromachosDictationAutoSend(ownerKey: string): PromachosDictationAutoSendState {
  return useSyncExternalStore(subscribeAutoSend, () => currentPromachosDictationAutoSend(ownerKey));
}
