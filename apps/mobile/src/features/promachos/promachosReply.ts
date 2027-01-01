import {
  ASSISTANT_CITATION_MAX_TEXT_LENGTH,
  type AssistantCitation,
} from "@t3tools/contracts/assistantCitations";
import {
  createAssistantTextSelector,
  serializeAssistantCitation,
  splitsSurrogatePair,
  type AssistantTextSelector,
} from "@t3tools/shared/assistantCitations";
import { parseSideChatCommand } from "@t3tools/shared/composerTrigger";
import { trimMessageText } from "@t3tools/shared/model";
import { useSyncExternalStore } from "react";

import { assistantCitationDraftWithinLimit } from "../../lib/composerContext";

/** How far right a bubble must be dragged for its release to start a reply. */
export const PROMACHOS_REPLY_THRESHOLD = 56;
/** The share of a drag past the threshold that still moves the bubble. */
const OVERDRAG_RESISTANCE = 0.2;

/** A bubble's horizontal offset for a pan's `translationX`: rightward only, resisting past the threshold. */
export function promachosReplyOffset(translationX: number): number {
  "worklet";
  if (translationX <= 0) return 0;
  if (translationX <= PROMACHOS_REPLY_THRESHOLD) return translationX;
  return (
    PROMACHOS_REPLY_THRESHOLD + (translationX - PROMACHOS_REPLY_THRESHOLD) * OVERDRAG_RESISTANCE
  );
}

/** Whether releasing a pan at `translationX` replies to the bubble. */
export function promachosReplyArmed(translationX: number): boolean {
  "worklet";
  return translationX >= PROMACHOS_REPLY_THRESHOLD;
}

/**
 * The citation a reply to one bubble sends: the bubble's text as the reader saw it, cut to the
 * longest quote a citation holds. `locate` finds that quote in its message; a quote it cannot
 * place still names its message, so the reply reaches it.
 */
export function promachosReplyCitation(
  source: Pick<AssistantCitation, "environmentId" | "threadId" | "messageId">,
  bubbleText: string,
  locate: (quote: string) => AssistantTextSelector | undefined,
): AssistantCitation | null {
  let quote = bubbleText.trim();
  if (quote.length > ASSISTANT_CITATION_MAX_TEXT_LENGTH) {
    const end = splitsSurrogatePair(quote, ASSISTANT_CITATION_MAX_TEXT_LENGTH)
      ? ASSISTANT_CITATION_MAX_TEXT_LENGTH - 1
      : ASSISTANT_CITATION_MAX_TEXT_LENGTH;
    quote = quote.slice(0, end).trimEnd();
  }
  // A bubble of only an image renders no text, so it has nothing to quote or to look for.
  if (quote.length === 0) return null;
  const selector = locate(quote) ?? createAssistantTextSelector(quote, 0, quote.length);
  return selector ? { version: 1, ...source, ...selector, text: quote } : null;
}

/**
 * Where a swiped bubble's quote sits in its message. The bubble starts where the text rendered
 * before it in its segment ends, so the first match from there on is its own, however often the
 * same words appear and wherever a match straddles two bubbles.
 */
export function locatePromachosReplyQuote(
  segments: ReadonlyArray<{ readonly path: string; readonly text: string }>,
  path: string,
  quote: string,
  textBefore: string,
): AssistantTextSelector | undefined {
  const normalize = (value: string) => value.replace(/\s+/g, " ");
  const needle = normalize(quote);
  if (needle.trim().length === 0) return undefined;
  const shown = segments.filter((segment) => segment.text.trim().length > 0);
  const index = shown.findIndex((segment) => segment.path === path);
  const segment = shown[index];
  if (!segment) return undefined;
  const local = normalize(segment.text).indexOf(needle, normalize(textBefore).trimEnd().length);
  if (local === -1) return undefined;
  const through = shown
    .slice(0, index + 1)
    .map((entry) => entry.text)
    .join("\n");
  const start = normalize(through).length - normalize(segment.text).length + local;
  const selector = createAssistantTextSelector(
    normalize(shown.map((entry) => entry.text).join("\n")),
    start,
    start + needle.length,
  );
  return selector ? { ...selector, text: quote } : undefined;
}

/** The text a message is sent with: the reply's quote on its own line above what the user wrote. */
export function promachosReplyMessageText(reply: AssistantCitation | null, text: string): string {
  if (reply === null) return text;
  const quote = serializeAssistantCitation(reply);
  return text.length === 0 ? quote : `${quote}\n${text}`;
}

/**
 * Whether a message with this reply fits a turn, the quote and its expansion for the provider
 * included. Measured as its destination gets it, at the swipe and at the send alike: a side
 * question goes without its `/side` command, while an approval redirect sends `/side` as text.
 */
export function promachosReplySendable(
  reply: AssistantCitation | null,
  text: string,
  send: { readonly approvalRedirect: boolean },
): boolean {
  if (reply === null) return true;
  // Trimmed as the send trims it, so space around the draft does not count at the swipe alone.
  const typed = trimMessageText(text);
  const sent = (send.approvalRedirect ? undefined : parseSideChatCommand(typed)?.prompt) ?? typed;
  return assistantCitationDraftWithinLimit(promachosReplyMessageText(reply, sent));
}

/** The reply the composer shows and sends; a queued-run edit saves only its own text, so none. */
export function activePromachosReply(
  reply: AssistantCitation | null,
  composer: { readonly editingQueuedRun: boolean },
): AssistantCitation | null {
  return composer.editingQueuedRun ? null : reply;
}

/** Whether tapping a quote scrolls the open thread to its message rather than opening its sheet. */
export function promachosQuoteJumps(
  citation: Pick<AssistantCitation, "environmentId" | "threadId">,
  openThread: Pick<AssistantCitation, "environmentId" | "threadId"> | null,
): boolean {
  return (
    openThread !== null &&
    citation.threadId === openThread.threadId &&
    citation.environmentId === openThread.environmentId
  );
}

// The bubble each thread's next message replies to. It lives beside the draft rather than in it,
// so the composer shows it as a pill and the text box holds only what the user wrote.
const replies = new Map<string, AssistantCitation>();
// How often each thread has been left, so a send that fails later knows its visit is over.
const visits = new Map<string, number>();
const listeners = new Set<() => void>();

export function setPromachosReply(threadKey: string, reply: AssistantCitation | null): void {
  if (reply === null) {
    if (!replies.delete(threadKey)) return;
  } else replies.set(threadKey, reply);
  for (const listener of listeners) listener();
}

export function pendingPromachosReply(threadKey: string): AssistantCitation | null {
  return replies.get(threadKey) ?? null;
}

/**
 * Clears the reply a send took, unless the user chose another or dismissed it while the send
 * waited; a newer reply is never the one this send carried.
 */
export function clearPromachosReplyIfStill(
  threadKey: string,
  reply: AssistantCitation | null,
): void {
  if (reply !== null && pendingPromachosReply(threadKey) === reply)
    setPromachosReply(threadKey, null);
}

/** The visit a send starts in; a reply goes back only to the visit that sent it. */
export function promachosReplyVisit(threadKey: string): number {
  return visits.get(threadKey) ?? 0;
}

/** Leaving the thread drops its reply and ends the visit. */
export function leavePromachosReplyThread(threadKey: string): void {
  visits.set(threadKey, promachosReplyVisit(threadKey) + 1);
  setPromachosReply(threadKey, null);
}

/** Puts back the reply of a send that failed, unless the user left or chose another since. */
export function restorePromachosReply(
  threadKey: string,
  reply: AssistantCitation | null,
  visit: number,
): void {
  if (reply === null || visit !== promachosReplyVisit(threadKey) || replies.has(threadKey)) return;
  setPromachosReply(threadKey, reply);
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function usePromachosReply(threadKey: string): AssistantCitation | null {
  return useSyncExternalStore(subscribe, () => pendingPromachosReply(threadKey));
}
