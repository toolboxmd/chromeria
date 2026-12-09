import { ASSISTANT_CITATION_MAX_TEXT_LENGTH, type AssistantCitation } from "@t3tools/contracts";
import {
  createAssistantTextSelector,
  serializeAssistantCitation,
  splitsSurrogatePair,
  type AssistantTextSelector,
} from "@t3tools/shared/assistantCitations";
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
  const selector = locate(quote) ?? createAssistantTextSelector(quote, 0, quote.length);
  return selector ? { version: 1, ...source, ...selector, text: quote } : null;
}

/**
 * Which of a quote's occurrences in its segment the swiped bubble is: the count of those in the
 * text rendered before it, so the second of two identical bubbles cites itself, not the first.
 */
export function promachosReplyOccurrence(textBefore: string, quote: string): number {
  const before = textBefore.replace(/\s+/g, " ");
  const needle = quote.replace(/\s+/g, " ");
  let count = 0;
  for (let at = before.indexOf(needle); at !== -1; at = before.indexOf(needle, at + 1)) count += 1;
  return count;
}

/** The text a message is sent with: the reply's quote on its own line above what the user wrote. */
export function promachosReplyMessageText(reply: AssistantCitation | null, text: string): string {
  if (reply === null) return text;
  const quote = serializeAssistantCitation(reply);
  return text.length === 0 ? quote : `${quote}\n${text}`;
}

/** Whether a message with this reply fits a turn, quote and its expansion for the provider included. */
export function promachosReplySendable(reply: AssistantCitation | null, text: string): boolean {
  return (
    reply === null || assistantCitationDraftWithinLimit(promachosReplyMessageText(reply, text))
  );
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

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function usePromachosReply(threadKey: string): AssistantCitation | null {
  return useSyncExternalStore(subscribe, () => pendingPromachosReply(threadKey));
}
