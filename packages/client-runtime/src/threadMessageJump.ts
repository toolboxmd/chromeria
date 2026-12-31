// oxlint-disable effecttsgo/global-date -- Clients call this from React handlers and store snapshots, outside an Effect runtime.
import type { AssistantCitation } from "@t3tools/contracts/assistantCitations";
import type { MessageId } from "@t3tools/contracts/baseSchemas";

import {
  messageFoldRunId,
  threadFeedEntryMatchesSource,
  type ThreadFeedEntry,
  type ThreadFeedFoldDisplay,
  type ThreadFeedLatestRun,
} from "./work-log/threadFeed.ts";

// A palette message result opens its thread at that message. The thread
// screen reads the request while it shows that thread, and finishes it once
// the feed is there or the message cannot be found. A request whose thread
// never showed lapses, so a later plain open does not jump, as on web.
const PENDING_JUMP_MS = 30_000;
let pending: {
  readonly threadKey: string;
  readonly messageId: MessageId;
  readonly at: number;
  readonly quote?: AssistantCitation;
} | null = null;
// Fork: a tapped quote whose message could not be found opens in its sheet instead
// (toolboxmd/chromeria#1206).
let missedQuote: { readonly threadKey: string; readonly quote: AssistantCitation } | null = null;
const listeners = new Set<() => void>();

function notify() {
  for (const listener of listeners) listener();
}

export function requestThreadMessageJump(
  threadKey: string,
  messageId: MessageId,
  quote?: AssistantCitation,
): void {
  pending = { threadKey, messageId, at: Date.now(), ...(quote ? { quote } : {}) };
  missedQuote = null;
  notify();
}

/** The message this thread should open at, if a palette pick asked for one. */
export function pendingThreadMessageJump(threadKey: string): MessageId | null {
  // Fork: a tapped quote's thread is on screen, so its jump waits out a slow history load.
  return pending?.threadKey === threadKey &&
    (pending.quote !== undefined || Date.now() - pending.at < PENDING_JUMP_MS)
    ? pending.messageId
    : null;
}

export function finishThreadMessageJump(
  threadKey: string,
  outcome: "landed" | "missed" = "landed",
): void {
  if (pending?.threadKey !== threadKey) return;
  if (outcome === "missed" && pending.quote) missedQuote = { threadKey, quote: pending.quote };
  pending = null;
  notify();
}

/** What a pending jump whose message the feed lacks does next with the thread's history. */
export function threadHistoryJumpStep(input: {
  readonly messageLoaded: boolean;
  readonly contentReady: boolean;
  readonly historyLoading: boolean;
  /** Earlier history, a gap or a deferred turn could still hold the message. */
  readonly historyUnloaded: boolean;
  readonly historyFailed: boolean;
}): "wait" | "load" | "miss" {
  if (input.messageLoaded || !input.contentReady || input.historyLoading) return "wait";
  return !input.historyUnloaded || input.historyFailed ? "miss" : "load";
}

/**
 * How a jump ends once its message is loaded: at the message's row, or missed when the feed shows
 * no row for it, as while a Promachos reply still being written stands as his typing line.
 */
export function threadMessageJumpLanding(rowIndex: number): "landed" | "missed" {
  return rowIndex === -1 ? "missed" : "landed";
}

/** The quote this thread could not jump to, until its sheet closes. */
export function missedThreadMessageJumpQuote(threadKey: string): AssistantCitation | null {
  return missedQuote?.threadKey === threadKey ? missedQuote.quote : null;
}

export function dismissMissedThreadMessageJumpQuote(): void {
  if (missedQuote === null) return;
  missedQuote = null;
  notify();
}

export function subscribeThreadMessageJump(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** What a timeline does next to show the message or tool item a jump names. */
export function threadMessageJumpStep(input: {
  readonly sourceId: string;
  readonly feed: ReadonlyArray<ThreadFeedEntry>;
  readonly presented: ReadonlyArray<ThreadFeedEntry>;
  readonly latestRun: ThreadFeedLatestRun | null;
  /** The settings `presented` was built with. */
  readonly display: ThreadFeedFoldDisplay;
}) {
  const { sourceId, feed, presented, latestRun, display } = input;
  const entry = presented.find((row) => threadFeedEntryMatchesSource(row, sourceId));
  if (entry) return { _tag: "show", entry } as const;
  if (!feed.some((row) => threadFeedEntryMatchesSource(row, sourceId))) {
    return { _tag: "load" } as const;
  }
  const runId = messageFoldRunId(feed, sourceId, presented, latestRun, display);
  const fold = presented.find(
    (row): row is Extract<ThreadFeedEntry, { type: "run-fold" }> =>
      row.type === "run-fold" && row.runId === runId && !row.expanded,
  );
  return fold ? ({ _tag: "unfold", fold } as const) : ({ _tag: "hidden" } as const);
}
