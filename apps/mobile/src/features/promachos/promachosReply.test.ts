import {
  threadFeedEntryMatchesSource,
  type ThreadFeedEntry,
} from "@t3tools/client-runtime/work-log/thread-feed";
import { parseSideChatCommand } from "@t3tools/shared/composerTrigger";
import {
  ASSISTANT_CITATION_MAX_TEXT_LENGTH,
  AssistantCitation,
} from "@t3tools/contracts/assistantCitations";
import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import {
  assistantCitationsToPlainText,
  collectAssistantCitations,
  expandAssistantCitationsForProvider,
} from "@t3tools/shared/assistantCitations";
import * as Schema from "effect/Schema";
import { mSource } from "gt-react-native";
import { describe, expect, it, vi } from "vite-plus/test";

import {
  citationSegments,
  citationText,
  collectMobileAssistantTextSelectors,
} from "../../lib/assistantCitationSelection";
import {
  dismissMissedThreadMessageJumpQuote,
  finishThreadMessageJump,
  missedThreadMessageJumpQuote,
  pendingThreadMessageJump,
  requestThreadMessageJump,
  threadMessageJumpLanding,
  threadHistoryJumpStep,
} from "@t3tools/client-runtime/thread-message-jump";
import { promachosBubbleFragments } from "./promachosBubbleFragments";
import { PROMACHOS_TYPING_ROW_ID, promachosFeedRows } from "./promachosFeed";
import {
  PROMACHOS_REPLY_THRESHOLD,
  activePromachosReply,
  clearPromachosReplyIfStill,
  leavePromachosReplyThread,
  locatePromachosReplyQuote,
  pendingPromachosReply,
  promachosQuoteJumps,
  promachosReplyArmed,
  promachosReplyCitation,
  promachosReplyMessageText,
  promachosReplyOffset,
  promachosReplySendable,
  promachosReplyVisit,
  restorePromachosReply,
  setPromachosReply,
} from "./promachosReply";

const source = {
  environmentId: EnvironmentId.make("env-1"),
  threadId: ThreadId.make("thread-1"),
  messageId: MessageId.make("message-1"),
};
const isCitation = Schema.is(AssistantCitation);

describe("promachosReplyOffset", () => {
  it("follows a rightward drag and ignores a leftward one", () => {
    expect(promachosReplyOffset(0)).toBe(0);
    expect(promachosReplyOffset(-40)).toBe(0);
    expect(promachosReplyOffset(30)).toBe(30);
    expect(promachosReplyOffset(PROMACHOS_REPLY_THRESHOLD)).toBe(PROMACHOS_REPLY_THRESHOLD);
  });

  it("resists a drag past the threshold without stopping or jumping", () => {
    const justPast = promachosReplyOffset(PROMACHOS_REPLY_THRESHOLD + 1);
    const farPast = promachosReplyOffset(PROMACHOS_REPLY_THRESHOLD + 100);
    expect(justPast - PROMACHOS_REPLY_THRESHOLD).toBeGreaterThan(0);
    expect(justPast - PROMACHOS_REPLY_THRESHOLD).toBeLessThan(1);
    expect(farPast).toBeGreaterThan(justPast);
    expect(farPast).toBeLessThan(PROMACHOS_REPLY_THRESHOLD + 100);
  });

  it("arms the reply only from the threshold on", () => {
    expect(promachosReplyArmed(PROMACHOS_REPLY_THRESHOLD - 1)).toBe(false);
    expect(promachosReplyArmed(PROMACHOS_REPLY_THRESHOLD)).toBe(true);
    expect(promachosReplyArmed(-PROMACHOS_REPLY_THRESHOLD)).toBe(false);
  });
});

describe("promachosReplyCitation", () => {
  const markdown = "First **bold** thought.\n\nSecond thought, with a [link](https://example.com).";
  const locateIn = (quote: string) =>
    collectMobileAssistantTextSelectors(markdown, "0:0", quote)[0]?.selector;

  it("cites the swiped bubble's own text at its place in the message", () => {
    const bubbles = promachosBubbleFragments(markdown).flatMap((fragment) =>
      fragment.kind === "bubble" ? [fragment.markdown] : [],
    );
    expect(bubbles).toHaveLength(2);
    const citation = promachosReplyCitation(source, citationText(bubbles[1]!), locateIn);
    expect(citation).toEqual({
      version: 1,
      ...source,
      text: "Second thought, with a link.",
      start: 20,
      end: 48,
      prefix: "First bold thought. ",
      suffix: "",
    });
    expect(isCitation(citation)).toBe(true);
  });

  // The feed's swipe: the bubble's rendered text, looked for from where the text before it ends.
  const locate = vi.fn(locatePromachosReplyQuote);
  const swipe = (message: string, bubble: number) => {
    const fragment = promachosBubbleFragments(message).filter(
      (candidate) => candidate.kind === "bubble",
    )[bubble]!;
    return promachosReplyCitation(source, citationText(fragment.markdown), (quote) =>
      locate(
        citationSegments(message, undefined, undefined, mSource),
        "0:0",
        quote,
        citationText(message.slice(0, fragment.offset)),
      ),
    );
  };

  it("cites the swiped one of two identical bubbles", () => {
    const repeated = "Same words.\n\nSomething else.\n\nSame words.";
    expect(swipe(repeated, 0)).toMatchObject({ start: 0, end: 11, prefix: "" });
    expect(swipe(repeated, 2)).toMatchObject({
      start: 28,
      end: 39,
      prefix: "Same words. Something else. ",
      suffix: "",
    });
  });

  it("cites the swiped bubble when its words also match across the bubble before it", () => {
    expect(swipe("Yes\n\nYes Yes", 0)).toMatchObject({ text: "Yes", start: 0, end: 3 });
    expect(swipe("Yes\n\nYes Yes", 1)).toMatchObject({ text: "Yes Yes", start: 4, end: 11 });
  });

  it("cites the last of more identical bubbles than the selection menu lists", () => {
    const many = Array.from({ length: 21 }, () => "Same.").join("\n\n");
    expect(swipe(many, 20)).toMatchObject({ text: "Same.", start: 120, end: 125 });
    expect(swipe(many, 7)).toMatchObject({ start: 42, end: 47 });
  });

  it("has nothing to cite in a bubble of only an image, and looks for nothing", () => {
    locate.mockClear();
    const withImage = "Look at this.\n\n![chart](https://example.com/chart.png)";
    expect(promachosBubbleFragments(withImage)).toHaveLength(2);
    expect(swipe(withImage, 1)).toBeNull();
    expect(locate).not.toHaveBeenCalled();
    expect(
      locatePromachosReplyQuote(
        citationSegments(withImage, undefined, undefined, mSource),
        "0:0",
        "",
        "",
      ),
    ).toBeUndefined();
  });

  it("cuts a long bubble to the longest quote a citation holds", () => {
    const citation = promachosReplyCitation(
      source,
      `  ${"word ".repeat(ASSISTANT_CITATION_MAX_TEXT_LENGTH)}`,
      () => undefined,
    );
    expect(citation?.text.length).toBeLessThanOrEqual(ASSISTANT_CITATION_MAX_TEXT_LENGTH);
    expect(citation?.text.startsWith("word word")).toBe(true);
    expect(citation?.text.endsWith("word")).toBe(true);
    expect(isCitation(citation)).toBe(true);
  });

  it("still names the message when the quote cannot be placed in it", () => {
    const citation = promachosReplyCitation(source, "Rendered differently", () => undefined);
    expect(citation).toMatchObject({ ...source, text: "Rendered differently", start: 0, end: 20 });
    expect(isCitation(citation)).toBe(true);
  });

  it("has nothing to cite in a bubble without text", () => {
    expect(promachosReplyCitation(source, " \n ", locateIn)).toBeNull();
  });
});

describe("promachosReplyMessageText", () => {
  const reply = promachosReplyCitation(source, "Second thought.", () => undefined)!;

  it("sends the quote above the text, in the form every client parses", () => {
    const text = promachosReplyMessageText(reply, "Agreed, do that.");
    expect(text.endsWith("\nAgreed, do that.")).toBe(true);
    expect(collectAssistantCitations(text).map((match) => match.citation)).toEqual([reply]);
    expect(assistantCitationsToPlainText(text)).toBe("Second thought.\nAgreed, do that.");
  });

  it("leaves a message without a reply as written", () => {
    expect(promachosReplyMessageText(null, "Plain message")).toBe("Plain message");
  });

  it("carries the reply into a side question read from the text as typed", () => {
    const typed = "/side why this one?";
    // The quote in front would hide the command, so it is read first and the quote added after.
    expect(parseSideChatCommand(promachosReplyMessageText(reply, typed))).toBeNull();
    const command = parseSideChatCommand(typed);
    expect(command).toEqual({ prompt: "why this one?" });
    const prompt = promachosReplyMessageText(reply, command!.prompt);
    expect(collectAssistantCitations(prompt).map((match) => match.citation)).toEqual([reply]);
    expect(prompt.endsWith("\nwhy this one?")).toBe(true);
    expect(promachosReplyMessageText(reply, "")).toBe(prompt.slice(0, prompt.indexOf("\n")));
  });

  it("counts the quote and its expansion against the longest message a turn takes", () => {
    const send = { approvalRedirect: false };
    const full = "x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
    expect(promachosReplySendable(null, full, send)).toBe(true);
    expect(promachosReplySendable(reply, full, send)).toBe(false);
    expect(
      promachosReplySendable(reply, "x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS - 200), send),
    ).toBe(false);
    expect(promachosReplySendable(reply, "Agreed, do that.", send)).toBe(true);
  });

  // The swipe and the send both ask this one question, with the same answer for the same draft.
  it("measures a side question as the side chat gets it, at the swipe and the send alike", () => {
    const expanded = (text: string) =>
      expandAssistantCitationsForProvider(promachosReplyMessageText(reply, text)).length;
    // The longest side question whose quoted, expanded prompt is exactly the limit.
    const question = "x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS - (expanded("x") - 1));
    expect(expanded(question)).toBe(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
    expect(expanded(`${question}x`)).toBe(PROVIDER_SEND_TURN_MAX_INPUT_CHARS + 1);
    const send = { approvalRedirect: false };
    expect(promachosReplySendable(reply, `/side ${question}`, send)).toBe(true);
    expect(promachosReplySendable(reply, `/side ${question}x`, send)).toBe(false);
    expect(promachosReplySendable(reply, question, send)).toBe(true);
    expect(promachosReplySendable(reply, `${question}x`, send)).toBe(false);
    // An approval redirect sends `/side` as its text, so there the command counts.
    const redirect = { approvalRedirect: true };
    expect(promachosReplySendable(reply, `/side ${question}`, redirect)).toBe(false);
    expect(promachosReplySendable(reply, question, redirect)).toBe(true);
  });

  it("does not count space around the draft, which the send trims away", () => {
    const expanded = (text: string) =>
      expandAssistantCitationsForProvider(promachosReplyMessageText(reply, text)).length;
    const exact = "x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS - (expanded("x") - 1));
    expect(expanded(exact)).toBe(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
    // Each draft's destination payload is exactly the limit; a redirect keeps `/side ` in it.
    const drafts = [
      { typed: exact, approvalRedirect: false },
      { typed: `/side ${exact}`, approvalRedirect: false },
      { typed: `/side ${exact.slice(6)}`, approvalRedirect: true },
    ];
    for (const { typed, approvalRedirect } of drafts) {
      expect(promachosReplySendable(reply, typed, { approvalRedirect })).toBe(true);
      expect(promachosReplySendable(reply, `${typed} `, { approvalRedirect })).toBe(true);
      expect(promachosReplySendable(reply, ` ${typed}\n`, { approvalRedirect })).toBe(true);
      expect(promachosReplySendable(reply, `${typed}x`, { approvalRedirect })).toBe(false);
    }
  });
});

describe("promachosQuoteJumps", () => {
  it("scrolls to a quote of the open thread and opens the sheet for any other", () => {
    expect(promachosQuoteJumps(source, source)).toBe(true);
    expect(promachosQuoteJumps(source, { ...source, threadId: ThreadId.make("thread-2") })).toBe(
      false,
    );
    expect(
      promachosQuoteJumps(source, { ...source, environmentId: EnvironmentId.make("env-2") }),
    ).toBe(false);
    expect(promachosQuoteJumps(source, null)).toBe(false);
  });
});

describe("a tapped quote of the open thread", () => {
  const threadKey = "env-1:thread-1";
  const quote = promachosReplyCitation(source, "Second thought.", () => undefined)!;
  const found = {
    messageLoaded: false,
    contentReady: true,
    historyLoading: false,
    historyUnloaded: true,
    historyFailed: false,
  };

  it("lands at once on a loaded message and can be tapped again", () => {
    requestThreadMessageJump(threadKey, quote.messageId, quote);
    expect(pendingThreadMessageJump(threadKey)).toBe(quote.messageId);
    expect(threadHistoryJumpStep({ ...found, messageLoaded: true })).toBe("wait");
    finishThreadMessageJump(threadKey);
    expect(pendingThreadMessageJump(threadKey)).toBeNull();
    expect(missedThreadMessageJumpQuote(threadKey)).toBeNull();
    requestThreadMessageJump(threadKey, quote.messageId, quote);
    expect(pendingThreadMessageJump(threadKey)).toBe(quote.messageId);
    finishThreadMessageJump(threadKey);
  });

  it("loads earlier history until the message is there", () => {
    expect(threadHistoryJumpStep(found)).toBe("load");
    expect(threadHistoryJumpStep({ ...found, historyLoading: true })).toBe("wait");
    expect(threadHistoryJumpStep({ ...found, contentReady: false })).toBe("wait");
    expect(threadHistoryJumpStep({ ...found, messageLoaded: true })).toBe("wait");
  });

  it.each([
    ["history is exhausted", { ...found, historyUnloaded: false }],
    ["history fails to load", { ...found, historyFailed: true }],
  ])("opens the quote's sheet when %s", (_, state) => {
    requestThreadMessageJump(threadKey, quote.messageId, quote);
    expect(threadHistoryJumpStep(state)).toBe("miss");
    finishThreadMessageJump(threadKey, "missed");
    expect(pendingThreadMessageJump(threadKey)).toBeNull();
    expect(missedThreadMessageJumpQuote(threadKey)).toBe(quote);
    expect(missedThreadMessageJumpQuote("env-1:thread-2")).toBeNull();
    dismissMissedThreadMessageJumpQuote();
    expect(missedThreadMessageJumpQuote(threadKey)).toBeNull();
  });

  it("waits out a history load slower than a palette jump is kept for", () => {
    using now = vi.spyOn(Date, "now").mockReturnValue(0);
    requestThreadMessageJump(threadKey, quote.messageId, quote);
    now.mockReturnValue(31_000);
    expect(pendingThreadMessageJump(threadKey)).toBe(quote.messageId);
    finishThreadMessageJump(threadKey, "missed");
    expect(missedThreadMessageJumpQuote(threadKey)).toBe(quote);
    dismissMissedThreadMessageJumpQuote();

    now.mockReturnValue(0);
    requestThreadMessageJump(threadKey, quote.messageId);
    now.mockReturnValue(31_000);
    expect(pendingThreadMessageJump(threadKey)).toBeNull();
    finishThreadMessageJump(threadKey);
  });

  it("opens the sheet for a loaded message the feed shows no row for", () => {
    // His reply is in the thread's data while he writes it, but the chat shows his typing line.
    const writing = {
      type: "message",
      id: quote.messageId,
      createdAt: "2026-11-23T14:00:00.000Z",
      runId: "run-1",
      message: { role: "assistant", streaming: true },
    } as unknown as ThreadFeedEntry;
    const shown = promachosFeedRows([writing]);
    expect(threadFeedEntryMatchesSource(writing, quote.messageId)).toBe(true);
    expect(shown.map((row) => row.id)).toContain(PROMACHOS_TYPING_ROW_ID);
    const rowIndex = shown.findIndex((row) => threadFeedEntryMatchesSource(row, quote.messageId));
    expect(threadMessageJumpLanding(rowIndex)).toBe("missed");
    expect(threadMessageJumpLanding(0)).toBe("landed");

    requestThreadMessageJump(threadKey, quote.messageId, quote);
    finishThreadMessageJump(threadKey, threadMessageJumpLanding(rowIndex));
    expect(missedThreadMessageJumpQuote(threadKey)).toBe(quote);
    dismissMissedThreadMessageJumpQuote();
  });

  it("shows no sheet for a missed jump that no quote asked for", () => {
    requestThreadMessageJump(threadKey, quote.messageId);
    finishThreadMessageJump(threadKey, "missed");
    expect(missedThreadMessageJumpQuote(threadKey)).toBeNull();
  });
});

describe("pending reply", () => {
  it("is not shown or started while a queued message is edited, and returns after", () => {
    const reply = promachosReplyCitation(source, "Second thought.", () => undefined)!;
    expect(activePromachosReply(reply, { editingQueuedRun: true })).toBeNull();
    expect(activePromachosReply(reply, { editingQueuedRun: false })).toBe(reply);
  });

  it("is kept per thread until it is cleared", () => {
    const reply = promachosReplyCitation(source, "Second thought.", () => undefined)!;
    setPromachosReply("env-1:thread-1", reply);
    expect(pendingPromachosReply("env-1:thread-1")).toBe(reply);
    expect(pendingPromachosReply("env-1:thread-2")).toBeNull();
    setPromachosReply("env-1:thread-1", null);
    expect(pendingPromachosReply("env-1:thread-1")).toBeNull();
  });

  it("is not sent stale or cleared for a send that waited while it changed", () => {
    const key = "env-1:thread-redirect";
    const first = promachosReplyCitation(source, "Second thought.", () => undefined)!;
    const second = promachosReplyCitation(source, "Another thought.", () => undefined)!;
    // The send reads the reply, then waits on the approval it declines.
    setPromachosReply(key, first);
    const read = pendingPromachosReply(key);

    setPromachosReply(key, second);
    expect(pendingPromachosReply(key) !== read).toBe(true);
    clearPromachosReplyIfStill(key, read);
    expect(pendingPromachosReply(key)).toBe(second);

    setPromachosReply(key, null);
    expect(pendingPromachosReply(key) !== read).toBe(true);
    clearPromachosReplyIfStill(key, read);
    expect(pendingPromachosReply(key)).toBeNull();

    setPromachosReply(key, first);
    expect(pendingPromachosReply(key) !== read).toBe(false);
    clearPromachosReplyIfStill(key, read);
    expect(pendingPromachosReply(key)).toBeNull();
  });

  it("comes back after a failed send only while the thread is still open", () => {
    const key = "env-1:thread-visit";
    const reply = promachosReplyCitation(source, "Second thought.", () => undefined)!;
    const send = () => {
      setPromachosReply(key, reply);
      const visit = promachosReplyVisit(key);
      setPromachosReply(key, null);
      return visit;
    };

    restorePromachosReply(key, reply, send());
    expect(pendingPromachosReply(key)).toBe(reply);

    const departed = send();
    leavePromachosReplyThread(key);
    restorePromachosReply(key, reply, departed);
    expect(pendingPromachosReply(key)).toBeNull();

    // A reply chosen while the send was failing is the one the user wants.
    const other = promachosReplyCitation(source, "Another thought.", () => undefined)!;
    const visit = send();
    setPromachosReply(key, other);
    restorePromachosReply(key, reply, visit);
    expect(pendingPromachosReply(key)).toBe(other);
    leavePromachosReplyThread(key);
    expect(pendingPromachosReply(key)).toBeNull();
  });
});
