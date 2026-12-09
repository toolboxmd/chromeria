import { parseSideChatCommand } from "@t3tools/shared/composerTrigger";
import {
  ASSISTANT_CITATION_MAX_TEXT_LENGTH,
  AssistantCitation,
  EnvironmentId,
  MessageId,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  ThreadId,
} from "@t3tools/contracts";
import {
  assistantCitationsToPlainText,
  collectAssistantCitations,
} from "@t3tools/shared/assistantCitations";
import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import {
  citationText,
  collectMobileAssistantTextSelectors,
} from "../../lib/assistantCitationSelection";
import {
  dismissMissedThreadMessageJumpQuote,
  finishThreadMessageJump,
  missedThreadMessageJumpQuote,
  pendingThreadMessageJump,
  requestThreadMessageJump,
  threadMessageJumpStep,
} from "../threads/threadMessageJump";
import { promachosBubbleFragments } from "./promachosBubbleFragments";
import {
  PROMACHOS_REPLY_THRESHOLD,
  activePromachosReply,
  pendingPromachosReply,
  promachosQuoteJumps,
  promachosReplyArmed,
  promachosReplyCitation,
  promachosReplyMessageText,
  promachosReplyOccurrence,
  promachosReplyOffset,
  promachosReplySendable,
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

  it("cites the swiped one of two identical bubbles", () => {
    const repeated = "Same words.\n\nSomething else.\n\nSame words.";
    const fragments = promachosBubbleFragments(repeated);
    const last = fragments.at(-1)!;
    expect(last).toMatchObject({ kind: "bubble", markdown: "Same words." });
    const quote = citationText("Same words.");
    const locate = (before: string) => (text: string) =>
      collectMobileAssistantTextSelectors(repeated, "0:0", text)[
        promachosReplyOccurrence(citationText(before), text)
      ]?.selector;
    expect(promachosReplyCitation(source, quote, locate(""))).toMatchObject({
      start: 0,
      end: 11,
      prefix: "",
    });
    expect(
      promachosReplyCitation(source, quote, locate(repeated.slice(0, last.offset))),
    ).toMatchObject({ start: 28, end: 39, prefix: "Same words. Something else. ", suffix: "" });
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
    const full = "x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
    expect(promachosReplySendable(null, full)).toBe(true);
    expect(promachosReplySendable(reply, full)).toBe(false);
    expect(
      promachosReplySendable(reply, "x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS - 200)),
    ).toBe(false);
    expect(promachosReplySendable(reply, "Agreed, do that.")).toBe(true);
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
    expect(threadMessageJumpStep({ ...found, messageLoaded: true })).toBe("wait");
    finishThreadMessageJump(threadKey);
    expect(pendingThreadMessageJump(threadKey)).toBeNull();
    expect(missedThreadMessageJumpQuote(threadKey)).toBeNull();
    requestThreadMessageJump(threadKey, quote.messageId, quote);
    expect(pendingThreadMessageJump(threadKey)).toBe(quote.messageId);
    finishThreadMessageJump(threadKey);
  });

  it("loads earlier history until the message is there", () => {
    expect(threadMessageJumpStep(found)).toBe("load");
    expect(threadMessageJumpStep({ ...found, historyLoading: true })).toBe("wait");
    expect(threadMessageJumpStep({ ...found, contentReady: false })).toBe("wait");
    expect(threadMessageJumpStep({ ...found, messageLoaded: true })).toBe("wait");
  });

  it.each([
    ["history is exhausted", { ...found, historyUnloaded: false }],
    ["history fails to load", { ...found, historyFailed: true }],
  ])("opens the quote's sheet when %s", (_, state) => {
    requestThreadMessageJump(threadKey, quote.messageId, quote);
    expect(threadMessageJumpStep(state)).toBe("miss");
    finishThreadMessageJump(threadKey, "missed");
    expect(pendingThreadMessageJump(threadKey)).toBeNull();
    expect(missedThreadMessageJumpQuote(threadKey)).toBe(quote);
    expect(missedThreadMessageJumpQuote("env-1:thread-2")).toBeNull();
    dismissMissedThreadMessageJumpQuote();
    expect(missedThreadMessageJumpQuote(threadKey)).toBeNull();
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
});
