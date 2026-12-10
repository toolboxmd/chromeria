import { describe, expect, it } from "vite-plus/test";

import {
  NO_REPLY_MARKER,
  deriveAssistantReplyRunFacts,
  isExactNoReplyMarker,
  isFailedSendToUserToolItem,
  presentAssistantReply,
  type AssistantReplyPresentation,
  type PresentAssistantReplyOptions,
} from "./noReply.ts";

describe("presentAssistantReply", () => {
  const wake: PresentAssistantReplyOptions = {
    streaming: false,
    runHasUser: false,
    runHasFailedSendToUser: false,
    hasAttachments: false,
  };

  it.each<[string, string, PresentAssistantReplyOptions, AssistantReplyPresentation]>([
    // Exact marker & ASCII whitespace
    ["exact marker on wake run", NO_REPLY_MARKER, wake, { kind: "hidden" }],
    [
      "ASCII whitespace around marker",
      " \t\n\r\f\v[[no-reply]] \t\r\n\f\v",
      wake,
      { kind: "hidden" },
    ],
    [
      "non-ASCII whitespace (NBSP) is not trimmed",
      `\u00a0${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: `\u00a0${NO_REPLY_MARKER}` },
    ],
    [
      "uppercase variant is not the marker",
      "[[NO-REPLY]]",
      wake,
      { kind: "text", text: "[[NO-REPLY]]" },
    ],
    ["empty completed message stays text", "", wake, { kind: "text", text: "" }],
    [
      "whitespace-only completed message stays text",
      "  \n ",
      wake,
      { kind: "text", text: "  \n " },
    ],

    // First-line and last-line standalone marker stripping
    [
      "first-line standalone marker stripped",
      `${NO_REPLY_MARKER}\nBuild is green.`,
      wake,
      { kind: "text", text: "Build is green." },
    ],
    [
      "first-line marker with CRLF and blank line stripped",
      `  ${NO_REPLY_MARKER}  \r\n\r\nBuild is green.\r\nAll tests passed.`,
      wake,
      { kind: "text", text: "Build is green.\r\nAll tests passed." },
    ],
    [
      "last-line standalone marker stripped",
      `Build is green.\n${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: "Build is green." },
    ],
    [
      "last-line marker with trailing blank lines stripped",
      `Build is green.\n\n  ${NO_REPLY_MARKER}  \n\n`,
      wake,
      { kind: "text", text: "Build is green." },
    ],
    [
      "first and last standalone markers both stripped",
      `${NO_REPLY_MARKER}\nOnly this stays.\n${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: "Only this stays." },
    ],
    [
      "two standalone marker lines with nothing between hide on wake run",
      `${NO_REPLY_MARKER}\n\n${NO_REPLY_MARKER}`,
      wake,
      { kind: "hidden" },
    ],
    [
      "two standalone marker lines show noReplyNote on user run",
      `${NO_REPLY_MARKER}\n\n${NO_REPLY_MARKER}`,
      { ...wake, runHasUser: true },
      { kind: "noReplyNote" },
    ],
    [
      "leading indentation of surviving body preserved after first-line strip",
      `${NO_REPLY_MARKER}\n    indented line`,
      wake,
      { kind: "text", text: "    indented line" },
    ],

    // Mid-text and inline markers stay verbatim
    [
      "mid-text standalone marker line stays",
      `First line\n${NO_REPLY_MARKER}\nLast line`,
      wake,
      { kind: "text", text: `First line\n${NO_REPLY_MARKER}\nLast line` },
    ],
    [
      "inline marker with prose stays",
      `Emit ${NO_REPLY_MARKER} when quiet.`,
      wake,
      { kind: "text", text: `Emit ${NO_REPLY_MARKER} when quiet.` },
    ],
    [
      "marker at start of line with trailing text stays",
      `${NO_REPLY_MARKER} done`,
      wake,
      { kind: "text", text: `${NO_REPLY_MARKER} done` },
    ],

    // Quoted in code stays verbatim
    [
      "marker in inline backticks stays",
      "`[[no-reply]]`",
      wake,
      { kind: "text", text: "`[[no-reply]]`" },
    ],
    [
      "marker inside fenced code block stays",
      "```\n[[no-reply]]\n```",
      wake,
      { kind: "text", text: "```\n[[no-reply]]\n```" },
    ],
    [
      "marker inside unclosed streaming fenced code block stays",
      "```\n[[no-reply]]",
      { ...wake, streaming: true },
      { kind: "text", text: "```\n[[no-reply]]" },
    ],
    [
      "standalone marker after a closed code block is stripped",
      "```\nhello\n```\n[[no-reply]]",
      wake,
      { kind: "text", text: "```\nhello\n```" },
    ],

    // Streaming prefixes (wake run) and diverging chunks
    [
      "streaming empty text hides on wake run",
      "",
      { ...wake, streaming: true },
      { kind: "hidden" },
    ],
    [
      "streaming ASCII whitespace hides on wake run",
      "  \n\t",
      { ...wake, streaming: true },
      { kind: "hidden" },
    ],
    ["streaming '[' hides on wake run", "[", { ...wake, streaming: true }, { kind: "hidden" }],
    ["streaming '[[' hides on wake run", "[[", { ...wake, streaming: true }, { kind: "hidden" }],
    [
      "streaming '  [[no-' hides on wake run",
      "  [[no-",
      { ...wake, streaming: true },
      { kind: "hidden" },
    ],
    [
      "streaming '[[no-reply]' hides on wake run",
      "[[no-reply]",
      { ...wake, streaming: true },
      { kind: "hidden" },
    ],
    [
      "streaming exact marker hides on wake run",
      NO_REPLY_MARKER,
      { ...wake, streaming: true },
      { kind: "hidden" },
    ],
    [
      "streaming '[ ' diverges (space breaks prefix)",
      "[ ",
      { ...wake, streaming: true },
      { kind: "text", text: "[ " },
    ],
    [
      "streaming '[Update]' diverges",
      "[Update]",
      { ...wake, streaming: true },
      { kind: "text", text: "[Update]" },
    ],
    [
      "streaming '[[no-x' diverges",
      "[[no-x",
      { ...wake, streaming: true },
      { kind: "text", text: "[[no-x" },
    ],
    [
      "streaming '[[no-reply]]x' diverges",
      "[[no-reply]]x",
      { ...wake, streaming: true },
      { kind: "text", text: "[[no-reply]]x" },
    ],
    [
      "streaming marker followed by real text strips first line",
      `${NO_REPLY_MARKER}\nReal update`,
      { ...wake, streaming: true },
      { kind: "text", text: "Real update" },
    ],

    // Guardrails: never hide on user run, failed send_to_user, attachments, or unknown runHasUser
    [
      "user-started run shows noReplyNote",
      NO_REPLY_MARKER,
      { ...wake, runHasUser: true },
      { kind: "noReplyNote" },
    ],
    [
      "failed send_to_user shows noReplyNote",
      NO_REPLY_MARKER,
      { ...wake, runHasFailedSendToUser: true },
      { kind: "noReplyNote" },
    ],
    [
      "attachments show noReplyNote",
      NO_REPLY_MARKER,
      { ...wake, hasAttachments: true },
      { kind: "noReplyNote" },
    ],
    [
      "unknown runHasUser (cold page) shows noReplyNote",
      NO_REPLY_MARKER,
      {
        streaming: false,
        runHasUser: undefined,
        runHasFailedSendToUser: false,
        hasAttachments: false,
      },
      { kind: "noReplyNote" },
    ],
    [
      "omitted options default to unknown runHasUser and show noReplyNote",
      NO_REPLY_MARKER,
      {},
      { kind: "noReplyNote" },
    ],
    [
      "streaming prefix on user run stays text (no false noReplyNote flash on '[')",
      "[",
      { ...wake, streaming: true, runHasUser: true },
      { kind: "text", text: "[" },
    ],
    [
      "streaming exact marker on user run shows noReplyNote",
      NO_REPLY_MARKER,
      { ...wake, streaming: true, runHasUser: true },
      { kind: "noReplyNote" },
    ],
    [
      "streaming empty text on unknown runHasUser stays text",
      "",
      { streaming: true, runHasUser: undefined },
      { kind: "text", text: "" },
    ],
  ])("%s", (_name, text, options, expected) => {
    expect(presentAssistantReply(text, options)).toEqual(expected);
  });

  it("recognizes exact marker with ASCII whitespace only", () => {
    expect(isExactNoReplyMarker("[[no-reply]]")).toBe(true);
    expect(isExactNoReplyMarker(" \t\r\n\f\v[[no-reply]]\n")).toBe(true);
    expect(isExactNoReplyMarker("\u00a0[[no-reply]]")).toBe(false);
    expect(isExactNoReplyMarker("[[no-reply]]\nmore")).toBe(false);
  });
});

describe("isFailedSendToUserToolItem", () => {
  it("flags failed, cancelled, and isError send_to_user dynamic tools only", () => {
    expect(
      isFailedSendToUserToolItem({
        type: "dynamic_tool",
        toolName: "mcp__t3-code__send_to_user",
        status: "failed",
      }),
    ).toBe(true);
    expect(
      isFailedSendToUserToolItem({
        type: "dynamic_tool",
        toolName: "t3-code.send_to_user",
        status: "cancelled",
      }),
    ).toBe(true);
    expect(
      isFailedSendToUserToolItem({
        type: "dynamic_tool",
        toolName: "send_to_user",
        status: "completed",
        output: { isError: true, content: [{ type: "text", text: "Denied" }] },
      }),
    ).toBe(true);
    expect(
      isFailedSendToUserToolItem({
        type: "dynamic_tool",
        toolName: "mcp__t3-code__send_to_user",
        status: "completed",
        output: { structuredContent: { sentMessage: "Draft" } },
      }),
    ).toBe(false);
    expect(
      isFailedSendToUserToolItem({
        type: "dynamic_tool",
        toolName: "mcp__t3-code__delegate_task",
        status: "failed",
      }),
    ).toBe(false);
  });
});

describe("deriveAssistantReplyRunFacts", () => {
  it("marks cold-page split runs without turn_start as unknown while keeping later runs known", () => {
    const facts = deriveAssistantReplyRunFacts(
      [
        { runId: "run-split", itemId: "item-1" },
        { runId: "run-wake", itemId: "item-2" },
        { runId: "run-user", itemId: "item-3", isUserCreatedMessage: true, isTurnStart: true },
        { runId: "run-failed-send", itemId: "item-4", isFailedSendToUser: true },
      ],
      { hasMoreHistory: true },
    );

    expect(facts.get("run-split")).toEqual({
      runHasUser: undefined,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-wake")).toEqual({
      runHasUser: false,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-user")).toEqual({
      runHasUser: true,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-failed-send")).toEqual({
      runHasUser: false,
      runHasFailedSendToUser: true,
    });
  });

  it("keeps an earliest run known when its turn_start is visible on the page", () => {
    const facts = deriveAssistantReplyRunFacts(
      [
        {
          runId: "run-scheduled",
          itemId: "item-1",
          isTurnStart: true,
          isUserCreatedMessage: false,
        },
      ],
      { hasMoreHistory: true },
    );

    expect(facts.get("run-scheduled")).toEqual({
      runHasUser: false,
      runHasFailedSendToUser: false,
    });
  });

  it("marks a run touching a mid-thread history gap as unknown unless a user message is visible", () => {
    const facts = deriveAssistantReplyRunFacts(
      [
        { runId: "run-gap", itemId: "seam-1" },
        { runId: "run-gap-user", itemId: "seam-2", isUserCreatedMessage: true },
      ],
      { historyGapSeamItemIds: new Set(["seam-1", "seam-2"]) },
    );

    expect(facts.get("run-gap")).toEqual({
      runHasUser: undefined,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-gap-user")).toEqual({
      runHasUser: true,
      runHasFailedSendToUser: false,
    });
  });
});
