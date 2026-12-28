import { describe, expect, it } from "vite-plus/test";

import {
  NO_REPLY_MARKER,
  isExactNoReplyMarker,
  isFailedSendToUserToolItem,
  isRunActionTurnItem,
  presentAssistantReply,
  stripNoReplyMarker,
  type AssistantReplyPresentation,
  type PresentAssistantReplyOptions,
} from "./noReply.ts";

describe("stripNoReplyMarker", () => {
  it.each<[string, string, string]>([
    // Exact marker & ASCII whitespace
    ["exact marker", NO_REPLY_MARKER, ""],
    ["ASCII whitespace around marker", " \t\n\r\f\v[[no-reply]] \t\r\n\f\v", ""],
    [
      "non-ASCII whitespace (NBSP) is not trimmed",
      `\u00a0${NO_REPLY_MARKER}`,
      `\u00a0${NO_REPLY_MARKER}`,
    ],
    ["uppercase variant is not the marker", "[[NO-REPLY]]", "[[NO-REPLY]]"],

    // First-line and last-line standalone marker stripping
    ["first-line standalone marker", `${NO_REPLY_MARKER}\nBuild is green.`, "Build is green."],
    [
      "first-line marker with CRLF and blank line",
      `  ${NO_REPLY_MARKER}  \r\n\r\nBuild is green.\r\nAll tests passed.`,
      "Build is green.\r\nAll tests passed.",
    ],
    ["last-line standalone marker", `Build is green.\n${NO_REPLY_MARKER}`, "Build is green."],
    [
      "last-line marker with trailing blank lines",
      `Build is green.\n\n  ${NO_REPLY_MARKER}  \n\n`,
      "Build is green.",
    ],
    [
      "first and last standalone markers",
      `${NO_REPLY_MARKER}\nOnly this stays.\n${NO_REPLY_MARKER}`,
      "Only this stays.",
    ],
    [
      "two marker lines with nothing between stay",
      `${NO_REPLY_MARKER}\n\n${NO_REPLY_MARKER}`,
      `${NO_REPLY_MARKER}\n\n${NO_REPLY_MARKER}`,
    ],
    [
      "leading indentation of surviving body preserved",
      `${NO_REPLY_MARKER}\n    indented line`,
      "    indented line",
    ],

    // Mid-text and inline markers stay verbatim
    [
      "mid-text standalone marker line stays",
      `First line\n${NO_REPLY_MARKER}\nLast line`,
      `First line\n${NO_REPLY_MARKER}\nLast line`,
    ],
    [
      "inline marker with prose stays",
      `Emit ${NO_REPLY_MARKER} when quiet.`,
      `Emit ${NO_REPLY_MARKER} when quiet.`,
    ],
    ["marker with trailing text stays", `${NO_REPLY_MARKER} done`, `${NO_REPLY_MARKER} done`],

    // Quoted in code stays verbatim
    ["marker in inline backticks stays", "`[[no-reply]]`", "`[[no-reply]]`"],
    ["marker inside fenced code block stays", "```\n[[no-reply]]\n```", "```\n[[no-reply]]\n```"],
    ["marker after a closed code block strips", "```\nhello\n```\n[[no-reply]]", "```\nhello\n```"],
    [
      "marker inside trailing indented code block stays",
      `Here is the literal token:\n\n    ${NO_REPLY_MARKER}`,
      `Here is the literal token:\n\n    ${NO_REPLY_MARKER}`,
    ],
    [
      "marker inside tab-indented code block stays",
      `Here is the literal token:\n\n\t${NO_REPLY_MARKER}`,
      `Here is the literal token:\n\n\t${NO_REPLY_MARKER}`,
    ],
    [
      "marker inside leading indented code block stays",
      `    ${NO_REPLY_MARKER}\n\nExplanation.`,
      `    ${NO_REPLY_MARKER}\n\nExplanation.`,
    ],
    [
      "marker inside indented code block after Setext heading stays",
      `Example\n=======\n    ${NO_REPLY_MARKER}`,
      `Example\n=======\n    ${NO_REPLY_MARKER}`,
    ],
    [
      "marker inside indented code block after GFM table stays",
      `H | B\n--|--\n    ${NO_REPLY_MARKER}`,
      `H | B\n--|--\n    ${NO_REPLY_MARKER}`,
    ],
    [
      "marker after blank line following GFM table strips",
      `H | B\n--|--\n\n${NO_REPLY_MARKER}`,
      "H | B\n--|--",
    ],
  ])("%s", (_name, text, expected) => {
    expect(stripNoReplyMarker(text)).toBe(expected);
  });
});

describe("presentAssistantReply", () => {
  it.each<[string, string, PresentAssistantReplyOptions, AssistantReplyPresentation]>([
    // A server-normalized quiet reply
    ["a noReply reply shows the note", "", { noReply: true }, { kind: "noReplyNote" }],
    ["a blank completed reply hides", "", {}, { kind: "hidden" }],
    ["a whitespace completed reply hides", "   \t\n", {}, { kind: "hidden" }],
    ["text shows unmodified", "Build is green.", {}, { kind: "text", text: "Build is green." }],
    [
      "a blank reply with attachments shows",
      "",
      { hasAttachments: true },
      { kind: "text", text: "" },
    ],
    [
      "a blank reply with omitted text shows",
      "",
      { textOmitted: true },
      { kind: "text", text: "" },
    ],
    // An exact marker from a server that predates normalization hides like a blank reply.
    ["an unnormalized exact marker hides", ` ${NO_REPLY_MARKER}\n`, {}, { kind: "hidden" }],

    // Streaming prefixes hide until they diverge, so a quiet turn never flickers
    ["streaming empty text hides", "", { streaming: true }, { kind: "hidden" }],
    ["streaming ASCII whitespace hides", "  \n\t", { streaming: true }, { kind: "hidden" }],
    ["streaming '[' hides", "[", { streaming: true }, { kind: "hidden" }],
    ["streaming '  [[no-' hides", "  [[no-", { streaming: true }, { kind: "hidden" }],
    ["streaming exact marker hides", NO_REPLY_MARKER, { streaming: true }, { kind: "hidden" }],
    [
      "streaming marker with CRLF hides",
      `${NO_REPLY_MARKER}\r\n`,
      { streaming: true },
      { kind: "hidden" },
    ],
    ["streaming '[ ' diverges", "[ ", { streaming: true }, { kind: "text", text: "[ " }],
    [
      "streaming '[Update]' diverges",
      "[Update]",
      { streaming: true },
      { kind: "text", text: "[Update]" },
    ],
    [
      "streaming '[[no-x' diverges",
      "[[no-x",
      { streaming: true },
      { kind: "text", text: "[[no-x" },
    ],
    [
      "streaming '[[no-reply]]x' diverges",
      "[[no-reply]]x",
      { streaming: true },
      { kind: "text", text: "[[no-reply]]x" },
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
        toolName: "t3-code · send_to_user complete",
        status: "failed",
      }),
    ).toBe(true);
    expect(
      isFailedSendToUserToolItem({
        type: "dynamic_tool",
        toolName: "send_to_user",
        status: "completed",
        output: {
          content: [{ type: "text", text: JSON.stringify({ error: "delivery failed" }) }],
        },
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

describe("isRunActionTurnItem", () => {
  it("excludes non-action items, todo_list, workspace preparation commands, and failed send_to_user", () => {
    expect(isRunActionTurnItem({ type: "user_message" })).toBe(false);
    expect(isRunActionTurnItem({ type: "reasoning" })).toBe(false);
    expect(isRunActionTurnItem({ type: "todo_list" })).toBe(false);
    expect(isRunActionTurnItem({ type: "compaction" })).toBe(false);
    expect(isRunActionTurnItem({ type: "command_execution", input: "Preparing workspace" })).toBe(
      false,
    );
    expect(
      isRunActionTurnItem({
        type: "dynamic_tool",
        toolName: "mcp__t3-code__send_to_user",
        status: "failed",
      }),
    ).toBe(false);
    expect(isRunActionTurnItem({ type: "command_execution", input: "pnpm test" })).toBe(true);
    expect(
      isRunActionTurnItem({
        type: "dynamic_tool",
        toolName: "mcp__t3-code__delegate_task",
        status: "completed",
      }),
    ).toBe(true);
    expect(isRunActionTurnItem({ type: "subagent" })).toBe(true);
    expect(isRunActionTurnItem({ type: "proposed_plan" })).toBe(true);
  });
});
