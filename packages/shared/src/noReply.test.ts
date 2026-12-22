import { describe, expect, it } from "vite-plus/test";

import {
  NO_REPLY_MARKER,
  completedReplyNeedsRunFacts,
  deriveAssistantReplyRunFacts,
  isExactNoReplyMarker,
  isFailedSendToUserToolItem,
  isRunActionTurnItem,
  presentAssistantReply,
  presentCodeViewAssistantReply,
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
    ["empty completed wake reply hides", "", wake, { kind: "hidden" }],
    ["mixed ASCII whitespace on a completed wake hides", "   \t\n", wake, { kind: "hidden" }],
    ["newline-only completed wake reply hides", "\n", wake, { kind: "hidden" }],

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
      "two standalone marker lines with nothing between stay text (only exact single marker hides)",
      `${NO_REPLY_MARKER}\n\n${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: `${NO_REPLY_MARKER}\n\n${NO_REPLY_MARKER}` },
    ],
    [
      "two standalone marker lines on user run stay text",
      `${NO_REPLY_MARKER}\n\n${NO_REPLY_MARKER}`,
      { ...wake, runHasUser: true },
      { kind: "text", text: `${NO_REPLY_MARKER}\n\n${NO_REPLY_MARKER}` },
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
    [
      "marker inside trailing indented code block stays",
      `Here is the literal token:\n\n    ${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: `Here is the literal token:\n\n    ${NO_REPLY_MARKER}` },
    ],
    [
      "marker inside tab-indented code block stays",
      `Here is the literal token:\n\n\t${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: `Here is the literal token:\n\n\t${NO_REPLY_MARKER}` },
    ],
    [
      "marker inside multi-line indented code block stays",
      `    first()\n    ${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: `    first()\n    ${NO_REPLY_MARKER}` },
    ],
    [
      "marker inside leading indented code block stays",
      `    ${NO_REPLY_MARKER}\n\nExplanation.`,
      wake,
      { kind: "text", text: `    ${NO_REPLY_MARKER}\n\nExplanation.` },
    ],
    [
      "marker inside indented code block after heading stays",
      `# Literal marker\n    ${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: `# Literal marker\n    ${NO_REPLY_MARKER}` },
    ],
    [
      "marker inside indented code block after Setext heading stays",
      `Example\n=======\n    ${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: `Example\n=======\n    ${NO_REPLY_MARKER}` },
    ],
    [
      "marker inside indented code block after GFM table stays",
      `H | B\n--|--\n    ${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: `H | B\n--|--\n    ${NO_REPLY_MARKER}` },
    ],
    [
      "standalone marker after blank line following GFM table strips",
      `H | B\n--|--\n\n${NO_REPLY_MARKER}`,
      wake,
      { kind: "text", text: "H | B\n--|--" },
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

    // Guardrails: never hide on zero-effect user run, failed send_to_user, attachments, or unknown history
    [
      "user-started run without action item shows noReplyNote",
      NO_REPLY_MARKER,
      { ...wake, runHasUser: true },
      { kind: "noReplyNote" },
    ],
    [
      "user-started run with action item hides exact marker",
      NO_REPLY_MARKER,
      { ...wake, runHasUser: true, runHasActionItem: true },
      { kind: "hidden" },
    ],
    [
      "user-started run with action item hides streaming prefix",
      "[[no-",
      { ...wake, streaming: true, runHasUser: true, runHasActionItem: true },
      { kind: "hidden" },
    ],
    [
      "user-started run with action item hides streaming exact marker",
      NO_REPLY_MARKER,
      { ...wake, streaming: true, runHasUser: true, runHasActionItem: true },
      { kind: "hidden" },
    ],
    [
      "user-started run with action item and failed send_to_user shows noReplyNote",
      NO_REPLY_MARKER,
      { ...wake, runHasUser: true, runHasActionItem: true, runHasFailedSendToUser: true },
      { kind: "noReplyNote" },
    ],
    [
      "user-started run with action item and attachments shows noReplyNote",
      NO_REPLY_MARKER,
      { ...wake, runHasUser: true, runHasActionItem: true, hasAttachments: true },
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

  it.each(["", "\n", "   \t\n"])(
    "hides completed blank replies %j regardless of run facts unless attachments or omitted text",
    (text) => {
      expect(presentAssistantReply(text, { runHasUser: true })).toEqual({ kind: "hidden" });
      expect(presentAssistantReply(text, { runHasUser: undefined })).toEqual({ kind: "hidden" });
      expect(presentAssistantReply(text, { ...wake, runHasFailedSendToUser: true })).toEqual({
        kind: "hidden",
      });
      expect(presentAssistantReply(text, { ...wake, hasAttachments: true })).toEqual({
        kind: "text",
        text,
      });
      expect(presentAssistantReply(text, { runHasUser: true, textOmitted: true })).toEqual({
        kind: "text",
        text,
      });
    },
  );

  it("narrows completedReplyNeedsRunFacts to exact no-reply markers only", () => {
    expect(completedReplyNeedsRunFacts(NO_REPLY_MARKER)).toBe(true);
    expect(completedReplyNeedsRunFacts(` \n${NO_REPLY_MARKER}\t `)).toBe(true);
    expect(completedReplyNeedsRunFacts("")).toBe(false);
    expect(completedReplyNeedsRunFacts("\n")).toBe(false);
    expect(completedReplyNeedsRunFacts("   \t\n")).toBe(false);
  });

  it("recognizes exact marker with ASCII whitespace only", () => {
    expect(isExactNoReplyMarker("[[no-reply]]")).toBe(true);
    expect(isExactNoReplyMarker(" \t\r\n\f\v[[no-reply]]\n")).toBe(true);
    expect(isExactNoReplyMarker("\u00a0[[no-reply]]")).toBe(false);
    expect(isExactNoReplyMarker("[[no-reply]]\nmore")).toBe(false);
  });
});

describe("presentCodeViewAssistantReply", () => {
  it.each<[string, string, boolean, AssistantReplyPresentation]>([
    ["completed exact marker becomes noReplyNote", NO_REPLY_MARKER, false, { kind: "noReplyNote" }],
    [
      "completed exact marker with ASCII whitespace becomes noReplyNote",
      `  \n${NO_REPLY_MARKER}\t`,
      false,
      { kind: "noReplyNote" },
    ],
    [
      "completed boundary marker stays unmodified in Code view",
      `${NO_REPLY_MARKER}\nDeploy finished.\n${NO_REPLY_MARKER}`,
      false,
      { kind: "text", text: `${NO_REPLY_MARKER}\nDeploy finished.\n${NO_REPLY_MARKER}` },
    ],
    ["streaming empty text hides", "", true, { kind: "hidden" }],
    ["streaming prefix hides raw marker", "  [[no-re", true, { kind: "hidden" }],
    [
      "streaming exact marker stays hidden until complete",
      NO_REPLY_MARKER,
      true,
      { kind: "hidden" },
    ],
    [
      "streaming exact marker with trailing newline stays hidden until complete",
      `${NO_REPLY_MARKER}\n`,
      true,
      { kind: "hidden" },
    ],
    [
      "streaming exact marker with CRLF stays hidden until complete",
      `${NO_REPLY_MARKER}\r\n`,
      true,
      { kind: "hidden" },
    ],
    [
      "streaming exact marker with trailing space stays hidden until complete",
      `${NO_REPLY_MARKER}   `,
      true,
      { kind: "hidden" },
    ],
    [
      "streaming diverging text stays unmodified",
      `${NO_REPLY_MARKER}\nDeploy`,
      true,
      { kind: "text", text: `${NO_REPLY_MARKER}\nDeploy` },
    ],
  ])("%s", (_name, text, streaming, expected) => {
    expect(presentCodeViewAssistantReply(text, { streaming })).toEqual(expected);
  });

  it.each(["", "\n", "   \t\n"])(
    "hides completed blank replies %j unless attachments or omitted text",
    (text) => {
      expect(presentCodeViewAssistantReply(text, { streaming: false })).toEqual({ kind: "hidden" });
      expect(
        presentCodeViewAssistantReply(text, { streaming: false, hasAttachments: true }),
      ).toEqual({ kind: "text", text });
      expect(presentCodeViewAssistantReply(text, { streaming: false, textOmitted: true })).toEqual({
        kind: "text",
        text,
      });
    },
  );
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

describe("deriveAssistantReplyRunFacts", () => {
  it("marks cold-page split runs without turn_start as unknown while keeping later runs known", () => {
    const facts = deriveAssistantReplyRunFacts(
      [
        { runId: "run-split", itemId: "item-1", isActionItem: true },
        { runId: "run-wake", itemId: "item-2" },
        { runId: "run-user", itemId: "item-3", isUserCreatedMessage: true, isTurnStart: true },
        {
          runId: "run-user-action",
          itemId: "item-3b",
          isUserCreatedMessage: true,
          isTurnStart: true,
        },
        { runId: "run-user-action", itemId: "item-3c", isActionItem: true },
        { runId: "run-failed-send", itemId: "item-4", isFailedSendToUser: true },
      ],
      { hasMoreHistory: true },
    );

    expect(facts.get("run-split")).toEqual({
      runHasUser: undefined,
      runHasActionItem: undefined,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-wake")).toEqual({
      runHasUser: false,
      runHasActionItem: false,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-user")).toEqual({
      runHasUser: true,
      runHasActionItem: false,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-user-action")).toEqual({
      runHasUser: true,
      runHasActionItem: true,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-failed-send")).toEqual({
      runHasUser: false,
      runHasActionItem: false,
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
      runHasActionItem: false,
      runHasFailedSendToUser: false,
    });
  });

  it("marks runs spanning, ending before, or starting mid-run after a history gap as unknown unless a user message is visible", () => {
    const facts = deriveAssistantReplyRunFacts(
      [
        // Automated turn_start on the older side, gap inside the run, marker on the newer side:
        // a person's steer could live in the gap, so this run must stay unknown.
        {
          runId: "run-mid-gap",
          itemId: "start-1",
          ordinal: 1,
          isTurnStart: true,
          isUserCreatedMessage: false,
        },
        { runId: "run-mid-gap", itemId: "marker-1", ordinal: 10 },
        // Run ending right before a gap (not loaded through its end): must stay unknown.
        {
          runId: "run-before-gap",
          itemId: "start-2",
          ordinal: 11,
          isTurnStart: true,
          isUserCreatedMessage: false,
        },
        { runId: "run-before-gap", itemId: "marker-2", ordinal: 12 },
        // Gap with visible user message: known true.
        { runId: "run-gap-user", itemId: "seam-user", ordinal: 30, isUserCreatedMessage: true },
        // Clean run starting with turn_start after the last gap (no gap inside or after): known false.
        {
          runId: "run-clean-after-gap",
          itemId: "start-3",
          ordinal: 50,
          isTurnStart: true,
          isUserCreatedMessage: false,
        },
        { runId: "run-clean-after-gap", itemId: "marker-3", ordinal: 51 },
      ],
      {
        historyGaps: [
          { seamItemId: "marker-1", ordinal: 10 },
          { seamItemId: "seam-user", ordinal: 30 },
          { seamItemId: "start-3", ordinal: 50 },
        ],
      },
    );

    expect(facts.get("run-mid-gap")).toEqual({
      runHasUser: undefined,
      runHasActionItem: undefined,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-before-gap")).toEqual({
      runHasUser: undefined,
      runHasActionItem: undefined,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-clean-after-gap")).toEqual({
      runHasUser: false,
      runHasActionItem: false,
      runHasFailedSendToUser: false,
    });
    expect(facts.get("run-gap-user")).toEqual({
      runHasUser: true,
      runHasActionItem: undefined,
      runHasFailedSendToUser: false,
    });
  });
});
