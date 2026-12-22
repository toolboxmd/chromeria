import type { Root } from "mdast";
import remarkGfm from "remark-gfm";
import remarkParse from "remark-parse";
import { unified } from "unified";

import { resolveT3McpToolId } from "./t3McpToolPresentation.ts";
import { compactDynamicToolOutput } from "./toolOutput.ts";

/** Exact whole-message marker an agent emits when a turn needs no visible reply. */
export const NO_REPLY_MARKER = "[[no-reply]]";

/** ASCII whitespace shared across marker checks. */
const ASCII_WS_LEAD = /^[ \t\n\r\f\v]+/;
const ASCII_WS_TRIM = /^[ \t\n\r\f\v]+|[ \t\n\r\f\v]+$/g;
// Match the chat markdown pipeline's GFM parser so GFM block boundaries (e.g. tables before
// indented code) classify code blocks identically to the renderer.
const markdownCodeParser = unified().use(remarkParse).use(remarkGfm);

export interface PresentAssistantReplyOptions {
  readonly streaming?: boolean | undefined;
  /**
   * Whether the run contains a user-created message.
   * Exact markers and streaming prefixes hide when `runHasUser === false` or
   * `runHasActionItem === true`, unless `runHasFailedSendToUser` or `hasAttachments` is set.
   * Unknown history preserves streaming prefixes and shows `noReplyNote` for exact markers.
   */
  readonly runHasUser?: boolean | undefined;
  /**
   * Whether the run contains a non-trivial action item (e.g. tool call, subagent, delegated task)
   * other than a failed `send_to_user`.
   */
  readonly runHasActionItem?: boolean | undefined;
  readonly runHasFailedSendToUser?: boolean | undefined;
  readonly hasAttachments?: boolean | undefined;
  readonly textOmitted?: boolean | undefined;
}

/** Whether an exact `[[no-reply]]` marker or streaming prefix may hide for this run. */
export function canHideNoReplyMarker(
  options: Pick<
    PresentAssistantReplyOptions,
    "runHasUser" | "runHasActionItem" | "runHasFailedSendToUser" | "hasAttachments"
  >,
): boolean {
  return (
    (options.runHasUser === false || options.runHasActionItem === true) &&
    !options.runHasFailedSendToUser &&
    !options.hasAttachments
  );
}

export interface PresentCodeViewAssistantReplyOptions {
  readonly streaming?: boolean | undefined;
  readonly hasAttachments?: boolean | undefined;
  readonly textOmitted?: boolean | undefined;
}

export type AssistantReplyPresentation =
  | { readonly kind: "hidden" }
  | { readonly kind: "noReplyNote" }
  | { readonly kind: "text"; readonly text: string };

export function trimAsciiWhitespace(value: string): string {
  return value.replace(ASCII_WS_TRIM, "");
}

export function isExactNoReplyMarker(text: string): boolean {
  return trimAsciiWhitespace(text) === NO_REPLY_MARKER;
}

export function completedReplyNeedsRunFacts(text: string): boolean {
  return isExactNoReplyMarker(text);
}

/** True while streaming text could still finish as an exact `NO_REPLY_MARKER` (incl. trailing whitespace). */
export function isStreamingNoReplyPrefix(text: string): boolean {
  const leadTrimmed = text.replace(ASCII_WS_LEAD, "");
  return isExactNoReplyMarker(text) || NO_REPLY_MARKER.startsWith(leadTrimmed);
}

interface LineSpan {
  readonly start: number;
  readonly end: number;
}

function splitLineSpans(text: string): ReadonlyArray<LineSpan> {
  const spans: LineSpan[] = [];
  let start = 0;
  for (let index = 0; index < text.length; index += 1) {
    const code = text.charCodeAt(index);
    if (code === 13 /* \r */) {
      spans.push({ start, end: index });
      if (text.charCodeAt(index + 1) === 10 /* \n */) {
        index += 1;
      }
      start = index + 1;
    } else if (code === 10 /* \n */) {
      spans.push({ start, end: index });
      start = index + 1;
    }
  }
  spans.push({ start, end: text.length });
  return spans;
}

interface MdastNodeLike {
  readonly type: string;
  readonly position?:
    | {
        readonly start?: { readonly line?: number | undefined } | undefined;
        readonly end?: { readonly line?: number | undefined } | undefined;
      }
    | undefined;
  readonly children?: ReadonlyArray<unknown> | undefined;
}

function collectCodeLineRanges(
  node: MdastNodeLike,
  ranges: Array<readonly [number, number]>,
): void {
  if (node.type === "code") {
    const startLine = node.position?.start?.line;
    const endLine = node.position?.end?.line;
    if (startLine !== undefined && endLine !== undefined) {
      ranges.push([startLine, endLine]);
    }
    return;
  }
  if (node.children === undefined) return;
  for (const child of node.children) {
    if (typeof child === "object" && child !== null && "type" in child) {
      collectCodeLineRanges(child as MdastNodeLike, ranges);
    }
  }
}

function isLineInsideMarkdownCodeBlock(
  codeLineRanges: ReadonlyArray<readonly [number, number]>,
  lineIndex: number,
): boolean {
  const lineNumber = lineIndex + 1;
  for (const [startLine, endLine] of codeLineRanges) {
    if (lineNumber >= startLine && lineNumber <= endLine) return true;
  }
  return false;
}

/**
 * Classifies an assistant reply for Code view, copy, and in-thread find:
 * hides streaming marker prefixes until they diverge or complete, hides completed
 * whitespace-only replies without attachments or omitted text, renders exact markers
 * as `noReplyNote`, and leaves all other text unmodified.
 */
export function presentCodeViewAssistantReply(
  text: string,
  options: PresentCodeViewAssistantReplyOptions = {},
): AssistantReplyPresentation {
  if (options.streaming) {
    if (isStreamingNoReplyPrefix(text)) {
      return { kind: "hidden" };
    }
    return { kind: "text", text };
  }
  if (isExactNoReplyMarker(text)) {
    return { kind: "noReplyNote" };
  }
  if (!options.textOmitted && trimAsciiWhitespace(text) === "" && !options.hasAttachments) {
    return { kind: "hidden" };
  }
  return { kind: "text", text };
}

/**
 * Classifies and cleans an assistant reply against `NO_REPLY_MARKER`.
 * Completed blank replies without attachments or omitted text always hide; exact markers
 * and streaming prefixes hide when allowed (`runHasUser === false` or `runHasActionItem === true`,
 * no failed `send_to_user`, no attachments); standalone first/last lines strip; mid-text and code stay.
 */
export function presentAssistantReply(
  text: string,
  options: PresentAssistantReplyOptions = {},
): AssistantReplyPresentation {
  const canHide = canHideNoReplyMarker(options);
  const trimmed = trimAsciiWhitespace(text);

  if (trimmed === NO_REPLY_MARKER) {
    return canHide ? { kind: "hidden" } : { kind: "noReplyNote" };
  }

  if (!options.streaming) {
    if (!options.textOmitted && trimmed === "" && !options.hasAttachments) {
      return { kind: "hidden" };
    }
    if (trimmed === "") {
      return { kind: "text", text };
    }
  } else if (trimmed === "" || isStreamingNoReplyPrefix(text)) {
    return canHide ? { kind: "hidden" } : { kind: "text", text };
  }

  const lines = splitLineSpans(text);
  let firstNonBlank = -1;
  let lastNonBlank = -1;
  for (let index = 0; index < lines.length; index += 1) {
    const span = lines[index]!;
    if (trimAsciiWhitespace(text.slice(span.start, span.end)) !== "") {
      if (firstNonBlank === -1) firstNonBlank = index;
      lastNonBlank = index;
    }
  }

  if (firstNonBlank === -1 || firstNonBlank === lastNonBlank) {
    return { kind: "text", text };
  }

  const firstMatches =
    trimAsciiWhitespace(text.slice(lines[firstNonBlank]!.start, lines[firstNonBlank]!.end)) ===
    NO_REPLY_MARKER;
  const lastMatches =
    trimAsciiWhitespace(text.slice(lines[lastNonBlank]!.start, lines[lastNonBlank]!.end)) ===
    NO_REPLY_MARKER;

  if (!firstMatches && !lastMatches) {
    return { kind: "text", text };
  }

  // Only invoke remark-parse on multi-line messages with a boundary marker candidate.
  const tree: Root = markdownCodeParser.parse(text);
  const codeLineRanges: Array<readonly [number, number]> = [];
  collectCodeLineRanges(tree, codeLineRanges);

  const stripFirst = firstMatches && !isLineInsideMarkdownCodeBlock(codeLineRanges, firstNonBlank);
  const stripLast = lastMatches && !isLineInsideMarkdownCodeBlock(codeLineRanges, lastNonBlank);

  if (!stripFirst && !stripLast) {
    return { kind: "text", text };
  }

  let keepStart = 0;
  if (stripFirst) {
    keepStart = firstNonBlank + 1;
    while (
      keepStart <= lastNonBlank &&
      trimAsciiWhitespace(text.slice(lines[keepStart]!.start, lines[keepStart]!.end)) === ""
    ) {
      keepStart += 1;
    }
  }

  let keepEnd = lines.length - 1;
  if (stripLast) {
    keepEnd = lastNonBlank - 1;
    while (
      keepEnd >= keepStart &&
      trimAsciiWhitespace(text.slice(lines[keepEnd]!.start, lines[keepEnd]!.end)) === ""
    ) {
      keepEnd -= 1;
    }
  }

  // Two marker lines stay text.
  if (keepStart > keepEnd) {
    return { kind: "text", text };
  }

  return {
    kind: "text",
    text: text.slice(lines[keepStart]!.start, lines[keepEnd]!.end),
  };
}

/** True when a projected dynamic tool item is a failed or cancelled `send_to_user` call. */
export function isFailedSendToUserToolItem(item: {
  readonly type: string;
  readonly toolName?: string | null | undefined;
  readonly status?: string | undefined;
  readonly output?: unknown;
}): boolean {
  if (item.type !== "dynamic_tool") return false;
  if (resolveT3McpToolId(item.toolName) !== "send_to_user") return false;
  return (
    item.status === "failed" ||
    item.status === "cancelled" ||
    compactDynamicToolOutput(item.output)?.isError === true
  );
}

const WORKSPACE_PREPARATION_INPUT = "Preparing workspace";

/** Turn item types that do not count as an agent action for quiet-turn or empty-response checks. */
export const NON_ACTION_TURN_ITEM_TYPES: ReadonlySet<string> = new Set([
  "user_message",
  "assistant_message",
  "reasoning",
  "todo_list",
  "compaction",
  "checkpoint",
  "error",
  "system_notice",
  "run_interrupt_request",
  "run_interrupt_result",
  "notification",
  "inbound_message",
  "handoff",
]);

/**
 * True when a projected turn item represents an agent action (tool, subagent, proposed plan, etc.),
 * excluding workspace preparation commands and failed `send_to_user` calls.
 */
export function isRunActionTurnItem(item: {
  readonly type: string;
  readonly toolName?: string | null | undefined;
  readonly status?: string | undefined;
  readonly output?: unknown;
  readonly input?: unknown;
}): boolean {
  if (NON_ACTION_TURN_ITEM_TYPES.has(item.type)) return false;
  if (item.type === "command_execution" && item.input === WORKSPACE_PREPARATION_INPUT) return false;
  if (item.type === "dynamic_tool" && isFailedSendToUserToolItem(item)) return false;
  return true;
}

export interface AssistantReplyRunFacts {
  readonly runHasUser: boolean | undefined;
  readonly runHasActionItem: boolean | undefined;
  readonly runHasFailedSendToUser: boolean;
}

export interface AssistantReplyHistoryGap {
  readonly seamItemId: string;
  readonly ordinal: number;
}

export interface AssistantReplyRunFactEntry {
  readonly runId: string | null;
  readonly itemId?: string | undefined;
  readonly ordinal?: number | undefined;
  readonly isUserCreatedMessage?: boolean | undefined;
  readonly isTurnStart?: boolean | undefined;
  readonly isActionItem?: boolean | undefined;
  readonly isFailedSendToUser?: boolean | undefined;
  readonly isDeferredFold?: boolean | undefined;
}

/**
 * Derives per-run facts needed by `presentAssistantReply` from ordered timeline/feed entries.
 * Any run clipped by `hasMoreHistory`, containing or directly adjacent to a history gap, or
 * carrying a deferred fold stays `runHasUser: undefined` (unless a user message is visible in it)
 * and `runHasActionItem: undefined` so a hidden failed `send_to_user` cannot be bypassed.
 */
export function deriveAssistantReplyRunFacts(
  entries: ReadonlyArray<AssistantReplyRunFactEntry>,
  options?: {
    readonly hasMoreHistory?: boolean | undefined;
    readonly historyGaps?: ReadonlyArray<AssistantReplyHistoryGap> | undefined;
  },
): ReadonlyMap<string, AssistantReplyRunFacts> {
  const seenRuns = new Set<string>();
  const runsWithUser = new Set<string>();
  const runsWithActionItem = new Set<string>();
  const runsWithFailedSendToUser = new Set<string>();
  const incompleteRuns = new Set<string>();
  const firstEntryOfRun = new Map<string, AssistantReplyRunFactEntry>();

  let earliestRunId: string | null = null;
  for (const entry of entries) {
    const runId = entry.runId;
    if (runId === null) continue;
    if (earliestRunId === null) earliestRunId = runId;
    seenRuns.add(runId);
    if (!firstEntryOfRun.has(runId)) firstEntryOfRun.set(runId, entry);
    if (entry.isUserCreatedMessage) runsWithUser.add(runId);
    if (entry.isActionItem) runsWithActionItem.add(runId);
    if (entry.isFailedSendToUser) runsWithFailedSendToUser.add(runId);
    if (entry.isDeferredFold) incompleteRuns.add(runId);
  }

  if (options?.hasMoreHistory === true && earliestRunId !== null) {
    if (firstEntryOfRun.get(earliestRunId)?.isTurnStart !== true) {
      incompleteRuns.add(earliestRunId);
    }
  }

  if (options?.historyGaps && options.historyGaps.length > 0) {
    for (const gap of options.historyGaps) {
      let gapIndex = entries.findIndex(
        (entry) => entry.itemId !== undefined && entry.itemId === gap.seamItemId,
      );
      if (gapIndex === -1) {
        gapIndex = entries.findIndex(
          (entry) => entry.ordinal !== undefined && entry.ordinal >= gap.ordinal,
        );
      }
      if (gapIndex === -1) gapIndex = entries.length;

      const runsBeforeGap = new Set<string>();
      let lastRunBeforeGap: string | null = null;
      for (let i = 0; i < gapIndex; i += 1) {
        const runId = entries[i]!.runId;
        if (runId !== null) {
          runsBeforeGap.add(runId);
          lastRunBeforeGap = runId;
        }
      }
      if (lastRunBeforeGap !== null) {
        incompleteRuns.add(lastRunBeforeGap);
      }

      let firstRunAfterGap: string | null = null;
      for (let i = gapIndex; i < entries.length; i += 1) {
        const runId = entries[i]!.runId;
        if (runId === null) continue;
        if (firstRunAfterGap === null) firstRunAfterGap = runId;
        if (runsBeforeGap.has(runId)) {
          incompleteRuns.add(runId);
        }
      }
      if (
        firstRunAfterGap !== null &&
        !runsBeforeGap.has(firstRunAfterGap) &&
        firstEntryOfRun.get(firstRunAfterGap)?.isTurnStart !== true
      ) {
        incompleteRuns.add(firstRunAfterGap);
      }
    }
  }

  const facts = new Map<string, AssistantReplyRunFacts>();
  for (const runId of seenRuns) {
    const isIncomplete = incompleteRuns.has(runId);
    const runHasUser = runsWithUser.has(runId) ? true : isIncomplete ? undefined : false;
    facts.set(runId, {
      runHasUser,
      runHasActionItem: isIncomplete ? undefined : runsWithActionItem.has(runId),
      runHasFailedSendToUser: runsWithFailedSendToUser.has(runId),
    });
  }
  return facts;
}
