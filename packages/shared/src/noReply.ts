import type { Root } from "mdast";
import remarkGfm from "remark-gfm";
import remarkParse from "remark-parse";
import { unified } from "unified";

import { resolveT3McpToolId } from "./t3McpToolPresentation.ts";
import { compactDynamicToolOutput } from "./toolOutput.ts";

/** Exact whole-message marker an agent emits when a turn needs no visible reply. */
export const NO_REPLY_MARKER = "[[no-reply]]";

function isAsciiWsCode(code: number): boolean {
  return code === 32 || (code >= 9 && code <= 13);
}

function skipAsciiWsForward(text: string, start: number, end: number): number {
  let index = start;
  while (index < end && isAsciiWsCode(text.charCodeAt(index))) index += 1;
  return index;
}

function skipAsciiWsBackward(text: string, start: number, end: number): number {
  let index = end;
  while (index > start && isAsciiWsCode(text.charCodeAt(index - 1))) index -= 1;
  return index;
}

function sliceMatchesMarker(text: string, start: number, end: number): boolean {
  return (
    end - start === NO_REPLY_MARKER.length &&
    text.charCodeAt(start) === 91 /* [ */ &&
    text.startsWith(NO_REPLY_MARKER, start)
  );
}
// Match the chat markdown pipeline's GFM parser so GFM block boundaries (e.g. tables before
// indented code) classify code blocks identically to the renderer.
const markdownCodeParser = unified().use(remarkParse).use(remarkGfm);

/** Whether a run's exact `[[no-reply]]` marker may stay hidden instead of showing a "No reply" note. */
export function canHideNoReplyMarker(options: {
  readonly runHasUser: boolean;
  readonly runHasActionItem: boolean;
  readonly runHasFailedSendToUser: boolean;
  readonly hasAttachments: boolean;
}): boolean {
  return (
    (!options.runHasUser || options.runHasActionItem) &&
    !options.runHasFailedSendToUser &&
    !options.hasAttachments
  );
}

export interface PresentAssistantReplyOptions {
  readonly streaming?: boolean | undefined;
  /** The server marked this quiet reply as one the user is owed a "No reply" note for. */
  readonly noReply?: boolean | undefined;
  readonly hasAttachments?: boolean | undefined;
  readonly textOmitted?: boolean | undefined;
}

export type AssistantReplyPresentation =
  | { readonly kind: "hidden" }
  | { readonly kind: "noReplyNote" }
  | { readonly kind: "text"; readonly text: string };

export function trimAsciiWhitespace(value: string): string {
  const start = skipAsciiWsForward(value, 0, value.length);
  const end = skipAsciiWsBackward(value, start, value.length);
  return start === 0 && end === value.length ? value : value.slice(start, end);
}

export function isExactNoReplyMarker(text: string): boolean {
  const start = skipAsciiWsForward(text, 0, text.length);
  const end = skipAsciiWsBackward(text, start, text.length);
  return sliceMatchesMarker(text, start, end);
}

/**
 * True once a streaming reply's text has started as the marker and could still finish as it.
 * Blank text is a reply not yet written, so it keeps the typing indicator.
 */
export function isStreamingNoReplyMarkerStart(text: string): boolean {
  return skipAsciiWsForward(text, 0, text.length) < text.length && isStreamingNoReplyPrefix(text);
}

/** True while streaming text could still finish as an exact `NO_REPLY_MARKER` (incl. trailing whitespace). */
function isStreamingNoReplyPrefix(text: string): boolean {
  const start = skipAsciiWsForward(text, 0, text.length);
  const remaining = text.length - start;
  if (remaining === 0) return true;
  if (remaining <= NO_REPLY_MARKER.length) {
    if (NO_REPLY_MARKER.startsWith(text.slice(start))) return true;
  }
  const end = skipAsciiWsBackward(text, start, text.length);
  return sliceMatchesMarker(text, start, end);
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
 * The text a completed assistant reply is stored with: an exact marker becomes empty, and a
 * standalone marker on the first or last line is stripped unless it sits in a code block.
 * Mid-text markers, inline markers, and two marker lines with nothing between stay as written.
 */
export function stripNoReplyMarker(text: string): string {
  if (!text.includes(NO_REPLY_MARKER)) return text;
  const start = skipAsciiWsForward(text, 0, text.length);
  const end = skipAsciiWsBackward(text, start, text.length);
  if (sliceMatchesMarker(text, start, end)) return "";

  // O(1) check of first and last non-blank lines before allocating line spans or parsing Markdown.
  let firstLineEnd = -1;
  for (let index = start; index < end; index += 1) {
    const code = text.charCodeAt(index);
    if (code === 10 /* \n */ || code === 13 /* \r */) {
      firstLineEnd = index;
      break;
    }
  }
  if (firstLineEnd === -1) {
    return text;
  }
  const firstTrimEnd = skipAsciiWsBackward(text, start, firstLineEnd);
  const firstMatches = sliceMatchesMarker(text, start, firstTrimEnd);

  let lastLineBreak = -1;
  for (let index = end - 1; index >= start; index -= 1) {
    const code = text.charCodeAt(index);
    if (code === 10 /* \n */ || code === 13 /* \r */) {
      lastLineBreak = index;
      break;
    }
  }
  const lastTrimStart = skipAsciiWsForward(text, lastLineBreak + 1, end);
  const lastMatches = sliceMatchesMarker(text, lastTrimStart, end);

  if (!firstMatches && !lastMatches) {
    return text;
  }

  const lines = splitLineSpans(text);
  let firstNonBlank = -1;
  let lastNonBlank = -1;
  for (let index = 0; index < lines.length; index += 1) {
    const span = lines[index]!;
    if (skipAsciiWsForward(text, span.start, span.end) < span.end) {
      if (firstNonBlank === -1) firstNonBlank = index;
      lastNonBlank = index;
    }
  }
  if (firstNonBlank === -1 || firstNonBlank === lastNonBlank) {
    return text;
  }

  // Only invoke remark-parse on multi-line messages with a boundary marker candidate.
  const tree: Root = markdownCodeParser.parse(text);
  const codeLineRanges: Array<readonly [number, number]> = [];
  collectCodeLineRanges(tree, codeLineRanges);

  const stripFirst = firstMatches && !isLineInsideMarkdownCodeBlock(codeLineRanges, firstNonBlank);
  const stripLast = lastMatches && !isLineInsideMarkdownCodeBlock(codeLineRanges, lastNonBlank);

  if (!stripFirst && !stripLast) {
    return text;
  }

  let keepStart = 0;
  if (stripFirst) {
    keepStart = firstNonBlank + 1;
    while (
      keepStart <= lastNonBlank &&
      skipAsciiWsForward(text, lines[keepStart]!.start, lines[keepStart]!.end) ===
        lines[keepStart]!.end
    ) {
      keepStart += 1;
    }
  }

  let keepEnd = lines.length - 1;
  if (stripLast) {
    keepEnd = lastNonBlank - 1;
    while (
      keepEnd >= keepStart &&
      skipAsciiWsForward(text, lines[keepEnd]!.start, lines[keepEnd]!.end) === lines[keepEnd]!.end
    ) {
      keepEnd -= 1;
    }
  }

  // Two marker lines stay text.
  if (keepStart > keepEnd) {
    return text;
  }

  return text.slice(lines[keepStart]!.start, lines[keepEnd]!.end);
}

/** A completed assistant message or turn item with its marker stripped; the same value when unchanged. */
export function stripCompletedNoReplyMarker<
  T extends { readonly text: string; readonly streaming: boolean },
>(value: T): T {
  if (value.streaming) return value;
  const text = stripNoReplyMarker(value.text);
  return text === value.text ? value : { ...value, text };
}

/**
 * How a client shows an assistant reply the server already normalized: a `noReply` reply shows a
 * muted note, a streaming marker prefix and a completed blank reply hide, and other text shows.
 * An exact marker from a server that predates normalization hides like a blank reply.
 */
export function presentAssistantReply(
  text: string,
  options: PresentAssistantReplyOptions = {},
): AssistantReplyPresentation {
  if (options.noReply === true) return { kind: "noReplyNote" };
  if (options.streaming) {
    return isStreamingNoReplyPrefix(text) ? { kind: "hidden" } : { kind: "text", text };
  }
  if (options.textOmitted || options.hasAttachments) return { kind: "text", text };
  const start = skipAsciiWsForward(text, 0, text.length);
  const end = skipAsciiWsBackward(text, start, text.length);
  if (start === end || sliceMatchesMarker(text, start, end)) return { kind: "hidden" };
  return { kind: "text", text };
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
const NON_ACTION_TURN_ITEM_TYPES: ReadonlySet<string> = new Set([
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
