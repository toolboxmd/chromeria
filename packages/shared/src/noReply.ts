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
  const start = skipAsciiWsForward(value, 0, value.length);
  const end = skipAsciiWsBackward(value, start, value.length);
  return start === 0 && end === value.length ? value : value.slice(start, end);
}

export function isExactNoReplyMarker(text: string): boolean {
  const start = skipAsciiWsForward(text, 0, text.length);
  const end = skipAsciiWsBackward(text, start, text.length);
  return sliceMatchesMarker(text, start, end);
}

export function completedReplyNeedsRunFacts(text: string): boolean {
  return isExactNoReplyMarker(text);
}

/** True while streaming text could still finish as an exact `NO_REPLY_MARKER` (incl. trailing whitespace). */
export function isStreamingNoReplyPrefix(text: string): boolean {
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
  const start = skipAsciiWsForward(text, 0, text.length);
  const end = skipAsciiWsBackward(text, start, text.length);
  if (sliceMatchesMarker(text, start, end)) {
    return { kind: "noReplyNote" };
  }
  if (!options.textOmitted && start === end && !options.hasAttachments) {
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
  const start = skipAsciiWsForward(text, 0, text.length);
  const end = skipAsciiWsBackward(text, start, text.length);

  if (sliceMatchesMarker(text, start, end)) {
    return canHide ? { kind: "hidden" } : { kind: "noReplyNote" };
  }

  if (!options.streaming) {
    if (!options.textOmitted && start === end && !options.hasAttachments) {
      return { kind: "hidden" };
    }
    if (start === end) {
      return { kind: "text", text };
    }
  } else if (
    start === end ||
    (text.length - start <= NO_REPLY_MARKER.length && NO_REPLY_MARKER.startsWith(text.slice(start)))
  ) {
    return canHide ? { kind: "hidden" } : { kind: "text", text };
  }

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
    return { kind: "text", text };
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
    return { kind: "text", text };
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
  const firstIndexOfRun = new Map<string, number>();
  const lastIndexOfRun = new Map<string, number>();
  const hasGaps = options?.historyGaps !== undefined && options.historyGaps.length > 0;
  const indexByItemId = hasGaps ? new Map<string, number>() : null;
  const ordinalEntries: Array<{ readonly index: number; readonly ordinal: number }> = [];
  let ordinalsMonotonic = true;
  let lastSeenOrdinal = -Infinity;

  let earliestRunId: string | null = null;
  for (let index = 0; index < entries.length; index += 1) {
    const entry = entries[index]!;
    if (hasGaps) {
      if (entry.itemId !== undefined && !indexByItemId!.has(entry.itemId)) {
        indexByItemId!.set(entry.itemId, index);
      }
      if (entry.ordinal !== undefined) {
        if (entry.ordinal < lastSeenOrdinal) ordinalsMonotonic = false;
        lastSeenOrdinal = entry.ordinal;
        ordinalEntries.push({ index, ordinal: entry.ordinal });
      }
    }
    const runId = entry.runId;
    if (runId === null) continue;
    if (earliestRunId === null) earliestRunId = runId;
    seenRuns.add(runId);
    if (!firstEntryOfRun.has(runId)) {
      firstEntryOfRun.set(runId, entry);
      firstIndexOfRun.set(runId, index);
    }
    lastIndexOfRun.set(runId, index);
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

  if (hasGaps) {
    const n = entries.length;
    const lastRunBefore = new Array<string | null>(n + 1);
    let currentPrev: string | null = null;
    for (let i = 0; i < n; i += 1) {
      lastRunBefore[i] = currentPrev;
      const runId = entries[i]!.runId;
      if (runId !== null) currentPrev = runId;
    }
    lastRunBefore[n] = currentPrev;

    const firstRunFrom = new Array<string | null>(n + 1);
    let currentNext: string | null = null;
    firstRunFrom[n] = null;
    for (let i = n - 1; i >= 0; i -= 1) {
      const runId = entries[i]!.runId;
      if (runId !== null) currentNext = runId;
      firstRunFrom[i] = currentNext;
    }

    const gapIndices: number[] = [];
    for (const gap of options.historyGaps!) {
      let gapIndex = indexByItemId?.get(gap.seamItemId) ?? -1;
      if (gapIndex === -1 && ordinalEntries.length > 0) {
        if (ordinalsMonotonic) {
          let lo = 0;
          let hi = ordinalEntries.length;
          while (lo < hi) {
            const mid = (lo + hi) >>> 1;
            if (ordinalEntries[mid]!.ordinal < gap.ordinal) lo = mid + 1;
            else hi = mid;
          }
          if (lo < ordinalEntries.length) {
            gapIndex = ordinalEntries[lo]!.index;
          }
        } else {
          for (const candidate of ordinalEntries) {
            if (candidate.ordinal >= gap.ordinal) {
              gapIndex = candidate.index;
              break;
            }
          }
        }
      }
      if (gapIndex === -1) gapIndex = n;
      gapIndices.push(gapIndex);

      const prevRun = lastRunBefore[gapIndex] ?? null;
      if (prevRun !== null) incompleteRuns.add(prevRun);

      const nextRun = firstRunFrom[gapIndex] ?? null;
      if (
        nextRun !== null &&
        (firstIndexOfRun.get(nextRun) ?? n) >= gapIndex &&
        firstEntryOfRun.get(nextRun)?.isTurnStart !== true
      ) {
        incompleteRuns.add(nextRun);
      }
    }

    gapIndices.sort((left, right) => left - right);
    for (const runId of seenRuns) {
      if (incompleteRuns.has(runId)) continue;
      const firstIdx = firstIndexOfRun.get(runId)!;
      const lastIdx = lastIndexOfRun.get(runId)!;
      if (firstIdx === lastIdx) continue;
      // Binary search for any gap index in (firstIdx, lastIdx]: a run spanning a gap is incomplete.
      let lo = 0;
      let hi = gapIndices.length;
      while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        if (gapIndices[mid]! <= firstIdx) lo = mid + 1;
        else hi = mid;
      }
      if (lo < gapIndices.length && gapIndices[lo]! <= lastIdx) {
        incompleteRuns.add(runId);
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
