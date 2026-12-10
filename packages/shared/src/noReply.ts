import { resolveT3McpToolId } from "./t3McpToolPresentation.ts";
import { compactDynamicToolOutput } from "./toolOutput.ts";

/** Exact whole-message marker an agent emits when a turn needs no visible reply. */
export const NO_REPLY_MARKER = "[[no-reply]]";

/** ASCII whitespace shared with SQLite `trim(x, char(32, 9, 10, 13, 12, 11))`. */
const ASCII_WS_LEAD = /^[ \t\n\r\f\v]+/;
const ASCII_WS_TRIM = /^[ \t\n\r\f\v]+|[ \t\n\r\f\v]+$/g;
const FENCE_OPEN = /^[ \t]{0,3}(`{3,}|~{3,})/;

export interface PresentAssistantReplyOptions {
  readonly streaming?: boolean | undefined;
  /**
   * Whether the run contains a user-created message.
   * Only `false` allows hiding an exact marker or streaming prefix; `true` and `undefined`
   * (unknown, e.g. on a cold page split before the user's message) show `noReplyNote` instead.
   */
  readonly runHasUser?: boolean | undefined;
  readonly runHasFailedSendToUser?: boolean | undefined;
  readonly hasAttachments?: boolean | undefined;
}

export type AssistantReplyPresentation =
  | { readonly kind: "hidden" }
  | { readonly kind: "noReplyNote" }
  | { readonly kind: "text"; readonly text: string };

function trimAsciiWhitespace(value: string): string {
  return value.replace(ASCII_WS_TRIM, "");
}

export function isExactNoReplyMarker(text: string): boolean {
  return trimAsciiWhitespace(text) === NO_REPLY_MARKER;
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
    if (code === 10 /* \n */) {
      const end = index > start && text.charCodeAt(index - 1) === 13 /* \r */ ? index - 1 : index;
      spans.push({ start, end });
      start = index + 1;
    }
  }
  spans.push({ start, end: text.length });
  return spans;
}

function isLineInsideOpenFence(
  lines: ReadonlyArray<LineSpan>,
  text: string,
  targetIndex: number,
): boolean {
  let fence: { readonly char: string; readonly length: number } | null = null;
  for (let index = 0; index < targetIndex; index += 1) {
    const line = text.slice(lines[index]!.start, lines[index]!.end);
    if (fence === null) {
      const match = FENCE_OPEN.exec(line);
      if (match !== null) {
        const marker = match[1]!;
        const rest = line.slice(match[0].length);
        if (marker[0] !== "`" || !rest.includes("`")) {
          fence = { char: marker[0]!, length: marker.length };
        }
      }
    } else {
      const closeMatch = FENCE_OPEN.exec(line);
      if (
        closeMatch !== null &&
        closeMatch[1]![0] === fence.char &&
        closeMatch[1]!.length >= fence.length &&
        trimAsciiWhitespace(line.slice(closeMatch[0].length)) === ""
      ) {
        fence = null;
      }
    }
  }
  return fence !== null;
}

/**
 * Classifies and cleans an assistant reply against `NO_REPLY_MARKER`.
 * Exact marker / streaming prefix hides when allowed (`runHasUser === false`, no failed
 * `send_to_user`, no attachments); standalone first/last lines strip; mid-text and code stay.
 */
export function presentAssistantReply(
  text: string,
  options: PresentAssistantReplyOptions = {},
): AssistantReplyPresentation {
  const canHide =
    options.runHasUser === false && !options.runHasFailedSendToUser && !options.hasAttachments;
  const trimmed = trimAsciiWhitespace(text);

  if (trimmed === NO_REPLY_MARKER) {
    return canHide ? { kind: "hidden" } : { kind: "noReplyNote" };
  }

  if (options.streaming) {
    const leadTrimmed = text.replace(ASCII_WS_LEAD, "");
    if (NO_REPLY_MARKER.startsWith(leadTrimmed)) {
      return canHide ? { kind: "hidden" } : { kind: "text", text };
    }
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

  const stripFirst =
    trimAsciiWhitespace(text.slice(lines[firstNonBlank]!.start, lines[firstNonBlank]!.end)) ===
    NO_REPLY_MARKER;
  const stripLast =
    trimAsciiWhitespace(text.slice(lines[lastNonBlank]!.start, lines[lastNonBlank]!.end)) ===
      NO_REPLY_MARKER && !isLineInsideOpenFence(lines, text, lastNonBlank);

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

  if (keepStart > keepEnd) {
    return canHide ? { kind: "hidden" } : { kind: "noReplyNote" };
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

export interface AssistantReplyRunFacts {
  readonly runHasUser: boolean | undefined;
  readonly runHasFailedSendToUser: boolean;
}

export interface AssistantReplyRunFactEntry {
  readonly runId: string | null;
  readonly itemId?: string | undefined;
  readonly isUserCreatedMessage?: boolean | undefined;
  readonly isTurnStart?: boolean | undefined;
  readonly isFailedSendToUser?: boolean | undefined;
  readonly isDeferredFold?: boolean | undefined;
}

/**
 * Derives per-run facts needed by `presentAssistantReply` from ordered timeline/feed entries.
 * When earlier history or a mid-thread gap precedes a run without its `turn_start` item on the
 * page, `runHasUser` stays `undefined` (unknown) unless a user-created message is visible in it.
 */
export function deriveAssistantReplyRunFacts(
  entries: ReadonlyArray<AssistantReplyRunFactEntry>,
  options?: {
    readonly hasMoreHistory?: boolean | undefined;
    readonly historyGapSeamItemIds?: ReadonlySet<string> | undefined;
  },
): ReadonlyMap<string, AssistantReplyRunFacts> {
  const seenRuns = new Set<string>();
  const runsWithUser = new Set<string>();
  const runsWithTurnStart = new Set<string>();
  const runsWithFailedSendToUser = new Set<string>();
  const runsAfterGap = new Set<string>();
  const deferredFoldRuns = new Set<string>();
  const gapSeams = options?.historyGapSeamItemIds;

  let earliestRunId: string | null = null;
  for (const entry of entries) {
    const runId = entry.runId;
    if (runId === null) continue;
    if (earliestRunId === null) earliestRunId = runId;
    seenRuns.add(runId);
    if (entry.isUserCreatedMessage) runsWithUser.add(runId);
    if (entry.isTurnStart) runsWithTurnStart.add(runId);
    if (entry.isFailedSendToUser) runsWithFailedSendToUser.add(runId);
    if (entry.isDeferredFold) deferredFoldRuns.add(runId);
    if (entry.itemId !== undefined && gapSeams?.has(entry.itemId)) {
      runsAfterGap.add(runId);
    }
  }

  const facts = new Map<string, AssistantReplyRunFacts>();
  for (const runId of seenRuns) {
    const runHasUser = runsWithUser.has(runId)
      ? true
      : deferredFoldRuns.has(runId) ||
          ((options?.hasMoreHistory === true && runId === earliestRunId) || runsAfterGap.has(runId)
            ? !runsWithTurnStart.has(runId)
            : false)
        ? undefined
        : false;
    facts.set(runId, {
      runHasUser,
      runHasFailedSendToUser: runsWithFailedSendToUser.has(runId),
    });
  }
  return facts;
}
