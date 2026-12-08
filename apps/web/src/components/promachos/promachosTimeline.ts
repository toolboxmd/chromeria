import { RunAttemptId, RunId, type TurnItemId } from "@t3tools/contracts";
import {
  promachosTurnItemDisposition,
  type PromachosTurnItemDisposition,
} from "@t3tools/client-runtime/promachos/items";

import type { WorkLogEntry } from "../../session-logic";
import {
  liveWorkEntryLabel,
  timelineTurnFoldRunIdsByEntryId,
  type MessagesTimelineRow,
  type deriveMessagesTimelineRows,
} from "../chat/MessagesTimeline.logic";

type FoldInput = Pick<
  Parameters<typeof deriveMessagesTimelineRows>[0],
  "timelineEntries" | "latestRun" | "isWorking" | "runlessWorkActive" | "runningRunId"
>;

export interface PromachosTimelineOptions {
  readonly labelForLiveWork?: (entry: WorkLogEntry, active: boolean) => string;
}

/** The one status row while he works; its label names his latest live step. */
export const PROMACHOS_STATUS_ROW_ID = "promachos-status";
/** The status row while his reply is being written; the reply shows once it is done. */
export const PROMACHOS_TYPING_ROW_ID = "promachos-typing";
/** Centered gray lines: a time between groups, or something that happened without a message. */
export const PROMACHOS_TIME_ROW_PREFIX = "promachos-time:";
export const PROMACHOS_NOTICE_ROW_PREFIX = "promachos-notice:";

// Fallback for legacy/synthetic work entries that carry no projected V2 item.
const LEGACY_NOTICE_ITEM_TYPES = new Set([
  "subagent",
  "handoff",
  "notification",
  "system_notice",
  "fork",
  "compaction",
]);
// A pause this long starts a new group under its own time line.
const TIME_GAP_MS = 60 * 60 * 1000;

/** The conversation and outputs, with technical activity collapsed into one status row. */
export function promachosTimelineRows(
  rows: MessagesTimelineRow[],
  options?: PromachosTimelineOptions,
): MessagesTimelineRow[] {
  const summaryThreadCreatedIds = new Set<TurnItemId>();
  for (const row of rows) {
    if (
      row.kind === "event" &&
      row.resourceSummary === true &&
      row.projectedItem.item.type === "thread_created"
    ) {
      summaryThreadCreatedIds.add(row.projectedItem.item.id);
    }
  }

  const conversation: MessagesTimelineRow[] = [];
  let lastAtMs = Number.NEGATIVE_INFINITY;
  const push = (row: MessagesTimelineRow) => {
    const atMs = row.createdAt === null ? Number.NaN : Date.parse(row.createdAt);
    if (!Number.isNaN(atMs)) {
      if (atMs - lastAtMs >= TIME_GAP_MS) {
        conversation.push({
          kind: "thinking",
          id: `${PROMACHOS_TIME_ROW_PREFIX}${row.id}`,
          createdAt: row.createdAt,
        });
      }
      lastAtMs = atMs;
    }
    conversation.push(row);
  };

  const workEntryDisposition = (entry: WorkLogEntry): PromachosTurnItemDisposition => {
    if (entry.projectedItem !== undefined) {
      const { item } = entry.projectedItem;
      if (item.type === "thread_created" && summaryThreadCreatedIds.has(item.id)) {
        return "hide";
      }
      return promachosTurnItemDisposition(item);
    }
    if (entry.itemType === "error" || entry.sourceActivityKind === "runtime.error") {
      return "keep";
    }
    if (entry.itemType !== undefined && LEGACY_NOTICE_ITEM_TYPES.has(entry.itemType)) {
      return "notice";
    }
    return "hide";
  };

  const pushWorkEntries = (
    base: {
      readonly id: string;
      readonly createdAt: string;
      readonly isExpandedToolGroup: boolean;
      readonly displayLabel?: string;
    },
    entries: ReadonlyArray<WorkLogEntry>,
  ) => {
    let keptBatch: WorkLogEntry[] = [];
    let emittedWorkGroups = 0;
    const flushKept = () => {
      if (keptBatch.length === 0) return;
      push({
        kind: "work",
        ...base,
        id: emittedWorkGroups === 0 ? base.id : `${base.id}:${keptBatch[0]!.id}`,
        groupedEntries: keptBatch,
      });
      emittedWorkGroups += 1;
      keptBatch = [];
    };
    for (const entry of entries) {
      const disposition = workEntryDisposition(entry);
      if (disposition === "keep") {
        keptBatch.push(entry);
      } else if (disposition === "notice") {
        const noticeLabel = entry.detail ?? entry.label;
        if (noticeLabel) {
          flushKept();
          push({
            kind: "thinking",
            id: `${PROMACHOS_NOTICE_ROW_PREFIX}${entry.id}`,
            createdAt: entry.createdAt,
            label: noticeLabel,
          });
        }
      }
    }
    flushKept();
  };

  let working = false;
  let typing = false;
  let label: string | undefined;
  for (const row of rows) {
    switch (row.kind) {
      case "message":
        if (row.message.role === "assistant" && row.message.streaming) {
          typing = true;
          break;
        }
        push(row);
        break;
      case "sent-message":
      case "proposed-plan":
      case "worktree-setup":
      case "html-render":
      case "mcp-app":
        push(row);
        break;
      case "keep-warm":
        push({
          kind: "thinking",
          id: `${PROMACHOS_NOTICE_ROW_PREFIX}${row.id}`,
          createdAt: row.createdAt,
          label: row.label,
        });
        break;
      case "context-compaction": {
        if (row.active) {
          working = true;
          label = row.label;
          break;
        }
        if (row.failed) {
          push(row);
          break;
        }
        const noticeLabel = row.title && row.compacted ? row.title : row.label;
        if (noticeLabel) {
          push({
            kind: "thinking",
            id: `${PROMACHOS_NOTICE_ROW_PREFIX}${row.id}`,
            createdAt: row.createdAt,
            label: noticeLabel,
          });
        }
        break;
      }
      case "event": {
        const { item } = row.projectedItem;
        const disposition = promachosTurnItemDisposition(item);
        if (disposition === "keep") {
          push(row);
          break;
        }
        if (disposition === "notice") {
          const members = row.subagents ?? [row.projectedItem];
          for (const member of members) {
            const memberItem = member.item;
            const noticeLabel =
              memberItem.type === "system_notice" ? memberItem.message : memberItem.title;
            if (noticeLabel) {
              const noticeId = row.subagents ? memberItem.id : row.id;
              push({
                kind: "thinking",
                id: `${PROMACHOS_NOTICE_ROW_PREFIX}${noticeId}`,
                createdAt: row.createdAt,
                label: noticeLabel,
              });
            }
          }
        }
        break;
      }
      case "work":
        pushWorkEntries(
          {
            id: row.id,
            createdAt: row.createdAt,
            isExpandedToolGroup: row.isExpandedToolGroup,
            ...(row.displayLabel === undefined ? {} : { displayLabel: row.displayLabel }),
          },
          row.groupedEntries,
        );
        break;
      case "work-live":
        if (!row.expanded) {
          pushWorkEntries(
            { id: row.id, createdAt: row.createdAt, isExpandedToolGroup: false },
            row.groupedEntries,
          );
        }
        if (row.active) {
          working = true;
          label =
            options?.labelForLiveWork?.(row.entry, row.active) ??
            liveWorkEntryLabel(row.entry, undefined, row.active);
        }
        break;
      case "working":
        working = true;
        break;
      case "thinking":
        working = true;
        label = row.label ?? label;
        break;
      case "work-toggle":
      case "turn-fold":
      case "attempt-fold":
      case "assistant-meta":
      case "viewed-images":
        break;
      default: {
        const exhaustive: never = row;
        return exhaustive;
      }
    }
  }
  if (!working && !typing) return conversation;
  return [
    ...conversation,
    {
      kind: "thinking",
      id: typing ? PROMACHOS_TYPING_ROW_ID : PROMACHOS_STATUS_ROW_ID,
      createdAt: null,
      ...(label === undefined ? {} : { label }),
    },
  ];
}

/** Imported V1 turns use synthetic fold keys; attempt folds can also hide interim replies. */
export function promachosTimelineDisclosures(input: FoldInput) {
  return {
    runs: new Set(timelineTurnFoldRunIdsByEntryId(input).values()),
    attempts: new Set(
      input.timelineEntries.flatMap((entry) => (entry.attempt ? [entry.attempt.id] : [])),
    ),
  };
}

/** Stable sets keep streamed text from invalidating the timeline's disclosure fast path. */
export function resolvePromachosTimelineDisclosures(input: FoldInput, enabled: boolean) {
  const disclosures = enabled ? promachosTimelineDisclosures(input) : null;
  const runsKey = disclosures ? [...disclosures.runs].join("\n") : null;
  const attemptsKey = disclosures ? [...disclosures.attempts].join("\n") : null;
  return runsKey === null || attemptsKey === null
    ? null
    : {
        runs: new Set(
          runsKey
            .split("\n")
            .filter(Boolean)
            .map((id) => RunId.make(id)),
        ),
        attempts: new Set(
          attemptsKey
            .split("\n")
            .filter(Boolean)
            .map((id) => RunAttemptId.make(id)),
        ),
      };
}
