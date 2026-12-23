import { mSource } from "gt-react";
import { RunAttemptId, RunId, type TurnItemId } from "@t3tools/contracts";
import {
  cleanPromachosNoticeLabel,
  promachosNoticeForTurnItem,
  promachosStartsTimeGroup,
  promachosTurnItemDisposition,
  type PromachosNotice,
  type PromachosTurnItemDisposition,
} from "@t3tools/client-runtime/promachos/items";
import { presentAssistantReply } from "@t3tools/shared/noReply";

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
  readonly subagentFallbackLabel?: string;
  readonly isStreamingMessageHidden?:
    | ((row: Extract<MessagesTimelineRow, { kind: "message" }>) => boolean | null)
    | undefined;
}

/** The one status row while he works; its label names his latest live step. */
export const PROMACHOS_STATUS_ROW_ID = "promachos-status";
/** The status row while his reply is being written; the reply shows once it is done. */
export const PROMACHOS_TYPING_ROW_ID = "promachos-typing";
/** Centered gray lines: a time between groups, or something that happened without a message. */
export const PROMACHOS_TIME_ROW_PREFIX = "promachos-time:";
export const PROMACHOS_NOTICE_ROW_PREFIX = "promachos-notice:";

// Fallback for legacy/synthetic work entries that carry no projected V2 item.
const LEGACY_NOTICE_ITEM_TYPES = new Set(["handoff", "fork", "subagent", "notification"]);

function workEntryPromachosDisposition(
  entry: WorkLogEntry,
  summaryThreadCreatedIds?: ReadonlySet<TurnItemId>,
): PromachosTurnItemDisposition {
  if (entry.projectedItem !== undefined) {
    const { item } = entry.projectedItem;
    if (
      item.type === "thread_created" &&
      summaryThreadCreatedIds !== undefined &&
      summaryThreadCreatedIds.has(item.id)
    ) {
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
}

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
      if (promachosStartsTimeGroup(lastAtMs, atMs)) {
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

  const pushWorkEntries = (
    base: {
      readonly id: string;
      readonly createdAt: string;
      readonly isExpandedToolGroup: boolean;
      readonly displayLabel?: string;
      readonly continuesWorkLog?: boolean;
    },
    entries: ReadonlyArray<WorkLogEntry>,
  ) => {
    let keptBatch: WorkLogEntry[] = [];
    let emittedWorkGroups = 0;
    const flushKept = () => {
      if (keptBatch.length === 0) return;
      push({
        kind: "work",
        id: emittedWorkGroups === 0 ? base.id : `${base.id}:${keptBatch[0]!.id}`,
        createdAt: base.createdAt,
        isExpandedToolGroup: base.isExpandedToolGroup,
        ...(base.displayLabel === undefined ? {} : { displayLabel: base.displayLabel }),
        ...(base.continuesWorkLog === undefined ? {} : { continuesWorkLog: base.continuesWorkLog }),
        groupedEntries: keptBatch,
      });
      emittedWorkGroups += 1;
      keptBatch = [];
    };
    for (const entry of entries) {
      const disposition = workEntryPromachosDisposition(entry, summaryThreadCreatedIds);
      if (disposition === "keep") {
        keptBatch.push(entry);
      } else if (disposition === "notice") {
        const notice: PromachosNotice | null =
          entry.projectedItem !== undefined
            ? promachosNoticeForTurnItem(
                entry.projectedItem.item,
                entry.detail ??
                  entry.label ??
                  (entry.projectedItem.item.type === "subagent"
                    ? (options?.subagentFallbackLabel ?? "Subagent")
                    : undefined),
              )
            : (() => {
                const label = cleanPromachosNoticeLabel(entry.detail ?? entry.label ?? "");
                return label ? { label, tone: "neutral" as const } : null;
              })();
        if (notice !== null) {
          flushKept();
          push({
            kind: "thinking",
            id: `${PROMACHOS_NOTICE_ROW_PREFIX}${entry.id}`,
            createdAt: entry.createdAt,
            label: notice.label,
            promachosNotice: notice,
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
        if (row.message.role === "assistant") {
          if (row.message.streaming) {
            const override = options?.isStreamingMessageHidden?.(row);
            const hidden =
              override !== null && override !== undefined
                ? override
                : presentAssistantReply(row.message.text ?? "", { streaming: true }).kind ===
                  "hidden";
            if (!hidden) {
              typing = true;
            }
            break;
          }
          const presented = presentAssistantReply(row.message.text ?? "", {
            noReply:
              row.projectedItem?.item.type === "assistant_message" &&
              row.projectedItem.item.noReply === true,
            hasAttachments:
              (row.message.attachments?.length ?? 0) > 0 ||
              (row.projectedItem?.item.type === "assistant_message" &&
                (row.projectedItem.item.attachments?.length ?? 0) > 0),
            textOmitted:
              row.projectedItem?.item.type === "assistant_message" &&
              row.projectedItem.item.textOmitted === true,
          });
          if (presented.kind === "hidden") {
            break;
          }
          push(row);
          break;
        }
        push(row);
        break;
      case "sent-message":
      case "proposed-plan":
      case "worktree-setup":
      case "html-render":
      case "home-widget":
      case "mcp-app":
        push(row);
        break;
      case "context-compaction":
        if (row.active) {
          working = true;
          label = row.label;
        } else if (row.failed) {
          push(row);
        }
        break;
      case "event": {
        const { item } = row.projectedItem;
        if (
          item.type === "thread_created" &&
          row.resourceSummary !== true &&
          summaryThreadCreatedIds.has(item.id)
        ) {
          break;
        }
        const disposition = promachosTurnItemDisposition(item);
        if (disposition === "keep") {
          push(row);
          break;
        }
        if (disposition === "notice") {
          const members = row.subagents ?? [row.projectedItem];
          for (const member of members) {
            const notice = promachosNoticeForTurnItem(
              member.item,
              member.item.type === "subagent"
                ? (options?.subagentFallbackLabel ?? "Subagent")
                : undefined,
            );
            if (notice !== null) {
              const noticeId = row.subagents ? member.item.id : row.id;
              push({
                kind: "thinking",
                id: `${PROMACHOS_NOTICE_ROW_PREFIX}${noticeId}`,
                createdAt: row.createdAt,
                label: notice.label,
                promachosNotice: notice,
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
            ...(row.continuesWorkLog === undefined
              ? {}
              : { continuesWorkLog: row.continuesWorkLog }),
          },
          row.groupedEntries,
        );
        break;
      case "work-live":
        if (!row.expanded) {
          pushWorkEntries(
            {
              id: row.id,
              createdAt: row.createdAt,
              isExpandedToolGroup: false,
              ...(row.continuesWorkLog === undefined
                ? {}
                : { continuesWorkLog: row.continuesWorkLog }),
            },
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
      case "keep-warm":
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

/** Imported V1 turns use synthetic fold keys; attempt folds and collapsed tool groups can also hide items. */
export function promachosTimelineDisclosures(input: FoldInput) {
  const workGroups = new Set<string>();
  let workRun: Array<Extract<FoldInput["timelineEntries"][number], { kind: "work" }>> = [];
  let runHasVisibleEntry = false;
  const flushWorkRun = () => {
    if (runHasVisibleEntry) {
      for (const member of workRun) {
        workGroups.add(`work-group:${member.id}`);
      }
    }
    workRun = [];
    runHasVisibleEntry = false;
  };
  for (const entry of input.timelineEntries) {
    if (entry.kind === "work") {
      workRun.push(entry);
      if (!runHasVisibleEntry && workEntryPromachosDisposition(entry.entry) !== "hide") {
        runHasVisibleEntry = true;
      }
    } else {
      flushWorkRun();
    }
  }
  flushWorkRun();

  return {
    // Fold labels are unused here; only which runs fold matters.
    runs: new Set(timelineTurnFoldRunIdsByEntryId(input, mSource).values()),
    attempts: new Set(
      input.timelineEntries.flatMap((entry) => (entry.attempt ? [entry.attempt.id] : [])),
    ),
    workGroups,
  };
}

/** Stable sets keep streamed text from invalidating the timeline's disclosure fast path. */
export function resolvePromachosTimelineDisclosures(input: FoldInput, enabled: boolean) {
  const disclosures = enabled ? promachosTimelineDisclosures(input) : null;
  const runsKey = disclosures ? [...disclosures.runs].join("\n") : null;
  const attemptsKey = disclosures ? [...disclosures.attempts].join("\n") : null;
  const workGroupsKey = disclosures ? [...disclosures.workGroups].join("\n") : null;
  return runsKey === null || attemptsKey === null || workGroupsKey === null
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
        workGroups: new Set(workGroupsKey.split("\n").filter(Boolean)),
      };
}
