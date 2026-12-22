import type { RunId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import type { VoiceCallReceipt } from "@t3tools/contracts/promachosVoice";
import type { ThreadHistoryGapSeam } from "@t3tools/client-runtime/state/threads";
import {
  promachosNoticeForTurnItem,
  promachosStartsTimeGroup,
  promachosTurnItemDisposition,
  type PromachosNotice,
} from "@t3tools/client-runtime/promachos/items";
import type {
  ThreadFeedActivity,
  ThreadFeedEntry,
} from "@t3tools/client-runtime/work-log/thread-feed";
import {
  deriveAssistantReplyRunFacts,
  isFailedSendToUserToolItem,
  isRunActionTurnItem,
  presentAssistantReply,
  type AssistantReplyRunFactEntry,
  type AssistantReplyRunFacts,
} from "@t3tools/shared/noReply";

/** The one status row a Promachos chat shows while he works. */
export const PROMACHOS_STATUS_ROW_ID = "promachos-status";
/** The status row while his reply is being written; the reply shows once it is done. */
export const PROMACHOS_TYPING_ROW_ID = "promachos-typing";
/** Centered gray lines: a time between groups, or something that happened without a message. */
export const PROMACHOS_TIME_ROW_PREFIX = "promachos-time:";
export const PROMACHOS_NOTICE_ROW_PREFIX = "promachos-notice:";
export const PROMACHOS_VOICE_RECEIPT_ROW_PREFIX = "promachos-voice-receipt:";

export function getPromachosVoiceCallReceipt(entry: ThreadFeedEntry): VoiceCallReceipt | undefined {
  return entry.type === "thinking" ? entry.voiceCallReceipt : undefined;
}

export function promachosVoiceReceiptForTurnItem(
  item: OrchestrationV2TurnItem,
): VoiceCallReceipt | null {
  return item.type === "system_notice" && item.voiceCallReceipt !== undefined
    ? item.voiceCallReceipt
    : null;
}

type StatusRow = Extract<ThreadFeedEntry, { readonly type: "thinking" }>;

/** Cards whose ThreadFeed renderers require a single-activity group. */
function isStandaloneCardActivity(activity: ThreadFeedActivity): boolean {
  const { item } = activity.projectedItem;
  return (
    item.type === "secret_request" ||
    item.type === "feedback_request" ||
    item.type === "handoff_request" ||
    item.type === "link_request" ||
    item.type === "proposed_plan" ||
    item.type === "outbound_message" ||
    item.type === "inbound_message" ||
    (item.type === "compaction" && item.status === "failed")
  );
}

export interface PromachosFeedOptions {
  /** Uncollapsed feed before work-group folding, so failed `send_to_user` tools are always visible. */
  readonly sourceFeed?: ReadonlyArray<ThreadFeedEntry> | undefined;
  readonly hasMoreHistory?: boolean | undefined;
  readonly historyGaps?: ReadonlyArray<ThreadHistoryGapSeam> | undefined;
}

function isUserCreatedFeedMessage(
  message: Extract<ThreadFeedEntry, { readonly type: "message" }>["message"],
): boolean {
  if (message.projectedItem?.item.type === "user_message") {
    return message.projectedItem.item.createdBy === "user";
  }
  if (message.role !== "user") return false;
  return (
    (message.createdBy === undefined || message.createdBy === "user") &&
    message.scheduledTaskId === undefined &&
    message.senderThreadId === undefined &&
    message.idleCompaction === undefined
  );
}

function derivePromachosFeedRunFacts(
  entries: ReadonlyArray<ThreadFeedEntry>,
  options?: Pick<PromachosFeedOptions, "hasMoreHistory" | "historyGaps">,
): ReadonlyMap<string, AssistantReplyRunFacts> {
  const factEntries: AssistantReplyRunFactEntry[] = [];
  for (const entry of entries) {
    switch (entry.type) {
      case "message": {
        const projectedItem = entry.message.projectedItem;
        const runId = entry.message.runId ?? projectedItem?.item.runId ?? null;
        factEntries.push({
          runId,
          itemId: projectedItem?.sourceItemId ?? projectedItem?.item.id ?? entry.id,
          ordinal: projectedItem?.item.ordinal,
          isUserCreatedMessage: isUserCreatedFeedMessage(entry.message),
          isTurnStart:
            projectedItem?.item.type === "user_message" &&
            projectedItem.item.inputIntent === "turn_start",
        });
        break;
      }
      case "activity-group":
        for (const activity of entry.activities) {
          const item = activity.projectedItem.item;
          factEntries.push({
            runId: item.runId ?? entry.runId,
            itemId: activity.projectedItem.sourceItemId,
            ordinal: item.ordinal,
            isActionItem: isRunActionTurnItem(item),
            isFailedSendToUser: isFailedSendToUserToolItem(item),
            isDeferredFold: item.deferredWork !== undefined,
          });
        }
        break;
      case "run-fold":
        if (entry.deferredWorkItemIds && entry.deferredWorkItemIds.length > 0) {
          factEntries.push({ runId: entry.runId, isDeferredFold: true });
        }
        break;
      case "html-render":
      case "home-widget":
      case "sent-message":
      case "mcp-app":
        factEntries.push({ runId: entry.runId, itemId: entry.id, isActionItem: true });
        break;
      default:
        break;
    }
  }
  return deriveAssistantReplyRunFacts(factEntries, {
    hasMoreHistory: options?.hasMoreHistory,
    historyGaps: options?.historyGaps,
  });
}

/**
 * The conversation and what asks the user for something, with his technical activity collapsed
 * into one status row at the end while he works; desktop's `promachosTimelineRows` on the phone.
 * The status names his latest live step, so the line changes as the work changes.
 */
export function promachosFeedRows(
  rows: ReadonlyArray<ThreadFeedEntry>,
  options?: PromachosFeedOptions,
): ThreadFeedEntry[] {
  const runFacts = derivePromachosFeedRunFacts(options?.sourceFeed ?? rows, options);
  const conversation: ThreadFeedEntry[] = [];
  let status: StatusRow | null = null;
  let lastAtMs = Number.NEGATIVE_INFINITY;
  const push = (row: ThreadFeedEntry) => {
    const atMs = Date.parse(row.createdAt);
    if (!Number.isNaN(atMs)) {
      if (promachosStartsTimeGroup(lastAtMs, atMs))
        conversation.push(lineRow(row, PROMACHOS_TIME_ROW_PREFIX));
      lastAtMs = atMs;
    }
    conversation.push(row);
  };
  for (const row of rows) {
    switch (row.type) {
      case "message":
        if (row.message.role === "assistant") {
          const runId = row.message.runId ?? row.message.projectedItem?.item.runId ?? null;
          const facts = runId === null ? undefined : runFacts.get(runId);
          const hasAttachments =
            (row.message.attachments?.length ?? 0) > 0 ||
            (row.message.projectedItem?.item.type === "assistant_message" &&
              (row.message.projectedItem.item.attachments?.length ?? 0) > 0);
          const textOmitted =
            row.message.projectedItem?.item.type === "assistant_message" &&
            row.message.projectedItem.item.textOmitted === true;
          if (row.message.streaming) {
            const presented = presentAssistantReply(row.message.text ?? "", {
              streaming: true,
              runHasUser: facts?.runHasUser,
              runHasActionItem: facts?.runHasActionItem,
              runHasFailedSendToUser: facts?.runHasFailedSendToUser ?? false,
              hasAttachments,
              textOmitted,
            });
            if (presented.kind !== "hidden") {
              status = { ...statusRow(row, undefined, status), id: PROMACHOS_TYPING_ROW_ID };
            }
            break;
          }
          const presented = presentAssistantReply(row.message.text ?? "", {
            streaming: false,
            runHasUser: facts?.runHasUser,
            runHasActionItem: facts?.runHasActionItem,
            runHasFailedSendToUser: facts?.runHasFailedSendToUser ?? false,
            hasAttachments,
            textOmitted,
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
      case "html-render":
      case "home-widget":
      case "mcp-app":
        push(row);
        break;
      case "activity-group": {
        const live = row.activities.findLast((activity) => activity.live === true);
        if (live !== undefined) status = statusRow(row, live.summary, status);
        if (row.activities.length === 1) {
          const only = row.activities[0]!;
          const voiceReceipt = promachosVoiceReceiptForTurnItem(only.projectedItem.item);
          if (voiceReceipt !== null) {
            push(voiceReceiptRow(row, only.id, voiceReceipt));
            break;
          }
          const disposition = promachosTurnItemDisposition(only.projectedItem.item);
          if (disposition === "keep") {
            push(row);
          } else if (disposition === "notice") {
            const notice = promachosNoticeForTurnItem(
              only.projectedItem.item,
              only.summary ||
                (only.projectedItem.item.type === "subagent" ? "Subagent" : undefined),
            );
            if (notice !== null) {
              push(lineRow(row, PROMACHOS_NOTICE_ROW_PREFIX, notice.label, only.id, notice));
            }
          }
          break;
        }
        let keptBatch: ThreadFeedActivity[] = [];
        let emittedGroups = 0;
        const flushKept = () => {
          if (keptBatch.length === 0) return;
          push({
            ...row,
            id: emittedGroups === 0 ? row.id : `${row.id}:${keptBatch[0]!.id}`,
            activities: keptBatch,
          });
          emittedGroups += 1;
          keptBatch = [];
        };
        for (const activity of row.activities) {
          const voiceReceipt = promachosVoiceReceiptForTurnItem(activity.projectedItem.item);
          if (voiceReceipt !== null) {
            flushKept();
            push(voiceReceiptRow(row, activity.id, voiceReceipt));
            continue;
          }
          const disposition = promachosTurnItemDisposition(activity.projectedItem.item);
          if (disposition === "keep") {
            if (isStandaloneCardActivity(activity)) {
              flushKept();
              push({
                ...row,
                id: emittedGroups === 0 ? row.id : `${row.id}:${activity.id}`,
                activities: [activity],
              });
              emittedGroups += 1;
            } else {
              keptBatch.push(activity);
            }
          } else if (disposition === "notice") {
            const notice = promachosNoticeForTurnItem(
              activity.projectedItem.item,
              activity.summary ||
                (activity.projectedItem.item.type === "subagent" ? "Subagent" : undefined),
            );
            if (notice !== null) {
              flushKept();
              push(lineRow(row, PROMACHOS_NOTICE_ROW_PREFIX, notice.label, activity.id, notice));
            }
          }
        }
        flushKept();
        break;
      }
      case "work-toggle":
        if (row.live) status = statusRow(row, row.summary, status);
        break;
      case "run-fold":
        if (row.workingSince !== undefined) status = statusRow(row, undefined, status);
        break;
      case "thinking":
        status = statusRow(row, row.label, status);
        break;
      case "keep-warm":
      case "viewed-images":
        break;
      default: {
        const exhaustive: never = row;
        return exhaustive;
      }
    }
  }
  return status === null ? conversation : [...conversation, status];
}

function statusRow(row: ThreadFeedEntry, label: string | undefined, previous: StatusRow | null) {
  const shown = label ?? previous?.label;
  return {
    type: "thinking",
    id: PROMACHOS_STATUS_ROW_ID,
    createdAt: row.createdAt,
    runId: "runId" in row ? row.runId : row.message.runId,
    ...(shown === undefined ? {} : { label: shown }),
  } satisfies StatusRow;
}

/** Every turn in the feed, so each is open and no reply hides inside a fold. */
export function promachosRunIds(feed: ReadonlyArray<ThreadFeedEntry>): ReadonlySet<RunId> {
  return new Set(
    feed.flatMap((entry) => {
      const runId = "runId" in entry ? entry.runId : entry.message.runId;
      return runId === null ? [] : [runId];
    }),
  );
}

/** Work groups containing a non-hidden Promachos item, expanded so cards and notices are not collapsed. */
export function promachosWorkGroupIds(feed: ReadonlyArray<ThreadFeedEntry>): ReadonlySet<string> {
  const workGroups = new Set<string>();
  for (const entry of feed) {
    if (
      entry.type === "activity-group" &&
      entry.activities.some(
        (activity) =>
          promachosVoiceReceiptForTurnItem(activity.projectedItem.item) !== null ||
          promachosTurnItemDisposition(activity.projectedItem.item) !== "hide",
      )
    ) {
      for (const activity of entry.activities) {
        workGroups.add(`work-group:${activity.id}`);
      }
    }
  }
  return workGroups;
}

/** A centered line, carried as a labelled status row; the label is the notice's text. */
function lineRow(
  row: ThreadFeedEntry,
  prefix: string,
  label?: string,
  key?: string,
  promachosNotice?: PromachosNotice,
): StatusRow {
  return {
    type: "thinking",
    id: `${prefix}${key ?? row.id}`,
    createdAt: row.createdAt,
    runId: "runId" in row ? row.runId : row.message.runId,
    ...(label === undefined ? {} : { label }),
    ...(promachosNotice === undefined ? {} : { promachosNotice }),
  };
}

function voiceReceiptRow(row: ThreadFeedEntry, key: string, receipt: VoiceCallReceipt): StatusRow {
  return {
    ...lineRow(row, PROMACHOS_VOICE_RECEIPT_ROW_PREFIX, receipt.title, key),
    voiceCallReceipt: receipt,
  };
}
