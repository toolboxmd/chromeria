import type { OrchestrationV2TurnItem, RunId, VoiceCallReceipt } from "@t3tools/contracts";
import {
  promachosNoticeForTurnItem,
  promachosStartsTimeGroup,
  promachosTurnItemDisposition,
  type PromachosNotice,
} from "@t3tools/client-runtime/promachos/items";
import type { PromachosFailureNotice } from "@t3tools/client-runtime/promachos/jobs";
import type {
  ThreadFeedActivity,
  ThreadFeedEntry,
} from "@t3tools/client-runtime/work-log/thread-feed";

/** The one status row a Promachos chat shows while he works. */
export const PROMACHOS_STATUS_ROW_ID = "promachos-status";
/** The status row while his reply is being written; the reply shows once it is done. */
export const PROMACHOS_TYPING_ROW_ID = "promachos-typing";
/** Centered gray lines: a time between groups, or something that happened without a message. */
export const PROMACHOS_TIME_ROW_PREFIX = "promachos-time:";
export const PROMACHOS_NOTICE_ROW_PREFIX = "promachos-notice:";
export const PROMACHOS_VOICE_RECEIPT_ROW_PREFIX = "promachos-voice-receipt:";

const voiceCallReceiptByEntry = new WeakMap<ThreadFeedEntry, VoiceCallReceipt>();

export function getPromachosVoiceCallReceipt(entry: ThreadFeedEntry): VoiceCallReceipt | undefined {
  return voiceCallReceiptByEntry.get(entry);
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
    (item.type === "compaction" && item.status === "failed")
  );
}

/**
 * The conversation and what asks the user for something, with his technical activity collapsed
 * into one status row at the end while he works; desktop's `promachosTimelineRows` on the phone.
 * The status names his latest live step, so the line changes as the work changes.
 */
export function promachosFeedRows(
  rows: ReadonlyArray<ThreadFeedEntry>,
  failures: ReadonlyArray<PromachosFailureNotice> = [],
  /** Failed rows the Promachos reported since, which leave the chat. */
  reportedFailureItemIds: ReadonlySet<string> = new Set(),
): ThreadFeedEntry[] {
  const conversation: ThreadFeedEntry[] = [];
  let status: StatusRow | null = null;
  let lastAtMs = Number.NEGATIVE_INFINITY;
  let nextFailure = 0;
  const pushAt = (row: ThreadFeedEntry) => {
    const atMs = Date.parse(row.createdAt);
    if (!Number.isNaN(atMs)) {
      if (promachosStartsTimeGroup(lastAtMs, atMs))
        conversation.push(lineRow(row, PROMACHOS_TIME_ROW_PREFIX));
      lastAtMs = atMs;
    }
    conversation.push(row);
  };
  // A failed task's red line sits where it failed, before the first row after it.
  const pushFailure = (failure: PromachosFailureNotice) =>
    pushAt({
      type: "thinking",
      id: `${PROMACHOS_NOTICE_ROW_PREFIX}failure:${failure.key}`,
      createdAt: failure.failedAt,
      runId: null,
      label: failure.notice.label,
      promachosNotice: failure.notice,
    });
  const push = (row: ThreadFeedEntry) => {
    const atMs = Date.parse(row.createdAt);
    while (
      nextFailure < failures.length &&
      !Number.isNaN(atMs) &&
      Date.parse(failures[nextFailure]!.failedAt) <= atMs
    ) {
      pushFailure(failures[nextFailure]!);
      nextFailure += 1;
    }
    pushAt(row);
  };
  for (const row of rows) {
    switch (row.type) {
      case "message":
        if (row.message.role === "assistant" && row.message.streaming) {
          status = { ...statusRow(row, undefined, status), id: PROMACHOS_TYPING_ROW_ID };
          break;
        }
        push(row);
        break;
      case "sent-message":
      case "html-render":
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
            const notice = reportedFailureItemIds.has(String(only.projectedItem.item.id))
              ? null
              : promachosNoticeForTurnItem(only.projectedItem.item, only.summary || undefined);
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
            const notice = reportedFailureItemIds.has(String(activity.projectedItem.item.id))
              ? null
              : promachosNoticeForTurnItem(
                  activity.projectedItem.item,
                  activity.summary || undefined,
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
  for (; nextFailure < failures.length; nextFailure += 1) pushFailure(failures[nextFailure]!);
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
  const entry = lineRow(row, PROMACHOS_VOICE_RECEIPT_ROW_PREFIX, receipt.title, key);
  voiceCallReceiptByEntry.set(entry, receipt);
  return entry;
}
