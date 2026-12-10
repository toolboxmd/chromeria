import {
  NodeId,
  type EnvironmentId,
  type OrchestrationV2RemoteTaskChild,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
  type ThreadId,
  type VoiceCallReceipt,
} from "@t3tools/contracts";
import { statusLineFromToolItem, type StatusLineKind } from "@t3tools/shared/toolOutput";

import { formatSubagentDisplayTitle } from "../state/subagentDisplay.ts";
import { notificationChildThreadId, notificationSubagentId } from "../state/threadExecution.ts";
import { subagentChildTarget } from "../state/threadRelationships.ts";

export type PromachosTurnItemDisposition = "keep" | "notice" | "hide";

export type PromachosNoticeTone = "completed" | "failed" | "warning" | "running" | "neutral";

export interface PromachosNoticeTarget {
  readonly threadId?: ThreadId | undefined;
  readonly environmentId?: EnvironmentId | null | undefined;
  readonly subagentId?: NodeId | undefined;
  readonly taskIds?: ReadonlyArray<NodeId> | undefined;
  readonly remoteChild?: OrchestrationV2RemoteTaskChild | undefined;
}

export interface PromachosNotice {
  readonly label: string;
  readonly tone: PromachosNoticeTone;
  readonly target?: PromachosNoticeTarget | undefined;
  readonly voiceCallReceipt?: VoiceCallReceipt | undefined;
  /** Red text: a failure nobody reported yet. */
  readonly alert?: true | undefined;
}

/**
 * Exhaustive classification of every V2 turn item for Promachos mode.
 * Adding a new turn item variant forces a deliberate choice here instead of silent dropping.
 */
export function promachosTurnItemDisposition(
  item: OrchestrationV2TurnItem,
): PromachosTurnItemDisposition {
  switch (item.type) {
    case "user_message":
    case "assistant_message":
    case "proposed_plan":
    case "secret_request":
    case "feedback_request":
    case "handoff_request":
    case "link_request":
    case "error":
    case "run_interrupt_result":
    case "thread_created":
      return "keep";
    case "system_notice":
      if (item.voiceCallReceipt !== undefined) return "notice";
      if (item.mcpSignIn !== undefined && item.providerThreadId !== null) return "keep";
      return item.level === "warning" || item.level === "error" ? "notice" : "hide";
    case "compaction":
      return item.status === "failed" ? "keep" : "hide";
    case "handoff":
    case "fork":
      return "notice";
    // The live line shows running work; only a failure stays in the chat, as its red line.
    case "subagent":
    case "notification":
    case "command_execution":
      return isPromachosFailedRow(item) ? "notice" : "hide";
    case "reasoning":
    case "todo_list":
    case "user_input_request":
    case "file_change":
    case "file_search":
    case "web_search":
    case "approval_request":
    case "checkpoint":
    case "run_interrupt_request":
      return "hide";
    case "dynamic_tool":
      return item.status === "completed" && statusLineFromToolItem(item) !== undefined
        ? "notice"
        : "hide";
    default: {
      const exhaustive: never = item;
      return exhaustive;
    }
  }
}

/** A task, wake or command that failed: Promachos mode keeps it as a red line until reported. */
export function isPromachosFailedRow(
  item: Pick<OrchestrationV2TurnItem, "type" | "status"> & { readonly outcome?: unknown },
): boolean {
  switch (item.type) {
    case "subagent":
    case "command_execution":
      return item.status === "failed";
    case "notification":
      return item.outcome === "failed";
    default:
      return false;
  }
}

/** Normalizes raw notice text into a concise single-line label for Promachos status rows. */
export function cleanPromachosNoticeLabel(raw: string): string {
  const collapsed = raw.replace(/\s+/gu, " ").trim();
  if (!collapsed) return "";
  const delegated = /^Delegated task\s+"([^"]+)"(?:\s+(.+))?$/iu.exec(collapsed);
  if (delegated !== null) {
    const title = formatSubagentDisplayTitle(delegated[1]!.trim());
    const rest = delegated[2]?.trim();
    return rest ? `${title} · ${rest}` : title;
  }
  return formatSubagentDisplayTitle(collapsed);
}

function promachosNoticeToneForStatusKind(kind: StatusLineKind): PromachosNoticeTone {
  switch (kind) {
    case "done":
      return "completed";
    case "failed":
      return "failed";
    case "needs_you":
      return "warning";
    case "started":
      return "running";
    case "changed":
      return "neutral";
  }
}

/** Builds structured notice presentation and optional child-thread target for a notice turn item. */
export function promachosNoticeForTurnItem(
  item: OrchestrationV2TurnItem,
  fallbackLabel?: string,
): PromachosNotice | null {
  switch (item.type) {
    case "notification": {
      if (item.outcome !== "failed") return null;
      const label = cleanPromachosNoticeLabel(item.summary || fallbackLabel || "");
      if (!label) return null;
      // Multi-task Run group / aggregate notices must not link to one arbitrary member.
      if (item.source.kind === "delegated_task" && item.source.taskIds.length > 1) {
        return { label, tone: "failed", alert: true };
      }
      const childThreadId = notificationChildThreadId(item.source);
      const subagentId = notificationSubagentId(item.source);
      const taskIds =
        item.source.kind === "delegated_task" && item.source.taskIds.length === 1
          ? item.source.taskIds
          : undefined;
      const target: PromachosNoticeTarget | undefined =
        childThreadId !== undefined || subagentId !== undefined || taskIds !== undefined
          ? {
              ...(childThreadId !== undefined ? { threadId: childThreadId } : {}),
              ...(subagentId !== undefined ? { subagentId } : {}),
              ...(taskIds !== undefined ? { taskIds } : {}),
            }
          : undefined;
      return target === undefined
        ? { label, tone: "failed", alert: true }
        : { label, tone: "failed", alert: true, target };
    }
    case "subagent": {
      if (item.status !== "failed") return null;
      const label = cleanPromachosNoticeLabel(item.title || item.prompt || fallbackLabel || "");
      if (!label) return null;
      const child = subagentChildTarget(item);
      const target: PromachosNoticeTarget = {
        ...(child !== null ? { threadId: child.threadId, environmentId: child.environmentId } : {}),
        subagentId: item.subagentId,
        ...(item.remoteChild !== undefined ? { remoteChild: item.remoteChild } : {}),
      };
      return { label, tone: "failed", alert: true, target };
    }
    case "command_execution": {
      if (item.status !== "failed") return null;
      const label = cleanPromachosNoticeLabel(item.title || item.input || fallbackLabel || "");
      return label ? { label, tone: "failed", alert: true } : null;
    }
    case "system_notice": {
      if (item.voiceCallReceipt !== undefined) {
        const title = item.voiceCallReceipt.title.trim() || "Voice chat";
        const safeSeconds = Math.max(0, Math.floor(item.voiceCallReceipt.durationSeconds));
        const duration = `${String(Math.floor(safeSeconds / 60)).padStart(2, "0")}:${String(safeSeconds % 60).padStart(2, "0")}`;
        return {
          label: `${title} · ${duration}`,
          tone: "neutral",
          voiceCallReceipt: item.voiceCallReceipt,
        };
      }
      const label = cleanPromachosNoticeLabel(item.message || fallbackLabel || "");
      if (!label) return null;
      const tone: PromachosNoticeTone =
        item.level === "error" ? "failed" : item.level === "warning" ? "warning" : "neutral";
      return { label, tone };
    }
    case "fork": {
      const label = cleanPromachosNoticeLabel(item.title || fallbackLabel || "");
      if (!label) return null;
      const relatedThreadId =
        item.source.type === "run" ? item.source.threadId : item.targetThreadId;
      return relatedThreadId !== item.threadId
        ? { label, tone: "neutral", target: { threadId: relatedThreadId } }
        : { label, tone: "neutral" };
    }
    case "handoff": {
      const label = cleanPromachosNoticeLabel(item.title || fallbackLabel || "");
      if (!label) return null;
      return { label, tone: "neutral" };
    }
    case "dynamic_tool": {
      if (item.status !== "completed") return null;
      const statusLine = statusLineFromToolItem(item);
      if (statusLine === undefined) return null;
      const label = statusLine.text.replace(/\s+/gu, " ").trim();
      if (!label) return null;
      const tone = promachosNoticeToneForStatusKind(statusLine.kind);
      const target: PromachosNoticeTarget | undefined =
        statusLine.job?.kind === "delegated_task"
          ? { subagentId: NodeId.make(statusLine.job.id) }
          : undefined;
      return target === undefined ? { label, tone } : { label, tone, target };
    }
    default: {
      const label = cleanPromachosNoticeLabel(fallbackLabel || "");
      return label ? { label, tone: "neutral" } : null;
    }
  }
}

/** Finds the single parent subagent record matching a Promachos notice target, if unambiguous. */
export function findPromachosNoticeSubagent<
  T extends Pick<OrchestrationV2Subagent, "id" | "childThreadId" | "remoteChild">,
>(target: PromachosNoticeTarget | undefined, subagents: ReadonlyArray<T> | undefined): T | null {
  if (target === undefined || subagents === undefined) return null;
  if (target.taskIds !== undefined && target.taskIds.length > 1) return null;
  const singleTaskId =
    target.subagentId ?? (target.taskIds?.length === 1 ? target.taskIds[0] : undefined);
  if (singleTaskId !== undefined) {
    return subagents.find((candidate) => candidate.id === singleTaskId) ?? null;
  }
  if (target.threadId !== undefined) {
    return subagents.find((candidate) => candidate.childThreadId === target.threadId) ?? null;
  }
  return null;
}

/** Resolves a Promachos notice's clickable child thread from direct fields or parent subagents. */
export function resolvePromachosNoticeTarget(
  target: PromachosNoticeTarget | undefined,
  subagents:
    | ReadonlyArray<Pick<OrchestrationV2Subagent, "id" | "childThreadId" | "remoteChild">>
    | undefined,
): { readonly threadId: ThreadId; readonly environmentId: EnvironmentId | null } | null {
  if (target === undefined) return null;
  if (target.taskIds !== undefined && target.taskIds.length > 1) return null;
  const matched = findPromachosNoticeSubagent(target, subagents);
  if (matched !== null) {
    const resolved = subagentChildTarget(matched);
    if (resolved !== null) return resolved;
  }
  if (target.threadId !== undefined) {
    return { threadId: target.threadId, environmentId: target.environmentId ?? null };
  }
  return null;
}

/** Structural equality for PromachosNotice so timeline row memoization preserves live updates. */
export function isPromachosNoticeEqual(
  a: PromachosNotice | undefined,
  b: PromachosNotice | undefined,
): boolean {
  if (a === b) return true;
  if (a === undefined || b === undefined) return false;
  if (a.label !== b.label || a.tone !== b.tone || a.alert !== b.alert) return false;
  if (a.voiceCallReceipt !== b.voiceCallReceipt) {
    if (
      a.voiceCallReceipt === undefined ||
      b.voiceCallReceipt === undefined ||
      a.voiceCallReceipt.callId !== b.voiceCallReceipt.callId ||
      a.voiceCallReceipt.title !== b.voiceCallReceipt.title ||
      a.voiceCallReceipt.durationSeconds !== b.voiceCallReceipt.durationSeconds
    ) {
      return false;
    }
  }
  const at = a.target;
  const bt = b.target;
  if (at === bt) return true;
  if (at === undefined || bt === undefined) return false;
  if (
    at.threadId !== bt.threadId ||
    at.environmentId !== bt.environmentId ||
    at.subagentId !== bt.subagentId
  ) {
    return false;
  }
  const aTasks = at.taskIds;
  const bTasks = bt.taskIds;
  if (aTasks !== bTasks) {
    if (
      aTasks === undefined ||
      bTasks === undefined ||
      aTasks.length !== bTasks.length ||
      aTasks.some((id, index) => id !== bTasks[index])
    ) {
      return false;
    }
  }
  if (at.remoteChild !== bt.remoteChild) {
    if (
      at.remoteChild === undefined ||
      bt.remoteChild === undefined ||
      JSON.stringify(at.remoteChild) !== JSON.stringify(bt.remoteChild)
    ) {
      return false;
    }
  }
  return true;
}

// A pause this long starts a new group under its own time line.
const TIME_GAP_MS = 60 * 60 * 1000;

/** Whether a row at `atMs` starts a new group: after a long pause, or on a new local calendar day. */
export function promachosStartsTimeGroup(lastAtMs: number, atMs: number): boolean {
  if (atMs - lastAtMs >= TIME_GAP_MS) return true;
  if (!Number.isFinite(lastAtMs)) return false;
  // @effect-diagnostics-next-line globalDate:off -- the device's local calendar, outside any Effect.
  return new Date(lastAtMs).toDateString() !== new Date(atMs).toDateString();
}
