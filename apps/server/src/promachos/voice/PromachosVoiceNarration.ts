import * as Effect from "effect/Effect";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2StoredEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { isFailedSendToUserToolItem, presentAssistantReply } from "@t3tools/shared/noReply";

const MAX_NARRATION_TEXT_CHARS = 600;

function excerpt(text: string): string {
  const trimmed = text.trim();
  if (trimmed.length <= MAX_NARRATION_TEXT_CHARS) return trimmed;
  return `${trimmed.slice(0, MAX_NARRATION_TEXT_CHARS - 3).trimEnd()}...`;
}

export interface PromachosVoiceNarrationState {
  cursor: number;
  readonly seenItemStates: Map<string, string>;
  readonly seenRunStatuses: Map<string, string>;
  readonly runsWithFailedSendToUser: Set<string>;
  readonly runsWithRealReply: Set<string>;
  readonly runsWithError: Set<string>;
}

export function createNarrationState(initialCursor: number): PromachosVoiceNarrationState {
  return {
    cursor: initialCursor,
    seenItemStates: new Map(),
    seenRunStatuses: new Map(),
    runsWithFailedSendToUser: new Set(),
    runsWithRealReply: new Set(),
    runsWithError: new Set(),
  };
}

/**
 * Pure cursor-tracked event filter for live voice-call narration.
 * Forwards final replies, significant run transitions, pending user questions,
 * approval notices, and errors. Excludes voiceCallReceipt notices, raw tool/command
 * logs, and secret_request items.
 */
export function formatThreadEventForNarration(
  stored: OrchestrationV2StoredEvent,
  state: PromachosVoiceNarrationState,
): string | null {
  if (stored.sequence <= state.cursor) return null;
  state.cursor = stored.sequence;
  return formatDomainEvent(stored.event, state);
}

function formatDomainEvent(
  event: OrchestrationV2DomainEvent,
  state: PromachosVoiceNarrationState,
): string | null {
  if (event.type === "run.updated") {
    const status = event.payload.status;
    const prev = state.seenRunStatuses.get(event.payload.id);
    if (prev === status) return null;
    state.seenRunStatuses.set(event.payload.id, status);
    switch (status) {
      case "completed":
        if (
          !state.runsWithRealReply.has(event.payload.id) &&
          !state.runsWithFailedSendToUser.has(event.payload.id) &&
          !state.runsWithError.has(event.payload.id)
        ) {
          return null;
        }
        return "[Thread update] The agent run completed.";
      case "failed":
        return "[Thread update] The agent run failed.";
      case "interrupted":
        return "[Thread update] The agent run was interrupted.";
      case "waiting":
        return "[Thread update] The agent run is waiting for user input or approval.";
      default:
        return null;
    }
  }

  if (event.type !== "turn-item.updated") return null;
  return formatTurnItemForNarration(event.payload, state);
}

function formatTurnItemForNarration(
  item: OrchestrationV2TurnItem,
  state: PromachosVoiceNarrationState,
): string | null {
  // A quiet reply is first stored blank, then marked `noReply` when the run owes its note.
  const dedupeKey = `${item.id}:${item.status}${item.type === "assistant_message" && item.noReply ? ":noReply" : ""}`;
  if (state.seenItemStates.get(item.id) === dedupeKey) return null;

  switch (item.type) {
    case "assistant_message": {
      if (item.status !== "completed") return null;
      const hasAttachments = (item.attachments?.length ?? 0) > 0;
      const presented = presentAssistantReply(item.text, {
        noReply: item.noReply,
        hasAttachments,
        textOmitted: item.textOmitted === true,
      });
      if (presented.kind === "hidden") {
        state.seenItemStates.set(item.id, dedupeKey);
        return null;
      }
      state.seenItemStates.set(item.id, dedupeKey);
      if (presented.kind === "noReplyNote") {
        if (item.runId !== null) state.runsWithRealReply.add(item.runId);
        return hasAttachments
          ? "[Thread reply from Promachos agent] No reply (sent attachments)."
          : "[Thread reply from Promachos agent] No reply.";
      }
      const text = presented.text.trim();
      if (text.length === 0) return null;
      if (item.runId !== null) state.runsWithRealReply.add(item.runId);
      return `[Thread reply from Promachos agent] ${excerpt(text)}`;
    }

    case "user_input_request": {
      if (item.status !== "pending" && item.status !== "running" && item.status !== "waiting") {
        return null;
      }
      state.seenItemStates.set(item.id, dedupeKey);
      const questions = item.questions
        .map((q) => {
          const opts =
            q.options.length > 0 ? ` (options: ${q.options.map((o) => o.label).join(", ")})` : "";
          return `${q.id}: ${q.question}${opts}`;
        })
        .join("; ");
      return `[Thread question waiting (requestId=${item.requestId})] Ask the user and call answer_request with their answer: ${excerpt(questions)}`;
    }

    case "approval_request": {
      if (item.status !== "pending" && item.status !== "running" && item.status !== "waiting") {
        return null;
      }
      state.seenItemStates.set(item.id, dedupeKey);
      const detail = [item.prompt, item.reason].filter(Boolean).join(" - ") || item.requestKind;
      return `[Thread approval waiting (requestId=${item.requestId}, kind=${item.requestKind})] Tell the user this approval card is waiting in chat and ask them to tap Approve or Deny (do NOT approve over voice): ${excerpt(detail)}`;
    }

    case "error": {
      if (item.status !== "completed" && item.status !== "failed") return null;
      state.seenItemStates.set(item.id, dedupeKey);
      if (item.runId !== null) {
        state.runsWithError.add(item.runId);
      }
      return `[Thread error] ${excerpt(item.failure.message)}`;
    }

    case "dynamic_tool": {
      if (!isFailedSendToUserToolItem(item)) return null;
      state.seenItemStates.set(item.id, dedupeKey);
      if (item.runId !== null) {
        state.runsWithFailedSendToUser.add(item.runId);
      }
      return "[Thread error] Failed to send message to user.";
    }

    case "system_notice": {
      // Never narrate voice call receipts.
      if (item.voiceCallReceipt !== undefined) return null;
      return null;
    }

    // Explicitly excluded: secret requests, raw tool/command logs, reasoning, checkpoints, etc.
    case "secret_request":
    case "command_execution":
    case "file_change":
    case "file_search":
    case "web_search":
    case "reasoning":
    case "checkpoint":
    case "compaction":
    case "subagent":
    case "todo_list":
    default:
      return null;
  }
}

export function makeThreadNarrator(cursor: number) {
  const state = createNarrationState(cursor);
  return (stored: OrchestrationV2StoredEvent) =>
    Effect.sync(() => formatThreadEventForNarration(stored, state));
}
