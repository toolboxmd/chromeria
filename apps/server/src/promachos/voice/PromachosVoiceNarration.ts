import * as Effect from "effect/Effect";
import type { ProjectionStoreV2Shape } from "../../orchestration-v2/ProjectionStore.ts";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2StoredEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import {
  deriveAssistantReplyRunFacts,
  completedReplyNeedsRunFacts,
  isFailedSendToUserToolItem,
  isRunActionTurnItem,
  presentAssistantReply,
  type AssistantReplyRunFactEntry,
  type AssistantReplyRunFacts,
} from "@t3tools/shared/noReply";

const MAX_NARRATION_TEXT_CHARS = 600;

function excerpt(text: string): string {
  const trimmed = text.trim();
  if (trimmed.length <= MAX_NARRATION_TEXT_CHARS) return trimmed;
  return `${trimmed.slice(0, MAX_NARRATION_TEXT_CHARS - 3).trimEnd()}...`;
}

/** Derives per-run user, action, and failed `send_to_user` facts from a thread's turn items. */
export function deriveVoiceTurnItemRunFacts(
  items: ReadonlyArray<OrchestrationV2TurnItem>,
): ReadonlyMap<string, AssistantReplyRunFacts> {
  const entries: AssistantReplyRunFactEntry[] = items.map((item) => ({
    runId: item.runId,
    itemId: item.id,
    ordinal: item.ordinal,
    isUserCreatedMessage: item.type === "user_message" && item.createdBy === "user",
    isTurnStart: item.type === "user_message" && item.inputIntent === "turn_start",
    isActionItem: isRunActionTurnItem(item),
    isFailedSendToUser: isFailedSendToUserToolItem(item),
  }));
  return deriveAssistantReplyRunFacts(entries);
}

export interface PromachosVoiceNarrationState {
  cursor: number;
  readonly initialCursor: number;
  readonly seededFromSnapshot: boolean;
  readonly seenItemStates: Map<string, string>;
  readonly seenRunStatuses: Map<string, string>;
  readonly observedRunStarts: Set<string>;
  readonly runsWithUserMessage: Set<string>;
  readonly runsWithActionItem: Set<string>;
  readonly runsWithFailedSendToUser: Set<string>;
  readonly runsWithRealReply: Set<string>;
  readonly runsWithMarkerOnlyReply: Set<string>;
  readonly runsWithError: Set<string>;
}

export function createNarrationState(
  initialCursor: number,
  initialTurnItems?: ReadonlyArray<OrchestrationV2TurnItem> | undefined,
): PromachosVoiceNarrationState {
  const state: PromachosVoiceNarrationState = {
    cursor: initialCursor,
    initialCursor,
    seededFromSnapshot: initialTurnItems !== undefined,
    seenItemStates: new Map(),
    seenRunStatuses: new Map(),
    observedRunStarts: new Set(),
    runsWithUserMessage: new Set(),
    runsWithActionItem: new Set(),
    runsWithFailedSendToUser: new Set(),
    runsWithRealReply: new Set(),
    runsWithMarkerOnlyReply: new Set(),
    runsWithError: new Set(),
  };
  if (initialTurnItems) rememberRunFacts(state, initialTurnItems);
  return state;
}

function rememberRunFacts(
  state: PromachosVoiceNarrationState,
  items: ReadonlyArray<OrchestrationV2TurnItem>,
) {
  for (const item of items) {
    if (item.runId === null) continue;
    state.observedRunStarts.add(item.runId);
    if (item.type === "user_message" && item.createdBy === "user")
      state.runsWithUserMessage.add(item.runId);
    if (isRunActionTurnItem(item)) state.runsWithActionItem.add(item.runId);
    if (isFailedSendToUserToolItem(item)) state.runsWithFailedSendToUser.add(item.runId);
  }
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
  const dedupeKey = `${item.id}:${item.status}`;
  if (state.seenItemStates.get(item.id) === dedupeKey) return null;
  if (item.runId !== null && isRunActionTurnItem(item)) {
    state.runsWithActionItem.add(item.runId);
  }

  switch (item.type) {
    case "user_message": {
      if (item.runId !== null) {
        if (item.inputIntent === "turn_start") {
          state.observedRunStarts.add(item.runId);
        }
        if (item.createdBy === "user") {
          state.runsWithUserMessage.add(item.runId);
        }
      }
      return null;
    }

    case "assistant_message": {
      if (item.status !== "completed") return null;
      const runObservedFromStart =
        item.runId !== null &&
        (state.seededFromSnapshot ||
          state.initialCursor === 0 ||
          state.observedRunStarts.has(item.runId));
      const runHasUser =
        item.runId === null
          ? undefined
          : state.runsWithUserMessage.has(item.runId)
            ? true
            : runObservedFromStart
              ? false
              : undefined;
      const runHasActionItem =
        item.runId === null || !runObservedFromStart
          ? undefined
          : state.runsWithActionItem.has(item.runId);
      const runHasFailedSendToUser =
        item.runId !== null && state.runsWithFailedSendToUser.has(item.runId);
      const hasAttachments = (item.attachments?.length ?? 0) > 0;
      const presented = presentAssistantReply(item.text, {
        streaming: false,
        runHasUser,
        runHasActionItem,
        runHasFailedSendToUser,
        hasAttachments,
        textOmitted: item.textOmitted === true,
      });
      if (presented.kind === "hidden") {
        state.seenItemStates.set(item.id, dedupeKey);
        if (item.runId !== null) {
          state.runsWithMarkerOnlyReply.add(item.runId);
        }
        return null;
      }
      if (presented.kind === "noReplyNote") {
        state.seenItemStates.set(item.id, dedupeKey);
        if (item.runId !== null) {
          state.runsWithRealReply.add(item.runId);
        }
        return hasAttachments
          ? "[Thread reply from Promachos agent] No reply (sent attachments)."
          : "[Thread reply from Promachos agent] No reply.";
      }
      const text = presented.text.trim();
      if (text.length === 0) return null;
      state.seenItemStates.set(item.id, dedupeKey);
      if (item.runId !== null) {
        state.runsWithRealReply.add(item.runId);
      }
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

// A voice call can join arbitrarily far into a run. Exact markers need
// facts from before the event cursor, and a recent timeline page can miss them.
export function makeThreadNarrator(
  projections: ProjectionStoreV2Shape,
  threadId: ThreadId,
  cursor: number,
) {
  const state = createNarrationState(cursor);
  return Effect.fnUntraced(function* (stored: OrchestrationV2StoredEvent) {
    const event = stored.event;
    if (
      stored.sequence > state.cursor &&
      event.type === "turn-item.updated" &&
      event.payload.type === "assistant_message" &&
      event.payload.status === "completed" &&
      completedReplyNeedsRunFacts(event.payload.text)
    ) {
      const runId = event.payload.runId;
      if (
        runId !== null &&
        cursor > 0 &&
        !state.observedRunStarts.has(runId) &&
        !state.runsWithFailedSendToUser.has(runId)
      ) {
        const records = yield* projections
          .getThreadRecords(threadId, ["turnItems"], {
            turnItemRunId: runId,
            replyFactCandidatesOnly: true,
          })
          .pipe(Effect.orElseSucceed(() => null));
        if (records !== null) {
          state.observedRunStarts.add(runId);
          rememberRunFacts(state, records.turnItems);
        }
      }
    }
    return formatThreadEventForNarration(stored, state);
  });
}
