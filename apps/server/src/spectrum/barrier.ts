import { CommandId, MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Command,
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";

import {
  memberOf,
  undelivered,
  whiteOf,
  withMember,
  type Participant,
  type SpectrumRound,
  type SpectrumSlot,
  type SpectrumState,
} from "./state.ts";
import { runOutcome } from "../orchestration-v2/RestartBackgroundNote.ts";
import { freeSpeaker } from "./freeMode.ts";

/** Relay rounds a council round counts. Rounds saved before White's gate ran one relay per step. */
export const relaysOf = (round: SpectrumRound): number =>
  round.relays ?? (round.phase === "synthesis" ? round.step - 1 : round.step);

/** Whether White may still ask for another relay round, rather than having to synthesize. */
export const whiteMayContinue = (state: SpectrumState, round: SpectrumRound): boolean =>
  round.phase === "synthesis" && relaysOf(round) < state.limit;

const CONTINUE = "CONTINUE:";

/**
 * White's questions when one of its messages begins with CONTINUE:, from there to the end of the
 * reply; "" when it asked for another relay round without asking anything, null when it did not ask.
 * Narration before that message is not part of the request.
 */
export function continueQuestions(messages: ReadonlyArray<string>): string | null {
  const index = messages.findIndex((text) => text.trimStart().startsWith(CONTINUE));
  if (index === -1) return null;
  const [first, ...rest] = messages.slice(index);
  return [first!.trimStart().slice(CONTINUE.length), ...rest].join("\n\n").trim();
}

/**
 * What an accepted council reply does. A request for more that asks nothing, or comes at the limit,
 * is never the synthesis: White is re-asked once, then refused.
 */
export function readCouncilReply(
  state: SpectrumState,
  round: SpectrumRound,
  messages: ReadonlyArray<string>,
):
  | { readonly type: "answer" }
  | { readonly type: "continue"; readonly questions: string }
  | { readonly type: "reask" | "refused" } {
  if (round.phase !== "synthesis") return { type: "answer" };
  const questions = continueQuestions(messages);
  if (questions === null) return { type: "answer" };
  if (questions !== "" && whiteMayContinue(state, round)) return { type: "continue", questions };
  return { type: round.reask === true ? "refused" : "reask" };
}

/** The council round after `previous`, or null once White has written the synthesis. */
function councilRound(
  state: SpectrumState,
): Omit<SpectrumRound, "generation" | "step" | "slots"> | null {
  const previous = state.round;
  if (previous === null) return { phase: "independent" };
  if (previous.phase === "independent") return { phase: "relay", relays: 1 };
  if (previous.phase === "relay")
    return {
      phase: "synthesis",
      relays: relaysOf(previous),
      answers: previous.slots,
      whiteSeen: state.transcript.length,
    };
  if (previous.continued !== true) return null;
  if (previous.unasked === true || relaysOf(previous) >= state.limit)
    return {
      phase: "synthesis",
      relays: relaysOf(previous),
      whiteSeen: state.transcript.length,
      reask: true,
      // Questions White asks on the re-ask open a relay that still reads these answers.
      ...(previous.answers === undefined ? {} : { answers: previous.answers }),
    };
  return {
    phase: "relay",
    relays: relaysOf(previous) + 1,
    ...(previous.whiteSeen === undefined ? {} : { whiteSeen: previous.whiteSeen }),
  };
}

/** Plans one round; dispatch and persistence belong to the serialized controller. */
export function nextRound(state: SpectrumState): SpectrumRound | null {
  if (state.status !== "active" || state.outbox.length > 0) return null;
  if (state.mode === "council" && state.limit < 1) {
    throw new RangeError("Council requires at least one relay round.");
  }
  const previous = state.round;
  if (previous !== null && previous.generation !== state.generation) return null;
  if (previous !== null && !barrierComplete(previous)) return null;
  const step = previous === null ? 0 : previous.step + 1;
  const speaker = state.mode === "free" ? freeSpeaker(state) : null;
  const plan = state.mode === "free" ? speaker && { phase: speaker.phase } : councilRound(state);
  if (plan === null) return null;
  const participants =
    speaker !== null
      ? [speaker.member]
      : plan.phase === "synthesis"
        ? [whiteOf(state)]
        : state.participants;
  return {
    generation: state.generation,
    step,
    ...plan,
    slots: participants.map((participant) => {
      const key = `spectrum:${state.threadId}:${state.generation}:${state.cycle}:${step}:${participant.threadId}`;
      return {
        threadId: participant.threadId,
        commandId: CommandId.make(`${key}:start`),
        messageId: MessageId.make(`${key}:input`),
        runId: null,
        replyIds: null,
      };
    }),
  };
}

export function barrierComplete(round: SpectrumRound): boolean {
  return round.slots.length > 0 && round.slots.every((slot) => slot.replyIds !== null);
}

function advanceParticipant(state: SpectrumState, threadId: ThreadId) {
  const participant = memberOf(state, threadId);
  const [next, ...rest] = participant?.fallbacks ?? [];
  if (participant === undefined || next === undefined) return null;
  // Another provider holds at most a summary of the discussion, so nothing counts as delivered.
  return {
    next,
    member: {
      ...undelivered(participant),
      selection: next,
      fallbacks: rest,
      attempted: [...participant.attempted, participant.selection],
    },
  };
}

/**
 * Replace a Color start its candidate could not get admitted for with the slot's next
 * candidate, under fresh identities: the refused command keeps its refusal receipt.
 */
export function fallBack(state: SpectrumState, commandId: CommandId): SpectrumState | null {
  const pending = state.outbox.find((command) => command.commandId === commandId);
  if (pending?.type !== "message.dispatch" || state.round === null) return null;
  const advanced = advanceParticipant(state, pending.threadId);
  if (advanced === null) return null;
  const retry = {
    commandId: CommandId.make(`${pending.commandId}:fallback`),
    messageId: MessageId.make(`${pending.messageId}:fallback`),
  };
  return {
    ...state,
    revision: state.revision + 1,
    ...withMember(state, advanced.member),
    round: {
      ...state.round,
      slots: state.round.slots.map((slot) =>
        slot.commandId === commandId && slot.runId === null ? { ...slot, ...retry } : slot,
      ),
    },
    outbox: state.outbox.map((command) =>
      command.commandId === commandId
        ? { ...pending, ...retry, modelSelection: advanced.next }
        : command,
    ),
  };
}

type Prompt = Pick<
  Extract<OrchestrationV2Command, { type: "message.dispatch" }>,
  "text" | "attachments"
>;

const startedSlot = (state: SpectrumState, commandId: CommandId) =>
  state.round?.slots.find(
    (slot) => slot.commandId === commandId && slot.runId !== null && slot.replyIds === null,
  );

/** Asks a started slot again under fresh identities, as `member` now stands. */
function askAgain(
  state: SpectrumState & { readonly round: SpectrumRound },
  slot: SpectrumSlot,
  member: Participant,
  suffix: "fallback" | "whole",
  prompt: Prompt,
): SpectrumState {
  const retry = {
    commandId: CommandId.make(`${slot.commandId}:${suffix}`),
    messageId: MessageId.make(`${slot.messageId}:${suffix}`),
  };
  return {
    ...state,
    revision: state.revision + 1,
    ...withMember(state, member),
    round: {
      ...state.round,
      slots: state.round.slots.map((current) =>
        current.commandId === slot.commandId ? { ...current, ...retry, runId: null } : current,
      ),
    },
    outbox: [
      ...state.outbox,
      {
        type: "message.dispatch",
        ...retry,
        threadId: slot.threadId,
        senderThreadId: state.threadId,
        createdBy: "system",
        creationSource: "server",
        attachments: prompt.attachments,
        modelSelection: member.selection,
        dispatchMode: { type: "start_immediately" },
        text: prompt.text,
      },
    ],
  };
}

/**
 * Advance a started Color slot whose run ended terminally to its next fallback candidate
 * under fresh identities, re-enqueueing the slot's original round prompt for dispatch.
 */
export function fallBackStartedSlot(
  state: SpectrumState,
  commandId: CommandId,
  prompt: Prompt,
): SpectrumState | null {
  const slot = startedSlot(state, commandId);
  if (state.round === null || slot === undefined) return null;
  const advanced = advanceParticipant(state, slot.threadId);
  if (advanced === null) return null;
  return askAgain({ ...state, round: state.round }, slot, advanced.member, "fallback", prompt);
}

/** Asks a started slot again on its own candidate; the caller plans the new, whole prompt. */
export function restartSlot(
  state: SpectrumState,
  commandId: CommandId,
): { readonly state: SpectrumState; readonly commandId: CommandId } | null {
  const slot = startedSlot(state, commandId);
  if (state.round === null || slot === undefined) return null;
  const member = undelivered(memberOf(state, slot.threadId)!);
  return {
    state: askAgain({ ...state, round: state.round }, slot, member, "whole", {
      text: "",
      attachments: [],
    }),
    commandId: CommandId.make(`${slot.commandId}:whole`),
  };
}

/** Bind a persisted request, not whichever run happens to be latest in the child. */
export function bindRun(
  round: SpectrumRound,
  input: {
    readonly generation: number;
    readonly commandId: CommandId;
    readonly run: OrchestrationV2Run;
  },
): SpectrumRound {
  if (input.generation !== round.generation) return round;
  const index = round.slots.findIndex(
    (slot) =>
      slot.commandId === input.commandId &&
      slot.threadId === input.run.threadId &&
      slot.messageId === input.run.userMessageId &&
      slot.runId === null,
  );
  if (index === -1) return round;
  return {
    ...round,
    slots: round.slots.map((slot, i) => (i === index ? { ...slot, runId: input.run.id } : slot)),
  };
}

/**
 * Exclude only assistant messages positively identified as `phase: "commentary"` on their
 * run-scoped `assistant_message` turn item. Fall back to all assistant messages if every
 * message in the run was commentary, so a reply is never dropped or turned into `missing-reply`.
 */
function selectReplyMessages(
  run: OrchestrationV2Run,
  messages: ReadonlyArray<OrchestrationV2ConversationMessage>,
  turnItems: ReadonlyArray<OrchestrationV2TurnItem> | undefined,
): ReadonlyArray<OrchestrationV2ConversationMessage> {
  if (turnItems === undefined || turnItems.length === 0) return messages;
  const commentaryByMessageId = new Map<MessageId, boolean>();
  for (const item of turnItems) {
    if (
      item.type !== "assistant_message" ||
      item.threadId !== run.threadId ||
      item.runId !== run.id
    ) {
      continue;
    }
    const isCommentary = item.phase === "commentary";
    const existing = commentaryByMessageId.get(item.messageId);
    commentaryByMessageId.set(
      item.messageId,
      existing === undefined ? isCommentary : existing && isCommentary,
    );
  }
  const substantive = messages.filter((message) => commentaryByMessageId.get(message.id) !== true);
  return substantive.length > 0 ? substantive : messages;
}

/** Caller supplies full run-scoped records, with source order retained by the read. */
export function acceptReply(
  round: SpectrumRound,
  input: {
    readonly generation: number;
    readonly run: OrchestrationV2Run;
    readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
    readonly turnItems?: ReadonlyArray<OrchestrationV2TurnItem>;
  },
):
  | { readonly type: "ignored" | "waiting" }
  | { readonly type: "failed"; readonly reason: "run-ended" | "missing-reply" }
  | {
      readonly type: "accepted";
      readonly round: SpectrumRound;
      readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
    } {
  if (input.generation !== round.generation) return { type: "ignored" };
  const index = round.slots.findIndex(
    (slot) =>
      slot.threadId === input.run.threadId && slot.runId === input.run.id && slot.replyIds === null,
  );
  if (index === -1) return { type: "ignored" };
  const outcome = runOutcome(input.run);
  if (["failed", "interrupted", "cancelled", "rolled_back"].includes(outcome)) {
    return { type: "failed", reason: "run-ended" };
  }
  if (outcome !== "completed") return { type: "waiting" };
  const messages = input.messages.filter(
    (message) =>
      message.threadId === input.run.threadId &&
      message.runId === input.run.id &&
      message.role === "assistant",
  );
  if (messages.some((message) => message.streaming)) return { type: "waiting" };
  if (messages.length === 0) return { type: "failed", reason: "missing-reply" };
  const selected = selectReplyMessages(input.run, messages, input.turnItems);
  return {
    type: "accepted",
    round: {
      ...round,
      slots: round.slots.map((slot, i) =>
        i === index ? { ...slot, replyIds: selected.map((message) => message.id) } : slot,
      ),
    },
    messages: selected,
  };
}
