import {
  MessageId,
  type OrchestrationV2ConversationMessage,
  type ThreadId,
} from "@t3tools/contracts";

import { providerPromptExceedsInputLimit } from "../scheduledTaskChecks/runPrompt.ts";
import { whiteInstruction } from "./freeMode.ts";
import { memberOf, type SpectrumRound, type SpectrumSlot, type SpectrumState } from "./state.ts";

/** The transcript entry the question is appended under. */
export const questionEntryId = (threadId: ThreadId) =>
  MessageId.make(`spectrum:${threadId}:question`);

/** The transcript entry a slot's accepted reply is appended under. */
export const replyEntryId = (slot: Pick<SpectrumSlot, "commandId">) =>
  MessageId.make(`${slot.commandId}:reply`);

type Entry = Pick<OrchestrationV2ConversationMessage, "id" | "text" | "role">;

/**
 * Each slot's input, planned while `state.round` is still the previous round. A Color's thread
 * holds its earlier turns (a provider switch hands them over), so a relay input carries only the
 * other Colors' previous replies and new user messages. White gets the question, every user
 * message and each latest answer.
 */
export function roundInputs(
  state: SpectrumState,
  round: SpectrumRound,
  messages: ReadonlyArray<Entry>,
): ReadonlyArray<{ readonly slot: SpectrumSlot; readonly label: string; readonly text: string }> {
  const byId = new Map(messages.map((message) => [message.id, message]));
  const transcript = state.transcript.flatMap((id) => {
    const message = byId.get(id);
    return message === undefined ? [] : [message];
  });
  const pick = (ids: ReadonlySet<string>) =>
    transcript
      .filter((message) => ids.has(message.id))
      .map((message) => message.text)
      .join("\n\n");
  const question = questionEntryId(state.threadId);
  const fromUser = (ids: ReadonlyArray<string>) => {
    const text = pick(new Set(ids.filter((id) => id !== question)));
    return text.length === 0 ? "" : `Messages from the user:\n${text}`;
  };
  const user = fromUser(state.inbox);
  const previous = state.round?.slots ?? [];
  return round.slots.map((slot) => {
    const participant = memberOf(state, slot.threadId)!;
    const sections = (() => {
      if (state.mode === "free") {
        const discussion = transcript.map((message) => message.text).join("\n\n");
        return [
          round.phase === "free"
            ? "Respond to the discussion and improve the answer."
            : whiteInstruction(state, round.phase),
          `Question:\n${state.question}`,
          discussion.length === 0 ? "" : `Discussion:\n${discussion}`,
        ];
      }
      if (round.phase === "independent")
        return [
          "Answer independently before reading other Colors.",
          `Question:\n${state.question}`,
          user,
        ];
      const replies = (others: boolean) =>
        pick(
          new Set(
            previous
              .filter((reply) => !others || reply.threadId !== slot.threadId)
              .map(replyEntryId),
          ),
        );
      if (round.phase === "synthesis")
        return [
          "Synthesize the council's final answer.",
          `Question:\n${state.question}`,
          // A separate White never saw the follow-ups that reopened later cycles.
          fromUser(
            transcript.filter((message) => message.role === "user").map((message) => message.id),
          ),
          `Each Color's latest answer:\n${replies(false)}`,
        ];
      return [
        "Respond to the other Colors' latest answers and improve your answer.",
        `The other Colors' latest answers:\n${replies(true)}`,
        user,
      ];
    })();
    return {
      slot,
      label: participant.label,
      // A relay goes to a thread that already holds the Color's instructions.
      text: [
        state.mode === "council" && round.phase === "relay" ? "" : (participant.instructions ?? ""),
        ...sections,
      ]
        .filter(Boolean)
        .join("\n\n"),
    };
  });
}

/** The first input the provider-turn start guard would refuse, so it is never dispatched. */
export const oversizedInput = (inputs: ReturnType<typeof roundInputs>) =>
  inputs.find((input) => providerPromptExceedsInputLimit({ text: input.text }));
