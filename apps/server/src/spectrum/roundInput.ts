import { MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type ChatFileAttachment,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
} from "@t3tools/contracts/chatAttachment";
import type { OrchestrationV2ConversationMessage } from "@t3tools/contracts/orchestrationV2";

import { createDeterministicAttachmentId, resolveAttachmentPath } from "../attachmentStore.ts";
import { providerPromptExceedsInputLimit } from "../scheduledTaskChecks/runPrompt.ts";
import { relaysOf, whiteMayContinue } from "./barrier.ts";
import { whiteInstruction } from "./freeMode.ts";
import { memberOf, type SpectrumRound, type SpectrumSlot, type SpectrumState } from "./state.ts";

/** The transcript entry the question is appended under. */
export const questionEntryId = (threadId: ThreadId) =>
  MessageId.make(`spectrum:${threadId}:question`);

export const questionText = (state: Pick<SpectrumState, "question">) => `[User]\n${state.question}`;

/** The transcript entry a slot's accepted reply is appended under. */
export const replyEntryId = (slot: Pick<SpectrumSlot, "commandId">) =>
  MessageId.make(`${slot.commandId}:reply`);

type Entry = Pick<OrchestrationV2ConversationMessage, "id" | "text" | "role">;

type Spill = { attachment: ChatFileAttachment; path: string; content: string };

function excerpt(file: Spill, threadId: ThreadId, itemId: MessageId) {
  const { attachment, content } = file;
  return [
    `Full text attached as ${attachment.name} (${attachment.sizeBytes} bytes). If you cannot read files, proceed with this excerpt.`,
    `Spectrum transcript: threadId=${threadId}, itemId=${itemId}`,
    file.path,
    content.slice(0, 512),
    "…",
    content.slice(-512),
  ].join("\n");
}

// Providers append the saved path after the input guard has checked the authored text.
const exceedsLimit = (text: string, files: ReadonlyArray<Spill>) =>
  providerPromptExceedsInputLimit({
    text:
      text +
      files
        .map(
          ({ attachment, path }) => `\n\n[Attached file "${attachment.name}" is saved at: ${path}]`,
        )
        .join(""),
  });

/** White's council prompt: synthesize, or before the last relay round, ask for one more. */
function councilInstruction(state: SpectrumState, round: SpectrumRound): string {
  const synthesize =
    "Synthesize the council's final answer. Preserve any unresolved minority dissent, attributed by Color label.";
  if (round.reask === true && whiteMayContinue(state, round))
    return `Your reply began with CONTINUE: but asked nothing. Either begin your reply with CONTINUE: and then ask the Colors the specific open questions, or write the final answer now, without CONTINUE:. ${synthesize}`;
  if (round.reask === true)
    return `The reply round limit is reached, so your request for another round was refused. Write the final answer now, without CONTINUE:. ${synthesize}`;
  if (!whiteMayContinue(state, round))
    return state.round?.whiteSeen === undefined
      ? synthesize
      : `That was the last reply round, so you can no longer ask for another. ${synthesize}`;
  return [
    `The council has finished reply round ${relaysOf(round)} of at most ${state.limit}. Decide whether its answers are ready to synthesize.`,
    `If the Colors agree, or only minor or clear dissent remains, reply with the final answer itself. ${synthesize}`,
    "If a material dispute or a missing check remains that another reply round could settle, begin your reply with CONTINUE: and nothing before it, then ask the Colors the specific open questions. Do not write a synthesis in that reply.",
  ].join("\n");
}

/**
 * Each slot's input, planned while `state.round` is still the previous round. Members' threads keep
 * their earlier turns (a provider switch hands them over), so later turns carry only what is new.
 * In free mode that is every entry past the member's `delivered` cursor; without one, all of them.
 */
export function roundInputs(
  state: SpectrumState,
  round: SpectrumRound,
  messages: ReadonlyArray<Entry>,
  attachmentsDir: string,
) {
  const byId = new Map(messages.map((message) => [message.id, message]));
  const transcript = state.transcript.flatMap((id) => {
    const message = byId.get(id);
    return message === undefined ? [] : [message];
  });
  const question = questionEntryId(state.threadId);
  const fromUser = (ids: ReadonlyArray<string>) => {
    const wanted = new Set(ids.filter((id) => id !== question));
    const text = transcript
      .filter((entry) => wanted.has(entry.id))
      .map((entry) => entry.text)
      .join("\n\n");
    return text.length === 0 ? "" : `Messages from the user:\n${text}`;
  };
  const user = fromUser(state.inbox);
  // After White asks for another round, the Colors read its questions and the answers it read.
  const previous = new Map(
    [...(state.round?.answers ?? []), ...(state.round?.slots ?? [])].map((slot) => [
      replyEntryId(slot),
      slot.threadId,
    ]),
  );
  const questionsId = state.round?.continued ? replyEntryId(state.round.slots[0]!) : null;
  const whiteSeen = state.round?.whiteSeen;
  const userEntries = (from: number) =>
    fromUser(state.transcript.slice(from).filter((id) => byId.get(id)?.role === "user"));
  return round.slots.map((slot) => {
    const participant = memberOf(state, slot.threadId)!;
    const free = state.mode === "free";
    const relay = round.phase === "relay";
    const delivered = free ? participant.delivered : undefined;
    const covers = { from: delivered?.entries ?? 0, to: state.transcript.length };
    const unseen = new Set(state.transcript.slice(covers.from));
    const entries = free
      ? transcript.filter((entry) => unseen.has(entry.id) && entry.id !== delivered?.reply)
      : transcript.filter(
          (entry) =>
            previous.has(entry.id) &&
            // A Color that also acts as White still needs the questions it wrote as White.
            (!relay || entry.id === questionsId || previous.get(entry.id) !== slot.threadId),
        );
    const parts = entries.map((entry) => entry.text);
    const files: Spill[] = [];
    const prompt = `Question:\n${state.question}`;
    const render = () => {
      const asked = relay ? entries.findIndex((entry) => entry.id === questionsId) : -1;
      const discussion = parts.filter((_, index) => index !== asked).join("\n\n");
      const join = (...sections: string[]) =>
        [relay || delivered ? "" : participant.instructions, ...sections]
          .filter(Boolean)
          .join("\n\n");
      if (free)
        return join(
          round.phase === "free"
            ? "Respond to the discussion and improve the answer."
            : whiteInstruction(state, round.phase),
          // A round saved before registration opened the transcript with the question may lack it.
          delivered || state.transcript.includes(question) ? "" : prompt,
          discussion
            ? `${delivered ? "New discussion entries" : "Discussion"}:\n${discussion}`
            : "",
        );
      if (round.phase === "independent")
        return join("Answer independently before reading other Colors.", prompt, user);
      if (relay)
        return join(
          asked === -1
            ? "Respond to the other Colors' latest answers and improve your answer."
            : "White read the latest answers and asks for another round. Answer White's questions first, then respond to the other Colors' latest answers and improve your answer.",
          asked === -1 ? "" : `White's questions:\n${parts[asked]}`,
          `The other Colors' latest answers:\n${discussion}`,
          user,
        );
      if (round.reask === true)
        return [councilInstruction(state, round), userEntries(whiteSeen ?? 0)]
          .filter(Boolean)
          .join("\n\n");
      if (whiteSeen !== undefined)
        return [
          councilInstruction(state, round),
          userEntries(whiteSeen),
          `Each Color's new answer:\n${discussion}`,
        ]
          .filter(Boolean)
          .join("\n\n");
      return join(
        councilInstruction(state, round),
        prompt,
        userEntries(0),
        `Each Color's latest answer:\n${discussion}`,
      );
    };
    let text = render();
    const spill = (index: number, content: string, speaker: string) => {
      const itemId = entries[index]!.id;
      const id = createDeterministicAttachmentId(
        slot.threadId,
        `${slot.messageId}:${itemId}`,
        ".md",
      )!;
      const attachment: ChatFileAttachment = {
        type: "file",
        id,
        name: `spectrum-${index + 1}.md`,
        mimeType: "text/markdown",
        sizeBytes: Buffer.byteLength(content),
        source: { _tag: "pasted-text" },
      };
      const path = resolveAttachmentPath({ attachmentsDir, attachment })!;
      const file = { attachment, path, content };
      files.push(file);
      return `[${speaker}]\n${excerpt(file, state.threadId, itemId)}`;
    };
    if (providerPromptExceedsInputLimit({ text })) {
      if (free && parts.length) {
        // Start with the excess, then include older entries until the excerpt and path fit too.
        let remaining = text.length;
        let count = 0;
        do {
          remaining -= parts[count++]!.length + 2;
        } while (count < parts.length && remaining > PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
        let older = parts.splice(0, count).join("\n\n");
        while (true) {
          files.length = 0;
          parts.unshift(spill(0, older, "Earlier discussion"));
          text = render();
          if (parts.length === 1 || !exceedsLimit(text, files)) break;
          parts.shift();
          older += "\n\n" + parts.shift()!;
        }
      } else if (relay || round.phase === "synthesis") {
        const largest = entries
          .map((entry, index) => ({ entry, index }))
          .sort((a, b) => b.entry.text.length - a.entry.text.length);
        for (const { entry, index } of largest) {
          const label = memberOf(state, previous.get(entry.id)!)!.label;
          const prefix = `[${label}]\n`;
          const body = entry.text.startsWith(prefix) ? entry.text.slice(prefix.length) : entry.text;
          if (body.length <= 1024) continue;
          parts[index] = spill(index, body, label);
          text = render();
          if (!exceedsLimit(text, files)) break;
        }
      }
    }
    return { slot: free ? { ...slot, covers } : slot, label: participant.label, text, files };
  });
}

export const oversizedInput = (inputs: ReturnType<typeof roundInputs>) =>
  inputs.find((input) => exceedsLimit(input.text, input.files));
