import { MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type ChatFileAttachment,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
} from "@t3tools/contracts/chatAttachment";
import type { OrchestrationV2ConversationMessage } from "@t3tools/contracts/orchestrationV2";

import { createDeterministicAttachmentId, resolveAttachmentPath } from "../attachmentStore.ts";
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
  const previous = new Map(state.round?.slots.map((slot) => [replyEntryId(slot), slot.threadId]));
  return round.slots.map((slot) => {
    const participant = memberOf(state, slot.threadId)!;
    const free = state.mode === "free";
    const relay = round.phase === "relay";
    const entries = free
      ? transcript
      : transcript.filter(
          (entry) => previous.has(entry.id) && (!relay || previous.get(entry.id) !== slot.threadId),
        );
    const parts = entries.map((entry) => entry.text);
    const files: Spill[] = [];
    const prompt = `Question:\n${state.question}`;
    const render = () => {
      const discussion = parts.join("\n\n");
      const join = (...sections: string[]) =>
        [relay ? "" : participant.instructions, ...sections].filter(Boolean).join("\n\n");
      if (free)
        return join(
          round.phase === "free"
            ? "Respond to the discussion and improve the answer."
            : whiteInstruction(state, round.phase),
          prompt,
          discussion ? `Discussion:\n${discussion}` : "",
        );
      if (round.phase === "independent")
        return join("Answer independently before reading other Colors.", prompt, user);
      if (relay)
        return join(
          "Respond to the other Colors' latest answers and improve your answer.",
          `The other Colors' latest answers:\n${discussion}`,
          user,
        );
      return join(
        "Synthesize the council's final answer. Preserve any unresolved minority dissent, attributed by Color label.",
        prompt,
        fromUser(transcript.filter((entry) => entry.role === "user").map((entry) => entry.id)),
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
    return { slot, label: participant.label, text, files };
  });
}

export const oversizedInput = (inputs: ReturnType<typeof roundInputs>) =>
  inputs.find((input) => exceedsLimit(input.text, input.files));
