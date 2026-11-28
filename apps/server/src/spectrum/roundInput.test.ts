import {
  CommandId,
  MessageId,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { oversizedInput, questionEntryId, replyEntryId, roundInputs } from "./roundInput.ts";
import type { SpectrumRound, SpectrumState } from "./state.ts";
import { makeState } from "./testFixtures.ts";

const selection = { instanceId: ProviderInstanceId.make("codex"), model: "test-model" };
const spare = { instanceId: ProviderInstanceId.make("codex-spare"), model: "test-model" };
const colors = ["Blue", "Red", "Green"].map((label) => ({
  threadId: ThreadId.make(label.toLowerCase()),
  label,
  selection,
  fallbacks: [],
  attempted: [],
}));
const roundAt = (step: number, phase: SpectrumRound["phase"], done: boolean): SpectrumRound => ({
  generation: 0,
  step,
  phase,
  slots: (phase === "synthesis" ? [colors[1]!] : colors).map((color) => ({
    threadId: color.threadId,
    commandId: CommandId.make(`s:${step}:${color.label}:start`),
    messageId: MessageId.make(`s:${step}:${color.label}:input`),
    runId: null,
    replyIds: done ? [] : null,
  })),
});
const base = makeState({ participants: colors, limit: 3, moderator: 1 });
const question = {
  id: questionEntryId(base.threadId),
  role: "user" as const,
  text: `[User]\n${base.question}`,
};
const reply = (step: number, label: string) => ({
  id: replyEntryId(
    roundAt(step, "relay", true).slots.find((slot) => slot.threadId === label.toLowerCase())!,
  ),
  role: "assistant" as const,
  text: `[${label}]\nround ${step} answer from ${label}`,
});
const followUp = {
  id: MessageId.make("user:follow-up"),
  role: "user" as const,
  text: "Consider cost too.",
};
const said = [0, 1, 2, 3].flatMap((step) => colors.map((color) => reply(step, color.label)));
const messages = [question, followUp, ...said];
/** The state as `prepare` sees it: the previous round complete, `next` not yet persisted. */
const before = (step: number, overrides: Partial<SpectrumState> = {}) => ({
  ...base,
  round: step === 0 ? null : roundAt(step - 1, step === 1 ? "independent" : "relay", true),
  transcript: [question.id, ...said.slice(0, step * colors.length).map((entry) => entry.id)],
  inbox: step === 0 ? [question.id] : [],
  ...overrides,
});
const kit = "Use the reviewer kit.";
const withKit = colors.map((color) =>
  color.label === "Blue" ? { ...color, instructions: kit } : color,
);
const inputFor = (state: SpectrumState, round: SpectrumRound, label: string) =>
  roundInputs(state, round, messages).find((input) => input.label === label)!.text;

describe("roundInputs", () => {
  it.each([
    {
      row: "independent round, to a Color",
      text: () =>
        inputFor(before(0, { participants: withKit }), roundAt(0, "independent", false), "Blue"),
      contains: [kit, base.question],
      lacks: ["round 0 answer", "[User]", "Messages from the user"],
    },
    {
      row: "relay round, to a Color whose thread holds its earlier turns",
      text: () =>
        inputFor(
          before(3, {
            participants: withKit,
            transcript: [...before(3).transcript, followUp.id],
            inbox: [followUp.id],
          }),
          roundAt(3, "relay", false),
          "Blue",
        ),
      contains: ["round 2 answer from Red", "round 2 answer from Green", followUp.text],
      lacks: [kit, base.question, "round 2 answer from Blue", "round 1 answer", "round 0 answer"],
    },
    {
      // Its thread's provider-switch handoff carries the earlier turns, within the handoff budget.
      row: "relay round, to a Color that moved to a fallback provider",
      text: () =>
        inputFor(
          before(3, {
            participants: colors.map((color) =>
              color.label === "Blue"
                ? { ...color, selection: spare, attempted: [selection] }
                : color,
            ),
          }),
          roundAt(3, "relay", false),
          "Blue",
        ),
      contains: ["round 2 answer from Red", "round 2 answer from Green"],
      lacks: [base.question, "round 2 answer from Blue", "round 1 answer", "round 0 answer"],
    },
    {
      // The follow-up reopened this cycle; its independent round already cleared the inbox.
      row: "White's synthesis",
      text: () =>
        inputFor(
          before(4, { transcript: [question.id, followUp.id, ...before(4).transcript.slice(1)] }),
          roundAt(4, "synthesis", false),
          "Red",
        ),
      contains: [
        base.question,
        followUp.text,
        "round 3 answer from Blue",
        "round 3 answer from Red",
        "round 3 answer from Green",
      ],
      lacks: ["round 2 answer", "round 1 answer", "round 0 answer"],
    },
  ])("$row", ({ text, contains, lacks }) => {
    const input = text();
    for (const part of contains) expect(input).toContain(part);
    for (const part of lacks) expect(input).not.toContain(part);
    expect(input.length).toBeLessThan(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
  });

  it("any input still over the limit is the one oversizedInput refuses", () => {
    const long = {
      ...said[3 * 3 + 2]!,
      text: `[Green]\n${"g".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS)}`,
    };
    const inputs = roundInputs(
      before(4),
      roundAt(4, "relay", false),
      messages.map((message) => (message.id === long.id ? long : message)),
    );
    expect(oversizedInput(inputs)?.label).toBe("Blue");
    expect(
      oversizedInput(roundInputs(before(4), roundAt(4, "relay", false), messages)),
    ).toBeUndefined();
  });
});
