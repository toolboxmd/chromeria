import { CommandId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "vite-plus/test";

import { questionEntryId, replyEntryId, roundInputs } from "./roundInput.ts";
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
  roundInputs(state, round, messages, "/attachments").find((input) => input.label === label)!.text;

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
        "Preserve any unresolved minority dissent, attributed by Color label.",
        base.question,
        followUp.text,
        "round 3 answer from Blue",
        "round 3 answer from Red",
        "round 3 answer from Green",
      ],
      lacks: ["round 2 answer", "round 1 answer", "round 0 answer"],
    },
    {
      row: "White's first gate, with rounds left",
      text: () => inputFor(before(2), { ...roundAt(2, "synthesis", false), relays: 1 }, "Red"),
      contains: ["reply round 1 of at most 3", "CONTINUE:", base.question, "round 1 answer"],
      lacks: ["round 0 answer"],
    },
    {
      // Red is both a Color and White, as in councils saved before White had its own member.
      row: "continued relay, to the Color that acts as White",
      text: () =>
        inputFor(
          before(2, {
            transcript: [...before(2).transcript, reply(2, "Red").id],
            round: {
              ...roundAt(2, "synthesis", true),
              answers: roundAt(1, "relay", true).slots,
              continued: true,
            },
          }),
          { ...roundAt(3, "relay", false), relays: 2 },
          "Red",
        ),
      contains: [
        "White's questions:\n[Red]\nround 2 answer from Red",
        "round 1 answer from Blue",
        "round 1 answer from Green",
      ],
      lacks: ["round 1 answer from Red"],
    },
    {
      row: "White's re-ask at the limit",
      text: () =>
        inputFor(
          before(2, {
            limit: 1,
            transcript: [...before(2).transcript, followUp.id],
            round: {
              ...roundAt(2, "synthesis", true),
              relays: 1,
              whiteSeen: before(2).transcript.length,
              continued: true,
            },
          }),
          { ...roundAt(3, "synthesis", false), relays: 1, reask: true },
          "Red",
        ),
      contains: ["limit", "final answer", "without CONTINUE:", followUp.text],
      lacks: ["round 1 answer", base.question],
    },
    {
      row: "White's free-mode closing summary",
      text: () =>
        inputFor(
          before(1, { mode: "free" }),
          {
            generation: 0,
            step: 1,
            phase: "summary",
            slots: [
              {
                threadId: colors[1]!.threadId,
                commandId: CommandId.make("s:1:Red:start"),
                messageId: MessageId.make("s:1:Red:input"),
                runId: null,
                replyIds: null,
              },
            ],
          },
          "Red",
        ),
      contains: [
        "Write White's closing summary of it. Preserve any unresolved minority dissent, attributed by Color label.",
        base.question,
      ],
      lacks: ["Question:"],
    },
  ])("$row", ({ text, contains, lacks }) => {
    const input = text();
    for (const part of contains) expect(input).toContain(part);
    for (const part of lacks) expect(input).not.toContain(part);
    expect(input.length).toBeLessThan(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
  });

  it("spills the largest reply first, preserving the smaller reply and both ends of the largest", () => {
    const body = "start" + "x".repeat(90_000) + "end";
    const red = { ...reply(0, "Red"), text: "[Red]\n" + "r".repeat(40_000) };
    const green = { ...reply(0, "Green"), text: "[Green]\n" + body };
    const [blue, , owner] = roundInputs(
      before(1),
      roundAt(1, "relay", false),
      [red, green],
      "/attachments",
    );
    expect(blue!.files.map((file) => file.content)).toEqual([body]);
    for (const part of [
      red.text,
      "Green",
      "start",
      "end",
      green.id,
      base.threadId,
      blue!.files[0]!.attachment.name,
    ])
      expect(blue!.text).toContain(part);
    expect(owner!.files).toEqual([]);
    expect(owner!.text).toBe(
      "Respond to the other Colors' latest answers and improve your answer.\n\nThe other Colors' latest answers:\n" +
        red.text,
    );
  });

  it("bundles older free discussion in order and leaves recent answers inline", () => {
    const older = [question, { ...reply(0, "Blue"), text: "[Blue]\n" + "b".repeat(130_000) }];
    const latest = reply(0, "Red");
    const [plan] = roundInputs(
      before(1, { mode: "free" }),
      roundAt(1, "free", false),
      [...older, latest],
      "/attachments",
    );
    expect(plan!.files.map((file) => file.content)).toEqual([
      older.map((entry) => entry.text).join("\n\n"),
    ]);
    expect(plan!.text).toContain(latest.text);
    expect(plan!.text.length).toBeLessThan(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
  });
});
