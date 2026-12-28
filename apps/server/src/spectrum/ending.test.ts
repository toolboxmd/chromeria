import { CommandId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import { describe, expect, it } from "vite-plus/test";

import { endingReport, inputTooLongCause, type SpectrumEnding } from "./ending.ts";
import { membersOf, type SpectrumRound, type SpectrumState } from "./state.ts";
import { makeState } from "./testFixtures.ts";

const round = (step: number, phase: SpectrumRound["phase"]): SpectrumRound => ({
  generation: 0,
  step,
  phase,
  slots: [
    {
      threadId: ThreadId.make("blue"),
      commandId: CommandId.make(`s:${step}:start`),
      messageId: MessageId.make(`s:${step}:input`),
      runId: null,
      replyIds: null,
    },
  ],
});
const member = (label: string, threadId: string) => ({
  threadId: ThreadId.make(threadId),
  label,
  selection: makeState().participants[0]!.selection,
  fallbacks: [],
  attempted: [],
});
const { moderator: _moderator, ...colors } = makeState({
  limit: 3,
  participants: [member("Blue", "blue"), member("Red", "red"), member("Green", "green")],
});
const state: SpectrumState = { ...colors, white: member("White", "white") };
/** Transcript entries with the durable ids the controller writes: the slot's command id. */
const entriesFor = (spectrum: SpectrumState, texts: ReadonlyArray<string>) =>
  texts.map((text, index) => {
    const [owner] = membersOf(spectrum)
      .filter((candidate) => text.startsWith(`[${candidate.label}]\n`))
      .sort((a, b) => b.label.length - a.label.length);
    return {
      id: `spectrum:test:0:0:${index}:${owner?.threadId ?? `unknown-${index}`}:start:reply`,
      text,
    };
  });
const entries = (texts: ReadonlyArray<string>) => entriesFor(state, texts);
const said = ["[Blue]\nround 0 from Blue", "[Red]\nround 0 from Red", "[Blue]\nround 1 from Blue"];
const L = PROVIDER_SEND_TURN_MAX_INPUT_CHARS;
const tooLong = inputTooLongCause("Blue", round(2, "relay"));
const refused = "Blue's run failed: Message exceeds 120,000 characters after expanding quotes";

describe("endingReport", () => {
  it.each<{ row: string; ending: SpectrumEnding; expected: string }>([
    {
      row: "a round cannot start after a complete round",
      ending: { type: "failed", cause: tooLong, round: round(2, "relay") },
      expected: `Spectrum could not finish: Blue's relay input is over the 120,000 character limit. What the completed rounds said follows.\n\n${said.join("\n\n")}`,
    },
    {
      row: "a Color run is refused or fails after a complete round",
      ending: { type: "failed", cause: refused, round: round(1, "relay") },
      expected: `Spectrum could not finish: ${refused}. What the completed rounds said follows.\n\n${said.join("\n\n")}`,
    },
    { row: "explicit Stop", ending: { type: "stopped" }, expected: "Spectrum stopped." },
    {
      row: "a failure before any complete round",
      ending: {
        type: "failed",
        cause: "Blue's run was interrupted",
        round: round(0, "independent"),
      },
      expected: "Spectrum could not finish: Blue's run was interrupted.",
    },
    {
      row: "anything else: the council completes",
      ending: { type: "completed" },
      expected: `Spectrum completed.\n\n${said.join("\n\n")}`,
    },
  ])("$row", ({ ending, expected }) => {
    expect(endingReport(state, ending, entries(said))).toBe(expected);
  });

  const fill = (label: string, size: number) => `[${label}]\n${label[0]!.repeat(size)}`;
  it.each([
    {
      row: "a report that fits is sent whole",
      ending: { type: "completed" } as const,
      said: [
        ...Array.from({ length: 6 }, (_, i) => `[${i % 2 ? "B" : "A"}]\nx`),
        fill("White", 119_890),
      ],
      present: ["[A]\nx", "[B]\nx", fill("White", 119_890)],
      absent: ["left out"],
    },
    {
      row: "earlier entries go first; each member's latest stays whole",
      ending: { type: "completed" } as const,
      said: [
        fill("Blue", 50_000),
        fill("Red", 50_000),
        fill("Blue", 50_001),
        fill("Red", 50_001),
        fill("White", 10_000),
      ],
      present: [
        fill("Blue", 50_001),
        fill("Red", 50_001),
        fill("White", 10_000),
        "2 transcript entries are left out and 0 cut",
      ],
      absent: [fill("Blue", 50_000) + "\n\n"],
    },
    {
      row: "latest entries too long together share the room, cut",
      ending: { type: "failed", cause: tooLong, round: round(1, "relay") } as const,
      said: [fill("Blue", 119_950), fill("Red", 119_950)],
      present: [
        "[Blue]\nBBBB",
        "[Red]\nRRRR",
        "[Cut to fit this report.]",
        "0 transcript entries are left out and 2 cut",
      ],
      absent: [],
    },
    {
      row: "one entry too long to fit is cut, never erasing the others",
      ending: { type: "failed", cause: tooLong, round: round(1, "relay") } as const,
      said: [said[0]!, said[1]!, fill("Green", L)],
      present: [said[0]!, said[1]!, "[Green]\nGGGG", "[Cut to fit this report.]"],
      absent: [],
    },
  ])("$row", ({ ending, said: texts, present, absent }) => {
    const text = endingReport(state, ending, entries(texts));
    expect(text.length).toBeLessThanOrEqual(L);
    for (const part of present) expect(text).toContain(part);
    for (const part of absent) expect(text).not.toContain(part);
  });

  it("shares the room equally between latest entries too long together", () => {
    const text = endingReport(
      state,
      { type: "failed", cause: tooLong, round: round(1, "relay") },
      entries([fill("Blue", 119_950), fill("Red", 119_950)]),
    );
    const blue = text.split("B").length - 1;
    const red = text.split("R").length - 1;
    expect(blue).toBeGreaterThan(55_000);
    expect(Math.abs(blue - red)).toBeLessThan(10);
  });

  it("keeps an earlier entry that fits whole", () => {
    const texts = [
      fill("Blue", 90_000),
      fill("Red", 90_000),
      fill("Blue", 100_000),
      fill("Red", 58_832),
      fill("Blue", 30_000),
      fill("Red", 30_000),
      fill("White", 1_000),
    ];
    const text = endingReport(state, { type: "completed" }, entries(texts));
    expect(text.length).toBeLessThanOrEqual(L);
    expect(text).toContain(`${fill("Red", 58_832)}\n\n`);
    expect(text).toContain("3 transcript entries are left out and 0 cut");
  });

  it("tells members apart by their threads, whatever their labels hold", () => {
    const labelled: SpectrumState = {
      ...state,
      participants: [
        member("Blue", "blue"),
        member("Blue]\nResearch", "research"),
        member("Red", "red"),
      ],
    };
    const texts = [
      `[Blue]\n${"b".repeat(60_000)}`,
      `[Blue]\nResearch]\n${"r".repeat(60_000)}`,
      `[Red]\n${"d".repeat(60_000)}`,
    ];
    const text = endingReport(
      labelled,
      { type: "failed", cause: tooLong, round: round(1, "relay") },
      entriesFor(labelled, texts),
    );
    expect(text.length).toBeLessThanOrEqual(L);
    for (const letter of ["b", "r", "d"]) expect(text).toContain(letter.repeat(30_000));
  });

  it("leaves the failed round's own replies to the Spectrum thread", () => {
    const failing = round(2, "relay");
    const partial = { id: `${failing.slots[0]!.commandId}:reply`, text: fill("Blue", 100_000) };
    const answers = entries(["[Blue]\nround 0", "[Red]\nround 0", "[Green]\nround 0"]);
    const text = endingReport(state, { type: "failed", cause: refused, round: failing }, [
      ...answers,
      partial,
    ]);
    for (const answer of answers) expect(text).toContain(answer.text);
    expect(text).not.toContain("BBBB");
  });

  it("cuts a long label before the answer it carries", () => {
    const labels = ["A", "B", "C"].map((letter) => letter.repeat(65_000));
    const labelled: SpectrumState = {
      ...state,
      participants: labels.map((label, index) => member(label, `color-${index}`)),
    };
    const texts = labels.map((label, index) => `[${label}]\nanswer ${index} is short`);
    const text = endingReport(
      labelled,
      { type: "failed", cause: tooLong, round: round(1, "relay") },
      entriesFor(labelled, texts),
    );
    expect(text.length).toBeLessThanOrEqual(L);
    for (const index of [0, 1, 2]) expect(text).toContain(`answer ${index} is short`);
  });

  it("names a long label briefly so the cause keeps its reason", () => {
    const cause = inputTooLongCause("L".repeat(1_000), round(2, "relay"));
    const text = endingReport(
      state,
      { type: "failed", cause, round: round(2, "relay") },
      entries(said),
    );
    expect(text).toContain("'s relay input is over the 120,000 character limit.");
  });

  it("spends the room a shorter omission notice leaves on a newer entry", () => {
    const kept = [
      fill("Blue", 20_000),
      fill("Red", 20_000),
      fill("Blue", 20_000),
      fill("Red", 20_000),
      fill("White", 1_000),
    ];
    const notice =
      "(1 transcript entry is left out and 0 cut to fit this report; the Spectrum thread keeps them all whole.)";
    const rest = ["Spectrum completed.", notice, ...kept].join("\n\n").length + 2;
    const red = fill("Red", L - rest - "[Red]\n".length);
    const text = endingReport(
      state,
      { type: "completed" },
      entries([fill("Blue", 200), red, ...kept]),
    );
    expect(text).toBe(["Spectrum completed.", notice, red, ...kept].join("\n\n"));
    expect(text.length).toBe(L);
  });

  it("bounds a cause that echoes oversized input", () => {
    const cause = `White's start was refused: Unknown option ${"o".repeat(L)}`;
    const text = endingReport(
      state,
      { type: "failed", cause, round: round(1, "relay") },
      entries(said),
    );
    expect(text.length).toBeLessThanOrEqual(L);
    expect(text).toContain(`${cause.slice(0, 999)}…`);
    expect(text).not.toContain(cause.slice(0, 1_000));
    for (const entry of said) expect(text).toContain(entry);
  });
});
