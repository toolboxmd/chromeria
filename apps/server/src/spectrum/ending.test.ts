import { CommandId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import { describe, expect, it } from "vite-plus/test";

import { providerPromptExceedsInputLimit } from "../scheduledTaskChecks/runPrompt.ts";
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

const completedHeader = (threadId: SpectrumState["threadId"]) =>
  `Spectrum completed. Full Spectrum transcript: t3_thread_read with threadId "${threadId}".`;
const whiteSynthesis = "[White]\nfinal synthesis from White";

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
  ])("$row", ({ ending, expected }) => {
    expect(endingReport(state, ending, entries(said))).toBe(expected);
  });

  it("completed council returns only White's final synthesis and a Spectrum thread pointer", () => {
    const text = endingReport(state, { type: "completed" }, entries([...said, whiteSynthesis]));
    expect(text).toBe(`${completedHeader(state.threadId)}\n\n${whiteSynthesis}`);
    expect(text).not.toContain("round 0 from Blue");
    expect(text).not.toContain("round 0 from Red");
    expect(text).not.toContain("round 1 from Blue");
  });

  it("completed council with legacy moderator Color returns only its final synthesis entry", () => {
    const synthesisSlot = {
      threadId: ThreadId.make("red"),
      commandId: CommandId.make("spectrum:test:0:0:3:red:start"),
      messageId: MessageId.make("s:3:input"),
      runId: null,
      replyIds: [MessageId.make("r:3")],
    };
    const legacy: SpectrumState = {
      ...colors,
      moderator: 1,
      round: { generation: 0, step: 3, phase: "synthesis", slots: [synthesisSlot] },
    };
    const all = [
      ...entriesFor(legacy, said),
      { id: `${synthesisSlot.commandId}:reply`, text: "[Red]\nfinal synthesis by Red" },
    ];
    const text = endingReport(legacy, { type: "completed" }, all);
    expect(text).toBe(`${completedHeader(legacy.threadId)}\n\n[Red]\nfinal synthesis by Red`);
    expect(text).not.toContain("round 0 from Red");
    expect(text).not.toContain("round 0 from Blue");
  });

  it("completed free mode returns only White's closing summary and omits earlier moderation", () => {
    const summarySlot = {
      threadId: ThreadId.make("white"),
      commandId: CommandId.make("spectrum:test:0:0:4:white:start"),
      messageId: MessageId.make("s:4:input"),
      runId: null,
      replyIds: [MessageId.make("r:4")],
    };
    const freeState: SpectrumState = {
      ...state,
      mode: "free",
      round: { generation: 0, step: 4, phase: "summary", slots: [summarySlot] },
    };
    const all = [
      ...entriesFor(freeState, [
        "[Blue]\nBlue opens.",
        "[Red]\nRed responds.",
        "[White]\nRed, go deeper.",
      ]),
      { id: `${summarySlot.commandId}:reply`, text: "[White]\nClosing summary with dissent." },
    ];
    const text = endingReport(freeState, { type: "completed" }, all);
    expect(text).toBe(
      `${completedHeader(freeState.threadId)}\n\n[White]\nClosing summary with dissent.`,
    );
    expect(text).not.toContain("Blue opens.");
    expect(text).not.toContain("Red, go deeper.");
  });

  it("completed council cuts an oversized White synthesis to fit while keeping the thread pointer", () => {
    const text = endingReport(
      state,
      { type: "completed" },
      entries([...said, `[White]\n${"W".repeat(L)}`]),
    );
    expect(text.length).toBeLessThanOrEqual(L);
    expect(providerPromptExceedsInputLimit({ text })).toBe(false);
    expect(text).toContain(completedHeader(state.threadId));
    expect(text).toContain("[Cut to fit this report.]");
    expect(text).not.toContain("round 0 from Blue");
  });

  it("completed council keeps a 513-char legacy threadId pointer alongside White's synthesis", () => {
    const longAsciiId = ThreadId.make(`spectrum:caller:${"a".repeat(513)}`);
    const longState: SpectrumState = { ...state, threadId: longAsciiId };
    const text = endingReport(longState, { type: "completed" }, entries([...said, whiteSynthesis]));
    expect(text).toBe(`${completedHeader(longAsciiId)}\n\n${whiteSynthesis}`);
    expect(providerPromptExceedsInputLimit({ text })).toBe(false);
    expect(text).toContain(longAsciiId);
    expect(text).toContain(whiteSynthesis);
    expect(text).not.toContain("round 0 from Blue");
  });

  it("completed council with a synthetic massive legacy threadId still fits and preserves White's synthesis", () => {
    for (const hugeThreadId of [
      ThreadId.make(`spectrum:caller:${encodeURIComponent("字".repeat(7_000))}`),
      ThreadId.make(`spectrum:caller:${"a".repeat(130_000)}`),
    ]) {
      const hugeState: SpectrumState = { ...state, threadId: hugeThreadId };
      const text = endingReport(
        hugeState,
        { type: "completed" },
        entries([...said, whiteSynthesis]),
      );
      expect(text.length).toBeLessThanOrEqual(L);
      expect(providerPromptExceedsInputLimit({ text })).toBe(false);
      expect(text).toContain(whiteSynthesis);
      expect(text).toContain("start_spectrum");
      expect(text).toContain("task_status");
      expect(text).not.toContain(hugeThreadId);
      expect(text).not.toContain("round 0 from Blue");
    }
  });

  it("free mode ending without White's summary retains the partial transcript fallback", () => {
    const freeState: SpectrumState = { ...state, mode: "free" };
    const text = endingReport(
      freeState,
      { type: "failed", cause: "White's run failed", round: round(2, "summary") },
      entries(["[Blue]\nBlue opens.", "[Red]\nRed responds."]),
    );
    expect(text).toBe(
      "Spectrum ended without White's summary: White's run failed.\n\n[Blue]\nBlue opens.\n\n[Red]\nRed responds.",
    );
  });

  const fill = (label: string, size: number) => `[${label}]\n${label[0]!.repeat(size)}`;
  it.each([
    {
      row: "a failed report that fits is sent whole",
      ending: { type: "failed", cause: tooLong, round: round(2, "relay") } as const,
      said: [
        ...Array.from({ length: 6 }, (_, i) => `[${i % 2 ? "B" : "A"}]\nx`),
        fill("White", 119_700),
      ],
      present: ["[A]\nx", "[B]\nx", fill("White", 119_700)],
      absent: ["left out"],
    },
    {
      row: "earlier entries go first; each member's latest stays whole",
      ending: { type: "failed", cause: tooLong, round: round(2, "relay") } as const,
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
      fill("Red", 58_700),
      fill("Blue", 30_000),
      fill("Red", 30_000),
      fill("White", 1_000),
    ];
    const text = endingReport(
      state,
      { type: "failed", cause: tooLong, round: round(2, "relay") },
      entries(texts),
    );
    expect(text.length).toBeLessThanOrEqual(L);
    expect(text).toContain(`${fill("Red", 58_700)}\n\n`);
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
    const header = `Spectrum could not finish: ${tooLong}. What the completed rounds said follows.`;
    const kept = [
      fill("Blue", 20_000),
      fill("Red", 20_000),
      fill("Blue", 20_000),
      fill("Red", 20_000),
      fill("White", 1_000),
    ];
    const notice =
      "(1 transcript entry is left out and 0 cut to fit this report; the Spectrum thread keeps them all whole.)";
    const rest = [header, notice, ...kept].join("\n\n").length + 2;
    const red = fill("Red", L - rest - "[Red]\n".length);
    const text = endingReport(
      state,
      { type: "failed", cause: tooLong, round: round(2, "relay") },
      entries([fill("Blue", 200), red, ...kept]),
    );
    expect(text).toBe([header, notice, red, ...kept].join("\n\n"));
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
