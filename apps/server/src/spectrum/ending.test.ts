import {
  CommandId,
  MessageId,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  ThreadId,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { endingReport, inputTooLongCause, type SpectrumEnding } from "./ending.ts";
import type { SpectrumRound } from "./state.ts";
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
const state = makeState({ limit: 3 });
const entries = (texts: ReadonlyArray<string>) =>
  texts.map((text, index) => ({ id: `entry:${index}`, text }));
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

  it("bounds a cause that echoes oversized input", () => {
    const cause = `White's start was refused: Unknown option ${"o".repeat(L)}`;
    const text = endingReport(
      state,
      { type: "failed", cause, round: round(1, "relay") },
      entries(said),
    );
    expect(text.length).toBeLessThanOrEqual(L);
    expect(text).toContain("White's start was refused: Unknown option ooo");
    for (const entry of said) expect(text).toContain(entry);
  });
});
