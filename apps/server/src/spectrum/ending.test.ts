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
const said = ["[Blue]\nround 0 from Blue", "[Red]\nround 0 from Red", "[Blue]\nround 1 from Blue"];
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
    expect(endingReport(state, ending, said)).toBe(expected);
  });

  it("keeps the newest whole entries that fit the caller's input limit", () => {
    const big = (label: string) => `[${label}]\n${label[0]!.repeat(50_000)}`;
    const text = endingReport(state, { type: "completed" }, [
      big("Blue"),
      big("Red"),
      big("White"),
    ]);
    expect(text.length).toBeLessThanOrEqual(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
    expect(text).toContain(big("White"));
    expect(text).toContain(big("Red"));
    expect(text).not.toContain("[Blue]");
    expect(text).toContain("1 transcript entry is left out");
  });

  it("keeps every entry, White's synthesis included, when the whole report fits", () => {
    const short = Array.from({ length: 6 }, (_, index) => `[${index % 2 ? "B" : "A"}]\nx`);
    const white = `[White]\n${"w".repeat(119_890)}`;
    const text = endingReport(state, { type: "completed" }, [...short, white]);
    expect(text).toBe(["Spectrum completed.", ...short, white].join("\n\n"));
    expect(text.length).toBeLessThanOrEqual(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
  });

  it("leaves out an entry too long to fit without dropping the older ones", () => {
    const huge = `[Green]\n${"g".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS)}`;
    const text = endingReport(state, { type: "failed", cause: tooLong, round: round(1, "relay") }, [
      said[0]!,
      said[1]!,
      huge,
    ]);
    expect(text).toContain(said[0]!);
    expect(text).toContain(said[1]!);
    expect(text).not.toContain("[Green]");
    expect(text).toContain("1 transcript entry is left out");
  });
});
