import { CommandId, MessageId, RunId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";

import { markDelivered, parseModeration } from "./freeMode.ts";
import { makeState } from "./testFixtures.ts";

describe("parseModeration", () => {
  const state = makeState({ mode: "free", limit: 6 });

  it("reads only the last non-empty line as the control line", () => {
    expect(parseModeration(state, "Over to Red.\nNEXT: Red\n \n")).toEqual({
      type: "next",
      participant: 1,
      message: "Over to Red.",
    });
    expect(parseModeration(state, "DONE")).toEqual({ type: "done", message: "" });
    // A control line that is not last is ordinary text.
    expect(parseModeration(state, "NEXT: Red\nThat is all.")).toEqual({ type: "malformed" });
  });

  it("rejects unknown labels and decorated control lines", () => {
    for (const text of ["NEXT: Purple", "NEXT: red", "**DONE**", "Done", "", "NEXT:"])
      expect(parseModeration(state, text)).toEqual({ type: "malformed" });
  });
});

describe("markDelivered", () => {
  const state = makeState({ mode: "free", limit: 6 });
  const blue = state.participants[0]!;
  const old = { entries: 1, reply: MessageId.make("old"), runId: RunId.make("old") };
  const answered = (from: number, summarized: boolean) =>
    markDelivered(
      { ...state, participants: [{ ...blue, delivered: old }, state.participants[1]!] },
      {
        threadId: blue.threadId,
        commandId: CommandId.make("blue:start"),
        messageId: MessageId.make("blue:input"),
        runId: RunId.make("run"),
        replyIds: null,
        covers: { from, to: 5 },
      },
      { reply: MessageId.make("reply"), runId: RunId.make("run"), summarized },
    ).participants[0]!.delivered;

  it("forgets the cursor only when a partial prompt met a session rebuilt from a summary", () => {
    const moved = { entries: 5, reply: "reply", runId: "run" };
    expect(answered(1, false)).toEqual(moved);
    expect(answered(0, true)).toEqual(moved);
    expect(answered(1, true)).toBeUndefined();
  });
});
