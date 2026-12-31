import { MessageId, RunId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "vite-plus/test";

import * as Schema from "effect/Schema";
import {
  acceptReply,
  barrierComplete,
  bindRun,
  continueQuestions,
  fallBack,
  nextRound,
  whiteMayContinue,
} from "./barrier.ts";
import { makeAssistantTurnItem, makeMessage, makeRun, makeState } from "./testFixtures.ts";
import { APPEND } from "./testFixtures.ts";
import { SpectrumState, type SpectrumRound } from "./state.ts";

const spare = { instanceId: ProviderInstanceId.make("codex-spare"), model: "test-model" };
/** A Spectrum with a separate White member: White is not one of the Colors. */
function withWhite(overrides: Partial<SpectrumState> = {}): SpectrumState {
  const { moderator: _moderator, ...state } = makeState(overrides);
  return {
    ...state,
    white: {
      threadId: ThreadId.make("white"),
      label: "White",
      selection: { ...spare, model: "judge" },
      fallbacks: [spare],
      attempted: [],
    },
  };
}
const encodeState = Schema.encodeSync(SpectrumState);
const decodeState = Schema.decodeUnknownSync(SpectrumState);

function complete(round: SpectrumRound): SpectrumRound {
  for (const slot of round.slots) {
    const run = makeRun(slot);
    round = bindRun(round, { generation: round.generation, commandId: slot.commandId, run });
    const result = acceptReply(round, {
      generation: round.generation,
      run,
      messages: [makeMessage(run, `Answer from ${slot.threadId}`)],
    });
    expect(result.type).toBe("accepted");
    if (result.type === "accepted") round = result.round;
  }
  return round;
}

describe("Spectrum barriers", () => {
  it("holds council until every Color replies, then relays once before only the moderator", () => {
    let state = makeState();
    let round = nextRound(state)!;
    expect(round.phase).toBe("independent");
    expect(round.slots.map((slot) => slot.threadId)).toEqual(["blue", "red"]);
    expect(nextRound({ ...state, round })).toBeNull();
    const blue = makeRun(round.slots[0]!);
    round = bindRun(round, { generation: 0, commandId: round.slots[0]!.commandId, run: blue });
    const result = acceptReply(round, {
      generation: 0,
      run: blue,
      messages: [makeMessage(blue, "A")],
    });
    expect(result.type).toBe("accepted");
    if (result.type === "accepted") round = result.round;
    expect(barrierComplete(round)).toBe(false);
    expect(nextRound({ ...state, round })).toBeNull();
    // Restart from the partial barrier: the already accepted slot is not required again.
    const redSlot = round.slots[1]!;
    const red = makeRun(redSlot);
    round = bindRun(round, { generation: 0, commandId: redSlot.commandId, run: red });
    const redResult = acceptReply(round, {
      generation: 0,
      run: red,
      messages: [makeMessage(red, "B")],
    });
    if (redResult.type === "accepted") round = redResult.round;
    expect(barrierComplete(round)).toBe(true);
    state = { ...state, round };
    round = nextRound(state)!;
    expect(round).toMatchObject({ phase: "relay", step: 1, relays: 1 });
    expect(round.slots).toHaveLength(2);
    state = { ...state, round: complete(round) };
    round = nextRound(state)!;
    expect(round.phase).toBe("synthesis");
    expect(round.slots.map((slot) => slot.threadId)).toEqual(["red"]);
    expect(nextRound({ ...state, round: complete(round) })).toBeNull();
  });

  it("opens free mode in Color order only after each reply, then White moderates", () => {
    let state = makeState({ mode: "free", limit: 3 });
    for (const color of ["blue", "red"]) {
      const round = nextRound(state)!;
      expect(round.phase).toBe("free");
      expect(round.slots.map((slot) => slot.threadId)).toEqual([color]);
      expect(nextRound({ ...state, round })).toBeNull();
      state = Object.assign({}, state, { round: complete(round) });
    }
    const moderation = nextRound(state)!;
    expect(moderation.phase).toBe("moderation");
    expect(moderation.slots.map((slot) => slot.threadId)).toEqual(["red"]);
  });

  it("does not cross a barrier until its transcript append outbox is consumed", () => {
    const state = makeState();
    const round = complete(nextRound(state)!);
    expect(nextRound({ ...state, round, outbox: [APPEND] })).toBeNull();
    expect(nextRound({ ...state, round, outbox: [] })!.phase).toBe("relay");
    expect(nextRound({ ...state, generation: 1, round })).toBeNull();
  });

  it("refuses a council without relays, and a stored White that is neither a member nor a Color", () => {
    expect(() => nextRound(makeState({ limit: 0 }))).toThrow("at least one");
    expect(nextRound(makeState({ status: "retired" }))).toBeNull();
    expect(decodeState(encodeState(makeState())).moderator).toBe(1);
    expect(decodeState(encodeState(withWhite())).white?.threadId).toBe("white");
    const historical = encodeState(makeState());
    if (historical.version === "destination-automation-v1")
      throw new Error("Expected historical Spectrum encoding");
    const { moderator: _moderator, ...neither } = historical;
    expect(() => decodeState(neither)).toThrow("White");
    expect(() => decodeState({ ...encodeState(makeState()), moderator: 2 })).toThrow("White");
    expect(() => decodeState({ ...encodeState(withWhite()), moderator: 1 })).toThrow("White");
  });

  it("council with a separate White: every Color answers and relays, then only White synthesizes", () => {
    let state = withWhite();
    for (const phase of ["independent", "relay"]) {
      const round = nextRound(state)!;
      expect(round.phase).toBe(phase);
      expect(round.slots.map((slot) => slot.threadId)).toEqual(["blue", "red"]);
      state = Object.assign({}, state, { round: complete(round) });
    }
    const synthesis = nextRound(state)!;
    expect(synthesis.phase).toBe("synthesis");
    expect(synthesis.slots.map((slot) => slot.threadId)).toEqual(["white"]);
    expect(nextRound({ ...state, round: complete(synthesis) })).toBeNull();
  });

  it.each([1, 2, 3])("relays only while White continues, up to a limit of %i", (limit) => {
    let state = withWhite({ limit });
    const phases: string[] = [];
    for (let round = nextRound(state); round !== null; round = nextRound(state)) {
      phases.push(round.phase);
      const done = complete(round);
      // White asks for another round whenever it still may.
      const continued = whiteMayContinue(state, round) ? { continued: true as const } : {};
      // Every planned round survives a restart.
      state = decodeState(encodeState({ ...state, round: { ...done, ...continued } }));
    }
    expect(phases).toEqual([
      "independent",
      ...Array.from({ length: limit }, () => ["relay", "synthesis"]).flat(),
    ]);
  });

  it("resumes councils saved when every relay round took one step", () => {
    const saved = (step: number, phase: SpectrumRound["phase"]) => {
      const {
        relays: _r,
        answers: _a,
        whiteSeen: _w,
        ...round
      } = complete(nextRound(withWhite())!);
      return withWhite({ limit: 3, round: { ...round, step, phase } });
    };
    const second = nextRound(saved(2, "relay"))!;
    expect(second).toMatchObject({ phase: "synthesis", step: 3, relays: 2 });
    expect(whiteMayContinue(withWhite({ limit: 3 }), second)).toBe(true);
    const last = nextRound(saved(3, "relay"))!;
    expect(whiteMayContinue(withWhite({ limit: 3 }), last)).toBe(false);
    const synthesis = saved(4, "synthesis");
    expect(whiteMayContinue(synthesis, synthesis.round!)).toBe(false);
    expect(nextRound(synthesis)).toBeNull();
  });

  it.each([
    ["CONTINUE: Which cache?", "Which cache?"],
    ["\n  CONTINUE:\n1. Cost?\n2. Risk?\n", "1. Cost?\n2. Risk?"],
    ["continue: use plan A", null],
    ["Continue: use plan A", null],
    ["CONTINUE:", ""],
    [" CONTINUE: \n ", ""],
    ["The final answer.", null],
    ["The final answer.\nCONTINUE: no", null],
    ["Continue with plan A.", null],
    ["DISCONTINUE: plan A.", null],
  ])("reads White's reply %j as questions %j", (text, questions) => {
    expect(continueQuestions([text])).toBe(questions);
  });

  it.each([
    [["Checking.", "CONTINUE: Which cache?"], "Which cache?"],
    [["Checking.", "\nCONTINUE:", "1. Cost?"], "1. Cost?"],
    [["Checking.", "Then CONTINUE: no"], null],
  ])("reads questions from the message of %j that begins with CONTINUE:", (texts, questions) => {
    expect(continueQuestions(texts)).toBe(questions);
  });

  it("falls back White's model only on a refused start, like a slot's", () => {
    let state = withWhite();
    for (let step = 0; step < 2; step++)
      state = Object.assign({}, state, { round: complete(nextRound(state)!) });
    const round = nextRound(state)!;
    const slot = round.slots[0]!;
    const start: OrchestrationV2Command = {
      type: "message.dispatch",
      commandId: slot.commandId,
      messageId: slot.messageId,
      threadId: slot.threadId,
      senderThreadId: state.threadId,
      createdBy: "system",
      creationSource: "server",
      attachments: [],
      modelSelection: state.white!.selection,
      dispatchMode: { type: "start_immediately" },
      text: "Synthesize.",
    };
    const next = fallBack({ ...state, round, outbox: [start] }, slot.commandId)!;
    expect(next.white?.selection).toEqual(spare);
    expect(next.white?.fallbacks).toEqual([]);
    expect(next.white?.attempted).toEqual([{ ...spare, model: "judge" }]);
    expect(next.participants).toEqual(state.participants);
    expect(next.outbox[0]).toMatchObject({ threadId: "white", modelSelection: spare });
  });

  it("ignores a successor run, wrong request, and an old generation", () => {
    const round = nextRound(makeState())!;
    const slot = round.slots[0]!;
    const wrong = makeRun(slot, { userMessageId: MessageId.make("other-request") });
    expect(bindRun(round, { generation: 0, commandId: slot.commandId, run: wrong })).toBe(round);
    const run = makeRun(slot);
    expect(bindRun(round, { generation: 1, commandId: slot.commandId, run })).toBe(round);
    const bound = bindRun(round, { generation: 0, commandId: slot.commandId, run });
    expect(
      acceptReply(bound, {
        generation: 0,
        run: { ...run, id: RunId.make("newer-run") },
        messages: [makeMessage(run, "late")],
      }),
    ).toEqual({ type: "ignored" });
    expect(
      acceptReply(bound, {
        generation: 1,
        run,
        messages: [makeMessage(run, "late")],
      }),
    ).toEqual({ type: "ignored" });
  });

  it("keeps all reply bytes and source order while excluding other runs", () => {
    let round = nextRound(makeState())!;
    const slot = round.slots[0]!;
    const run = makeRun(slot);
    round = bindRun(round, { generation: 0, commandId: slot.commandId, run });
    const messages = [
      makeMessage(run, " \n🟦e\u0301\r\n".repeat(5000), { id: MessageId.make("first") }),
      makeMessage(run, "tail\n", { id: MessageId.make("second") }),
    ];
    const result = acceptReply(round, {
      generation: 0,
      run,
      messages: [...messages, makeMessage(run, "exclude", { runId: RunId.make("other") })],
    });
    expect(result.type).toBe("accepted");
    if (result.type === "accepted") {
      expect(result.messages).toEqual(messages);
      expect(result.round.slots[0]!.replyIds).toEqual(["first", "second"]);
      expect(acceptReply(result.round, { generation: 0, run, messages })).toEqual({
        type: "ignored",
      });
    }
  });

  it("waits on partial replies", () => {
    let round = nextRound(makeState())!;
    const slot = round.slots[0]!;
    const run = makeRun(slot);
    round = bindRun(round, { generation: 0, commandId: slot.commandId, run });
    expect(
      acceptReply(round, {
        generation: 0,
        run,
        messages: [makeMessage(run, "partial", { streaming: true })],
      }),
    ).toEqual({ type: "waiting" });
  });

  it("fails completed empty replies and unrecoverable interrupted work", () => {
    let round = nextRound(makeState())!;
    const slot = round.slots[0]!;
    const run = makeRun(slot);
    round = bindRun(round, { generation: 0, commandId: slot.commandId, run });
    expect(acceptReply(round, { generation: 0, run, messages: [] })).toEqual({
      type: "failed",
      reason: "missing-reply",
    });
    expect(
      acceptReply(round, {
        generation: 0,
        run: { ...run, status: "interrupted" },
        messages: [makeMessage(run, "unfinished")],
      }),
    ).toEqual({ type: "failed", reason: "run-ended" });
  });

  it("excludes only positively identified commentary messages and preserves substantive order", () => {
    let round = nextRound(makeState())!;
    const slot = round.slots[0]!;
    const run = makeRun(slot);
    round = bindRun(round, { generation: 0, commandId: slot.commandId, run });
    const commentary = makeMessage(run, "Let me check the files first.", {
      id: MessageId.make("m1-commentary"),
    });
    const partial = makeMessage(run, "First substantive segment.", {
      id: MessageId.make("m2-partial"),
    });
    const phaseless = makeMessage(run, "Follow-up without phase tag.", {
      id: MessageId.make("m3-phaseless"),
    });
    const noItem = makeMessage(run, "Message without a turn item.", {
      id: MessageId.make("m4-no-item"),
    });
    const finalAnswer = makeMessage(run, "Final answer conclusion.", {
      id: MessageId.make("m5-final"),
    });
    const otherRunCommentary = makeAssistantTurnItem(phaseless, {
      id: TurnItemId.make("item:other-run"),
      runId: RunId.make("other-run"),
      phase: "commentary",
    });
    const result = acceptReply(round, {
      generation: 0,
      run,
      messages: [commentary, partial, phaseless, noItem, finalAnswer],
      turnItems: [
        makeAssistantTurnItem(commentary, { ordinal: 1, phase: "commentary" }),
        makeAssistantTurnItem(partial, { ordinal: 2, phase: "partial_answer" }),
        makeAssistantTurnItem(phaseless, { ordinal: 3 }),
        makeAssistantTurnItem(finalAnswer, { ordinal: 4, phase: "final_answer" }),
        otherRunCommentary,
      ],
    });
    expect(result.type).toBe("accepted");
    if (result.type === "accepted") {
      expect(result.messages).toEqual([partial, phaseless, noItem, finalAnswer]);
      expect(result.round.slots[0]!.replyIds).toEqual([
        "m2-partial",
        "m3-phaseless",
        "m4-no-item",
        "m5-final",
      ]);
    }
  });

  it("keeps a message if any run-scoped turn item for its messageId is non-commentary", () => {
    let round = nextRound(makeState())!;
    const slot = round.slots[0]!;
    const run = makeRun(slot);
    round = bindRun(round, { generation: 0, commandId: slot.commandId, run });
    const commentary = makeMessage(run, "Checking logs.", { id: MessageId.make("m1") });
    const promoted = makeMessage(run, "Substantive reply.", { id: MessageId.make("m2") });
    const result = acceptReply(round, {
      generation: 0,
      run,
      messages: [commentary, promoted],
      turnItems: [
        makeAssistantTurnItem(commentary, { ordinal: 1, phase: "commentary" }),
        makeAssistantTurnItem(promoted, {
          id: TurnItemId.make("item:m2:a"),
          ordinal: 2,
          phase: "commentary",
        }),
        makeAssistantTurnItem(promoted, {
          id: TurnItemId.make("item:m2:b"),
          ordinal: 3,
          phase: "final_answer",
        }),
      ],
    });
    expect(result.type).toBe("accepted");
    if (result.type === "accepted") {
      expect(result.messages).toEqual([promoted]);
      expect(result.round.slots[0]!.replyIds).toEqual(["m2"]);
    }
  });

  it("falls back to all assistant messages when every message in the run is commentary", () => {
    let round = nextRound(makeState())!;
    const slot = round.slots[0]!;
    const run = makeRun(slot);
    round = bindRun(round, { generation: 0, commandId: slot.commandId, run });
    const first = makeMessage(run, "Only commentary part 1.", { id: MessageId.make("c1") });
    const second = makeMessage(run, "Only commentary part 2.", { id: MessageId.make("c2") });
    const result = acceptReply(round, {
      generation: 0,
      run,
      messages: [first, second],
      turnItems: [
        makeAssistantTurnItem(first, { ordinal: 1, phase: "commentary" }),
        makeAssistantTurnItem(second, { ordinal: 2, phase: "commentary" }),
      ],
    });
    expect(result.type).toBe("accepted");
    if (result.type === "accepted") {
      expect(result.messages).toEqual([first, second]);
      expect(result.round.slots[0]!.replyIds).toEqual(["c1", "c2"]);
    }
  });
});
