import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ContextHandoffId,
  EventId,
  MessageId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";
import * as Events from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as Projection from "../orchestration-v2/ProjectionStore.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import { layer as serialization } from "../orchestration-v2/ThreadCommandExecutor.ts";
import { initializeRecoveryHistory, writeRecoveryOutcome } from "../prism/RecoveryHistory.ts";
import * as Controller from "./Controller.ts";
import * as McpInterrupt from "./mcpInterrupt.ts";
import * as CommandPlans from "./commandPlan.ts";
import * as Adapter from "./SchedulerAdapter.ts";
import * as Launch from "./LaunchService.ts";
import * as Round from "./RoundService.ts";
import * as Transcript from "./TranscriptService.ts";
import * as Reports from "./ReportService.ts";
import * as Settings from "../serverSettings.ts";
import { base, input, setup, spareInstanceId } from "./controllerTestkit.ts";
import { makeAssistantTurnItem, makeMessage, NOW } from "./testFixtures.ts";
import { memberOf, type SpectrumState } from "./state.ts";
import { readSpectrum } from "./store.ts";

const dependencies = Layer.mergeAll(base, serialization);
const services = Layer.mergeAll(
  Launch.layer.pipe(Layer.provide(Layer.mock(BareLaunch.BareLaunch)({}))),
  Round.layer,
  Transcript.layer,
  Reports.layer,
).pipe(Layer.provideMerge(dependencies));
const runtime = Layer.fresh(
  Layer.mergeAll(
    CommandPlans.layer.pipe(Layer.provide(dependencies)),
    McpInterrupt.layer.pipe(Layer.provide(dependencies)),
    Adapter.layer,
    Controller.layer.pipe(Layer.provideMerge(services)),
  ),
);

const selection = { instanceId: ProviderInstanceId.make("codex"), model: "test-model" };
const free = (colors: ReadonlyArray<string>, limit: number): Launch.SpectrumStartRequest => ({
  ...input,
  mode: "free",
  limit,
  moderator: undefined,
  colors: colors.map((label) => ({ label, selection })),
});

/** Every resume runs on a fresh controller, as after a server restart. */
const resume = (threadId: ThreadId) =>
  Effect.gen(function* () {
    return yield* (yield* Controller.SpectrumController).resume(threadId);
  }).pipe(Effect.provide(Layer.fresh(Controller.layer)));

const currentRun = Effect.fn("test.free.currentRun")(function* (state: SpectrumState) {
  const slot = state.round!.slots[0]!;
  const records = yield* (yield* Projection.ProjectionStoreV2).getThreadRecords(slot.threadId, [
    "runs",
    "messages",
  ]);
  const run = records.runs.find((candidate) => candidate.id === slot.runId)!;
  const prompt = records.messages.find((message) => message.id === run.userMessageId)!.text;
  return {
    run,
    prompt,
    label: memberOf(state, slot.threadId)!.label,
  };
});

const end = Effect.fn("test.free.end")(function* (
  run: OrchestrationV2Run,
  outcome: { readonly text: string } | { readonly failed: true },
) {
  yield* (yield* Events.EventSinkV2).write({
    events: [
      {
        id: EventId.make(`${run.id}:end`),
        type: "run.updated",
        threadId: run.threadId,
        occurredAt: NOW,
        payload: { ...run, status: "text" in outcome ? "completed" : "failed", completedAt: NOW },
      },
      ...("text" in outcome
        ? [
            {
              id: EventId.make(`${run.id}:reply`),
              type: "message.updated" as const,
              threadId: run.threadId,
              occurredAt: NOW,
              payload: {
                id: MessageId.make(`${run.id}:reply`),
                threadId: run.threadId,
                runId: run.id,
                nodeId: null,
                createdBy: "agent" as const,
                creationSource: "provider" as const,
                role: "assistant" as const,
                text: outcome.text,
                attachments: [],
                streaming: false,
                createdAt: NOW,
                updatedAt: NOW,
              },
            },
          ]
        : []),
    ],
  });
  // Prism's recovery decides a failed run before a Spectrum may treat it as ended.
  if (!("text" in outcome))
    yield* writeRecoveryOutcome({
      sourceRunId: run.id,
      threadId: run.threadId,
      status: "decided",
      outcome: "not_retryable",
      reason: "non_retryable",
    });
});

/** Answers the current call and returns who spoke, in which phase, after which prompt. */
const answer = Effect.fn("test.free.answer")(function* (
  state: SpectrumState,
  outcome: { readonly text: string } | { readonly failed: true },
) {
  const { run, prompt, label } = yield* currentRun(state);
  const phase = state.round!.phase;
  yield* end(run, outcome);
  return { next: yield* resume(state.threadId), spoke: `${phase}:${label}`, prompt };
});

const transcriptTexts = Effect.fn("test.free.transcript")(function* (threadId: ThreadId) {
  const records = yield* (yield* Projection.ProjectionStoreV2).getThreadRecords(threadId, [
    "messages",
  ]);
  return records.messages.map((message) => message.text);
});

const boot = Effect.gen(function* () {
  yield* setup;
  yield* initializeRecoveryHistory;
});

const register = (start: Launch.SpectrumStartRequest) =>
  Effect.gen(function* () {
    const state = yield* (yield* Launch.SpectrumLaunchService).register(start);
    return yield* resume(state.threadId);
  });

it.effect("a question-only start uses configured White and cap throughout free moderation", () =>
  Effect.gen(function* () {
    yield* boot;
    yield* (yield* Settings.ServerSettingsService).updateSettings({
      spectrum: {
        slots: ["Blue", "Red"].map((label) => ({ label, primary: selection, fallbacks: [] })),
        white: { primary: { ...selection, instanceId: spareInstanceId }, fallbacks: [] },
        mode: "free",
        relayRounds: 2,
        turnsPerColor: 1,
      },
    });
    let state = yield* register({
      commandId: input.commandId,
      threadId: input.threadId,
      callerThreadId: input.callerThreadId,
      callerRunId: input.callerRunId,
      question: "Use the saved free discussion",
    });
    assert.strictEqual(state.limit, 2);
    assert.strictEqual(state.turnsPerColor, 1);
    // White is its own member on its own model, and never one of the Colors.
    assert.isUndefined(state.moderator);
    assert.strictEqual(state.white!.selection.instanceId, spareInstanceId);
    assert.deepStrictEqual(
      state.participants.map((color) => color.label),
      ["Blue", "Red"],
    );
    const spoken: string[] = [];
    for (const text of ["Blue opens.", "Red opens.", "DONE", "Configured White's summary."]) {
      const step = yield* answer(state, { text });
      spoken.push(step.spoke);
      if (step.spoke === "moderation:White") assert.include(step.prompt, "turn 2 of 2");
      state = step.next;
    }
    assert.deepStrictEqual(spoken, ["free:Blue", "free:Red", "moderation:White", "summary:White"]);
    assert.strictEqual(state.status, "settled");
    assert.include(state.report!.text, "Configured White's summary.");
  }).pipe(Effect.provide(runtime)),
);

it.effect("White's NEXT decides the next speaker, including repeats, then DONE summarizes", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red", "Green"], 9));
    const spoken: string[] = [];
    const prompts: string[] = [];
    for (const text of [
      "Blue opens.",
      "Red opens.",
      "Green opens.",
      "Red, go deeper.\nNEXT: Red",
      "Red goes deeper.",
      "  \nNEXT: Red\n\n",
      "Red again.",
      "We have enough.\nDONE",
      "Closing summary.",
    ]) {
      const step = yield* answer(state, { text });
      spoken.push(step.spoke);
      prompts.push(step.prompt);
      state = step.next;
    }
    assert.deepStrictEqual(spoken, [
      "free:Blue",
      "free:Red",
      "free:Green",
      "moderation:White",
      "free:Red",
      "moderation:White",
      "free:Red",
      "moderation:White",
      "summary:White",
    ]);
    assert.include(prompts[3]!, "turn 3 of 9");
    assert.include(prompts[5]!, "turn 4 of 9");
    assert.include(prompts[7]!, "turn 5 of 9");
    assert.strictEqual(state.status, "settled");
    const transcript = yield* transcriptTexts(state.threadId);
    assert.includeMembers(transcript, [
      "[White]\nRed, go deeper.",
      "[Red]\nRed again.",
      "[White]\nWe have enough.",
      "[White]\nClosing summary.",
    ]);
    assert.isFalse(transcript.some((text) => text.includes("NEXT:") || text.includes("DONE")));
    assert.include(state.report!.text, "Closing summary.");
  }).pipe(Effect.provide(runtime)),
);

it.effect("a Color labelled White speaks as a Color; the moderator is White (moderator)", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["White", "Red"], 6));
    const spoken: string[] = [];
    const prompts: string[] = [];
    for (const text of [
      "White opens.",
      "Red opens.",
      "Back to the White Color.\nNEXT: White",
      "The White Color again.",
      "Enough.\nDONE",
      "Summary.",
    ]) {
      const step = yield* answer(state, { text });
      spoken.push(step.spoke);
      prompts.push(step.prompt);
      state = step.next;
    }
    // NEXT: White names the Color, never the moderator.
    assert.deepStrictEqual(spoken, [
      "free:White",
      "free:Red",
      "moderation:White (moderator)",
      "free:White",
      "moderation:White (moderator)",
      "summary:White (moderator)",
    ]);
    assert.include(prompts[2]!, "You are White (moderator), moderating");
    assert.include(prompts[2]!, "(one of: White, Red)");
    const transcript = yield* transcriptTexts(state.threadId);
    assert.includeMembers(transcript, [
      "[White]\nThe White Color again.",
      "[White (moderator)]\nBack to the White Color.",
      "[White (moderator)]\nSummary.",
    ]);
  }).pipe(Effect.provide(runtime)),
);

it.effect("the cap ends the discussion and White always moderates after the opening round", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red"], 3));
    const spoken: string[] = [];
    const prompts: string[] = [];
    for (const text of ["Blue opens.", "Red opens.", "NEXT: Red", "Red's last turn.", "Summary."]) {
      const step = yield* answer(state, { text });
      spoken.push(step.spoke);
      prompts.push(step.prompt);
      state = step.next;
    }
    // The third Color turn reaches the cap, so the summary follows with no moderation call.
    assert.deepStrictEqual(spoken, [
      "free:Blue",
      "free:Red",
      "moderation:White",
      "free:Red",
      "summary:White",
    ]);
    assert.include(prompts[2]!, "turn 2 of 3");
    assert.strictEqual(state.status, "settled");

    let minimal = yield* register({
      ...free(["Blue", "Red"], 2),
      commandId: CommandId.make("register:minimal"),
      threadId: ThreadId.make("spectrum:minimal"),
    });
    const order: string[] = [];
    for (const text of ["Blue opens.", "Red opens.", "NEXT: Red", "Summary."]) {
      const step = yield* answer(minimal, { text });
      order.push(step.spoke);
      minimal = step.next;
    }
    // A NEXT past the cap goes straight to the summary.
    assert.deepStrictEqual(order, ["free:Blue", "free:Red", "moderation:White", "summary:White"]);
    assert.strictEqual(minimal.status, "settled");

    const short = yield* (yield* Launch.SpectrumLaunchService)
      .register({
        ...free(["Blue", "Red"], 1),
        commandId: CommandId.make("register:short"),
        threadId: ThreadId.make("spectrum:short"),
      })
      .pipe(Effect.exit);
    assert.strictEqual(short._tag, "Failure");
  }).pipe(Effect.provide(runtime)),
);

it.effect(
  "a malformed control line is re-asked once, then the discussion ends with the summary",
  () =>
    Effect.gen(function* () {
      yield* boot;
      let state = yield* register(free(["Blue", "Red"], 6));
      const spoken: string[] = [];
      const prompts: string[] = [];
      for (const text of [
        "Blue opens.",
        "Red opens.",
        "Malformed musing.\nNext speaker is Red",
        "Still wrong.\nNEXT: Purple",
        "Summary after a failed re-ask.",
      ]) {
        const step = yield* answer(state, { text });
        spoken.push(step.spoke);
        prompts.push(step.prompt);
        state = step.next;
      }
      assert.deepStrictEqual(spoken, [
        "free:Blue",
        "free:Red",
        "moderation:White",
        "moderation:White",
        "summary:White",
      ]);
      assert.include(prompts[3]!, "did not end with a valid control line");
      assert.strictEqual(state.status, "settled");
      const transcript = yield* transcriptTexts(state.threadId);
      assert.isFalse(
        transcript.some(
          (text) =>
            text.includes("Malformed musing") ||
            text.includes("Still wrong") ||
            text.includes("did not end with a valid control line"),
        ),
      );
      assert.include(transcript, "[White]\nSummary after a failed re-ask.");
    }).pipe(Effect.provide(runtime)),
);

it.effect(
  "a failed summary is retried once and a twice-failed moderation settles failed-summary",
  () =>
    Effect.gen(function* () {
      yield* boot;
      let state = yield* register(free(["Blue", "Red"], 4));
      const spoken: string[] = [];
      for (const outcome of [
        { text: "Blue opens." },
        { text: "Red opens." },
        { text: "DONE" },
        { failed: true as const },
        { text: "Summary on retry." },
      ]) {
        const step = yield* answer(state, outcome);
        spoken.push(step.spoke);
        state = step.next;
      }
      assert.deepStrictEqual(spoken, [
        "free:Blue",
        "free:Red",
        "moderation:White",
        "summary:White",
        "summary:White",
      ]);
      assert.strictEqual(state.status, "settled");
      assert.include(state.report!.text, "Summary on retry.");

      let failing = yield* register({
        ...free(["Blue", "Red"], 4),
        commandId: CommandId.make("register:failing"),
        threadId: ThreadId.make("spectrum:failing"),
      });
      const order: string[] = [];
      for (const outcome of [
        { text: "Blue opens." },
        { text: "Red opens." },
        { failed: true as const },
        { failed: true as const },
      ]) {
        const step = yield* answer(failing, outcome);
        order.push(step.spoke);
        failing = step.next;
      }
      assert.deepStrictEqual(order, [
        "free:Blue",
        "free:Red",
        "moderation:White",
        "moderation:White",
      ]);
      assert.strictEqual(failing.status, "retired");
      assert.match(failing.report!.text, /^Spectrum ended without White's summary/);
      assert.include(failing.report!.text, "Red opens.");
    }).pipe(Effect.provide(runtime)),
);

it.effect("a restart mid-moderation resumes without repeating the call", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red"], 4));
    for (const text of ["Blue opens.", "Red opens."]) state = (yield* answer(state, { text })).next;
    assert.strictEqual(state.round!.phase, "moderation");
    const white = state.white!.threadId;
    const projections = yield* Projection.ProjectionStoreV2;
    const runs = () =>
      projections.getThreadRecords(white, ["runs"]).pipe(Effect.map((r) => r.runs));
    const before = (yield* runs()).length;
    for (let restart = 0; restart < 3; restart++) state = yield* resume(state.threadId);
    assert.strictEqual((yield* runs()).length, before);
    const { run } = yield* currentRun(state);
    yield* end(run, { text: "Malformed." });
    state = yield* resume(state.threadId);
    for (let restart = 0; restart < 3; restart++) state = yield* resume(state.threadId);
    // One re-ask, persisted: restarts never add another.
    assert.strictEqual((yield* runs()).length, before + 1);
    assert.include((yield* currentRun(state)).prompt, "did not end with a valid control line");
  }).pipe(Effect.provide(runtime)),
);

it.effect("Stop during a free discussion settles with an explicit failed-summary outcome", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red"], 4));
    state = (yield* answer(state, { text: "Blue opens." })).next;
    yield* (yield* Orchestrator.OrchestratorV2).dispatch({
      type: "thread.stop",
      threadId: state.threadId,
      commandId: CommandId.make("free:stop"),
    });
    const stopped = Option.getOrThrow(yield* readSpectrum(state.threadId));
    assert.strictEqual(stopped.status, "retired");
    assert.strictEqual(stopped.report!.text, "Spectrum stopped before White's summary.");
  }).pipe(Effect.provide(runtime)),
);

it.effect("a twice-failed White call keeps its failed-summary report across a crash", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red"], 4));
    for (const outcome of [
      { text: "Blue opens." },
      { text: "Red opens." },
      { failed: true as const },
    ])
      state = (yield* answer(state, outcome)).next;
    const { run } = yield* currentRun(state);
    yield* end(run, { failed: true });
    // The process dies after the controller's commits and before any later report step.
    const real = yield* Reports.SpectrumReportService;
    const crashed = yield* resume(state.threadId).pipe(
      Effect.provideService(Reports.SpectrumReportService, {
        ...real,
        settle: () => Effect.die("crash before settle"),
        deliver: () => Effect.die("crash before deliver"),
      }),
      Effect.exit,
    );
    // Whatever the crash interrupted, retirement never persists without its report.
    const persisted = Option.getOrThrow(yield* readSpectrum(state.threadId));
    assert.strictEqual(persisted.status, "retired", String(crashed._tag));
    assert.match(persisted.report!.text, /^Spectrum ended without White's summary/);
    const restarted = yield* resume(state.threadId);
    assert.strictEqual(restarted.status, "retired");
    assert.match(restarted.report!.text, /^Spectrum ended without White's summary/);
    const caller = yield* (yield* Projection.ProjectionStoreV2).getThreadRecords(
      input.callerThreadId,
      ["messages"],
    );
    // A retired report waits for owned effects to drain; it stays owed until it is sent.
    assert.isTrue(
      caller.messages.some((message) => message.id === restarted.report!.messageId) ||
        restarted.outbox.some((command) => command.commandId === restarted.report!.commandId),
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a Color's own NEXT or DONE line is discussion text, not a control line", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red", "Green"], 9));
    const spoken: string[] = [];
    for (const text of [
      "Blue opens.",
      "Red opens.\nDONE",
      "Green opens.\nNEXT: Red",
      "NEXT: Green",
      "Green, please.\nNEXT: Red",
    ]) {
      const step = yield* answer(state, { text });
      spoken.push(step.spoke);
      state = step.next;
    }
    assert.deepStrictEqual(spoken, [
      "free:Blue",
      "free:Red",
      "free:Green",
      "moderation:White",
      "free:Green",
    ]);
    // Only White's moderation steers: Green's own NEXT line led back to White, not to Red.
    assert.strictEqual(state.round!.phase, "moderation");
    const transcript = yield* transcriptTexts(state.threadId);
    assert.includeMembers(transcript, [
      "[Red]\nRed opens.\nDONE",
      "[Green]\nGreen opens.\nNEXT: Red",
    ]);
  }).pipe(Effect.provide(runtime)),
);

it.effect("Stop during a moderation call cancels it and settles failed-summary", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red"], 4));
    for (const text of ["Blue opens.", "Red opens."]) state = (yield* answer(state, { text })).next;
    assert.strictEqual(state.round!.phase, "moderation");
    const { run } = yield* currentRun(state);
    yield* (yield* Orchestrator.OrchestratorV2).dispatch({
      type: "thread.stop",
      threadId: state.threadId,
      commandId: CommandId.make("free:stop:moderation"),
    });
    const stopped = Option.getOrThrow(yield* readSpectrum(state.threadId));
    assert.strictEqual(stopped.status, "retired");
    assert.isNull(stopped.round);
    assert.strictEqual(stopped.report!.text, "Spectrum stopped before White's summary.");
    assert.isTrue(
      stopped.outbox.some(
        (command) =>
          (command.type === "run.interrupt" || command.type === "queued-run.cancel") &&
          command.runId === run.id,
      ),
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect(
  "excludes commentary while preserving Free-mode White NEXT and multi-message DONE replies",
  () =>
    Effect.gen(function* () {
      yield* boot;
      let state = yield* register(free(["Blue", "Red"], 4));
      for (const text of ["Blue opens.", "Red opens."])
        state = (yield* answer(state, { text })).next;
      assert.strictEqual(state.round!.phase, "moderation");

      // White emits commentary before its substantive moderation + NEXT directive.
      const mod1 = yield* currentRun(state);
      const mod1Commentary = makeMessage(mod1.run, "Reviewing both openings.", {
        id: MessageId.make(`${mod1.run.id}:m1`),
      });
      const mod1Decision = makeMessage(mod1.run, "Red, expand on your tradeoff.\nNEXT: Red", {
        id: MessageId.make(`${mod1.run.id}:m2`),
      });
      yield* (yield* Events.EventSinkV2).write({
        events: [
          {
            id: EventId.make(`${mod1.run.id}:end`),
            type: "run.updated",
            threadId: mod1.run.threadId,
            occurredAt: NOW,
            payload: { ...mod1.run, status: "completed", completedAt: NOW },
          },
          ...[
            { message: mod1Commentary, ordinal: 1, phase: "commentary" as const },
            { message: mod1Decision, ordinal: 2, phase: "final_answer" as const },
          ].flatMap(({ message, ordinal, phase }) => [
            {
              id: EventId.make(`${message.id}:msg`),
              type: "message.updated" as const,
              threadId: mod1.run.threadId,
              occurredAt: NOW,
              payload: message,
            },
            {
              id: EventId.make(`${message.id}:item`),
              type: "turn-item.updated" as const,
              threadId: mod1.run.threadId,
              occurredAt: NOW,
              payload: makeAssistantTurnItem(message, { ordinal, phase }),
            },
          ]),
        ],
      });
      state = yield* resume(state.threadId);
      assert.strictEqual(state.round!.phase, "free");
      assert.strictEqual((yield* currentRun(state)).label, "Red");

      state = (yield* answer(state, { text: "Red expands on the tradeoff." })).next;
      assert.strictEqual(state.round!.phase, "moderation");

      // White emits commentary plus two phaseless substantive messages ending with DONE.
      const mod2 = yield* currentRun(state);
      const mod2Commentary = makeMessage(mod2.run, "Checking whether we covered everything.", {
        id: MessageId.make(`${mod2.run.id}:m1`),
      });
      const mod2Note = makeMessage(mod2.run, "Both positions are now clear.", {
        id: MessageId.make(`${mod2.run.id}:m2`),
      });
      const mod2Done = makeMessage(mod2.run, "DONE", {
        id: MessageId.make(`${mod2.run.id}:m3`),
      });
      yield* (yield* Events.EventSinkV2).write({
        events: [
          {
            id: EventId.make(`${mod2.run.id}:end`),
            type: "run.updated",
            threadId: mod2.run.threadId,
            occurredAt: NOW,
            payload: { ...mod2.run, status: "completed", completedAt: NOW },
          },
          ...[
            { message: mod2Commentary, ordinal: 1, phase: "commentary" as const },
            { message: mod2Note, ordinal: 2, phase: undefined },
            { message: mod2Done, ordinal: 3, phase: undefined },
          ].flatMap(({ message, ordinal, phase }) => [
            {
              id: EventId.make(`${message.id}:msg`),
              type: "message.updated" as const,
              threadId: mod2.run.threadId,
              occurredAt: NOW,
              payload: message,
            },
            {
              id: EventId.make(`${message.id}:item`),
              type: "turn-item.updated" as const,
              threadId: mod2.run.threadId,
              occurredAt: NOW,
              payload: makeAssistantTurnItem(message, {
                ordinal,
                ...(phase === undefined ? {} : { phase }),
              }),
            },
          ]),
        ],
      });
      state = yield* resume(state.threadId);
      assert.strictEqual(state.round!.phase, "summary");

      const transcript = yield* transcriptTexts(state.threadId);
      assert.includeMembers(transcript, [
        "[White]\nRed, expand on your tradeoff.",
        "[White]\nBoth positions are now clear.",
      ]);
      assert.isFalse(
        transcript.some(
          (text) =>
            text.includes("Reviewing both openings.") ||
            text.includes("Checking whether we covered everything.") ||
            text.includes("NEXT:") ||
            text.includes("DONE"),
        ),
      );
    }).pipe(Effect.provide(runtime)),
);

const say = (state: SpectrumState, key: string, text: string) =>
  Effect.gen(function* () {
    yield* (yield* Orchestrator.OrchestratorV2).dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(key),
      messageId: MessageId.make(key),
      threadId: state.threadId,
      text,
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "start_immediately" },
    });
  });

const freeInstruction = "Respond to the discussion and improve the answer.";
const opening = `Discussion:\n[User]\n${input.question}`;
const discussionOf = (prompt: string) => prompt.slice(prompt.search(/^(New d|D)iscussion/m));

it.effect("each member is sent the question once and then only what it has not seen", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register({
      ...free(["Blue", "Red"], 9),
      colors: ["Blue", "Red"].map((label) => ({ label, selection, instructions: `Be ${label}.` })),
    });
    const prompts: string[] = [];
    for (const text of [
      "Blue opens.",
      "Red opens.",
      "Red, go deeper.\nNEXT: Red",
      "Red goes deeper.",
      "NEXT: Blue",
      "Blue again.",
      "We have enough.\nDONE",
      "Closing summary.",
    ]) {
      const step = yield* answer(state, { text });
      prompts.push(step.prompt);
      state = step.next;
    }
    assert.strictEqual(state.status, "settled");
    assert.strictEqual(prompts[0], `Be Blue.\n\n${freeInstruction}\n\n${opening}`);
    assert.strictEqual(
      prompts[1],
      `Be Red.\n\n${freeInstruction}\n\n${opening}\n\n[Blue]\nBlue opens.`,
    );
    assert.strictEqual(
      discussionOf(prompts[2]!),
      `${opening}\n\n[Blue]\nBlue opens.\n\n[Red]\nRed opens.`,
    );
    assert.strictEqual(
      prompts[3],
      `${freeInstruction}\n\nNew discussion entries:\n[White]\nRed, go deeper.`,
    );
    assert.include(prompts[4]!, "turn 3 of 9");
    assert.strictEqual(
      discussionOf(prompts[4]!),
      "New discussion entries:\n[Red]\nRed goes deeper.",
    );
    assert.strictEqual(
      prompts[5],
      `${freeInstruction}\n\nNew discussion entries:\n[Red]\nRed opens.\n\n[White]\nRed, go deeper.\n\n[Red]\nRed goes deeper.`,
    );
    assert.strictEqual(discussionOf(prompts[6]!), "New discussion entries:\n[Blue]\nBlue again.");
    // White already holds everything, its own last message included.
    assert.include(prompts[7]!, "Write White's closing summary of it.");
    assert.notInclude(prompts[7]!, "iscussion entries");
    assert.isFalse(prompts.some((prompt) => prompt.includes("Question:")));
  }).pipe(Effect.provide(runtime)),
);

it.effect("a user message sent during a Color's turn reaches that Color's next turn", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red"], 9));
    for (const text of ["Blue opens.", "Red opens.", "NEXT: Red"])
      state = (yield* answer(state, { text })).next;
    // It lands in the transcript before the reply Red is still writing.
    yield* say(state, "user:mid-turn", "Consider cost too.");
    for (const text of ["Red goes deeper.", "NEXT: Red"])
      state = (yield* answer(state, { text })).next;
    assert.strictEqual(
      (yield* currentRun(state)).prompt,
      `${freeInstruction}\n\nNew discussion entries:\nConsider cost too.`,
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a White call that failed or was malformed is asked again with the same entries", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red"], 9));
    const moderations: string[] = [];
    for (const outcome of [
      { text: "Blue opens." },
      { text: "Red opens." },
      { failed: true as const },
      { text: "Red, go deeper.\nNEXT: Red" },
      { text: "Red goes deeper." },
      { failed: true as const },
      { text: "Who is next?" },
      { text: "NEXT: Blue" },
      { text: "Blue again." },
      { text: "DONE" },
    ]) {
      const step = yield* answer(state, outcome);
      if (step.spoke === "moderation:White") moderations.push(discussionOf(step.prompt));
      state = step.next;
    }
    const whole = `${opening}\n\n[Blue]\nBlue opens.\n\n[Red]\nRed opens.`;
    const unseen = "New discussion entries:\n[Red]\nRed goes deeper.";
    assert.deepStrictEqual(moderations, [
      whole,
      whole,
      unseen,
      unseen,
      unseen,
      "New discussion entries:\n[Blue]\nBlue again.",
    ]);
  }).pipe(Effect.provide(runtime)),
);

it.effect("a fallback provider and a rolled back turn get the whole discussion again", () =>
  Effect.gen(function* () {
    yield* boot;
    const spare = { ...selection, instanceId: spareInstanceId };
    let state = yield* register({
      ...free(["Blue", "Red"], 9),
      colors: [
        { label: "Blue", selection },
        { label: "Red", selection, fallbacks: [{ selection: spare }] },
      ],
    });
    for (const text of ["Blue opens.", "Red opens.", "Red, go on.\nNEXT: Red"])
      state = (yield* answer(state, { text })).next;
    assert.strictEqual(
      (yield* currentRun(state)).prompt,
      `${freeInstruction}\n\nNew discussion entries:\n[White]\nRed, go on.`,
    );
    // Red's provider dies on a partial prompt, which alone would tell its replacement little.
    state = (yield* answer(state, { failed: true })).next;
    const fallback = yield* currentRun(state);
    assert.strictEqual(fallback.run.providerInstanceId, spareInstanceId);
    const whole = `${opening}\n\n[Blue]\nBlue opens.\n\n[Red]\nRed opens.\n\n[White]\nRed, go on.`;
    assert.strictEqual(discussionOf(fallback.prompt), whole);
    for (const text of ["Red on its spare.", "Once more.\nNEXT: Red"])
      state = (yield* answer(state, { text })).next;
    const warm = yield* currentRun(state);
    assert.strictEqual(
      warm.prompt,
      `${freeInstruction}\n\nNew discussion entries:\n[White]\nOnce more.`,
    );
    state = (yield* answer(state, { text: "Red once more." })).next;
    // Someone rolls Red's thread back past the turn its cursor stands on.
    yield* (yield* Events.EventSinkV2).write({
      events: [
        {
          id: EventId.make(`${warm.run.id}:rolled-back`),
          type: "run.updated",
          threadId: warm.run.threadId,
          occurredAt: NOW,
          payload: { ...warm.run, status: "rolled_back", completedAt: NOW },
        },
      ],
    });
    state = (yield* answer(state, { text: "NEXT: Red" })).next;
    assert.strictEqual(
      discussionOf((yield* currentRun(state)).prompt),
      `${whole}\n\n[Red]\nRed on its spare.\n\n[White]\nOnce more.\n\n[Red]\nRed once more.`,
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a reopened discussion goes on from what each member's thread still holds", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red"], 4));
    for (const text of ["Blue opens.", "Red opens.", "DONE", "Closing summary."])
      state = (yield* answer(state, { text })).next;
    assert.strictEqual(state.status, "settled");
    const projections = yield* Projection.ProjectionStoreV2;
    const caller = yield* projections.getThreadRecords(input.callerThreadId, ["runs"]);
    yield* end(
      caller.runs.find((run) => run.userMessageId === state.report!.messageId)!,
      {
        text: "Thanks.",
      },
    );
    yield* say(state, "user:reopen", "What about cost?");
    state = yield* resume(state.threadId);
    assert.strictEqual(state.cycle, 1);
    const blue = yield* currentRun(state);
    assert.strictEqual(blue.label, "Blue");
    assert.strictEqual(
      discussionOf(blue.prompt),
      "New discussion entries:\n[Red]\nRed opens.\n\n[White]\nClosing summary.\n\nWhat about cost?",
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a Color whose later start is refused hands its fallback the whole discussion", () =>
  Effect.gen(function* () {
    yield* boot;
    const spare = { ...selection, instanceId: spareInstanceId };
    let state = yield* register({
      ...free(["Blue", "Red"], 9),
      colors: [
        { label: "Blue", selection },
        { label: "Red", selection, fallbacks: [{ selection: spare }] },
      ],
    });
    for (const text of ["Blue opens.", "Red opens."]) state = (yield* answer(state, { text })).next;
    const { projectId } = yield* (yield* Projection.ProjectionStoreV2).getThread(state.threadId);
    // Red's provider is switched off for this project before White hands Red the floor.
    const driver = ProviderDriverKind.make("codex");
    const gate = Layer.fresh(Threads.layer).pipe(
      Layer.provideMerge(
        Settings.layerTest({
          providerInstances: {
            [selection.instanceId]: { driver, enabled: true },
            [spareInstanceId]: { driver, enabled: true },
          },
          projectSettingsOverrides: {
            [projectId]: { providerInstances: { [selection.instanceId]: { enabled: false } } },
          },
        }),
      ),
    );
    const step = yield* answer(state, { text: "Red, go on.\nNEXT: Red" }).pipe(
      Effect.provide(Layer.fresh(Round.layer).pipe(Layer.provideMerge(gate))),
    );
    const red = yield* currentRun(step.next);
    assert.strictEqual(red.label, "Red");
    assert.strictEqual(red.run.providerInstanceId, spareInstanceId);
    assert.strictEqual(
      discussionOf(red.prompt),
      `${opening}\n\n[Blue]\nBlue opens.\n\n[Red]\nRed opens.\n\n[White]\nRed, go on.`,
    );
  }).pipe(Effect.provide(runtime)),
);

/** The provider could not resume the thread's session, so `run` started from a bounded summary. */
const rebuildSession = Effect.fn("test.free.rebuildSession")(function* (run: OrchestrationV2Run) {
  yield* (yield* Events.EventSinkV2).write({
    events: [
      {
        id: EventId.make(`${run.id}:handoff`),
        type: "turn-item.updated",
        threadId: run.threadId,
        runId: run.id,
        occurredAt: NOW,
        payload: {
          id: TurnItemId.make(`${run.id}:handoff`),
          type: "handoff",
          threadId: run.threadId,
          runId: run.id,
          nodeId: run.rootNodeId,
          providerThreadId: run.providerThreadId,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "completed",
          title: "Recovered context",
          startedAt: NOW,
          completedAt: NOW,
          updatedAt: NOW,
          contextHandoffId: ContextHandoffId.make(`handoff:${run.id}`),
          fromProviderThreadIds: [run.providerThreadId!],
          toProviderThreadId: run.providerThreadId!,
          fromProviderInstanceIds: [run.providerInstanceId],
          toProviderInstanceId: run.providerInstanceId,
          strategy: "full_thread_summary",
          summary: "Omitted: messages over the budget.",
        },
      },
    ],
  });
});

it.effect("a closing summary written after White lost its session is asked again in full", () =>
  Effect.gen(function* () {
    yield* boot;
    // Fits a prompt (120,000 characters) but not the 64,000-byte summary a new session starts from.
    const question = "q".repeat(80_000);
    let state = yield* register({ ...free(["Blue", "Red"], 9), question });
    for (const text of ["Blue opens.", "Red opens.", "DONE"])
      state = (yield* answer(state, { text })).next;
    const lost = yield* currentRun(state);
    assert.strictEqual(state.round!.phase, "summary");
    assert.notInclude(lost.prompt, question);
    yield* rebuildSession(lost.run);
    state = (yield* answer(state, { text: "Summary of an unknown question." })).next;
    assert.strictEqual(state.status, "active");
    assert.strictEqual(state.round!.phase, "summary");
    const whole = yield* currentRun(state);
    assert.notStrictEqual(whole.run.id, lost.run.id);
    assert.strictEqual(
      discussionOf(whole.prompt),
      `Discussion:\n[User]\n${question}\n\n[Blue]\nBlue opens.\n\n[Red]\nRed opens.`,
    );
    // The full prompt needs no session history, so losing it again asks nothing more.
    yield* rebuildSession(whole.run);
    state = (yield* answer(state, { text: "Closing summary." })).next;
    assert.strictEqual(state.status, "settled");
    assert.include(state.report!.text, "Closing summary.");
    assert.notInclude(
      (yield* transcriptTexts(state.threadId)).join("\n"),
      "Summary of an unknown question.",
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a White retry is whole when the failed call had already lost its session", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* register(free(["Blue", "Red"], 9));
    for (const text of ["Blue opens.", "Red opens.", "NEXT: Red", "Red goes deeper."])
      state = (yield* answer(state, { text })).next;
    yield* rebuildSession((yield* currentRun(state)).run);
    state = (yield* answer(state, { failed: true })).next;
    assert.strictEqual(
      discussionOf((yield* currentRun(state)).prompt),
      `${opening}\n\n[Blue]\nBlue opens.\n\n[Red]\nRed opens.\n\n[Red]\nRed goes deeper.`,
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a follow-up sent before the first pump comes after the question for every member", () =>
  Effect.gen(function* () {
    yield* boot;
    const launch = yield* Launch.SpectrumLaunchService;
    let state = yield* launch.register(free(["Blue", "Red"], 9));
    yield* say(state, "user:early", "Consider cost too.");
    state = yield* resume(state.threadId);
    const whole = `${opening}\n\nConsider cost too.`;
    const heard: string[] = [];
    for (const text of ["Blue opens.", "Red opens.", "DONE"]) {
      const step = yield* answer(state, { text });
      heard.push(discussionOf(step.prompt));
      state = step.next;
    }
    assert.deepStrictEqual(heard, [
      whole,
      `${whole}\n\n[Blue]\nBlue opens.`,
      `${whole}\n\n[Blue]\nBlue opens.\n\n[Red]\nRed opens.`,
    ]);

    const council = yield* launch.register({
      ...free(["Blue", "Red"], 1),
      mode: "council",
      commandId: CommandId.make("register:council"),
      threadId: ThreadId.make("spectrum:council"),
    });
    yield* say(council, "user:early:council", "Consider cost too.");
    const { prompt } = yield* currentRun(yield* resume(council.threadId));
    assert.strictEqual(
      prompt,
      `Answer independently before reading other Colors.\n\nQuestion:\n${input.question}\n\nMessages from the user:\nConsider cost too.`,
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a round saved before the question opened the transcript still hands it out", () =>
  Effect.gen(function* () {
    yield* boot;
    let state = yield* (yield* Launch.SpectrumLaunchService).register(free(["Blue", "Red"], 9));
    yield* say(state, "user:early", "Consider cost too.");
    state = yield* resume(state.threadId);
    // What the earlier build saved here: the follow-up opens the transcript, and no slot has a range.
    const sql = yield* SqlClient.SqlClient;
    yield* sql`UPDATE fork_spectra
      SET payload_json = json_remove(
        json_set(payload_json, '$.transcript', json('["user:early"]')),
        '$.round.slots[0].covers')
      WHERE thread_id = ${state.threadId}`;
    state = yield* resume(state.threadId);
    assert.deepStrictEqual(state.transcript, [MessageId.make("user:early")]);
    assert.isUndefined(state.round!.slots[0]!.covers);
    const heard: string[] = [];
    for (const text of ["Blue opens.", "Red opens.", "NEXT: Blue", "Blue again.", "NEXT: Red"]) {
      const step = yield* answer(state, { text });
      heard.push(step.prompt);
      state = step.next;
    }
    heard.push((yield* currentRun(state)).prompt);
    const [, red, white, blueAgain, , redAgain] = heard;
    const question = "Question:\nHow should we build?\n\nDiscussion:\nConsider cost too.";
    assert.isTrue(red!.endsWith(`${question}\n\n[Blue]\nBlue opens.`), red);
    const both = `${question}\n\n[Blue]\nBlue opens.\n\n[Red]\nRed opens.`;
    assert.include(white!, both);
    // Blue answered before cursors existed, so its next prompt is whole as well.
    assert.include(blueAgain!, both);
    // Once a member holds the question, it is not sent again.
    assert.notInclude(redAgain!, "Question:");
    assert.include(redAgain!, "New discussion entries:");
  }).pipe(Effect.provide(runtime)),
);
