import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  type ChatAttachment,
} from "@t3tools/contracts/chatAttachment";
import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import { resolveAttachmentPathById } from "../attachmentStore.ts";
import * as Config from "../config.ts";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Outbox from "../orchestration-v2/EffectOutbox.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as Cleanup from "../orchestration-v2/ResourceCleanupService.ts";
import * as Device from "../device/DeviceService.ts";
import * as Preview from "../preview/Manager.ts";
import * as Terminal from "../terminal/Manager.ts";
import * as Tasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as CommandReceipts from "../orchestration-v2/CommandReceiptStore.ts";
import * as Events from "../orchestration-v2/EventSink.ts";
import * as Projection from "../orchestration-v2/ProjectionStore.ts";
import { layer as serialization } from "../orchestration-v2/ThreadCommandExecutor.ts";
import { initializeRecoveryHistory, writeRecoveryOutcome } from "../prism/RecoveryHistory.ts";
import * as Controller from "./Controller.ts";
import * as CommandPlans from "./commandPlan.ts";
import * as Adapter from "./SchedulerAdapter.ts";
import * as Launch from "./LaunchService.ts";
import * as Round from "./RoundService.ts";
import * as Transcript from "./TranscriptService.ts";
import * as Reports from "./ReportService.ts";
import { base, input, setup } from "./controllerTestkit.ts";
import type { SpectrumState } from "./state.ts";
import { NOW } from "./testFixtures.ts";

const cleanupLayer = Cleanup.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      Layer.mock(Device.DeviceService)({}),
      Layer.mock(Preview.PreviewManager)({}),
      Layer.mock(Terminal.TerminalManager)({}),
      Layer.mock(Tasks.ScheduledTaskService)({}),
    ),
  ),
);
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
    Adapter.layer,
    Controller.layer.pipe(Layer.provideMerge(services)),
  ),
);
const selection = { instanceId: ProviderInstanceId.make("codex"), model: "test-model" };
const council = (limit: number) => ({
  ...input,
  limit,
  colors: [
    { label: "Blue", selection },
    { label: "Red", selection },
    { label: "Green", selection },
  ],
});
const LIMIT = PROVIDER_SEND_TURN_MAX_INPUT_CHARS;

type Reply = string | ReadonlyArray<string>;

const finish = Effect.fn("test.Council.finish")(function* (run: OrchestrationV2Run, reply: Reply) {
  yield* (yield* Events.EventSinkV2).write({
    events: [
      {
        id: EventId.make(`${run.id}:complete`),
        type: "run.updated",
        threadId: run.threadId,
        occurredAt: NOW,
        payload: { ...run, status: "completed", completedAt: NOW },
      },
      ...(typeof reply === "string" ? [reply] : reply).map((text, index) => ({
        id: EventId.make(`${run.id}:reply:${index}`),
        type: "message.updated" as const,
        threadId: run.threadId,
        occurredAt: NOW,
        payload: {
          id: MessageId.make(`${run.id}:reply:${index}`),
          threadId: run.threadId,
          runId: run.id,
          nodeId: null,
          createdBy: "agent" as const,
          creationSource: "provider" as const,
          role: "assistant" as const,
          text,
          attachments: [],
          streaming: false,
          createdAt: NOW,
          updatedAt: NOW,
        },
      })),
    ],
  });
});

/** The provider-turn start guard's refusal, as the incident recorded it. */
const refuse = Effect.fn("test.Council.refuse")(function* (run: OrchestrationV2Run) {
  yield* (yield* Events.EventSinkV2).write({
    events: [
      {
        id: EventId.make(`${run.id}:refused`),
        type: "turn-item.updated",
        threadId: run.threadId,
        occurredAt: NOW,
        payload: {
          id: TurnItemId.make(`${run.id}:too-long`),
          type: "error",
          threadId: run.threadId,
          runId: run.id,
          nodeId: run.rootNodeId,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "failed",
          title: "Message is too long",
          startedAt: NOW,
          completedAt: NOW,
          updatedAt: NOW,
          failure: {
            class: "validation_error",
            message:
              "Message exceeds 120,000 characters after expanding quotes. Shorten it and try again.",
            code: null,
            retryable: null,
          },
        },
      },
      {
        id: EventId.make(`${run.id}:failed`),
        type: "run.updated",
        threadId: run.threadId,
        occurredAt: NOW,
        payload: { ...run, status: "failed", completedAt: NOW },
      },
    ],
  });
  // Prism's verdict on a validation failure: no retry, so the council decides now.
  yield* writeRecoveryOutcome({
    sourceRunId: run.id,
    threadId: run.threadId,
    status: "decided",
    outcome: "not_retryable",
    reason: "non_retryable",
  });
});

/**
 * Drives a council round by round. `answer` writes each Color's reply, or returns null to
 * refuse that Color's run instead. Records every input the controller dispatched.
 */
const drive = Effect.fn("test.Council.drive")(function* (
  threadId: ThreadId,
  answer: (label: string, step: number) => Reply | null | Effect.Effect<Reply>,
) {
  const controller = yield* Controller.SpectrumController;
  const projections = yield* Projection.ProjectionStoreV2;
  const inputs: Array<{
    step: number;
    phase: string;
    label: string;
    attachments: ReadonlyArray<ChatAttachment>;
    length: number;
    text: string;
  }> = [];
  let current: SpectrumState = yield* controller.resume(threadId);
  let recorded = -1;
  while (current.status === "active" && current.round !== null) {
    const round = current.round;
    const label = (id: string) =>
      [...current.participants, ...(current.white ? [current.white] : [])].find(
        (member) => member.threadId === id,
      )!.label;
    if (round.step !== recorded) {
      recorded = round.step;
      for (const slot of round.slots) {
        const child = yield* projections.getThreadRecords(slot.threadId, ["messages"]);
        const { text, attachments } = child.messages.find(
          (message) => message.id === slot.messageId,
        )!;
        inputs.push({
          step: round.step,
          phase: round.phase,
          label: label(slot.threadId),
          attachments,
          length: text.length,
          text,
        });
      }
    }
    const slot = round.slots.find((candidate) => candidate.replyIds === null)!;
    const child = yield* projections.getThreadRecords(slot.threadId, ["runs"]);
    const run = child.runs.find((candidate) => candidate.id === slot.runId)!;
    const produced = answer(
      round.phase === "synthesis" ? "White" : label(slot.threadId),
      round.step,
    );
    const reply = Effect.isEffect(produced) ? yield* produced : produced;
    if (reply === null) yield* refuse(run);
    else yield* finish(run, reply);
    current = yield* controller.resume(threadId);
  }
  return { state: current, inputs };
});

/** White asks for another round, naming the step, until its last allowed turn. */
const continuing =
  (limit: number, reply: (label: string, step: number) => string | null) =>
  (label: string, step: number) =>
    label === "White" && step < limit * 2
      ? `CONTINUE: question after step ${step}`
      : reply(label, step);

const long = (label: string, step: number, size = 15_000) =>
  `${label} at step ${step}: ${"x".repeat(size)}`;

it.effect("a five-relay council with long answers keeps inputs flat and ends with White", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(council(5));
    const { state: ended, inputs } = yield* drive(state.threadId, continuing(5, long));
    const relay = inputs.filter((entry) => entry.phase === "relay");
    assert.strictEqual(relay.length, 5 * 3);
    for (const entry of inputs)
      assert.isBelow(entry.length, LIMIT, `${entry.label} at ${entry.step}`);
    const lengths = relay.map((entry) => entry.length);
    assert.isBelow(Math.max(...lengths) - Math.min(...lengths), 300);
    const synthesis = inputs.filter((entry) => entry.phase === "synthesis").at(-1)!;
    for (const label of ["Blue", "Red", "Green"])
      assert.include(synthesis.text, `${label} at step 9:`);
    assert.notInclude(synthesis.text, "at step 7:");
    assert.strictEqual(ended.status, "settled");
    assert.isAtMost(ended.report!.text.length, LIMIT);
    assert.isTrue(ended.report!.text.startsWith("Spectrum completed."));
    assert.include(ended.report!.text, "White at step 10:");
  }).pipe(Effect.provide(runtime)),
);

it.effect("a refused relay run ends the council with the completed rounds and its cause", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(council(3));
    const { state: ended } = yield* drive(
      state.threadId,
      continuing(3, (label, step) =>
        step === 3 && label === "Blue" ? null : `${label} said ${step}`,
      ),
    );
    assert.strictEqual(ended.status, "retired");
    const text = ended.report!.text;
    const expected =
      "Spectrum could not finish: Blue's run failed: Message exceeds 120,000 characters after expanding quotes. Shorten it and try again. What the completed rounds said follows.";
    assert.strictEqual(text.slice(0, expected.length), expected);
    for (const label of ["Blue", "Red", "Green"])
      for (const step of [0, 1]) assert.include(text, `[${label}]\n${label} said ${step}`);
  }).pipe(Effect.provide(runtime)),
);

it.effect("three long answers reach every relay and White", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(council(3));
    const { state: ended, inputs } = yield* drive(
      state.threadId,
      continuing(3, (label, step) => long(label, step, 70_000)),
    );
    assert.strictEqual(ended.status, "settled");
    assert.strictEqual(inputs.length, 15);
    for (const entry of inputs) {
      assert.isBelow(entry.length, LIMIT);
      assert.lengthOf(
        entry.attachments,
        entry.phase === "independent" ? 0 : entry.phase === "relay" ? 1 : 2,
      );
    }
    assert.include(ended.report!.text, "White at step 6:");
  }).pipe(Effect.provide(runtime)),
);

it.effect("a 140,000-character reply reaches the other member intact and White finishes", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(input);
    const reply = "é".repeat(140_000);
    const { state: ended, inputs } = yield* drive(state.threadId, (label, step) =>
      label === "Blue" && step === 0 ? reply : long(label, step),
    );
    assert.strictEqual(ended.status, "settled");
    assert.include(ended.report!.text, "White at step 2:");
    assert.lengthOf(inputs, 5);
    for (const entry of inputs) {
      assert.isBelow(entry.length, LIMIT);
      assert.lengthOf(entry.attachments, entry.step === 1 && entry.label === "Red" ? 1 : 0);
    }
    const attachment = inputs.flatMap((entry) => entry.attachments)[0]!;
    assert.deepInclude(attachment, {
      type: "file",
      source: { _tag: "pasted-text" },
      sizeBytes: 280_000,
    });
    const { attachmentsDir } = yield* Config.ServerConfig;
    const path = resolveAttachmentPathById({ attachmentsDir, attachmentId: attachment.id });
    assert.isNotNull(path);
    assert.deepStrictEqual(
      yield* (yield* FileSystem.FileSystem).readFile(path!),
      new TextEncoder().encode(reply),
    );
    const commandId = CommandId.make("delete-spectrum");
    yield* (yield* Orchestrator.OrchestratorV2).dispatch({
      type: "thread.delete",
      threadId: state.threadId,
      commandId,
    });
    const effects = yield* (yield* Outbox.EffectOutboxV2).listByCommandId(
      CommandId.make(`${commandId}:cascade:${state.participants[1]!.threadId}`),
    );
    const cleanup = yield* Cleanup.ResourceCleanupService.pipe(Effect.provide(cleanupLayer));
    for (const { request } of effects)
      if (request.type === "attachment.cleanup")
        yield* cleanup.cleanupAttachments(request.attachmentIds);
    assert.isFalse(yield* (yield* FileSystem.FileSystem).exists(path!));
  }).pipe(Effect.provide(runtime)),
);

it.effect("instructions alone over the limit refuse the whole round before dispatch", () =>
  Effect.gen(function* () {
    yield* setup;
    const state = yield* (yield* Launch.SpectrumLaunchService).register({
      ...input,
      colors: [{ label: "Blue", selection, instructions: "x".repeat(LIMIT + 1) }, input.colors[1]!],
    });
    const { state: ended, inputs } = yield* drive(state.threadId, long);
    assert.deepStrictEqual(inputs, []);
    assert.strictEqual(ended.status, "retired");
    assert.include(
      ended.report!.text,
      "Blue's independent input is over the 120,000 character limit",
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a Color start rejected for good after a complete round ends the council", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(council(3));
    const blue = state.participants[0]!.threadId;
    // A rejected receipt is final: this start can never commit, and Blue has no fallback.
    const reject = (yield* CommandReceipts.CommandReceiptStoreV2).upsert({
      commandId: CommandId.make(`spectrum:${state.threadId}:0:0:1:${blue}:start`),
      threadId: blue,
      commandType: "message.dispatch",
      acceptedAt: NOW,
      resultSequence: 0,
      status: "rejected",
      error: "The Color thread was deleted.",
    });
    const { state: ended, inputs } = yield* drive(state.threadId, (label, step) =>
      step === 0 && label === "Green"
        ? reject.pipe(Effect.orDie, Effect.as(`${label} said ${step}`))
        : `${label} said ${step}`,
    );
    assert.deepStrictEqual(
      inputs.map((entry) => entry.step),
      [0, 0, 0],
    );
    assert.strictEqual(ended.status, "retired");
    const text = ended.report!.text;
    const expected =
      "Spectrum could not finish: Blue's start was refused: The Color thread was deleted. What the completed rounds said follows.";
    assert.strictEqual(text.slice(0, expected.length), expected);
    for (const label of ["Blue", "Red", "Green"])
      assert.include(text, `[${label}]\n${label} said 0`);
  }).pipe(Effect.provide(runtime)),
);

it.effect("a pending oversized Color start from an earlier build is never dispatched", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(council(3));
    yield* (yield* Round.SpectrumRoundService).prepare(state.threadId);
    const sql = yield* SqlClient.SqlClient;
    yield* sql`UPDATE fork_spectra SET payload_json = json_set(payload_json,
      '$.outbox[0].text', ${"x".repeat(LIMIT + 1)}) WHERE thread_id = ${state.threadId}`;
    const ended = yield* (yield* Controller.SpectrumController).resume(state.threadId);
    assert.strictEqual(ended.status, "retired");
    assert.strictEqual(
      ended.report!.text,
      "Spectrum could not finish: Blue's independent input is over the 120,000 character limit.",
    );
    const projections = yield* Projection.ProjectionStoreV2;
    for (const color of ended.participants)
      assert.deepStrictEqual(
        (yield* projections.getThreadRecords(color.threadId, ["runs"])).runs,
        [],
        color.label,
      );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a failed round's own long reply never displaces the completed answers", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(council(3));
    const { state: ended } = yield* drive(state.threadId, (label, step) =>
      step === 0
        ? long(label, step, 30_000)
        : label === "Blue"
          ? long(label, step, 100_000)
          : label === "Red"
            ? null
            : `${label} said ${step}`,
    );
    assert.strictEqual(ended.status, "retired");
    const text = ended.report!.text;
    assert.isAtMost(text.length, LIMIT);
    for (const label of ["Blue", "Red", "Green"])
      assert.include(text, `[${label}]\n${long(label, 0, 30_000)}`);
    assert.notInclude(text, "Blue at step 1:");
  }).pipe(Effect.provide(runtime)),
);

const run = Effect.fn("test.Council.run")(function* (
  limit: number,
  white: (step: number) => Reply | Effect.Effect<Reply>,
) {
  yield* setup;
  yield* initializeRecoveryHistory;
  const state = yield* (yield* Launch.SpectrumLaunchService).register(council(limit));
  const driven = yield* drive(state.threadId, (label, step) =>
    label === "White" ? white(step) : `${label} said ${step}`,
  );
  const { messages } = yield* (yield* Projection.ProjectionStoreV2).getThreadRecords(
    state.threadId,
    ["messages"],
  );
  return {
    ...driven,
    phases: [...new Set(driven.inputs.map((entry) => `${entry.step}:${entry.phase}`))],
    transcript: messages.map((message) => message.text),
    whites: driven.inputs.filter((entry) => entry.phase === "synthesis").map((entry) => entry.text),
  };
});

it.effect("a one-relay council never offers White another round", () =>
  Effect.gen(function* () {
    const { state, phases, whites } = yield* run(1, () => "Final answer.");
    assert.deepStrictEqual(phases, ["0:independent", "1:relay", "2:synthesis"]);
    assert.notInclude(whites[0], "CONTINUE:");
    assert.include(whites[0], input.question);
    assert.strictEqual(state.status, "settled");
    assert.include(state.report!.text, "[White]\nFinal answer.");
  }).pipe(Effect.provide(runtime)),
);

it.effect("White's synthesis after the first relay ends a council with rounds left", () =>
  Effect.gen(function* () {
    // Only a leading CONTINUE: asks for more, so a malformed request completes too.
    const { state, phases, whites } = yield* run(3, () => "Final answer. CONTINUE: is not needed.");
    assert.deepStrictEqual(phases, ["0:independent", "1:relay", "2:synthesis"]);
    assert.include(whites[0], "CONTINUE:");
    assert.include(whites[0], "reply round 1 of at most 3");
    assert.strictEqual(state.status, "settled");
    assert.include(state.report!.text, "Final answer. CONTINUE: is not needed.");
  }).pipe(Effect.provide(runtime)),
);

it.effect("CONTINUE: runs a focused relay, then White reads only what its thread lacks", () =>
  Effect.gen(function* () {
    // A user message that arrives while White decides must reach the Colors and White once each.
    const interrupt = Effect.gen(function* () {
      yield* (yield* Orchestrator.OrchestratorV2).dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("mid-gate"),
        messageId: MessageId.make("mid-gate"),
        threadId: input.threadId,
        text: "Consider cost too.",
        attachments: [],
        createdBy: "user",
        creationSource: "web",
        dispatchMode: { type: "start_immediately" },
      });
      return "\n CONTINUE: Which cache survives a restart?";
    }).pipe(Effect.orDie);
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const { state, inputs, phases, transcript, whites } = yield* run(2, (step) =>
      step === 2
        ? interrupt.pipe(Effect.provideService(Orchestrator.OrchestratorV2, orchestrator))
        : "Final answer.",
    );
    assert.deepStrictEqual(phases, [
      "0:independent",
      "1:relay",
      "2:synthesis",
      "3:relay",
      "4:synthesis",
    ]);
    const blue = inputs.find((entry) => entry.step === 3 && entry.label === "Blue")!.text;
    for (const part of [
      "Which cache survives a restart?",
      "Red said 1",
      "Green said 1",
      "Consider cost too.",
    ])
      assert.include(blue, part);
    for (const part of ["Blue said", "said 0", "CONTINUE:", input.question])
      assert.notInclude(blue, part);
    const last = whites[1]!;
    for (const part of ["Blue said 3", "Red said 3", "Green said 3", "Consider cost too."])
      assert.include(last, part);
    for (const part of ["said 0", "said 1", "Which cache", "CONTINUE:", input.question])
      assert.notInclude(last, part);
    assert.include(transcript, "[White]\nWhich cache survives a restart?");
    assert.strictEqual(state.status, "settled");
    assert.include(state.report!.text, "[White]\nFinal answer.");
    assert.notInclude(state.report!.text, "Which cache");
  }).pipe(Effect.provide(runtime)),
);

it.effect("CONTINUE: in a later message of an untagged reply runs a relay", () =>
  Effect.gen(function* () {
    const { state, inputs, transcript } = yield* run(2, (step) =>
      step === 2 ? ["Checking.", "CONTINUE: Which cache?"] : "Final answer.",
    );
    assert.strictEqual(state.status, "settled");
    const blue = inputs.find((entry) => entry.step === 3 && entry.label === "Blue")!.text;
    assert.include(blue, "Which cache?");
    assert.include(transcript, "[White]\nWhich cache?");
    assert.notInclude(transcript.join("\n"), "[White]\nChecking.");
  }).pipe(Effect.provide(runtime)),
);

it.effect.each(["Final answer.", "CONTINUE: Which cache?"])(
  "a bare CONTINUE: before the limit is re-asked, and White may reply %j",
  (reply) =>
    Effect.gen(function* () {
      const asked = reply.startsWith("CONTINUE:");
      const { state, phases, inputs, transcript, whites } = yield* run(3, (step) =>
        step === 2 ? "CONTINUE:" : step === 3 ? reply : "Final answer.",
      );
      assert.deepStrictEqual(phases, [
        "0:independent",
        "1:relay",
        "2:synthesis",
        "3:synthesis",
        ...(asked ? ["4:relay", "5:synthesis"] : []),
      ]);
      assert.include(whites[1], "asked nothing");
      assert.notInclude(whites[1], "limit is reached");
      if (asked) {
        // The relay after the re-ask still reads the answers White was deciding on.
        const blue = inputs.find((entry) => entry.step === 4 && entry.label === "Blue")!.text;
        for (const part of ["Which cache?", "Red said 1", "Green said 1"])
          assert.include(blue, part);
      }
      assert.strictEqual(state.status, "settled");
      assert.include(state.report!.text, "[White]\nFinal answer.");
      assert.notInclude(transcript.join("\n"), "CONTINUE:");
    }).pipe(Effect.provide(runtime)),
);

it.effect("a second bare CONTINUE: before the limit fails the council", () =>
  Effect.gen(function* () {
    const { state, phases } = yield* run(3, () => "CONTINUE:");
    assert.deepStrictEqual(phases, ["0:independent", "1:relay", "2:synthesis", "3:synthesis"]);
    assert.strictEqual(state.status, "retired");
    const text = state.report!.text;
    assert.include(text, "White asked for another reply round without any question twice");
    assert.notInclude(text, "Spectrum completed.");
    assert.notInclude(text, "CONTINUE:");
  }).pipe(Effect.provide(runtime)),
);

it.effect("a narrated CONTINUE: at the limit is re-asked, not taken as the synthesis", () =>
  Effect.gen(function* () {
    const { state, phases } = yield* run(1, (step) =>
      step === 2 ? ["Checking.", "CONTINUE: Check the migration."] : "Final answer.",
    );
    assert.deepStrictEqual(phases, ["0:independent", "1:relay", "2:synthesis", "3:synthesis"]);
    assert.include(state.report!.text, "[White]\nFinal answer.");
  }).pipe(Effect.provide(runtime)),
);

it.effect.each(["continue: use plan A"])(
  "White's reply %j before the limit spends no relay",
  (text) =>
    Effect.gen(function* () {
      const { state, phases } = yield* run(3, () => text);
      assert.deepStrictEqual(phases, ["0:independent", "1:relay", "2:synthesis"]);
      assert.strictEqual(state.status, "settled");
      assert.include(state.report!.text, `[White]\n${text}`);
    }).pipe(Effect.provide(runtime)),
);

it.effect("CONTINUE: at the limit gets one re-ask, whose synthesis is the report", () =>
  Effect.gen(function* () {
    const { state, phases, transcript, whites } = yield* run(1, (step) =>
      step === 2 ? "CONTINUE: Check the migration first." : "Final answer.",
    );
    assert.deepStrictEqual(phases, ["0:independent", "1:relay", "2:synthesis", "3:synthesis"]);
    assert.include(whites[1], "without CONTINUE:");
    assert.strictEqual(state.status, "settled");
    assert.include(state.report!.text, "Spectrum completed.");
    assert.include(state.report!.text, "[White]\nFinal answer.");
    assert.notInclude(transcript.join("\n"), "Check the migration first.");
  }).pipe(Effect.provide(runtime)),
);

it.effect("a second CONTINUE: at the limit fails the council with its completed rounds", () =>
  Effect.gen(function* () {
    const { state, phases } = yield* run(2, (step) => `CONTINUE: Question ${step}.`);
    assert.deepStrictEqual(phases, [
      "0:independent",
      "1:relay",
      "2:synthesis",
      "3:relay",
      "4:synthesis",
      "5:synthesis",
    ]);
    assert.strictEqual(state.status, "retired");
    const text = state.report!.text;
    assert.include(text, "Spectrum could not finish: White asked for another reply round");
    assert.notInclude(text, "Spectrum completed.");
    for (const label of ["Blue", "Red", "Green"])
      assert.include(text, `[${label}]\n${label} said 3`);
    for (const refused of ["Question 4.", "Question 5."]) assert.notInclude(text, refused);
  }).pipe(Effect.provide(runtime)),
);
