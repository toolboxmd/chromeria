import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  IsoDateTime,
  MessageId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
  type NodeId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Events from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as Projection from "../orchestration-v2/ProjectionStore.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import { layer as serialization } from "../orchestration-v2/ThreadCommandExecutor.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import * as Mcp from "../mcp/OrchestratorMcpService.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as Providers from "../provider/ProviderRegistry.ts";
import { initializeRecoveryHistory } from "../prism/RecoveryHistory.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import { reportsFence } from "../scheduledTaskChecks/handoff.ts";
import { ensureCheckSchema, writeCheckState } from "../scheduledTaskChecks/store.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as Settings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as CommandPlans from "./commandPlan.ts";
import * as Controller from "./Controller.ts";
import { base, input, setup, spareInstanceId } from "./controllerTestkit.ts";
import * as DelegatedTask from "./delegatedTask.ts";
import * as Launch from "./LaunchService.ts";
import * as McpInterrupt from "./mcpInterrupt.ts";
import * as Reports from "./ReportService.ts";
import * as Round from "./RoundService.ts";
import * as Adapter from "./SchedulerAdapter.ts";
import { readSpectrum } from "./store.ts";
import { makeRun, NOW } from "./testFixtures.ts";
import * as Transcript from "./TranscriptService.ts";

const dependencies = Layer.mergeAll(base, serialization);
const services = Layer.mergeAll(
  Launch.layer.pipe(Layer.provide(Layer.mock(BareLaunch.BareLaunch)({}))),
  Round.layer,
  Transcript.layer,
  Reports.layer,
).pipe(Layer.provideMerge(dependencies));
const spectrum = Layer.mergeAll(
  CommandPlans.layer.pipe(Layer.provide(dependencies)),
  DelegatedTask.statusLayer.pipe(Layer.provide(dependencies)),
  McpInterrupt.layer.pipe(Layer.provide(dependencies)),
  Adapter.layer,
  Controller.layer.pipe(Layer.provideMerge(services)),
);
const runtime = Layer.fresh(
  Mcp.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(BareLaunch.BareLaunch)({}),
        Layer.mock(RemoteDelegation.RemoteDelegation)({}),
        Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
        Layer.mock(GitVcsDriver.GitVcsDriver)({}),
        Layer.mock(ProjectService.ProjectService)({}),
        Layer.mock(SecretRequests.SecretRequests)({}),
        Layer.mock(ScheduledTaskService.ScheduledTaskService)({}),
        Settings.layerTest(),
        Layer.merge(NodeServices.layer, NodeCrypto.layer),
      ),
    ),
    Layer.provideMerge(spectrum),
  ),
);

const scopeOf = (threadId: ThreadId): McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment:spectrum-task"),
  requestNamespace: `provider-session:${threadId}`,
  thread: {
    threadId,
    providerSessionId: `provider-session:${threadId}`,
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
});
const callerScope = scopeOf(input.callerThreadId);
const agentStart = { ...input, delegatedTask: true };
const read = (id: ThreadId) => readSpectrum(id).pipe(Effect.map(Option.getOrThrow));

const ended = Effect.fn("test.SpectrumTask.ended")(function* (
  run: OrchestrationV2Run,
  status: "completed",
  text?: string,
) {
  yield* (yield* Events.EventSinkV2).write({
    events: [
      {
        id: EventId.make(`${run.id}:${status}`),
        type: "run.updated",
        threadId: run.threadId,
        occurredAt: NOW,
        payload: { ...run, status, completedAt: NOW },
      },
      ...(text === undefined
        ? []
        : [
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
                text,
                attachments: [],
                streaming: false,
                createdAt: NOW,
                updatedAt: NOW,
              },
            },
          ]),
    ],
  });
});

/** A Color run that lost its work and whose native restart declined ends the Spectrum as failed. */
const declinedRestart = Effect.fn("test.SpectrumTask.declinedRestart")(function* (
  run: OrchestrationV2Run,
) {
  const commandId = CommandId.make(`command:runtime-reconcile:fixture:${run.id}`);
  const effectId = `effect:restart-continuation:${run.id}`;
  yield* (yield* Events.EventSinkV2).commitCommand({
    commandId,
    threadId: run.threadId,
    commandType: "fixture",
    acceptedAt: NOW,
    events: [
      {
        id: EventId.make(`${run.id}:lost-work`),
        type: "run.updated",
        threadId: run.threadId,
        occurredAt: NOW,
        payload: {
          ...run,
          status: "cancelled",
          completedAt: NOW,
          restartCancelledBackgroundWork: [{ kind: "monitor", id: "lost", label: "Awaited work" }],
        },
      },
    ],
    effects: [
      {
        id: effectId,
        commandId,
        threadId: run.threadId,
        request: { type: "provider-runtime.continue", sourceRunId: run.id },
      },
    ],
  });
  const sql = yield* SqlClient.SqlClient;
  yield* sql`UPDATE orchestration_v2_effect_outbox SET status='succeeded' WHERE effect_id=${effectId}`;
});

/** Answers every open slot until the Spectrum leaves the active state. */
const runToReport = Effect.fn("test.SpectrumTask.runToReport")(function* (threadId: ThreadId) {
  const controller = yield* Controller.SpectrumController;
  const projections = yield* Projection.ProjectionStoreV2;
  let current = yield* controller.resume(threadId);
  while (current.status === "active") {
    const slot = current.round!.slots.find((candidate) => candidate.replyIds === null)!;
    const child = yield* projections.getThreadRecords(slot.threadId, ["runs"]);
    yield* ended(
      child.runs.find((run) => run.id === slot.runId)!,
      "completed",
      "reply",
    );
    current = yield* controller.resume(threadId);
  }
  return current;
});

const taskEvents = Effect.fn("test.SpectrumTask.events")(function* (taskId: NodeId) {
  const stored = yield* (yield* EventStore.EventStoreV2)
    .read({ afterSequence: 0, limit: 10_000 })
    .pipe(Stream.runCollect);
  return Array.from(stored).filter(
    (row) => row.event.type === "subagent.updated" && row.event.payload.id === taskId,
  );
});

const resumeCaller = Effect.fn("test.SpectrumTask.resumeCaller")(function* (
  caller: Effect.Success<typeof setup>,
) {
  const token = CommandId.make("caller:restart:stop");
  yield* (yield* Events.EventSinkV2).write({
    events: [
      {
        id: EventId.make("caller:resumed"),
        type: "thread.metadata-updated",
        threadId: caller.id,
        occurredAt: NOW,
        payload: { ...caller, forkRetirement: { token }, forkResumedRetirements: [token] },
      },
    ],
  });
});

it.effect(
  "an agent-started council from a resumed caller is its delegated task until the report, which is the only wake",
  () =>
    Effect.gen(function* () {
      yield* resumeCaller(yield* setup);
      yield* initializeRecoveryHistory;
      const launch = yield* Launch.SpectrumLaunchService;
      const service = yield* Mcp.OrchestratorMcpService;
      const projections = yield* Projection.ProjectionStoreV2;
      const state = yield* launch.register(agentStart);
      const taskId = state.delegatedTaskId!;
      assert.isNotNull(state.delegatedTaskId);
      assert.deepStrictEqual(yield* launch.register(agentStart), state);
      assert.strictEqual((yield* taskEvents(taskId)).length, 1);
      const rows = (yield* projections.getThreadRecords(input.callerThreadId, ["subagents"]))
        .subagents;
      assert.deepStrictEqual(
        rows.map((task) => [task.id, task.origin, task.childThreadId, task.status]),
        [[taskId, "app_owned", state.threadId, "running"]],
      );

      const working = yield* service.taskStatus(callerScope, taskId);
      assert.strictEqual(working.status, "running");
      assert.strictEqual(working.childThreadId, state.threadId);
      assert.isNull(working.summary);

      const other = ThreadId.make("unrelated");
      const caller = yield* projections.getThread(input.callerThreadId);
      yield* (yield* Events.EventSinkV2).write({
        events: [
          {
            id: EventId.make("unrelated:create"),
            type: "thread.created",
            threadId: other,
            occurredAt: NOW,
            payload: {
              ...caller,
              id: other,
              lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: other },
            },
          },
        ],
      });
      const denied = yield* service.taskStatus(scopeOf(other), taskId).pipe(Effect.flip);
      assert.strictEqual(denied.code, "task_not_found");

      const settled = yield* runToReport(state.threadId);
      assert.strictEqual(settled.status, "settled");
      const done = yield* service.taskStatus(callerScope, taskId);
      assert.strictEqual(done.status, "completed");
      assert.strictEqual(done.summary, settled.report!.text);
      assert.isTrue(done.summary!.startsWith("Spectrum completed."));

      const records = yield* projections.getThreadRecords(input.callerThreadId, [
        "runs",
        "messages",
      ]);
      const reportRun = records.runs.find(
        (run) => run.userMessageId === settled.report!.messageId,
      )!;
      yield* ended(reportRun, "completed", "Report acknowledged.");
      yield* service.taskStatus(callerScope, taskId);
      const after = yield* projections.getThreadRecords(input.callerThreadId, ["messages", "runs"]);
      assert.deepStrictEqual(
        after.messages.filter((message) => message.role === "user").map((message) => message.id),
        [settled.report!.messageId],
      );
      assert.strictEqual(after.runs.length, 1);
    }).pipe(Effect.provide(runtime)),
);

it.effect("a user-started Spectrum has no delegated task row", () =>
  Effect.gen(function* () {
    yield* setup;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(input);
    assert.isNull(state.delegatedTaskId);
    const projections = yield* Projection.ProjectionStoreV2;
    assert.deepStrictEqual(
      (yield* projections.getThreadRecords(input.callerThreadId, ["subagents"])).subagents,
      [],
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("task_cancel stops a Spectrum task mid-round and cancels every Color run", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(agentStart);
    const taskId = state.delegatedTaskId!;
    const controller = yield* Controller.SpectrumController;
    const running = yield* controller.resume(state.threadId);
    assert.isTrue(running.round!.slots.every((slot) => slot.runId !== null));
    const service = yield* Mcp.OrchestratorMcpService;
    const cancelled = yield* service.cancelTask(callerScope, { taskId });
    assert.strictEqual(cancelled.status, "cancel_requested");
    const retired = yield* controller.resume(state.threadId);
    assert.strictEqual(retired.status, "retired");
    const projections = yield* Projection.ProjectionStoreV2;
    for (const color of retired.participants) {
      const child = yield* projections.getThreadRecords(color.threadId, ["runs"]);
      assert.isNotEmpty(child.runs);
      assert.isTrue(
        child.runs.every((run) =>
          ["completed", "failed", "interrupted", "cancelled", "rolled_back"].includes(run.status),
        ),
      );
    }
    const status = yield* service.taskStatus(callerScope, taskId);
    assert.strictEqual(status.status, "cancelled");
    assert.strictEqual(status.summary, "Spectrum stopped.");
  }).pipe(Effect.provide(runtime)),
);

it.effect("task_cancel stops a Spectrum task that has no Color run between rounds", () =>
  Effect.gen(function* () {
    yield* setup;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(agentStart);
    const service = yield* Mcp.OrchestratorMcpService;
    const cancelled = yield* service.cancelTask(callerScope, { taskId: state.delegatedTaskId! });
    assert.strictEqual(cancelled.status, "cancel_requested");
    assert.strictEqual((yield* read(state.threadId)).status, "retired");
    const status = yield* service.taskStatus(callerScope, state.delegatedTaskId!);
    assert.strictEqual(status.status, "cancelled");
    assert.strictEqual(status.summary, "Spectrum stopped.");
  }).pipe(Effect.provide(runtime)),
);

it.effect("a failed Color and a retired caller each leave a terminal row with a result", () =>
  Effect.gen(function* () {
    const caller = yield* setup;
    yield* initializeRecoveryHistory;
    const launch = yield* Launch.SpectrumLaunchService;
    const service = yield* Mcp.OrchestratorMcpService;
    const controller = yield* Controller.SpectrumController;
    const projections = yield* Projection.ProjectionStoreV2;

    const failing = yield* launch.register(agentStart);
    const slot = (yield* controller.resume(failing.threadId)).round!.slots[0]!;
    const child = yield* projections.getThreadRecords(slot.threadId, ["runs"]);
    yield* declinedRestart(child.runs.find((run) => run.id === slot.runId)!);
    assert.strictEqual((yield* controller.resume(failing.threadId)).status, "retired");
    const failed = yield* service.taskStatus(callerScope, failing.delegatedTaskId!);
    assert.strictEqual(failed.status, "failed");
    assert.strictEqual(failed.summary, "Spectrum could not finish: Blue's run was cancelled.");

    const retiring = yield* launch.register({
      ...agentStart,
      commandId: CommandId.make("register:retiring"),
      threadId: ThreadId.make("spectrum:retiring"),
    });
    yield* (yield* Events.EventSinkV2).write({
      events: [
        {
          id: EventId.make("caller:retire"),
          type: "thread.metadata-updated",
          threadId: caller.id,
          occurredAt: NOW,
          payload: {
            ...(yield* projections.getThread(caller.id)),
            forkRetirement: { token: CommandId.make("caller:stop") },
          },
        },
      ],
    });
    assert.strictEqual((yield* controller.resume(retiring.threadId)).status, "retired");
    const retired = yield* service.taskStatus(callerScope, retiring.delegatedTaskId!);
    assert.strictEqual(retired.status, "cancelled");
    assert.strictEqual(retired.summary, "Spectrum stopped.");
  }).pipe(Effect.provide(runtime)),
);

it.effect(
  "a Color refused before its run commits starts on its slot's fallback, never retrying the refused one",
  () =>
    Effect.gen(function* () {
      yield* setup;
      yield* initializeRecoveryHistory;
      const codex = ProviderInstanceId.make("codex");
      const spare = { instanceId: spareInstanceId, model: "test-model" };
      const state = yield* (yield* Launch.SpectrumLaunchService).register({
        ...agentStart,
        colors: [
          {
            label: "Blue",
            selection: { instanceId: codex, model: "test-model" },
            fallbacks: [{ selection: spare }],
          },
          {
            label: "Red",
            // Unavailable at registration: the slot starts on its fallback instead.
            selection: { instanceId: ProviderInstanceId.make("missing"), model: "test-model" },
            fallbacks: [{ selection: spare }],
          },
        ],
      });
      assert.deepStrictEqual(state.participants[1]!.selection, spare);
      assert.deepStrictEqual(state.participants[1]!.attempted, [
        { instanceId: ProviderInstanceId.make("missing"), model: "test-model" },
      ]);
      const projections = yield* Projection.ProjectionStoreV2;
      const projectId = (yield* projections.getThread(state.threadId)).projectId;
      const gate = Layer.fresh(Threads.layer).pipe(
        Layer.provideMerge(
          Settings.layerTest({
            providerInstances: {
              [codex]: { driver: ProviderDriverKind.make("codex"), enabled: true },
              [spareInstanceId]: { driver: ProviderDriverKind.make("codex"), enabled: true },
            },
            projectSettingsOverrides: {
              [projectId]: { providerInstances: { [codex]: { enabled: false } } },
            },
          }),
        ),
      );
      const blue = state.participants[0]!.threadId;
      yield* Effect.gen(function* () {
        const rounds = yield* Round.SpectrumRoundService;
        const prepared = yield* rounds.prepare(state.threadId);
        const refused = prepared.outbox.find(
          (command) => command.type === "message.dispatch" && command.threadId === blue,
        )!;
        const started = yield* rounds.dispatch(state.threadId, refused.commandId);
        const color = started.participants[0]!;
        assert.deepStrictEqual(color.selection, spare);
        assert.deepStrictEqual(color.attempted, [{ instanceId: codex, model: "test-model" }]);
        assert.deepStrictEqual(color.fallbacks, []);
        const slot = started.round!.slots.find((candidate) => candidate.threadId === blue)!;
        assert.notStrictEqual(slot.commandId, refused.commandId);
        assert.isNotNull(slot.runId);
        // A restarted controller reads the persisted choice and never re-sends the refused start.
        yield* Effect.gen(function* () {
          yield* (yield* Controller.SpectrumController).resume(state.threadId);
        }).pipe(Effect.provide(Layer.fresh(Controller.layer)));
        const runs = (yield* projections.getThreadRecords(blue, ["runs"])).runs;
        assert.deepStrictEqual(
          runs.map((run) => run.modelSelection.instanceId),
          [spareInstanceId],
        );
        assert.deepStrictEqual((yield* read(state.threadId)).participants[0]!.attempted, [
          { instanceId: codex, model: "test-model" },
        ]);
      }).pipe(Effect.provide(Layer.fresh(Round.layer).pipe(Layer.provideMerge(gate))));
    }).pipe(Effect.provide(runtime)),
);

const isRoundRefused = Schema.is(Round.SpectrumRoundRefused);

it.effect.each(
  (["Color", "White"] as const).flatMap((member) =>
    [
      { id: "serviceTier", value: true, error: "must be one of" },
      { id: "serviceTier", value: "unsupported", error: "must be one of" },
      { id: "unknown", value: "priority", error: "Unknown option" },
      { id: "serviceTier", value: "priority", error: null },
    ].map((option) => ({ member, option, label: `${option.id}=${option.value}` })),
  ),
)("a delayed $member fallback validates advertised options: $label", ({ member, option }) =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const codex = ProviderInstanceId.make("codex");
    const primary = { instanceId: codex, model: "test-model" };
    const spare = { instanceId: spareInstanceId, model: "test-model" };
    const backup = { ...spare, options: [{ id: option.id, value: option.value }] };
    const unavailable = [
      { instanceId: ProviderInstanceId.make("missing"), model: "test-model" },
      { ...spare, model: "missing-model" },
    ];
    // Unavailable backups are admitted now and skipped later; malformed options stop the start
    // even when another valid candidate remains.
    const fallbacks = option.error === null ? [...unavailable, backup] : [backup, spare];
    const slot = { primary, fallbacks };
    const providers = yield* Providers.ProviderRegistry;
    const catalog = Layer.succeed(Providers.ProviderRegistry, {
      ...providers,
      getProviders: providers.getProviders.pipe(
        Effect.map((entries) =>
          entries.map((provider) => ({
            ...provider,
            models: provider.models.map((model) => ({
              ...model,
              capabilities: {
                ...model.capabilities,
                optionDescriptors: [
                  {
                    id: "serviceTier",
                    label: "Speed",
                    type: "select" as const,
                    options: [
                      { id: "standard", label: "Standard" },
                      { id: "priority", label: "Fast" },
                    ],
                  },
                ],
              },
            })),
          })),
        ),
      ),
    });
    // Load saved Colors, including their unchecked backups, through the real settings seam.
    const saved = Settings.layerTest({
      spectrum: {
        slots: [
          {
            label: "Blue",
            ...(member === "Color" ? slot : { primary: spare, fallbacks: [] }),
          },
          { label: "Red", primary: spare, fallbacks: [] },
        ],
        white: member === "White" ? slot : { primary: spare, fallbacks: [] },
      },
    });
    const { colors: _colors, moderator: _moderator, ...request } = agentStart;
    const state = yield* Effect.gen(function* () {
      return yield* (yield* Launch.SpectrumLaunchService).register(request);
    }).pipe(
      Effect.provide(Layer.fresh(Launch.layer).pipe(Layer.provide(Layer.mergeAll(saved, catalog)))),
    );
    const target = member === "White" ? state.white! : state.participants[0]!;
    assert.deepStrictEqual(target.selection, primary);
    assert.deepStrictEqual(target.fallbacks, fallbacks);
    const projections = yield* Projection.ProjectionStoreV2;
    const projectId = (yield* projections.getThread(state.threadId)).projectId;
    const gate = Layer.fresh(Threads.layer).pipe(
      Layer.provideMerge(
        Settings.layerTest({
          providerInstances: {
            [codex]: { driver: ProviderDriverKind.make("codex"), enabled: true },
            [spareInstanceId]: { driver: ProviderDriverKind.make("codex"), enabled: true },
          },
          projectSettingsOverrides: {
            [projectId]: { providerInstances: { [codex]: { enabled: false } } },
          },
        }),
      ),
    );
    yield* Effect.gen(function* () {
      const rounds = yield* Round.SpectrumRoundService;
      const result = yield* Effect.gen(function* () {
        if (member === "Color") {
          const prepared = yield* rounds.prepare(state.threadId);
          return yield* rounds.dispatch(
            state.threadId,
            prepared.outbox.find(
              (command) =>
                command.type === "message.dispatch" && command.threadId === target.threadId,
            )!.commandId,
          );
        }
        const controller = yield* Controller.SpectrumController;
        let current = yield* controller.resume(state.threadId);
        // Complete the real council rounds so White reaches its own dispatch seam.
        for (const step of [0, 1]) {
          assert.strictEqual(current.round!.step, step);
          for (const slot of current.round!.slots) {
            const records = yield* projections.getThreadRecords(slot.threadId, ["runs"]);
            yield* ended(
              records.runs.find((run) => run.id === slot.runId)!,
              "completed",
              "reply",
            );
          }
          current = yield* controller.resume(state.threadId);
        }
        return current;
      }).pipe(Effect.result);
      const runs = (yield* projections.getThreadRecords(target.threadId, ["runs"])).runs;
      const persisted = yield* read(state.threadId);
      const selected = member === "White" ? persisted.white! : persisted.participants[0]!;
      // Both cases must reach the delayed fallback, after the initially valid primary refuses.
      assert.deepStrictEqual(
        selected.attempted,
        option.error === null ? [primary, ...unavailable] : [primary],
      );
      if (option.error === null) {
        assert.strictEqual(result._tag, "Success");
        assert.deepStrictEqual(
          runs.map((run) => run.modelSelection),
          [backup],
        );
      } else if (member === "Color") {
        // The malformed candidate stops this start for good; it never skips to the next one.
        assert.strictEqual(result._tag, "Failure");
        if (result._tag !== "Failure") return;
        assert.isTrue(isRoundRefused(result.failure));
        if (!isRoundRefused(result.failure)) return;
        assert.include(result.failure.cause, option.error);
      } else {
        // White's start can never run, so the council ends with its cause and the rounds' answers.
        assert.strictEqual(result._tag, "Success");
        if (result._tag !== "Success") return;
        assert.strictEqual(result.success.status, "retired");
        assert.include(result.success.report!.text, "White's start was refused:");
        assert.include(result.success.report!.text, option.error);
        assert.deepStrictEqual(runs, []);
      }
    }).pipe(
      Effect.provide(
        Layer.fresh(Controller.layer).pipe(
          Layer.provideMerge(
            Layer.fresh(Round.layer).pipe(Layer.provideMerge(Layer.mergeAll(gate, catalog))),
          ),
        ),
      ),
    );
  }).pipe(Effect.provide(runtime)),
);

it.effect("a Spectrum task of a scheduled run still holds that run until its report lands", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    yield* ensureCheckSchema;
    const originMessage = MessageId.make("scheduler:origin");
    const origin = makeRun(
      {
        threadId: input.callerThreadId,
        commandId: CommandId.make("scheduler:send"),
        messageId: originMessage,
        runId: null,
        replyIds: null,
      },
      { id: RunId.make("scheduler:caller-run"), status: "completed", completedAt: NOW },
    );
    yield* (yield* Events.EventSinkV2).write({
      events: [
        {
          id: EventId.make("scheduler:origin"),
          type: "run.created",
          threadId: origin.threadId,
          occurredAt: NOW,
          payload: origin,
        },
      ],
    });
    yield* writeCheckState(null, {
      version: 1,
      taskId: ScheduledTaskId.make("scheduler:task"),
      revision: 0,
      kind: "agent",
      command: null,
      role: null,
      lane: null,
      checks: [],
      runs: [
        {
          id: "scheduler:run",
          slot: DateTime.formatIso(NOW),
          checkVersion: null,
          threadId: origin.threadId,
          checkCwd: null,
          stage: "running",
          attempt: 0,
          retryAt: null,
          hasWork: true,
          sends: [
            {
              index: 0,
              commandId: CommandId.make("scheduler:send"),
              messageId: originMessage,
              kind: "start",
              createdAt: DateTime.formatIso(NOW),
            },
          ],
          error: null,
          check: null,
        },
      ],
      failureStreak: 0,
      lastError: null,
      lastSuccessfulRunId: null,
    });
    const state = yield* (yield* Launch.SpectrumLaunchService).register({
      ...agentStart,
      callerRunId: origin.id,
    });
    assert.strictEqual(state.schedulerRunId, "scheduler:run");
    const projections = yield* Projection.ProjectionStoreV2;
    const row = (yield* projections.getThreadRecords(input.callerThreadId, ["subagents"]))
      .subagents[0]!;
    assert.strictEqual(row.runId, origin.id);
    assert.deepStrictEqual(yield* reportsFence("scheduler:run"), { kind: "waiting" });
    const settled = yield* runToReport(state.threadId);
    // The row already reads done; the scheduler still waits on the report itself.
    assert.strictEqual(
      (yield* (yield* Mcp.OrchestratorMcpService).taskStatus(callerScope, state.delegatedTaskId!))
        .status,
      "completed",
    );
    assert.deepStrictEqual(yield* reportsFence("scheduler:run"), { kind: "waiting" });
    const caller = yield* projections.getThreadRecords(origin.threadId, ["runs"]);
    const reportRun = caller.runs.find((run) => run.userMessageId === settled.report!.messageId)!;
    yield* ended(reportRun, "completed", "Report acknowledged.");
    assert.deepStrictEqual(yield* reportsFence("scheduler:run"), { kind: "released" });
  }).pipe(Effect.provide(runtime)),
);

const reportReachedCaller = Effect.fn("test.SpectrumTask.reportReachedCaller")(function* (
  threadId: ThreadId,
) {
  const delivered = yield* (yield* Reports.SpectrumReportService).deliver(threadId);
  const caller = yield* (yield* Projection.ProjectionStoreV2).getThreadRecords(
    input.callerThreadId,
    ["runs"],
  );
  return caller.runs.some((run) => run.userMessageId === delivered.report!.messageId);
});

it.effect("task_cancel after the report settles stops nothing and keeps the report's wake", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(agentStart);
    const settled = yield* (yield* Reports.SpectrumReportService).settle(
      state.threadId,
      "Spectrum completed.\n\nThe answer.",
    );
    const service = yield* Mcp.OrchestratorMcpService;
    const cancelled = yield* service.cancelTask(callerScope, { taskId: state.delegatedTaskId! });
    assert.strictEqual(cancelled.status, "completed");
    const after = yield* read(state.threadId);
    assert.strictEqual(after.status, "settled");
    assert.isTrue(after.outbox.some((command) => command.commandId === settled.report!.commandId));
    assert.isTrue(yield* reportReachedCaller(state.threadId));
  }).pipe(Effect.provide(runtime)),
);

it.effect("a Stop planned after the report settles still delivers that report", () =>
  Effect.gen(function* () {
    yield* setup;
    yield* initializeRecoveryHistory;
    const state = yield* (yield* Launch.SpectrumLaunchService).register(agentStart);
    yield* (yield* Reports.SpectrumReportService).settle(
      state.threadId,
      "Spectrum completed.\n\nThe answer.",
    );
    yield* (yield* Orchestrator.OrchestratorV2).dispatch({
      type: "thread.stop",
      threadId: state.threadId,
      commandId: CommandId.make("late:stop"),
    });
    assert.strictEqual((yield* read(state.threadId)).status, "retired");
    assert.isTrue(yield* reportReachedCaller(state.threadId));
    const status = yield* (yield* Mcp.OrchestratorMcpService).taskStatus(
      callerScope,
      state.delegatedTaskId!,
    );
    assert.strictEqual(status.status, "completed");
  }).pipe(Effect.provide(runtime)),
);

it.effect(
  "task_cancel racing the report's settle returns the settled status and stops nothing",
  () =>
    Effect.gen(function* () {
      yield* setup;
      yield* initializeRecoveryHistory;
      const state = yield* (yield* Launch.SpectrumLaunchService).register(agentStart);
      const reports = yield* Reports.SpectrumReportService;
      const hook = yield* McpInterrupt.SpectrumMcpInterrupt;
      // Settle commits after cancelTask has read the task as running, before the hook runs.
      const cancelled = yield* (yield* Mcp.OrchestratorMcpService)
        .cancelTask(callerScope, { taskId: state.delegatedTaskId! })
        .pipe(
          Effect.provideService(McpInterrupt.SpectrumMcpInterrupt, {
            ...hook,
            stop: (threads, request, commandId) =>
              reports
                .settle(state.threadId, "Spectrum completed.\n\nThe answer.")
                .pipe(Effect.orDie, Effect.andThen(hook.stop(threads, request, commandId))),
          }),
        );
      assert.strictEqual(cancelled.status, "completed");
      assert.strictEqual((yield* read(state.threadId)).status, "settled");
      assert.isTrue(yield* reportReachedCaller(state.threadId));
    }).pipe(Effect.provide(runtime)),
);

it.effect(
  "usage-limit recovery wait surfaces Color label, reason, and reset time in task_status and sends one caller notice",
  () =>
    Effect.gen(function* () {
      yield* setup;
      yield* initializeRecoveryHistory;
      const state = yield* (yield* Launch.SpectrumLaunchService).register(agentStart);
      const taskId = state.delegatedTaskId!;
      const controller = yield* Controller.SpectrumController;
      const service = yield* Mcp.OrchestratorMcpService;
      const projections = yield* Projection.ProjectionStoreV2;
      const sink = yield* Events.EventSinkV2;

      const running = yield* controller.resume(state.threadId);
      const blueSlot = running.round!.slots[0]!;
      const blueThread = yield* projections.getThread(blueSlot.threadId);
      const blueRun = (yield* projections.getThreadRecords(blueSlot.threadId, ["runs"])).runs.find(
        (run) => run.id === blueSlot.runId,
      )!;
      const resetAt = IsoDateTime.make("2026-12-31T20:00:00.000Z");

      // Simulate Blue hitting a usage limit with Prism auto-resume scheduled for resetAt.
      yield* sink.write({
        events: [
          {
            id: EventId.make(`${blueRun.id}:limit-failed`),
            type: "run.updated",
            threadId: blueRun.threadId,
            occurredAt: NOW,
            payload: { ...blueRun, status: "failed", completedAt: NOW },
          },
          {
            id: EventId.make(`${blueRun.id}:limit-error`),
            type: "turn-item.updated",
            threadId: blueRun.threadId,
            runId: blueRun.id,
            occurredAt: NOW,
            payload: {
              id: TurnItemId.make(`${blueRun.id}:limit-error`),
              type: "error",
              threadId: blueRun.threadId,
              runId: blueRun.id,
              nodeId: blueRun.rootNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "failed",
              title: null,
              startedAt: NOW,
              completedAt: NOW,
              updatedAt: NOW,
              failure: {
                class: "usage_limit",
                code: null,
                message: "Usage limit reached",
                retryable: false,
                resetAt,
              },
            },
          },
          {
            id: EventId.make(`${blueRun.id}:limit-recovery`),
            type: "thread.metadata-updated",
            threadId: blueRun.threadId,
            occurredAt: NOW,
            payload: {
              ...blueThread,
              limitRecovery: { runId: blueRun.id, resetAt, autoResume: true, snooze: false },
            },
          },
        ],
      });

      // Controller keeps the Spectrum active, does not cancel recovery, and sends one caller notice.
      const waiting = yield* controller.resume(state.threadId);
      assert.strictEqual(waiting.status, "active");
      assert.isNull(waiting.report);
      const callerMessagesAfterFirst = (yield* projections.getThreadRecords(input.callerThreadId, [
        "messages",
      ])).messages.filter((message) => message.role === "user");
      assert.strictEqual(callerMessagesAfterFirst.length, 1);
      assert.include(callerMessagesAfterFirst[0]!.text, "Blue");
      assert.include(callerMessagesAfterFirst[0]!.text, resetAt);
      assert.include(callerMessagesAfterFirst[0]!.text, "task_cancel");

      // Repeated resume while still waiting does not send duplicate notices.
      yield* controller.resume(state.threadId);
      const callerMessagesAfterSecond = (yield* projections.getThreadRecords(input.callerThreadId, [
        "messages",
      ])).messages.filter((message) => message.role === "user");
      assert.strictEqual(callerMessagesAfterSecond.length, 1);

      // task_status surfaces structured recoveryWaits and readable summary while still running.
      const status = yield* service.taskStatus(callerScope, taskId);
      assert.strictEqual(status.status, "running");
      assert.strictEqual(status.workState, "working");
      assert.deepStrictEqual(status.recoveryWaits, [
        {
          threadId: blueSlot.threadId,
          label: "Blue",
          runId: blueRun.id,
          reason: "reset",
          resetAt,
        },
      ]);
      assert.isNotNull(status.summary);
      assert.include(status.summary!, "Blue");
      assert.include(status.summary!, "usage-limit recovery");
      assert.include(status.summary!, resetAt);

      // A moved reset time is a new notice, saved and delivered once.
      const laterReset = IsoDateTime.make("2026-12-31T23:00:00.000Z");
      const limitError = (yield* projections.getThreadRecords(blueSlot.threadId, ["turnItems"], {
        turnItemTypes: ["error"],
      })).turnItems[0]!;
      assert(limitError.type === "error");
      yield* sink.write({
        events: [
          {
            id: EventId.make(`${blueRun.id}:limit-moved-error`),
            type: "turn-item.updated",
            threadId: blueRun.threadId,
            runId: blueRun.id,
            occurredAt: NOW,
            payload: {
              ...limitError,
              failure: { ...limitError.failure, resetAt: laterReset },
            },
          },
          {
            id: EventId.make(`${blueRun.id}:limit-moved`),
            type: "thread.metadata-updated",
            threadId: blueRun.threadId,
            occurredAt: NOW,
            payload: {
              ...blueThread,
              limitRecovery: {
                runId: blueRun.id,
                resetAt: laterReset,
                autoResume: true,
                snooze: false,
              },
            },
          },
        ],
      });
      const moved = yield* controller.resume(state.threadId);
      assert.strictEqual((moved.recoveryNotices ?? []).length, 2);
      assert.deepStrictEqual(moved.outbox, []);

      // Once Prism admits a continuation run after reset, recoveryWaits clears and council finishes.
      const successor: OrchestrationV2Run = {
        ...blueRun,
        id: RunId.make(`${blueRun.id}:after-reset`),
        ordinal: blueRun.ordinal + 1,
        userMessageId: MessageId.make(`${blueRun.id}:after-reset:msg`),
        forkPrismContinuationSourceRunId: blueRun.id,
        status: "running",
        completedAt: null,
      };
      yield* sink.write({
        events: [
          {
            id: EventId.make(`${successor.id}:created`),
            type: "run.created",
            threadId: successor.threadId,
            occurredAt: NOW,
            payload: successor,
          },
        ],
      });
      const resumedStatus = yield* service.taskStatus(callerScope, taskId);
      assert.isUndefined(resumedStatus.recoveryWaits);
      assert.isNull(resumedStatus.summary);

      yield* ended(successor, "completed", "Blue after reset.");
      const settled = yield* runToReport(state.threadId);
      assert.strictEqual(settled.status, "settled");
      assert.deepStrictEqual(settled.outbox, []);
      const finalCallerMessages = yield* projections.getThreadRecords(input.callerThreadId, [
        "messages",
        "runs",
      ]);
      const userMessages = finalCallerMessages.messages.filter(
        (message) => message.role === "user",
      );
      assert.strictEqual(userMessages.length, 3);
      assert.isTrue(userMessages.some((message) => message.id === settled.report!.messageId));
      assert.isTrue(
        finalCallerMessages.runs.some((run) => run.userMessageId === settled.report!.messageId),
      );
      const completedStatus = yield* service.taskStatus(callerScope, taskId);
      assert.strictEqual(completedStatus.status, "completed");
      assert.strictEqual(completedStatus.summary, settled.report!.text);
    }).pipe(Effect.provide(runtime)),
);

it.effect(
  "a busy caller receives a queued usage-limit notice without blocking final Spectrum report delivery",
  () =>
    Effect.gen(function* () {
      yield* setup;
      yield* initializeRecoveryHistory;
      const sink = yield* Events.EventSinkV2;
      const projections = yield* Projection.ProjectionStoreV2;
      const controller = yield* Controller.SpectrumController;
      const service = yield* Mcp.OrchestratorMcpService;

      // Start an active turn on the caller thread so it is busy when the notice arrives.
      yield* (yield* Orchestrator.OrchestratorV2).dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("caller:busy:cmd"),
        messageId: MessageId.make("caller:busy:msg"),
        threadId: input.callerThreadId,
        createdBy: "user",
        creationSource: "web",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        text: "Caller is working on another task.",
      });

      const state = yield* (yield* Launch.SpectrumLaunchService).register(agentStart);
      const taskId = state.delegatedTaskId!;
      const running = yield* controller.resume(state.threadId);
      const blueSlot = running.round!.slots[0]!;
      const blueThread = yield* projections.getThread(blueSlot.threadId);
      const blueRun = (yield* projections.getThreadRecords(blueSlot.threadId, ["runs"])).runs.find(
        (run) => run.id === blueSlot.runId,
      )!;
      const resetAt = IsoDateTime.make("2026-12-31T21:00:00.000Z");

      yield* sink.write({
        events: [
          {
            id: EventId.make(`${blueRun.id}:busy-limit-failed`),
            type: "run.updated",
            threadId: blueRun.threadId,
            occurredAt: NOW,
            payload: { ...blueRun, status: "failed", completedAt: NOW },
          },
          {
            id: EventId.make(`${blueRun.id}:busy-limit-error`),
            type: "turn-item.updated",
            threadId: blueRun.threadId,
            runId: blueRun.id,
            occurredAt: NOW,
            payload: {
              id: TurnItemId.make(`${blueRun.id}:busy-limit-error`),
              type: "error",
              threadId: blueRun.threadId,
              runId: blueRun.id,
              nodeId: blueRun.rootNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "failed",
              title: null,
              startedAt: NOW,
              completedAt: NOW,
              updatedAt: NOW,
              failure: {
                class: "usage_limit",
                code: null,
                message: "Usage limit reached",
                retryable: false,
                resetAt,
              },
            },
          },
          {
            id: EventId.make(`${blueRun.id}:busy-limit-recovery`),
            type: "thread.metadata-updated",
            threadId: blueRun.threadId,
            occurredAt: NOW,
            payload: {
              ...blueThread,
              limitRecovery: { runId: blueRun.id, resetAt, autoResume: true, snooze: false },
            },
          },
        ],
      });

      const waiting = yield* controller.resume(state.threadId);
      assert.strictEqual(waiting.status, "active");
      assert.deepStrictEqual(waiting.outbox, []);
      const queuedRecords = yield* projections.getThreadRecords(input.callerThreadId, [
        "messages",
        "runs",
      ]);
      const noticeMessage = queuedRecords.messages.find(
        (message) => message.role === "user" && message.text.includes("Blue"),
      );
      assert.isDefined(noticeMessage);
      assert.include(noticeMessage!.text, resetAt);
      const noticeRun = queuedRecords.runs.find((run) => run.userMessageId === noticeMessage!.id);
      assert.isDefined(noticeRun);
      assert.strictEqual(noticeRun!.status, "queued");

      // Color recovers and finishes while caller is still busy; final report still delivers cleanly.
      const successor: OrchestrationV2Run = {
        ...blueRun,
        id: RunId.make(`${blueRun.id}:busy-after-reset`),
        ordinal: blueRun.ordinal + 1,
        userMessageId: MessageId.make(`${blueRun.id}:busy-after-reset:msg`),
        forkPrismContinuationSourceRunId: blueRun.id,
        status: "running",
        completedAt: null,
      };
      yield* sink.write({
        events: [
          {
            id: EventId.make(`${successor.id}:created`),
            type: "run.created",
            threadId: successor.threadId,
            occurredAt: NOW,
            payload: successor,
          },
        ],
      });
      yield* ended(successor, "completed", "Blue after busy reset.");
      const settled = yield* runToReport(state.threadId);
      assert.strictEqual(settled.status, "settled");
      assert.deepStrictEqual(settled.outbox, []);
      const afterReport = yield* projections.getThreadRecords(input.callerThreadId, [
        "messages",
        "runs",
      ]);
      assert.isTrue(
        afterReport.messages.some((message) => message.id === settled.report!.messageId),
      );
      assert.isTrue(
        afterReport.runs.some((run) => run.userMessageId === settled.report!.messageId),
      );
      const done = yield* service.taskStatus(callerScope, taskId);
      assert.strictEqual(done.status, "completed");
      assert.isTrue(done.summary!.startsWith("Spectrum completed."));
    }).pipe(Effect.provide(runtime)),
);

it.effect(
  "a restart after persisting a usage-limit notice in the outbox still delivers the notice once on recovery",
  () =>
    Effect.gen(function* () {
      yield* setup;
      yield* initializeRecoveryHistory;
      const sink = yield* Events.EventSinkV2;
      const projections = yield* Projection.ProjectionStoreV2;
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const state = yield* (yield* Launch.SpectrumLaunchService).register(agentStart);
      const running = yield* (yield* Controller.SpectrumController).resume(state.threadId);
      const blueSlot = running.round!.slots[0]!;
      const blueThread = yield* projections.getThread(blueSlot.threadId);
      const blueRun = (yield* projections.getThreadRecords(blueSlot.threadId, ["runs"])).runs.find(
        (run) => run.id === blueSlot.runId,
      )!;
      const resetAt = IsoDateTime.make("2026-12-31T22:00:00.000Z");

      yield* sink.write({
        events: [
          {
            id: EventId.make(`${blueRun.id}:crash-limit-failed`),
            type: "run.updated",
            threadId: blueRun.threadId,
            occurredAt: NOW,
            payload: { ...blueRun, status: "failed", completedAt: NOW },
          },
          {
            id: EventId.make(`${blueRun.id}:crash-limit-error`),
            type: "turn-item.updated",
            threadId: blueRun.threadId,
            runId: blueRun.id,
            occurredAt: NOW,
            payload: {
              id: TurnItemId.make(`${blueRun.id}:crash-limit-error`),
              type: "error",
              threadId: blueRun.threadId,
              runId: blueRun.id,
              nodeId: blueRun.rootNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "failed",
              title: null,
              startedAt: NOW,
              completedAt: NOW,
              updatedAt: NOW,
              failure: {
                class: "usage_limit",
                code: null,
                message: "Usage limit reached",
                retryable: false,
                resetAt,
              },
            },
          },
          {
            id: EventId.make(`${blueRun.id}:crash-limit-recovery`),
            type: "thread.metadata-updated",
            threadId: blueRun.threadId,
            occurredAt: NOW,
            payload: {
              ...blueThread,
              limitRecovery: { runId: blueRun.id, resetAt, autoResume: true, snooze: false },
            },
          },
        ],
      });

      // Simulate a crash right after the atomic outbox+dedup save, before dispatch runs.
      const crashingOrchestrator = Layer.succeed(Orchestrator.OrchestratorV2, {
        ...orchestrator,
        dispatch: (command) =>
          command.type === "message.dispatch" && command.commandId.includes(":recovery-notice:")
            ? Effect.interrupt
            : orchestrator.dispatch(command),
      });
      const crashed = yield* Effect.gen(function* () {
        return yield* (yield* Controller.SpectrumController).resume(state.threadId);
      }).pipe(
        Effect.provide(Layer.fresh(Controller.layer).pipe(Layer.provide(crashingOrchestrator))),
        Effect.exit,
      );
      assert.strictEqual(crashed._tag, "Failure");

      // The notice is durably in the outbox alongside its deduplication key; nothing reached caller yet.
      const persisted = yield* read(state.threadId);
      assert.strictEqual((persisted.recoveryNotices ?? []).length, 1);
      assert.strictEqual(persisted.outbox.length, 1);
      assert.strictEqual(
        (yield* projections.getThreadRecords(input.callerThreadId, ["messages"])).messages.filter(
          (message) => message.role === "user",
        ).length,
        0,
      );

      // A fresh restarted controller drains the outbox and delivers the notice exactly once.
      const recovered = yield* Effect.gen(function* () {
        return yield* (yield* Controller.SpectrumController).resume(state.threadId);
      }).pipe(Effect.provide(Layer.fresh(Controller.layer)));
      assert.deepStrictEqual(recovered.outbox, []);
      const afterRestart = (yield* projections.getThreadRecords(input.callerThreadId, [
        "messages",
      ])).messages.filter((message) => message.role === "user");
      assert.strictEqual(afterRestart.length, 1);
      assert.include(afterRestart[0]!.text, "Blue");
      assert.include(afterRestart[0]!.text, resetAt);

      // Another resume does not duplicate the notice.
      yield* (yield* Controller.SpectrumController).resume(state.threadId);
      assert.strictEqual(
        (yield* projections.getThreadRecords(input.callerThreadId, ["messages"])).messages.filter(
          (message) => message.role === "user",
        ).length,
        1,
      );
    }).pipe(Effect.provide(runtime)),
);
