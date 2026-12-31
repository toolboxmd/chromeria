import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProviderTurnAnalytics } from "../telemetry/ProviderUsageAnalytics.ts";
import { appendScheduledRunSettlement } from "../scheduledTaskChecks/runPrompt.ts";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ContextTransferId,
  EnvironmentId,
  MessageId,
  EventId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  RuntimeRequestId,
  ScheduledTaskId,
  ProviderTurnId,
  RunId,
  RunAttemptId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  ChatAttachmentId,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
} from "@t3tools/contracts/chatAttachment";
import {
  COMPOSER_CONTEXT_TERMINAL_TEXT_MAX_CHARS,
  ComposerContextId,
} from "@t3tools/contracts/composerContext";
import { type PurposeIntent, executionPurposeOf } from "@t3tools/contracts/executionPurpose";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Run,
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  expandAssistantCitationsForProvider,
  serializeAssistantCitation,
} from "@t3tools/shared/assistantCitations";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import { RESTART_CUT_REASONS } from "@t3tools/shared/restartCut";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as StreamClock from "../prism/streamClock.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { DispatchModeLimit } from "./DispatchModeLimit.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as Orchestrator from "./Orchestrator.ts";
import {
  ProviderAdapterInterruptError,
  type ProviderAdapterEvent,
  type ProviderAdapterSessionRuntime,
} from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import {
  makeRun,
  makeThread,
  runEvent,
  threadCreatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import { userFacingDispatchErrorMessage } from "./UserFacingErrors.ts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";

const layerIdAllocator = IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom));

const driver = ProviderDriverKind.make("codex");
const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "test-model" };

function assistantReplyEvent(
  turn: ProviderAdapter.ProviderAdapterTurnInput,
  eventDriver: ProviderDriverKind,
  occurredAt: DateTime.Utc,
): ProviderAdapter.ProviderAdapterEvent {
  return {
    type: "message.updated",
    driver: eventDriver,
    message: {
      id: MessageId.make(`reply:${turn.attemptId}`),
      threadId: turn.threadId,
      runId: turn.runId,
      nodeId: turn.rootNodeId,
      role: "assistant",
      text: "Done.",
      attachments: [],
      streaming: false,
      createdBy: "agent",
      creationSource: "provider",
      createdAt: occurredAt,
      updatedAt: occurredAt,
    },
  };
}

it.effect.each(
  (
    [
      [false, "during delivery"],
      [false, "before dispatch"],
      [true, "after delivery"],
      [true, "without native steering"],
      [true, "with interrupting native steering"],
      [true, "settled only"],
      [false, "during continuation"],
      ["question", "during delivery"],
    ] as const
  ).map(([kind, timing]) => ({
    mailbox: kind === true,
    question: kind === "question",
    timing,
    label:
      kind === "question" ? "delegated task question" : kind ? "mailbox notification" : "steering",
  })),
)("delivers $label when completion wins $timing", ({ mailbox, question, timing }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const cwd = yield* checkpointWorkspace(`steering-completion-${timing.replaceAll(" ", "-")}`);
      const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
      const started: ProviderAdapter.ProviderAdapterTurnInput[] = [];
      const steerEntered = yield* Deferred.make<void>();
      const rejectSteer = yield* Deferred.make<void>();
      let steerCalls = 0;
      const capabilities = {
        ...CodexProviderCapabilities,
        turns: {
          ...CodexProviderCapabilities.turns,
          supportsActiveSteering: timing !== "without native steering",
          activeSteeringInterruptsTools: timing === "with interrupting native steering",
        },
      };
      const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
        instanceId,
        driver,
        getCapabilities: () => Effect.succeed(capabilities),
        planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
        openSession: (input) =>
          Effect.gen(function* () {
            const now = yield* DateTime.now;
            return {
              instanceId,
              driver,
              providerSessionId: input.providerSessionId,
              providerSession: {
                id: input.providerSessionId,
                driver,
                providerInstanceId: instanceId,
                status: "ready",
                cwd,
                model: modelSelection.model,
                capabilities,
                createdAt: now,
                updatedAt: now,
                lastError: null,
              },
              events: Stream.fromQueue(events),
              ensureThread: ({ threadId }) =>
                Effect.succeed({
                  id: ProviderThreadId.make(`provider-thread:${threadId}`),
                  driver,
                  providerInstanceId: instanceId,
                  providerSessionId: input.providerSessionId,
                  appThreadId: threadId,
                  ownerNodeId: null,
                  nativeThreadRef: { driver, nativeId: "native-thread", strength: "strong" },
                  nativeConversationHeadRef: null,
                  status: "idle",
                  firstRunOrdinal: null,
                  lastRunOrdinal: null,
                  handoffIds: [],
                  forkedFrom: null,
                  createdAt: now,
                  updatedAt: now,
                }),
              resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
              startTurn: (turn) =>
                Effect.gen(function* () {
                  started.push(turn);
                  yield* Queue.offer(events, assistantReplyEvent(turn, driver, now));
                  yield* Queue.offer(events, {
                    type: "provider_turn.updated",
                    driver,
                    providerTurn: {
                      id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
                      providerThreadId: turn.providerThread.id,
                      nodeId: turn.rootNodeId,
                      runAttemptId: turn.attemptId,
                      nativeTurnRef: {
                        driver,
                        nativeId: `native:${turn.attemptId}`,
                        strength: "strong",
                      },
                      ordinal: turn.providerTurnOrdinal,
                      status: "running",
                      startedAt: now,
                      completedAt: null,
                    },
                  });
                }),
              steerTurn: (turn) =>
                Effect.gen(function* () {
                  steerCalls += 1;
                  if (timing === "after delivery" || timing === "during continuation") return;
                  yield* Deferred.succeed(steerEntered, undefined);
                  yield* Deferred.await(rejectSteer);
                  return yield* new ProviderAdapter.ProviderAdapterSteerRunError({
                    driver,
                    providerThreadId: turn.providerThread.id,
                    providerTurnId: turn.providerTurnId,
                    cause: "turn already completed",
                  });
                }),
              interruptTurn: () => Effect.void,
              respondToRuntimeRequest: () => Effect.void,
              readThreadSnapshot: () => Effect.die("unused"),
              rollbackThread: () => Effect.die("unused"),
              forkThread: () => Effect.die("unused"),
            };
          }),
      };
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = ThreadId.make("thread:steering-completion");
        const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
          orchestrator.streamDomainEvents.pipe(
            Stream.filter(predicate),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create"),
          threadId,
          projectId: ProjectId.make("project:steering-completion"),
          title: "Steering race",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("first"),
          threadId,
          messageId: MessageId.make("message:first"),
          text: "first",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const running = yield* watch(
          (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
        );
        yield* worker.drain();
        yield* Fiber.join(running);
        const first = started[0]!;
        const messageId = MessageId.make("message:steering");
        const taskId = NodeId.make("task:mailbox");
        if (mailbox) {
          const sink = yield* EventSink.EventSinkV2;
          const current = yield* orchestrator.getThreadProjection(threadId);
          const parentRun = current.runs.find((run) => run.id === first.runId)!;
          const completionSource = {
            runId: RunId.make("run:mailbox-child"),
            purpose: executionPurposeOf(parentRun),
          };
          const now = yield* DateTime.now;
          yield* sink.write({
            events: [
              {
                id: EventId.make("mailbox:cohort"),
                type: "run.updated",
                threadId,
                runId: first.runId,
                occurredAt: now,
                payload: {
                  ...parentRun,
                  delegatedCompletion: {
                    disposition: "open",
                    nextGeneration: 2,
                    delivery: {
                      generation: 1,
                      messageId,
                      taskIds: [taskId],
                      purposeCauses: [{ taskId, ...completionSource }],
                    },
                  },
                },
              },
              {
                id: EventId.make("mailbox:task"),
                type: "subagent.updated",
                threadId,
                runId: first.runId,
                nodeId: taskId,
                occurredAt: now,
                payload: {
                  id: taskId,
                  threadId,
                  runId: first.runId,
                  parentNodeId: first.rootNodeId,
                  origin: "app_owned",
                  createdBy: "agent",
                  driver,
                  providerInstanceId: instanceId,
                  providerThreadId: null,
                  childThreadId: null,
                  nativeTaskRef: null,
                  prompt: "Do background work",
                  title: "Background test",
                  model: null,
                  completionWake: timing === "settled only" ? "settled_only" : "always",
                  completionDelivery: { state: "claimed", observedByRunId: null },
                  completionSource,
                  status: "completed",
                  result: "done",
                  startedAt: now,
                  completedAt: now,
                  updatedAt: now,
                },
              },
            ],
          });
        }
        if (question) {
          const { thread } = yield* orchestrator.getThreadProjection(threadId);
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make("event:composer-selection"),
                type: "thread.model-selection-updated",
                threadId,
                providerInstanceId: instanceId,
                occurredAt: yield* DateTime.now,
                payload: { ...thread, modelSelection: composerSelection },
              },
            ],
          });
        }
        const dispatchSteer = orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("steer"),
          threadId,
          messageId,
          text: "fix the popover",
          attachments: [
            {
              type: "image",
              id: "steering-screenshot",
              name: "image.png",
              mimeType: "image/png",
              sizeBytes: 10,
            },
          ],
          dispatchMode:
            mailbox || question
              ? { type: "queue_after_active" }
              : { type: "steer_active", targetRunId: first.runId },
          createdBy: mailbox || question ? "agent" : "user",
          creationSource: mailbox || question ? "server" : "web",
          ...(question
            ? {
                notification: {
                  source: { kind: "delegated_task", taskIds: [taskId] },
                  outcome: "updated",
                  summary: "Delegated task has a question",
                },
              }
            : {}),
          ...(mailbox
            ? {
                delegatedCompletion: {
                  parentRunId: first.runId,
                  generation: 1,
                  taskIds: [taskId],
                },
              }
            : {}),
        });
        if (timing !== "before dispatch") yield* dispatchSteer;
        if (timing === "during continuation") {
          const projection = yield* orchestrator.getThreadProjection(threadId);
          const turn = projection.providerTurns[0]!;
          const failed = yield* watch(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "failed",
          );
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...turn, status: "failed", completedAt: yield* DateTime.now },
          });
          yield* Fiber.join(failed);
          yield* worker.drain();
          assert.equal(steerCalls, 1);
          assert.lengthOf(started, 1);
          const continued = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(continued.runs[0]?.status, "running");
          assert.equal(
            continued.messages.find((message) => message.id === messageId)?.runId,
            first.runId,
          );
          return;
        }
        if (timing === "after delivery") yield* worker.drain();
        const delivery =
          timing === "during delivery" ? yield* worker.runOnce().pipe(Effect.forkScoped) : null;
        if (delivery !== null) yield* Deferred.await(steerEntered);
        const completed = yield* watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === first.runId &&
            event.payload.status === "completed",
        );
        const projection = yield* orchestrator.getThreadProjection(threadId);
        const turn = projection.providerTurns[0]!;
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: first.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(completed);
        if (delivery !== null) {
          yield* Deferred.succeed(rejectSteer, undefined);
          yield* Fiber.join(delivery);
        }
        if (delivery !== null && !question) {
          const requeued = yield* orchestrator.getThreadProjection(threadId);
          assert.isTrue(requeued.runs.some((run) => run.status === "queued"));
          assert.isFalse(
            requeued.visibleTurnItems.some(
              ({ item }) => item.type === "user_message" && item.messageId === messageId,
            ),
            "a steer that fell back to the queue must not appear delivered",
          );
          const item = requeued.turnItems.find(
            (item) => item.type === "user_message" && item.messageId === messageId,
          );
          assert.equal(item?.status, "pending");
          assert.isNull(item?.startedAt);
          assert.isNull(item?.completedAt);
        }
        if (timing === "before dispatch") yield* dispatchSteer;
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
        if (timing === "after delivery") {
          assert.equal(steerCalls, 1);
          assert.equal(started.length, 1);
          if (mailbox) {
            const delivered = yield* orchestrator.getThreadProjection(threadId);
            assert.equal(delivered.subagents[0]?.completionDelivery?.state, "delivered");
            assert.equal(delivered.subagents[0]?.completionDelivery?.observedByRunId, null);
            assert.equal(delivered.runs[0]?.delegatedCompletion?.delivery, null);
            assert.equal(
              delivered.turnItems.filter((item) => item.type === "notification").length,
              1,
            );
            yield* orchestrator.dispatch({
              type: "notification.delivery.accept",
              commandId: CommandId.make("duplicate-acceptance"),
              threadId,
              messageId,
            });
            yield* worker.drain();
            assert.equal(steerCalls, 1);
            yield* orchestrator.dispatch({
              type: "delegated_task.completion-delivery.acknowledge",
              commandId: CommandId.make("read-result"),
              parentThreadId: threadId,
              taskId,
              observedByRunId: first.runId,
            });
            const acknowledged = yield* orchestrator.getThreadProjection(threadId);
            assert.equal(acknowledged.subagents[0]?.completionDelivery?.state, "acknowledged");
          }
          return;
        }
        assert.equal(started.length, 2);
        assert.equal(started[1]?.message.messageId, messageId);
        if (mailbox)
          assert.include(started[1]?.message.text ?? "", `(…${taskId.slice(-4)}):\ndone`);
        else assert.equal(started[1]?.message.text, "fix the popover");
        assert.deepEqual(started[1]?.message.attachments, [
          {
            type: "image",
            id: "steering-screenshot",
            name: "image.png",
            mimeType: "image/png",
            sizeBytes: 10,
          },
        ]);
        assert.equal(steerCalls, timing === "during delivery" ? 1 : 0);
        const final = yield* orchestrator.getThreadProjection(threadId);
        if (question) {
          assert.deepEqual(final.thread.modelSelection, composerSelection);
          assert.deepEqual(started[1]?.modelSelection, composerSelection);
        }
        if (!mailbox && !question) {
          assert.equal(
            final.turnItems.find(
              (item) => item.type === "user_message" && item.messageId === messageId,
            )?.status,
            "completed",
          );
        }
        assert.equal(final.messages.filter((message) => message.id === messageId).length, 1);
        assert.equal(
          final.messages.find((message) => message.id === messageId)?.runId,
          started[1]?.runId,
        );
        assert.equal(
          final.turnItems.filter((item) =>
            mailbox || question
              ? item.type === "notification"
              : item.type === "user_message" && item.messageId === messageId,
          ).length,
          1,
        );
        if (!mailbox && !question) {
          assert.equal(
            final.visibleTurnItems.filter(
              ({ item }) => item.type === "user_message" && item.messageId === messageId,
            ).length,
            1,
          );
        }
        yield* worker.drain();
        assert.equal(started.length, 2);
      }).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry(
            { name: `steering-completion-${timing}` },
            ProviderAdapterRegistry.layerSingle(adapter),
            { runEffectWorker: false, runContinuationWorker: false, enableRegistryInstances: true },
          ),
        ),
      );
    }),
  ),
);

const runSelection = {
  instanceId,
  model: "test-model",
  options: [{ id: "effort", value: "xhigh" }],
};
const composerSelection = {
  ...runSelection,
  options: [...runSelection.options, { id: "fastMode", value: false }],
};

const supervised = { runtimeMode: "approval-required", interactionMode: "default" } as const;

// Fork: a real wake carries its results' purpose causes, which let it steer into a run of that scope.
const completionSource = (taskId: NodeId, parentRun: OrchestrationV2Run) => ({
  runId: RunId.make(`run:${taskId}:result`),
  purpose: executionPurposeOf(parentRun),
});

const nextTurnSelectionHarness = Effect.fn("nextTurnSelectionHarness")(function* (
  name: string,
  supportsRestart = false,
  interruptTurn?: ProviderAdapterSessionRuntime["interruptTurn"],
  options: {
    readonly planSelectionTransition?: ProviderAdapter.ProviderAdapter["Service"]["planSelectionTransition"];
    readonly endedTurnHold?: ProviderAdapterSessionRuntime["endedTurnHold"];
    readonly supportsActiveSteering?: boolean;
    readonly activeSteeringAcceptsAttachments?: boolean;
    /** Fork: run-end restart continuation reads the harness settings, not a test-built recovery's. */
    readonly continueThreadsAfterServerUpdate?: boolean;
    readonly supportsNativeGoals?: boolean;
    readonly onSteer?: (
      turn: ProviderAdapter.ProviderAdapterSteerInput,
    ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterError>;
    readonly extraAdapters?: ReadonlyArray<ProviderAdapter.ProviderAdapter["Service"]>;
    readonly firstPurposeIntent?: PurposeIntent;
    readonly needsOwnTurn?: ProviderAdapter.ProviderAdapter["Service"]["needsOwnTurn"];
  } = {},
) {
  const driver = ProviderDriverKind.make(
    options.supportsNativeGoals === undefined ? "codex" : "opencode",
  );
  const cwd = yield* checkpointWorkspace(name);
  const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
  const started: ProviderAdapter.ProviderAdapterTurnInput[] = [];
  const steered: string[] = [];
  const steeredSelections: Array<ModelSelection | undefined> = [];
  const interrupted: Parameters<ProviderAdapterSessionRuntime["interruptTurn"]>[0][] = [];
  const capabilities = {
    ...CodexProviderCapabilities,
    turns: {
      ...CodexProviderCapabilities.turns,
      supportsActiveSteering: options.supportsActiveSteering ?? true,
      activeSteeringAcceptsAttachments: options.activeSteeringAcceptsAttachments ?? true,
      supportsSteeringByInterruptRestart: supportsRestart,
      ...(options.supportsNativeGoals === undefined
        ? {}
        : { supportsNativeGoals: options.supportsNativeGoals }),
    },
  };
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(capabilities),
    planSelectionTransition:
      options.planSelectionTransition ?? (() => Effect.succeed({ type: "apply_on_next_turn" })),
    ...(options.needsOwnTurn === undefined ? {} : { needsOwnTurn: options.needsOwnTurn }),
    openSession: (input) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const turnUpdated = (
          turn: ProviderAdapter.ProviderAdapterTurnInput,
          status: "running" | "interrupted",
        ) =>
          Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: {
              id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
              providerThreadId: turn.providerThread.id,
              nodeId: turn.rootNodeId,
              runAttemptId: turn.attemptId,
              nativeTurnRef: {
                driver,
                nativeId: `native:${turn.attemptId}`,
                strength: "strong",
              },
              ordinal: turn.providerTurnOrdinal,
              status,
              startedAt: now,
              completedAt: status === "running" ? null : now,
            },
          });
        const startTurn = (turn: ProviderAdapter.ProviderAdapterTurnInput) =>
          Effect.gen(function* () {
            started.push(turn);
            yield* Queue.offer(events, assistantReplyEvent(turn, driver, now));
            yield* turnUpdated(turn, "running");
          });
        return {
          instanceId,
          driver,
          providerSessionId: input.providerSessionId,
          providerSession: {
            id: input.providerSessionId,
            driver,
            providerInstanceId: instanceId,
            status: "ready",
            cwd,
            model: runSelection.model,
            capabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.fromQueue(events),
          ...(options.endedTurnHold === undefined ? {} : { endedTurnHold: options.endedTurnHold }),
          ensureThread: ({ threadId }) =>
            Effect.succeed({
              id: ProviderThreadId.make(`provider-thread:${threadId}`),
              driver,
              providerInstanceId: instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId: threadId,
              ownerNodeId: null,
              nativeThreadRef: { driver, nativeId: "native-thread", strength: "strong" },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            }),
          resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
          startTurn,
          compactThread: startTurn,
          steerTurn: (turn) =>
            Effect.sync(() => {
              steered.push(turn.message.text);
              steeredSelections.push(turn.modelSelection);
            }).pipe(Effect.andThen(options.onSteer?.(turn) ?? Effect.void)),
          interruptTurn: (input) =>
            Effect.sync(() => {
              interrupted.push(input);
            }).pipe(
              Effect.andThen(() => interruptTurn?.(input) ?? Effect.void),
              Effect.andThen(
                Effect.forEach(
                  started.filter(
                    (turn) =>
                      ProviderTurnId.make(`provider-turn:${turn.attemptId}`) ===
                      input.providerTurnId,
                  ),
                  (turn) =>
                    turnUpdated(turn, "interrupted").pipe(
                      Effect.andThen(
                        Queue.offer(events, {
                          type: "turn.terminal",
                          driver,
                          providerThreadId: turn.providerThread.id,
                          providerTurnId: input.providerTurnId,
                          runOrdinal: turn.runOrdinal,
                          status: "interrupted",
                          failure: null,
                          threadDisposition: "reusable",
                        }),
                      ),
                    ),
                  { discard: true },
                ),
              ),
            ),
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => Effect.die("unused"),
          rollbackThread: () => Effect.die("unused"),
          forkThread: () => Effect.die("unused"),
        };
      }),
  };
  const layer = ProviderReplayHarness.layerWithRegistry(
    { name },
    ProviderAdapterRegistry.layerFromAdapters([adapter, ...(options.extraAdapters ?? [])]),
    {
      runEffectWorker: false,
      runContinuationWorker: false,
      enableRegistryInstances: true,
      ...(options.continueThreadsAfterServerUpdate === undefined
        ? {}
        : { continueThreadsAfterServerUpdate: options.continueThreadsAfterServerUpdate }),
    },
  );
  const createThread = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make(`thread:${name}`);
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId,
      projectId: ProjectId.make(`project:${name}`),
      title: "Steer with changed options",
      modelSelection: runSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: cwd,
      createdBy: "user",
      creationSource: "web",
    });
    return threadId;
  });
  const startFirstTurn = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const threadId = yield* createThread;
    const running = yield* orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped,
    );
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("first"),
      threadId,
      messageId: MessageId.make("message:first"),
      text: "first",
      attachments: [],
      modelSelection: runSelection,
      ...(options.firstPurposeIntent === undefined
        ? {}
        : { purposeIntent: options.firstPurposeIntent }),
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* worker.drain();
    yield* Fiber.join(running);
    // Ingestion checks turn ownership under this lock after committing the running turn.
    yield* (yield* ThreadCommandExecutor.ThreadCommandExecutor).withLock(threadId, Effect.void);
    return threadId;
  });
  return {
    cwd,
    events,
    started,
    steered,
    steeredSelections,
    interrupted,
    layer,
    createThread,
    startFirstTurn,
  };
});

it.effect.each([
  { notice: "delegated task question", goal: null, steers: true },
  { notice: "delegated task question", goal: null, steers: false, summary: "/review is ready" },
  { notice: "background command", goal: "active", steers: true },
  { notice: "background command", goal: null, steers: false },
  { notice: "pull request watch", goal: "active", steers: true },
  { notice: "pull request watch", goal: null, steers: false },
] as const)(
  "a $notice notice steers into the running turn: $steers (goal $goal)",
  ({ notice, goal, steers, ...row }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `notice-steer-${notice.replaceAll(" ", "-")}-${goal ?? "none"}-${steers}`,
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const { thread } = yield* orchestrator.getThreadProjection(threadId);
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make("event:composer-selection"),
                type: "thread.model-selection-updated",
                threadId,
                providerInstanceId: instanceId,
                occurredAt: yield* DateTime.now,
                payload: { ...thread, modelSelection: composerSelection },
              },
            ],
          });
          if (goal !== null) {
            const providerThread = (yield* orchestrator.getThreadProjection(threadId))
              .providerThreads[0]!;
            yield* (yield* EventSink.EventSinkV2).write({
              events: [
                {
                  id: EventId.make("event:goal-active"),
                  type: "provider-thread.updated",
                  threadId,
                  occurredAt: yield* DateTime.now,
                  payload: { ...providerThread, goal: { objective: "Ship it", status: goal } },
                },
              ],
            });
          }
          const messageId = MessageId.make("message:notice");
          const summary =
            notice === "pull request watch"
              ? "Pull request checks passed"
              : notice === "delegated task question"
                ? "summary" in row
                  ? row.summary
                  : "Delegated task has a question"
                : "Background command finished";
          const text =
            notice === "pull request watch" ? summary : `${summary}\nexit 0: built 12 files`;
          let notification: NonNullable<OrchestrationV2ConversationMessage["notification"]>;
          if (notice === "pull request watch") {
            const key = { host: "github.com", repository: "example/repo", number: 1 };
            yield* orchestrator.dispatch({
              type: "thread.pull-request.watch",
              commandId: CommandId.make("notice-watch"),
              threadId,
              ...key,
              watching: true,
              link: { url: "https://github.com/example/repo/pull/1", source: "agent" },
            });
            const watch = (yield* orchestrator.getThreadShell(threadId))?.pullRequests?.[0]?.watch;
            assert.isDefined(watch);
            yield* orchestrator.dispatch({
              type: "thread.pull-request-watch.sync",
              commandId: CommandId.make("notice-watch-sync"),
              threadId,
              ...key,
              startedAt: watch.startedAt,
              watch,
              wake: {
                messageId,
                text,
                notification: { source: { kind: "monitor" }, outcome: "updated", summary },
              },
            });
            notification = {
              source: {
                kind: "monitor",
                pullRequest: { ...key, watchStartedAt: watch.startedAt, headSha: watch.headSha },
              },
              outcome: "updated",
              summary,
            };
          } else {
            notification =
              notice === "delegated task question"
                ? {
                    source: {
                      kind: "delegated_task",
                      taskIds: [NodeId.make("task:question")],
                      childThreadId: ThreadId.make("thread:question-child"),
                    },
                    outcome: "updated",
                    summary,
                  }
                : { source: { kind: "command" }, outcome: "completed", summary };
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("notice-wake"),
              threadId,
              messageId,
              text,
              notification,
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
            });
          }
          yield* worker.drain();
          const after = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, steers ? [text] : []);
          assert.lengthOf(started, 1);
          assert.equal(
            after.runs.some((run) => run.status === "queued"),
            !steers,
          );
          const message = after.messages.find((candidate) => candidate.id === messageId);
          assert.deepEqual(message?.notification, notification);
          if (steers) assert.equal(message?.runId, started[0]?.runId);
          assert.deepEqual(after.thread.modelSelection, composerSelection);
        }).pipe(Effect.provide(layer));
      }),
    ).pipe(Effect.provide(TestClock.layer())),
);

it.effect.each([
  { cutIn: false, rootStatus: "completed", publishTerminal: true },
  { cutIn: true, rootStatus: "completed", publishTerminal: true },
  { cutIn: true, rootStatus: "failed", publishTerminal: false },
] as const)(
  "persists one root writer across restart or next turn while earlier native work drains: %j",
  ({ cutIn, rootStatus, publishTerminal }) =>
    Effect.scoped(
      Effect.gen(function* () {
        let oldBackground: Extract<ProviderAdapterEvent, { type: "turn_item.updated" }> | undefined;
        const cancellations: Array<Parameters<ProviderAdapterSessionRuntime["interruptTurn"]>[0]> =
          [];
        const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `completed-restart-root-owner-${rootStatus}-${cutIn}`,
          true,
          (input): Effect.Effect<void, ProviderAdapterInterruptError> =>
            Effect.gen(function* () {
              cancellations.push(input);
              if (oldBackground?.turnItem.type !== "command_execution")
                return yield* Effect.die("missing old tool");
              const now = yield* DateTime.now;
              yield* Queue.offer(events, {
                ...oldBackground,
                turnItem: {
                  ...oldBackground.turnItem,
                  status: "interrupted",
                  output: "OLD_TOOL_STOPPED",
                  completedAt: now,
                },
              });
            }),
          { endedTurnHold: () => Effect.succeed("descendants" as const) },
        );
        const oldIngestionEnded = yield* Deferred.make<void>();
        const replacementIngestionEnded = yield* Deferred.make<void>();
        const terminalHandlerBlocked = yield* Deferred.make<void>();
        const releaseTerminalHandler = yield* Deferred.make<void>();
        let terminalHandlerWasGated = false;
        let oldAttemptId: RunAttemptId | undefined;
        let replacementAttemptId: RunAttemptId | undefined;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          oldAttemptId = first.attemptId;
          const now = yield* DateTime.now;
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            orchestrator.streamDomainEvents.pipe(
              Stream.filter(predicate),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
          const before = yield* orchestrator.getThreadProjection(threadId);
          const oldTurn = before.providerTurns[0]!;
          const background = {
            type: "turn_item.updated",
            driver,
            turnItem: {
              id: TurnItemId.make("tool:old-completed-attempt"),
              type: "command_execution",
              threadId,
              runId: first.runId,
              nodeId: first.rootNodeId,
              providerThreadId: first.providerThread.id,
              providerTurnId: oldTurn.id,
              nativeItemRef: { driver, nativeId: "old-background", strength: "strong" },
              parentItemId: null,
              ordinal: 1,
              status: "running",
              title: "Old native work",
              input: "old command",
              startedAt: now,
              completedAt: null,
              updatedAt: now,
            },
          } satisfies ProviderAdapterEvent;
          oldBackground = background;
          const backgroundRunning = yield* watch(
            (event) =>
              event.type === "turn-item.updated" && event.payload.id === background.turnItem.id,
          );
          yield* Queue.offer(events, background);
          yield* Fiber.join(backgroundRunning);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("restart-before-completion"),
            threadId,
            messageId: MessageId.make("message:restart-before-completion"),
            text: "Change course",
            attachments: [],
            ...(cutIn ? {} : { modelSelection: composerSelection }),
            dispatchMode: {
              type: cutIn ? "restart_active" : "steer_active",
              targetRunId: first.runId,
            },
            createdBy: cutIn ? "user" : "agent",
            creationSource: cutIn ? "web" : "mcp",
          });
          // The next run starts from an async reaction to the old run's capture, which drain does not await.
          const nextStarting = cutIn
            ? undefined
            : yield* watch(
                (event) =>
                  event.type === "run.updated" &&
                  event.payload.id !== first.runId &&
                  event.payload.status === "starting",
              );
          // The native turn settles before its restart effect. A retained old
          // background artifact must not make that attempt a second root writer.
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...oldTurn, status: rootStatus, completedAt: now },
          });
          const rootTerminal = {
            type: "turn.terminal",
            driver,
            providerThreadId: first.providerThread.id,
            providerTurnId: oldTurn.id,
            runOrdinal: first.runOrdinal,
            ...(rootStatus === "failed"
              ? {
                  status: "failed" as const,
                  failureItemOrdinal: 2,
                  failure: makeProviderFailure({ message: "Native root failed" }),
                }
              : { status: "completed" as const, failure: null }),
            threadDisposition: "reusable",
          } satisfies ProviderAdapterEvent;
          if (publishTerminal) yield* Queue.offer(events, rootTerminal);
          if (cutIn && publishTerminal) {
            // The projection is terminal, but the old ingestor has not handled
            // turn.terminal yet. Stop outcomes are queued before replacement.
            yield* Deferred.await(terminalHandlerBlocked);
          } else {
            const pastTerminal = yield* watch(
              (event) =>
                event.type === "turn-item.updated" &&
                event.payload.id === background.turnItem.id &&
                event.payload.type === "command_execution" &&
                event.payload.output === "ROOT_TERMINAL_PROCESSED",
            );
            yield* Queue.offer(events, {
              ...background,
              turnItem: { ...background.turnItem, output: "ROOT_TERMINAL_PROCESSED" },
            });
            yield* Fiber.join(pastTerminal);
          }
          const replacementRunning = yield* watch(
            (event) =>
              event.type === "provider-turn.updated" &&
              event.payload.id !== oldTurn.id &&
              event.payload.status === "running",
          );
          yield* worker.drain();
          if (nextStarting !== undefined) {
            yield* Fiber.join(nextStarting);
            yield* worker.drain();
          }
          yield* Fiber.join(replacementRunning);
          assert.lengthOf(started, 2);
          assert.lengthOf(cancellations, cutIn ? 1 : 0);
          if (cutIn) {
            assert.isTrue(cancellations[0]?.requestRuntimeRestart);
            assert.isTrue(cancellations[0]?.replacementFollows);
            if (publishTerminal) assert.isFalse(yield* Deferred.isDone(releaseTerminalHandler));
          }
          const replacement = started[1]!;
          replacementAttemptId = replacement.attemptId;
          if (cutIn) assert.equal(replacement.runId, first.runId);
          else
            assert.notEqual(
              replacement.runId,
              first.runId,
              "routine selection waits for the next run",
            );
          assert.notEqual(replacement.attemptId, first.attemptId);
          const current = yield* orchestrator.getThreadProjection(threadId);
          const root = current.nodes.find((node) => node.id === replacement.rootNodeId)!;
          const messageId = MessageId.make("message:replacement-root-once");
          const message = {
            id: messageId,
            threadId,
            runId: replacement.runId,
            nodeId: replacement.rootNodeId,
            role: "assistant",
            text: "NEW_ROOT_ONCE",
            attachments: [],
            streaming: false,
            createdBy: "agent",
            creationSource: "provider",
            createdAt: now,
            updatedAt: now,
          } as const;
          yield* Queue.offer(events, { type: "message.updated", driver, message });
          yield* Queue.offer(events, {
            type: "node.updated",
            driver,
            node: {
              ...root,
              nativeItemRef: { driver, nativeId: "NEW_ROOT_ONCE", strength: "strong" },
            },
          });
          const rootToolId = TurnItemId.make("tool:replacement-root-once");
          const nextTurn = current.providerTurns.find(
            (turn) => turn.runAttemptId === replacement.attemptId,
          )!;
          yield* Queue.offer(events, {
            ...background,
            turnItem: {
              ...background.turnItem,
              id: rootToolId,
              runId: replacement.runId,
              nodeId: replacement.rootNodeId,
              providerTurnId: nextTurn.id,
              input: "NEW_ROOT_ONCE",
              status: "completed",
              completedAt: now,
            },
          });
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...nextTurn, status: "completed", completedAt: now },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: replacement.providerThread.id,
            providerTurnId: nextTurn.id,
            runOrdinal: replacement.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Deferred.await(replacementIngestionEnded);
          if (cutIn && publishTerminal) {
            yield* Deferred.succeed(releaseTerminalHandler, undefined);
          } else if (!cutIn) {
            yield* Queue.offer(events, {
              ...background,
              turnItem: {
                ...background.turnItem,
                status: "completed",
                output: "OLD_TOOL_TAIL",
                completedAt: now,
              },
            });
          }
          if (!publishTerminal) yield* Queue.offer(events, rootTerminal);
          yield* Deferred.await(oldIngestionEnded);
          const sequence = yield* orchestrator.getThreadEventSequence(threadId);
          const stored = yield* orchestrator
            .streamStoredEventsFrom({ threadId, afterSequence: 0 })
            .pipe(
              Stream.takeUntil((event) => event.sequence === sequence),
              Stream.map((event) => event.event),
              Stream.runCollect,
            );
          assert.deepEqual(
            {
              messages: stored.filter(
                (event) => event.type === "message.updated" && event.payload.id === messageId,
              ).length,
              nodes: stored.filter(
                (event) =>
                  event.type === "node.updated" &&
                  event.payload.nativeItemRef?.nativeId === "NEW_ROOT_ONCE",
              ).length,
              tools: stored.filter(
                (event) => event.type === "turn-item.updated" && event.payload.id === rootToolId,
              ).length,
            },
            { messages: 1, nodes: 1, tools: 1 },
          );
          const oldEnds = stored.filter(
            (event) =>
              event.type === "turn-item.updated" &&
              event.payload.id === background.turnItem.id &&
              (event.payload.status === "completed" || event.payload.status === "interrupted"),
          );
          assert.lengthOf(oldEnds, 1);
          const oldEnd = oldEnds[0];
          assert.equal(oldEnd?.type, "turn-item.updated");
          if (oldEnd?.type !== "turn-item.updated") return;
          assert.equal(oldEnd.payload.nodeId, first.rootNodeId);
          assert.equal(oldEnd.payload.status, cutIn ? "interrupted" : "completed");
        }).pipe(
          Effect.provide(
            layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Layer.succeed(StreamClock.StreamClockHooks, {
                    beginAttempt: () => Effect.void,
                    observe: () => Effect.void,
                    endAttempt: (_threadId, _runId, attemptId) =>
                      Effect.gen(function* () {
                        if (attemptId === oldAttemptId)
                          yield* Deferred.succeed(oldIngestionEnded, undefined);
                        if (attemptId === replacementAttemptId)
                          yield* Deferred.succeed(replacementIngestionEnded, undefined);
                      }),
                  }),
                  Layer.mock(ProviderTurnAnalytics, {
                    runStarted: () => Effect.void,
                    runSettled: () => Effect.void,
                    turnCompleted: (properties) =>
                      Effect.gen(function* () {
                        if (
                          !cutIn ||
                          !publishTerminal ||
                          terminalHandlerWasGated ||
                          properties.providerTurn.status !== "completed"
                        )
                          return;
                        terminalHandlerWasGated = true;
                        yield* Deferred.succeed(terminalHandlerBlocked, undefined);
                        yield* Deferred.await(releaseTerminalHandler);
                      }),
                  }),
                ),
              ),
            ),
          ),
        );
      }),
    ),
);

it.effect.each([
  "in the restart gap",
  "after the replacement turn",
  "after a mid-turn update",
] as const)(
  "keeps a soft-restarted attempt's surviving subagent to its terminal: completes %s",
  (completes) =>
    Effect.scoped(
      Effect.gen(function* () {
        let oldTurn: OrchestrationV2ProviderTurn | undefined;
        let survivor: Extract<ProviderAdapterEvent, { type: "turn_item.updated" }> | undefined;
        let survivorRow: OrchestrationV2Subagent | undefined;
        const midTurn = completes === "after a mid-turn update";
        const survivorCompleted = () =>
          Effect.gen(function* () {
            const now = yield* DateTime.now;
            if (midTurn)
              yield* Queue.offer(events, {
                type: "subagent.updated",
                driver,
                subagent: {
                  ...survivorRow!,
                  status: "completed",
                  result: "SURVIVOR_DONE",
                  completedAt: now,
                  updatedAt: now,
                },
              });
            yield* Queue.offer(events, {
              ...survivor!,
              turnItem: {
                ...survivor!.turnItem,
                status: "completed",
                result: "SURVIVOR_DONE",
                completedAt: now,
              } as OrchestrationV2TurnItem,
            });
          });
        const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `soft-restart-surviving-subagent-${completes.replaceAll(" ", "-")}`,
          true,
          // ACP without native steering restarts the turn on a routine steer.
          // Its soft interrupt cancels the foreground and carries live
          // subagents over instead of terminalizing them.
          (input): Effect.Effect<void, ProviderAdapterInterruptError> =>
            Effect.gen(function* () {
              assert.notEqual(input.requestRuntimeRestart, true);
              const now = yield* DateTime.now;
              yield* Queue.offer(events, {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...oldTurn!, status: "interrupted", completedAt: now },
              });
              yield* Queue.offer(events, {
                type: "turn.terminal",
                driver,
                providerThreadId: oldTurn!.providerThreadId,
                providerTurnId: oldTurn!.id,
                runOrdinal: started[0]!.runOrdinal,
                status: "interrupted",
                failure: null,
                threadDisposition: "reusable",
              });
              // Published before the replacement attempt has subscribed.
              if (completes === "in the restart gap") yield* survivorCompleted();
            }),
          { supportsActiveSteering: false },
        );
        const oldIngestionEnded = yield* Deferred.make<void>();
        const replacementIngestionEnded = yield* Deferred.make<void>();
        let oldAttemptId: RunAttemptId | undefined;
        let replacementAttemptId: RunAttemptId | undefined;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          oldAttemptId = first.attemptId;
          const now = yield* DateTime.now;
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            orchestrator.streamDomainEvents.pipe(
              Stream.filter(predicate),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
          oldTurn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
          survivor = {
            type: "turn_item.updated",
            driver,
            turnItem: {
              id: TurnItemId.make("subagent:surviving"),
              type: "subagent",
              threadId,
              runId: first.runId,
              nodeId: first.rootNodeId,
              providerThreadId: first.providerThread.id,
              providerTurnId: oldTurn.id,
              nativeItemRef: { driver, nativeId: "surviving-task", strength: "strong" },
              parentItemId: null,
              ordinal: 1,
              status: "running",
              title: "Surviving subagent",
              startedAt: now,
              completedAt: null,
              updatedAt: now,
              subagentId: NodeId.make("node:surviving-subagent"),
              origin: "provider_native",
              driver,
              providerInstanceId: instanceId,
              childThreadId: null,
              prompt: "keep working",
              result: null,
            },
          };
          const survivorRunning = yield* watch(
            (event) =>
              event.type === "turn-item.updated" && event.payload.id === survivor!.turnItem.id,
          );
          yield* Queue.offer(events, survivor);
          yield* Fiber.join(survivorRunning);

          const replacementRunning = yield* watch(
            (event) =>
              event.type === "provider-turn.updated" &&
              event.payload.id !== oldTurn!.id &&
              event.payload.status === "running",
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("soft-restart"),
            threadId,
            messageId: MessageId.make("message:soft-restart"),
            text: "Change course",
            attachments: [],
            dispatchMode: { type: "steer_active", targetRunId: first.runId },
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* worker.drain();
          yield* Fiber.join(replacementRunning);
          assert.lengthOf(started, 2);
          const replacement = started[1]!;
          assert.equal(replacement.runId, first.runId);
          replacementAttemptId = replacement.attemptId;
          const nextTurn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns.find(
            (turn) => turn.runAttemptId === replacement.attemptId,
          )!;
          if (midTurn) {
            // A progress update while the replacement root is open must not
            // make the replacement wait for a terminal it will not receive.
            survivorRow = {
              id:
                survivor!.turnItem.type === "subagent"
                  ? survivor!.turnItem.subagentId
                  : NodeId.make("unused"),
              threadId,
              runId: first.runId,
              parentNodeId: first.rootNodeId,
              origin: "provider_native",
              createdBy: "agent",
              driver,
              providerInstanceId: instanceId,
              providerThreadId: null,
              childThreadId: null,
              nativeTaskRef: { driver, nativeId: "surviving-task", strength: "strong" },
              prompt: "keep working",
              title: "Surviving subagent",
              model: null,
              status: "running",
              result: null,
              startedAt: now,
              completedAt: null,
              updatedAt: now,
            };
            const progressStored = yield* watch(
              (event) =>
                event.type === "turn-item.updated" &&
                event.payload.id === survivor!.turnItem.id &&
                event.payload.title === "Surviving subagent: still working",
            );
            yield* Queue.offer(events, { type: "subagent.updated", driver, subagent: survivorRow });
            yield* Queue.offer(events, {
              ...survivor!,
              turnItem: { ...survivor!.turnItem, title: "Surviving subagent: still working" },
            });
            yield* Fiber.join(progressStored);
          }
          const replacementRootSettled = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.activeAttemptId === replacement.attemptId &&
              event.payload.status === "completed",
          );
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...nextTurn, status: "completed", completedAt: now },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: replacement.providerThread.id,
            providerTurnId: nextTurn.id,
            runOrdinal: replacement.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          // The replacement root has settled before the survivor reports.
          yield* Fiber.join(replacementRootSettled);
          if (completes !== "in the restart gap") yield* survivorCompleted();
          yield* Deferred.await(oldIngestionEnded);
          yield* Deferred.await(replacementIngestionEnded);
          yield* worker.drain();

          const sequence = yield* orchestrator.getThreadEventSequence(threadId);
          const stored = yield* orchestrator
            .streamStoredEventsFrom({ threadId, afterSequence: 0 })
            .pipe(
              Stream.takeUntil((event) => event.sequence === sequence),
              Stream.map((event) => event.event),
              Stream.runCollect,
            );
          assert.deepEqual(
            stored.flatMap((event) =>
              event.type === "turn-item.updated" && event.payload.id === survivor!.turnItem.id
                ? [event.payload.status]
                : [],
            ),
            midTurn ? ["running", "running", "completed"] : ["running", "completed"],
          );
          const projected = yield* orchestrator.getThreadProjection(threadId);
          if (midTurn)
            assert.equal(
              projected.subagents.find((row) => row.id === survivorRow!.id)?.status,
              "completed",
            );
          assert.equal(projected.runs[0]?.status, "completed");
        }).pipe(
          Effect.provide(
            layer.pipe(
              Layer.provide(
                Layer.succeed(StreamClock.StreamClockHooks, {
                  beginAttempt: () => Effect.void,
                  observe: () => Effect.void,
                  endAttempt: (_threadId, _runId, attemptId) =>
                    Effect.gen(function* () {
                      if (attemptId === oldAttemptId)
                        yield* Deferred.succeed(oldIngestionEnded, undefined);
                      if (attemptId === replacementAttemptId)
                        yield* Deferred.succeed(replacementIngestionEnded, undefined);
                    }),
                }),
              ),
            ),
          ),
        );
      }),
    ),
);

it.effect("sends a selected held message once and preserves the remaining queue order", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("send-held-message");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* Effect.forEach(["queued-first", "selected", "queued-last"], (text) =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(text),
            threadId,
            messageId: MessageId.make(`message:${text}`),
            text,
            attachments: [],
            modelSelection: runSelection,
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          }),
        );
        const before = yield* orchestrator.getThreadProjection(threadId);
        const selected = before.runs.find(
          (run) => run.userMessageId === MessageId.make("message:selected"),
        )!;
        const sink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        // Restart recovery cancels the active run and holds every queued message.
        yield* sink.write({
          events: [
            ...before.runs.map((run) => ({
              id: EventId.make(`restart:${run.id}`),
              type: "run.updated" as const,
              threadId,
              runId: run.id,
              occurredAt: now,
              payload:
                run.status === "queued"
                  ? { ...run, queueHeld: true }
                  : { ...run, status: "cancelled" as const, completedAt: now },
            })),
            ...before.providerTurns.map((turn) => ({
              id: EventId.make(`restart:${turn.id}`),
              type: "provider-turn.updated" as const,
              threadId,
              occurredAt: now,
              payload: { ...turn, status: "cancelled" as const, completedAt: now },
            })),
          ],
        });
        const command = {
          type: "queued-run.start" as const,
          commandId: CommandId.make("send-selected"),
          threadId,
          runId: selected.id,
        };
        yield* orchestrator.dispatch(command);
        yield* worker.drain();
        yield* orchestrator.dispatch(command);
        yield* worker.drain();
        const after = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(after.runs.find((run) => run.id === selected.id)?.status, "running");
        assert.deepEqual(
          started.map((input) => input.message.text),
          ["first", "selected"],
        );
        assert.equal(started[1]?.runId, selected.id);
        assert.equal(started[1]?.message.messageId, selected.userMessageId);
        assert.deepEqual(started[1]?.modelSelection, runSelection);
        assert.deepEqual(steered, []);
        assert.lengthOf(
          after.messages.filter((message) => message.id === selected.userMessageId),
          1,
        );
        assert.deepEqual(
          after.runs.filter((run) => run.status === "queued").map((run) => run.userMessageId),
          [MessageId.make("message:queued-first"), MessageId.make("message:queued-last")],
        );
        assert.isFalse(after.runs.some((run) => run.status === "queued" && run.queueHeld));
        const duplicate = yield* orchestrator
          .dispatch({
            ...command,
            commandId: CommandId.make("send-selected-again"),
          })
          .pipe(Effect.flip);
        assert.equal(duplicate._tag, "OrchestratorDispatchError");
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each(
  (["preparing", "starting", "running"] as const).flatMap((status) =>
    [false, true].map((direct) => ({ status, direct })),
  ),
)("delivers a deferred steer for a $status run (direct: $direct)", ({ status, direct }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const restarting = status === "starting" && !direct;
      const { started, steered, layer, startFirstTurn, events } = yield* nextTurnSelectionHarness(
        `deferred-steer-${status}-${direct}`,
        restarting,
        undefined,
        { supportsActiveSteering: !restarting },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const before = yield* orchestrator.getThreadProjection(threadId);
        const run = before.runs[0]!;
        const turn = before.providerTurns[0]!;
        const now = yield* DateTime.now;
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("setup-run"),
              type: "run.updated",
              threadId,
              occurredAt: now,
              payload: { ...run, status },
            },
            {
              id: EventId.make("setup-turn"),
              type: "provider-turn.updated",
              threadId,
              occurredAt: now,
              payload: { ...turn, status: "pending" },
            },
          ],
        });
        if (status === "preparing" && !direct) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("edited-steer"),
            threadId,
            messageId: MessageId.make("message:edited-steer"),
            text: "edit this steer",
            attachments: [],
            deliveryIntent: "steer",
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          const edited = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.userMessageId === MessageId.make("message:edited-steer"),
          )!;
          assert.equal(edited.steerWhenReadyRunId, run.id);
          yield* orchestrator.dispatch({
            type: "queued-run.edit",
            commandId: CommandId.make("edit-steer-to-compact"),
            modelSelection: composerSelection,
            threadId,
            runId: edited.id,
            text: "/compact",
          });
          const compact = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.id === edited.id,
          )!;
          assert.isUndefined(compact.steerWhenReadyRunId);
          assert.deepEqual(compact.modelSelection, composerSelection);
          assert.equal(compact.queuePosition, edited.queuePosition);
        }
        if (direct) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("earlier-queue"),
            threadId,
            messageId: MessageId.make("message:earlier-queue"),
            text: "earlier queued selection",
            modelSelection: composerSelection,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
        }
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("queue"),
          threadId,
          messageId: MessageId.make("message:steer-after-setup"),
          text: "steer after setup",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          ...(direct ? { deliveryIntent: "steer" as const } : {}),
          createdBy: "user",
          creationSource: "web",
        });
        const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (candidate) => candidate.userMessageId === MessageId.make("message:steer-after-setup"),
        )!;
        assert.deepEqual(
          queued.modelSelection,
          status === "preparing" && !direct ? composerSelection : runSelection,
        );
        for (const text of ["/compact", "/logout"]) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`queue-${text}`),
            threadId,
            messageId: MessageId.make(`message:${text}`),
            text,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          const maintenance = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.userMessageId === MessageId.make(`message:${text}`),
          )!;
          yield* orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make(`promote-${text}`),
            threadId,
            queuedRunId: maintenance.id,
            targetRunId: run.id,
          });
          const promoted = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.id === maintenance.id,
          )!;
          assert.equal(promoted.status, "queued");
          assert.equal(promoted.queuePosition, 1);
        }
        const command = {
          type: "queued-message.promote-to-steer" as const,
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queued.id,
          targetRunId: run.id,
        };
        if (!direct) {
          yield* orchestrator.dispatch(command);
          yield* orchestrator.dispatch(command);
        }
        let secondQueuedId: typeof queued.id | undefined;
        if (restarting) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("second"),
            threadId,
            messageId: MessageId.make("message:second"),
            text: "second steer",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          secondQueuedId = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.userMessageId === MessageId.make("message:second"),
          )!.id;
          yield* orchestrator.dispatch({
            ...command,
            commandId: CommandId.make("promote-second"),
            queuedRunId: secondQueuedId,
          });
        }
        const secondReDeferred = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === secondQueuedId &&
              event.payload.status === "queued",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        const secondPromoted = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === secondQueuedId &&
              event.payload.status === "cancelled",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* worker.drain();
        assert.deepEqual(steered, []);
        const promoted = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === queued.id &&
              event.payload.status === "cancelled",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("ready-run"),
              type: "run.updated",
              threadId,
              occurredAt: now,
              payload: run,
            },
          ],
        });
        yield* Queue.offer(events, { type: "provider_turn.updated", driver, providerTurn: turn });
        yield* Fiber.join(promoted);
        if (restarting) yield* Fiber.join(secondReDeferred);
        yield* worker.drain();
        if (restarting) {
          yield* Fiber.join(secondPromoted);
          yield* worker.drain();
          // Fork: a restart delivers each steer after the urgent-steering interruption note.
          assert.deepEqual(
            started.map((turn) => turn.message.text.split("\n\n").at(-1)),
            ["first", "steer after setup", "second steer"],
          );
        } else {
          assert.deepEqual(steered, ["steer after setup"]);
          assert.lengthOf(started, 1);
        }
        const after = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          after.messages.find((message) => message.id === queued.userMessageId)?.runId,
          run.id,
        );
        assert.equal(after.runs.find((candidate) => candidate.id === run.id)?.status, "running");
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("force sends multiple queued messages and can force send a requeued message again", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "multiple-promoted-messages",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const queue = (text: string, commandId: string) =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(commandId),
            threadId,
            messageId: MessageId.make(`message:${text}`),
            text,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
        for (const text of ["one", "two", "remaining"]) yield* queue(text, `queue-${text}`);
        const promote = Effect.fn("test.promote")(function* (text: string, commandId: string) {
          const projection = yield* orchestrator.getThreadProjection(threadId);
          const queued = projection.runs.find(
            (run) =>
              run.status === "queued" && run.userMessageId === MessageId.make(`message:${text}`),
          )!;
          yield* orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make(commandId),
            threadId,
            queuedRunId: queued.id,
            targetRunId: started[0]!.runId,
          });
        });
        yield* promote("one", "promote-one");
        yield* promote("two", "promote-two");
        yield* worker.drain();
        assert.deepEqual(steered, ["one", "two"]);

        // The completion-race fallback redispatches the same message into the queue.
        yield* queue("one", "requeue-one");
        const requeued = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          requeued.turnItems.find(
            (item) => item.type === "user_message" && item.messageId === "message:one",
          )?.status,
          "pending",
        );
        yield* promote("one", "promote-one-again");
        yield* worker.drain();
        assert.deepEqual(steered, ["one", "two", "one"]);
        assert.lengthOf(started, 1);
        const final = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(
          final.runs.filter((run) => run.status === "queued").map((run) => run.userMessageId),
          [MessageId.make("message:remaining")],
        );
        for (const text of ["one", "two"]) {
          const items = final.turnItems.filter(
            (item) => item.type === "user_message" && item.messageId === `message:${text}`,
          );
          assert.lengthOf(items, 1);
          assert.equal(items[0]?.status, "completed");
        }
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("keeps a message queued when send now races with a running turn", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("send-queued-race");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("queue"),
          threadId,
          messageId: MessageId.make("message:queued"),
          text: "queued",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        const before = yield* orchestrator.getThreadProjection(threadId);
        const queued = before.runs.find((run) => run.status === "queued")!;
        const error = yield* orchestrator
          .dispatch({
            type: "queued-run.start",
            commandId: CommandId.make("send-now"),
            threadId,
            runId: queued.id,
          })
          .pipe(Effect.flip);
        yield* worker.drain();
        assert.equal(error._tag, "OrchestratorDispatchError");
        assert.equal(started.length, 1);
        const after = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(after.runs, before.runs);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

// regression: #19210 a provider that can restart the turn must still steer, since restarting ends its native subagents
it.effect(
  "steers a changed turn-scoped selection into a running turn the provider could restart",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, steeredSelections, layer, startFirstTurn } =
          yield* nextTurnSelectionHarness("steering-selection-change", true);
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const steer = (id: string, selection: ModelSelection) =>
            orchestrator
              .dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(id),
                threadId,
                messageId: MessageId.make(`message:${id}`),
                text: id,
                attachments: [],
                modelSelection: selection,
                dispatchMode: { type: "steer_active", targetRunId: started[0]!.runId },
                createdBy: "user",
                creationSource: "web",
              })
              .pipe(Effect.andThen(worker.drain()));

          yield* steer("steer-changed", composerSelection);
          const changed = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, ["steer-changed"]);
          assert.equal(started.length, 1);
          assert.lengthOf(changed.attempts, 1);
          assert.equal(changed.runs[0]?.status, "running");
          assert.deepEqual(changed.runs[0]?.modelSelection, runSelection);
          assert.deepEqual(changed.thread.modelSelection, composerSelection);

          yield* steer("steer-reverted", runSelection);
          const reverted = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, ["steer-changed", "steer-reverted"]);
          assert.lengthOf(reverted.attempts, 1);
          assert.deepEqual(reverted.thread.modelSelection, runSelection);

          const otherSelection = {
            instanceId: ProviderInstanceId.make("codex-work"),
            model: "other",
          };
          const sink = yield* EventSink.EventSinkV2;
          yield* sink.write({
            events: [
              {
                id: EventId.make("switched-away"),
                type: "thread.provider-switched",
                threadId,
                providerInstanceId: otherSelection.instanceId,
                occurredAt: yield* DateTime.now,
                payload: {
                  ...reverted.thread,
                  providerInstanceId: otherSelection.instanceId,
                  modelSelection: otherSelection,
                },
              },
            ],
          });
          yield* steer("steer-back", runSelection);
          const back = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, ["steer-changed", "steer-reverted", "steer-back"]);
          // The adapter gets each steer's selection so it can switch the live turn, and back.
          assert.deepEqual(steeredSelections, [composerSelection, runSelection, runSelection]);
          assert.equal(back.thread.providerInstanceId, instanceId);
          assert.deepEqual(back.thread.modelSelection, runSelection);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect("restarts the turn for an image when native steering takes text only", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "steering-text-only-attachment",
        true,
        undefined,
        { activeSteeringAcceptsAttachments: false },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const before = yield* orchestrator.getThreadProjection(threadId);
        const originalStart = before.runs[0]!.startedAt;
        assert.isNotNull(originalStart);
        // A feedback card the run showed before the restart, still waiting for the user.
        const card = {
          type: "feedback_request.record" as const,
          threadId,
          runId: before.runs[0]!.id,
          nodeId: before.runs[0]!.rootNodeId!,
          turnItemId: TurnItemId.make("turn-item:feedback-request:steer"),
          preview: {
            kind: "bug" as const,
            subject: "general",
            expected: "a",
            actual: "b",
            workaround: "",
            trace: null,
          },
        };
        yield* orchestrator.dispatch({
          ...card,
          commandId: CommandId.make("feedback-pending"),
          feedbackStatus: "pending",
        });
        yield* TestClock.adjust("10 seconds");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("steer-image"),
          threadId,
          messageId: MessageId.make("message:steer-image"),
          text: "look at this",
          attachments: [
            {
              type: "image",
              id: ChatAttachmentId.make("steer-image"),
              name: "screenshot.png",
              mimeType: "image/png",
              sizeBytes: 4,
            },
          ],
          modelSelection: runSelection,
          dispatchMode: { type: "steer_active", targetRunId: started[0]!.runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();
        const after = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(after.runs[0]?.id, before.runs[0]?.id);
        assert.deepEqual(after.runs[0]?.startedAt, originalStart);
        assert.equal(after.attempts[0]?.status, "superseded");
        const restartedAt = yield* DateTime.now;
        assert.deepEqual(after.attempts[1]?.startedAt, restartedAt);
        assert.deepEqual(
          after.nodes.find((node) => node.id === after.runs[0]?.rootNodeId)?.startedAt,
          restartedAt,
        );
        assert.deepEqual(steered, []);
        assert.deepEqual(
          started.map((turn) => [turn.message.text, turn.message.attachments.length]),
          [
            ["first", 0],
            ["look at this", 1],
          ],
        );
        // The restart replaced the root, and the user's answer can still close the card.
        assert.notEqual(after.runs[0]?.rootNodeId, card.nodeId);
        yield* orchestrator.dispatch({
          ...card,
          commandId: CommandId.make("feedback-sent"),
          feedbackStatus: "sent",
        });
        const closed = (yield* orchestrator.getThreadProjection(threadId)).turnItems.find(
          (item) => item.id === card.turnItemId,
        );
        assert.deepInclude(closed, {
          status: "completed",
          feedbackStatus: "sent",
          nodeId: card.nodeId,
        });
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("refuses Stop when another run's later turn is running before a restart lands", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "stop-restart-target-moved",
        true,
        undefined,
        { supportsActiveSteering: false },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = yield* startFirstTurn;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("restart"),
          threadId,
          messageId: MessageId.make("message:restart"),
          text: "restart",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "steer_active", targetRunId: started[0]!.runId },
          createdBy: "user",
          creationSource: "web",
        });
        // The restart is still pending, so the first attempt's turn is the captured target.
        const before = yield* orchestrator.getThreadProjection(threadId);
        const captured = before.providerTurns[0]!;
        assert.equal(captured.status, "running");
        assert.notEqual(before.runs[0]?.activeAttemptId, captured.runAttemptId);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("other"),
          threadId,
          messageId: MessageId.make("message:other"),
          text: "other",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        const other = (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)!;
        const now = yield* DateTime.now;
        yield* projections.apply({
          id: EventId.make("event:stop-restart-target-moved:other-turn"),
          type: "provider-turn.updated",
          threadId,
          runId: other.id,
          occurredAt: now,
          payload: {
            ...captured,
            id: ProviderTurnId.make("provider-turn:other"),
            runAttemptId: RunAttemptId.make("attempt:other"),
            nativeTurnRef: { ...captured.nativeTurnRef!, nativeId: "native:other" },
            ordinal: captured.ordinal + 1,
            startedAt: now,
          },
        });
        const stop = yield* Effect.exit(
          orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop"),
            threadId,
            runId: started[0]!.runId,
            holdQueue: true,
          }),
        );
        assert.isTrue(Exit.isFailure(stop));
        assert.include(String(stop), "The captured restart target changed before Stop.");
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each(["complete", "stop-before-end"] as const)(
  "starts a steer that missed the turn in its place on the saved next-turn selection: %s",
  (timing) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `steering-selection-follow-up-${timing}`,
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("steer"),
            threadId,
            messageId: MessageId.make("message:steer"),
            text: "late steer",
            attachments: [],
            modelSelection: composerSelection,
            dispatchMode: { type: "steer_active", targetRunId: first.runId },
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("queued-later"),
            threadId,
            messageId: MessageId.make("message:queued-later"),
            text: "queued later",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          if (timing === "stop-before-end") {
            yield* orchestrator.dispatch({
              type: "run.interrupt",
              commandId: CommandId.make("stop"),
              threadId,
              runId: first.runId,
              holdQueue: true,
            });
          }
          const settled = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === first.runId &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: turn.providerThreadId,
            providerTurnId: turn.id,
            runOrdinal: first.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(settled);
          yield* worker.drain();
          if (timing === "stop-before-end") {
            const queued = (yield* orchestrator.getThreadProjection(threadId)).runs
              .filter((run) => run.status === "queued")
              .toSorted((left, right) => (left.queuePosition ?? 0) - (right.queuePosition ?? 0));
            // Stop wins over a steer that missed the turn: it is not resent and the queue stays held.
            assert.deepEqual(
              queued.map((run) => [run.userMessageId, run.queueHeld === true]),
              [[MessageId.make("message:queued-later"), true]],
            );
            return;
          }
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();

          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, []);
          assert.equal(started.length, 2);
          assert.equal(started[1]?.message.messageId, MessageId.make("message:steer"));
          assert.deepEqual(started[1]?.modelSelection, composerSelection);
          assert.deepEqual(projection.thread.modelSelection, composerSelection);
          const message = projection.turnItems.find(
            (item) =>
              item.type === "user_message" && item.messageId === MessageId.make("message:steer"),
          );
          assert.equal(message?.runId, started[1]!.runId);
          assert.isAbove(
            message!.ordinal,
            Math.max(
              ...projection.turnItems
                .filter((item) => item.runId === first.runId)
                .map((item) => item.ordinal),
            ),
          );
        }).pipe(Effect.provide(layer));
      }),
    ),
);

const declinedSteerTimings = [
  "complete",
  "stop-before-decline",
  "stop-after-decline",
  "queued-model",
  "two-steers",
] as const;

it.effect.each(declinedSteerTimings)(
  "persists a declined steer without blocking the worker: %s",
  (timing) =>
    Effect.scoped(
      Effect.gen(function* () {
        let beforeDecline: Effect.Effect<void> = Effect.void;
        const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `steering-declined-${timing}`,
          false,
          undefined,
          {
            onSteer: (turn) =>
              Effect.suspend(() => beforeDecline).pipe(
                Effect.andThen(
                  Effect.fail(
                    new ProviderAdapter.ProviderAdapterSteerDeclinedError({
                      driver,
                      providerThreadId: turn.providerThread.id,
                      providerTurnId: turn.providerTurnId,
                    }),
                  ),
                ),
              ),
          },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const stop = orchestrator
            .dispatch({
              type: "run.interrupt",
              commandId: CommandId.make("stop"),
              threadId,
              runId: first.runId,
              holdQueue: true,
            })
            .pipe(Effect.asVoid, Effect.orDie);
          if (timing === "stop-before-decline") beforeDecline = stop;
          const steerSelection = { ...runSelection, model: "steer-model" };
          if (timing === "queued-model") {
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("queued-model"),
              threadId,
              messageId: MessageId.make("message:queued-model"),
              text: "already queued",
              attachments: [],
              modelSelection: composerSelection,
              dispatchMode: { type: "queue_after_active" },
              createdBy: "user",
              creationSource: "web",
            });
            beforeDecline = Effect.forEach(["queued-later", "steer-later", "queued-last"], (id) =>
              orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(id),
                threadId,
                messageId: MessageId.make(`message:${id}`),
                text: id,
                attachments: [],
                dispatchMode:
                  id === "steer-later"
                    ? { type: "steer_active", targetRunId: first.runId }
                    : { type: "queue_after_active" },
                createdBy: "user",
                creationSource: "web",
              }),
            ).pipe(Effect.asVoid, Effect.orDie);
          }
          if (timing === "two-steers") {
            // The second steer arrives before the first is declined.
            beforeDecline = orchestrator
              .dispatch({
                type: "message.dispatch",
                commandId: CommandId.make("steer-second"),
                threadId,
                messageId: MessageId.make("message:steer-second"),
                text: "second",
                attachments: [],
                dispatchMode: { type: "steer_active", targetRunId: first.runId },
                createdBy: "user",
                creationSource: "web",
              })
              .pipe(
                Effect.andThen(Effect.sync(() => (beforeDecline = Effect.void))),
                Effect.asVoid,
                Effect.orDie,
              );
          }
          const messageId = MessageId.make("message:declined");
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("steer"),
            threadId,
            messageId,
            text: "follow up",
            attachments: [],
            ...(timing === "queued-model" ? { modelSelection: steerSelection } : {}),
            dispatchMode: { type: "steer_active", targetRunId: first.runId },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          const pending = yield* orchestrator.getThreadProjection(threadId);
          const queued = pending.runs.find(
            (run) => run.userMessageId === messageId && run.id !== first.runId,
          );
          const effects = yield* (yield* EffectOutbox.EffectOutboxV2).listByCommandId(
            CommandId.make("steer"),
          );
          assert.deepEqual(
            effects.map((effect) => [effect.request.type, effect.status]),
            [["provider-turn.steer", "succeeded"]],
          );
          assert.equal(started.length, 1);
          if (timing === "stop-before-decline") {
            assert.isUndefined(queued);
            return;
          }
          assert.equal(queued?.status, "queued");
          assert.equal(queued?.userMessageId, messageId);
          if (timing === "queued-model") {
            assert.deepEqual(queued?.modelSelection, steerSelection);
            assert.deepEqual(
              pending.runs
                .filter((run) => run.status === "queued")
                .toSorted(
                  (left, right) =>
                    (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal),
                )
                .map((run) => run.userMessageId),
              [
                MessageId.make("message:queued-model"),
                messageId,
                MessageId.make("message:queued-later"),
                MessageId.make("message:steer-later"),
                MessageId.make("message:queued-last"),
              ],
            );
            return;
          }
          if (timing === "two-steers") {
            assert.deepEqual(
              pending.runs
                .filter((run) => run.status === "queued")
                .toSorted(
                  (left, right) =>
                    (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal),
                )
                .map((run) => run.userMessageId),
              [messageId, MessageId.make("message:steer-second")],
            );
            return;
          }
          if (timing === "stop-after-decline") {
            yield* stop;
            yield* worker.drain();
            yield* orchestrator.resumeQueuedRuns;
            yield* worker.drain();
            const held = yield* orchestrator.getThreadProjection(threadId);
            assert.equal(held.runs.find((run) => run.id === queued?.id)?.queueHeld, true);
            assert.equal(started.length, 1);
            return;
          }
          const settled = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === first.runId &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const turn = pending.providerTurns[0]!;
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: turn.providerThreadId,
            providerTurnId: turn.id,
            runOrdinal: first.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(settled);
          yield* worker.drain();
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();
          assert.equal(started.length, 2);
          assert.equal(started[1]?.message.messageId, messageId);
          assert.equal(started[1]?.runId, queued?.id);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

// regression: #41509 a declined steer of a delegated completion wake must still queue the wake
it.effect("queues a delegated completion wake whose steer the provider declined", () =>
  Effect.gen(function* () {
    const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      "steering-declined-delegated-completion",
      false,
      undefined,
      {
        onSteer: (turn) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterSteerDeclinedError({
              driver,
              providerThreadId: turn.providerThread.id,
              providerTurnId: turn.providerTurnId,
            }),
          ),
      },
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const first = started[0]!;
      const messageId = MessageId.make("message:declined-wake");
      const taskId = NodeId.make("task:declined-wake");
      const parentRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.id === first.runId,
      )!;
      const now = yield* DateTime.now;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("event:declined-wake:cohort"),
            type: "run.updated",
            threadId,
            runId: first.runId,
            occurredAt: now,
            payload: {
              ...parentRun,
              delegatedCompletion: {
                disposition: "open",
                nextGeneration: 2,
                delivery: {
                  generation: 1,
                  messageId,
                  taskIds: [taskId],
                  // The wake carries the run's purpose, so it may steer that run.
                  purposeCauses: [
                    {
                      taskId,
                      runId: RunId.make("run:declined-wake-child"),
                      purpose: executionPurposeOf(parentRun),
                    },
                  ],
                },
              },
            },
          },
          {
            id: EventId.make("event:declined-wake:task"),
            type: "subagent.updated",
            threadId,
            runId: first.runId,
            nodeId: taskId,
            occurredAt: now,
            payload: {
              id: taskId,
              threadId,
              runId: first.runId,
              parentNodeId: first.rootNodeId,
              origin: "app_owned",
              createdBy: "agent",
              driver,
              providerInstanceId: instanceId,
              providerThreadId: null,
              childThreadId: null,
              nativeTaskRef: null,
              prompt: "Do background work",
              title: "Background test",
              model: null,
              completionWake: "always",
              completionDelivery: { state: "claimed", observedByRunId: null },
              status: "completed",
              result: "done",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
            },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("wake"),
        threadId,
        messageId,
        text: "Delegated task completed",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        delegatedCompletion: { parentRunId: first.runId, generation: 1, taskIds: [taskId] },
        createdBy: "agent",
        creationSource: "server",
      });
      yield* worker.drain();
      const effects = yield* (yield* EffectOutbox.EffectOutboxV2).listByCommandId(
        CommandId.make("wake"),
      );
      assert.deepEqual(
        effects.map((effect) => [effect.request.type, effect.status]),
        [["provider-turn.steer", "succeeded"]],
        "the declined steer's queue fallback was rejected",
      );
      const pending = yield* orchestrator.getThreadProjection(threadId);
      const queued = pending.runs.find(
        (run) => run.userMessageId === messageId && run.id !== first.runId,
      );
      assert.equal(queued?.status, "queued");

      const turn = pending.providerTurns[0]!;
      const settled = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === first.runId &&
            event.payload.status === "completed",
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );
      yield* Queue.offer(events, {
        type: "provider_turn.updated",
        driver,
        providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
      });
      yield* Queue.offer(events, {
        type: "turn.terminal",
        driver,
        providerThreadId: turn.providerThreadId,
        providerTurnId: turn.id,
        runOrdinal: first.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Fiber.join(settled);
      yield* worker.drain();
      yield* orchestrator.resumeQueuedRuns;
      yield* worker.drain();
      assert.equal(started[1]?.message.messageId, messageId, "the parent was never woken");
    }).pipe(Effect.provide(layer));
  }),
);

// regression: #51965 a delegated completion acknowledged as queued is lost when the provider reconnects
it.effect(
  "re-delivers a delegated completion whose queued steer the provider dropped on reconnect",
  () =>
    Effect.gen(function* () {
      const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "steering-declined-delegated-completion",
        false,
        undefined,
        { supportsActiveSteering: true, activeSteeringAcceptsAttachments: true },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        // Two sibling tasks finish one after another; each wake is steered and accepted on its own.
        const wakes = [1, 2].map((generation) => ({
          generation,
          messageId: MessageId.make(`message:dropped-wake-${generation}`),
          taskId: NodeId.make(`task:dropped-wake-${generation}`),
        }));
        const taskIds = wakes.map((wake) => wake.taskId);
        for (const { generation, messageId, taskId } of wakes) {
          const parentRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.id === first.runId,
          )!;
          const now = yield* DateTime.now;
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make(`event:dropped-wake:cohort-${generation}`),
                type: "run.updated",
                threadId,
                runId: first.runId,
                occurredAt: now,
                payload: {
                  ...parentRun,
                  delegatedCompletion: {
                    disposition: "open",
                    nextGeneration: generation + 1,
                    delivery: {
                      generation,
                      messageId,
                      taskIds: [taskId],
                      purposeCauses: [{ taskId, ...completionSource(taskId, parentRun) }],
                    },
                  },
                },
              },
              {
                id: EventId.make(`event:dropped-wake:task-${generation}`),
                type: "subagent.updated",
                threadId,
                runId: first.runId,
                nodeId: taskId,
                occurredAt: now,
                payload: {
                  id: taskId,
                  threadId,
                  runId: first.runId,
                  parentNodeId: first.rootNodeId,
                  origin: "app_owned",
                  createdBy: "agent",
                  driver,
                  providerInstanceId: instanceId,
                  providerThreadId: null,
                  childThreadId: null,
                  nativeTaskRef: null,
                  prompt: "Do background work",
                  title: "Background test",
                  model: null,
                  completionWake: "always",
                  completionDelivery: { state: "claimed", observedByRunId: null },
                  completionSource: completionSource(taskId, parentRun),
                  status: "completed",
                  result: "done",
                  startedAt: now,
                  completedAt: now,
                  updatedAt: now,
                },
              },
            ],
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`wake-${generation}`),
            threadId,
            messageId,
            text: "Delegated task completed",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            delegatedCompletion: { parentRunId: first.runId, generation, taskIds: [taskId] },
            createdBy: "agent",
            creationSource: "server",
          });
          yield* worker.drain();
        }
        // Claude acknowledged the steer as queued only, then the connection closed before it started.
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        for (const { messageId } of wakes) {
          yield* Queue.offer(events, {
            type: "steer.updated",
            driver,
            threadId,
            runId: first.runId,
            messageId,
            status: "cancelled",
          });
        }
        const settled = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === first.runId &&
              event.payload.status === "interrupted",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "interrupted", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: first.runOrdinal,
          status: "interrupted",
          failure: null,
          threadDisposition: "broken",
        });
        yield* Fiber.join(settled);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
        const after = yield* orchestrator.getThreadProjection(threadId);
        for (const taskId of taskIds) {
          assert.notEqual(
            after.subagents.find((task) => task.id === taskId)?.completionDelivery?.state,
            "delivered",
            "a steer the provider never started is recorded as delivered",
          );
        }
        // The replacement wake runs and completes; the dropped wake must not be replaced again.
        const replacement = after.runs.find((run) => run.id === first.runId)?.delegatedCompletion
          ?.delivery;
        assert.equal(replacement?.generation, 3);
        assert.sameMembers([...(replacement?.taskIds ?? [])], taskIds);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("replacement-wake"),
          threadId,
          messageId: replacement!.messageId,
          text: "Delegated task completed",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          delegatedCompletion: {
            parentRunId: first.runId,
            generation: replacement!.generation,
            taskIds: replacement!.taskIds,
          },
          createdBy: "agent",
          creationSource: "server",
        });
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
        const second = started[1]!;
        assert.equal(second.message.messageId, replacement!.messageId);
        const completeTurn = (turn: ProviderAdapter.ProviderAdapterTurnInput) =>
          Effect.gen(function* () {
            const providerTurnId = ProviderTurnId.make(`provider-turn:${turn.attemptId}`);
            const now = yield* DateTime.now;
            yield* Queue.offer(events, {
              type: "provider_turn.updated",
              driver,
              providerTurn: {
                id: providerTurnId,
                providerThreadId: turn.providerThread.id,
                nodeId: turn.rootNodeId,
                runAttemptId: turn.attemptId,
                nativeTurnRef: { driver, nativeId: `native:${turn.attemptId}`, strength: "strong" },
                ordinal: turn.providerTurnOrdinal,
                status: "completed",
                startedAt: now,
                completedAt: now,
              },
            });
            yield* Queue.offer(events, {
              type: "turn.terminal",
              driver,
              providerThreadId: turn.providerThread.id,
              providerTurnId,
              runOrdinal: turn.runOrdinal,
              status: "completed",
              failure: null,
              threadDisposition: "reusable",
            });
          });
        const queueMessage = (id: string) =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId,
            messageId: MessageId.make(id),
            text: id,
            attachments: [],
            modelSelection: runSelection,
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
        const runSettled = (match: (run: OrchestrationV2Run) => boolean) =>
          orchestrator.streamDomainEvents.pipe(
            Stream.filter((event) => event.type === "run.updated" && match(event.payload)),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
        yield* queueMessage("message:after-replacement");
        yield* queueMessage("message:sentinel");
        const replacementDone = yield* runSettled(
          (run) => run.id === second.runId && run.status === "completed",
        );
        yield* completeTurn(second);
        yield* Fiber.join(replacementDone);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
        const next = started[2]!;
        assert.equal(next.message.messageId, MessageId.make("message:after-replacement"));
        // Reactions run in event order, so the sentinel leaves the queue only after the reaction
        // to the replacement settling the parent run has finished.
        const sentinelDequeued = yield* runSettled(
          (run) =>
            run.userMessageId === MessageId.make("message:sentinel") && run.status !== "queued",
        );
        const nextDone = yield* runSettled(
          (run) => run.id === next.runId && run.status === "completed",
        );
        yield* completeTurn(next);
        yield* Fiber.join(nextDone);
        // The worker runs the ended turn's effects before its reaction moves the queue.
        yield* worker.drain();
        yield* Fiber.join(sentinelDequeued);
        const final = yield* orchestrator.getThreadProjection(threadId);
        for (const taskId of taskIds) {
          assert.equal(
            final.subagents.find((task) => task.id === taskId)?.completionDelivery?.state,
            "delivered",
          );
        }
        assert.deepEqual(final.runs.find((run) => run.id === first.runId)?.delegatedCompletion, {
          disposition: "open",
          nextGeneration: 4,
          delivery: null,
        });
      }).pipe(Effect.provide(layer));
    }),
);

// regression: #51965 a queued wake whose turn ended before its acceptance landed stays undelivered
it.effect(
  "keeps a delegated wake undelivered when its acceptance lands after the turn dropped it",
  () =>
    Effect.gen(function* () {
      const steerReturns = yield* Deferred.make<void>();
      const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "late-delegated-wake-acceptance",
        false,
        undefined,
        {
          supportsActiveSteering: true,
          activeSteeringAcceptsAttachments: true,
          onSteer: () => Deferred.await(steerReturns),
        },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        const messageId = MessageId.make("message:late-accept-wake");
        const taskId = NodeId.make("task:late-accept-wake");
        const parentRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.id === first.runId,
        )!;
        const now = yield* DateTime.now;
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("event:late-accept-wake:cohort"),
              type: "run.updated",
              threadId,
              runId: first.runId,
              occurredAt: now,
              payload: {
                ...parentRun,
                delegatedCompletion: {
                  disposition: "open",
                  nextGeneration: 2,
                  delivery: { generation: 1, messageId, taskIds: [taskId] },
                },
              },
            },
            {
              id: EventId.make("event:late-accept-wake:task"),
              type: "subagent.updated",
              threadId,
              runId: first.runId,
              nodeId: taskId,
              occurredAt: now,
              payload: {
                id: taskId,
                threadId,
                runId: first.runId,
                parentNodeId: first.rootNodeId,
                origin: "app_owned",
                createdBy: "agent",
                driver,
                providerInstanceId: instanceId,
                providerThreadId: null,
                childThreadId: null,
                nativeTaskRef: null,
                prompt: "Do background work",
                title: "Background test",
                model: null,
                completionWake: "always",
                completionDelivery: { state: "claimed", observedByRunId: null },
                status: "completed",
                result: "done",
                startedAt: now,
                completedAt: now,
                updatedAt: now,
              },
            },
          ],
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("late-accept-wake"),
          threadId,
          messageId,
          text: "Delegated task completed",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          delegatedCompletion: { parentRunId: first.runId, generation: 1, taskIds: [taskId] },
          createdBy: "agent",
          creationSource: "server",
        });
        // The steer is still being offered while the provider queues it, drops it and ends the turn.
        const steering = yield* worker.drain().pipe(Effect.forkScoped);
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        yield* Queue.offer(events, {
          type: "steer.updated",
          driver,
          threadId,
          runId: first.runId,
          messageId,
          status: "cancelled",
        });
        const ended = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === first.runId &&
              event.payload.status === "interrupted",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "interrupted", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: first.runOrdinal,
          status: "interrupted",
          failure: null,
          threadDisposition: "broken",
        });
        yield* Fiber.join(ended);
        yield* Deferred.succeed(steerReturns, undefined);
        yield* Fiber.join(steering);
        yield* worker.drain();
        const after = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          after.subagents.find((task) => task.id === taskId)?.completionDelivery?.state,
          "claimed",
        );
        assert.equal(
          after.runs.find((run) => run.id === first.runId)?.delegatedCompletion?.delivery
            ?.messageId,
          messageId,
        );
      }).pipe(Effect.provide(layer));
    }),
);

// regression: #51965 Stop drops a queued delegated wake without starting a new one
it.effect("does not re-deliver a queued delegated wake that Stop dropped", () =>
  Effect.gen(function* () {
    const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      "stop-drops-delegated-wake",
      false,
      undefined,
      { supportsActiveSteering: true, activeSteeringAcceptsAttachments: true },
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const parent = started[0]!;
      const runSettled = (match: (run: OrchestrationV2Run) => boolean) =>
        orchestrator.streamDomainEvents.pipe(
          Stream.filter((event) => event.type === "run.updated" && match(event.payload)),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
      const endTurn = (
        turn: ProviderAdapter.ProviderAdapterTurnInput,
        status: "completed" | "interrupted",
      ) =>
        Effect.gen(function* () {
          const providerTurnId = ProviderTurnId.make(`provider-turn:${turn.attemptId}`);
          const now = yield* DateTime.now;
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: {
              id: providerTurnId,
              providerThreadId: turn.providerThread.id,
              nodeId: turn.rootNodeId,
              runAttemptId: turn.attemptId,
              nativeTurnRef: { driver, nativeId: `native:${turn.attemptId}`, strength: "strong" },
              ordinal: turn.providerTurnOrdinal,
              status,
              startedAt: now,
              completedAt: now,
            },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: turn.providerThread.id,
            providerTurnId,
            runOrdinal: turn.runOrdinal,
            status,
            failure: null,
            threadDisposition: "reusable",
          });
        });
      const queueMessage = (id: string) =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(id),
          threadId,
          messageId: MessageId.make(id),
          text: id,
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
      // The parent's turn ends while its delegated task keeps running.
      const parentDone = yield* runSettled(
        (run) => run.id === parent.runId && run.status === "completed",
      );
      yield* endTurn(parent, "completed");
      yield* Fiber.join(parentDone);
      yield* worker.drain();
      // The user's next run is active when the task finishes, so the wake is steered into it.
      const userTurnRunning = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "provider-turn.updated" &&
            event.payload.status === "running" &&
            event.payload.runAttemptId !== parent.attemptId,
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );
      yield* queueMessage("message:user-run");
      yield* worker.drain();
      yield* orchestrator.resumeQueuedRuns;
      yield* worker.drain();
      yield* Fiber.join(userTurnRunning);
      const userRun = started[1]!;
      assert.equal(userRun.message.messageId, MessageId.make("message:user-run"));
      const messageId = MessageId.make("message:stopped-wake");
      const taskId = NodeId.make("task:stopped-wake");
      const parentRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.id === parent.runId,
      )!;
      const now = yield* DateTime.now;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("event:stopped-wake:cohort"),
            type: "run.updated",
            threadId,
            runId: parent.runId,
            occurredAt: now,
            payload: {
              ...parentRun,
              delegatedCompletion: {
                disposition: "open",
                nextGeneration: 2,
                delivery: {
                  generation: 1,
                  messageId,
                  taskIds: [taskId],
                  purposeCauses: [{ taskId, ...completionSource(taskId, parentRun) }],
                },
              },
            },
          },
          {
            id: EventId.make("event:stopped-wake:task"),
            type: "subagent.updated",
            threadId,
            runId: parent.runId,
            nodeId: taskId,
            occurredAt: now,
            payload: {
              id: taskId,
              threadId,
              runId: parent.runId,
              parentNodeId: parent.rootNodeId,
              origin: "app_owned",
              createdBy: "agent",
              driver,
              providerInstanceId: instanceId,
              providerThreadId: null,
              childThreadId: null,
              nativeTaskRef: null,
              prompt: "Do background work",
              title: "Background test",
              model: null,
              completionWake: "always",
              completionDelivery: { state: "claimed", observedByRunId: null },
              completionSource: completionSource(taskId, parentRun),
              status: "completed",
              result: "done",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
            },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("stopped-wake"),
        threadId,
        messageId,
        text: "Delegated task completed",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        delegatedCompletion: { parentRunId: parent.runId, generation: 1, taskIds: [taskId] },
        createdBy: "agent",
        creationSource: "server",
      });
      yield* worker.drain();
      const accepted = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(
        accepted.subagents.find((task) => task.id === taskId)?.completionDelivery?.state,
        "delivered",
      );
      // Stop ends the turn and the provider drops the queued wake unread.
      yield* Queue.offer(events, {
        type: "steer.updated",
        driver,
        threadId,
        runId: userRun.runId,
        messageId,
        status: "cancelled",
      });
      // The queued run leaves the queue only once the stopped run's reaction has finished.
      yield* queueMessage("message:sentinel");
      const sentinelDequeued = yield* runSettled(
        (run) =>
          run.userMessageId === MessageId.make("message:sentinel") && run.status !== "queued",
      );
      yield* orchestrator.dispatch({
        type: "run.interrupt",
        commandId: CommandId.make("stop"),
        threadId,
        runId: userRun.runId,
      });
      yield* worker.drain();
      yield* Fiber.join(sentinelDequeued);
      const final = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(
        final.subagents.find((task) => task.id === taskId)?.completionDelivery?.state,
        "delivered",
      );
      assert.deepEqual(final.runs.find((run) => run.id === parent.runId)?.delegatedCompletion, {
        disposition: "open",
        nextGeneration: 2,
        delivery: null,
      });
      // A dropped result stays owed until the run ends; Stop then settles it and starts no wake.
      assert.equal(
        final.turnItems.find((item) => item.type === "notification")?.status,
        "cancelled",
      );
      assert.deepEqual(
        final.runs.map((run) => run.userMessageId),
        ["message:first", "message:user-run", "message:sentinel"].map((id) => MessageId.make(id)),
      );
    }).pipe(Effect.provide(layer));
  }),
);

// regression: #26695 cancelling a Copilot prompt to steer it kills its background agents
it.effect("queues a steer until the turn ends when the provider cannot steer it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { events, started, steered, interrupted, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("steering-unsupported", false, undefined, {
          supportsActiveSteering: false,
        });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        const messageId = MessageId.make("message:steer");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("steer"),
          threadId,
          messageId,
          text: "follow up",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "start_immediately" },
          deliveryIntent: "steer",
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();

        const held = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(steered, []);
        assert.deepEqual(interrupted, []);
        assert.equal(started.length, 1);
        assert.equal(held.runs.find((run) => run.id === first.runId)?.status, "running");
        const queued = held.runs.find((run) => run.userMessageId === messageId);
        assert.equal(queued?.status, "queued");

        const settled = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === first.runId &&
              event.payload.status === "completed",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        const turn = held.providerTurns[0]!;
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: first.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(settled);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();

        assert.deepEqual(interrupted, []);
        assert.equal(started.length, 2);
        assert.equal(started[1]?.runId, queued?.id);
        assert.equal(started[1]?.message.text, "follow up");
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect(
  "refuses a limited caller's steer into a turn started before its thread was lowered",
  () =>
    Effect.gen(function* () {
      const { steered, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("steer-above-limit");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        // Codex keeps its session, and its running turn the full-access policy it started with.
        yield* orchestrator.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("lower"),
          threadId,
          runtimeMode: "approval-required",
        });
        const steer = {
          type: "message.dispatch",
          commandId: CommandId.make("steer"),
          threadId,
          messageId: MessageId.make("message:steer"),
          text: "follow up",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          deliveryIntent: "steer",
          createdBy: "agent",
          creationSource: "mcp",
        } as const;
        const refused = yield* orchestrator
          .dispatch(steer)
          .pipe(Effect.provideService(DispatchModeLimit, supervised), Effect.flip);
        assert.ok(refused._tag === "OrchestratorThreadAboveModeLimitError");
        assert.equal(refused.runtimeMode, "full-access");
        yield* worker.drain();
        assert.deepEqual(steered, []);

        // The refusal records nothing, and a caller without the limit still reaches the turn.
        yield* orchestrator.dispatch(steer);
        yield* worker.drain();
        assert.lengthOf(steered, 1);

        // The turn's own record decides: one that started within the limit takes the steer.
        const attempt = (yield* orchestrator.getThreadProjection(threadId)).attempts[0]!;
        assert.deepEqual(attempt.startedModes, {
          runtimeMode: "full-access",
          interactionMode: "default",
        });
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("started-supervised"),
              type: "run-attempt.updated",
              threadId,
              occurredAt: yield* DateTime.now,
              payload: { ...attempt, startedModes: supervised },
            },
          ],
        });
        yield* orchestrator
          .dispatch({
            ...steer,
            commandId: CommandId.make("steer-within"),
            messageId: MessageId.make("message:steer-within"),
          })
          .pipe(Effect.provideService(DispatchModeLimit, supervised));
        yield* worker.drain();
        assert.lengthOf(steered, 2);
      }).pipe(Effect.provide(layer));
    }),
);

it.effect("queues a limited caller's steer into a turn that is not running yet", () =>
  Effect.gen(function* () {
    const { started, layer, startFirstTurn } = yield* nextTurnSelectionHarness("steer-not-ready");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* startFirstTurn;
      const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("turn-not-ready"),
            type: "provider-turn.updated",
            threadId,
            occurredAt: yield* DateTime.now,
            payload: { ...turn, status: "pending" },
          },
        ],
      });
      const steer = (name: string) =>
        ({
          type: "message.dispatch",
          commandId: CommandId.make(name),
          threadId,
          messageId: MessageId.make(`message:${name}`),
          text: "follow up",
          attachments: [],
          dispatchMode: { type: "steer_active", targetRunId: started[0]!.runId },
          createdBy: "agent",
          creationSource: "mcp",
        }) as const;
      const queuedBy = Effect.fn("queuedBy")(function* (name: string) {
        return (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === MessageId.make(`message:${name}`),
        )!;
      });
      // Every MCP caller carries a limit; one at full access parks its steer like the owner.
      yield* orchestrator.dispatch(steer("parked")).pipe(
        Effect.provideService(DispatchModeLimit, {
          runtimeMode: "full-access",
          interactionMode: "default",
        }),
      );
      const parked = yield* queuedBy("parked");
      assert.equal(parked.steerWhenReadyRunId, started[0]!.runId);

      yield* orchestrator.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("lower"),
        threadId,
        runtimeMode: "approval-required",
      });
      // A parked steer is delivered by the server itself, which carries no caller limit.
      yield* orchestrator
        .dispatch({
          type: "queued-run.edit",
          commandId: CommandId.make("edit-parked"),
          threadId,
          runId: parked.id,
          text: "rewritten",
        })
        .pipe(Effect.provideService(DispatchModeLimit, supervised));
      assert.isUndefined((yield* queuedBy("parked")).steerWhenReadyRunId);

      yield* orchestrator
        .dispatch(steer("steer"))
        .pipe(Effect.provideService(DispatchModeLimit, supervised));
      const queued = yield* queuedBy("steer");
      assert.isUndefined(queued.steerWhenReadyRunId);

      yield* orchestrator
        .dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queued.id,
          targetRunId: started[0]!.runId,
        })
        .pipe(Effect.provideService(DispatchModeLimit, supervised), Effect.flip);
      const kept = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.id === queued.id,
      )!;
      assert.equal(kept.status, "queued");
      assert.isUndefined(kept.steerWhenReadyRunId);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("refuses a limited caller's answer to a turn started above its limit", () =>
  Effect.gen(function* () {
    const { started, layer, startFirstTurn } = yield* nextTurnSelectionHarness("answer-above");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* startFirstTurn;
      const now = yield* DateTime.now;
      const requestId = RuntimeRequestId.make("request:question");
      const session = (yield* orchestrator.getThreadProjection(threadId)).providerSessions[0]!;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("question"),
            type: "runtime-request.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: requestId,
              nodeId: started[0]!.rootNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "live", providerSessionId: session.id },
              createdAt: now,
              resolvedAt: null,
            },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("lower"),
        threadId,
        runtimeMode: "approval-required",
      });
      const respond = {
        type: "runtime-request.respond",
        commandId: CommandId.make("respond"),
        threadId,
        requestId,
        decision: "accept",
      } as const;
      const refused = yield* orchestrator
        .dispatch(respond)
        .pipe(Effect.provideService(DispatchModeLimit, supervised), Effect.flip);
      assert.ok(refused._tag === "OrchestratorThreadAboveModeLimitError");
      assert.equal(refused.runtimeMode, "full-access");

      yield* orchestrator.dispatch(respond);
      assert.equal(
        (yield* orchestrator.getThreadProjection(threadId)).runtimeRequests[0]?.status,
        "resolved",
      );
    }).pipe(Effect.provide(layer));
  }),
);

// A manager relayed a user's answer with t3_thread_send while the worker's turn waited on
// AskUserQuestion; the send reported steered and the worker stayed blocked.
it.effect("refuses an agent's steer into a turn blocked on a live question", () =>
  Effect.gen(function* () {
    const { steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness("steer-question");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const now = yield* DateTime.now;
      const requestId = RuntimeRequestId.make("request:question");
      const projection = yield* orchestrator.getThreadProjection(threadId);
      const turn = projection.providerTurns[0]!;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("question"),
            type: "runtime-request.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: requestId,
              nodeId: turn.nodeId,
              providerTurnId: turn.id,
              nativeRequestRef: null,
              kind: "user_input",
              status: "pending",
              responseCapability: {
                type: "live",
                providerSessionId: projection.providerSessions[0]!.id,
              },
              createdAt: now,
              resolvedAt: null,
            },
          },
        ],
      });
      const send = (name: string, source: "mcp" | "web") =>
        ({
          type: "message.dispatch",
          commandId: CommandId.make(name),
          threadId,
          messageId: MessageId.make(`message:${name}`),
          text: "Use Postgres.",
          attachments: [],
          dispatchMode: { type: "steer_active", targetRunId: projection.runs[0]!.id },
          deliveryIntent: "auto",
          createdBy: source === "mcp" ? "agent" : "user",
          creationSource: source,
        }) as const;
      const refused = yield* orchestrator.dispatch(send("relay", "mcp")).pipe(Effect.flip);
      assert.ok(refused._tag === "OrchestratorSteerBlockedByQuestionError");
      assert.deepEqual(refused.requestIds, [requestId]);
      assert.include(refused.message, "t3_pending_request");
      yield* worker.drain();
      assert.deepEqual(steered, []);
      assert.isFalse(
        (yield* orchestrator.getThreadProjection(threadId)).messages.some(
          (message) => message.id === MessageId.make("message:relay"),
        ),
      );

      // The user's own steer is unchanged.
      yield* orchestrator.dispatch(send("user", "web"));
      yield* worker.drain();
      assert.lengthOf(steered, 1);

      // The refusal records no receipt, so the same send goes through once the question is answered.
      yield* orchestrator.dispatch({
        type: "runtime-request.respond",
        commandId: CommandId.make("answer"),
        threadId,
        requestId,
        answers: { database: "Postgres" },
      });
      yield* orchestrator.dispatch(send("relay", "mcp"));
      yield* worker.drain();
      assert.lengthOf(steered, 2);
    }).pipe(Effect.provide(layer));
  }),
);

// regression: #39404 a later agent message steers ahead of one queued behind /compact
it.effect("delivers agent messages queued behind /compact before a later one steers", () =>
  Effect.gen(function* () {
    const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      "agent-order-after-compact",
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const nextRunning = Effect.fn("nextRunning")(function* () {
        return yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
      });
      const lock = (yield* ThreadCommandExecutor.ThreadCommandExecutor).withLock(
        threadId,
        Effect.void,
      );
      const finishTurn = Effect.fn("finishTurn")(function* (index: number) {
        const turnInput = started[index]!;
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns.find(
          (candidate) => candidate.runAttemptId === turnInput.attemptId,
        )!;
        const settled = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === turnInput.runId &&
              event.payload.status === "completed",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: turnInput.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(settled);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
      });
      yield* finishTurn(0);
      const compactRunning = yield* nextRunning();
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("compact"),
        threadId,
        messageId: MessageId.make("message:compact"),
        text: "/compact",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* worker.drain();
      yield* Fiber.join(compactRunning);
      yield* lock;
      const sendFromAgent = (codeword: string) =>
        Effect.gen(function* () {
          const active = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.status === "running",
          )!;
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`send-${codeword}`),
            threadId,
            messageId: MessageId.make(`message:${codeword}`),
            text: codeword,
            attachments: [],
            dispatchMode: { type: "steer_active", targetRunId: active.id },
            deliveryIntent: "auto",
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make("thread:orchestrator"),
          });
          yield* worker.drain();
        });
      yield* sendFromAgent("ALPHA");
      yield* sendFromAgent("BRAVO");
      const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.filter(
        (run) => run.status === "queued",
      );
      assert.lengthOf(queued, 2);
      assert.deepEqual(steered, []);

      const alphaRunning = yield* nextRunning();
      yield* finishTurn(1);
      yield* Fiber.join(alphaRunning);
      yield* lock;
      assert.deepEqual(
        started.map((turn) => turn.message.text.split("\n").at(-1)),
        ["first", "/compact", "ALPHA"],
      );

      yield* sendFromAgent("CHARLIE");
      const delivered = [...steered, ...started.slice(3).map((turn) => turn.message.text)]
        .map((text) => text.split("\n").at(-1))
        .filter((text) => text === "BRAVO" || text === "CHARLIE");
      // Whatever reaches the agent so far does so in send order: CHARLIE never before BRAVO.
      assert.deepEqual(delivered, ["BRAVO", "CHARLIE"].slice(0, delivered.length));
    }).pipe(Effect.provide(layer));
  }),
);

// regression: #33454 a steer that restarts a completion wake run left its cohort claimed forever
const restartCompletionWake = Effect.fn("restartCompletionWake")(function* (
  harness: Pick<
    Effect.Success<ReturnType<typeof nextTurnSelectionHarness>>,
    "events" | "started" | "startFirstTurn"
  >,
  siblingFinishesFirst: boolean,
  userRunBeforeWake = false,
  intentNamesTarget = false,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
  const sink = yield* EventSink.EventSinkV2;
  const threadId = yield* harness.startFirstTurn;
  const watchRun = (runId: string, status: string) =>
    orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) =>
          event.type === "run.updated" &&
          event.payload.id === runId &&
          event.payload.status === status,
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped,
    );
  const watchTurnRunning = (ordinal: number) =>
    orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) =>
          event.type === "provider-turn.updated" &&
          event.payload.status === "running" &&
          event.payload.ordinal === ordinal,
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped,
    );
  const finishTurn = (turn: ProviderAdapter.ProviderAdapterTurnInput) =>
    Effect.gen(function* () {
      const providerTurn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns.find(
        (candidate) => candidate.runAttemptId === turn.attemptId,
      )!;
      const settled = yield* watchRun(turn.runId, "completed");
      yield* Queue.offer(harness.events, {
        type: "provider_turn.updated",
        driver,
        providerTurn: {
          ...providerTurn,
          status: "completed",
          completedAt: yield* DateTime.now,
        },
      });
      yield* Queue.offer(harness.events, {
        type: "turn.terminal",
        driver,
        providerThreadId: providerTurn.providerThreadId,
        providerTurnId: providerTurn.id,
        runOrdinal: turn.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Fiber.join(settled);
      yield* worker.drain();
    });

  const origin = harness.started[0]!;
  const firstTaskId = NodeId.make("task:steered-wake-first");
  const siblingTaskId = NodeId.make("task:steered-wake-sibling");
  const now = yield* DateTime.now;
  yield* sink.write({
    events: [firstTaskId, siblingTaskId].map((taskId) => ({
      id: EventId.make(`event:seed:${taskId}`),
      type: "subagent.updated" as const,
      threadId,
      runId: origin.runId,
      nodeId: taskId,
      occurredAt: now,
      payload: {
        id: taskId,
        threadId,
        runId: origin.runId,
        parentNodeId: origin.rootNodeId,
        origin: "app_owned" as const,
        createdBy: "agent" as const,
        driver,
        providerInstanceId: instanceId,
        providerThreadId: null,
        childThreadId: null,
        remoteChild: {
          environmentId: EnvironmentId.make("environment:box"),
          threadId: ThreadId.make(`thread:remote:${taskId}`),
          label: "box",
        },
        nativeTaskRef: null,
        prompt: "Do background work",
        title: null,
        model: null,
        completionWake: "always" as const,
        completionDelivery: { state: "pending" as const, observedByRunId: null },
        status: "running" as const,
        result: null,
        startedAt: now,
        completedAt: null,
        updatedAt: now,
      },
    })),
  });
  yield* finishTurn(origin);
  // The wake queues behind a user run that started after the origin run finished.
  if (userRunBeforeWake) {
    const userRunning = yield* watchTurnRunning(2);
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("command:user-run"),
      threadId,
      messageId: MessageId.make("message:user-run"),
      text: "unrelated question",
      attachments: [],
      modelSelection: runSelection,
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* worker.drain();
    yield* Fiber.join(userRunning);
  }

  const completeTask = (taskId: NodeId) =>
    orchestrator.dispatch({
      type: "delegated_task.remote.complete",
      commandId: CommandId.make(`command:remote-complete:${taskId}`),
      parentThreadId: threadId,
      taskId,
      status: "completed",
      result: `${taskId} finished`,
      stoppedThere: "ran-out",
    });
  yield* completeTask(firstTaskId);
  const firstDelivery = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
    (run) => run.id === origin.runId,
  )!.delegatedCompletion!.delivery!;
  assert.deepEqual(firstDelivery.taskIds, [firstTaskId]);
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("command:first-wake"),
    threadId,
    messageId: firstDelivery.messageId,
    text: "Delegated task completed",
    attachments: [],
    modelSelection: runSelection,
    dispatchMode: { type: "queue_after_active" },
    delegatedCompletion: {
      parentRunId: origin.runId,
      generation: firstDelivery.generation,
      taskIds: firstDelivery.taskIds,
    },
    createdBy: "agent",
    creationSource: "server",
  });
  const wakeOrdinal = userRunBeforeWake ? 3 : 2;
  const wakeRunning = yield* watchTurnRunning(wakeOrdinal);
  if (userRunBeforeWake) yield* finishTurn(harness.started[1]!);
  yield* orchestrator.resumeQueuedRuns;
  yield* worker.drain();
  yield* Fiber.join(wakeRunning);
  const wake = harness.started[wakeOrdinal - 1]!;
  assert.equal(wake.message.messageId, firstDelivery.messageId);
  if (userRunBeforeWake) {
    // The wake's run holds a compaction, so the origin run's records are older than the window.
    const compactedAt = yield* DateTime.now;
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:wake-compaction"),
          type: "turn-item.updated" as const,
          threadId,
          runId: wake.runId,
          nodeId: wake.rootNodeId,
          occurredAt: compactedAt,
          payload: {
            id: TurnItemId.make("item:wake-compaction"),
            threadId,
            runId: wake.runId,
            nodeId: wake.rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1_000,
            status: "completed" as const,
            title: null,
            startedAt: compactedAt,
            completedAt: compactedAt,
            updatedAt: compactedAt,
            type: "compaction" as const,
            driver,
          },
        },
      ],
    });
  }

  if (siblingFinishesFirst) {
    yield* completeTask(siblingTaskId);
  }

  // The provider cannot steer natively, so the steer restarts the wake run.
  const steeredRunning = yield* watchTurnRunning(wakeOrdinal + 1);
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("command:steer-wake"),
    threadId,
    messageId: MessageId.make("message:steer-wake"),
    text: "also check the logs",
    attachments: [],
    modelSelection: runSelection,
    ...(intentNamesTarget
      ? { dispatchMode: { type: "start_immediately" as const }, deliveryIntent: "restart" as const }
      : { dispatchMode: { type: "steer_active" as const, targetRunId: wake.runId } }),
    createdBy: "user",
    creationSource: "web",
  });
  yield* worker.drain();
  yield* Fiber.join(steeredRunning);
  const steered = harness.started[wakeOrdinal]!;
  assert.equal(steered.runId, wake.runId);
  assert.equal(
    (yield* orchestrator.getThreadProjection(threadId)).attempts.find(
      (attempt) => attempt.id === steered.attemptId,
    )?.reason,
    "steering_restart",
  );
  return {
    threadId,
    origin,
    wake,
    steered,
    firstTaskId,
    siblingTaskId,
    watchRun,
    finishTurn,
    completeTask,
  };
});

it.effect("wakes the parent for a sibling result after a steer restarts the completion wake", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness("steered-completion-wake", true, undefined, {
        supportsActiveSteering: false,
      });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const {
          threadId,
          origin,
          wake,
          steered,
          firstTaskId,
          siblingTaskId,
          watchRun,
          finishTurn,
          completeTask,
        } = yield* restartCompletionWake(harness, false);

        // A follow-up queued behind the wake starts once the terminal-run listener has settled it.
        const followUp = MessageId.make("message:follow-up");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("command:follow-up"),
          threadId,
          messageId: followUp,
          text: "follow up",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        const followUpRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === followUp,
        )!;
        const followUpStarted = yield* watchRun(followUpRun.id, "starting");
        yield* finishTurn(steered);
        yield* Fiber.join(followUpStarted);
        assert.equal(
          (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.id === wake.runId,
          )?.status,
          "completed",
        );

        yield* completeTask(siblingTaskId);
        const final = yield* orchestrator.getThreadProjection(threadId);
        const tasks = new Map(
          final.subagents.map((task) => [task.id, task.completionDelivery?.state]),
        );
        assert.deepInclude(
          final.runs.find((run) => run.id === origin.runId)?.delegatedCompletion?.delivery ?? {},
          { generation: 2, taskIds: [siblingTaskId] },
          "the sibling finished after the steered wake but no new completion wake was reserved",
        );
        assert.equal(tasks.get(siblingTaskId), "claimed");
        assert.equal(
          tasks.get(firstTaskId),
          "delivered",
          "the steered wake run's own task stays claimed after that run completed",
        );
      }).pipe(Effect.provide(harness.layer));
    }),
  ),
);

it.effect.each(["auto", "deferred", "promote-edited"] as const)(
  "rejects expanded steering input before commit: %s",
  (delivery) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, interrupted, layer, startFirstTurn } =
          yield* nextTurnSelectionHarness(`oversized-steer-${delivery}`, true);
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const outbox = yield* EffectOutbox.EffectOutboxV2;
          const sink = yield* EventSink.EventSinkV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const citation = serializeAssistantCitation({
            version: 1,
            environmentId: EnvironmentId.make("env"),
            threadId,
            messageId: MessageId.make("assistant"),
            text: "\u0001".repeat(8_000),
            start: 0,
            end: 8_000,
            prefix: "",
            suffix: "",
          });
          const text = `${"x".repeat(80_000)}${citation}`;
          // Context excerpts are not part of the limit, matching the web composer's check.
          const largeContextText =
            "Read [one](t3-context://v1/terminal/one) and [two](t3-context://v1/terminal/two)";
          const context = {
            version: 1 as const,
            records: (["one", "two"] as const).map((id) => ({
              version: 1 as const,
              kind: "terminal" as const,
              contextId: ComposerContextId.make(id),
              label: id,
              terminalId: "terminal",
              terminalLabel: "Terminal",
              lineStart: 1,
              lineEnd: 1,
              text: "y".repeat(COMPOSER_CONTEXT_TERMINAL_TEXT_MAX_CHARS),
            })),
          };
          assert.isBelow(text.length, PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
          assert.isAbove(
            expandAssistantCitationsForProvider(text).length,
            PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
          );
          assert.isAbove(
            projectComposerContextForProvider({
              text: largeContextText,
              records: context.records,
            }).length,
            PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
          );
          if (delivery === "deferred") {
            const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
            yield* sink.write({
              events: [
                {
                  id: EventId.make("turn-not-ready"),
                  type: "provider-turn.updated",
                  threadId,
                  occurredAt: yield* DateTime.now,
                  payload: { ...turn, status: "pending" },
                },
              ],
            });
          }
          const commandId = CommandId.make("oversized-steer");
          let command: Parameters<typeof orchestrator.dispatch>[0] = {
            type: "message.dispatch",
            commandId,
            threadId,
            messageId: MessageId.make("oversized"),
            text,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            deliveryIntent: delivery === "deferred" ? "steer" : "auto",
            createdBy: "user",
            creationSource: "mobile",
          };
          if (delivery === "promote-edited") {
            yield* orchestrator.dispatch({
              ...command,
              commandId: CommandId.make("queue"),
              text: "Initially valid queued message",
              dispatchMode: { type: "queue_after_active" },
              deliveryIntent: undefined,
            });
            const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
              (run) => run.status === "queued",
            )!;
            yield* orchestrator.dispatch({
              type: "queued-run.edit",
              commandId: CommandId.make("edit"),
              threadId,
              runId: queued.id,
              text,
            });
            command = {
              type: "queued-message.promote-to-steer",
              commandId,
              threadId,
              queuedRunId: queued.id,
              targetRunId: first.runId,
            };
          }
          const before = yield* orchestrator.getThreadProjection(threadId);
          const sequence = yield* orchestrator.getThreadEventSequence(threadId);
          const error = yield* orchestrator.dispatch(command).pipe(Effect.flip);
          assert.instanceOf(error, Orchestrator.OrchestratorCommandRejectedError);
          assert.equal(
            userFacingDispatchErrorMessage(error),
            `Message exceeds 120,000 characters after expanding quotes (it has ${expandAssistantCitationsForProvider(text).length.toLocaleString("en-US")}). Shorten it and try again.`,
          );
          assert.deepEqual(yield* outbox.listByCommandId(commandId), []);
          assert.deepEqual(yield* sink.readByCommandId({ commandId }).pipe(Stream.runCollect), []);
          yield* worker.drain();
          assert.equal(yield* orchestrator.getThreadEventSequence(threadId), sequence);
          assert.deepEqual(yield* orchestrator.getThreadProjection(threadId), before);
          assert.deepEqual(steered, []);
          assert.deepEqual(interrupted, []);
          assert.lengthOf(started, 1);
          if (delivery === "auto") {
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("large-context-steer"),
              threadId,
              messageId: MessageId.make("large-context"),
              text: largeContextText,
              context,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              deliveryIntent: "auto",
              createdBy: "user",
              creationSource: "mobile",
            });
            yield* worker.drain();
            // Fork: a person's steer restarts a turn the provider can restart.
            assert.deepEqual([steered.length, interrupted.length, started.length], [0, 1, 2]);
          }
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each([
  { label: "steered into the last turn starts from its checkpoint", steered: true },
  { label: "removed from the queue snapshots the workspace", steered: false },
])("a turn after a queued message $label", ({ steered }) =>
  Effect.gen(function* () {
    const { cwd, events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      `baseline-after-queued-${steered}`,
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const send = (
        name: string,
        dispatchMode: { readonly type: "queue_after_active" | "start_immediately" },
      ) =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(name),
          threadId,
          messageId: MessageId.make(`message:${name}`),
          text: name,
          attachments: [],
          modelSelection: runSelection,
          dispatchMode,
          createdBy: "user",
          creationSource: "web",
        });
      yield* send("queued", { type: "queue_after_active" });
      const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.status === "queued",
      )!;
      yield* orchestrator.dispatch(
        steered
          ? {
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make("promote"),
              threadId,
              queuedRunId: queuedRun.id,
              targetRunId: started[0]!.runId,
            }
          : {
              type: "queued-run.cancel",
              commandId: CommandId.make("remove"),
              threadId,
              runId: queuedRun.id,
            },
      );
      yield* worker.drain();
      const completed = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === started[0]!.runId &&
            event.payload.status === "completed",
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );
      const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
      yield* Queue.offer(events, {
        type: "turn.terminal",
        driver,
        providerThreadId: turn.providerThreadId,
        providerTurnId: turn.id,
        runOrdinal: started[0]!.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Fiber.join(completed);
      yield* worker.drain();
      yield* send("next", { type: "start_immediately" });
      yield* worker.drain();

      const end = (yield* orchestrator.getThreadProjection(threadId)).checkpoints.find(
        (checkpoint) => checkpoint.runId === started[0]!.runId,
      )!;
      // --verify prints a commit only when the ref resolves to one.
      const commitOf = (ref: string) =>
        ChildProcessSpawner.ChildProcessSpawner.use((spawner) =>
          spawner.string(
            ChildProcess.make("git", ["rev-parse", "--verify", `${ref}^{commit}`], { cwd }),
          ),
        ).pipe(Effect.provide(NodeServices.layer));
      const baselineRef = `${end.ref.slice(0, end.ref.lastIndexOf("/"))}/${queuedRun.ordinal}`;
      const [baseline, source] = [yield* commitOf(baselineRef), yield* commitOf(end.ref)];
      assert.match(baseline, /^[0-9a-f]{40,64}\n$/);
      assert.match(source, /^[0-9a-f]{40,64}\n$/);
      assert.strictEqual(baseline === source, steered);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect.each([false, true])(
  "steers a promoted scheduled delivery with the thread's current selection (settlement guidance: %s)",
  (withGuidance) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          "promote-scheduled-selection",
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const text = withGuidance
            ? appendScheduledRunSettlement("x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS))
            : "scheduled";
          // Scheduled follow-ups send like ScheduledTaskService: no model of their own.
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("scheduled"),
            threadId,
            messageId: MessageId.make("message:scheduled"),
            scheduledTaskId: ScheduledTaskId.make("task:scheduled"),
            text,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.status === "queued",
          )!;
          assert.deepEqual(queuedRun.modelSelection, runSelection);
          yield* orchestrator.dispatch({
            type: "thread.model-selection.set",
            commandId: CommandId.make("select-composer"),
            threadId,
            modelSelection: composerSelection,
          });
          yield* orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make("promote"),
            threadId,
            queuedRunId: queuedRun.id,
            targetRunId: started[0]!.runId,
          });
          yield* worker.drain();

          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, [
            '[T3 Code: scheduled task "task:scheduled" sent this prompt, not the user typing in this chat.]\n\n' +
              text,
          ]);
          assert.deepEqual(projection.thread.modelSelection, composerSelection);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

const claudeSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-test",
};
const claudeAdapter: ProviderAdapter.ProviderAdapter["Service"] = {
  instanceId: claudeSelection.instanceId,
  driver: ProviderDriverKind.make("claudeAgent"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("the Claude instance never starts a turn here"),
};

// Queues a scheduled delivery behind the Codex turn, stops that turn (Stop holds the queue), then
// switches the thread to Claude: a thread changes instance only while no run is active.
const scheduledDeliveryAfterClaudeSwitch = (name: string, text: string) =>
  Effect.gen(function* () {
    const harness = yield* nextTurnSelectionHarness(name, false, undefined, {
      extraAdapters: [claudeAdapter],
    });
    const queueAndSwitch = Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* harness.startFirstTurn;
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("scheduled"),
        threadId,
        messageId: MessageId.make("message:scheduled"),
        scheduledTaskId: ScheduledTaskId.make("task:scheduled"),
        text,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
      });
      const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.status === "queued",
      )!;
      assert.equal(queuedRun.providerInstanceId, instanceId);
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const first = harness.started[0]!;
      yield* orchestrator.dispatch({
        type: "run.interrupt",
        commandId: CommandId.make("stop"),
        threadId,
        runId: first.runId,
        holdQueue: true,
      });
      yield* worker.drain();
      const stopped = (yield* orchestrator.getThreadProjection(threadId)).runs;
      assert.equal(stopped.find((run) => run.id === first.runId)?.status, "interrupted");
      const held = stopped.find((run) => run.id === queuedRun.id);
      assert.equal(held?.status, "queued");
      assert.isTrue(held?.queueHeld);
      yield* orchestrator.dispatch({
        type: "thread.model-selection.set",
        commandId: CommandId.make("select-claude"),
        threadId,
        modelSelection: claudeSelection,
      });
      return { threadId, queuedRun };
    });
    return { ...harness, queueAndSwitch };
  });

it.effect("checks a queued scheduled /goal against the thread's current provider at start", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, queueAndSwitch } = yield* scheduledDeliveryAfterClaudeSwitch(
        "start-scheduled-goal",
        "/goal pause",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const { threadId, queuedRun } = yield* queueAndSwitch;
        // Fork: after a user's Stop only an explicit message resumes the thread; it runs first.
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("continue"),
          threadId,
          messageId: MessageId.make("message:continue"),
          text: "Carry on.",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();
        const resumed = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === MessageId.make("message:continue"),
        )!;
        const now = yield* DateTime.now;
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("event:continue-completed"),
              type: "run.updated",
              threadId,
              runId: resumed.id,
              occurredAt: now,
              payload: { ...resumed, status: "completed", completedAt: now },
            },
          ],
        });
        yield* orchestrator.dispatch({
          type: "queue.resume",
          commandId: CommandId.make("resume"),
          threadId,
        });
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();

        const projection = yield* orchestrator.getThreadProjection(threadId);
        const failure = projection.turnItems.find(
          (item) => item.type === "error" && item.runId === queuedRun.id,
        );
        assert.equal(started.length, 1);
        assert.equal(projection.runs.find((run) => run.id === queuedRun.id)?.status, "failed");
        assert.equal(
          failure?.type === "error" ? failure.failure.code : null,
          "queued_start_failed",
        );
      }).pipe(Effect.provide(layer));
    }),
  ),
);

// regression: #32891 a restart that Stop already reached is lost
it.effect.each([true])(
  "refuses a steer after Stop (provider turn ready: %s)",
  (providerTurnReady) =>
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("restart-after-stop");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        // The worker has not delivered the interrupt yet, so the run still reads as running.
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stop"),
          threadId,
          runId: first.runId,
        });
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        if (!providerTurnReady) {
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make("turn-not-ready"),
                type: "provider-turn.updated",
                threadId,
                occurredAt: yield* DateTime.now,
                payload: { ...turn, status: "pending" },
              },
            ],
          });
        }
        const steerError = yield* orchestrator
          .dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("steer"),
            threadId,
            messageId: MessageId.make("message:steer"),
            text: "steer",
            attachments: [],
            modelSelection: runSelection,
            dispatchMode: { type: "steer_active", targetRunId: first.runId },
            createdBy: "user",
            creationSource: "web",
          })
          .pipe(Effect.flip);
        assert.equal(steerError._tag, "OrchestratorDispatchError");
        assert.include(String(steerError.cause), "is stopping and cannot be steered");
        if (!providerTurnReady) {
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make("restore-ready-turn"),
                type: "provider-turn.updated",
                threadId,
                occurredAt: yield* DateTime.now,
                payload: turn,
              },
            ],
          });
        }
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("restart"),
          threadId,
          messageId: MessageId.make("message:restart"),
          text: "restart",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "restart_active", targetRunId: first.runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();

        assert.deepEqual(steered, []);
        assert.deepEqual(
          started.map((turn) => turn.message.text),
          ["first", "restart"],
        );
      }).pipe(Effect.provide(layer));
    }),
);

// regression: #32891 a restart that arrives after the turn ended is lost
it.effect.each([
  { status: "completed", settled: true },
  { status: "completed", settled: false },
  { status: "interrupted", settled: true },
  { status: "interrupted", settled: false },
] as const)(
  "starts a restart that missed the turn ($status, run settled: $settled) as a new turn",
  ({ status, settled: runSettled }) =>
    Effect.gen(function* () {
      const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        `restart-after-${status}-${runSettled ? "settled" : "unsettled"}`,
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        const turnEnded = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "provider-turn.updated" &&
              event.payload.id === turn.id &&
              event.payload.status === status,
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status, completedAt: yield* DateTime.now },
        });
        yield* Fiber.join(turnEnded);
        const settleRun = Effect.gen(function* () {
          const settled = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === first.runId &&
                event.payload.status !== "running",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: turn.providerThreadId,
            providerTurnId: turn.id,
            runOrdinal: first.runOrdinal,
            status,
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(settled);
          yield* worker.drain();
        });
        if (runSettled) yield* settleRun;

        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("restart"),
          threadId,
          messageId: MessageId.make("message:restart"),
          text: "restart",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "restart_active", targetRunId: first.runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();
        if (!runSettled) {
          const restartLeftQueue = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.userMessageId === "message:restart" &&
                event.payload.status !== "queued",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* settleRun;
          yield* Fiber.join(restartLeftQueue);
          yield* worker.drain();
        }

        assert.deepEqual(steered, []);
        assert.deepEqual(
          started.map((turn) => turn.message.text),
          ["first", "restart"],
        );
      }).pipe(Effect.provide(layer));
    }),
);

it.effect("queues a plain send behind the stopped queue and releases its hold", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const interruptReached = yield* Deferred.make<void>();
      const releaseInterrupt = yield* Deferred.make<void>();
      const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "plain-send-after-stop",
        false,
        () =>
          Deferred.succeed(interruptReached, undefined).pipe(
            Effect.andThen(Deferred.await(releaseInterrupt)),
          ),
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const send = (id: string, delivery: "queue" | "auto") =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId,
            messageId: MessageId.make(`message:${id}`),
            text: id,
            attachments: [],
            modelSelection: runSelection,
            ...(delivery === "queue"
              ? { dispatchMode: { type: "queue_after_active" } }
              : { dispatchMode: { type: "start_immediately" }, deliveryIntent: "auto" }),
            createdBy: "user",
            creationSource: "web",
          });
        yield* send("queued", "queue");
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stop"),
          threadId,
          runId: started[0]!.runId,
          holdQueue: true,
        });
        const held = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === MessageId.make("message:queued"),
        )!;
        assert.isTrue(held.queueHeld);
        // The send releases the held queue, but must not steer the interrupted run.
        yield* send("sent", "auto");
        // Once the stop settles, the run-update reactor promotes the queue on
        // its own fiber, so read the queue while the provider is still stopping.
        const draining = yield* worker.drain().pipe(Effect.forkScoped);
        yield* Deferred.await(interruptReached);

        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(started.length, 1);
        const queued = projection.runs
          .filter((run) => run.status === "queued")
          .sort((left, right) => (left.queuePosition ?? 0) - (right.queuePosition ?? 0));
        assert.deepEqual(
          queued.map(
            (run) => projection.messages.find((message) => message.id === run.userMessageId)?.text,
          ),
          ["queued", "sent"],
        );
        // The user sent it, so the queue they stopped runs again once the provider stops.
        assert.isFalse(queued.some((run) => run.queueHeld === true));
        const watchQueued = (status: "starting" | "running") =>
          orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === held.id &&
                event.payload.status === status,
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
        const promoted = yield* watchQueued("starting");
        const running = yield* watchQueued("running");
        yield* Deferred.succeed(releaseInterrupt, undefined);
        yield* Fiber.join(draining);
        yield* Fiber.join(promoted);
        yield* worker.drain();
        yield* Fiber.join(running);
        assert.deepEqual(
          started.map((turn) => turn.message.text),
          ["first", "queued"],
        );
        const resumed = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(
          resumed.runs
            .filter((run) => run.status === "queued")
            .map(
              (run) => resumed.messages.find((message) => message.id === run.userMessageId)?.text,
            ),
          ["sent"],
        );
        assert.deepEqual(steered, []);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect(
  "ends the run as interrupted when the provider finishes before an accepted Stop reaches it",
  () =>
    Effect.gen(function* () {
      const interruptReached = yield* Deferred.make<void>();
      const releaseInterrupt = yield* Deferred.make<void>();
      const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "stop-loses-to-completion",
        false,
        () =>
          Deferred.succeed(interruptReached, undefined).pipe(
            Effect.andThen(Deferred.await(releaseInterrupt)),
          ),
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stop"),
          threadId,
          runId: first.runId,
        });
        const draining = yield* worker.drain().pipe(Effect.forkScoped);
        yield* Deferred.await(interruptReached);
        const completed = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === first.runId &&
              event.payload.status === "completed",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: first.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(completed);
        yield* Deferred.succeed(releaseInterrupt, undefined);
        yield* Fiber.join(draining);
        yield* worker.drain();

        const projection = yield* orchestrator.getThreadProjection(threadId);
        const run = projection.runs.find((candidate) => candidate.id === first.runId);
        assert.equal(run?.status, "interrupted");
        assert.isNotNull(run?.checkpointId);
        assert.deepEqual(
          projection.turnItems.flatMap((item) =>
            item.type === "run_interrupt_result" ? [item.message] : [],
          ),
          ["Stopped by user"],
        );
      }).pipe(Effect.provide(layer));
    }),
);

const goalHarness = Effect.fn("goalHarness")(function* (
  name: string,
  nativeGoals?: boolean,
  needsOwnTurn?: ProviderAdapter.ProviderAdapter["Service"]["needsOwnTurn"],
) {
  const harness = yield* nextTurnSelectionHarness(name, false, undefined, {
    ...(nativeGoals === undefined ? {} : { supportsNativeGoals: nativeGoals }),
    ...(needsOwnTurn === undefined ? {} : { needsOwnTurn }),
  });
  const send = (id: string, text: string, delivery: "queue" | "auto", freshContext = false) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(id),
        threadId: ThreadId.make(`thread:${name}`),
        messageId: MessageId.make(`message:${id}`),
        text,
        attachments: [],
        modelSelection: runSelection,
        ...(freshContext ? { freshContext } : {}),
        ...(delivery === "queue"
          ? { dispatchMode: { type: "queue_after_active" } }
          : { dispatchMode: { type: "start_immediately" }, deliveryIntent: "auto" }),
        createdBy: "user",
        creationSource: "web",
      });
    });
  const read = (threadId: ThreadId) =>
    Effect.gen(function* () {
      const projection = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(threadId);
      const textOf = (run: (typeof projection.runs)[number]) =>
        projection.messages.find((message) => message.id === run.userMessageId)?.text;
      return {
        queue: projection.runs
          .filter((run) => run.status === "queued")
          .toSorted((left, right) => (left.queuePosition ?? 0) - (right.queuePosition ?? 0))
          .map(textOf),
        started: harness.started.map((turn) => turn.message.text),
        stopRequested: projection.turnItems.some(
          (item) =>
            item.type === "run_interrupt_request" && item.runId === harness.started[0]?.runId,
        ),
      };
    });
  return { ...harness, send, read };
});

it.effect.each([undefined, false, true])(
  "goal dispatch stops the active turn only with native support: %s",
  (nativeGoals) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { steered, layer, startFirstTurn, send, read } = yield* goalHarness(
          "goal-steer",
          nativeGoals,
        );
        yield* Effect.gen(function* () {
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          yield* send("queued", "queued", "queue");
          yield* send("goal", "/goal all tests pass", "auto");
          yield* worker.drain();

          assert.deepEqual(steered, []);
          assert.deepEqual(yield* read(threadId), {
            queue: nativeGoals === false ? ["queued", "/goal all tests pass"] : ["queued"],
            started: nativeGoals === false ? ["first"] : ["first", "/goal all tests pass"],
            stopRequested: nativeGoals !== false,
          });
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect("restarts by stopping the running turn when the provider cannot interrupt-restart", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn, send, read } = yield* goalHarness(
        "restart-without-interrupt-restart",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* send("queued", "queued", "queue");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("restart"),
          threadId,
          messageId: MessageId.make("message:restart"),
          text: "do this instead",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "restart_active", targetRunId: started[0]!.runId },
          createdBy: "agent",
          creationSource: "server",
        });
        yield* worker.drain();

        assert.deepEqual(steered, []);
        assert.deepEqual(yield* read(threadId), {
          queue: ["queued"],
          started: ["first", "do this instead"],
          stopRequested: true,
        });
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each(["steer", "queue"] as const)("follows a %s send to completion", (mode) =>
  Effect.gen(function* () {
    const name = "steer-retry-after-completion";
    const { events, started, steered, layer, startFirstTurn } =
      yield* nextTurnSelectionHarness(name);
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadManagement = yield* ThreadManagementService.ThreadManagementService;
      const threadId = yield* startFirstTurn;
      const input = {
        projectId: ProjectId.make(`project:${name}`),
        commandId: CommandId.make("steer"),
        threadId,
        messageId: MessageId.make("message:steer"),
        text: "Please report the test result",
        attachments: [],
        mode,
        createdBy: "agent",
        creationSource: "mcp",
      } as const;
      const accepted = yield* threadManagement.sendToThread(input);
      assert.equal(accepted.delivery, mode === "queue" ? "queued" : "steered");
      const active = started[0]!;
      // A plain wait already running when Send now moves the message follows the turn it joined.
      const plainWait =
        mode === "queue"
          ? yield* threadManagement
              .waitForThread({
                projectId: input.projectId,
                threadId,
                runId: accepted.run.id,
                timeoutMs: 60 * 60 * 1_000,
              })
              .pipe(Effect.forkScoped({ startImmediately: true }))
          : undefined;
      if (mode === "queue") {
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: accepted.run.id,
          targetRunId: active.runId,
        });
      }
      yield* worker.drain();

      const waiting = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === active.runId &&
            event.payload.status === "completed",
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped({ startImmediately: true }),
      );
      const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
      yield* Queue.offer(events, {
        type: "provider_turn.updated",
        driver,
        providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
      });
      yield* Queue.offer(events, {
        type: "turn.terminal",
        driver,
        providerThreadId: turn.providerThreadId,
        providerTurnId: turn.id,
        runOrdinal: active.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Fiber.join(waiting);
      yield* worker.drain();

      if (plainWait !== undefined) {
        const plain = yield* Fiber.join(plainWait);
        assert.equal(plain.run?.id, active.runId);
        assert.equal(plain.run?.status, "completed");
        assert.isFalse(plain.timedOut);
      }
      if (mode === "queue") {
        assert.lengthOf(started, 1);
        assert.lengthOf(steered, 1);
        const waited = yield* threadManagement.waitForThread({
          projectId: input.projectId,
          threadId,
          runId: accepted.run.id,
          timeoutMs: 1_000,
          untilDelegatedWorkSettled: true,
        });
        assert.equal(waited.run?.id, active.runId);
        assert.equal(waited.resultRun?.id, active.runId);
        return;
      }

      const replayed = yield* threadManagement.sendToThread(input);
      assert.equal(replayed.dispatch.replayed, true);
      assert.equal(replayed.delivery, accepted.delivery);
      assert.equal(replayed.message.id, accepted.message.id);
      assert.equal(replayed.run.id, accepted.run.id);
      assert.equal(replayed.run.status, "completed");

      // With no turn left to steer, a new steer starts one.
      const fresh = yield* threadManagement.sendToThread({
        ...input,
        commandId: CommandId.make("fresh-steer"),
        messageId: MessageId.make("message:fresh-steer"),
      });
      assert.equal(fresh.delivery, "started");
      assert.notEqual(fresh.run.id, accepted.run.id);
      yield* worker.drain();
      assert.deepEqual(steered, [
        `[T3 Code: this message came through T3 Code's tools, not from the user typing in this chat.]\n\n${input.text}`,
      ]);
      assert.lengthOf(started, 2);
    }).pipe(
      Effect.provide(
        ThreadManagementService.layer.pipe(
          Layer.provideMerge(layer),
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(
            CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
          ),
        ),
      ),
    );
  }),
);

// The provider accepted the steers but had not read them when the server went down or Stop ended it,
// or the server went down before sending them.
it.effect.each([
  ["user steer", "restart"],
  ["promoted user message", "restart"],
  ["delegated task question", "restart"],
  ["accepted delegated completion", "restart"],
  ["held delegated completion", "restart"],
  ["emptied delegated completion", "restart"],
  ["wakes around a user steer", "restart"],
  ["user steer", "restart before sending"],
  ["delegated task question", "restart before sending"],
  ["held delegated completion", "restart before sending"],
  ["wakes around a user steer", "restart before sending"],
  ["user steer", "restart after reading"],
  ["user steer", "restart after a failed send"],
  ["user steer", "stop"],
  ["delegated task question", "stop"],
] as const)("handles a %s the provider left unread at %s", ([kind, ending]) =>
  Effect.gen(function* () {
    const name = `unread-${kind.replaceAll(" ", "-")}-${ending}`;
    const issueScope = {
      type: "single",
      reference: {
        host: "github.com",
        repository: "toolboxmd/chromeria",
        kind: "issue",
        number: 875,
      },
    } as const;
    const scoped = kind === "delegated task question" || kind === "promoted user message";
    const { events, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      name,
      false,
      undefined,
      {
        ...(scoped
          ? {
              firstPurposeIntent: {
                version: 1,
                intent: { type: "reference", reference: issueScope.reference },
              },
            }
          : {}),
        // The provider got the steer, but the worker saw an error and will retry it.
        ...(ending === "restart after a failed send"
          ? {
              onSteer: (turn: ProviderAdapter.ProviderAdapterSteerInput) =>
                Effect.fail(
                  new ProviderAdapter.ProviderAdapterSteerRunError({
                    driver,
                    providerThreadId: turn.providerThread.id,
                    providerTurnId: turn.providerTurnId,
                  }),
                ),
            }
          : {}),
      },
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const parent = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
      const taskId = NodeId.make(`task:${name}`);
      const question = {
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
        // A task's question carries the purpose of the run that delegated it.
        purposeSource: executionPurposeOf(parent),
        notification: {
          source: { kind: "delegated_task", taskIds: [taskId] },
          outcome: "updated",
          summary: "Delegated task has a question",
        },
      } as const;
      const userSteer = {
        dispatchMode: { type: "steer_active", targetRunId: parent.id },
        // The composer steers with a target purpose.
        purposeIntent: { version: 1, intent: { type: "target" } },
        createdBy: "user",
        creationSource: "web",
      } as const;
      const mailboxId = MessageId.make(`message:${name}:mailbox`);
      const mailbox =
        kind === "accepted delegated completion" ||
        kind === "held delegated completion" ||
        kind === "emptied delegated completion";
      const completionSource = {
        runId: RunId.make(`run:${name}:child`),
        purpose: executionPurposeOf(parent),
      };
      const cohort = {
        disposition: "open",
        nextGeneration: 2,
        delivery: {
          generation: 1,
          messageId: mailboxId,
          taskIds: [taskId],
          purposeCauses: [{ taskId, ...completionSource }],
        },
      } as const;
      // The reserved cohort and claimed task an acceptance that never committed leaves behind.
      // An emptied one is what the parent leaves by reading the last result before acceptance commits.
      const writeReservation = (label: string, emptied = false) =>
        Effect.gen(function* () {
          const now = yield* DateTime.now;
          const run = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.id === parent.id,
          )!;
          const task: OrchestrationV2Subagent = {
            id: taskId,
            threadId,
            runId: parent.id,
            parentNodeId: parent.rootNodeId!,
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId: instanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Do background work",
            title: "Background test",
            model: null,
            completionWake: "always",
            completionDelivery: emptied
              ? { state: "acknowledged", observedByRunId: parent.id }
              : { state: "claimed", observedByRunId: null },
            completionSource,
            status: "completed",
            result: "done",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
          };
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make(`event:${name}:${label}:cohort`),
                type: "run.updated",
                threadId,
                runId: parent.id,
                occurredAt: now,
                payload: {
                  ...run,
                  delegatedCompletion: emptied
                    ? {
                        ...cohort,
                        delivery: { ...cohort.delivery, taskIds: [], purposeCauses: [] },
                      }
                    : cohort,
                },
              },
              {
                id: EventId.make(`event:${name}:${label}:task`),
                type: "subagent.updated",
                threadId,
                runId: parent.id,
                nodeId: taskId,
                occurredAt: now,
                payload: task,
              },
            ],
          });
        });
      if (mailbox) yield* writeReservation("reserved");
      const mailboxSend = {
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
        delegatedCompletion: { parentRunId: parent.id, generation: 1, taskIds: [taskId] },
      } as const;
      const sends =
        kind === "promoted user message"
          ? [
              {
                createdBy: "user",
                creationSource: "web",
                dispatchMode: { type: "queue_after_active" },
              } as const,
            ]
          : kind === "user steer"
            ? [userSteer]
            : kind === "delegated task question"
              ? [question]
              : kind === "accepted delegated completion" ||
                  kind === "held delegated completion" ||
                  kind === "emptied delegated completion"
                ? [userSteer, mailboxSend]
                : [question, userSteer, question];
      const messageIds = sends.map((send, index) =>
        send === mailboxSend ? mailboxId : MessageId.make(`message:${name}:${index}`),
      );
      for (const [index, send] of sends.entries()) {
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`${name}:${index}`),
          threadId,
          messageId: messageIds[index]!,
          text: `Wake ${index}`,
          attachments: [],
          ...send,
        });
        if (kind === "promoted user message") {
          const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.userMessageId === messageIds[index],
          )!;
          yield* orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make("promote-unread"),
            threadId,
            targetRunId: parent.id,
            queuedRunId: queued.id,
          });
        }
        if (ending !== "restart before sending") yield* worker.drain();
      }
      assert.lengthOf(steered, ending === "restart before sending" ? 0 : sends.length);
      if (ending === "restart after a failed send") {
        const retry = (yield* (yield* EffectOutbox.EffectOutboxV2).firstSteers(threadId, [
          messageIds[0]!,
        ])).get(messageIds[0]!)!;
        assert.deepEqual([retry.status, retry.attemptCount], ["pending", 1]);
      }
      if (kind === "held delegated completion") yield* writeReservation("held");
      if (kind === "emptied delegated completion") yield* writeReservation("emptied", true);
      const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
      const ingested = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter((event) => event.type === "provider-turn.updated"),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped({ startImmediately: true }),
      );
      const steerStatuses =
        ending === "restart" || ending === "stop"
          ? (["pending"] as const)
          : ending === "restart after reading"
            ? (["pending", "completed"] as const)
            : [];
      for (const messageId of messageIds) {
        for (const status of steerStatuses) {
          yield* Queue.offer(events, {
            type: "steer.updated",
            driver,
            threadId,
            runId: parent.id,
            messageId,
            status,
          });
        }
      }
      yield* Queue.offer(events, { type: "provider_turn.updated", driver, providerTurn: turn });
      yield* Fiber.join(ingested);
      const read = orchestrator.getThreadProjection(threadId);
      const queued = Effect.map(read, (projection) =>
        projection.runs
          .filter((run) => run.status === "queued")
          .toSorted(
            (left, right) =>
              (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal),
          )
          .map((run) => run.userMessageId),
      );

      if (ending === "stop") {
        const dropped = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "turn-item.updated" &&
              (event.payload.type === "user_message" || event.payload.type === "notification") &&
              event.payload.status === "cancelled",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make(`stop:${name}`),
          threadId,
          runId: parent.id,
          holdQueue: true,
        });
        yield* worker.drain();
        yield* Fiber.join(dropped);
        // Nobody can resend a wake, so only a person's steer gets the notice.
        assert.equal(
          (yield* read).turnItems.some(
            (item) =>
              item.type === "system_notice" && item.title === "Steer delivery not confirmed",
          ),
          kind === "user steer",
        );
        assert.deepEqual(yield* queued, []);
        return;
      }

      // Startup reconciles the run the restart cut, then requeues what the provider never read.
      const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService.pipe(
        Effect.provide(
          ProviderRuntimeRecovery.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                ServerSettings.layerTest(),
                layerIdAllocator,
                SqlitePersistence.layerMemory,
              ),
            ),
          ),
        ),
      );
      yield* recovery.reconcile("startup");
      const requeued =
        ending === "restart after reading" || ending === "restart after a failed send"
          ? []
          : // Once accepted, a mailbox wake's results are the mailbox's to redeliver.
            kind === "accepted delegated completion" || kind === "emptied delegated completion"
            ? messageIds.filter((messageId) => messageId !== mailboxId)
            : messageIds;
      for (let pass = 0; pass < 2; pass += 1) {
        yield* orchestrator.recoverDelegatedTasks;
        yield* worker.drain();
        // The cut run holds the queue, so the requeued steers wait there, in the order they were sent.
        assert.deepEqual(yield* queued, requeued);
      }
      if (scoped && requeued.length > 0) {
        assert.deepEqual(
          (yield* read).runs.find((run) => run.status === "queued")?.purpose?.scope,
          issueScope,
        );
      }
      assert.isFalse(
        (yield* read).turnItems.some(
          (item) => item.runId === parent.id && item.status === "pending",
        ),
      );
    }).pipe(Effect.provide(layer));
  }),
);

// Fork: the provider accepted a mailbox wake and never read it. A restart returns the results it
// still owes as fresh ones, under a new wake; a live turn end settles it.
it.effect.each([
  {
    case: "all results unread",
    wakes: [2],
    change: "none",
    owed: [0, 1],
    kept: [],
    ending: "restart",
  },
  {
    case: "one result read",
    wakes: [2],
    change: "acknowledge",
    owed: [1],
    kept: [],
    ending: "restart",
  },
  {
    case: "result replaced",
    wakes: [1],
    change: "follow-up",
    owed: [],
    kept: [0],
    ending: "restart",
  },
  ...(["restart", "turn end"] as const).flatMap(
    (ending) =>
      [
        {
          case: "quiet peer follow-up",
          wakes: [1],
          change: "peer follow-up",
          owed: [0],
          kept: [],
          ending,
        },
        // Stop drops the follow-up's own result, not the finished one the parent never read.
        {
          case: "stopped follow-up",
          wakes: [1],
          change: "stopped follow-up",
          owed: [0],
          kept: [],
          ending,
        },
        { case: "Run group", wakes: [3], change: "group", owed: [0, 1, 2], kept: [], ending },
        {
          case: "linked-environment task",
          wakes: [1],
          change: "remote",
          owed: [0],
          kept: [],
          ending,
        },
      ] as const,
  ),
  {
    case: "stopped follow-up after reading",
    wakes: [1],
    change: "stopped follow-up",
    owed: [],
    kept: [0],
    ending: "restart",
  },
  {
    case: "Run group beside a linked-environment task",
    wakes: [3],
    change: "group and remote",
    owed: [0, 1, 2],
    kept: [],
    ending: "restart",
  },
  {
    case: "Run group, one result read",
    wakes: [3],
    change: "group, one read",
    owed: [1, 2],
    kept: [],
    ending: "restart",
  },
  {
    case: "Run group, all read by the provider",
    wakes: [3],
    change: "group",
    owed: [],
    kept: [0, 1, 2],
    ending: "restart",
  },
  {
    case: "Run group of a stopped parent",
    wakes: [3],
    change: "stopped group",
    owed: [],
    kept: [0, 1, 2],
    ending: "restart",
  },
  {
    case: "quiet peer follow-up after reading",
    wakes: [1],
    change: "peer follow-up",
    owed: [],
    kept: [0],
    ending: "restart",
  },
  { case: "two wakes", wakes: [1, 1], change: "none", owed: [0, 1], kept: [], ending: "restart" },
  {
    case: "all results unread",
    wakes: [1],
    change: "none",
    owed: [0],
    kept: [],
    ending: "restart, continuation off",
  },
  {
    case: "all results unread",
    wakes: [1],
    change: "none",
    owed: [0],
    kept: [],
    ending: "restart, continuation declined",
  },
  {
    case: "all results unread",
    wakes: [1],
    change: "none",
    owed: [0],
    kept: [],
    ending: "turn end",
  },
] as const)(
  "returns an accepted wake's unread results as fresh ones at $ending: $case",
  ({ case: label, wakes, change, owed, kept, ending }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = `accepted-wake-${label.replaceAll(" ", "-")}-${ending.replaceAll(/[ ,]+/g, "-")}`;
        const continues = ending === "restart";
        const grouped =
          change === "group" || change === "group, one read" || change === "stopped group";
        const wakeRead = label.endsWith("after reading") || label.endsWith("read by the provider");
        const scheduled = continues || ending === "restart, continuation declined";
        const { events, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          name,
          false,
          undefined,
          { continueThreadsAfterServerUpdate: scheduled },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const sink = yield* EventSink.EventSinkV2;
          const threadId = yield* startFirstTurn;
          const parent = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
          const wakeIds = wakes.map((_, index) => MessageId.make(`message:${name}:wake:${index}`));
          const taskIdsOf = wakes.map((count, wake) =>
            Array.from({ length: count }, (_, index) =>
              NodeId.make(`task:${name}:${wake}:${index}`),
            ),
          );
          const taskIds = taskIdsOf.flat();
          const childThreadId = ThreadId.make(`thread:${name}:child`);
          const sourceRunId = (id: NodeId, result: string) => RunId.make(`run:${id}:${result}`);
          const task = (id: NodeId, now: DateTime.Utc): OrchestrationV2Subagent => ({
            id,
            threadId,
            runId: parent.id,
            parentNodeId: parent.rootNodeId!,
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId: instanceId,
            providerThreadId: null,
            childThreadId:
              change === "peer follow-up" || change === "stopped follow-up" ? childThreadId : null,
            nativeTaskRef: null,
            prompt: "Do background work",
            title: `Background ${id}`,
            model: null,
            completionWake: "always",
            completionDelivery: { state: "claimed", observedByRunId: null },
            completionSource: {
              runId: sourceRunId(id, "first"),
              purpose: executionPurposeOf(parent),
            },
            ...(grouped || (change === "group and remote" && id !== taskIds[2])
              ? { runGroupId: NodeId.make(`group:${name}`) }
              : {}),
            ...(change === "remote" || (change === "group and remote" && id === taskIds[2])
              ? {
                  remoteChild: {
                    environmentId: EnvironmentId.make("environment:remote"),
                    threadId: ThreadId.make(`thread:${name}:remote`),
                    label: "Remote",
                    cursor: 10,
                  },
                }
              : {}),
            // A group's last member was cancelled; it keeps its place in the group's wake.
            ...(grouped && id === taskIds.at(-1)
              ? { status: "cancelled", result: null }
              : { status: "completed", result: `done ${id}` }),
            startedAt: now,
            completedAt: now,
            updatedAt: now,
          });
          const read = orchestrator.getThreadProjection(threadId);
          const write = (
            label: string,
            tasks: ReadonlyArray<OrchestrationV2Subagent>,
            cohort?: NonNullable<OrchestrationV2Run["delegatedCompletion"]>,
          ) =>
            Effect.gen(function* () {
              const now = yield* DateTime.now;
              const run = (yield* read).runs.find((candidate) => candidate.id === parent.id)!;
              yield* sink.write({
                events: [
                  ...(cohort === undefined
                    ? []
                    : [
                        {
                          id: EventId.make(`event:${name}:${label}:cohort`),
                          type: "run.updated" as const,
                          threadId,
                          runId: parent.id,
                          occurredAt: now,
                          payload: { ...run, delegatedCompletion: cohort },
                        },
                      ]),
                  ...tasks.map((payload) => ({
                    id: EventId.make(`event:${name}:${label}:${payload.id}`),
                    type: "subagent.updated" as const,
                    threadId,
                    runId: parent.id,
                    nodeId: payload.id,
                    occurredAt: now,
                    payload,
                  })),
                ],
              });
            });
          // Each wake reserves its results, steers into the running turn and is accepted.
          for (const [wake, ids] of taskIdsOf.entries()) {
            const now = yield* DateTime.now;
            yield* write(
              `wake-${wake}`,
              ids.map((id) => task(id, now)),
              {
                disposition: "open",
                nextGeneration: wake + 2,
                delivery: {
                  generation: wake + 1,
                  messageId: wakeIds[wake]!,
                  taskIds: ids,
                  purposeCauses: ids.map((id) => ({
                    taskId: id,
                    runId: sourceRunId(id, "first"),
                    purpose: executionPurposeOf(parent),
                  })),
                },
              },
            );
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`${name}:wake:${wake}`),
              threadId,
              messageId: wakeIds[wake]!,
              text: `Wake ${wake}`,
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
              delegatedCompletion: { parentRunId: parent.id, generation: wake + 1, taskIds: ids },
            });
            yield* worker.drain();
          }
          assert.lengthOf(steered, wakes.length);
          const accepted = (yield* read).subagents.find(
            (candidate) => candidate.id === taskIds[0],
          )!;
          assert.equal(accepted.completionDelivery?.state, "delivered");
          if (change === "acknowledge" || change === "group, one read") {
            yield* orchestrator.dispatch({
              type: "delegated_task.completion-delivery.acknowledge",
              commandId: CommandId.make(`${name}:acknowledge`),
              parentThreadId: threadId,
              taskId: taskIds[0]!,
              observedByRunId: parent.id,
            });
          }
          const replaced = {
            runId: sourceRunId(taskIds[0]!, "follow-up"),
            purpose: executionPurposeOf(parent),
          };
          // The child's follow-up replaced the result, and a later wake carried that one.
          if (change === "follow-up") {
            yield* write("follow-up", [
              {
                ...accepted,
                completionSource: replaced,
                completionDelivery: {
                  state: "delivered",
                  observedByRunId: null,
                  messageId: MessageId.make(`message:${name}:later-wake`),
                  completionRunId: replaced.runId,
                },
              },
            ]);
          }
          if (change === "stopped group") {
            yield* write("stopped-parent", [], {
              disposition: "stopped",
              nextGeneration: 2,
              delivery: null,
            });
          }
          // Another agent's follow-up to the finished child ends, or a person stops one.
          if (change === "peer follow-up" || change === "stopped follow-up") {
            const stopped = change === "stopped follow-up";
            const now = yield* DateTime.now;
            const taskId = taskIds[0]!;
            const childRun = (result: string, ordinal: number) =>
              runEvent(
                `${name}:child-${result}`,
                "run.created",
                makeRun(childThreadId, sourceRunId(taskId, result), now, {
                  ordinal,
                  delegatedTaskId: taskId,
                  userMessageId: MessageId.make(`message:${name}:${result}`),
                  ...(stopped && result === "peer" ? { status: "interrupted" as const } : {}),
                }),
              );
            const childMessage = (result: string, role: "user" | "assistant", text: string) => ({
              id: EventId.make(`event:${name}:${result}:${role}`),
              type: "message.updated" as const,
              threadId: childThreadId,
              runId: sourceRunId(taskId, result),
              occurredAt: now,
              payload: {
                id: MessageId.make(`message:${name}:${result}${role === "user" ? "" : ":reply"}`),
                threadId: childThreadId,
                runId: sourceRunId(taskId, result),
                nodeId: null,
                role,
                text,
                attachments: [],
                streaming: false,
                createdBy: "agent" as const,
                creationSource: "mcp" as const,
                ...(role === "assistant"
                  ? {}
                  : {
                      senderThreadId:
                        result === "peer" && !stopped
                          ? ThreadId.make(`thread:${name}:peer`)
                          : threadId,
                    }),
                createdAt: now,
                updatedAt: now,
              },
            });
            yield* sink.write({
              events: [
                threadCreatedEvent(
                  `${name}:child`,
                  makeThread(childThreadId, now, {
                    lineage: {
                      parentThreadId: threadId,
                      relationshipToParent: "subagent",
                      rootThreadId: threadId,
                    },
                    forkedFrom: { type: "node", nodeId: taskId },
                  }),
                ),
                childMessage("first", "user", "Do background work"),
                childRun("first", 1),
                {
                  id: EventId.make(`event:${name}:first-transfer`),
                  type: "context-transfer.created",
                  threadId,
                  runId: parent.id,
                  occurredAt: now,
                  payload: {
                    id: ContextTransferId.make(`transfer:${name}:first`),
                    type: "subagent_result",
                    sourceThreadId: childThreadId,
                    targetThreadId: threadId,
                    sourcePoint: { threadId: childThreadId, runId: sourceRunId(taskId, "first") },
                    basePoint: null,
                    sourceProviderInstanceId: instanceId,
                    targetProviderInstanceId: instanceId,
                    targetRunId: parent.id,
                    status: "consumed",
                    resolution: null,
                    createdBy: "system",
                    error: null,
                    createdAt: now,
                    updatedAt: now,
                    consumedAt: now,
                  },
                },
                childMessage("peer", "user", "Check this too"),
                childMessage("peer", "assistant", "done for the peer"),
                childRun("peer", 2),
                ...(stopped
                  ? [
                      {
                        id: EventId.make(`event:${name}:stop`),
                        type: "turn-item.updated" as const,
                        threadId: childThreadId,
                        runId: sourceRunId(taskId, "peer"),
                        occurredAt: now,
                        payload: {
                          id: TurnItemId.make(`turn-item:${name}:stop`),
                          type: "run_interrupt_request" as const,
                          threadId: childThreadId,
                          runId: sourceRunId(taskId, "peer"),
                          nodeId: null,
                          providerThreadId: null,
                          providerTurnId: null,
                          nativeItemRef: null,
                          parentItemId: null,
                          ordinal: 1,
                          status: "completed" as const,
                          title: "Interrupt requested",
                          message: "Stop the follow-up.",
                          startedAt: now,
                          completedAt: now,
                          updatedAt: now,
                        },
                      },
                    ]
                  : []),
              ],
            });
            yield* orchestrator.recoverDelegatedTask(childThreadId, {
              sourceRunId: sourceRunId(taskId, "peer"),
            });
            const followedUp = (yield* read).subagents.find((row) => row.id === taskId)!;
            // Recorded, but no wake of its own. A stopped one is no result.
            assert.equal(followedUp.followUpResult, stopped ? undefined : "done for the peer");
            assert.equal(
              followedUp.completionSource?.runId,
              sourceRunId(taskId, stopped ? "first" : "peer"),
            );
            assert.equal(followedUp.completionDelivery?.state, "delivered");
          }
          const turn = (yield* read).providerTurns[0]!;
          const ingested = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter((event) => event.type === "provider-turn.updated"),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          for (const messageId of wakeIds) {
            yield* Queue.offer(events, {
              type: "steer.updated",
              driver,
              threadId,
              runId: parent.id,
              messageId,
              status: wakeRead ? "completed" : "pending",
            });
          }
          yield* Queue.offer(events, { type: "provider_turn.updated", driver, providerTurn: turn });
          yield* Fiber.join(ingested);

          if (ending === "turn end") {
            const settled = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "turn-item.updated" &&
                  event.payload.type === "notification" &&
                  event.payload.status === "interrupted",
              ),
              Stream.take(wakes.length),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            const ended = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.payload.id === parent.id &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            yield* Queue.offer(events, {
              type: "provider_turn.updated",
              driver,
              providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
            });
            yield* Queue.offer(events, {
              type: "turn.terminal",
              driver,
              providerThreadId: turn.providerThreadId,
              providerTurnId: turn.id,
              runOrdinal: parent.ordinal,
              status: "completed",
              failure: null,
              threadDisposition: "reusable",
            });
            yield* Fiber.join(ended);
            // The checkpoint ends the run, and the run's end reads its unread steers.
            yield* worker.drain();
            yield* Fiber.join(settled);
          } else {
            const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService.pipe(
              Effect.provide(
                ProviderRuntimeRecovery.layer.pipe(
                  Layer.provide(
                    Layer.mergeAll(
                      ServerSettings.layerTest({ continueThreadsAfterServerUpdate: scheduled }),
                      layerIdAllocator,
                      SqlitePersistence.layerMemory,
                    ),
                  ),
                ),
              ),
            );
            yield* recovery.reconcile("startup");
          }
          const owedIds = owed.map((index) => taskIds[index]!);
          const fresh: Array<MessageId | undefined> = [];
          for (let pass = 0; pass < 2; pass += 1) {
            if (ending !== "turn end") yield* orchestrator.recoverDelegatedTasks;
            if (scheduled && pass === 0) {
              // The notice settles at once; nothing is reserved until the restart continuation
              // has taken its place.
              const waiting = yield* read;
              assert.isNull(
                waiting.runs.find((run) => run.id === parent.id)?.delegatedCompletion?.delivery,
              );
              assert.isFalse(
                waiting.turnItems.some(
                  (item) => item.type === "notification" && item.status === "pending",
                ),
              );
              if (!continues) {
                // No continuation will come, so the decline returns the results.
                const declinedAfter = yield* sink.latestSequence();
                yield* orchestrator.recordRestartCutDecline(
                  threadId,
                  parent.id,
                  RESTART_CUT_REASONS.EFFECT_FAILED,
                );
                yield* sink
                  .stream({ afterSequence: declinedAfter, eventType: "subagent.updated" })
                  .pipe(
                    Stream.filter(
                      (stored) =>
                        stored.event.type === "subagent.updated" &&
                        stored.event.payload.completionDelivery?.state === "claimed",
                    ),
                    Stream.take(1),
                    Stream.runDrain,
                  );
              }
            }
            yield* worker.drain();
            const projection = yield* read;
            assert.deepEqual(
              projection.runs.flatMap((run) =>
                run.restartContinuationOfRunId === undefined
                  ? []
                  : [run.restartContinuationOfRunId],
              ),
              continues ? [parent.id] : [],
            );
            const delivery = projection.runs.find((run) => run.id === parent.id)
              ?.delegatedCompletion?.delivery;
            // The owed results are reserved again as one fresh wake; the old wake is never requeued.
            assert.deepEqual(delivery?.taskIds.toSorted() ?? [], owedIds.toSorted());
            assert.notInclude(wakeIds, delivery?.messageId);
            if (label === "quiet peer follow-up") {
              // The one fresh wake reports the latest result.
              assert.equal(delivery?.purposeCauses?.[0]?.runId, sourceRunId(taskIds[0]!, "peer"));
            }
            fresh.push(delivery?.messageId);
            assert.deepEqual(
              projection.runs.filter((run) => run.status === "queued"),
              [],
            );
            assert.deepEqual(
              [...owed, ...kept].map(
                (index) =>
                  projection.subagents.find((candidate) => candidate.id === taskIds[index])
                    ?.completionDelivery?.state,
              ),
              [...owed.map(() => "claimed" as const), ...kept.map(() => "delivered" as const)],
            );
            assert.isFalse(
              projection.turnItems.some(
                (item) => item.type === "notification" && item.status === "pending",
              ),
            );
          }
          // A second recovery pass redelivers nothing more.
          assert.equal(fresh[0], fresh[1]);
          if (grouped && owed.length > 0) {
            const parentRun = (yield* read).runs.find((run) => run.id === parent.id)!;
            const {
              messageId,
              generation,
              taskIds: ids,
            } = parentRun.delegatedCompletion!.delivery!;
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`${name}:fresh-wake`),
              threadId,
              messageId,
              text: "",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
              delegatedCompletion: { parentRunId: parent.id, generation, taskIds: ids },
            });
            // One wake names every member it owes and never repeats a result the parent read.
            const expectWake = Effect.fnUntraced(function* (expected: ReadonlyArray<NodeId>) {
              const text = (yield* read).messages.find((row) => row.id === messageId)!.text;
              for (const [index, id] of taskIds.entries()) {
                const section =
                  index === 2
                    ? `[${id} · ${instanceId}] cancelled\n(no result)`
                    : `[${id} · ${instanceId}] completed\ndone ${id}`;
                assert.equal(text.split(section).length - 1, expected.includes(id) ? 1 : 0);
              }
            });
            yield* expectWake(owedIds);
            // The returned wake waits behind the restart continuation; reading a member rewrites it.
            if (change === "group, one read") {
              assert.equal(
                (yield* read).runs.find((run) => run.userMessageId === messageId)?.status,
                "queued",
              );
              yield* orchestrator.dispatch({
                type: "delegated_task.completion-delivery.acknowledge",
                commandId: CommandId.make(`${name}:acknowledge-queued`),
                parentThreadId: threadId,
                taskId: taskIds[1]!,
                observedByRunId: parent.id,
              });
              yield* expectWake([taskIds[2]!]);
            }
          }
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect("promoting a queued /context moves it first and does not steer", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn, send, read } =
        yield* goalHarness("slash-promote");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* send("queued", "queued", "queue");
        yield* send("context", "/context", "queue");
        const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === MessageId.make("message:context"),
        )!;
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queuedRun.id,
          targetRunId: started[0]!.runId,
        });
        yield* worker.drain();

        assert.deepEqual(steered, []);
        assert.deepEqual(yield* read(threadId), {
          queue: ["/context", "queued"],
          started: ["first"],
          stopRequested: false,
        });
      }).pipe(Effect.provide(layer));
    }),
  ),
);

// A fresh message skips compaction as its own turn, which steering a running turn would not.
it.effect.each(["next"])("promoting %s into a compaction stops it and sends it next", (promoted) =>
  Effect.gen(function* () {
    const { events, layer, send, read, started, steered, startFirstTurn } = yield* goalHarness(
      `compaction-promote-${promoted.length}`,
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      yield* send("compact", "/compact", "queue");
      yield* send("queued", "queued", "queue");
      yield* send("next", promoted, "queue", promoted.startsWith("fresh"));
      const settled = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === started[0]!.runId &&
            event.payload.status === "completed",
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );
      const compacting = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "provider-turn.updated" &&
            event.payload.status === "running" &&
            event.payload.runAttemptId !== started[0]!.attemptId,
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );
      const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
      yield* Queue.offer(events, {
        type: "provider_turn.updated",
        driver,
        providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
      });
      yield* Queue.offer(events, {
        type: "turn.terminal",
        driver,
        providerThreadId: turn.providerThreadId,
        providerTurnId: turn.id,
        runOrdinal: started[0]!.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Fiber.join(settled);
      yield* worker.drain();
      yield* orchestrator.resumeQueuedRuns;
      yield* worker.drain();
      yield* Fiber.join(compacting);
      const compactRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.userMessageId === MessageId.make("message:compact"),
      )!;
      const nextRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.userMessageId === MessageId.make("message:next"),
      )!;
      yield* orchestrator.dispatch({
        type: "queued-message.promote-to-steer",
        commandId: CommandId.make("promote"),
        threadId,
        queuedRunId: nextRun.id,
        targetRunId: compactRun.id,
      });
      yield* worker.drain();

      const projection = yield* orchestrator.getThreadProjection(threadId);
      assert.deepEqual(steered, []);
      assert.isTrue(
        projection.turnItems.some(
          (item) => item.type === "run_interrupt_request" && item.runId === compactRun.id,
        ),
      );
      assert.deepEqual((yield* read(threadId)).queue, ["queued"]);
      assert.deepEqual(
        started.map((turn) => turn.message.text),
        ["first", "/compact", promoted],
      );
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("stops the running turn when a goal clear ends the goal driving it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { events, layer, startFirstTurn, send, read, steered } =
        yield* goalHarness("goal-clear-active");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const providerThread = (yield* orchestrator.getThreadProjection(threadId))
          .providerThreads[0]!;
        const goalSeen = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "provider-thread.updated" && event.payload.goal?.status === "active",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* Queue.offer(events, {
          type: "provider_thread.updated",
          driver,
          providerThread: {
            ...providerThread,
            goal: { objective: "all tests pass", status: "active" },
          },
        });
        yield* Fiber.join(goalSeen);
        yield* send("clear", "/goal clear", "auto");
        yield* worker.drain();

        assert.deepEqual(steered, []);
        assert.deepEqual(yield* read(threadId), {
          queue: [],
          started: ["first", "/goal clear"],
          stopRequested: true,
        });
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("an agent's auto send steers past its own explicitly queued message", () =>
  Effect.gen(function* () {
    const name = "agent-auto-after-explicit-queue";
    const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(name);
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const manager = yield* ThreadManagementService.ThreadManagementService;
      const threadId = yield* startFirstTurn;
      const send = (text: string, mode: "auto" | "queue") =>
        manager.sendToThread({
          projectId: ProjectId.make(`project:${name}`),
          threadId,
          commandId: CommandId.make(text),
          messageId: MessageId.make(text),
          text,
          attachments: [],
          mode,
          createdBy: "agent",
          creationSource: "mcp",
          // Both sends share one (absent) sender; the fork checks a named sender's lineage.
        });
      const later = yield* send("later", "queue");
      const now = yield* send("now", "auto");
      yield* worker.drain();

      const projection = yield* orchestrator.getThreadProjection(threadId);
      assert.deepEqual(
        {
          later: later.delivery,
          now: now.delivery,
          targetsRunningTurn: now.run.id === started[0]?.runId,
          adapterReceived: steered.map((text) => text.split("\n").at(-1)),
          queuedRunIds: projection.runs
            .filter((run) => run.status === "queued")
            .map((run) => run.id),
        },
        {
          later: "queued",
          now: "steered",
          targetsRunningTurn: true,
          adapterReceived: ["now"],
          queuedRunIds: [later.run.id],
        },
      );
    }).pipe(
      Effect.provide(
        ThreadManagementService.layer.pipe(
          Layer.provideMerge(layer),
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(
            CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
          ),
        ),
      ),
    );
  }),
);

// regression: #48950 Send now on a skill message the agent runs only in its own turn
it.effect(
  "promoting a message that needs its own turn moves it first, then says it runs next",
  () =>
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn, send, read } = yield* goalHarness(
        "own-turn-promote",
        undefined,
        ({ text }) => Effect.succeed(text.includes("$aso")),
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* send("queued", "queued", "queue");
        yield* send("skill", "list it using $aso", "queue");
        const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === MessageId.make("message:skill"),
        )!;
        const promote = (id: string) =>
          orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make(id),
            threadId,
            queuedRunId: queuedRun.id,
            targetRunId: started[0]!.runId,
          });
        yield* promote("promote");
        yield* worker.drain();
        const again = yield* promote("promote-again").pipe(Effect.flip);
        yield* worker.drain();

        assert.deepEqual(steered, []);
        assert.deepEqual(yield* read(threadId), {
          queue: ["list it using $aso", "queued"],
          started: ["first"],
          stopRequested: false,
        });
        assert.include(String(again.cause), "will run when the turn ends");
      }).pipe(Effect.provide(layer));
    }),
);

it.effect(
  "outbound mail freezes one reviewed version, steers once and never sends from a chip",
  () =>
    Effect.gen(function* () {
      const { steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness("outbound-mail");
      yield* Effect.gen(function* () {
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const manager = yield* ThreadManagementService.ThreadManagementService;
        const mail = yield* manager.outboundMessages;
        const threadId = yield* startFirstTurn;
        const envelope = {
          from: "me@example.org",
          to: "a@example.org",
          cc: "copy@example.org",
          replyToMessageId: "reply",
          subject: "Lunch",
          body: "Today?",
          attachments: [],
        };
        const first = yield* mail.record({
          threadId,
          commandId: CommandId.make("first-mail"),
          envelope: {
            ...envelope,
            attachments: [
              {
                id: ChatAttachmentId.make("file-1"),
                type: "file",
                name: "file.pdf",
                sizeBytes: 12,
                mimeType: "application/pdf",
              },
            ],
          },
          chips: ["Shorter"],
        });
        const ref = { threadId, ...first };
        const sql = yield* SqlClient.SqlClient;
        const engine = yield* Orchestrator.OrchestratorV2;
        const original = (yield* manager.getTurnItem(ref)).item!;
        const timeline = yield* engine.getThreadProjection(threadId);
        const firstPrompt = timeline.turnItems.find((item) => item.type === "user_message")!;
        // The mobile fixture restores the projected item without a position allocation.
        assert.isAbove(original.ordinal, firstPrompt.ordinal);
        const ordinal = 1_000_013;
        yield* sql`DELETE FROM orchestration_v2_turn_item_positions WHERE turn_item_id=${ref.itemId}`;
        yield* sql`UPDATE orchestration_v2_projection_turn_items SET ordinal=${ordinal},run_id=NULL,
          payload_json=json_set(payload_json,'$.ordinal',${ordinal},'$.runId',NULL)
          WHERE turn_item_id=${ref.itemId}`;
        const assertPosition = Effect.gen(function* () {
          const [row] = yield* sql<{
            ordinal: number;
            payload: number;
          }>`SELECT ordinal,json_extract(payload_json,'$.ordinal') AS payload
            FROM orchestration_v2_projection_turn_items WHERE turn_item_id=${ref.itemId}`;
          assert.deepEqual(row, { ordinal, payload: ordinal });
        });
        const fields = {
          to: "b@example.org",
          body: "Tomorrow?",
          subject: "Dinner",
          attachmentIds: [],
        };
        const listening = yield* Deferred.make<void>();
        const secondDevice = yield* mail.watch(ref).pipe(
          Stream.tap(() => Deferred.succeed(listening, undefined)),
          Stream.take(2),
          Stream.runCollect,
          Effect.forkScoped,
        );
        yield* Deferred.await(listening);
        const saved = yield* mail.edit({ ...ref, fields });
        yield* assertPosition;
        const observed = yield* Fiber.join(secondDevice);
        assert.deepEqual(
          observed.map((card) => card.revision),
          [0, 1],
        );
        assert.deepEqual(observed[1], saved);
        assert.equal((yield* mail.load(ref)).revision, 1);
        assert.equal(
          (yield* Effect.flip(
            mail.edit({
              ...ref,
              revision: 1,
              fields: { ...fields, attachmentIds: [ChatAttachmentId.make("file-1")] },
            }),
          )).code,
          "invalid",
        );
        const beforeSend = (yield* manager.getTurnItem(ref)).item;
        assert.isTrue(
          beforeSend?.type === "outbound_message" && beforeSend.outboundMessage.revision === 0,
        );
        assert.equal((yield* Effect.flip(mail.edit({ ...ref, fields }))).code, "conflict");
        assert.deepEqual(yield* mail.watch(ref).pipe(Stream.take(1), Stream.runCollect), [saved]);
        const shown = {
          ...ref,
          revision: saved.revision,
          fields: { ...fields, body: "Tomorrow at 7?\n\nSee you." },
        };
        const sent = yield* mail.send(shown, manager.sendToThread);
        yield* assertPosition;
        assert.equal(sent.status, "sending");
        assert.deepEqual(sent.envelope, {
          ...envelope,
          to: fields.to,
          subject: fields.subject,
          body: shown.fields.body,
        });
        assert.equal((yield* Effect.flip(mail.send(shown, manager.sendToThread))).code, "conflict");
        assert.equal(
          (yield* Effect.flip(mail.edit({ ...shown, revision: sent.revision }))).code,
          "conflict",
        );
        yield* worker.drain();
        assert.equal(steered.length, 1);
        assert.include(steered[0]!, first.itemId);
        const frozen = { ...ref, revision: sent.revision };
        const attempt = yield* mail.claim(frozen);
        yield* assertPosition;
        assert.deepEqual(attempt.envelope, sent.envelope);
        assert.equal((yield* Effect.flip(mail.claim(frozen))).code, "conflict");
        assert.equal(
          (yield* Effect.flip(mail.claim({ ...ref, revision: attempt.revision }))).code,
          "conflict",
        );
        const failed = yield* mail.report(
          { ...ref, revision: attempt.revision },
          { status: "failed", error: "Delivery unknown" },
        );
        yield* assertPosition;
        const reopened = yield* mail.edit({ ...shown, revision: failed.revision });
        assert.equal(reopened.status, "draft");
        const chip = yield* mail.chip(
          { ...ref, revision: reopened.revision, chip: "Shorter" },
          manager.sendToThread,
        );
        yield* worker.drain();
        yield* assertPosition;
        assert.equal(steered.length, 2);
        assert.include(steered[1]!, "Shorter");
        assert.equal(
          (yield* Effect.flip(mail.claim({ ...ref, revision: chip.revision }))).code,
          "conflict",
        );
        const second = yield* mail.record({
          threadId,
          commandId: CommandId.make("second-mail"),
          envelope,
          chips: [],
          replaces: { ...ref, revision: chip.revision },
        });
        yield* assertPosition;
        assert.equal((yield* mail.load(ref)).status, "replaced");
        assert.equal((yield* mail.discard({ ...second, threadId })).status, "discarded");
        assert.equal((yield* mail.load({ ...second, threadId })).status, "discarded");
        const wakes = (yield* engine.getThreadProjection(threadId)).messages.filter((message) =>
          message.text.includes(first.itemId),
        );
        assert.deepEqual(
          wakes.map(({ createdBy, creationSource, context }) => ({
            createdBy,
            creationSource,
            notice: context?.outboundMessage,
          })),
          [
            {
              createdBy: "system",
              creationSource: "server",
              notice: { itemId: first.itemId, action: "send" },
            },
            {
              createdBy: "system",
              creationSource: "server",
              notice: { itemId: first.itemId, action: "chip", chip: "Shorter" },
            },
          ],
        );
        const third = yield* mail.record({
          threadId,
          commandId: CommandId.make("third-mail"),
          envelope,
          chips: [],
        });
        const next = { threadId, ...third };
        const thirdOrdinal = (yield* manager.getTurnItem(next)).item!.ordinal;
        const approved = yield* mail.send({ ...next, fields }, manager.sendToThread);
        const claimed = yield* mail.claim({ ...next, revision: approved.revision });
        const delivered = yield* mail.report(
          { ...next, revision: claimed.revision },
          { status: "sent", messageId: "real-id" },
        );
        assert.equal(delivered.status, "sent");
        yield* worker.drain();
        assert.equal(steered.length, 3);
        const projected = (yield* manager.getTurnItem(next)).item;
        assert.equal(projected?.ordinal, thirdOrdinal);
        assert.isTrue(
          projected?.type === "outbound_message" &&
            projected.outboundMessage.status === "sent" &&
            projected.outboundMessage.messageId === "real-id",
        );
        const fourth = yield* mail.record({
          threadId,
          commandId: CommandId.make("fourth-mail"),
          envelope,
          chips: [],
        });
        const lost = { ...fourth, threadId };
        const pending = yield* mail.send({ ...lost, fields }, manager.sendToThread);
        yield* mail.claim({ ...lost, revision: pending.revision });
        yield* mail.recover(() => Effect.void);
        yield* worker.drain();
        assert.equal((yield* mail.load(lost)).status, "failed");
        assert.equal(steered.length, 4);
      }).pipe(
        Effect.provide(
          ThreadManagementService.layer.pipe(
            Layer.provideMerge(layer),
            Layer.provideMerge(SqlitePersistence.layerMemory),
            Layer.provide(ServerSettings.layerTest()),
            Layer.provide(
              CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
            ),
          ),
        ),
      );
    }),
);

it.effect(
  "reopens an unclaimed Send when startup interrupts an idle thread before provider acceptance",
  () =>
    Effect.gen(function* () {
      const { layer, createThread, started } =
        yield* nextTurnSelectionHarness("mail-before-acceptance");
      yield* Effect.gen(function* () {
        const manager = yield* ThreadManagementService.ThreadManagementService;
        const mail = yield* manager.outboundMessages;
        const threadId = yield* createThread;
        const fields = { to: "b@example.org", subject: "Lunch", body: "Today?", attachmentIds: [] };
        const card = yield* mail.record({
          threadId,
          commandId: CommandId.make("mail-before-start"),
          chips: [],
          envelope: {
            from: "a@example.org",
            to: fields.to,
            cc: "",
            subject: fields.subject,
            body: fields.body,
            replyToMessageId: null,
            attachments: [],
          },
        });
        const ref = { threadId, ...card };
        const pending = yield* mail.send({ ...ref, fields }, manager.sendToThread);
        assert.isTrue(pending.status === "sending" && !pending.claimed);
        assert.isEmpty(started);
        const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService.pipe(
          Effect.provide(
            ProviderRuntimeRecovery.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  ServerSettings.layerTest(),
                  layerIdAllocator,
                  SqlitePersistence.layerMemory,
                ),
              ),
            ),
          ),
        );
        yield* mail.recover(() => Effect.die("No files exist before claim"));
        yield* recovery.reconcile("startup");
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        const recovered = yield* mail.load(ref);
        assert.equal(recovered.status, "failed");
        assert.equal(
          (yield* Effect.flip(mail.claim({ ...ref, revision: pending.revision }))).code,
          "conflict",
        );
        assert.equal(
          (yield* mail.edit({ ...ref, revision: recovered.revision, fields })).status,
          "draft",
        );
        assert.isEmpty(started);
      }).pipe(
        Effect.provide(
          ThreadManagementService.layer.pipe(
            Layer.provideMerge(layer),
            Layer.provide(ServerSettings.layerTest()),
            Layer.provide(
              CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
            ),
          ),
        ),
      );
    }),
);
