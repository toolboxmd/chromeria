import { assert, it } from "@effect/vitest";
import {
  CheckpointId,
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { agreementMessageText } from "@t3tools/contracts/consultation";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Statement from "effect/sql/Statement";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as Layer from "effect/Layer";

import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { Provider, Story, Thread } from "../../testkit/story/Story.ts";
import { projectionOf } from "../../testkit/story/ThreadCommands.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

const forkCases = (
  [
    ["codex", "interrupted"],
    ["claudeAgent", "failed"],
  ] as const
).map(([driverName, status]) => {
  const driver = ProviderDriverKind.make(driverName);
  const instanceId = ProviderInstanceId.make(driver);
  const modelSelection = { instanceId, model: "test-model" };
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    instanceId,
    driver,
    getCapabilities: () =>
      Effect.succeed(driver === "codex" ? CodexProviderCapabilities : ClaudeProviderCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: () => Effect.die("Execution is paused after dispatch for handoff inspection"),
  };
  const layer = ProviderReplayHarness.layerWithRegistry(
    { name: `fork-boundary-${driver}` },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { runEffectWorker: false },
  );

  return { driver, status, instanceId, modelSelection, adapter, layer };
});

it.effect("a persisted fork leaves PR watching with its parent until explicitly opted in", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const { instanceId, modelSelection } = forkCases[0]!;
    const sourceThreadId = ThreadId.make("fork-watch-source");
    const targetThreadId = ThreadId.make("fork-watch-target");
    const sourceRunId = RunId.make("fork-watch-source-run");
    const key = { host: "github.com", repository: "example/repo", number: 1 };
    const link = { url: "https://github.com/example/repo/pull/1", source: "agent" as const };

    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("fork-watch-create"),
      threadId: sourceThreadId,
      projectId: ProjectId.make("fork-watch-project"),
      title: "Watching source",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("fork-watch-source-run"),
          type: "run.created",
          threadId: sourceThreadId,
          runId: sourceRunId,
          occurredAt: now,
          payload: {
            id: sourceRunId,
            threadId: sourceThreadId,
            ordinal: 1,
            providerInstanceId: instanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("fork-watch-source-message"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: now,
            startedAt: now,
            completedAt: now,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
      ],
    });
    yield* orchestrator.dispatch({
      type: "thread.pull-request.watch",
      commandId: CommandId.make("fork-watch-parent-start"),
      threadId: sourceThreadId,
      ...key,
      watching: true,
      link,
    });
    const parentBefore = yield* orchestrator.getThreadShell(sourceThreadId);
    const parentWatch = parentBefore?.pullRequests?.[0]?.watch;
    assert.isDefined(parentWatch);
    assert.lengthOf(parentBefore?.pendingBackgroundTasks ?? [], 1);

    yield* orchestrator.dispatch({
      type: "thread.fork",
      commandId: CommandId.make("fork-watch-fork"),
      sourceThreadId,
      targetThreadId,
      sourcePoint: { type: "run", runId: sourceRunId },
      createdBy: "user",
      creationSource: "mcp",
    });
    const fork = yield* orchestrator.getThreadShell(targetThreadId);
    assert.isNotNull(fork);
    assert.deepEqual(fork.pullRequests, [
      {
        ...key,
        ...link,
        linkedAt: parentWatch.startedAt,
        snapshot: null,
        stack: null,
      },
    ]);
    assert.deepEqual(fork.pendingBackgroundTasks, []);
    assert.deepEqual(yield* orchestrator.getThreadShell(sourceThreadId), parentBefore);

    const stale = yield* orchestrator
      .dispatch({
        type: "thread.pull-request-watch.sync",
        commandId: CommandId.make("fork-watch-stale-sync"),
        threadId: targetThreadId,
        ...key,
        startedAt: parentWatch.startedAt,
        watch: parentWatch,
        wake: {
          messageId: MessageId.make("fork-watch-unwanted-wake"),
          text: "A check failed",
          notification: {
            source: { kind: "monitor" },
            outcome: "updated",
            summary: "A check failed",
          },
        },
      })
      .pipe(Effect.flip);
    assert.equal(stale._tag, "OrchestratorDispatchError");
    assert.deepEqual((yield* orchestrator.getThreadProjection(targetThreadId)).runs, []);

    yield* TestClock.adjust("1 second");
    yield* orchestrator.dispatch({
      type: "thread.pull-request.watch",
      commandId: CommandId.make("fork-watch-opt-in"),
      threadId: targetThreadId,
      ...key,
      watching: true,
      link,
    });
    const watchingFork = yield* orchestrator.getThreadShell(targetThreadId);
    assert.isDefined(watchingFork?.pullRequests?.[0]?.watch);
    assert.notEqual(watchingFork.pullRequests[0].watch.startedAt, parentWatch.startedAt);
    assert.lengthOf(watchingFork.pendingBackgroundTasks ?? [], 1);
    assert.deepEqual(yield* orchestrator.getThreadShell(sourceThreadId), parentBefore);

    yield* orchestrator.dispatch({
      type: "thread.pull-request.watch",
      commandId: CommandId.make("fork-watch-opt-out"),
      threadId: targetThreadId,
      ...key,
      watching: false,
    });
    const stoppedFork = yield* orchestrator.getThreadShell(targetThreadId);
    const [forkLink] = fork.pullRequests ?? [];
    assert.isDefined(forkLink);
    assert.deepEqual(stoppedFork?.pullRequests, [
      { ...forkLink, endedWatch: watchingFork.pullRequests[0].watch },
    ]);
    assert.deepEqual(stoppedFork?.pendingBackgroundTasks, []);
    assert.deepEqual(yield* orchestrator.getThreadShell(sourceThreadId), parentBefore);
  }).pipe(Effect.provide(forkCases[0]!.layer)),
);

it.effect(
  "persists a fresh bare home owner and preserves it through native fork chains and event replay",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const store = yield* EventStore.EventStoreV2;
      const now = yield* DateTime.now;
      const sourceId = ThreadId.make("bare-owner-source");
      const driver = ProviderDriverKind.make("codex");
      const instanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId, model: "test-model" };
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("bare-owner-create"),
        threadId: sourceId,
        projectId: ProjectId.make("bare-owner-project"),
        title: "Bare owner",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        bare: { additions: [], nativeHomeOwnerThreadId: ThreadId.make("caller-cannot-choose") },
        createdBy: "user",
        creationSource: "web",
      });
      let parentId = sourceId;
      for (const targetId of [
        ThreadId.make("bare-owner-first-fork"),
        ThreadId.make("bare-owner-second-fork"),
      ]) {
        const providerThreadId = ProviderThreadId.make(`native:${parentId}`);
        const runId = RunId.make(`run:${parentId}`);
        yield* sink.write({
          events: [
            {
              id: EventId.make(`provider:${parentId}`),
              type: "provider-thread.updated",
              threadId: parentId,
              occurredAt: now,
              payload: {
                id: providerThreadId,
                driver,
                providerInstanceId: instanceId,
                providerSessionId: null,
                appThreadId: parentId,
                ownerNodeId: null,
                nativeThreadRef: { driver, nativeId: `native:${parentId}`, strength: "strong" },
                nativeConversationHeadRef: null,
                status: "idle",
                firstRunOrdinal: 1,
                lastRunOrdinal: 1,
                handoffIds: [],
                forkedFrom: null,
                createdAt: now,
                updatedAt: now,
              },
            },
            {
              id: EventId.make(`run:${parentId}`),
              type: "run.created",
              threadId: parentId,
              runId,
              occurredAt: now,
              payload: {
                id: runId,
                threadId: parentId,
                ordinal: 1,
                providerInstanceId: instanceId,
                modelSelection,
                providerThreadId,
                userMessageId: MessageId.make(`input:${parentId}`),
                rootNodeId: null,
                activeAttemptId: null,
                status: "completed",
                requestedAt: now,
                startedAt: now,
                completedAt: now,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
          ],
        });
        yield* orchestrator.dispatch({
          type: "thread.fork",
          commandId: CommandId.make(`fork:${targetId}`),
          sourceThreadId: parentId,
          targetThreadId: targetId,
          sourcePoint: { type: "run", runId },
          createdBy: "user",
          creationSource: "web",
        });
        const projection = yield* orchestrator.getThreadProjection(targetId);
        assert.equal(projection.thread.bare?.nativeHomeOwnerThreadId, sourceId);
        parentId = targetId;
      }
      const events = yield* store.read().pipe(Stream.runCollect);
      yield* Effect.gen(function* () {
        const recovered = yield* ProjectionStore.ProjectionStoreV2;
        for (const row of events) yield* recovered.apply(row.event);
        for (const id of [sourceId, ThreadId.make("bare-owner-first-fork"), parentId]) {
          const thread = yield* recovered.getThread(id);
          assert.equal(thread.bare?.nativeHomeOwnerThreadId, sourceId);
          const policy = yield* (yield* RuntimePolicy.RuntimePolicyV2).resolve({
            thread,
            modelSelection,
          });
          assert.equal(policy.bare?.nativeHomeOwnerThreadId, sourceId);
        }
      }).pipe(Effect.provide(Layer.merge(ProjectionStore.layerMemory, RuntimePolicy.layer)));
    }).pipe(
      Effect.provide(
        Layer.merge(
          ProviderReplayHarness.layerWithRegistry(
            { name: "bare-owner-fork" },
            ProviderAdapterRegistry.layerFromAdapters([
              {
                instanceId: ProviderInstanceId.make("codex"),
                driver: ProviderDriverKind.make("codex"),
                getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
                planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
                openSession: () => Effect.die("Native execution is covered by adapter replay"),
              },
            ]),
            { databaseLayer: SqlitePersistence.layerMemory, runEffectWorker: false },
          ),
          EventStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
        ),
      ),
    ),
);

it.effect.each(forkCases)(
  "bounds $driver context when continuing a fork of a $status run",
  ({ driver, status, instanceId, modelSelection, layer }) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const now = yield* DateTime.now;
      const sourceThreadId = ThreadId.make("fork-boundary-source");
      const targetThreadId = ThreadId.make("fork-boundary-target");
      const providerThreadId = ProviderThreadId.make("fork-boundary-native-thread");
      const sourceRunId = RunId.make("fork-boundary-source-run");
      const attemptId = RunAttemptId.make("interrupted-source-attempt");
      const providerTurnId = ProviderTurnId.make("interrupted-source-turn");
      const rootNodeId = NodeId.make("interrupted-source-root");
      const grandparentThreadId = ThreadId.make("fork-boundary-grandparent");
      const grandparentRunId = RunId.make("fork-boundary-grandparent-run");

      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-grandparent"),
        threadId: grandparentThreadId,
        projectId: ProjectId.make("fork-boundary-project"),
        title: "Fork boundary grandparent",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* writeParentRun({
        threadId: grandparentThreadId,
        runId: RunId.make("fork-boundary-grandparent-rolled-back-run"),
        ordinal: 1,
        status: "rolled_back",
        text: "ROLLED_BACK_MARKER",
      });
      yield* writeParentRun({
        threadId: grandparentThreadId,
        runId: grandparentRunId,
        ordinal: 2,
        status: "completed",
        text: "GRANDPARENT_MARKER",
      });
      yield* orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("fork-grandparent"),
        sourceThreadId: grandparentThreadId,
        targetThreadId: sourceThreadId,
        sourcePoint: { type: "run", runId: grandparentRunId },
        createdBy: "user",
        creationSource: "web",
      });
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("source-provider-thread"),
            type: "provider-thread.updated",
            threadId: sourceThreadId,
            occurredAt: now,
            payload: {
              id: providerThreadId,
              driver,
              providerInstanceId: instanceId,
              providerSessionId: null,
              appThreadId: sourceThreadId,
              ownerNodeId: null,
              nativeThreadRef: { driver, nativeId: "native-source", strength: "strong" },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: 2,
              lastRunOrdinal: 3,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            },
          },
        ],
      });
      if (status === "interrupted") {
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("source-attempt"),
              type: "run-attempt.created",
              threadId: sourceThreadId,
              runId: sourceRunId,
              occurredAt: now,
              payload: {
                id: attemptId,
                runId: sourceRunId,
                attemptOrdinal: 1,
                rootNodeId,
                providerInstanceId: instanceId,
                providerThreadId,
                providerTurnId,
                reason: "initial",
                status,
                startedAt: now,
                completedAt: now,
              },
            },
            {
              id: EventId.make("source-provider-turn"),
              type: "provider-turn.updated",
              threadId: sourceThreadId,
              occurredAt: now,
              payload: {
                id: providerTurnId,
                providerThreadId,
                nodeId: rootNodeId,
                runAttemptId: attemptId,
                nativeTurnRef: { driver, nativeId: "turn:synthetic", strength: "weak" },
                ordinal: 1,
                status,
                startedAt: now,
                completedAt: now,
              },
            },
          ],
        });
      }
      yield* writeParentRun({
        threadId: sourceThreadId,
        runId: RunId.make("fork-boundary-source-rolled-back-run"),
        ordinal: 1,
        status: "rolled_back",
        text: "SOURCE_ROLLED_BACK_MARKER",
      });
      for (const ordinal of [2, 3]) {
        const runId = ordinal === 2 ? sourceRunId : RunId.make("later-run");
        const messageId = MessageId.make(`source-message-${ordinal}`);
        yield* eventSink.write({
          events: [
            {
              id: EventId.make(`run-${ordinal}`),
              type: "run.created",
              threadId: sourceThreadId,
              runId,
              occurredAt: now,
              payload: {
                id: runId,
                threadId: sourceThreadId,
                ordinal,
                providerInstanceId: instanceId,
                modelSelection,
                providerThreadId,
                userMessageId: messageId,
                rootNodeId: null,
                activeAttemptId: ordinal === 2 && status === "interrupted" ? attemptId : null,
                status: ordinal === 2 ? status : "completed",
                queuePosition: null,
                requestedAt: now,
                startedAt: now,
                completedAt: now,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
            {
              id: EventId.make(`item-${ordinal}`),
              type: "turn-item.updated",
              threadId: sourceThreadId,
              runId,
              occurredAt: now,
              payload: {
                id: TurnItemId.make(`item-${ordinal}`),
                threadId: sourceThreadId,
                runId,
                nodeId: null,
                providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal,
                status: "completed",
                title: null,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                type: "user_message",
                createdBy: "user",
                creationSource: "web",
                inputIntent: "turn_start",
                messageId,
                text: ordinal === 2 ? "INCLUDED_SOURCE_MARKER" : "EXCLUDED_LATER_MARKER",
                attachments: [],
              },
            },
          ],
        });
      }
      yield* orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("fork-source"),
        sourceThreadId,
        targetThreadId,
        sourcePoint: { type: "run", runId: sourceRunId },
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("continue-fork"),
        threadId: targetThreadId,
        messageId: MessageId.make("continue-fork"),
        text: "Continue from the selected source run",
        attachments: [],
        modelSelection,
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const target = yield* orchestrator.getThreadProjection(targetThreadId);
      assert.equal(target.contextTransfers[0]?.resolution?.strategy, "portable_context");
      assert.lengthOf(target.contextHandoffs, 1);
      const handoff = target.contextHandoffs[0]!;
      const history = handoff.history?.messages.map((message) => message.text).join("\n") ?? "";
      assert.include(`${handoff.summaryText}\n${history}`, "GRANDPARENT_MARKER");
      assert.notInclude(`${handoff.summaryText}\n${history}`, "SOURCE_ROLLED_BACK_MARKER");
      assert.notInclude(`${handoff.summaryText}\n${history}`, "ROLLED_BACK_MARKER");
      assert.include(`${handoff.summaryText}\n${history}`, "INCLUDED_SOURCE_MARKER");
      assert.notInclude(`${handoff.summaryText}\n${history}`, "EXCLUDED_LATER_MARKER");
      assert.isNull(target.providerThreads[0]?.forkedFrom);
    }).pipe(Effect.provide(layer)),
);

const writeParentRun = (input: {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly ordinal: number;
  /** Preparing, failed, and interrupted runs asked for a new worktree. */
  readonly status:
    | "preparing"
    | "running"
    | "queued"
    | "completed"
    | "rolled_back"
    | "failed"
    | "interrupted";
  readonly text: string;
  /** A checkpointed run on a native provider thread, which `latest_stable` forks start from. */
  readonly stable?: boolean;
}) =>
  Effect.gen(function* () {
    const eventSink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const { driver, instanceId, modelSelection } = forkCases[0]!;
    const messageId = MessageId.make(`${input.runId}:message`);
    const providerThreadId = input.stable
      ? ProviderThreadId.make(`${input.runId}:provider-thread`)
      : null;
    const setupUnfinished =
      input.status === "preparing" || input.status === "failed" || input.status === "interrupted";
    yield* eventSink.write({
      events: [
        ...(providerThreadId === null
          ? []
          : [
              {
                id: EventId.make(`${input.runId}:provider-thread`),
                type: "provider-thread.updated" as const,
                threadId: input.threadId,
                occurredAt: now,
                payload: {
                  id: providerThreadId,
                  driver,
                  providerInstanceId: instanceId,
                  providerSessionId: null,
                  appThreadId: input.threadId,
                  ownerNodeId: null,
                  nativeThreadRef: {
                    driver,
                    nativeId: `${input.runId}:native`,
                    strength: "strong" as const,
                  },
                  nativeConversationHeadRef: null,
                  status: "idle" as const,
                  firstRunOrdinal: input.ordinal,
                  lastRunOrdinal: input.ordinal,
                  handoffIds: [],
                  forkedFrom: null,
                  createdAt: now,
                  updatedAt: now,
                },
              },
            ]),
        {
          id: EventId.make(`${input.runId}:created`),
          type: "run.created",
          threadId: input.threadId,
          runId: input.runId,
          occurredAt: now,
          payload: {
            id: input.runId,
            threadId: input.threadId,
            ordinal: input.ordinal,
            providerInstanceId: instanceId,
            modelSelection,
            providerThreadId,
            userMessageId: messageId,
            rootNodeId: null,
            activeAttemptId: null,
            status: input.status,
            queuePosition: null,
            requestedAt: now,
            startedAt: setupUnfinished ? null : now,
            completedAt:
              input.status === "preparing" ||
              input.status === "running" ||
              input.status === "queued"
                ? null
                : now,
            checkpointId: input.stable ? CheckpointId.make(`${input.runId}:checkpoint`) : null,
            contextHandoffId: null,
            ...(setupUnfinished
              ? { workspacePreparation: { type: "worktree" as const, baseRef: "main" } }
              : {}),
          },
        },
        {
          id: EventId.make(`${input.runId}:item`),
          type: "turn-item.updated",
          threadId: input.threadId,
          runId: input.runId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make(`${input.runId}:item`),
            threadId: input.threadId,
            runId: input.runId,
            nodeId: null,
            providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: input.ordinal * 100,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "user_message",
            createdBy: "user",
            creationSource: "web",
            inputIntent: "turn_start",
            messageId,
            text: input.text,
            attachments: [],
          },
        },
      ],
    });
  });

/** Marks `threadId` as imported from V1 and gives it one runless imported user message. */
const writeImportedHistory = (threadId: ThreadId, text: string) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const { thread } = yield* orchestrator.getThreadProjection(threadId);
    yield* eventSink.write({
      events: [
        {
          id: EventId.make(`${threadId}:imported`),
          type: "thread.metadata-updated",
          threadId,
          occurredAt: now,
          payload: { ...thread, historyOrigin: "v1_import" },
        },
        {
          id: EventId.make(`${threadId}:imported-item`),
          type: "turn-item.updated",
          threadId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make(`${threadId}:imported-item`),
            threadId,
            runId: null,
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "user_message",
            createdBy: "user",
            creationSource: "web",
            inputIntent: "turn_start",
            messageId: MessageId.make(`${threadId}:imported-message`),
            text,
            attachments: [],
          },
        },
      ],
    });
  });

const createParent = (threadId: ThreadId) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`${threadId}:create`),
      threadId,
      projectId: ProjectId.make("side-chat-project"),
      title: "Side chat parent",
      modelSelection: forkCases[0]!.modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
  });

const forkSideChat = (commandId: string, sourceThreadId: ThreadId, targetThreadId: ThreadId) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    return yield* orchestrator.dispatch({
      type: "thread.fork",
      commandId: CommandId.make(commandId),
      sourceThreadId,
      targetThreadId,
      sourcePoint: { type: "latest_stable" },
      sideChat: true,
      createdBy: "user",
      creationSource: "web",
    });
  });

const askSideChat = (
  threadId: ThreadId,
  commandId: string,
  modelSelection?: (typeof forkCases)[number]["modelSelection"],
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(commandId),
      threadId,
      messageId: MessageId.make(commandId),
      text: "What is the main thread doing?",
      attachments: [],
      ...(modelSelection === undefined ? {} : { modelSelection }),
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
  });

it.effect("a side chat of an idle parent still starts with the framing note", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const parentId = ThreadId.make("side-chat-idle-parent");
    const sideChatId = ThreadId.make("side-chat-idle-child");
    yield* createParent(parentId);
    yield* writeParentRun({
      threadId: parentId,
      runId: RunId.make("side-chat-idle-parent-run"),
      ordinal: 1,
      status: "completed",
      text: "Parent work",
      stable: true,
    });

    const reads: Array<string> = [];
    const recordReads: Statement.Transformer = (statement) => {
      const [query] = statement.compile();
      if (/^\s*SELECT/i.test(query)) reads.push(query);
      return Effect.succeed(statement);
    };
    yield* forkSideChat("side-chat-idle-fork", parentId, sideChatId).pipe(
      Effect.provideService(Statement.CurrentTransformer, recordReads),
    );
    assert.isEmpty(
      reads.filter(
        (query) =>
          query.includes("FROM orchestration_v2_projection_checkpoints") ||
          query.includes("FROM orchestration_v2_projection_context_transfers"),
      ),
    );
    assert.equal(
      (yield* orchestrator.getThreadProjection(sideChatId)).thread.runtimeMode,
      "full-access",
    );
    yield* orchestrator.dispatch({
      type: "thread.runtime-mode.set",
      commandId: CommandId.make("side-chat-parent-mode-change"),
      threadId: parentId,
      runtimeMode: "approval-required",
    });
    assert.equal(
      (yield* orchestrator.getThreadProjection(sideChatId)).thread.runtimeMode,
      "full-access",
    );
    yield* orchestrator.dispatch({
      type: "thread.runtime-mode.set",
      commandId: CommandId.make("side-chat-child-mode-change"),
      threadId: sideChatId,
      runtimeMode: "auto",
    });
    yield* askSideChat(sideChatId, "side-chat-idle-first-message", {
      ...forkCases[0]!.modelSelection,
      model: "side-chat-model",
    });

    const started = yield* orchestrator.getThreadProjection(sideChatId);
    assert.equal(started.thread.runtimeMode, "auto");
    assert.equal(
      (yield* orchestrator.getThreadProjection(parentId)).thread.runtimeMode,
      "approval-required",
    );
    assert.isNotNull(started.providerThreads[0]?.forkedFrom);
    // The side chat does not show the parent's run, so it is no baseline.
    assert.isFalse(
      started.turnItems.some((item) => item.type === "user_message" && item.modelSwitch),
    );
    assert.lengthOf(started.contextHandoffs, 1);
    const [handoff] = started.contextHandoffs;
    assert.isTrue(
      handoff!.summaryText.startsWith("You are in a side chat beside the main thread."),
    );
    assert.notInclude(handoff!.summaryText, "Main thread activity");
  }).pipe(Effect.provide(forkCases[0]!.layer)),
);

const openConsultation = (input: {
  readonly commandId: string;
  readonly consultedThreadId: ThreadId;
  readonly sideChatId: ThreadId;
  readonly openerThreadId: ThreadId;
  readonly text?: string;
  readonly openerNodeId?: NodeId;
}) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const openerRun = (yield* orchestrator.getThreadProjection(input.openerThreadId)).runs.at(-1)!;
    return yield* orchestrator.dispatch({
      type: "thread.fork",
      commandId: CommandId.make(input.commandId),
      sourceThreadId: input.consultedThreadId,
      targetThreadId: input.sideChatId,
      sourcePoint: { type: "latest_stable" },
      sideChat: true,
      title: "Consultation from Opener",
      initialMessage: {
        messageId: MessageId.make(`${input.commandId}:message`),
        text: input.text ?? "Which token names are final?",
        openerThreadId: input.openerThreadId,
        openerRunId: openerRun.id,
        openerNodeId: input.openerNodeId ?? openerRun.rootNodeId!,
      },
      createdBy: "agent",
      creationSource: "mcp",
    });
  });

it.effect("a consultation commits with its opener, first run and the opener's line", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const consultedId = ThreadId.make("consult-consulted");
    const openerId = ThreadId.make("consult-opener");
    const sideChatId = ThreadId.make("consult-side-chat");
    yield* createParent(consultedId);
    yield* writeParentRun({
      threadId: consultedId,
      runId: RunId.make("consult-consulted-run"),
      ordinal: 1,
      status: "completed",
      text: "Consulted work",
      stable: true,
    });
    yield* createParent(openerId);
    yield* askSideChat(openerId, "consult-opener-work");
    const consultedBefore = yield* orchestrator.getThreadProjection(consultedId);
    const open = openConsultation({
      commandId: "consult-open",
      consultedThreadId: consultedId,
      sideChatId,
      openerThreadId: openerId,
    });

    const first = yield* open;
    const sideChat = yield* orchestrator.getThreadProjection(sideChatId);
    assert.deepEqual(sideChat.thread.lineage.consultation, { openerThreadId: openerId });
    assert.equal(sideChat.thread.lineage.parentThreadId, consultedId);
    assert.isTrue(sideChat.thread.lineage.sideChat);
    assert.lengthOf(sideChat.runs, 1);
    assert.lengthOf(sideChat.messages, 1);
    assert.equal(sideChat.messages[0]!.senderThreadId, openerId);
    assert.isTrue(sideChat.messages[0]!.context?.consultation);
    assert.lengthOf(sideChat.contextHandoffs, 1);
    assert.include(sideChat.contextHandoffs[0]!.summaryText, JSON.stringify(openerId));
    assert.include(sideChat.contextHandoffs[0]!.summaryText, "Edit no files");
    const lines = (yield* orchestrator.getThreadProjection(openerId)).turnItems.filter(
      (item) => item.type === "thread_created",
    );
    assert.lengthOf(lines, 1);
    assert.deepInclude(lines[0], {
      targetThreadId: sideChatId,
      targetRunId: sideChat.runs[0]!.id,
      title: "Side chat parent",
      consultation: { threadId: consultedId },
    });
    // The consulted thread's own conversation is untouched.
    const consultedAfter = yield* orchestrator.getThreadProjection(consultedId);
    assert.deepEqual(consultedAfter.messages, consultedBefore.messages);
    assert.deepEqual(consultedAfter.runs, consultedBefore.runs);
    assert.deepEqual(consultedAfter.turnItems, consultedBefore.turnItems);

    // A retry returns the first receipt and adds nothing.
    assert.equal((yield* open).sequence, first.sequence);
    assert.lengthOf((yield* orchestrator.getThreadProjection(sideChatId)).messages, 1);
    assert.lengthOf(
      (yield* orchestrator.getThreadProjection(openerId)).turnItems.filter(
        (item) => item.type === "thread_created",
      ),
      1,
    );

    // The user's own message there carries no consultation instruction, even if it claims one.
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("consult-user-turn"),
      threadId: sideChatId,
      messageId: MessageId.make("consult-user-turn"),
      text: "Also mind the dark theme.",
      attachments: [],
      context: { version: 1, records: [], consultation: true },
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("consult-second-round"),
      threadId: sideChatId,
      messageId: MessageId.make("consult-second-round"),
      text: "And the spacing scale?",
      attachments: [],
      senderThreadId: openerId,
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "mcp",
    });
    const talking = yield* orchestrator.getThreadProjection(sideChatId);
    assert.deepEqual(
      Object.fromEntries(
        talking.messages.map((message) => [message.id, message.context?.consultation === true]),
      ),
      { "consult-open:message": true, "consult-user-turn": false, "consult-second-round": true },
    );
    const shell = yield* orchestrator.getThreadShell(sideChatId);
    assert.equal(shell?.consultationMessageCount, 3);
    // The stored shell and the one built in memory count alike.
    assert.equal(ProjectionStore.threadShellFromProjection(talking).consultationMessageCount, 3);
    assert.isUndefined((yield* orchestrator.getThreadShell(consultedId))?.consultationMessageCount);
  }).pipe(Effect.provide(forkCases[0]!.layer)),
);

it.effect("a consultation that cannot open whole stores nothing", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const consultedId = ThreadId.make("consult-atomic-consulted");
    const openerId = ThreadId.make("consult-atomic-opener");
    yield* createParent(consultedId);
    yield* writeParentRun({
      threadId: consultedId,
      runId: RunId.make("consult-atomic-run"),
      ordinal: 1,
      status: "completed",
      text: "Consulted work",
      stable: true,
    });
    yield* createParent(openerId);
    yield* askSideChat(openerId, "consult-atomic-work");
    const openerBefore = yield* orchestrator.getThreadProjection(openerId);
    for (const [name, broken] of [
      ["too-long", { text: "a".repeat(1_100_000) }],
      ["no-line", { openerNodeId: NodeId.make("consult-atomic-missing-node") }],
    ] as const) {
      const sideChatId = ThreadId.make(`consult-atomic-${name}`);
      yield* openConsultation({
        commandId: `consult-atomic-open-${name}`,
        consultedThreadId: consultedId,
        sideChatId,
        openerThreadId: openerId,
        ...broken,
      }).pipe(Effect.flip);
      assert.isNull(yield* orchestrator.getThreadShell(sideChatId), name);
      assert.deepEqual(
        (yield* orchestrator.getThreadProjection(openerId)).turnItems,
        openerBefore.turnItems,
        name,
      );
    }
  }).pipe(Effect.provide(forkCases[0]!.layer)),
);

it.effect("a side chat waits for the parent's new worktree, also after its setup ended", () =>
  Effect.gen(function* () {
    for (const status of ["preparing", "failed", "interrupted"] as const) {
      const parentId = ThreadId.make(`side-chat-worktree-parent-${status}`);
      yield* createParent(parentId);
      yield* writeParentRun({
        threadId: parentId,
        runId: RunId.make(`side-chat-worktree-parent-run-${status}`),
        ordinal: 1,
        status,
        text: "Parent work",
      });

      const rejected = yield* forkSideChat(
        `side-chat-worktree-fork-${status}`,
        parentId,
        ThreadId.make(`side-chat-worktree-child-${status}`),
      ).pipe(Effect.flip);
      assert.include(String(rejected.cause), "has no worktree yet", status);
    }
  }).pipe(Effect.provide(forkCases[0]!.layer)),
);

it.effect("closing a side chat deletes it only while unused; a deleted parent takes no more", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const parentId = ThreadId.make("side-chat-close-parent");
    const unused = ThreadId.make("side-chat-close-unused");
    const used = ThreadId.make("side-chat-close-used");
    yield* createParent(parentId);
    yield* writeParentRun({
      threadId: parentId,
      runId: RunId.make("side-chat-close-parent-run"),
      ordinal: 1,
      status: "completed",
      text: "Parent work",
      stable: true,
    });
    yield* forkSideChat("side-chat-close-fork-unused", parentId, unused);
    yield* forkSideChat("side-chat-close-fork-used", parentId, used);
    yield* askSideChat(used, "side-chat-close-used-message");
    const close = (threadId: ThreadId) =>
      orchestrator.dispatch({
        type: "thread.delete",
        commandId: CommandId.make(`side-chat-close:${threadId}`),
        threadId,
        onlyIfUnused: true,
      });

    yield* close(unused);
    yield* close(used);
    assert.isNotNull((yield* orchestrator.getThreadProjection(unused)).thread.deletedAt);
    assert.isNull((yield* orchestrator.getThreadProjection(used)).thread.deletedAt);

    yield* orchestrator.dispatch({
      type: "thread.delete",
      commandId: CommandId.make("side-chat-close-delete-parent"),
      threadId: parentId,
    });
    assert.isNotNull((yield* orchestrator.getThreadProjection(used)).thread.deletedAt);
    const orphan = yield* forkSideChat(
      "side-chat-close-orphan",
      parentId,
      ThreadId.make("side-chat-close-orphan"),
    ).pipe(Effect.flip);
    assert.include(String(orphan.cause), "was deleted");
  }).pipe(Effect.provide(forkCases[0]!.layer)),
);

it.effect(
  "archiving a parent stops and archives its side chats; unarchiving brings them back",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const { driver, instanceId } = forkCases[0]!;
      const parentId = ThreadId.make("side-chat-archive-parent");
      const busy = ThreadId.make("side-chat-archive-busy");
      const archivedFirst = ThreadId.make("side-chat-archive-archived-first");
      const delegating = ThreadId.make("side-chat-archive-delegating");
      yield* createParent(parentId);
      yield* writeParentRun({
        threadId: parentId,
        runId: RunId.make("side-chat-archive-parent-run"),
        ordinal: 1,
        status: "completed",
        text: "Parent work",
        stable: true,
      });
      yield* forkSideChat("side-chat-archive-fork-busy", parentId, busy);
      yield* forkSideChat("side-chat-archive-fork-archived-first", parentId, archivedFirst);
      yield* forkSideChat("side-chat-archive-fork-delegating", parentId, delegating);
      const runningRunId = RunId.make("side-chat-archive-busy-running");
      const queuedRunId = RunId.make("side-chat-archive-busy-queued");
      yield* writeParentRun({
        threadId: busy,
        runId: runningRunId,
        ordinal: 1,
        status: "running",
        text: "Run a long command",
      });
      yield* writeParentRun({
        threadId: busy,
        runId: queuedRunId,
        ordinal: 2,
        status: "queued",
        text: "Then this",
      });
      const now = yield* DateTime.now;
      for (const threadId of [parentId, busy]) {
        yield* eventSink.write({
          events: [
            {
              id: EventId.make(`${threadId}:session`),
              type: "provider-session.attached",
              threadId,
              driver,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: {
                id: ProviderSessionId.make(`${threadId}:session`),
                driver,
                providerInstanceId: instanceId,
                status: "running",
                cwd: "/workspace",
                model: "test-model",
                capabilities: CodexProviderCapabilities,
                createdAt: now,
                updatedAt: now,
                lastError: null,
              },
            },
          ],
        });
      }
      const delegatingRunId = RunId.make("side-chat-archive-delegating-run");
      yield* writeParentRun({
        threadId: delegating,
        runId: delegatingRunId,
        ordinal: 1,
        status: "completed",
        text: "Delegate a review",
      });
      const taskId = NodeId.make("side-chat-archive-delegated-task");
      yield* eventSink.write({
        events: [
          {
            id: EventId.make(`${taskId}:running`),
            type: "subagent.updated",
            threadId: delegating,
            occurredAt: now,
            payload: {
              id: taskId,
              threadId: delegating,
              runId: delegatingRunId,
              parentNodeId: NodeId.make("side-chat-archive-delegating-node"),
              origin: "app_owned",
              createdBy: "agent",
              driver,
              providerInstanceId: instanceId,
              providerThreadId: null,
              childThreadId: ThreadId.make("side-chat-archive-delegated-child"),
              nativeTaskRef: null,
              prompt: "Review the changes",
              title: null,
              model: null,
              status: "running",
              result: null,
              startedAt: now,
              completedAt: null,
              updatedAt: now,
            },
          },
        ],
      });
      const archive = (commandId: string, threadId: ThreadId) =>
        orchestrator.dispatch({
          type: "thread.archive",
          commandId: CommandId.make(commandId),
          threadId,
        });
      const archivedAt = (threadId: ThreadId) =>
        orchestrator
          .getThreadProjection(threadId)
          .pipe(Effect.map(({ thread }) => thread.archivedAt));

      // Archiving a side chat on its own leaves its parent alone.
      yield* archive("side-chat-archive-only-child", archivedFirst);
      const childArchivedAt = yield* archivedAt(archivedFirst);
      assert.isNotNull(childArchivedAt);
      assert.isNull(yield* archivedAt(parentId));
      yield* TestClock.adjust("1 second");

      yield* archive("side-chat-archive-parent", parentId);
      assert.isNotNull(yield* archivedAt(parentId));
      const archivedBusy = yield* orchestrator.getThreadProjection(busy);
      assert.isNotNull(archivedBusy.thread.archivedAt);
      assert.equal(archivedBusy.runs.find((run) => run.id === queuedRunId)?.status, "cancelled");
      assert.isEmpty(archivedBusy.providerSessions);
      assert.deepEqual(yield* archivedAt(archivedFirst), childArchivedAt);
      // Archive refuses a thread still waiting on delegated tasks, so the cascade leaves it active.
      assert.isNull(yield* archivedAt(delegating));

      yield* orchestrator.dispatch({
        type: "thread.unarchive",
        commandId: CommandId.make("side-chat-archive-unarchive-parent"),
        threadId: parentId,
      });
      assert.isNull(yield* archivedAt(parentId));
      assert.isNull(yield* archivedAt(busy));
      assert.deepEqual(yield* archivedAt(archivedFirst), childArchivedAt);
    }).pipe(Effect.provide(forkCases[0]!.layer)),
);

it.effect("a side chat opened during the parent's first turn starts from a digest", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const grandparentId = ThreadId.make("side-chat-busy-grandparent");
    const grandparentRunId = RunId.make("side-chat-busy-grandparent-run");
    const parentId = ThreadId.make("side-chat-busy-parent");
    const sideChatId = ThreadId.make("side-chat-busy-child");
    yield* createParent(grandparentId);
    yield* writeParentRun({
      threadId: grandparentId,
      runId: grandparentRunId,
      ordinal: 1,
      status: "completed",
      text: "GRANDPARENT_MARKER",
      stable: true,
    });
    yield* orchestrator.dispatch({
      type: "thread.fork",
      commandId: CommandId.make("side-chat-busy-parent-fork"),
      sourceThreadId: grandparentId,
      targetThreadId: parentId,
      sourcePoint: { type: "run", runId: grandparentRunId },
      createdBy: "user",
      creationSource: "web",
    });
    yield* writeImportedHistory(parentId, "PARENT_IMPORTED_MARKER");
    yield* writeParentRun({
      threadId: parentId,
      runId: RunId.make("side-chat-rewound-parent-run"),
      ordinal: 1,
      status: "rolled_back",
      text: "PARENT_ROLLED_BACK_MARKER",
    });
    yield* writeParentRun({
      threadId: parentId,
      runId: RunId.make("side-chat-busy-parent-run"),
      ordinal: 2,
      status: "running",
      text: "PARENT_RUNNING_MARKER",
    });
    yield* writeParentRun({
      threadId: parentId,
      runId: RunId.make("side-chat-queued-parent-run"),
      ordinal: 3,
      status: "queued",
      text: "PARENT_QUEUED_MARKER",
    });
    const fork = (commandId: string, sourceThreadId: ThreadId, targetThreadId: ThreadId) =>
      orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make(commandId),
        sourceThreadId,
        targetThreadId,
        sourcePoint: { type: "latest_stable" },
        sideChat: true,
        createdBy: "user",
        creationSource: "web",
      });

    yield* fork("side-chat-busy-fork", parentId, sideChatId);
    const created = yield* orchestrator.getThreadProjection(sideChatId);
    assert.isTrue(created.thread.lineage.sideChat);
    assert.equal(created.thread.runtimeMode, "full-access");
    assert.isNull(created.thread.forkedFrom);
    assert.deepEqual(created.contextTransfers[0]?.sourcePoint, { threadId: parentId });

    const nested = yield* fork(
      "side-chat-busy-nested",
      sideChatId,
      ThreadId.make("side-chat-busy-nested"),
    ).pipe(Effect.flip);
    assert.equal(nested._tag, "OrchestratorDispatchError");
    // Either would take the side chat's lock before the parent's, against the delete cascade.
    const ontoParent = yield* fork("side-chat-busy-onto-parent", sideChatId, parentId).pipe(
      Effect.flip,
    );
    assert.equal(ontoParent._tag, "OrchestratorThreadAlreadyExistsError");
    const ontoExisting = yield* fork("side-chat-busy-onto-existing", parentId, sideChatId).pipe(
      Effect.flip,
    );
    assert.equal(ontoExisting._tag, "OrchestratorThreadAlreadyExistsError");
    const plainOntoExisting = yield* orchestrator
      .dispatch({
        type: "thread.fork",
        commandId: CommandId.make("side-chat-busy-plain-onto-existing"),
        sourceThreadId: parentId,
        targetThreadId: sideChatId,
        sourcePoint: { type: "latest_stable" },
        createdBy: "user",
        creationSource: "web",
      })
      .pipe(Effect.flip);
    assert.equal(plainOntoExisting._tag, "OrchestratorThreadAlreadyExistsError");
    const busyMergeBack = yield* orchestrator
      .dispatch({
        type: "thread.merge_back",
        commandId: CommandId.make("side-chat-busy-merge-back"),
        sourceThreadId: sideChatId,
        targetThreadId: parentId,
        sourcePoint: { type: "latest_stable" },
        createdBy: "user",
        creationSource: "web",
      })
      .pipe(Effect.flip);
    assert.include(String(busyMergeBack.cause), "active work");

    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("side-chat-busy-first-message"),
      threadId: sideChatId,
      messageId: MessageId.make("side-chat-busy-first-message"),
      text: "What is the main thread doing?",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    const started = yield* orchestrator.getThreadProjection(sideChatId);
    const [handoff] = started.contextHandoffs;
    assert.lengthOf(started.contextHandoffs, 1);
    assert.deepEqual(started.contextTransfers[0]?.resolution, {
      strategy: "portable_context",
      contextHandoffId: handoff!.id,
    });
    assert.include(handoff!.summaryText, "You are in a side chat beside the main thread.");
    // Inherited rows come first, so the cap truncates them first.
    assert.isAbove(
      handoff!.summaryText.indexOf("- User: PARENT_IMPORTED_MARKER"),
      handoff!.summaryText.indexOf("- User: GRANDPARENT_MARKER"),
    );
    assert.include(handoff!.summaryText, "- User: GRANDPARENT_MARKER");
    assert.notInclude(handoff!.summaryText, "PARENT_ROLLED_BACK_MARKER");
    assert.notInclude(handoff!.summaryText, "PARENT_QUEUED_MARKER");
    assert.include(handoff!.summaryText, "- User: PARENT_IMPORTED_MARKER");
    assert.include(handoff!.summaryText, "- User: PARENT_RUNNING_MARKER");
    assert.include(handoff!.summaryText, `t3_thread_read on thread ${parentId}`);
    assert.equal(
      started.messages.find((message) => message.role === "user")?.text,
      "What is the main thread doing?",
    );

    yield* orchestrator.dispatch({
      type: "thread.delete",
      commandId: CommandId.make("side-chat-busy-delete-parent"),
      threadId: parentId,
    });
    assert.isNotNull((yield* orchestrator.getThreadProjection(sideChatId)).thread.deletedAt);
  }).pipe(Effect.provide(forkCases[0]!.layer)),
);

it.effect("merge-back rejects a second fork's context until the first is consumed", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const parentId = ThreadId.make("merge-back-guard-parent");
    const parentRunId = RunId.make("merge-back-guard-parent-run");
    yield* createParent(parentId);
    yield* writeParentRun({
      threadId: parentId,
      runId: parentRunId,
      ordinal: 1,
      status: "completed",
      text: "Parent work",
    });
    const forkAndRun = (name: string) =>
      Effect.gen(function* () {
        const threadId = ThreadId.make(`merge-back-guard-${name}`);
        const runId = RunId.make(`merge-back-guard-${name}-run`);
        yield* orchestrator.dispatch({
          type: "thread.fork",
          commandId: CommandId.make(`merge-back-guard-fork-${name}`),
          sourceThreadId: parentId,
          targetThreadId: threadId,
          sourcePoint: { type: "run", runId: parentRunId },
          sideChat: true,
          createdBy: "user",
          creationSource: "web",
        });
        yield* writeParentRun({ threadId, runId, ordinal: 1, status: "completed", text: name });
        return { threadId, runId };
      });
    const mergeBack = (commandId: string, fork: { threadId: ThreadId; runId: RunId }) =>
      orchestrator.dispatch({
        type: "thread.merge_back",
        commandId: CommandId.make(commandId),
        sourceThreadId: fork.threadId,
        targetThreadId: parentId,
        sourcePoint: { type: "run", runId: fork.runId },
        createdBy: "user",
        creationSource: "web",
      });
    const first = yield* forkAndRun("first");
    const second = yield* forkAndRun("second");

    yield* mergeBack("merge-back-guard-first", first);
    const refusedFresh = yield* orchestrator
      .dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("merge-back-guard-fresh-send"),
        threadId: parentId,
        messageId: MessageId.make("merge-back-guard-fresh-send"),
        text: "Start over",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        freshContext: true,
        createdBy: "user",
        creationSource: "web",
      })
      .pipe(Effect.flip);
    assert.include(
      String(refusedFresh.cause),
      "Send a message without /clear to apply the merged context first.",
    );
    const rejected = yield* mergeBack("merge-back-guard-second", second).pipe(Effect.flip);
    assert.include(String(rejected.cause), "pending context from another side chat or fork");
    yield* mergeBack("merge-back-guard-first-again", first);
    // That pending merge-back targets the parent, so it does not block one into `first`.
    const nested = { threadId: ThreadId.make("merge-back-guard-nested") };
    const nestedRunId = RunId.make("merge-back-guard-nested-run");
    yield* orchestrator.dispatch({
      type: "thread.fork",
      commandId: CommandId.make("merge-back-guard-fork-nested"),
      sourceThreadId: first.threadId,
      targetThreadId: nested.threadId,
      sourcePoint: { type: "run", runId: first.runId },
      createdBy: "user",
      creationSource: "web",
    });
    yield* writeParentRun({
      threadId: nested.threadId,
      runId: nestedRunId,
      ordinal: 1,
      status: "completed",
      text: "nested",
    });
    yield* orchestrator.dispatch({
      type: "thread.merge_back",
      commandId: CommandId.make("merge-back-guard-nested"),
      sourceThreadId: nested.threadId,
      targetThreadId: first.threadId,
      sourcePoint: { type: "run", runId: nestedRunId },
      createdBy: "user",
      creationSource: "web",
    });

    const parent = yield* orchestrator.getThreadProjection(parentId);
    assert.deepEqual(
      parent.contextTransfers
        .filter((transfer) => transfer.type === "merge_back")
        .map((transfer) => [transfer.sourceThreadId, transfer.status]),
      [
        [first.threadId, "superseded"],
        [first.threadId, "pending"],
      ],
    );

    // Archiving or deleting a parent cascades only to side chats, so the full fork can still merge back.
    const mergeNestedInto = (commandId: string) =>
      orchestrator
        .dispatch({
          type: "thread.merge_back",
          commandId: CommandId.make(commandId),
          sourceThreadId: nested.threadId,
          targetThreadId: first.threadId,
          sourcePoint: { type: "run", runId: nestedRunId },
          createdBy: "user",
          creationSource: "web",
        })
        .pipe(Effect.flip);
    yield* orchestrator.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("merge-back-guard-archive-first"),
      threadId: first.threadId,
    });
    const intoArchived = yield* mergeNestedInto("merge-back-guard-into-archived");
    assert.equal(intoArchived._tag, "OrchestratorDispatchError");
    yield* orchestrator.dispatch({
      type: "thread.delete",
      commandId: CommandId.make("merge-back-guard-delete-first"),
      threadId: first.threadId,
    });
    const intoDeleted = yield* mergeNestedInto("merge-back-guard-into-deleted");
    assert.equal(intoDeleted._tag, "OrchestratorDispatchError");
  }).pipe(Effect.provide(forkCases[0]!.layer)),
);

const runForkWithFailingNativeSource = (forkFailures: number) => {
  const driver = ProviderDriverKind.make("claudeAgent");
  const instanceId = ProviderInstanceId.make("claudeAgent");
  const modelSelection = { instanceId, model: "test-model" };
  const started = Deferred.makeUnsafe<ProviderAdapter.ProviderAdapterTurnInput>();
  let forkCalls = 0;
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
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
            cwd: "/tmp/fork-missing-native-source",
            model: modelSelection.model,
            capabilities: ClaudeProviderCapabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.never,
          ensureThread: ({ threadId, existingProviderThread }) =>
            Effect.succeed({
              ...existingProviderThread!,
              appThreadId: threadId,
              nativeThreadRef: { driver, nativeId: "native-fresh-fork", strength: "strong" },
              status: "idle",
              updatedAt: now,
            }),
          resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
          startTurn: (turn) => Deferred.succeed(started, turn).pipe(Effect.asVoid),
          steerTurn: () => Effect.void,
          interruptTurn: () => Effect.void,
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => Effect.die("unused"),
          rollbackThread: () => Effect.die("unused"),
          forkThread: ({ sourceProviderThread, targetThreadId }) =>
            ++forkCalls <= forkFailures
              ? Effect.fail(
                  new ProviderAdapter.ProviderAdapterForkThreadError({
                    driver,
                    providerThreadId: sourceProviderThread.id,
                    cause:
                      "Session not found: native-deleted-source; authorization=BearerSyntheticSecret",
                  }),
                )
              : Effect.succeed({
                  ...sourceProviderThread,
                  appThreadId: targetThreadId,
                  nativeThreadRef: { driver, nativeId: "native-forked", strength: "strong" },
                  updatedAt: now,
                }),
        } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
      }),
  };
  return Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const now = yield* DateTime.now;
    const sourceThreadId = ThreadId.make("fork-missing-source");
    const targetThreadId = ThreadId.make("fork-missing-target");
    const providerThreadId = ProviderThreadId.make("fork-missing-native-thread");
    const sourceRunId = RunId.make("fork-missing-source-run");
    const userMessageId = MessageId.make("fork-missing-source-message");

    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("fork-missing-create-source"),
      threadId: sourceThreadId,
      projectId: ProjectId.make("fork-missing-project"),
      title: "Fork missing source",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("fork-missing-provider-thread"),
          type: "provider-thread.updated",
          threadId: sourceThreadId,
          occurredAt: now,
          payload: {
            id: providerThreadId,
            driver,
            providerInstanceId: instanceId,
            providerSessionId: null,
            appThreadId: sourceThreadId,
            ownerNodeId: null,
            nativeThreadRef: { driver, nativeId: "native-deleted-source", strength: "strong" },
            nativeConversationHeadRef: null,
            status: "idle",
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make("fork-missing-source-run"),
          type: "run.created",
          threadId: sourceThreadId,
          runId: sourceRunId,
          occurredAt: now,
          payload: {
            id: sourceRunId,
            threadId: sourceThreadId,
            ordinal: 1,
            providerInstanceId: instanceId,
            modelSelection,
            providerThreadId,
            userMessageId,
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            queuePosition: null,
            requestedAt: now,
            startedAt: now,
            completedAt: now,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
        {
          id: EventId.make("fork-missing-user-item"),
          type: "turn-item.updated",
          threadId: sourceThreadId,
          runId: sourceRunId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make("fork-missing-user-item"),
            threadId: sourceThreadId,
            runId: sourceRunId,
            nodeId: null,
            providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "user_message",
            createdBy: "user",
            creationSource: "web",
            inputIntent: "turn_start",
            messageId: userMessageId,
            text: "FORKED_SOURCE_MARKER",
            attachments: [],
          },
        },
      ],
    });
    yield* orchestrator.dispatch({
      type: "thread.fork",
      commandId: CommandId.make("fork-missing-fork"),
      sourceThreadId,
      targetThreadId,
      sourcePoint: { type: "run", runId: sourceRunId },
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("fork-missing-continue"),
      threadId: targetThreadId,
      messageId: MessageId.make("fork-missing-continue"),
      text: "Continue the fork",
      attachments: [],
      modelSelection,
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    // Run every start attempt so the last one runs with willRetry false.
    for (let attempt = 0; attempt < 5; attempt++) {
      yield* worker.drain();
      yield* TestClock.adjust("1 second");
    }

    // The run reports running once its provider turn has started.
    const turn = yield* Deferred.await(started);
    yield* worker.drain();
    const projection = yield* orchestrator.getThreadProjection(targetThreadId);
    assert.deepEqual(
      projection.turnItems.flatMap((item) => (item.type === "error" ? [item.title] : [])),
      [],
    );
    assert.equal(projection.runs[0]?.status, "running");
    return { projection, turn, forkCalls };
  }).pipe(
    Effect.provide(
      ProviderReplayHarness.layerWithRegistry(
        { name: "fork-missing-native-source" },
        ProviderAdapterRegistry.layerFromAdapters([adapter]),
        { runEffectWorker: false },
      ),
    ),
  );
};

it.effect("a native fork whose source session is gone starts fresh with the source history", () =>
  Effect.gen(function* () {
    const { projection, turn } = yield* runForkWithFailingNativeSource(Number.POSITIVE_INFINITY);
    // Resolving the fork transfer stops later sends from retrying the native fork.
    assert.equal(projection.contextTransfers[0]?.status, "resolved_portable");
    assert.isNull(projection.providerThreads[0]?.forkedFrom);
    assert.include(JSON.stringify(turn), "FORKED_SOURCE_MARKER");
    const notices = projection.turnItems.flatMap((item) =>
      item.type === "system_notice" ? [item.message] : [],
    );
    assert.lengthOf(notices, 1);
    assert.include(notices[0], "Session not found: native-deleted-source");
    assert.notInclude(notices[0], "BearerSyntheticSecret");
  }),
);

it.effect.each([
  { source: "an idle source", busyTurnRef: undefined, native: true },
  { source: "a busy source with a named turn", busyTurnRef: "strong", native: true },
  { source: "a busy source with a synthetic turn", busyTurnRef: "weak", native: false },
] as const)(
  "a fork of $source uses the support its session negotiated, not the adapter's static capabilities",
  ({ busyTurnRef, native }) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const now = yield* DateTime.now;
      const driver = ProviderDriverKind.make("antigravity");
      const instanceId = ProviderInstanceId.make("antigravity");
      const modelSelection = { instanceId, model: "test-model" };
      const sourceThreadId = ThreadId.make("fork-negotiated-source");
      const targetThreadId = ThreadId.make("fork-negotiated-target");
      const providerThreadId = ProviderThreadId.make("fork-negotiated-native-thread");
      const sourceRunId = RunId.make("fork-negotiated-source-run");
      const sessionId = ProviderSessionId.make("fork-negotiated-session");
      const attemptId = RunAttemptId.make("fork-negotiated-attempt");
      const providerTurnId = ProviderTurnId.make("fork-negotiated-turn");
      const rootNodeId = NodeId.make("fork-negotiated-root");

      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("fork-negotiated-create-source"),
        threadId: sourceThreadId,
        projectId: ProjectId.make("fork-negotiated-project"),
        title: "Fork head source",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("fork-negotiated-session"),
            type: "provider-session.attached",
            threadId: sourceThreadId,
            driver,
            providerInstanceId: instanceId,
            occurredAt: now,
            payload: {
              id: sessionId,
              driver,
              providerInstanceId: instanceId,
              status: "ready",
              cwd: "/workspace",
              model: "test-model",
              // What the agent advertised at initialize: `session/fork`, busy forks only by turn.
              capabilities: {
                ...ClaudeProviderCapabilities,
                threads: {
                  ...ClaudeProviderCapabilities.threads,
                  canForkThread: true,
                  canForkFromTurn: busyTurnRef !== undefined,
                  canForkWhileSourceRunning: busyTurnRef !== undefined,
                },
                turns: { ...ClaudeProviderCapabilities.turns, exposesNativeTurnId: true },
              },
              createdAt: now,
              updatedAt: now,
              lastError: null,
            },
          },
          {
            id: EventId.make("fork-negotiated-provider-thread"),
            type: "provider-thread.updated",
            threadId: sourceThreadId,
            occurredAt: now,
            payload: {
              id: providerThreadId,
              driver,
              providerInstanceId: instanceId,
              providerSessionId: sessionId,
              appThreadId: sourceThreadId,
              ownerNodeId: null,
              nativeThreadRef: { driver, nativeId: "native-negotiated-source", strength: "strong" },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: 1,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            },
          },
          {
            id: EventId.make("fork-negotiated-source-run"),
            type: "run.created",
            threadId: sourceThreadId,
            runId: sourceRunId,
            occurredAt: now,
            payload: {
              id: sourceRunId,
              threadId: sourceThreadId,
              ordinal: 1,
              providerInstanceId: instanceId,
              modelSelection,
              providerThreadId,
              userMessageId: MessageId.make("fork-negotiated-source-message"),
              rootNodeId: null,
              activeAttemptId: busyTurnRef === undefined ? null : attemptId,
              status: "completed",
              queuePosition: null,
              requestedAt: now,
              startedAt: now,
              completedAt: now,
              checkpointId: null,
              contextHandoffId: null,
            },
          },
        ],
      });
      if (busyTurnRef !== undefined) {
        const laterRunId = RunId.make("fork-negotiated-later-run");
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("fork-negotiated-attempt"),
              type: "run-attempt.created",
              threadId: sourceThreadId,
              runId: sourceRunId,
              occurredAt: now,
              payload: {
                id: attemptId,
                runId: sourceRunId,
                attemptOrdinal: 1,
                rootNodeId,
                providerInstanceId: instanceId,
                providerThreadId,
                providerTurnId,
                reason: "initial",
                status: "completed",
                startedAt: now,
                completedAt: now,
              },
            },
            {
              id: EventId.make("fork-negotiated-turn"),
              type: "provider-turn.updated",
              threadId: sourceThreadId,
              occurredAt: now,
              payload: {
                id: providerTurnId,
                providerThreadId,
                nodeId: rootNodeId,
                runAttemptId: attemptId,
                nativeTurnRef: { driver, nativeId: "step-3", strength: busyTurnRef },
                ordinal: 1,
                status: "completed",
                startedAt: now,
                completedAt: now,
              },
            },
            {
              id: EventId.make("fork-negotiated-later-run"),
              type: "run.created",
              threadId: sourceThreadId,
              runId: laterRunId,
              occurredAt: now,
              payload: {
                id: laterRunId,
                threadId: sourceThreadId,
                ordinal: 2,
                providerInstanceId: instanceId,
                modelSelection,
                providerThreadId,
                userMessageId: MessageId.make("fork-negotiated-later-message"),
                rootNodeId: null,
                activeAttemptId: null,
                status: "running",
                queuePosition: null,
                requestedAt: now,
                startedAt: now,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
          ],
        });
      }
      yield* orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("fork-negotiated-fork"),
        sourceThreadId,
        targetThreadId,
        sourcePoint: { type: "run", runId: sourceRunId },
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("fork-negotiated-continue"),
        threadId: targetThreadId,
        messageId: MessageId.make("fork-negotiated-continue"),
        text: "Continue the fork",
        attachments: [],
        modelSelection,
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });

      const target = yield* orchestrator.getThreadProjection(targetThreadId);
      assert.equal(
        target.contextTransfers[0]?.resolution?.strategy === "portable_context",
        !native,
      );
      assert.equal(
        target.providerThreads[0]?.forkedFrom?.providerThreadId,
        native ? providerThreadId : undefined,
      );
    }).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry(
          { name: "fork-negotiated-native" },
          ProviderAdapterRegistry.layerFromAdapters([
            {
              instanceId: ProviderInstanceId.make("antigravity"),
              driver: ProviderDriverKind.make("antigravity"),
              // Before a session negotiates, an ACP adapter cannot know the agent forks.
              getCapabilities: () =>
                Effect.succeed({
                  ...ClaudeProviderCapabilities,
                  threads: {
                    ...ClaudeProviderCapabilities.threads,
                    canForkThread: false,
                    canForkFromTurn: false,
                  },
                }),
              planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
              openSession: () => Effect.die("Execution is paused after dispatch"),
            },
          ]),
          { runEffectWorker: false },
        ),
      ),
    ),
);

it.effect("the first fork of an ungrouped thread puts both in a new group", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sourceId = ThreadId.make("fork-group-source");
    const runId = RunId.make("fork-group-source-run");
    yield* createParent(sourceId);
    yield* writeParentRun({
      threadId: sourceId,
      runId,
      ordinal: 1,
      status: "completed",
      text: "SOURCE",
      stable: true,
    });
    const fork = (name: string, sideChat = false) =>
      orchestrator
        .dispatch({
          type: "thread.fork",
          commandId: CommandId.make(`fork-group:${name}`),
          sourceThreadId: sourceId,
          targetThreadId: ThreadId.make(`fork-group-${name}`),
          sourcePoint: { type: "run", runId },
          ...(sideChat ? { sideChat: true } : {}),
          createdBy: "user",
          creationSource: "web",
        })
        .pipe(Effect.as(ThreadId.make(`fork-group-${name}`)));
    const groupOf = (threadId: ThreadId) =>
      orchestrator.getThreadShell(threadId).pipe(Effect.map((shell) => shell?.group ?? null));

    // A side chat makes no group.
    const sideChat = yield* fork("side-chat", true);
    assert.isNull(yield* groupOf(sideChat));
    assert.isNull(yield* groupOf(sourceId));

    const first = yield* fork("first");
    const group = yield* groupOf(sourceId);
    assert.equal(group?.name, "Side chat parent");
    assert.deepEqual(yield* groupOf(first), group);
    // Later forks, and a retry of the first, keep that group.
    assert.deepEqual(yield* groupOf(yield* fork("second")), group);
    yield* fork("first");
    assert.deepEqual(yield* groupOf(sourceId), group);
    assert.isNull(yield* groupOf(sideChat));
  }).pipe(
    Effect.provide(
      ProviderReplayHarness.layerWithRegistry(
        { name: "fork-group" },
        ProviderAdapterRegistry.layerFromAdapters([forkCases[0]!.adapter]),
        { runEffectWorker: false, threadGroupsEnabled: true },
      ),
    ),
  ),
);

/** The opener's agent consults an idle thread, and the side chat's first turn runs. */
const consultationSteps = (
  consulted: ThreadId,
  opener: ThreadId,
  side: ThreadId,
  text = "first round",
) => [
  Story.runningTurn(consulted, "work on main task"),
  Story.emit(Provider.turnCompleted(consulted)),
  Story.runningTurn(opener, "ask the other thread"),
  Story.emit(Provider.turnCompleted(opener)),

  Story.when({
    _tag: "CommandBuilder",
    label: "consult",
    threadId: side,
    build: (ctx, sideChatId) =>
      projectionOf(ctx.orchestrator, opener).pipe(
        Effect.map(({ runs }) => ({
          type: "thread.fork",
          commandId: ctx.nextCommandId("consult"),
          sourceThreadId: consulted,
          targetThreadId: sideChatId,
          sourcePoint: { type: "latest_stable" },
          sideChat: true,
          initialMessage: {
            messageId: ctx.nextMessageId("consult"),
            text,
            openerThreadId: opener,
            openerRunId: runs[0]!.id,
            openerNodeId: runs[0]!.rootNodeId!,
          },
          createdBy: "agent",
          creationSource: "mcp",
        })),
      ),
  }),
  Story.call(Provider.forkThread, { threadId: side }),
  Story.succeed(Provider.forkThread),
  Story.turnStarts(side, /to consult you\.[\s\S]*This is a consultation[\s\S]*first round/),
];

it.effect.each(["", "/health returned 503. "])(
  "a consultation gets its own framing back after a compaction between rounds, opening %j",
  (opening) => {
    const story = Story.make({ name: "consultation-compaction" });
    const consulted = Thread.ref("consult-compact-consulted");
    const opener = Thread.ref("consult-compact-opener");
    const side = Thread.ref("consult-compact-side");
    return story(
      ...consultationSteps(consulted, opener, side, `${opening}first round`),
      Story.emit(
        Provider.turnItem(side, {
          id: "consult-compaction",
          type: "compaction",
          driver: ProviderDriverKind.make("codex"),
          status: "completed",
        }),
      ),
      Story.emit(Provider.turnCompleted(side)),

      Story.when(
        Thread.send(side, `${opening}second round`, {
          createdBy: "agent",
          creationSource: "mcp",
          senderThreadId: opener,
        }),
      ),
      Story.turnStarts(
        side,
        /^You are in a side chat beside the main thread, opened by the agent in T3 thread "thread:consult-compact-opener" to consult you\.[\s\S]*Edit no files[\s\S]*thread:consult-compact-consulted[\s\S]*This is a consultation[\s\S]*second round/,
      ),
      Story.emit(Provider.turnCompleted(side)),
    );
  },
);

// Codex reads another thread's long message through t3_thread_read, which a side chat may lack.
it.effect.each(["a later round", "a steered round", "an agreement"] as const)(
  "Codex gets %s of a consultation as full text",
  (kind) => {
    const consulted = Thread.ref("consult-text-consulted");
    const opener = Thread.ref("consult-text-opener");
    const side = Thread.ref("consult-text-side");
    const text = `${"rule ".repeat(400)}LAST_RULE`;
    const sender = {
      createdBy: "agent",
      creationSource: "mcp",
      senderThreadId: opener,
      deliveryIntent: "auto",
    } as const;
    const story = Story.make({
      name: "consultation-text",
      providers: { codex: { prefersMessageReferences: true } },
    });
    return story(
      ...consultationSteps(consulted, opener, side),
      ...(kind === "a steered round"
        ? [
            Story.when(Thread.send(side, text, sender)),
            Story.call(Provider.steerTurn, { threadId: side, text: /(rule ){400}LAST_RULE$/ }),
            Story.succeed(Provider.steerTurn),
            Story.emit(Provider.steerUpdated(side, { status: "pending" })),
            Story.when(Thread.restart(side, "replacement")),
            Story.turnInterrupts(side),
            Story.turnStarts(side, /(rule ){400}LAST_RULE\n\nUser message:\nreplacement$/),
          ]
        : [
            Story.emit(Provider.turnCompleted(side)),
            kind === "a later round"
              ? Story.when(Thread.send(side, text, sender))
              : Story.when(
                  Thread.send(consulted, agreementMessageText(text), {
                    ...sender,
                    context: {
                      version: 1,
                      records: [],
                      agreement: { consultationThreadId: side, askingTitle: "Asker" },
                    },
                  }),
                ),
            Story.turnStarts(kind === "a later round" ? side : consulted, /(rule ){400}LAST_RULE$/),
          ]),
    );
  },
);

it.effect("Stop quotes an unread agreement in both threads without its heading", () => {
  const consulted = Thread.ref("unread-agreement-consulted");
  const opener = Thread.ref("unread-agreement-opener");
  const side = Thread.ref("unread-agreement-side");
  const story = Story.make({ name: "unread-agreement" });
  const quotesOutcome = (text: string | undefined) => {
    assert.include(text, '"Gap is 12px"');
    assert.notInclude(text, "in a side chat");
  };
  return story(
    ...consultationSteps(consulted, opener, side),
    Story.emit(Provider.turnCompleted(side)),
    Story.when(Thread.send(consulted, "more work")),
    Story.turnStarts(consulted, /more work$/),
    Story.when(
      Thread.queue(consulted, agreementMessageText("Gap is 12px"), {
        createdBy: "agent",
        creationSource: "mcp",
        senderThreadId: opener,
        context: {
          version: 1,
          records: [],
          agreement: { consultationThreadId: side, askingTitle: "Asker" },
        },
      }),
    ),
    Story.when(Thread.promoteQueued(consulted)),
    Story.call(Provider.steerTurn, { threadId: consulted, text: /Gap is 12px$/ }),
    Story.succeed(Provider.steerTurn),
    Story.emit(Provider.steerUpdated(consulted, { status: "pending" })),
    Story.when(Thread.stop(consulted)),
    Story.turnInterrupts(consulted),
    Story.projection(consulted, ({ turnItems }) => {
      const notice = turnItems.find((item) => item.type === "system_notice");
      quotesOutcome(notice?.message);
    }),
    Story.projection(opener, ({ messages }) => {
      const notice = messages.find((message) => message.notification !== undefined)?.text;
      quotesOutcome(notice);
      // Resending with the same consultation would only return its first receipt.
      assert.include(notice, "without consultationThreadId");
    }),
    Story.turnStarts(opener, /may not have been delivered/),
  );
});

it.effect(
  "[#1598] re-asserts framing-only side-chat instructions after compaction and omits them on ordinary threads and after /clear",
  () => {
    const story = Story.make({ name: "side-chat-compaction" });
    const parent = Thread.ref("side-compact-parent");
    const side = Thread.ref("side-compact-child");
    const ordinary = Thread.ref("ordinary-compact");
    return story(
      // Parent completes an initial turn, then spawns a side chat.
      Story.runningTurn(parent, "work on main task"),
      Story.emit(Provider.assistantMessage(parent, "MAIN_INITIAL_WORK")),
      Story.emit(Provider.turnCompleted(parent)),

      Story.when(Thread.fork(parent, side, { sideChat: true })),

      // Parent does extra work after the fork; this digest appears in the initial side-chat handoff
      // but must not be resent after compaction.
      Story.when(Thread.send(parent, "continue main task")),
      Story.turnStarts(parent, "continue main task"),
      Story.emit(
        Provider.commandItem(parent, {
          id: "parent-post-fork-cmd",
          command: "echo POST_FORK_DIGEST_MARKER",
          status: "completed",
        }),
      ),
      Story.emit(Provider.turnCompleted(parent)),

      // Side-chat turn 1 gets full initial side-chat context (including post-fork digest)
      // and undergoes an in-turn compaction.
      Story.when(Thread.send(side, "first side question")),
      Story.call(Provider.forkThread, { threadId: side }),
      Story.succeed(Provider.forkThread),
      Story.turnStarts(
        side,
        /side chat[\s\S]*POST_FORK_DIGEST_MARKER[\s\S]*thread:side-compact-parent[\s\S]*first side question/,
      ),
      Story.emit(
        Provider.turnItem(side, {
          id: "side-in-turn-compaction",
          type: "compaction",
          driver: ProviderDriverKind.make("codex"),
          status: "completed",
        }),
      ),
      Story.emit(Provider.turnCompleted(side)),

      // Turn 2 after compaction re-asserts framing-only side-chat context without stale digest.
      Story.when(Thread.send(side, "after auto compaction")),
      Story.turnStarts(
        side,
        /^(?!.*POST_FORK_DIGEST_MARKER)[\s\S]*You are in a side chat beside the main thread\.[\s\S]*thread:side-compact-parent[\s\S]*after auto compaction$/,
      ),
      Story.emit(Provider.turnCompleted(side)),

      // Turn 3 without another compaction does not repeat the side-chat note.
      Story.when(Thread.send(side, "plain follow up")),
      Story.turnStarts(side, "plain follow up"),
      Story.emit(Provider.turnCompleted(side)),

      // /clear (freshContext: true) supersedes the side-chat handoff; a later compaction does not restore it.
      Story.when(Thread.send(side, "fresh start", { freshContext: true })),
      Story.turnStarts(side, "fresh start"),
      Story.emit(
        Provider.turnItem(side, {
          id: "side-after-clear-compaction",
          type: "compaction",
          driver: ProviderDriverKind.make("codex"),
          status: "completed",
        }),
      ),
      Story.emit(Provider.turnCompleted(side)),
      Story.when(Thread.send(side, "after clear and compact")),
      Story.turnStarts(side, "after clear and compact"),
      Story.emit(Provider.turnCompleted(side)),

      // An ordinary thread never gets side-chat instructions, including after compaction.
      Story.runningTurn(ordinary, "ordinary start"),
      Story.emit(
        Provider.turnItem(ordinary, {
          id: "ordinary-compaction",
          type: "compaction",
          driver: ProviderDriverKind.make("codex"),
          status: "completed",
        }),
      ),
      Story.emit(Provider.turnCompleted(ordinary)),
      Story.when(Thread.send(ordinary, "ordinary after compact")),
      Story.turnStarts(ordinary, "ordinary after compact"),
      Story.emit(Provider.turnCompleted(ordinary)),
    );
  },
);
