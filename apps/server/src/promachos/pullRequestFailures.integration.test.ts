import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  ContextTransferId,
  EventId,
  MessageId,
  NodeId,
  OrchestrationV2AppThread,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as OrchestrationCommandReceipts from "../persistence/OrchestrationCommandReceipts.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadForkService from "../orchestration-v2/ThreadForkService.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";

const at = (minute: number) =>
  DateTime.makeUnsafe(`2026-12-10T10:${String(minute).padStart(2, "0")}:00.000Z`);
const threadId = ThreadId.make("thread-many-failures");
const instanceId = ProviderInstanceId.make("codex");
const thread = Schema.decodeSync(OrchestrationV2AppThread)({
  id: threadId,
  projectId: "project-many-failures",
  title: "Many failures",
  providerInstanceId: instanceId,
  modelSelection: { instanceId, model: "gpt-5.4" },
  runtimeMode: "full-access",
  interactionMode: "default",
  branch: null,
  worktreePath: null,
  activeProviderThreadId: null,
  lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
  forkedFrom: null,
  createdBy: "user",
  creationSource: "web",
  createdAt: at(0),
  updatedAt: at(0),
  archivedAt: null,
  settledOverride: null,
  settledAt: null,
  lastVisitedAt: null,
  deletedAt: null,
});
const run = (ordinal: number, completedAt: DateTime.Utc, userMessageId = `message-${ordinal}`) => ({
  id: RunId.make(`run-${ordinal}`),
  threadId,
  ordinal,
  providerInstanceId: instanceId,
  modelSelection: { instanceId, model: "gpt-5.4" },
  providerThreadId: null,
  userMessageId: MessageId.make(userMessageId),
  rootNodeId: NodeId.make(`node-${ordinal}`),
  activeAttemptId: null,
  status: "completed",
  requestedAt: completedAt,
  startedAt: completedAt,
  completedAt,
  checkpointId: null,
  contextHandoffId: null,
});
const failedWake = (number: number, minute: number) => ({
  type: "message.updated",
  payload: {
    id: MessageId.make(`wake-${number}`),
    threadId,
    runId: null,
    nodeId: null,
    role: "user",
    text: `#${number}: checks failed`,
    attachments: [],
    streaming: false,
    createdBy: "agent",
    creationSource: "server",
    createdAt: at(minute),
    updatedAt: at(minute),
    notification: {
      source: {
        kind: "monitor",
        pullRequest: {
          host: "github.com",
          repository: "example/app",
          number,
          watchStartedAt: "2026-12-10T09:00:00.000Z",
          headSha: `head${number}`,
        },
      },
      outcome: "failed",
      summary: `#${number}: checks failed`,
    },
  },
});

// Fork (promachos-mode): a fork at an earlier run keeps a failure its source reported later,
// however many failures the source records after it.
it.effect("a fork at run 2 keeps #13, reported in run 3 and followed by fifty more failures", () =>
  Effect.gen(function* () {
    const services = yield* Layer.build(
      Layer.mergeAll(
        ProviderReplayHarness.layerWithRegistry(
          { name: "many-pull-request-failures" },
          ProviderAdapterRegistry.layerFromAdapters([]),
          { runEffectWorker: false },
        ),
        OrchestrationEventStore.layer,
        ProjectStore.layer,
        ThreadForkService.layer,
      ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
    );
    const eventSink = Context.get(services, EventSinkV2);
    const projections = Context.get(services, ProjectionStore.ProjectionStoreV2);
    let written = 0;
    const write = (events: ReadonlyArray<Record<string, unknown>>) =>
      eventSink.write({
        events: events.map((event) => ({
          id: EventId.make(`event-${++written}`),
          threadId,
          occurredAt: at(0),
          ...event,
        })) as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
      });
    yield* write([{ type: "thread.created", payload: thread }]);
    // #13's wake starts run 2.
    yield* write([failedWake(13, 1)]);
    yield* write([
      { type: "run.created", runId: RunId.make("run-2"), payload: run(2, at(5), "wake-13") },
    ]);
    // Run 3 reports #13; fifty more pull requests fail after it.
    yield* write([{ type: "run.created", runId: RunId.make("run-3"), payload: run(3, at(10)) }]);
    yield* write([
      {
        type: "turn-item.updated",
        runId: RunId.make("run-3"),
        payload: {
          id: TurnItemId.make("report-13"),
          threadId,
          runId: RunId.make("run-3"),
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          title: null,
          ordinal: 1,
          status: "completed",
          startedAt: at(10),
          completedAt: at(10),
          updatedAt: at(10),
          type: "dynamic_tool",
          toolName: "mcp__t3-code__send_to_user",
          input: {},
          output: {
            statusLine: {
              kind: "failed",
              text: "#13 failed",
              job: { kind: "pull_request", id: "https://github.com/example/app/pull/13" },
            },
          },
        },
      },
    ]);
    for (let number = 100; number < 150; number += 1) {
      yield* write([failedWake(number, 20)]);
      yield* write([
        {
          type: "run.created",
          runId: RunId.make(`run-${number}`),
          payload: run(number, at(20), `wake-${number}`),
        },
      ]);
    }
    const source = yield* projections.getThreadProjection(threadId);
    assert.lengthOf(source.thread.pullRequestFailures ?? [], 51);

    const fork = yield* Context.get(services, ThreadForkService.ThreadForkServiceV2).plan({
      sourceProjection: source,
      sourceRun: source.runs.find((candidate) => candidate.id === RunId.make("run-2"))!,
      sourceProviderThread: undefined,
      canonicalSourcePoint: { threadId, runId: RunId.make("run-2") },
      transferId: ContextTransferId.make("transfer-many-failures"),
      targetThreadId: ThreadId.make("thread-many-failures-fork"),
      createdBy: "user",
      creationSource: "web",
      createdAt: at(30),
    });
    assert.deepEqual(
      fork.targetThread.pullRequestFailures?.map((failure) => failure.number),
      [13],
    );
  }).pipe(Effect.scoped),
);

const reportOf = (number: number, runId: RunId, minute: number) => ({
  type: "turn-item.updated",
  runId,
  payload: {
    id: TurnItemId.make(`report-${number}`),
    threadId,
    runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    title: null,
    ordinal: 1,
    status: "completed",
    startedAt: at(minute),
    completedAt: at(minute),
    updatedAt: at(minute),
    type: "dynamic_tool",
    toolName: "mcp__t3-code__send_to_user",
    input: {},
    output: {
      statusLine: {
        kind: "failed",
        text: `#${number} failed`,
        job: { kind: "pull_request", id: `https://github.com/example/app/pull/${number}` },
      },
    },
  },
});

it.effect("a fork at run 1 leaves behind a wake queued during run 1 and reported in run 2", () =>
  Effect.gen(function* () {
    const services = yield* Layer.build(
      Layer.mergeAll(
        ProviderReplayHarness.layerWithRegistry(
          { name: "queued-pull-request-failure" },
          ProviderAdapterRegistry.layerFromAdapters([]),
          { runEffectWorker: false },
        ),
        OrchestrationEventStore.layer,
        ProjectStore.layer,
        ThreadForkService.layer,
      ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
    );
    const eventSink = Context.get(services, EventSinkV2);
    const projections = Context.get(services, ProjectionStore.ProjectionStoreV2);
    let written = 0;
    const write = (events: ReadonlyArray<Record<string, unknown>>) =>
      eventSink.write({
        events: events.map((event) => ({
          id: EventId.make(`event-${++written}`),
          threadId,
          occurredAt: at(0),
          ...event,
        })) as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
      });
    yield* write([{ type: "thread.created", payload: thread }]);
    yield* write([{ type: "run.created", runId: RunId.make("run-1"), payload: run(1, at(5)) }]);
    // At 10:02, while run 1 is busy, #7 fails; its wake waits for run 1, then starts run 2,
    // which reports it.
    yield* write([failedWake(7, 2)]);
    yield* write([
      { type: "run.created", runId: RunId.make("run-2"), payload: run(2, at(8), "wake-7") },
    ]);
    yield* write([reportOf(7, RunId.make("run-2"), 8)]);
    const source = yield* projections.getThreadProjection(threadId);
    assert.deepEqual(
      source.thread.pullRequestFailures?.map((failure) => failure.number),
      [7],
    );
    const forkAt = (runId: string) =>
      Context.get(services, ThreadForkService.ThreadForkServiceV2).plan({
        sourceProjection: source,
        sourceRun: source.runs.find((candidate) => candidate.id === RunId.make(runId))!,
        sourceProviderThread: undefined,
        canonicalSourcePoint: { threadId, runId: RunId.make(runId) },
        transferId: ContextTransferId.make(`transfer-${runId}`),
        targetThreadId: ThreadId.make(`fork-${runId}`),
        createdBy: "user",
        creationSource: "web",
        createdAt: at(30),
      });
    // Neither the failure nor its report belongs to run 1, so the fork at run 1 has no red line.
    assert.deepEqual((yield* forkAt("run-1")).targetThread.pullRequestFailures, []);
    // A fork at run 2 carries both.
    assert.deepEqual(
      (yield* forkAt("run-2")).targetThread.pullRequestFailures?.map((failure) => failure.number),
      [7],
    );
  }).pipe(Effect.scoped),
);

it.effect("a fork after an Undo leaves behind the failure of the undone run", () =>
  Effect.gen(function* () {
    const services = yield* Layer.build(
      Layer.mergeAll(
        ProviderReplayHarness.layerWithRegistry(
          { name: "undone-pull-request-failure" },
          ProviderAdapterRegistry.layerFromAdapters([]),
          { runEffectWorker: false },
        ),
        OrchestrationEventStore.layer,
        ProjectStore.layer,
        ThreadForkService.layer,
      ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
    );
    const eventSink = Context.get(services, EventSinkV2);
    const projections = Context.get(services, ProjectionStore.ProjectionStoreV2);
    let written = 0;
    const write = (events: ReadonlyArray<Record<string, unknown>>) =>
      eventSink.write({
        events: events.map((event) => ({
          id: EventId.make(`event-${++written}`),
          threadId,
          occurredAt: at(0),
          ...event,
        })) as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
      });
    yield* write([{ type: "thread.created", payload: thread }]);
    // Run 5 is #8's wake and reports it; the user undoes run 5, then run 6 runs.
    yield* write([failedWake(8, 5)]);
    yield* write([
      { type: "run.created", runId: RunId.make("run-5"), payload: run(5, at(6), "wake-8") },
    ]);
    yield* write([reportOf(8, RunId.make("run-5"), 7)]);
    yield* write([
      {
        type: "run.updated",
        runId: RunId.make("run-5"),
        payload: { ...run(5, at(6), "wake-8"), status: "rolled_back" },
      },
    ]);
    yield* write([{ type: "run.created", runId: RunId.make("run-6"), payload: run(6, at(9)) }]);
    const source = yield* projections.getThreadProjection(threadId);
    const fork = yield* Context.get(services, ThreadForkService.ThreadForkServiceV2).plan({
      sourceProjection: source,
      sourceRun: source.runs.find((candidate) => candidate.id === RunId.make("run-6"))!,
      sourceProviderThread: undefined,
      canonicalSourcePoint: { threadId, runId: RunId.make("run-6") },
      transferId: ContextTransferId.make("transfer-undo"),
      targetThreadId: ThreadId.make("fork-after-undo"),
      createdBy: "user",
      creationSource: "web",
      createdAt: at(30),
    });
    // The fork inherits neither run 5's report nor its failure.
    assert.deepEqual(fork.targetThread.pullRequestFailures, []);
  }).pipe(Effect.scoped),
);

it.effect("a watch wake reaches the user while its thread cannot be read", () =>
  Effect.gen(function* () {
    let threadReadsFail = false;
    // Reads of the thread fail, as a busy or damaged store's might; writes still work.
    const flakyThreadReads = Layer.effect(
      ProjectionStore.ProjectionStoreV2,
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        return ProjectionStore.ProjectionStoreV2.of({
          ...store,
          getThread: (id) =>
            threadReadsFail
              ? Effect.fail(new ProjectionStore.ProjectionStoreReadError({ threadId: id }))
              : store.getThread(id),
        });
      }),
    ).pipe(Layer.provide(ProjectionStore.layer));
    const services = yield* Layer.build(
      Layer.mergeAll(
        EventSink.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              flakyThreadReads,
              EventStore.layerFromOrchestrationEventStore.pipe(
                Layer.provide(
                  Layer.mergeAll(OrchestrationEventStore.layer, OrchestrationCommandReceipts.layer),
                ),
              ),
            ),
          ),
        ),
        ProjectionStore.layer,
      ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory), Layer.provide(NodeCrypto.layer)),
    );
    const eventSink = Context.get(services, EventSinkV2);
    const projections = Context.get(services, ProjectionStore.ProjectionStoreV2);
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("event-thread"),
          type: "thread.created",
          threadId,
          occurredAt: at(0),
          payload: thread,
        },
      ] as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
    });
    threadReadsFail = true;
    // The watch gives up on #8 and tells the user, as the watch reactor does.
    yield* eventSink.write({
      events: [
        { id: EventId.make("event-stop"), threadId, occurredAt: at(1), ...failedWake(8, 1) },
      ] as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
    });
    threadReadsFail = false;
    const wake = yield* projections.getMessagesById(threadId, [MessageId.make("wake-8")]);
    assert.equal(wake.get(MessageId.make("wake-8"))?.notification?.summary, "#8: checks failed");
    assert.deepEqual(
      (yield* projections.getThread(threadId)).pullRequestFailures?.map(
        (failure) => failure.number,
      ),
      [8],
    );
  }).pipe(Effect.scoped),
);

it.effect("clients' event streams leave out the failure record", () =>
  Effect.gen(function* () {
    const services = yield* Layer.build(
      Layer.mergeAll(
        ProviderReplayHarness.layerWithRegistry(
          { name: "failure-record-off-the-wire" },
          ProviderAdapterRegistry.layerFromAdapters([]),
          { runEffectWorker: false },
        ),
        OrchestrationEventStore.layer,
        ProjectStore.layer,
      ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
    );
    const eventSink = Context.get(services, EventSinkV2);
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("event-thread"),
          type: "thread.created",
          threadId,
          occurredAt: at(0),
          payload: thread,
        },
        { id: EventId.make("event-wake"), threadId, occurredAt: at(1), ...failedWake(8, 1) },
      ] as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
    });
    const throughSequence = yield* eventSink.latestSequence();
    const types = (bounded: boolean) =>
      eventSink.stream({ afterSequence: 0, throughSequence, bounded }).pipe(
        Stream.map((stored) => stored.event.type),
        Stream.runCollect,
        Effect.map((collected) => Array.from(collected)),
      );
    // The server's own followers read it; a client's stream never carries it.
    assert.include(yield* types(false), "thread.pull-request-failures-recorded");
    assert.notInclude(yield* types(true), "thread.pull-request-failures-recorded");
    assert.include(yield* types(true), "message.updated");
  }).pipe(Effect.scoped),
);
