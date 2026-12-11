import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import {
  THREAD_HISTORY_PAGE_POLICY,
  THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
} from "../orchestration-v2/threadHistoryPaging.ts";
import { buildBoundedThreadStreamSnapshot } from "../orchestration-v2/ThreadStream.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import { followPromachosFailureLines, refreshPromachosFailureLines } from "./failureLines.ts";

const at = (seconds: number) => DateTime.makeUnsafe(Date.UTC(2026, 11, 10, 10, 0, seconds));
const environmentId = EnvironmentId.make("promachos-environment");
const homeProject = ProjectId.make("promachos-home");
const home = {
  environmentId,
  homeRefs: [{ environmentId, projectId: homeProject }],
};
const driver = ProviderDriverKind.make("codex");
const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "gpt-5.4" };
const adapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("No turn runs in these tests"),
};
const harness = (name: string) =>
  Layer.mergeAll(
    ProviderReplayHarness.layerWithRegistry(
      { name },
      ProviderAdapterRegistry.layerFromAdapters([adapter]),
      { runEffectWorker: false },
    ),
    IdAllocator.layer,
  );

const failedWake = (number: number) => ({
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
});

/** Writes a thread's history through the real event sink, as its turns would. */
const history = Effect.gen(function* () {
  const eventSink = yield* EventSinkV2;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  let written = 0;
  const write = (threadId: ThreadId, events: ReadonlyArray<Record<string, unknown>>) =>
    eventSink.write({
      events: events.map((event) => ({
        id: EventId.make(`event-${++written}`),
        threadId,
        occurredAt: at(0),
        ...event,
      })) as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
    });
  const item = (threadId: ThreadId, runId: RunId, id: string, ordinal: number, second: number) => ({
    id: TurnItemId.make(id),
    threadId,
    runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    title: null,
    ordinal,
    status: "completed",
    startedAt: at(second),
    completedAt: at(second),
    updatedAt: at(second),
  });
  const runPayload = (
    threadId: ThreadId,
    ordinal: number,
    userMessageId: string,
    second: number,
    status = "completed",
  ) => ({
    id: RunId.make(`${threadId}-run-${ordinal}`),
    threadId,
    ordinal,
    providerInstanceId: instanceId,
    modelSelection,
    providerThreadId: null,
    userMessageId: MessageId.make(userMessageId),
    rootNodeId: NodeId.make(`${threadId}-run-${ordinal}-node`),
    activeAttemptId: null,
    status,
    requestedAt: at(second),
    startedAt: at(second),
    completedAt: at(second),
    checkpointId: null,
    contextHandoffId: null,
  });
  const turn = (threadId: ThreadId, ordinal: number, messageId: string, second: number) =>
    Effect.gen(function* () {
      const run = runPayload(threadId, ordinal, messageId, second);
      yield* write(threadId, [{ type: "run.created", runId: run.id, payload: run }]);
      yield* message(threadId, messageId, run.id, second);
      return run.id;
    });
  const message = (
    threadId: ThreadId,
    id: string,
    runId: RunId | null,
    second: number,
    notification?: object,
  ) =>
    write(threadId, [
      ...(runId === null
        ? []
        : [
            {
              type: "turn-item.updated",
              runId,
              payload: {
                ...item(threadId, runId, `turn-${id}`, 0, second),
                type: "user_message",
                createdBy: "user",
                creationSource: "web",
                messageId: MessageId.make(id),
                inputIntent: "turn_start",
                text: id,
                attachments: [],
              },
            },
          ]),
      {
        type: "message.updated",
        payload: {
          id: MessageId.make(id),
          threadId,
          runId,
          nodeId: null,
          role: "user",
          text: id,
          attachments: [],
          streaming: false,
          createdBy: notification === undefined ? "user" : "agent",
          creationSource: notification === undefined ? "web" : "server",
          createdAt: at(second),
          updatedAt: at(second),
          ...(notification === undefined ? {} : { notification }),
        },
      },
    ]);
  const failedCommand = (threadId: ThreadId, runId: RunId, id: string, second: number) =>
    write(threadId, [
      {
        type: "turn-item.updated",
        runId,
        payload: {
          ...item(threadId, runId, id, 3, second),
          status: "failed",
          type: "command_execution",
          input: "pnpm dev",
        },
      },
    ]);
  const report = (threadId: ThreadId, runId: RunId, id: string, job: string, second: number) =>
    write(threadId, [
      {
        type: "turn-item.updated",
        runId,
        payload: {
          ...item(threadId, runId, id, 2, second),
          type: "dynamic_tool",
          toolName: "mcp__t3-code__send_to_user",
          input: {},
          output: {
            statusLine: { kind: "failed", text: "Failed", job: { kind: "pull_request", id: job } },
          },
        },
      },
    ]);
  const undo = (threadId: ThreadId, ordinal: number, messageId: string, second: number) => {
    const run = runPayload(threadId, ordinal, messageId, second, "rolled_back");
    return write(threadId, [{ type: "run.updated", runId: run.id, payload: run }]);
  };
  /** A conversation in the home, started with no Prism role (the role's model list was empty). */
  const homeThread = (threadId: ThreadId) =>
    orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create-${threadId}`),
      threadId,
      projectId: homeProject,
      title: "Home conversation",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
  return { write, turn, message, failedCommand, report, undo, homeThread };
});

const lines = (threadId: ThreadId) =>
  Effect.gen(function* () {
    const projection = yield* (yield* ProjectionStore.ProjectionStoreV2).getThreadProjection(
      threadId,
    );
    return (projection.thread.promachosFailureLines ?? []).map((line) => line.id);
  });

it.effect(
  "a home conversation, its real fork and its fork's fork ship the red lines of their whole history",
  () =>
    Effect.gen(function* () {
      const { turn, message, failedCommand, report, homeThread } = yield* history;
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sourceId = ThreadId.make("promachos-source");
      yield* homeThread(sourceId);
      // Turn 1: PR #7 fails and is reported; then a command fails and nobody answers it.
      const first = yield* turn(sourceId, 1, "message-1", 1);
      yield* message(sourceId, "wake-7", first, 2, failedWake(7));
      yield* report(sourceId, first, "report-7", "https://github.com/example/app/pull/7", 3);
      yield* failedCommand(sourceId, first, "shell", 4);
      // Fifty-two later turns push turn 1 out of the first history page.
      for (let ordinal = 2; ordinal <= 53; ordinal += 1) {
        yield* turn(sourceId, ordinal, `message-${ordinal}`, ordinal + 3);
      }
      // PR #8 fails and its wake starts turn 54.
      const last = yield* turn(sourceId, 54, "wake-8", 58);
      yield* message(sourceId, "wake-8", last, 58, failedWake(8));

      const shipped = (threadId: ThreadId) =>
        Effect.gen(function* () {
          yield* refreshPromachosFailureLines(threadId, home);
          const snapshot = yield* projections.getThreadSnapshotWindow(threadId, {
            rowLimit: THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
            userTurnLimit: THREAD_HISTORY_PAGE_POLICY.maxUserTurns,
          });
          const item = buildBoundedThreadStreamSnapshot(snapshot);
          const shownIds = [
            ...item.projection.turnItems,
            ...item.projection.visibleTurnItems.map((row) => row.item),
          ].map((shown) => String(shown.id));
          assert.notInclude(shownIds, "shell");
          assert.notInclude(shownIds, "report-7");
          assert.isUndefined(item.projection.thread.pullRequestFailures);
          return (item.projection.thread.promachosFailureLines ?? []).map((line) => line.id);
        });
      const expected = ["command:shell", "pull_request:wake-8:github.com/example/app#8"];
      assert.deepEqual(yield* shipped(sourceId), expected);

      const fork = (sourceThreadId: ThreadId, runId: RunId, targetThreadId: ThreadId) =>
        orchestrator.dispatch({
          type: "thread.fork",
          commandId: CommandId.make(`fork-${targetThreadId}`),
          sourceThreadId,
          targetThreadId,
          sourcePoint: { type: "run", runId },
          createdBy: "user",
          creationSource: "web",
        });
      const child = ThreadId.make("promachos-fork");
      yield* fork(sourceId, last, child);
      assert.deepEqual(yield* shipped(child), expected);
      const childRun = yield* turn(child, 1, "fork-message", 59);
      const grandchild = ThreadId.make("promachos-grandchild");
      yield* fork(child, childRun, grandchild);
      assert.deepEqual(yield* shipped(grandchild), expected);
    }).pipe(Effect.provide(harness("promachos-red-lines"))),
);

it.effect("an Undo brings back the line its run reported and takes away the one it failed", () =>
  Effect.gen(function* () {
    const { turn, message, failedCommand, report, undo, homeThread } = yield* history;
    const threadId = ThreadId.make("promachos-undo");
    yield* homeThread(threadId);
    const first = yield* turn(threadId, 1, "message-1", 1);
    yield* message(threadId, "wake-7", first, 2, failedWake(7));
    // Run 2 reports #7; run 3 fails a command.
    const second = yield* turn(threadId, 2, "message-2", 3);
    yield* report(threadId, second, "report-7", "https://github.com/example/app/pull/7", 4);
    const third = yield* turn(threadId, 3, "message-3", 5);
    yield* failedCommand(threadId, third, "shell", 6);
    yield* refreshPromachosFailureLines(threadId, home);
    assert.deepEqual(yield* lines(threadId), ["command:shell"]);
    yield* undo(threadId, 3, "message-3", 7);
    yield* refreshPromachosFailureLines(threadId, home);
    assert.deepEqual(yield* lines(threadId), []);
    yield* undo(threadId, 2, "message-2", 8);
    yield* refreshPromachosFailureLines(threadId, home);
    assert.deepEqual(yield* lines(threadId), ["pull_request:wake-7:github.com/example/app#7"]);
  }).pipe(Effect.provide(harness("promachos-undo"))),
);

it.effect("a refresh that fails retries with backoff until the lines are current", () =>
  Effect.gen(function* () {
    const { turn, failedCommand, homeThread } = yield* history;
    const threadId = ThreadId.make("promachos-retry");
    yield* homeThread(threadId);
    const first = yield* turn(threadId, 1, "message-1", 1);
    yield* failedCommand(threadId, first, "shell", 2);
    const store = yield* ProjectionStore.ProjectionStoreV2;
    let failuresLeft = 2;
    const flaky = ProjectionStore.ProjectionStoreV2.of({
      ...store,
      getThreadProjection: (id) =>
        failuresLeft > 0
          ? Effect.suspend(() => {
              failuresLeft -= 1;
              return Effect.fail(new ProjectionStore.ProjectionStoreReadError({ threadId: id }));
            })
          : store.getThreadProjection(id),
    });
    const refreshed = yield* Queue.unbounded<ThreadId>();
    const retrying = yield* Queue.unbounded<ThreadId>();
    yield* followPromachosFailureLines({
      events: Stream.never,
      initial: [threadId],
      home: Effect.succeed(home),
      refreshed,
      retrying,
    }).pipe(Effect.provideService(ProjectionStore.ProjectionStoreV2, flaky));
    yield* Queue.take(retrying);
    yield* TestClock.adjust("1 second");
    yield* Queue.take(retrying);
    yield* TestClock.adjust("2 seconds");
    assert.equal(yield* Queue.take(refreshed), threadId);
    assert.deepEqual(yield* lines(threadId), ["command:shell"]);
  }).pipe(Effect.scoped, Effect.provide(harness("promachos-retry"))),
);

it.effect("a failure written after the startup sequence but before following is refreshed", () =>
  Effect.gen(function* () {
    const { turn, failedCommand, homeThread } = yield* history;
    const eventSink = yield* EventSinkV2;
    const threadId = ThreadId.make("promachos-gap");
    yield* homeThread(threadId);
    const first = yield* turn(threadId, 1, "message-1", 1);
    // The startup scan ran here and found nothing to do; this failure lands before following.
    const afterSequence = yield* eventSink.latestSequence();
    yield* failedCommand(threadId, first, "shell", 2);
    const refreshed = yield* Queue.unbounded<ThreadId>();
    yield* followPromachosFailureLines({
      events: eventSink.stream({ afterSequence }).pipe(Stream.map((stored) => stored.event)),
      initial: [],
      home: Effect.succeed(home),
      refreshed,
    });
    assert.equal(yield* Queue.take(refreshed), threadId);
    assert.deepEqual(yield* lines(threadId), ["command:shell"]);
  }).pipe(Effect.scoped, Effect.provide(harness("promachos-gap"))),
);
