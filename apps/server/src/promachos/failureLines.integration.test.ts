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
  type OrchestrationV2StoredEvent,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import { EventSinkV2, type EventSinkV2Error } from "../orchestration-v2/EventSink.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import {
  THREAD_HISTORY_PAGE_POLICY,
  THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
} from "../orchestration-v2/threadHistoryPaging.ts";
import { buildBoundedThreadStreamSnapshot } from "../orchestration-v2/ThreadStream.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import {
  followPromachosFailureLines,
  refreshPromachosFailureLines,
  FORKS_OF_SQL,
  storeInputs,
} from "./failureLines.ts";

const at = (seconds: number) => DateTime.makeUnsafe(Date.UTC(2026, 11, 10, 10, 0, seconds));
// Any project: every thread has red lines, and clients show them in Promachos mode.
const project = ProjectId.make("any-project");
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
const databaseLayer = SqlitePersistence.layerMemory;
const harness = (name: string) =>
  Layer.mergeAll(
    databaseLayer,
    ProviderReplayHarness.layerWithRegistry(
      { name },
      ProviderAdapterRegistry.layerFromAdapters([adapter]),
      { databaseLayer, runEffectWorker: false },
    ),
    IdAllocator.layer,
  );

class InjectedFault extends Schema.TaggedError<InjectedFault>()("InjectedFault", {
  at: Schema.String,
}) {}
type FollowError = InjectedFault | EventSinkV2Error | SqlError.SqlError;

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
  /** A conversation started with no Prism role, in a project no server names as the home. */
  const homeThread = (threadId: ThreadId) =>
    orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create-${threadId}`),
      threadId,
      projectId: project,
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
  "a conversation outside the home, its real fork and its fork's fork ship the red lines of their whole history",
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
          yield* refreshPromachosFailureLines(threadId);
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
    yield* refreshPromachosFailureLines(threadId);
    assert.deepEqual(yield* lines(threadId), ["command:shell"]);
    yield* undo(threadId, 3, "message-3", 7);
    yield* refreshPromachosFailureLines(threadId);
    assert.deepEqual(yield* lines(threadId), []);
    yield* undo(threadId, 2, "message-2", 8);
    yield* refreshPromachosFailureLines(threadId);
    assert.deepEqual(yield* lines(threadId), ["pull_request:wake-7:github.com/example/app#7"]);
  }).pipe(Effect.provide(harness("promachos-undo"))),
);

/** Follows red lines over this harness's store, as the server does, with its test hooks. */
const follow = (
  options: {
    readonly events?: (
      afterSequence: number,
    ) => Stream.Stream<OrchestrationV2StoredEvent, FollowError>;
    readonly latestSequence?: Effect.Effect<number, FollowError>;
  } = {},
) =>
  Effect.gen(function* () {
    const inputs = yield* storeInputs;
    const refreshed = yield* Queue.unbounded<ThreadId>();
    const retrying = yield* Queue.unbounded<ThreadId>();
    const restarted = yield* Queue.unbounded<void>();
    const { ensure } = yield* followPromachosFailureLines<FollowError, never>({
      ...inputs,
      // Start from now, as a server that saved its cursor before these tests would.
      loadCursor: Effect.succeed(null),
      latestSequence: options.latestSequence ?? inputs.latestSequence,
      events: options.events ?? inputs.events,
      refreshed,
      retrying,
      restarted,
    });
    /** Waits until `threadId`'s lines are current. */
    const current = (threadId: ThreadId): Effect.Effect<void> =>
      Queue.take(refreshed).pipe(
        Effect.flatMap((seen) => (seen === threadId ? Effect.void : current(threadId))),
      );
    return { current, retrying, restarted, ensure };
  });

it.effect.each([
  { when: "before the follower starts", duringStartup: false, throughDeleted: false },
  { when: "while the follower takes its cursor", duringStartup: true, throughDeleted: false },
  { when: "from a fork since deleted", duringStartup: false, throughDeleted: true },
])(
  "a fork made $when follows a remote task that fails into its source",
  ({ duringStartup, throughDeleted }) =>
    Effect.gen(function* () {
      const { homeThread, write, turn } = yield* history;
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const parent = ThreadId.make("remote-parent");
      yield* homeThread(parent);
      const runId = RunId.make("remote-parent-run-1");
      const run = {
        id: runId,
        threadId: parent,
        ordinal: 1,
        providerInstanceId: instanceId,
        modelSelection,
        providerThreadId: null,
        userMessageId: MessageId.make("remote-parent-message"),
        rootNodeId: NodeId.make("remote-parent-node"),
        activeAttemptId: null,
        status: "running",
        requestedAt: at(1),
        startedAt: at(1),
        completedAt: null,
        checkpointId: null,
        contextHandoffId: null,
      };
      yield* write(parent, [
        {
          type: "node.updated",
          runId,
          nodeId: run.rootNodeId,
          payload: {
            id: run.rootNodeId,
            threadId: parent,
            runId,
            parentNodeId: null,
            rootNodeId: run.rootNodeId,
            kind: "root_turn",
            status: "running",
            countsForRun: true,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt: at(1),
            completedAt: null,
          },
        },
        { type: "run.updated", runId, nodeId: run.rootNodeId, payload: run },
      ]);
      yield* orchestrator.dispatch({
        type: "delegated_task.remote.request",
        commandId: CommandId.make("remote-request"),
        parentThreadId: parent,
        parentRunId: runId,
        parentNodeId: run.rootNodeId,
        task: "Run the suite on the box",
        driver,
        modelSelection,
        remoteChild: {
          environmentId: EnvironmentId.make("environment:box"),
          threadId: ThreadId.make("thread:on-the-box"),
          label: "Box",
        },
      });
      yield* write(parent, [
        {
          type: "run.updated",
          runId,
          nodeId: run.rootNodeId,
          payload: { ...run, status: "completed", completedAt: at(2) },
        },
      ]);
      const fork = ThreadId.make("remote-parent-fork");
      const makeFork = orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("remote-parent-fork"),
        sourceThreadId: parent,
        targetThreadId: fork,
        sourcePoint: { type: "run", runId },
        createdBy: "user",
        creationSource: "web",
      });
      if (!duringStartup) yield* makeFork;
      const eventSink = yield* EventSinkV2;
      const forked = yield* Deferred.make<void>();
      // During startup the fork lands just before the follower reads its starting sequence.
      const { current } = yield* follow({
        latestSequence: duringStartup
          ? makeFork.pipe(
              Effect.orDie,
              Effect.andThen(eventSink.latestSequence()),
              Effect.tap(() => Deferred.succeed(forked, undefined)),
            )
          : eventSink.latestSequence(),
      });
      if (duringStartup) yield* Deferred.await(forked);
      // A → B → C, then B is deleted: C still inherits A's rows through B.
      let watched = fork;
      if (throughDeleted) {
        const forkRun = yield* turn(fork, 1, "fork-message", 3);
        watched = ThreadId.make("remote-parent-fork-of-fork");
        yield* orchestrator.dispatch({
          type: "thread.fork",
          commandId: CommandId.make("remote-parent-fork-of-fork"),
          sourceThreadId: fork,
          targetThreadId: watched,
          sourcePoint: { type: "run", runId: forkRun },
          createdBy: "user",
          creationSource: "web",
        });
        yield* orchestrator.dispatch({
          type: "thread.delete",
          commandId: CommandId.make("delete-middle-fork"),
          threadId: fork,
        });
      }
      const taskId = (yield* orchestrator.getThreadProjection(parent)).subagents[0]!.id;
      yield* orchestrator.dispatch({
        type: "delegated_task.remote.complete",
        commandId: CommandId.make("remote-complete"),
        parentThreadId: parent,
        taskId,
        status: "failed",
        result: "The suite failed",
      });
      yield* current(parent);
      yield* current(watched);
      const failed = [`task:${taskId}:`];
      assert.isTrue((yield* lines(parent)).some((id) => id.startsWith(failed[0]!)));
      assert.deepEqual(yield* lines(watched), yield* lines(parent));
    }).pipe(Effect.scoped, Effect.provide(harness("promachos-remote-fork"))),
);

it.effect("a follower whose start or event stream fails restarts and misses nothing", () =>
  Effect.gen(function* () {
    const { turn, failedCommand, homeThread } = yield* history;
    const eventSink = yield* EventSinkV2;
    const threadId = ThreadId.make("promachos-restart");
    yield* homeThread(threadId);
    const first = yield* turn(threadId, 1, "message-1", 1);
    let startFailures = 1;
    let streamFailures = 1;
    const { current, restarted } = yield* follow({
      latestSequence: Effect.suspend((): Effect.Effect<number, FollowError> =>
        startFailures-- > 0
          ? Effect.fail(new InjectedFault({ at: "sequence read" }))
          : eventSink.latestSequence(),
      ),
      events: (afterSequence) =>
        streamFailures-- > 0
          ? Stream.fail(new InjectedFault({ at: "event stream" }))
          : eventSink.stream({ afterSequence }),
    });
    yield* Queue.take(restarted);
    yield* TestClock.adjust("1 second");
    yield* Queue.take(restarted);
    // The command fails while the follower waits to restart; it picks it up from its cursor.
    yield* failedCommand(threadId, first, "shell", 2);
    yield* TestClock.adjust("2 seconds");
    yield* current(threadId);
    assert.deepEqual(yield* lines(threadId), ["command:shell"]);
  }).pipe(Effect.scoped, Effect.provide(harness("promachos-restart"))),
);

it.effect("fresh events do not bring a failing refresh forward past its backoff", () =>
  Effect.gen(function* () {
    const { homeThread } = yield* history;
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const failing = ThreadId.make("promachos-failing");
    const healthy = ThreadId.make("promachos-healthy");
    yield* homeThread(failing);
    yield* homeThread(healthy);
    let attempts = 0;
    const flaky = ProjectionStore.ProjectionStoreV2.of({
      ...store,
      getThreadProjection: (id) =>
        id === failing
          ? Effect.suspend(() => {
              attempts += 1;
              return Effect.fail(new ProjectionStore.ProjectionStoreReadError({ threadId: id }));
            })
          : store.getThreadProjection(id),
    });
    const events = yield* Queue.unbounded<OrchestrationV2StoredEvent>();
    let sequence = 0;
    const touch = (threadId: ThreadId) =>
      Queue.offer(events, {
        sequence: ++sequence,
        event: { type: "subagent.updated", threadId },
      } as unknown as OrchestrationV2StoredEvent);
    const { current, retrying } = yield* follow({
      events: () => Stream.fromQueue(events),
    }).pipe(Effect.provideService(ProjectionStore.ProjectionStoreV2, flaky));
    yield* touch(failing);
    yield* Queue.take(retrying);
    for (let n = 0; n < 11; n += 1) yield* touch(failing);
    // The healthy thread's refresh comes after the eleven events, with the clock unchanged.
    yield* touch(healthy);
    yield* current(healthy);
    assert.equal(attempts, 1);
  }).pipe(Effect.scoped, Effect.provide(harness("promachos-backoff"))),
);

it.effect("a thread whose lines were never computed gets them when a client opens it", () =>
  Effect.gen(function* () {
    const { turn, failedCommand, homeThread } = yield* history;
    const threadId = ThreadId.make("promachos-never-computed");
    yield* homeThread(threadId);
    const first = yield* turn(threadId, 1, "message-1", 1);
    yield* failedCommand(threadId, first, "shell", 2);
    // The follower starts after this history, so no event of it reaches the follower.
    const { current, ensure } = yield* follow();
    const before = yield* (yield* ProjectionStore.ProjectionStoreV2).getThreadProjection(threadId);
    assert.isUndefined(before.thread.promachosFailureLines);
    yield* ensure(threadId);
    yield* current(threadId);
    assert.deepEqual(yield* lines(threadId), ["command:shell"]);
  }).pipe(Effect.scoped, Effect.provide(harness("promachos-lazy"))),
);

it.effect("an open while the follower has no cursor is redone once it has one", () =>
  Effect.gen(function* () {
    const { turn, failedCommand, homeThread } = yield* history;
    const eventSink = yield* EventSinkV2;
    const threadId = ThreadId.make("promachos-provisional");
    yield* homeThread(threadId);
    const first = yield* turn(threadId, 1, "message-1", 1);
    let startFailures = 1;
    const { current, ensure, restarted } = yield* follow({
      latestSequence: Effect.suspend((): Effect.Effect<number, FollowError> =>
        startFailures-- > 0
          ? Effect.fail(new InjectedFault({ at: "sequence read" }))
          : eventSink.latestSequence(),
      ),
    });
    yield* Queue.take(restarted);
    // A client opens the thread before the follower has a cursor: its lines are computed now.
    yield* ensure(threadId);
    yield* current(threadId);
    assert.deepEqual(yield* lines(threadId), []);
    // A command then fails before the follower takes its cursor, so no event replays it.
    yield* failedCommand(threadId, first, "shell", 2);
    yield* TestClock.adjust("1 second");
    yield* current(threadId);
    assert.deepEqual(yield* lines(threadId), ["command:shell"]);
  }).pipe(Effect.scoped, Effect.provide(harness("promachos-provisional"))),
);

it.effect(
  "walking forks searches the fork-source index at every step and never scans threads",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const plan = yield* sql.unsafe<{ readonly detail: string }>(
        `EXPLAIN QUERY PLAN ${FORKS_OF_SQL}`,
        ["any-thread"],
      );
      const steps = plan.map((row) => row.detail);
      assert.isFalse(
        steps.some((step) => /^SCAN fork\b/u.test(step)),
        steps.join("\n"),
      );
      // The seed and the recursive step each search the index.
      assert.isAtLeast(
        steps.filter((step) =>
          /^SEARCH fork USING INDEX fork_projection_threads_fork_source_idx\b/u.test(step),
        ).length,
        2,
        steps.join("\n"),
      );
      // A store a CLI opened before the server added the index still walks, only slower.
      yield* sql`DROP INDEX fork_projection_threads_fork_source_idx`;
      assert.deepEqual(yield* sql.unsafe(FORKS_OF_SQL, ["any-thread"]), []);
    }).pipe(Effect.provide(databaseLayer)),
);
