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
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadForkService from "../orchestration-v2/ThreadForkService.ts";
import {
  THREAD_HISTORY_PAGE_POLICY,
  THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
} from "../orchestration-v2/threadHistoryPaging.ts";
import { buildBoundedThreadStreamSnapshot } from "../orchestration-v2/ThreadStream.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import { refreshPromachosFailureLines } from "./failureLines.ts";

const at = (seconds: number) => DateTime.makeUnsafe(Date.UTC(2026, 11, 10, 10, 0, seconds));
const sourceId = ThreadId.make("promachos-source");
const instanceId = ProviderInstanceId.make("codex");
const thread = Schema.decodeSync(OrchestrationV2AppThread)({
  id: sourceId,
  projectId: "project-red-lines",
  title: "Red lines",
  providerInstanceId: instanceId,
  modelSelection: { instanceId, model: "gpt-5.4" },
  runtimeMode: "full-access",
  interactionMode: "default",
  prismRole: "promachos",
  branch: null,
  worktreePath: null,
  activeProviderThreadId: null,
  lineage: { rootThreadId: sourceId, parentThreadId: null, relationshipToParent: null },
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

it.effect(
  "a Promachos thread, its fork and its grandchild ship the red lines of their whole history",
  () =>
    Effect.gen(function* () {
      const services = yield* Layer.build(
        Layer.mergeAll(
          ProviderReplayHarness.layerWithRegistry(
            { name: "promachos-red-lines" },
            ProviderAdapterRegistry.layerFromAdapters([]),
            { runEffectWorker: false },
          ),
          OrchestrationEventStore.layer,
          ProjectStore.layer,
          ThreadForkService.layer,
          IdAllocator.layer,
        ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
      );
      const eventSink = Context.get(services, EventSinkV2);
      const projections = Context.get(services, ProjectionStore.ProjectionStoreV2);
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
      const turn = (threadId: ThreadId, ordinal: number, userMessageId: string, second: number) => {
        const runId = RunId.make(`${threadId}-run-${ordinal}`);
        return write(threadId, [
          {
            type: "run.created",
            runId,
            payload: {
              id: runId,
              threadId,
              ordinal,
              providerInstanceId: instanceId,
              modelSelection: { instanceId, model: "gpt-5.4" },
              providerThreadId: null,
              userMessageId: MessageId.make(userMessageId),
              rootNodeId: NodeId.make(`${runId}-node`),
              activeAttemptId: null,
              status: "completed",
              requestedAt: at(second),
              startedAt: at(second),
              completedAt: at(second),
              checkpointId: null,
              contextHandoffId: null,
            },
          },
        ]).pipe(Effect.as(runId));
      };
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

      // Turn 1: PR #7 fails and is reported; then a command fails and nobody answers it.
      yield* write(sourceId, [{ type: "thread.created", payload: thread }]);
      const first = yield* turn(sourceId, 1, "message-1", 1);
      yield* message(sourceId, "message-1", first, 1);
      yield* message(sourceId, "wake-7", first, 2, failedWake(7));
      yield* write(sourceId, [
        {
          type: "turn-item.updated",
          runId: first,
          payload: {
            ...item(sourceId, first, "report-7", 2, 3),
            type: "dynamic_tool",
            toolName: "mcp__t3-code__send_to_user",
            input: {},
            output: {
              statusLine: {
                kind: "failed",
                text: "#7 failed",
                job: { kind: "pull_request", id: "https://github.com/example/app/pull/7" },
              },
            },
          },
        },
      ]);
      yield* write(sourceId, [
        {
          type: "turn-item.updated",
          runId: first,
          payload: {
            ...item(sourceId, first, "shell", 3, 4),
            status: "failed",
            type: "command_execution",
            input: "pnpm dev",
          },
        },
      ]);
      // Fifty-two later turns push turn 1 out of the first history page.
      for (let ordinal = 2; ordinal <= 53; ordinal += 1) {
        const runId = yield* turn(sourceId, ordinal, `message-${ordinal}`, ordinal + 3);
        yield* message(sourceId, `message-${ordinal}`, runId, ordinal + 3);
        yield* write(sourceId, [
          {
            type: "turn-item.updated",
            runId,
            payload: {
              ...item(sourceId, runId, `reply-${ordinal}`, 1, ordinal + 3),
              type: "assistant_message",
              messageId: MessageId.make(`reply-${ordinal}`),
              text: `Reply ${ordinal}`,
              streaming: false,
            },
          },
        ]);
      }
      // PR #8 fails and its wake starts turn 54.
      const last = yield* turn(sourceId, 54, "wake-8", 58);
      yield* message(sourceId, "wake-8", last, 58, failedWake(8));

      const shipped = (threadId: ThreadId) =>
        Effect.gen(function* () {
          yield* refreshPromachosFailureLines(threadId).pipe(Effect.provide(services));
          const snapshot = yield* projections.getThreadSnapshotWindow(threadId, {
            rowLimit: THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
            userTurnLimit: THREAD_HISTORY_PAGE_POLICY.maxUserTurns,
          });
          const item = buildBoundedThreadStreamSnapshot(snapshot);
          const shownIds = [
            ...item.projection.turnItems,
            ...item.projection.visibleTurnItems.map((row) => row.item),
          ].map((shown) => String(shown.id));
          return {
            lines: (item.projection.thread.promachosFailureLines ?? []).map((line) => line.id),
            pagedOut: !shownIds.includes("shell") && !shownIds.includes("report-7"),
            record: item.projection.thread.pullRequestFailures,
          };
        });
      const expected = ["command:shell", "pull_request:wake-8:github.com/example/app#8"];
      const source = yield* shipped(sourceId);
      assert.isTrue(source.pagedOut);
      assert.deepEqual(source.lines, expected);
      assert.isUndefined(source.record);

      const fork = (from: ThreadId, runId: RunId, id: string) =>
        Effect.gen(function* () {
          const projection = yield* projections.getThreadProjection(from);
          const { targetThread } = yield* Context.get(
            services,
            ThreadForkService.ThreadForkServiceV2,
          ).plan({
            sourceProjection: projection,
            sourceRun: projection.runs.find((run) => run.id === runId)!,
            sourceProviderThread: undefined,
            canonicalSourcePoint: { threadId: from, runId },
            transferId: ContextTransferId.make(`transfer-${id}`),
            targetThreadId: ThreadId.make(id),
            createdBy: "user",
            creationSource: "web",
            createdAt: at(59),
          });
          yield* write(targetThread.id, [{ type: "thread.created", payload: targetThread }]);
          return targetThread.id;
        });
      const child = yield* fork(sourceId, last, "promachos-fork");
      const childRun = yield* turn(child, 1, "fork-message", 59);
      yield* message(child, "fork-message", childRun, 59);
      const childShipped = yield* shipped(child);
      assert.deepEqual(childShipped.lines, expected);
      const grandchild = yield* fork(child, childRun, "promachos-grandchild");
      assert.deepEqual((yield* shipped(grandchild)).lines, expected);
    }).pipe(Effect.scoped),
);
