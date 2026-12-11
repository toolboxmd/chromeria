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

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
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
const run = (ordinal: number, completedAt: DateTime.Utc) => ({
  id: RunId.make(`run-${ordinal}`),
  threadId,
  ordinal,
  providerInstanceId: instanceId,
  modelSelection: { instanceId, model: "gpt-5.4" },
  providerThreadId: null,
  userMessageId: MessageId.make(`message-${ordinal}`),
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
    yield* write([failedWake(13, 1)]);
    yield* write([{ type: "run.created", runId: RunId.make("run-2"), payload: run(2, at(5)) }]);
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
