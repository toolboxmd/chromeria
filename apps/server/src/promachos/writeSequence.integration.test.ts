import { assert, it } from "@effect/vitest";
import {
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
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderRuntimeRecovery from "../orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";

const now = DateTime.makeUnsafe("2026-12-10T10:00:00.000Z");
const threadId = ThreadId.make("thread-crash");
const runId = RunId.make("run-crash");
const instanceId = ProviderInstanceId.make("codex");
const thread = Schema.decodeSync(OrchestrationV2AppThread)({
  id: threadId,
  projectId: "project-crash",
  title: "Crash",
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
  createdAt: now,
  updatedAt: now,
  archivedAt: null,
  settledOverride: null,
  settledAt: null,
  lastVisitedAt: null,
  deletedAt: null,
});
const itemBase = {
  threadId,
  runId,
  nodeId: null,
  providerThreadId: null,
  providerTurnId: null,
  nativeItemRef: null,
  parentItemId: null,
  title: null,
  startedAt: now,
  completedAt: null,
  updatedAt: now,
};

it.effect(
  "replies and status lines keep their first write through crash recovery, re-emits, streaming and Stop",
  () =>
    Effect.gen(function* () {
      const runtime = ProviderReplayHarness.layerWithRegistry(
        { name: "write-sequence-crash" },
        ProviderAdapterRegistry.layerFromAdapters([]),
        { runEffectWorker: false },
      );
      const services = yield* Layer.build(
        Layer.mergeAll(runtime, OrchestrationEventStore.layer, ProjectStore.layer).pipe(
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      );
      const eventSink = Context.get(services, EventSinkV2);
      const projections = Context.get(services, ProjectionStore.ProjectionStoreV2);
      let written = 0;
      const write = (events: ReadonlyArray<Record<string, unknown>>) =>
        eventSink.write({
          events: events.map((event) => ({
            id: EventId.make(`event-${++written}`),
            threadId,
            occurredAt: now,
            ...event,
          })) as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
        });
      yield* write([{ type: "thread.created", payload: thread }]);
      yield* write([
        {
          type: "run.created",
          runId,
          payload: {
            id: runId,
            threadId,
            ordinal: 1,
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "gpt-5.4" },
            providerThreadId: null,
            userMessageId: MessageId.make("message-crash"),
            rootNodeId: NodeId.make("node-crash"),
            activeAttemptId: null,
            status: "running",
            requestedAt: now,
            startedAt: now,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
      ]);
      // The agent sends partial text, then a command fails, then the process dies.
      yield* write([
        {
          type: "turn-item.updated",
          runId,
          payload: {
            ...itemBase,
            id: TurnItemId.make("reply"),
            ordinal: 1,
            status: "running",
            type: "assistant_message",
            messageId: MessageId.make("reply"),
            text: "Starting the dev server",
            streaming: true,
          },
        },
      ]);
      yield* write([
        {
          type: "turn-item.updated",
          runId,
          payload: {
            ...itemBase,
            id: TurnItemId.make("shell"),
            ordinal: 2,
            status: "failed",
            completedAt: now,
            type: "command_execution",
            input: "pnpm dev",
            exitCode: 1,
          },
        },
      ]);
      const before = (yield* projections.getTurnItem({
        threadId,
        itemId: TurnItemId.make("reply"),
      }))?.writeSequence;
      const failedAt = (yield* projections.getTurnItem({
        threadId,
        itemId: TurnItemId.make("shell"),
      }))?.writeSequence;

      const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService.pipe(
        Effect.provide(
          ProviderRuntimeRecovery.layer.pipe(
            Layer.provide(Layer.mergeAll(ServerSettings.layerTest(), IdAllocator.layer)),
            Layer.provide(Layer.succeedContext(services)),
          ),
        ),
      );
      yield* recovery.reconcile("startup");

      const reply = yield* projections.getTurnItem({ threadId, itemId: TurnItemId.make("reply") });
      assert.equal(reply?.status, "cancelled");
      assert.isNumber(before);
      assert.isNumber(failedAt);
      // A reply keeps its first write, so the cancelled reply still reads as begun before the failure.
      assert.equal(reply?.writeSequence, before);
      assert.isBelow(reply!.writeSequence!, failedAt!);

      // A completed status line re-emitted with the same output and fresh timestamps keeps the
      // sequence it was written at, so it reports nothing new.
      const statusLine = (updatedAt: DateTime.Utc) => ({
        type: "turn-item.updated",
        runId,
        payload: {
          ...itemBase,
          id: TurnItemId.make("status"),
          ordinal: 3,
          status: "completed",
          completedAt: updatedAt,
          updatedAt,
          type: "dynamic_tool",
          toolName: "mcp__t3-code__send_to_user",
          input: {},
          output: { statusLine: { kind: "failed", text: "PR 1 failed" } },
        },
      });
      yield* write([statusLine(now)]);
      const reported = (yield* projections.getTurnItem({
        threadId,
        itemId: TurnItemId.make("status"),
      }))?.writeSequence;
      yield* write([statusLine(DateTime.makeUnsafe("2026-12-10T11:00:00.000Z"))]);
      const reEmitted = yield* projections.getTurnItem({
        threadId,
        itemId: TurnItemId.make("status"),
      });
      assert.isNumber(reported);
      assert.equal(reEmitted?.updatedAt.epochMilliseconds, Date.parse("2026-12-10T11:00:00.000Z"));
      assert.equal(reEmitted?.writeSequence, reported);

      // A reply streaming when a background command fails grows and completes after it, and a
      // status line begun before the failure completes after it; both keep their first write.
      const replyItem = (id: string, ordinal: number, status: string, text: string) => ({
        type: "turn-item.updated",
        runId,
        payload: {
          ...itemBase,
          id: TurnItemId.make(id),
          ordinal,
          status,
          ...(status === "running" ? {} : { completedAt: now }),
          type: "assistant_message",
          messageId: MessageId.make(id),
          text,
          streaming: status === "running",
        },
      });
      const statusItem = (status: string) => ({
        type: "turn-item.updated",
        runId,
        payload: {
          ...itemBase,
          id: TurnItemId.make("status-2"),
          ordinal: 5,
          status,
          ...(status === "running" ? {} : { completedAt: now }),
          type: "dynamic_tool",
          toolName: "mcp__t3-code__send_to_user",
          input: {},
          ...(status === "running"
            ? {}
            : { output: { statusLine: { kind: "failed", text: "Done for now" } } }),
        },
      });
      yield* write([replyItem("streaming", 4, "running", "Watching")]);
      yield* write([statusItem("running")]);
      yield* write([replyItem("interrupted", 6, "running", "Looking")]);
      const begun = (id: string) =>
        projections
          .getTurnItem({ threadId, itemId: TurnItemId.make(id) })
          .pipe(Effect.map((item) => item?.writeSequence));
      const streamingAt = yield* begun("streaming");
      const statusAt = yield* begun("status-2");
      const interruptedAt = yield* begun("interrupted");
      yield* write([
        {
          type: "turn-item.updated",
          runId,
          payload: {
            ...itemBase,
            id: TurnItemId.make("watcher"),
            ordinal: 7,
            status: "failed",
            completedAt: now,
            type: "command_execution",
            input: "pnpm watch",
            exitCode: 1,
          },
        },
      ]);
      const watcherFailedAt = yield* begun("watcher");
      yield* write([replyItem("streaming", 4, "completed", "Watching. All good so far.")]);
      yield* write([statusItem("completed")]);
      // A Stop cascade rewrites the open reply to interrupted.
      yield* write([replyItem("interrupted", 6, "interrupted", "Looking")]);
      for (const [id, first] of [
        ["streaming", streamingAt],
        ["status-2", statusAt],
        ["interrupted", interruptedAt],
      ] as const) {
        const item = yield* projections.getTurnItem({ threadId, itemId: TurnItemId.make(id) });
        assert.isNumber(first, id);
        assert.equal(item?.writeSequence, first, id);
        assert.isBelow(item!.writeSequence!, watcherFailedAt!, id);
      }
    }).pipe(Effect.scoped),
);
