import * as AssetSigner from "../assets/AssetSigner.ts";
import { layerFixtureHostServices } from "./PeerWorkflow.fixture.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import type * as Adapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";

import * as AttachmentStaging from "../assets/AttachmentStaging.ts";
import * as AttachmentClaims from "../orchestration-v2/AttachmentClaims.ts";
import * as Invocation from "../mcp/McpInvocationContext.ts";
import { PeerAttachmentUploadResult } from "@t3tools/contracts/peerAttachments";
import * as Queue from "effect/Queue";
import * as Function from "effect/Function";
import * as AttachmentUpload from "../assets/AttachmentUpload.ts";
import { resolveAttachmentPathById } from "../attachmentStore.ts";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as PeerTaskLifecycle from "./PeerTaskLifecycle.ts";
import { makePeerSettlementRecorder } from "./PeerTaskSettlements.ts";
import { RecoveryWaitState } from "./recoveryWait.ts";
import { errorFor } from "../prism/recovery.testkit.ts";
import * as RecoveryHistory from "../prism/RecoveryHistory.ts";
import * as RecoverySignals from "./recoveryWaitSignals.ts";
import { vi } from "vite-plus/test";
import * as Deferred from "effect/Deferred";
import * as Ref from "effect/Ref";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as Tracer from "effect/Tracer";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpBody from "effect/http/HttpBody";
import * as Schema from "effect/Schema";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  type RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  ORCHESTRATION_V2_BACKGROUND_WORK_RUNNING_CODE,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import { PeerTaskObservation } from "@t3tools/contracts/peerTask";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import { sha256 } from "@noble/hashes/sha2";
import * as Hex from "effect/encoding/Hex";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { isThreadRetired } from "../childThreads/retirement.ts";
import * as PeerMcpClient from "./PeerMcpClient.ts";
import * as RemoteDelegation from "./RemoteDelegation.ts";
import { descriptorOf, linkTo } from "./PeerLinks.testkit.ts";
import * as Config from "../config.ts";
import * as Secrets from "../auth/ServerSecretStore.ts";
import * as Runtime from "../../testkit/ProviderReplayHarness.ts";
import * as Adapters from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { ProjectToolkit } from "../mcp/toolkits/project/tools.ts";
import {
  activate,
  activeProvider,
  automationAdapter,
  automationReply,
  automationWorkspace,
  awaitAutomationRunning,
  finishAutomationRun,
  adapter,
  attachedChild,
  caller,
  decodeAutomationScheduleReceipt,
  decodeDiscardUpload,
  decodeSavedPngReceipt,
  decodeTaskReceipt,
  delegate,
  drainStops,
  finishLifecycleRun,
  instanceId,
  json,
  makeNode,
  nativeCall,
  nativeInvalidParams,
  seedParent,
  selection,
  type Node,
} from "./PeerWorkflow.fixture.ts";

const decodePeerTaskObservation = Schema.decodeUnknownEffect(PeerTaskObservation);

/** Waits until the link's shared watch covers every task; a task holding a wait of its own fails it. */
const sharedWatchOnly = (node: Node, taskIds: ReadonlyArray<NodeId>) => {
  const uncovered = new Set<string>(taskIds);
  return Effect.gen(function* () {
    while (uncovered.size > 0)
      for (const taskId of yield* Queue.take(node.settledWatches)) uncovered.delete(taskId);
  }).pipe(
    Effect.raceFirst(
      Queue.take(node.quietWaitsHeld).pipe(
        Effect.repeat({ until: (taskId) => taskIds.includes(NodeId.make(taskId)) }),
        Effect.flatMap((taskId) => Effect.die(`Quiet job ${taskId} held a wait of its own.`)),
      ),
    ),
  );
};

const startDirectWork = (node: Node, childId: ThreadId, label: string) =>
  node.threads.dispatch({
    type: "message.dispatch",
    threadId: childId,
    commandId: CommandId.make(label),
    messageId: MessageId.make(label),
    text: "Later work",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "user",
    creationSource: "web",
  });

const directWork = (node: Node, childId: ThreadId, label: string) =>
  startDirectWork(node, childId, label).pipe(
    Effect.andThen(finishLifecycleRun(node, childId, label)),
  );

const lifecycleServices = Layer.merge(
  Layer.merge(NodeServices.layer, layerFixtureHostServices),
  DocumentText.layer.pipe(Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

const quietJobs = Effect.fn("quietJobs")(function* (
  name: string,
  options: { readonly legacySettledWatch?: boolean } = {},
) {
  const b = yield* makeNode(descriptorOf(`${name}-b`, "B"));
  const a = yield* makeNode(descriptorOf(`${name}-a`, "A"), "memory", options);
  yield* linkTo(a.links, b, "full-access");
  const parentId = ThreadId.make(`${name}-parent`);
  yield* seedParent(a, parentId);
  const recorded = (
    taskId: NodeId,
    predicate: (
      task: import("@t3tools/contracts/orchestrationV2").OrchestrationV2Subagent,
    ) => boolean,
  ) =>
    a.orchestrator
      .streamStoredEventsFrom({
        threadId: parentId,
        afterSequence: 0,
        eventType: "subagent.updated",
      })
      .pipe(
        Stream.filter(
          (stored) =>
            stored.event.type === "subagent.updated" &&
            stored.event.payload.id === taskId &&
            predicate(stored.event.payload),
        ),
        Stream.runHead,
        Effect.flatMap(Effect.fromOption),
      );
  /** Reads the job's result as its parent would, so its delivery stops holding later ones back. */
  const read = Effect.fn("quietJobs.read")(function* (taskId: NodeId) {
    const status = yield* readTaskResult(a, parentId, taskId);
    expect(status.isError, json(status.content)).not.toBe(true);
    const task = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
      (candidate) => candidate.id === taskId,
    );
    expect(["pending", "claimed"]).not.toContain(task?.completionDelivery?.state);
  });
  /** Delegates a job, lets its first run finish there and reads its result. */
  const finished = Effect.fn("quietJobs.finished")(function* (label: string) {
    const receipt = yield* nativeCall(a, parentId, "delegate_task", {
      task: `Job ${label}`,
      target: {
        environmentId: b.environmentId,
        projectId: b.project.id,
        providerInstanceId: instanceId,
        model: selection.model,
      },
      clientRequestId: label,
    });
    const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
    const childId = yield* attachedChild(a, parentId, taskId);
    yield* finishLifecycleRun(b, childId, label);
    yield* recorded(
      taskId,
      (task) =>
        task.result === label && task.remoteChild?.snapshot?.workState === "result_available",
    );
    yield* read(taskId);
    return { taskId, childId };
  });
  return { a, b, parentId, recorded, read, finished };
});

it.live(
  "lifecycle381: registered original plus two continuations retain exact results and replay after source restart",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("lifecycle-b", "B"), "disk");
        const a = yield* makeNode(descriptorOf("lifecycle-a", "A"), "disk");
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("lifecycle-parent");
        yield* seedParent(a, parentId);
        const reference = (number: number) => ({
          host: "github.com",
          repository: "toolboxmd/chromeria",
          kind: "issue" as const,
          number,
        });
        const receipt = yield* nativeCall(a, parentId, "delegate_task", {
          purposeIntent: { version: 1, intent: { type: "reference", reference: reference(381) } },
          task: "First result and two follow-ups",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: selection.model,
          },
          clientRequestId: "lifecycle381",
        });
        expect(receipt.isError, json(receipt.content)).not.toBe(true);
        const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
        const childId = yield* attachedChild(a, parentId, taskId);
        const negotiatedLaunch = (yield* a.threads.getThreadRecords(parentId, [
          "subagents",
        ])).subagents.find((task) => task.id === taskId)!.remoteChild!.launch!;
        expect(negotiatedLaunch.lifecycleVersion).toBe(1);

        const terminal = (label: string, status: "completed" | "failed" = "completed") =>
          finishLifecycleRun(b, childId, label, status);
        const observed = (label: string) =>
          a.orchestrator
            .streamStoredEventsFrom({
              threadId: parentId,
              afterSequence: 0,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === taskId &&
                  stored.event.payload.remoteChild?.latestResult?.text === label,
              ),
              Stream.runHead,
              Effect.flatMap(Effect.fromOption),
            );
        const original = yield* terminal("original381");
        yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                stored.event.payload.result === "original381",
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        const completion = (runId: string, number: number) =>
          Effect.gen(function* () {
            const records = yield* a.threads.getThreadRecords(parentId, ["subagents", "runs"]);
            const task = records.subagents.find((task) => task.id === taskId)!;
            expect(task.completionSource?.runId).toBe(runId);
            expect(task.completionSource?.purpose.scope).toEqual({
              type: "single",
              reference: reference(number),
            });
            const delivery = records.runs
              .flatMap((run) => run.delegatedCompletion?.delivery ?? [])
              .find((delivery) => delivery.taskIds.includes(taskId));
            expect(delivery?.purposeCauses).toEqual([{ taskId, ...task.completionSource }]);
            return { task, delivery: delivery! };
          });
        const originalCompletion = yield* completion(original, 381);
        const first = yield* nativeCall(a, parentId, "task_status", { taskId });
        expect(first.structuredContent).toMatchObject({
          childThreadId: null,
          summary: "original381",
          latestTerminalRunId: original,
          latestTerminalSummary: "original381",
        });
        const send1 = yield* nativeCall(a, parentId, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: childId,
          message: "Continue once",
          purposeIntent: { version: 1, intent: { type: "reference", reference: reference(379) } },
          clientRequestId: "continue381-1",
        });
        expect(send1.isError, json(send1.content)).not.toBe(true);
        yield* Ref.set(a.dropAckResponses, 1);
        const second = yield* terminal("second381");
        yield* observed("second381");
        const secondCompletion = yield* completion(second, 379);
        expect(secondCompletion.task.purpose).toEqual(originalCompletion.task.purpose);
        expect(secondCompletion.task.result).toBe("original381");
        expect(secondCompletion.task.remoteChild?.runId).toBe(original);
        expect(secondCompletion.task.remoteChild?.originalResult).toEqual(
          originalCompletion.task.remoteChild?.originalResult,
        );
        expect(secondCompletion.task.completionSource?.purpose.provenance).toEqual({
          type: "delegated_completion",
          operationIds: [`remote:${b.environmentId}:${childId}:${second}`],
        });
        expect(secondCompletion.task.remoteChild?.latestResult?.purposeScope).toEqual({
          type: "single",
          reference: reference(379),
        });
        const secondStatus = yield* nativeCall(a, parentId, "task_status", { taskId });
        expect(secondStatus.structuredContent).toMatchObject({
          summary: "original381",
          latestTerminalRunId: second,
          latestTerminalSummary: "second381",
        });
        const send2 = yield* nativeCall(a, parentId, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: childId,
          message: "Continue twice",
          purposeIntent: { version: 1, intent: { type: "reference", reference: reference(379) } },
          clientRequestId: "continue381-2",
        });
        expect(send2.isError, json(send2.content)).not.toBe(true);
        yield* Deferred.await(a.ackResponseLost);
        yield* a.stopConnections;
        const third = yield* terminal("third381", "failed");
        const reconnected = yield* a.reconnect();
        const resumed = Context.get(reconnected.services, RemoteDelegation.RemoteDelegation);
        yield* resumed.start();
        yield* observed("third381");
        yield* completion(third, 379);
        const sql = Context.get(a.database, SqlClient.SqlClient);
        const deliveries = yield* sql<{
          message_id: string;
          run_id: string;
        }>`SELECT DISTINCT json_extract(payload_json, '$.delegatedCompletion.delivery.messageId') AS message_id, json_extract(payload_json, '$.delegatedCompletion.delivery.purposeCauses[0].runId') AS run_id FROM orchestration_events WHERE stream_id=${parentId} AND event_type='run.updated' AND json_extract(payload_json, '$.delegatedCompletion.delivery.purposeCauses[0].taskId')=${taskId}`;
        expect(deliveries.filter((row) => row.run_id === second)).toEqual([
          { message_id: secondCompletion.delivery.messageId, run_id: second },
        ]);
        expect(deliveries.filter((row) => row.run_id === original)).toEqual([
          { message_id: originalCompletion.delivery.messageId, run_id: original },
        ]);
        const status = yield* nativeCall(a, parentId, "task_status", { taskId });
        expect(status.structuredContent).toMatchObject({
          childThreadId: null,
          summary: "original381",
          latestTerminalRunId: third,
          latestTerminalSummary: "third381",
          latestTerminalStatus: "failed",
          remoteObservation: { originalRunId: original, availability: "current" },
        });
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("monitor-only381"),
          threadId: childId,
          messageId: MessageId.make("monitor-message381"),
          text: "Monitor bookkeeping",
          attachments: [],
          notification: {
            source: { kind: "monitor" },
            outcome: "updated",
            summary: "Monitor bookkeeping",
          },
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
        });
        const monitorRun = yield* finishLifecycleRun(b, childId, "monitor381");
        const monitor = (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.find(
          (run) => run.id === monitorRun,
        )!;
        const monitorTime = yield* DateTime.now;
        yield* b.sink.write({
          events: [
            {
              id: EventId.make("monitor-checkpoint-rewrite381"),
              type: "run.updated",
              threadId: childId,
              runId: monitorRun,
              occurredAt: monitorTime,
              payload: { ...monitor, completedAt: monitorTime },
            },
          ],
        });
        const throughMonitor = yield* b.threads.getThreadEventSequence(childId);
        yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                (stored.event.payload.remoteChild?.cursor ?? 0) >= throughMonitor,
            ),
            Stream.runHead,
          );
        const afterMonitor = (yield* a.threads.getThreadRecords(parentId, [
          "subagents",
        ])).subagents.find((task) => task.id === taskId)!;
        expect(afterMonitor.remoteChild?.launch).toEqual(negotiatedLaunch);
        expect(afterMonitor.remoteChild?.latestResult?.runId).toBe(third);
        expect(afterMonitor.remoteChild?.latestResult?.status).toBe("failed");
        expect(afterMonitor.remoteChild?.snapshot?.queuedRuns).toBe(0);
        const view = yield* resumed.view(parentId, taskId, 0);
        expect(view.environmentId).toBe(b.environmentId);
        expect(
          view.messages
            .filter((message) => message.role === "assistant")
            .map((message) => message.text),
        ).toEqual(["original381", "second381", "third381", "monitor381"]);
        expect(yield* a.orchestrator.getThreadShell(childId)).toBe(null);
        const control = reconnected.peers.taskLifecycle!;
        const pair = {
          parentEnvironmentId: a.environmentId,
          parentThreadId: parentId,
          taskId,
          childEnvironmentId: b.environmentId,
          childThreadId: childId,
          childRunId: null,
        };
        const generation = afterMonitor.remoteChild!.launch!.linkIdentity;
        const beforeText = yield* control(b.environmentId, generation, {
          pair,
          operation: { type: "snapshot", after: 0, wait: false },
        });
        if (beforeText.type !== "snapshot") return yield* Effect.die("Expected lifecycle snapshot");
        const originalMessage = (yield* b.threads.getThreadRecords(childId, ["messages"]))
          .messages[0]!;
        const textTime = yield* DateTime.now;
        yield* b.sink.write({
          events: [
            {
              id: EventId.make("text-only381"),
              type: "message.updated",
              threadId: childId,
              occurredAt: textTime,
              payload: {
                ...originalMessage,
                id: MessageId.make("text-only381"),
                runId: null,
                role: "system",
                text: "Stream-only update",
                createdAt: textTime,
                updatedAt: textTime,
              },
            },
          ],
        });
        const afterText = yield* control(b.environmentId, generation, {
          pair,
          operation: {
            type: "observe",
            after: afterMonitor.remoteChild!.cursor!,
            afterSnapshot: beforeText.snapshot.sequence,
            wait: false,
          },
        });
        expect(afterText).toMatchObject({
          type: "observation",
          observation: {
            cursor: afterMonitor.remoteChild!.cursor!,
            snapshot: { sequence: beforeText.snapshot.sequence },
          },
        });
        if (afterText.type !== "observation") return yield* Effect.die("Expected observation");
        expect(afterText.observation.result).toBeUndefined();
        const lateMessage = (yield* b.threads.getThreadRecords(childId, [
          "messages",
        ])).messages.find((message) => message.runId === original && message.role === "assistant")!;
        const lateTime = yield* DateTime.now;
        yield* b.sink.write({
          events: [
            {
              id: EventId.make("late-original-message381"),
              type: "message.updated",
              threadId: childId,
              runId: original,
              occurredAt: lateTime,
              payload: { ...lateMessage, text: "Late changed original text", updatedAt: lateTime },
            },
          ],
        });
        const originalIdentity = afterMonitor.remoteChild!.originalResult!;
        const originalPage = yield* control(b.environmentId, generation, {
          pair,
          operation: {
            type: "resultText",
            runId: originalIdentity.runId,
            eventId: originalIdentity.eventId,
            sequence: originalIdentity.sequence,
            textOffset: 0,
          },
        });
        expect(originalPage).toEqual({
          type: "resultText",
          text: "original381",
          nextTextOffset: null,
        });
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live("lifecycle381: finished jobs watching there never hold back a live job's Stop", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("quiet-b", "B"));
      const a = yield* makeNode(descriptorOf("quiet-a", "A"));
      yield* linkTo(a.links, b, "full-access");
      const parentId = ThreadId.make("quiet-parent");
      yield* seedParent(a, parentId);
      const delegate = (name: string) =>
        nativeCall(a, parentId, "delegate_task", {
          task: `Job ${name}`,
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: selection.model,
          },
          clientRequestId: `quiet-${name}`,
        }).pipe(
          Effect.flatMap((receipt) => decodeTaskReceipt(receipt.structuredContent)),
          Effect.map(({ taskId }) => taskId),
        );
      const recorded = (
        taskId: NodeId,
        predicate: (
          task: import("@t3tools/contracts/orchestrationV2").OrchestrationV2Subagent,
        ) => boolean,
      ) =>
        a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                predicate(stored.event.payload),
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
      // More finished jobs than there are peer request permits.
      const finished: Array<NodeId> = [];
      for (let n = 0; n < 9; n++) {
        const taskId = yield* delegate(`finished-${n}`);
        yield* finishLifecycleRun(b, yield* attachedChild(a, parentId, taskId), `finished-${n}`);
        yield* recorded(
          taskId,
          (task) =>
            task.result === `finished-${n}` &&
            task.remoteChild?.snapshot?.workState === "result_available",
        );
        finished.push(taskId);
      }
      const liveId = yield* delegate("live");
      yield* attachedChild(a, parentId, liveId);
      // Each finished job's next wait finds nothing new there and holds on.
      yield* Ref.set(a.quietWaits, new Set(finished));
      yield* a.stopConnections;
      const reconnected = yield* a.reconnect();
      const resumed = Context.get(reconnected.services, RemoteDelegation.RemoteDelegation);
      yield* resumed.start();
      yield* resumed.requestStop(parentId, liveId, "quiet-live-stop", undefined);
      yield* recorded(liveId, (task) => task.remoteChild?.stop?.state === "acknowledged");
    }),
  ).pipe(
    Effect.provide(
      Layer.merge(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live("lifecycle381: a stopped job with new work there is not held back by finished jobs", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("restarted-b", "B"));
      const a = yield* makeNode(descriptorOf("restarted-a", "A"));
      yield* linkTo(a.links, b, "full-access");
      const parentId = ThreadId.make("restarted-parent");
      yield* seedParent(a, parentId);
      const delegate = (name: string) =>
        nativeCall(a, parentId, "delegate_task", {
          task: `Job ${name}`,
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: selection.model,
          },
          clientRequestId: `restarted-${name}`,
        }).pipe(
          Effect.flatMap((receipt) => decodeTaskReceipt(receipt.structuredContent)),
          Effect.map(({ taskId }) => taskId),
        );
      const recorded = (
        taskId: NodeId,
        predicate: (
          task: import("@t3tools/contracts/orchestrationV2").OrchestrationV2Subagent,
        ) => boolean,
      ) =>
        a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                predicate(stored.event.payload),
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
      const stoppedId = yield* delegate("stopped");
      const childId = yield* attachedChild(a, parentId, stoppedId);
      yield* activate(b, childId);
      const cancelled = yield* nativeCall(a, parentId, "task_cancel", {
        taskId: stoppedId,
        clientRequestId: "restarted-stop",
      });
      expect(cancelled.isError, json(cancelled.content)).not.toBe(true);
      yield* recorded(stoppedId, (task) => task.remoteChild?.stop?.state === "acknowledged");
      yield* drainStops(b);
      yield* recorded(stoppedId, (task) => task.remoteChild?.stop?.state === "confirmed");
      // Fresh direct input there after the confirmed Stop is independent later work.
      yield* b.threads.dispatch({
        type: "message.dispatch",
        threadId: childId,
        commandId: CommandId.make("restarted-later-work"),
        messageId: MessageId.make("restarted-later-work"),
        text: "Independent later work",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* recorded(
        stoppedId,
        (task) =>
          task.remoteChild?.stop?.state === "confirmed" &&
          task.remoteChild.snapshot !== undefined &&
          task.remoteChild.snapshot.workState !== "result_available",
      );
      // Finished and read jobs, which share one watch there instead of holding permits.
      const finished: Array<NodeId> = [];
      for (let n = 0; n < 8; n++) {
        const taskId = yield* delegate(`finished-${n}`);
        yield* finishLifecycleRun(b, yield* attachedChild(a, parentId, taskId), `finished-${n}`);
        yield* recorded(
          taskId,
          (task) =>
            task.result === `finished-${n}` &&
            task.remoteChild?.snapshot?.workState === "result_available",
        );
        yield* readTaskResult(a, parentId, taskId);
        finished.push(taskId);
      }
      yield* Ref.set(a.quietWaits, new Set(finished));
      yield* a.stopConnections;
      const reconnected = yield* a.reconnect();
      yield* Context.get(reconnected.services, RemoteDelegation.RemoteDelegation).start();
      yield* sharedWatchOnly(a, finished);
      yield* finishLifecycleRun(b, childId, "restarted-later-result");
      yield* recorded(
        stoppedId,
        (task) => task.remoteChild?.latestResult?.text === "restarted-later-result",
      );
    }),
  ).pipe(
    Effect.provide(
      Layer.merge(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live(
  "lifecycle593: a quiet job holds no wait of its own, yet direct work, a follow-up and a Stop there still reach it",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { a, b, parentId, recorded, read, finished } = yield* quietJobs("watch");
        const { taskId, childId } = yield* finished("watch-first");
        yield* Ref.set(a.quietWaits, new Set([taskId]));
        yield* sharedWatchOnly(a, [taskId]);
        yield* Ref.set(a.quietWaits, new Set());
        const rejoined = Queue.clear(a.settledWatches).pipe(
          Effect.andThen(sharedWatchOnly(a, [taskId])),
        );
        const settledCursor = (yield* a.threads.getThreadRecords(parentId, [
          "subagents",
        ])).subagents.find((task) => task.id === taskId)!.remoteChild!.cursor!;

        // A monitor message sent straight to the child there.
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("watch-monitor"),
          threadId: childId,
          messageId: MessageId.make("watch-monitor"),
          text: "Monitor bookkeeping",
          attachments: [],
          notification: {
            source: { kind: "monitor" },
            outcome: "updated",
            summary: "Monitor bookkeeping",
          },
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
        });
        yield* finishLifecycleRun(b, childId, "watch-monitor");
        // The monitor run yields no result; its end still moves the observed cursor.
        yield* recorded(taskId, (task) => (task.remoteChild?.cursor ?? 0) > settledCursor);
        yield* rejoined;

        // A follow-up forwarded through the link.
        const sent = yield* nativeCall(a, parentId, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: childId,
          message: "Continue",
          clientRequestId: "watch-follow-up",
        });
        expect(sent.isError, json(sent.content)).not.toBe(true);
        yield* finishLifecycleRun(b, childId, "watch-follow-up");
        yield* recorded(
          taskId,
          (task) => task.remoteChild?.latestResult?.text === "watch-follow-up",
        );
        yield* read(taskId);
        yield* rejoined;

        // A later Stop.
        const cancelled = yield* nativeCall(a, parentId, "task_cancel", {
          taskId,
          clientRequestId: "watch-stop",
        });
        expect(cancelled.isError, json(cancelled.content)).not.toBe(true);
        yield* recorded(taskId, (task) => task.remoteChild?.stop?.state === "acknowledged");
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live(
  "lifecycle593: restart puts quiet jobs back on the shared watch, not on waits of their own",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { a, b, recorded, finished } = yield* quietJobs("restart-watch");
        const jobs = [
          yield* finished("restart-watch-0"),
          yield* finished("restart-watch-1"),
          yield* finished("restart-watch-2"),
        ];
        const taskIds = jobs.map((job) => job.taskId);
        yield* Ref.set(a.quietWaits, new Set(taskIds));
        yield* a.stopConnections;
        yield* Queue.clear(a.settledWatches);
        const reconnected = yield* a.reconnect();
        yield* Context.get(reconnected.services, RemoteDelegation.RemoteDelegation).start();
        yield* sharedWatchOnly(a, taskIds);
        yield* Ref.set(a.quietWaits, new Set());
        yield* directWork(b, jobs[1]!.childId, "restart-watch-later");
        yield* recorded(
          jobs[1]!.taskId,
          (task) => task.remoteChild?.latestResult?.text === "restart-watch-later",
        );
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live(
  "lifecycle593: a destination without the shared watch keeps following quiet jobs one by one",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { a, b, recorded, finished } = yield* quietJobs("legacy-watch", {
          legacySettledWatch: true,
        });
        const { taskId, childId } = yield* finished("legacy-watch-first");
        yield* Queue.take(a.settledWatches).pipe(
          Effect.repeat({ until: (watched) => watched.includes(taskId) }),
        );
        yield* directWork(b, childId, "legacy-watch-later");
        yield* recorded(
          taskId,
          (task) => task.remoteChild?.latestResult?.text === "legacy-watch-later",
        );
        // One refused attempt; the job then followed on its own instead of asking again.
        expect(yield* Queue.size(a.settledWatches)).toBe(0);
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live(
  "lifecycle381: delayed first observation after conversation revert uses the completing purpose",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const started: Array<Adapter.ProviderAdapterTurnInput> = [];
        const opened: Array<Adapter.ProviderAdapterOpenSessionInput> = [];
        const external = automationAdapter(started, opened, (turn, events) =>
          automationReply(turn, events, `Actual result ${turn.runOrdinal}`),
        );
        const rolledBack: Array<Adapter.ProviderAdapterRollbackThreadInput> = [];
        const providerAdapter: Adapter.ProviderAdapter["Service"] = {
          ...external,
          openSession: (input) =>
            external.openSession(input).pipe(
              Effect.map((session) => ({
                ...session,
                rollbackThread: (input) =>
                  Effect.sync(() => {
                    rolledBack.push(input);
                    return {
                      providerThread: input.providerThread,
                      providerTurns: [],
                      messages: [],
                      runtimeRequests: [],
                    };
                  }),
              })),
            ),
        };
        const b = yield* makeNode(descriptorOf("first-observed-b", "B"), "disk", {
          productionKernel: true,
          ownerWorkspace: yield* automationWorkspace,
          providerAdapter,
        });
        const a = yield* makeNode(descriptorOf("first-observed-a", "A"), "disk");
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("first-observed-parent");
        yield* seedParent(a, parentId);
        const scope = (number: number) => ({
          type: "single" as const,
          reference: {
            host: "github.com",
            repository: "toolboxmd/chromeria",
            kind: "issue" as const,
            number,
          },
        });
        const launched = yield* nativeCall(a, parentId, "delegate_task", {
          task: "Observe the actual completion purpose",
          clientRequestId: "first-observed-delegate",
          purposeIntent: {
            version: 1,
            intent: { type: "reference", reference: scope(381).reference },
          },
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: selection.model,
          },
        });
        expect(launched.isError, json(launched.content)).not.toBe(true);
        const { taskId } = yield* decodeTaskReceipt(launched.structuredContent);
        const childId = yield* attachedChild(a, parentId, taskId);
        const before = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
          (task) => task.id === taskId,
        )!;
        expect(before.result).toBeNull();
        expect(before.purpose?.scope).toEqual(scope(381));
        yield* a.stopConnections;
        // Restore native authorization transport without restarting result observation.
        const connection = yield* a.reconnect();
        yield* connection.peers.start;
        yield* connection.peers.requireTaskLifecycle!(b.environmentId);
        const firstRun = (yield* b.threads.getThreadRecords(childId, ["runs"])).runs[0]!;
        yield* awaitAutomationRunning(b, childId);
        yield* finishAutomationRun(b, childId, firstRun.id);
        const first = yield* b.orchestrator.getThreadProjection(childId);
        expect(started.map((turn) => turn.runId)).toContain(firstRun.id);
        expect(first.runs.find((run) => run.id === firstRun.id)?.purpose?.scope).toEqual(
          scope(381),
        );
        const checkpoint = first.checkpoints.find(
          (checkpoint) => checkpoint.appRunOrdinal === null && checkpoint.ordinalWithinScope === 0,
        )!;
        expect(checkpoint.status).toBe("ready");
        const rollbackId = CommandId.make("first-observed-conversation-revert");
        yield* b.threads.dispatch({
          type: "checkpoint.rollback",
          commandId: rollbackId,
          threadId: childId,
          checkpointId: checkpoint.id,
          scopeId: checkpoint.scopeId,
          restoreFiles: false,
        });
        yield* Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
        const rollbackEffects = yield* Context.get(
          b.runtime,
          EffectOutbox.EffectOutboxV2,
        ).listByCommandId(rollbackId);
        expect(
          rollbackEffects
            .filter((effect) => effect.request.type === "provider-thread.rollback")
            .map((effect) => effect.status),
        ).toEqual(["succeeded"]);
        expect(rolledBack).toHaveLength(1);
        expect(rolledBack[0]?.target.type).toBe("thread_start");
        expect(
          (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.find(
            (run) => run.id === firstRun.id,
          )?.status,
        ).toBe("rolled_back");
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("first-observed-human-r2"),
          threadId: childId,
          messageId: MessageId.make("first-observed-human-r2-message"),
          text: "New human work for Y after conversation revert",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
          purposeIntent: {
            version: 1,
            intent: { type: "reference", reference: scope(379).reference },
          },
        });
        const secondRun = (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.at(-1)!;
        expect(secondRun.id).not.toBe(firstRun.id);
        yield* awaitAutomationRunning(b, childId);
        yield* finishAutomationRun(b, childId, secondRun.id);
        expect(started.map((turn) => turn.runId)).toEqual([firstRun.id, secondRun.id]);
        expect(
          (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.find(
            (run) => run.id === secondRun.id,
          ),
        ).toMatchObject({ status: "completed", purpose: { scope: scope(379) } });
        const result = yield* connection.peers.taskLifecycle!(
          b.environmentId,
          before.remoteChild!.launch!.linkIdentity,
          {
            pair: {
              parentEnvironmentId: a.environmentId,
              parentThreadId: parentId,
              taskId,
              childEnvironmentId: b.environmentId,
              childThreadId: childId,
              childRunId: null,
            },
            operation: { type: "observe", after: before.remoteChild!.cursor ?? 0, wait: false },
          },
        );
        if (result.type !== "observation" || result.observation.result === undefined)
          return yield* Effect.die("Expected actual B terminal observation after revert");
        expect(result.observation.result).toMatchObject({
          runId: secondRun.id,
          purposeScope: scope(379),
        });
        expect(
          (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
            (task) => task.id === taskId,
          )?.result,
        ).toBeNull();
        yield* a.orchestrator.dispatch({
          type: "delegated_task.remote.complete",
          commandId: CommandId.make("first-observed-complete-r2"),
          parentThreadId: parentId,
          taskId,
          status: result.observation.result.status,
          result: result.observation.result.text,
          observation: result.observation,
        });
        const completed = yield* a.orchestrator.getThreadProjection(parentId);
        const task = completed.subagents.find((task) => task.id === taskId)!;
        expect(task.remoteChild?.latestResult?.runId).toBe(secondRun.id);
        expect(task.purpose).toEqual(before.purpose);
        expect(task.remoteChild?.launch).toEqual(before.remoteChild?.launch);
        expect(task.remoteChild?.originalResult).toEqual({
          runId: secondRun.id,
          eventId: result.observation.result.eventId,
          sequence: result.observation.result.sequence,
          status: "completed",
        });
        expect(task.completionSource?.runId).toBe(secondRun.id);
        expect(task.completionSource?.purpose.scope).toEqual(scope(379));
        const ownerRun = completed.runs.find((run) => run.id === task.runId)!;
        const delivery = ownerRun.delegatedCompletion!.delivery!;
        expect(delivery.purposeCauses).toEqual([
          { taskId, runId: secondRun.id, purpose: task.completionSource!.purpose },
        ]);
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("first-observed-parent-wake"),
          threadId: parentId,
          messageId: delivery.messageId,
          text: "R2 completion wake",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          delegatedCompletion: {
            parentRunId: ownerRun.id,
            generation: delivery.generation,
            taskIds: [taskId],
          },
        });
        const wake = (yield* a.threads.getThreadRecords(parentId, ["runs"])).runs.find(
          (run) => run.userMessageId === delivery.messageId,
        )!;
        expect(wake.purpose?.scope).toEqual(scope(379));
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live("lifecycle381: a valid old-peer result has unknown follow-up purpose", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("old-purpose-b", "B"));
      const a = yield* makeNode(descriptorOf("old-purpose-a", "A"));
      yield* linkTo(a.links, b, "full-access");
      const parentId = ThreadId.make("old-purpose-parent");
      yield* seedParent(a, parentId);
      const launched = yield* nativeCall(a, parentId, "delegate_task", {
        task: "Legacy purpose compatibility",
        prismRole: "researcher",
        clientRequestId: "old-purpose-delegate",
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        target: {
          environmentId: b.environmentId,
          projectId: b.project.id,
          providerInstanceId: instanceId,
          model: selection.model,
        },
      });
      expect(launched.isError, json(launched.content)).not.toBe(true);
      const { taskId } = yield* decodeTaskReceipt(launched.structuredContent);
      const childId = yield* attachedChild(a, parentId, taskId);
      const original = yield* finishLifecycleRun(b, childId, "old-purpose-original");
      yield* a.orchestrator
        .streamStoredEventsFrom({
          threadId: parentId,
          afterSequence: 0,
          eventType: "subagent.updated",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "subagent.updated" &&
              stored.event.payload.id === taskId &&
              stored.event.payload.result === "old-purpose-original",
          ),
          Stream.runHead,
          Effect.flatMap(Effect.fromOption),
        );
      yield* readTaskResult(a, parentId, taskId);
      const first = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
        (task) => task.id === taskId,
      )!;
      // Reconstruct only the peer reader, leaving observation admission to the real source
      // command owner. This prevents a current follower racing the old wire shape.
      yield* a.stopConnections;
      yield* b.threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("old-purpose-human-followup"),
        threadId: childId,
        messageId: MessageId.make("old-purpose-human-message"),
        text: "Human follow-up for another outcome",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
        purposeIntent: {
          version: 1,
          intent: {
            type: "reference",
            reference: {
              host: "github.com",
              repository: "toolboxmd/chromeria",
              kind: "issue",
              number: 379,
            },
          },
        },
      });
      const later = yield* finishLifecycleRun(b, childId, "old-purpose-later");
      const connection = yield* a.reconnect();
      const result = yield* connection.peers.taskLifecycle!(
        b.environmentId,
        first.remoteChild!.launch!.linkIdentity,
        {
          pair: {
            parentEnvironmentId: a.environmentId,
            parentThreadId: parentId,
            taskId,
            childEnvironmentId: b.environmentId,
            childThreadId: childId,
            childRunId: null,
          },
          operation: { type: "observe", after: first.remoteChild!.cursor!, wait: false },
        },
      );
      if (result.type !== "observation" || result.observation.result === undefined)
        return yield* Effect.die("Expected a valid destination result");
      expect(result.observation.result.runId).toBe(later);
      expect(result.observation.result.purposeScope).toMatchObject({
        type: "single",
        reference: { number: 379 },
      });
      const { purposeScope: _scope, ...oldResult } = result.observation.result;
      const observation = yield* decodePeerTaskObservation({
        ...result.observation,
        result: oldResult,
      });
      yield* a.orchestrator.dispatch({
        type: "delegated_task.remote.complete",
        commandId: CommandId.make("old-purpose-completion"),
        parentThreadId: parentId,
        taskId,
        status: oldResult.status,
        result: oldResult.text,
        observation,
      });
      const records = yield* a.threads.getThreadRecords(parentId, ["subagents", "runs"]);
      const task = records.subagents.find((task) => task.id === taskId)!;
      expect(task.completionSource?.runId).toBe(later);
      expect(task.completionSource?.purpose.scope).toEqual({
        type: "unscoped",
        reason: "unknown_cause",
      });
      expect(task.purpose).toEqual(first.purpose);
      expect(task.remoteChild?.runId).toBe(original);
      expect(task.remoteChild?.originalResult).toEqual(first.remoteChild?.originalResult);
      const delivery = records.runs
        .flatMap((run) => run.delegatedCompletion?.delivery ?? [])
        .find((delivery) => delivery.taskIds.includes(taskId));
      expect(delivery?.purposeCauses).toEqual([{ taskId, ...task.completionSource }]);
      const status = yield* nativeCall(a, parentId, "task_status", { taskId });
      expect(status.structuredContent).toMatchObject({
        latestTerminalRunId: later,
        summary: "old-purpose-original",
      });
    }),
  ).pipe(
    Effect.provide(
      Layer.merge(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live(
  "lifecycle381: stop keeps the checked generation across relink and retains actual mode policy",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("stop381-b", "B"));
        const a = yield* makeNode(descriptorOf("stop381-a", "A"));
        yield* linkTo(a.links, b, "full-access");
        const source = ThreadId.make("stop381-source");
        const target = ThreadId.make("stop381-existing-target");
        yield* seedParent(a, source);
        yield* seedParent(b, target);
        yield* a.forwarding.readThread(caller(a, source), b.environmentId, {
          threadId: target,
          view: "messages",
        });
        const checked = yield* a.links.get(b.environmentId).pipe(Effect.flatMap(Effect.fromOption));
        // The local caller checked the old link. Replacement happens before forward resolves it.
        yield* a.links.unlink(b.environmentId);
        yield* linkTo(a.links, b, "full-access");
        const replacement = yield* a.links
          .get(b.environmentId)
          .pipe(Effect.flatMap(Effect.fromOption));
        expect(replacement.launchIdentity).not.toBe(checked.launchIdentity);
        yield* a.forwarding.readThread(caller(a, source), b.environmentId, {
          threadId: target,
          view: "messages",
        });
        const before = yield* b.threads.getThreadRecords(target, ["runs"]);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const beforeEffects = yield* sql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id = ${target} ORDER BY effect_id`;
        const denied = yield* a.forwarding
          .interruptThread(
            caller(a, source),
            b.environmentId,
            { threadId: target, stop: true, clientRequestId: "generation-bound-stop381" },
            { expectedLinkIdentity: checked.launchIdentity },
          )
          .pipe(Effect.result);
        expect(denied._tag).toBe("Failure");
        const afterDenied = yield* b.threads.getThreadRecords(target, ["runs"]);
        expect(afterDenied.runs).toEqual(before.runs);
        expect(
          yield* sql<{
            effect_id: string;
          }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id = ${target} ORDER BY effect_id`,
        ).toEqual(beforeEffects);
        // Positive control: the same current grant and actual target can stop lawfully.
        yield* a.forwarding.interruptThread(
          caller(a, source),
          b.environmentId,
          { threadId: target, stop: true, clientRequestId: "generation-bound-stop381" },
          { expectedLinkIdentity: replacement.launchIdentity },
        );
        expect(
          (yield* b.threads.getThreadRecords(target, ["runs"])).runs.some(
            (run) => run.status === "running",
          ),
        ).toBe(false);
        const higher = ThreadId.make("stop381-higher-mode-target");
        yield* seedParent(b, higher);
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("stop381-lower-source"),
          threadId: source,
          runtimeMode: "auto",
        });
        const modeDenied = yield* a.forwarding
          .interruptThread(
            caller(a, source),
            b.environmentId,
            { threadId: higher, stop: true, clientRequestId: "mode-stop381" },
            { expectedLinkIdentity: replacement.launchIdentity },
          )
          .pipe(Effect.result);
        expect(modeDenied._tag).toBe("Failure");
        expect(
          (yield* b.threads.getThreadRecords(higher, ["runs"])).runs.some(
            (run) => run.status === "running",
          ),
        ).toBe(true);
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

/** Reads a finished task as its parent. The read settles the result only after its HTTP reply. */
const readTaskResult = Effect.fn("readTaskResult")(function* (
  node: Node,
  threadId: ThreadId,
  taskId: NodeId,
) {
  const status = yield* nativeCall(node, threadId, "task_status", { taskId });
  const undelivered = (task: OrchestrationV2Subagent | undefined) =>
    task?.completionDelivery?.state === "pending" || task?.completionDelivery?.state === "claimed";
  const afterSequence = yield* node.threads.getThreadEventSequence(threadId);
  const { subagents } = yield* node.threads.getThreadRecords(threadId, ["subagents"]);
  if (undelivered(subagents.find((task) => task.id === taskId)))
    yield* node.orchestrator
      .streamStoredEventsFrom({ threadId, afterSequence, eventType: "subagent.updated" })
      .pipe(
        Stream.filter(
          ({ event }) =>
            event.type === "subagent.updated" &&
            event.payload.id === taskId &&
            !undelivered(event.payload),
        ),
        Stream.runHead,
      );
  return status;
});

const nestedCompleted = (b: Node, childId: ThreadId, nestedId: NodeId, followUp?: string) =>
  b.orchestrator
    .streamStoredEventsFrom({
      threadId: childId,
      afterSequence: 0,
      eventType: "subagent.updated",
    })
    .pipe(
      Stream.filter(
        ({ event }) =>
          event.type === "subagent.updated" &&
          event.payload.id === nestedId &&
          event.payload.status === "completed" &&
          (followUp === undefined ||
            (event.payload.followUpResult ?? event.payload.remoteChild?.latestResult?.text) ===
              followUp),
      ),
      Stream.runHead,
    );

const observedJob = Effect.fn("observedJob")(function* (name: string) {
  const { a, b, parentId } = yield* quietJobs(name);
  const { taskId, childId } = yield* delegate(a, b, parentId, name);
  const task = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents[0]!;
  const connection = yield* a.reconnect();
  const observe = Effect.fn("observe")(function* (after: number, hasOriginalResult?: boolean) {
    const response = yield* connection.peers.taskLifecycle!(
      b.environmentId,
      task.remoteChild!.launch!.linkIdentity,
      {
        pair: {
          parentEnvironmentId: a.environmentId,
          parentThreadId: parentId,
          taskId,
          childEnvironmentId: b.environmentId,
          childThreadId: childId,
          childRunId: null,
        },
        operation: {
          type: "observe",
          after,
          wait: false,
          ...(hasOriginalResult === undefined ? {} : { hasOriginalResult }),
        },
      },
    );
    if (response.type !== "observation") return yield* Effect.die("Expected observation");
    return response.observation;
  });
  return { a, b, parentId, childId, observe };
});

it.live("keeps a settled result when a remote grandchild finishes while disconnected", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, childId, observe } = yield* observedJob("offline-grandchild");
      const c = yield* makeNode(descriptorOf("offline-c", "C"));
      yield* linkTo(b.links, c, "full-access");
      const original = yield* activate(b, childId);
      const inner = yield* delegate(b, c, childId, "offline-inner");
      yield* finishLifecycleRun(c, inner.childId, "inner-first");
      yield* nestedCompleted(b, childId, inner.taskId);
      yield* readTaskResult(b, childId, inner.taskId);
      yield* finishLifecycleRun(b, childId, "outer-first", "completed", "done", original);
      expect((yield* observe(0)).result?.runId).toBe(original);
      yield* b.stopConnections;
      yield* directWork(c, inner.childId, "inner-later");
      const connection = yield* b.reconnect();
      yield* Context.get(connection.services, RemoteDelegation.RemoteDelegation).start();
      yield* nestedCompleted(b, childId, inner.taskId, "inner-later");
      yield* startDirectWork(b, childId, "read-after-reconnect");
      const wake = yield* activate(b, childId);
      expect(wake).not.toBe(original);
      yield* readTaskResult(b, childId, inner.taskId);
      yield* finishLifecycleRun(b, childId, "outer-later", "completed", "later", wake);
      const first = yield* observe(0);
      expect(first.result?.runId).toBe(original);
      expect((yield* observe(first.cursor)).result?.runId).toBe(wake);
    }),
  ).pipe(Effect.provide(lifecycleServices)),
);

const failAtQuota = Effect.fnUntraced(function* (
  b: Node,
  recovering: ThreadId,
  options: {
    /** The saved resume choice; "undecided" saves none, as before the first sweep. */
    readonly autoResume?: boolean | "undecided";
    /** A run already activated there. */
    readonly activeRunId?: RunId;
    /** The provider's reset is already over, so a resume may start. */
    readonly resetPassed?: boolean;
  } = {},
) {
  const { autoResume = true } = options;
  const sourceRunId = options.activeRunId ?? (yield* activate(b, recovering));
  const records = yield* b.threads.getThreadRecords(recovering, ["runs"]);
  const now = yield* DateTime.now;
  const completedAt = options.resetPassed ? DateTime.subtract(now, { hours: 2 }) : now;
  const resetAt = DateTime.formatIso(DateTime.add(completedAt, { hours: 1 }));
  const source = records.runs.find((run) => run.id === sourceRunId)!;
  const failed = { ...source, status: "failed" as const, completedAt };
  const item = errorFor(failed);
  if (item.type !== "error") return yield* Effect.die("Expected failure");
  const base = { threadId: recovering, occurredAt: now };
  yield* b.sink.write({
    events: [
      ...(autoResume === "undecided"
        ? []
        : [
            {
              ...base,
              id: EventId.make(`local-reset-limit:${sourceRunId}`),
              type: "thread.metadata-updated" as const,
              payload: {
                ...records.thread,
                limitRecovery: { runId: sourceRunId, resetAt, autoResume, snooze: false },
              },
            },
          ]),
      {
        ...base,
        id: EventId.make(`local-reset-error:${sourceRunId}`),
        type: "turn-item.updated",
        runId: sourceRunId,
        payload: { ...item, failure: { ...item.failure, class: "usage_limit", resetAt } },
      },
      {
        ...base,
        id: EventId.make(`local-reset-failure:${sourceRunId}`),
        type: "run.updated",
        runId: sourceRunId,
        payload: failed,
      },
    ],
  });
  return { sourceRunId, resetAt };
});

/** Queues an automatic wake behind the child's running turn. */
const queueOwnWake = (b: Node, childId: ThreadId) =>
  b.threads.dispatch({
    type: "message.dispatch",
    threadId: childId,
    commandId: CommandId.make("own-wake"),
    messageId: MessageId.make("own-wake"),
    text: "Background work done",
    attachments: [],
    dispatchMode: { type: "queue_after_active" },
    notification: { source: { kind: "subagent" }, outcome: "completed", summary: "Done" },
    createdBy: "agent",
    creationSource: "server",
  });

const settledRuns = (b: Node) =>
  Context.get(b.database, SqlClient.SqlClient)<{
    run_id: string;
  }>`SELECT run_id FROM peer_task_settlements`.pipe(
    Effect.map((rows) => rows.map((row) => row.run_id)),
  );

it.live.each(["was never armed", "was turned off"])(
  "keeps the failure of a limited task whose own wake stays queued when its resume %s",
  (resume) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { b, childId, observe } = yield* observedJob("limited-wake");
        yield* b.fixtureSettings.updateSettings({ autoResumeLimitedThreads: false });
        const original = yield* activate(b, childId);
        yield* queueOwnWake(b, childId);
        yield* failAtQuota(b, childId, {
          autoResume: resume === "was turned off" ? false : "undecided",
          activeRunId: original,
        });
        const { runs } = yield* b.threads.getThreadRecords(childId, ["runs"]);
        expect(runs.map((run) => run.status)).toEqual(["failed", "queued"]);

        // The source is away until the user has continued the child.
        yield* startDirectWork(b, childId, "continued");
        expect(yield* settledRuns(b)).toEqual([original]);
        const reconnected = yield* observe(0);
        expect(reconnected.snapshot.workState).toBe("working");
        expect(reconnected.result).toMatchObject({ runId: original, status: "failed" });
        expect((yield* observe(reconnected.cursor)).result).toBeUndefined();
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live.each(["local", "linked"])(
  "keeps no limited failure while a finished %s descendant works again",
  (kind) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { b, childId, observe } = yield* observedJob("limited-descendant");
        const original = yield* activate(b, childId);
        let leafNode = b;
        let leaf: { readonly taskId: NodeId; readonly childId: ThreadId };
        if (kind === "linked") {
          leafNode = yield* makeNode(descriptorOf("limited-descendant-c", "C"));
          yield* linkTo(b.links, leafNode, "full-access");
          leaf = yield* delegate(b, leafNode, childId, "limited-leaf");
        } else {
          const receipt = yield* nativeCall(b, childId, "delegate_task", {
            task: "Leaf work",
            target: { providerInstanceId: instanceId, model: selection.model },
            clientRequestId: "limited-leaf",
          });
          const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
          const { subagents } = yield* b.threads.getThreadRecords(childId, ["subagents"]);
          leaf = { taskId, childId: subagents[0]!.childThreadId! };
        }
        const leafRecorded = (
          predicate: (task: OrchestrationV2Subagent) => boolean,
          afterSequence = 0,
        ) =>
          b.orchestrator
            .streamStoredEventsFrom({
              threadId: childId,
              afterSequence,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                ({ event }) =>
                  event.type === "subagent.updated" &&
                  event.payload.id === leaf.taskId &&
                  predicate(event.payload),
              ),
              Stream.runHead,
            );
        yield* finishLifecycleRun(leafNode, leaf.childId, "leaf-done");
        yield* leafRecorded((task) => task.completionDelivery?.state === "claimed");
        // ProviderContinuationService queues a reserved wake; this fixture does not run it.
        const { runs } = yield* b.threads.getThreadRecords(childId, ["runs"]);
        const wake = runs[0]!.delegatedCompletion!.delivery!;
        yield* b.threads.dispatch({
          type: "message.dispatch",
          threadId: childId,
          commandId: CommandId.make("leaf-wake"),
          messageId: wake.messageId,
          text: "Delegated task finished",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          delegatedCompletion: {
            parentRunId: original,
            generation: wake.generation,
            taskIds: wake.taskIds,
          },
        });
        yield* startDirectWork(leafNode, leaf.childId, "leaf-more");
        if (kind === "linked")
          yield* leafRecorded((task) => task.remoteChild?.snapshot?.workState === "working");
        yield* failAtQuota(b, childId, { autoResume: false, activeRunId: original });
        yield* startDirectWork(b, childId, "continued");
        expect(yield* settledRuns(b)).toEqual([]);

        // The leaf no longer works: the linked one finishes, the local one is archived.
        if (kind === "linked") {
          const workingAt = yield* b.threads.getThreadEventSequence(childId);
          yield* finishLifecycleRun(leafNode, leaf.childId, "leaf-more-done");
          yield* leafRecorded(
            (task) => task.remoteChild?.snapshot?.workState === "result_available",
            workingAt,
          );
        } else
          yield* b.threads.dispatch({
            type: "thread.archive",
            threadId: leaf.childId,
            commandId: CommandId.make("archive-leaf"),
          });
        const { sourceRunId } = yield* failAtQuota(b, childId, { autoResume: false });
        expect(sourceRunId).not.toBe(original);
        yield* startDirectWork(b, childId, "continued-again");
        expect(yield* settledRuns(b)).toEqual([sourceRunId]);
        expect((yield* observe(0)).result?.runId).toBe(sourceRunId);
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live("keeps no limited failure from before its first arm until its resumed run stops", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, childId, observe } = yield* observedJob("limited-resume");
      const original = yield* activate(b, childId);
      const receipt = yield* nativeCall(b, childId, "delegate_task", {
        task: "Leaf work",
        target: { providerInstanceId: instanceId, model: selection.model },
        clientRequestId: "resume-leaf",
      });
      const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
      const { subagents } = yield* b.threads.getThreadRecords(childId, ["subagents"]);
      const leaf = subagents[0]!.childThreadId!;
      yield* finishLifecycleRun(b, leaf, "leaf-done");
      yield* nestedCompleted(b, childId, taskId);
      yield* readTaskResult(b, childId, taskId);
      yield* queueOwnWake(b, childId);
      const { resetAt } = yield* failAtQuota(b, childId, {
        autoResume: "undecided",
        activeRunId: original,
        resetPassed: true,
      });

      // No choice is saved yet, and a descendant starts more work.
      yield* startDirectWork(b, leaf, "leaf-more");
      expect(yield* settledRuns(b)).toEqual([]);
      yield* b.threads.dispatch({
        type: "thread.archive",
        threadId: leaf,
        commandId: CommandId.make("archive-leaf"),
      });
      yield* b.orchestrator.autoArmLimitRecovery({
        commandId: CommandId.make("first-arm"),
        threadId: childId,
        limitRecovery: { runId: original, resetAt, autoResume: true, snooze: false },
      });
      const { thread } = yield* b.threads.getThreadRecords(childId, []);
      expect(thread.limitRecovery).toMatchObject({ runId: original, autoResume: true });
      expect(yield* settledRuns(b)).toEqual([]);

      yield* b.threads.dispatch({
        type: "message.dispatch",
        threadId: childId,
        commandId: CommandId.make("limit-resume"),
        messageId: MessageId.make("limit-resume"),
        usageLimitContinuationOfRunId: original,
        usageLimitRecoveryRequestId: thread.limitRecovery!.requestId!,
        text: "Continue where you left off.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "agent",
        creationSource: "server",
      });
      const resumed = yield* activate(b, childId);
      const { runs } = yield* b.threads.getThreadRecords(childId, ["runs"]);
      expect(runs.map((run) => [run.id, run.status, run.usageLimitContinuationOfRunId])).toEqual([
        [original, "failed", undefined],
        [expect.any(String), "queued", undefined],
        [resumed, "running", original],
      ]);
      expect(yield* settledRuns(b)).toEqual([]);

      yield* failAtQuota(b, childId, { autoResume: false, activeRunId: resumed });
      yield* startDirectWork(b, childId, "continued");
      expect(yield* settledRuns(b)).toEqual([resumed]);
      const reconnected = yield* observe(0);
      expect(reconnected.result).toMatchObject({ runId: resumed, status: "failed" });
      expect((yield* observe(reconnected.cursor)).result).toBeUndefined();
    }),
  ).pipe(Effect.provide(lifecycleServices)),
);

const prepareWorktree = (b: Node, threadId: ThreadId, key: string) =>
  b.threads.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make(key),
    messageId: MessageId.make(key),
    threadId,
    text: "Prepare workspace",
    attachments: [],
    createdBy: "user",
    creationSource: "web",
    dispatchMode: {
      type: "defer_start",
      workspaceStrategy: { type: "worktree", baseRef: "HEAD", startFromOrigin: false },
    },
  });

it.live.each(["failed original", "stopped follow-up"])(
  "a workspace retry cannot reuse the prior attempt (%s)",
  (attempt) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { b, childId, observe } = yield* observedJob("retry-root");
        let cursor = 0;
        if (attempt === "stopped follow-up") {
          yield* finishLifecycleRun(b, childId, "initial");
          cursor = (yield* observe(0)).cursor;
          yield* prepareWorktree(b, childId, "prepare-retry");
        }
        const setup = (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.at(-1)!;
        const now = yield* DateTime.now;
        // Workspace preparation retries reuse the original run ID.
        if (attempt === "stopped follow-up") {
          yield* b.threads.dispatch({
            type: "thread.stop",
            threadId: childId,
            commandId: CommandId.make("stop-preparation"),
          });
          yield* drainStops(b);
          const setupRun = { threadId: childId, runId: setup.id };
          yield* b.threads.dispatch({
            ...setupRun,
            type: "prepared-run.retry",
            commandId: CommandId.make("prepared-run.retry"),
          });
          yield* b.threads.dispatch({
            ...setupRun,
            type: "prepared-run.release",
            commandId: CommandId.make("prepared-run.release"),
          });
        } else {
          for (const status of ["failed", "preparing", "starting"] as const) {
            yield* b.sink.write({
              events: [
                {
                  id: EventId.make("setup-" + status),
                  type: "run.updated",
                  threadId: childId,
                  runId: setup.id,
                  occurredAt: now,
                  payload: { ...setup, status, completedAt: status === "failed" ? now : null },
                },
              ],
            });
          }
        }
        const run = yield* activate(b, childId);
        expect(run).toBe(setup.id);
        const receipt = yield* nativeCall(b, childId, "delegate_task", {
          task: "Nested work",
          target: { providerInstanceId: instanceId, model: selection.model },
          clientRequestId: "retry-nested",
          purposeIntent: {
            version: 1,
            intent: {
              type: "reference",
              reference: {
                host: "github.com",
                repository: "example/repo",
                kind: "issue",
                number: 1,
              },
            },
          },
        });
        expect(receipt.isError, json(receipt.content)).not.toBe(true);
        const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
        yield* finishLifecycleRun(
          b,
          childId,
          "retry-partial",
          attempt === "stopped follow-up" ? "interrupted" : "completed",
          "partial",
          run,
        );
        const pending = yield* observe(cursor, attempt === "stopped follow-up");
        expect(pending.snapshot.workState).toBe("waiting_for_children");
        expect(pending.result).toBeUndefined();
        const leaf = (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents[0]!
          .childThreadId!;
        yield* finishLifecycleRun(b, leaf, "nested-done");
        yield* nestedCompleted(b, childId, taskId);
        yield* startDirectWork(b, childId, "read-retry");
        const reader = yield* activate(b, childId);
        yield* readTaskResult(b, childId, taskId);
        yield* finishLifecycleRun(b, childId, "retry-final", "completed", "done", reader);
        expect((yield* observe(pending.cursor)).result?.runId).toBe(reader);
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

const upgradeDestination = Effect.fnUntraced(function* (b: Node) {
  const sql = Context.get(b.database, SqlClient.SqlClient);
  yield* sql`DROP TABLE peer_task_settlements`;
  yield* sql`DROP TABLE peer_task_settlement_cutover`;
  yield* makePeerSettlementRecorder.pipe(Effect.provide(b.database));
});

it.live("keeps unread follow-ups when the destination upgrades before reconnect", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, childId, observe } = yield* observedJob("offline-upgrade");
      yield* finishLifecycleRun(b, childId, "initial");
      const initial = yield* observe(0);
      const first = yield* directWork(b, childId, "before-upgrade");
      const second = yield* directWork(b, childId, "still-offline");
      // Reopen the fixture with the old schema and both terminal events retained.
      yield* upgradeDestination(b);
      const caughtUp = yield* observe(initial.cursor);
      expect(caughtUp.result?.runId).toBe(first);
      const latest = yield* observe(caughtUp.cursor);
      expect(latest.result?.runId).toBe(second);
      expect((yield* observe(latest.cursor)).result).toBeUndefined();
    }),
  ).pipe(Effect.provide(lifecycleServices)),
);

it.live.each(["child", "grandchild"])(
  "keeps settled results when a resumed %s loses its parent history",
  (level) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { b, childId, observe } = yield* observedJob("purged-child");
        const run = yield* activate(b, childId);
        const receipt = yield* nativeCall(b, childId, "delegate_task", {
          task: "Leaf work",
          target: { providerInstanceId: instanceId, model: selection.model },
          clientRequestId: "purge-leaf",
        });
        const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
        const deleted = (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents[0]!
          .childThreadId!;
        const nestedRun = yield* activate(b, deleted);
        let target = deleted;
        if (level === "grandchild") {
          const leaf = yield* nativeCall(b, deleted, "delegate_task", {
            task: "Nested leaf",
            target: { providerInstanceId: instanceId, model: selection.model },
            clientRequestId: "purge-deeper",
          });
          const { taskId: leafId } = yield* decodeTaskReceipt(leaf.structuredContent);
          target = (yield* b.threads.getThreadRecords(deleted, ["subagents"])).subagents[0]!
            .childThreadId!;
          yield* finishLifecycleRun(b, target, "deep-done");
          yield* nestedCompleted(b, deleted, leafId);
          yield* readTaskResult(b, deleted, leafId);
        }
        yield* finishLifecycleRun(b, deleted, "leaf-finished", "completed", "done", nestedRun);
        yield* nestedCompleted(b, childId, taskId);
        yield* readTaskResult(b, childId, taskId);
        yield* finishLifecycleRun(b, childId, "initial", "completed", "done", run);
        const initial = yield* observe(0);
        expect(initial.result?.runId).toBe(run);
        const first = yield* directWork(b, childId, "before-delete-first");
        const second = yield* directWork(b, childId, "before-delete-second");
        yield* startDirectWork(b, target, "resume-before-purge");
        yield* activate(b, target);
        yield* directWork(b, childId, "intermediate-before-purge");
        const beforePurge = yield* directWork(b, childId, "final-before-purge");
        yield* b.threads.dispatch({
          type: "thread.delete",
          threadId: deleted,
          commandId: CommandId.make("delete-completed-leaf"),
        });
        yield* drainStops(b);
        const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2.pipe(
          Effect.provide(
            ProjectionMaintenance.layer.pipe(Layer.provide(Layer.succeedContext(b.database))),
          ),
        );
        expect(yield* maintenance.purgeDeletedThread(deleted)).toBeGreaterThan(0);
        expect((yield* b.threads.getThreadRecords(deleted, ["runs"])).runs).toHaveLength(0);
        const backlog = yield* observe(initial.cursor);
        expect(backlog.result?.runId).toBe(first);
        const next = yield* observe(backlog.cursor);
        expect(next.result?.runId).toBe(second);
        const afterPurge = yield* observe(next.cursor);
        if (level === "grandchild") {
          expect(afterPurge.result?.runId).toBe(beforePurge);
          expect((yield* observe(afterPurge.cursor)).result).toBeUndefined();
          return;
        }
        expect(afterPurge.result).toBeUndefined();
        yield* startDirectWork(b, childId, "read-deletion");
        const final = yield* activate(b, childId);
        yield* readTaskResult(b, childId, taskId);
        yield* finishLifecycleRun(b, childId, "after-purge", "completed", "done", final);
        const settled = yield* observe(next.cursor);
        expect(settled.result?.runId).toBe(final);
        expect((yield* observe(settled.cursor)).result).toBeUndefined();
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live("retains a settled result at the 256-thread observation limit", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, childId, observe } = yield* observedJob("full-tree");
      const original = yield* activate(b, childId);
      const receipt = yield* nativeCall(b, childId, "delegate_task", {
        task: "Leaf work",
        target: { providerInstanceId: instanceId, model: selection.model },
        clientRequestId: "leaf-at-limit",
      });
      const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
      const leaf = (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents[0]!
        .childThreadId!;
      yield* finishLifecycleRun(b, leaf, "leaf-result");
      yield* nestedCompleted(b, childId, taskId);
      yield* readTaskResult(b, childId, taskId);
      const task = (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents[0]!;
      const { thread } = yield* b.threads.getThreadRecords(leaf, []);
      const occurredAt = yield* DateTime.now;
      // Archived siblings count toward the traversal limit without needing provider runs.
      const archivedLeaf = (index: number) => {
        const threadId = ThreadId.make(`archived-${index}`);
        const id = NodeId.make(`leaf-${index}`);
        return [
          {
            type: "thread.created" as const,
            threadId,
            id: EventId.make(`created-${index}`),
            occurredAt,
            payload: { ...thread, id: threadId, archivedAt: occurredAt },
          },
          {
            type: "subagent.updated" as const,
            threadId: childId,
            id: EventId.make(`task-${index}`),
            occurredAt,
            payload: { ...task, id, childThreadId: threadId },
          },
        ];
      };
      yield* b.sink.write({
        events: Array.from({ length: 254 }, (_, index) => archivedLeaf(index)).flat(),
      });
      yield* finishLifecycleRun(b, childId, "original", "completed", "original", original);
      expect((yield* observe(0)).snapshot.workState).toBe("result_available");
      const next = yield* directWork(b, childId, "after-limit");
      const first = yield* observe(0);
      expect(first.result?.runId).toBe(original);
      expect((yield* observe(first.cursor)).result?.runId).toBe(next);
      yield* b.sink.write({ events: archivedLeaf(254) });
      const overLimit = yield* observe(first.cursor);
      expect(overLimit.snapshot.incomplete).toBe(true);
      expect(overLimit.result).toBeUndefined();
    }),
  ).pipe(Effect.provide(lifecycleServices)),
);

it.live.each(["clarification", "parent request", "parent request during Monitor"])(
  "distinguishes queued input before the original settles (%s)",
  (input) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { a, b, parentId, childId, observe } = yield* observedJob("queued-monitor");
        const original = yield* activate(b, childId);
        if (input === "clarification") {
          yield* b.threads.dispatch({
            type: "message.dispatch",
            threadId: childId,
            commandId: CommandId.make("clarify"),
            messageId: MessageId.make("clarify"),
            text: "Include the second project too",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
        }
        let active = original;
        if (input === "parent request during Monitor") {
          yield* b.threads.dispatch({
            type: "message.dispatch",
            threadId: childId,
            commandId: CommandId.make("queued-monitor"),
            messageId: MessageId.make("queued-monitor"),
            text: "New PR comment",
            attachments: [],
            notification: {
              source: { kind: "monitor" },
              outcome: "updated",
              summary: "New PR comment",
            },
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
          });
          yield* finishLifecycleRun(b, childId, "original", "completed", "original", original);
          active = yield* activate(b, childId);
        }
        if (input !== "clarification") {
          const sent = yield* nativeCall(a, parentId, "t3_thread_send", {
            environmentId: b.environmentId,
            threadId: childId,
            message: "Next request",
            mode: "queue",
            clientRequestId: "after-monitor",
          });
          expect(sent.isError, json(sent.content)).not.toBe(true);
        }
        yield* finishLifecycleRun(b, childId, "before-input", "completed", "ack", active);
        const next = yield* activate(b, childId);
        if (input === "clarification") expect((yield* observe(0, false)).result).toBeUndefined();
        yield* finishLifecycleRun(b, childId, "next-request", "completed", "done", next);
        const first = yield* observe(0);
        if (input === "clarification") {
          expect(first.result?.runId).toBe(next);
          expect((yield* observe(first.cursor)).result).toBeUndefined();
          return;
        }
        expect(first.result?.runId).toBe(original);
        const second = yield* observe(first.cursor);
        expect(second.result?.runId).toBe(next);
        expect((yield* observe(second.cursor)).result).toBeUndefined();
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live.each([
  "original",
  "follow-up",
  "compacted follow-up",
  "pre-upgrade follow-up",
  "upgraded during follow-up",
  "older source during follow-up",
  "declined restart before follow-up",
  "older source during recovery",
  "request after original Stop",
  "older source after restart and original Stop",
  "restart then repeated Stop",
  "repeated Stop",
])("destination Stop preserves interruption order on queue resume (%s)", (turn) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { a, b, parentId, childId, observe } = yield* observedJob("destination-stop");
      let cursor = 0;
      const cut = Effect.fnUntraced(function* (declined: boolean) {
        yield* activate(b, childId);
        const run = (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.at(-1)!;
        const now = yield* DateTime.now;
        yield* b.sink.write({
          events: [
            {
              id: EventId.make(`upgrade-cut-${run.ordinal}`),
              type: "run.updated",
              threadId: childId,
              runId: run.id,
              occurredAt: now,
              payload: {
                ...run,
                status: "cancelled",
                completedAt: now,
                restartCut: declined
                  ? {
                      continuation: "declined",
                      cutAt: now,
                      reason: "Its provider thread cannot be resumed.",
                    }
                  : { continuation: "scheduled", cutAt: now },
              },
            },
          ],
        });
        return run;
      });
      const followUp = turn.endsWith("follow-up");
      if (followUp) {
        if (turn === "declined restart before follow-up") yield* cut(true);
        else yield* finishLifecycleRun(b, childId, "first");
        const initial = yield* observe(0);
        expect(initial.result?.status).toBe(
          turn === "declined restart before follow-up" ? "cancelled" : "completed",
        );
        cursor = initial.cursor;
        yield* startDirectWork(b, childId, "direct-stop");
        if (turn === "compacted follow-up") {
          const sql = Context.get(b.database, SqlClient.SqlClient);
          yield* sql`DELETE FROM orchestration_events WHERE stream_id=${childId} AND sequence=${cursor}`;
        }
      }
      const stopWithQueue = Effect.fnUntraced(function* (key: string) {
        yield* b.threads.dispatch({
          type: "message.dispatch",
          threadId: childId,
          commandId: CommandId.make(key),
          messageId: MessageId.make(key),
          text: "Next",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* b.threads.dispatch({
          type: "thread.stop",
          threadId: childId,
          commandId: CommandId.make(`stop-${key}`),
        });
        yield* drainStops(b);
        return (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.at(-1)!;
      });
      const resume = (runId: import("@t3tools/contracts/baseSchemas").RunId, key: string) =>
        b.threads.dispatch({
          type: "queued-run.start",
          runId,
          threadId: childId,
          commandId: CommandId.make(`resume-${key}`),
        });
      if (
        turn === "upgraded during follow-up" ||
        turn === "older source during follow-up" ||
        turn === "declined restart before follow-up" ||
        turn === "restart then repeated Stop" ||
        turn === "older source after restart and original Stop"
      ) {
        const run = yield* cut(false);
        if (followUp) yield* upgradeDestination(b);
        if (turn === "upgraded during follow-up") {
          const sql = Context.get(b.database, SqlClient.SqlClient);
          yield* sql`DELETE FROM orchestration_events WHERE stream_id=${childId} AND sequence=${cursor}`;
        }
        yield* b.orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "server",
          commandId: CommandId.make("resume-after-upgrade"),
          threadId: childId,
          messageId: MessageId.make("resume-after-upgrade"),
          text: "Continue where you left off.",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          restartContinuationOfRunId: run.id,
        });
      }
      if (turn === "older source during recovery") {
        const { sourceRunId } = yield* failAtQuota(b, childId);
        yield* upgradeDestination(b);
        yield* startDirectWork(b, childId, "quota-retry");
        const retry = (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.at(-1)!;
        yield* b.sink.write({
          events: [
            {
              id: EventId.make("quota-resumed"),
              type: "run.updated",
              threadId: childId,
              runId: retry.id,
              occurredAt: yield* DateTime.now,
              payload: { ...retry, forkPrismContinuationSourceRunId: sourceRunId },
            },
          ],
        });
        const skipped = yield* observe(0);
        expect(skipped.result).toBeUndefined();
        expect(skipped.cursor).toBeGreaterThan(0);
        cursor = skipped.cursor;
      }
      const stoppedRun = yield* activate(b, childId);
      const heldRun = yield* stopWithQueue("held");
      expect(heldRun.queueHeld).toBe(true);
      if (turn === "pre-upgrade follow-up") yield* upgradeDestination(b);
      const stopped = yield* observe(
        cursor,
        turn === "upgraded during follow-up" ? followUp : undefined,
      );
      if (followUp)
        expect(stopped.result).toMatchObject({ runId: stoppedRun, status: "interrupted" });
      else expect(stopped.result).toBeUndefined();
      if (turn === "follow-up" || turn.endsWith("original Stop")) {
        const hasOriginal = turn.startsWith("older source") ? undefined : followUp;
        const send = Effect.fnUntraced(function* (message: string) {
          const sent = yield* nativeCall(a, parentId, "t3_thread_send", {
            environmentId: b.environmentId,
            threadId: childId,
            message,
            clientRequestId: message,
          });
          expect(sent.isError, json(sent.content)).not.toBe(true);
          return yield* finishLifecycleRun(b, childId, message);
        });
        const first = yield* send("request-A");
        const immediate = yield* observe(stopped.cursor, hasOriginal);
        if (followUp) expect(immediate.result?.runId).toBe(first);
        else expect(immediate.result).toBeUndefined();
        const second = yield* send("request-B");
        const nextRead = yield* observe(immediate.cursor, hasOriginal);
        if (followUp) expect(nextRead.result?.runId).toBe(second);
        else expect(nextRead.result).toBeUndefined();
        yield* resume(heldRun.id, "held");
        const human = yield* finishLifecycleRun(b, childId, "human-done");
        let after = stopped.cursor;
        for (const expected of [...(followUp ? [] : [stoppedRun]), first, second, human]) {
          const read = yield* observe(
            after,
            hasOriginal === undefined ? undefined : expected !== stoppedRun,
          );
          expect(read.result?.runId).toBe(expected);
          after = read.cursor;
        }
        expect((yield* observe(after, true)).result).toBeUndefined();
        return;
      }
      yield* resume(heldRun.id, "held");
      if (turn.endsWith("repeated Stop")) {
        const second = yield* activate(b, childId);
        const third = yield* stopWithQueue("third");
        const pending = yield* observe(cursor, turn === "repeated Stop" ? undefined : false);
        expect(pending.result).toBeUndefined();
        yield* resume(third.id, "third");
        const final = yield* finishLifecycleRun(b, childId, "third-done");
        const firstStop = yield* observe(pending.cursor);
        expect(firstStop.result?.runId).toBe(stoppedRun);
        const secondStop = yield* observe(firstStop.cursor);
        expect(secondStop.result?.runId).toBe(second);
        expect((yield* observe(secondStop.cursor)).result?.runId).toBe(final);
        return;
      }
      const next = yield* finishLifecycleRun(b, childId, "resumed-here");
      yield* startDirectWork(b, childId, "another-turn");
      const delayed = yield* observe(cursor);
      expect(delayed.snapshot.workState).toBe("working");
      expect(delayed.result).toMatchObject({ runId: stoppedRun, status: "interrupted" });
      const afterStop = yield* observe(delayed.cursor);
      expect(afterStop.result?.runId).toBe(next);

      expect((yield* observe(afterStop.cursor)).result).toBeUndefined();
    }),
  ).pipe(Effect.provide(lifecycleServices)),
);

it.live("returns only the settled run for nested remote work and its follow-up", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { a, b, parentId, childId, observe } = yield* observedJob("nested-results");
      let cursor = 0;
      const localChildren: ThreadId[] = [];
      for (const label of ["original", "follow-up"]) {
        if (label === "follow-up") {
          const sent = yield* nativeCall(a, parentId, "t3_thread_send", {
            environmentId: b.environmentId,
            threadId: childId,
            message: label,
            clientRequestId: label,
          });
          expect(sent.isError, json(sent.content)).not.toBe(true);
        }
        const run = yield* activate(b, childId);
        const receipt = yield* nativeCall(b, childId, "delegate_task", {
          task: "Nested work",
          target: { providerInstanceId: instanceId, model: selection.model },
          clientRequestId: `nested-${label}`,
        });
        const { taskId: nestedId } = yield* decodeTaskReceipt(receipt.structuredContent);
        const nested = (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents.find(
          (entry) => entry.id === nestedId,
        )!;
        yield* finishLifecycleRun(b, childId, `start-${label}`, "completed", "starting", run);
        const waiting = yield* observe(cursor);
        expect(waiting.snapshot.workState).toBe("waiting_for_children");
        expect(waiting.result).toBeUndefined();
        yield* directWork(b, childId, `middle-${label}`);
        localChildren.push(nested.childThreadId!);
        const nestedRun = yield* activate(b, nested.childThreadId!);
        if (label === "original") {
          const leaf = yield* nativeCall(b, nested.childThreadId!, "delegate_task", {
            task: "Leaf work",
            target: { providerInstanceId: instanceId, model: selection.model },
            clientRequestId: "leaf",
          });
          const { taskId: leafId } = yield* decodeTaskReceipt(leaf.structuredContent);
          const leafThread = (yield* b.threads.getThreadRecords(nested.childThreadId!, [
            "subagents",
          ])).subagents[0]!.childThreadId!;
          yield* finishLifecycleRun(b, leafThread, "leaf-result");
          yield* nestedCompleted(b, nested.childThreadId!, leafId);
          yield* readTaskResult(b, nested.childThreadId!, leafId);
        }
        yield* finishLifecycleRun(
          b,
          nested.childThreadId!,
          `nested-result-${label}`,
          "completed",
          "done",
          nestedRun,
        );
        yield* nestedCompleted(b, childId, nestedId);
        yield* startDirectWork(b, childId, label);
        const final = yield* activate(b, childId);
        yield* readTaskResult(b, childId, nestedId);
        yield* finishLifecycleRun(
          b,
          childId,
          `final-${label}`,
          "completed",
          `final-${label}`,
          final,
        );
        // Restarting the recorder must not reclassify these runs as pre-upgrade history.
        yield* makePeerSettlementRecorder.pipe(Effect.provide(b.database));
        const settled = yield* observe(waiting.cursor);
        expect(settled.snapshot.workState).toBe("result_available");
        expect(settled.result).toMatchObject({ runId: final, text: `final-${label}` });
        cursor = settled.cursor;
        expect((yield* observe(cursor)).result).toBeUndefined();
        if (label === "follow-up") {
          yield* startDirectWork(b, nested.childThreadId!, "local-resumed");
          yield* directWork(b, childId, "outer-partial");
          yield* directWork(b, childId, "outer-last");
          const held = yield* observe(cursor);
          expect(held.snapshot.workState).toBe("waiting_for_children");
          expect(held.result).toBeUndefined();
          expect((yield* observe(waiting.cursor)).result?.runId).toBe(final);
          yield* finishLifecycleRun(b, nested.childThreadId!, "local-done");
          yield* nestedCompleted(b, childId, nestedId, "local-done");
          yield* startDirectWork(b, childId, "read-local");
          const reader = yield* activate(b, childId);
          yield* readTaskResult(b, childId, nestedId);
          yield* finishLifecycleRun(b, childId, "read-local-done", "completed", "done", reader);
          const delayed = yield* observe(waiting.cursor);
          expect(delayed.result?.runId).toBe(final);
          const resumed = yield* observe(delayed.cursor);
          expect(resumed.result?.runId).toBe(reader);
          cursor = resumed.cursor;
          const local = nested.childThreadId!;
          yield* startDirectWork(b, local, "before-hold");
          yield* activate(b, local);
          yield* b.threads.dispatch({
            type: "message.dispatch",
            threadId: local,
            commandId: CommandId.make("held-agent"),
            messageId: MessageId.make("held-agent"),
            text: "Next",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
          });
          yield* b.threads.dispatch({
            type: "thread.stop",
            threadId: local,
            commandId: CommandId.make("stop-local"),
          });
          yield* drainStops(b);
          const heldAgent = (yield* b.threads.getThreadRecords(local, ["runs"])).runs.at(-1)!;
          expect(heldAgent.queueHeld).toBe(true);
          const beforeRelease = yield* directWork(b, childId, "before-release");
          expect((yield* observe(cursor)).result?.runId).toBe(beforeRelease);
          yield* b.threads.dispatch({
            type: "queued-run.start",
            runId: heldAgent.id,
            threadId: local,
            commandId: CommandId.make("release-local"),
          });
          const afterRelease = yield* directWork(b, childId, "during-release");
          yield* finishLifecycleRun(b, local, "local-released");
          const prior = yield* observe(cursor);
          expect(prior.result?.runId).toBe(beforeRelease);
          const latest = yield* observe(prior.cursor);
          expect(latest.result?.runId).toBe(afterRelease);
          cursor = latest.cursor;
          yield* prepareWorktree(b, local, "prepare-local");
          const setup = (yield* b.threads.getThreadRecords(local, ["runs"])).runs.at(-1)!;
          const failSetup = (key: string) =>
            b.threads.dispatch({
              type: "prepared-run.fail",
              commandId: CommandId.make(key),
              threadId: local,
              runId: setup.id,
              failure: {
                class: "validation_error",
                message: "Setup failed",
                code: null,
                retryable: false,
              },
            });
          yield* failSetup("first-failure");
          const beforeRetry = yield* directWork(b, childId, "before-retry");
          expect((yield* observe(cursor)).result?.runId).toBe(beforeRetry);
          yield* b.threads.dispatch({
            type: "prepared-run.retry",
            commandId: CommandId.make("retry-local"),
            threadId: local,
            runId: setup.id,
          });
          const duringRetry = yield* directWork(b, childId, "during-retry");
          yield* failSetup("second-failure");
          const earlier = yield* observe(cursor);
          expect(earlier.result?.runId).toBe(beforeRetry);
          const later = yield* observe(earlier.cursor);
          expect(later.result?.runId).toBe(duringRetry);
          cursor = later.cursor;
        }
      }
      // A slow reader still gets each separately settled request, even after a Monitor wake.
      const first = yield* directWork(b, childId, "backlog-first");
      yield* startDirectWork(b, childId, "backlog-second");
      const duringNext = yield* observe(cursor);
      expect(duringNext.snapshot.workState).toBe("working");
      expect(duringNext.result?.runId).toBe(first);
      expect((yield* observe(duringNext.cursor)).result).toBeUndefined();
      const second = yield* finishLifecycleRun(b, childId, "backlog-second");
      yield* b.threads.dispatch({
        type: "thread.archive",
        threadId: localChildren[0]!,
        commandId: CommandId.make("archive-previous-child"),
      });
      const backlog = yield* observe(cursor);
      expect(backlog.result?.runId).toBe(first);
      yield* b.threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("backlog-monitor"),
        threadId: childId,
        messageId: MessageId.make("backlog-monitor"),
        text: "Checks passed",
        attachments: [],
        notification: {
          source: { kind: "monitor" },
          outcome: "completed",
          summary: "Checks passed",
        },
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
      yield* finishLifecycleRun(b, childId, "backlog-monitor-result");
      const afterMonitor = yield* observe(backlog.cursor);
      expect(afterMonitor.result?.runId).toBe(second);
      expect((yield* observe(afterMonitor.cursor)).result).toBeUndefined();

      let queueCursor = afterMonitor.cursor;
      for (const status of ["completed", "interrupted"] as const) {
        yield* startDirectWork(b, childId, `before-queued-${status}`);
        const preceding = yield* activate(b, childId);
        const queuedSend = yield* nativeCall(a, parentId, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: childId,
          message: "Queued request",
          mode: "queue",
          clientRequestId: `queued-request-${status}`,
        });
        expect(queuedSend.isError, json(queuedSend.content)).not.toBe(true);
        yield* finishLifecycleRun(
          b,
          childId,
          `preceding-${status}`,
          status,
          "preceding",
          preceding,
        );
        const queuedResult = yield* finishLifecycleRun(b, childId, `queued-result-${status}`);
        const beforeQueue = yield* observe(queueCursor);
        expect(beforeQueue.result?.runId).toBe(preceding);
        const afterQueue = yield* observe(beforeQueue.cursor);
        expect(afterQueue.result?.runId).toBe(queuedResult);
        queueCursor = afterQueue.cursor;
      }

      yield* startDirectWork(b, childId, "before-self");
      const self = yield* activate(b, childId);
      const queuedSelf = yield* nativeCall(b, childId, "t3_thread_send", {
        threadId: childId,
        message: "Continue myself",
        mode: "queue",
        clientRequestId: "self-request",
      });
      expect(queuedSelf.isError, json(queuedSelf.content)).not.toBe(true);
      yield* finishLifecycleRun(b, childId, "self-partial", "completed", "partial", self);
      const continued = yield* finishLifecycleRun(b, childId, "self-done");
      const afterSelf = yield* observe(queueCursor);
      expect(afterSelf.result?.runId).toBe(continued);

      // A completed remote grandchild can be working again while its original result stays put.
      const c = yield* makeNode(descriptorOf("nested-results-c", "C"));
      yield* linkTo(b.links, c, "full-access");
      yield* nativeCall(a, parentId, "t3_thread_send", {
        environmentId: b.environmentId,
        threadId: childId,
        message: "outer",
        clientRequestId: "outer",
      });
      const outer = yield* activate(b, childId);
      const inner = yield* delegate(b, c, childId, "inner");
      yield* finishLifecycleRun(c, inner.childId, "inner-first");
      yield* nestedCompleted(b, childId, inner.taskId);
      yield* readTaskResult(b, childId, inner.taskId);
      yield* startDirectWork(c, inner.childId, "inner-followup");
      yield* b.orchestrator
        .streamStoredEventsFrom({
          threadId: childId,
          afterSequence: 0,
          eventType: "subagent.updated",
        })
        .pipe(
          Stream.filter(
            ({ event }) =>
              event.type === "subagent.updated" &&
              event.payload.id === inner.taskId &&
              event.payload.result === "inner-first" &&
              event.payload.remoteChild?.snapshot?.workState === "working",
          ),
          Stream.runHead,
        );
      yield* finishLifecycleRun(b, childId, "outer-first", "completed", "partial", outer);
      yield* directWork(b, childId, "outer-second");
      const delayed = yield* observe(afterSelf.cursor);
      expect(delayed.snapshot.workState).toBe("waiting_for_children");
      expect(delayed.result).toBeUndefined();
      yield* finishLifecycleRun(c, inner.childId, "inner-done");
      yield* nestedCompleted(b, childId, inner.taskId, "inner-done");
      yield* startDirectWork(b, childId, "read-remote");
      const reader = yield* activate(b, childId);
      yield* readTaskResult(b, childId, inner.taskId);
      yield* finishLifecycleRun(b, childId, "outer-done", "completed", "done", reader);
      const resumed = yield* observe(afterSelf.cursor);
      expect(resumed.result?.runId).toBe(reader);
      expect((yield* observe(resumed.cursor)).result).toBeUndefined();
      const recovering = localChildren[1]!;
      yield* startDirectWork(b, recovering, "local-reset");
      const { sourceRunId, resetAt } = yield* failAtQuota(b, recovering);
      yield* directWork(b, childId, "waiting-for-reset");
      yield* directWork(b, childId, "still-waiting-for-reset");
      const reset = yield* observe(resumed.cursor);
      expect(reset.snapshot.recoveryWaiting).toBe(true);
      expect(reset.result).toBeUndefined();
      yield* b.threads.dispatch({
        type: "thread.archive",
        threadId: recovering,
        commandId: CommandId.make("archive-reset"),
      });
      const archived = yield* observe(resumed.cursor);
      expect(archived.result?.text).toBe("still-waiting-for-reset");
      expect((yield* observe(archived.cursor)).result).toBeUndefined();

      // A reader still at the recovery wait must see the surviving run after a rollback.
      yield* b.threads.dispatch({
        type: "thread.unarchive",
        threadId: recovering,
        commandId: CommandId.make("resume-before-rollback"),
      });
      const last = (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.at(-1)!;
      const rolledBackAt = yield* DateTime.now;
      yield* b.sink.write({
        events: [
          {
            id: EventId.make("rollback-held-run"),
            type: "run.updated",
            threadId: childId,
            runId: last.id,
            occurredAt: rolledBackAt,
            payload: { ...last, status: "rolled_back", completedAt: rolledBackAt },
          },
        ],
      });
      const rewound = yield* observe(reset.cursor);
      expect(rewound.snapshot.recoveryWaiting).toBe(true);
      expect(rewound.result).toBeUndefined();
      yield* b.threads.dispatch({
        type: "thread.archive",
        threadId: recovering,
        commandId: CommandId.make("archive-after-rollback"),
      });
      const surviving = yield* observe(rewound.cursor);
      expect(surviving.result?.text).toBe("waiting-for-reset");
      expect((yield* observe(surviving.cursor)).result).toBeUndefined();

      yield* b.threads.dispatch({
        type: "thread.unarchive",
        threadId: recovering,
        commandId: CommandId.make("unarchive-reset"),
      });
      const setResume = (autoResume: boolean, key: string) =>
        b.threads.dispatch({
          type: "thread.metadata.update",
          threadId: recovering,
          commandId: CommandId.make(key),
          limitRecovery: { runId: sourceRunId, resetAt, autoResume },
        });
      yield* setResume(false, "disarm");
      yield* RecoveryHistory.writeRecoveryOutcome({
        sourceRunId,
        threadId: recovering,
        status: "decided",
        outcome: "not_retryable",
        reason: "opted_out",
      }).pipe(
        Effect.provide(b.database),
        Effect.provideService(RecoverySignals.RecoveryWaitSignals, b.signals),
      );
      // A child that no longer waits for its limit tells its parent that it failed.
      const failedTask = (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents.find(
        (task) => task.childThreadId === recovering,
      )!.id;
      yield* nestedCompleted(b, childId, failedTask, "Provider failed");
      yield* startDirectWork(b, childId, "before-rearm");
      const beforeRearm = yield* activate(b, childId);
      yield* readTaskResult(b, childId, failedTask);
      yield* finishLifecycleRun(b, childId, "before-rearm-done", "completed", "done", beforeRearm);
      expect((yield* observe(surviving.cursor)).result?.runId).toBe(beforeRearm);
      yield* setResume(true, "rearm");
      const duringRearm = yield* directWork(b, childId, "during-rearm");
      yield* setResume(false, "disarm-again");
      const catchup = yield* observe(surviving.cursor);
      expect(catchup.result?.runId).toBe(beforeRearm);
      const caughtUp = yield* observe(catchup.cursor);
      expect(caughtUp.result?.runId).toBe(duringRearm);
      const changeModel = (model: string) =>
        b.threads.dispatch({
          type: "thread.model-selection.set",
          threadId: recovering,
          commandId: CommandId.make(`switch-${model}`),
          modelSelection: { ...selection, model },
        });
      yield* setResume(true, "wait-for-model");
      yield* changeModel("gpt-5.3");
      const away = yield* directWork(b, childId, "away");
      expect((yield* observe(caughtUp.cursor)).result?.runId).toBe(away);
      yield* changeModel(selection.model);
      const back = yield* directWork(b, childId, "back");
      yield* setResume(false, "end-model-wait");
      const previous = yield* observe(caughtUp.cursor);
      expect(previous.result?.runId).toBe(away);
      expect((yield* observe(previous.cursor)).result?.runId).toBe(back);

      // Compaction keeps running events for usage history even after pruning terminal updates.
      const through = yield* b.threads.getThreadEventSequence(childId);
      yield* b.threads.dispatch({
        type: "thread.unarchive",
        threadId: localChildren[0]!,
        commandId: CommandId.make("unarchive-compacted"),
      });
      const fresh = yield* directWork(b, childId, "post-compaction-first");
      const latest = yield* directWork(b, childId, "post-compaction-second");
      const sql = Context.get(b.database, SqlClient.SqlClient);
      yield* sql`DELETE FROM orchestration_events WHERE stream_id=${childId} AND sequence<=${through}
        AND (event_type='subagent.updated' OR (event_type IN ('run.created','run.updated') AND json_extract(payload_json,'$.status')<>'running'))`;
      const firstFresh = yield* observe(through);
      expect(firstFresh.result?.runId).toBe(fresh);
      const secondFresh = yield* observe(firstFresh.cursor);
      expect(secondFresh.result?.runId).toBe(latest);
      const descendant = (yield* b.threads.getThreadRecords(localChildren[0]!, ["subagents"]))
        .subagents[0]!.childThreadId!;
      yield* startDirectWork(b, descendant, "resume-compacted");
      yield* b.threads.dispatch({
        type: "thread.archive",
        threadId: localChildren[0]!,
        commandId: CommandId.make("hide-running-descendant"),
      });
      const whileArchived = yield* directWork(b, childId, "while-archived");
      expect((yield* observe(secondFresh.cursor)).result?.runId).toBe(whileArchived);
      yield* b.threads.dispatch({
        type: "thread.unarchive",
        threadId: localChildren[0]!,
        commandId: CommandId.make("reveal-running-descendant"),
      });
      yield* directWork(b, childId, "while-compacted-first");
      yield* directWork(b, childId, "while-compacted-second");
      yield* startDirectWork(b, localChildren[0]!, "refresh-link");
      const delayedArchive = yield* observe(secondFresh.cursor);
      expect(delayedArchive.result?.runId).toBe(whileArchived);
      const duringResume = yield* observe(delayedArchive.cursor);
      expect(duringResume.snapshot.workState).toBe("waiting_for_children");
      expect(duringResume.result).toBeUndefined();
    }),
  ).pipe(Effect.provide(lifecycleServices)),
);

it.live(
  "lifecycle381: nested and queued work, persisted recovery and destination reader restart retain ordered truth",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("lifecycle-state-b", "B"), "disk");
        const a = yield* makeNode(descriptorOf("lifecycle-state-a", "A"), "disk");
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("lifecycle-state-parent");
        yield* seedParent(a, parentId);
        const receipt = yield* nativeCall(a, parentId, "delegate_task", {
          task: "Lifecycle state",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: selection.model,
          },
          clientRequestId: "state381",
        });
        expect(receipt.isError, json(receipt.content)).not.toBe(true);
        const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
        const childId = yield* attachedChild(a, parentId, taskId);
        const firstRun = yield* finishLifecycleRun(b, childId, "state-first");
        yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                stored.event.payload.remoteChild?.latestResult?.runId === firstRun,
            ),
            Stream.runHead,
          );
        const original = (yield* a.threads.getThreadRecords(parentId, [
          "subagents",
        ])).subagents.find((task) => task.id === taskId)!;
        yield* readTaskResult(a, parentId, taskId);
        yield* nativeCall(a, parentId, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: childId,
          message: "Continue with nested work",
          clientRequestId: "state-followup",
        });
        const continuation = yield* activate(b, childId);
        const nestedReceipt = yield* nativeCall(b, childId, "delegate_task", {
          task: "Nested work",
          target: { providerInstanceId: instanceId, model: selection.model },
          clientRequestId: "state-nested",
        });
        expect(nestedReceipt.isError, json(nestedReceipt.content)).not.toBe(true);
        const { taskId: nestedTask } = yield* decodeTaskReceipt(nestedReceipt.structuredContent);
        const nested = (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents.find(
          (task) => task.id === nestedTask,
        )!;
        expect(nested.childThreadId).not.toBe(null);
        const nestedRun = yield* activate(b, nested.childThreadId!);
        yield* nativeCall(a, parentId, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: childId,
          message: "Queued continuation",
          mode: "queue",
          clientRequestId: "state-queued",
        });
        const liveView = yield* a.remote.view(parentId, taskId, 0);
        expect(liveView.snapshot.pendingChildren).toBeGreaterThan(0);
        expect(liveView.snapshot.queuedRuns).toBeGreaterThan(0);
        expect(liveView.snapshot.executionSettled).toBe(false);
        expect(liveView.children).toContainEqual(
          expect.objectContaining({
            taskId: nestedTask,
            environmentId: b.environmentId,
            threadId: nested.childThreadId,
          }),
        );
        const nestedView = yield* a.remote.view(parentId, taskId, 0, undefined, {
          environmentId: b.environmentId,
          threadId: nested.childThreadId!,
        });
        expect(nestedView.threadId).toBe(nested.childThreadId);
        expect(nestedView.messages.some((message) => message.text === "Nested work")).toBe(true);
        const unrelated = ThreadId.make("unrelated-local-resource");
        yield* seedParent(b, unrelated);
        const refusedView = yield* a.remote
          .view(parentId, taskId, 0, undefined, {
            environmentId: b.environmentId,
            threadId: unrelated,
          })
          .pipe(Effect.result);
        expect(refusedView._tag).toBe("Failure");
        expect(yield* a.orchestrator.getThreadShell(nested.childThreadId!)).toBe(null);
        yield* a.stopConnections;
        const reconnected = yield* a.reconnect();
        const control = reconnected.peers.taskLifecycle!;
        const pair = {
          parentEnvironmentId: a.environmentId,
          parentThreadId: parentId,
          taskId,
          childEnvironmentId: b.environmentId,
          childThreadId: childId,
          childRunId: null,
        };
        const generation = original.remoteChild!.launch!.linkIdentity;
        const after = original.remoteChild!.cursor!;
        const sql = Context.get(b.database, SqlClient.SqlClient);
        yield* RecoveryHistory.writeRecoveryOutcome({
          sourceRunId: continuation,
          threadId: childId,
          status: "pending",
          reason: "decision",
        }).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.provideService(RecoverySignals.RecoveryWaitSignals, b.signals),
        );
        // External provider completion uses the persisted run selected above, while another run remains queued.
        const records = yield* b.threads.getThreadRecords(childId, ["runs"]);
        const run = records.runs.find((run) => run.id === continuation)!;
        const now = yield* DateTime.now;
        yield* b.sink.write({
          events: [
            {
              id: EventId.make("state-failure"),
              type: "run.updated",
              threadId: childId,
              runId: continuation,
              occurredAt: now,
              payload: { ...run, status: "failed", completedAt: now },
            },
          ],
        });
        const pending = yield* control(b.environmentId, generation, {
          pair,
          operation: { type: "observe", after, wait: false },
        });
        expect(pending).toMatchObject({
          type: "observation",
          observation: { snapshot: { recoveryWaiting: true, executionSettled: false } },
        });
        if (pending.type !== "observation") return yield* Effect.die("Expected observation");
        expect(pending.observation.result).toBeUndefined();
        const [originalSession] = yield* b.linkedSessions;
        expect(originalSession).toBeDefined();
        // Reconstruct the destination reader on a separately opened connection to the same on-disk database.
        const reopened = yield* b.reopenDatabase;
        const restoredRuntime = yield* Runtime.layerWithRegistry(
          { name: "lifecycle-destination-restored" },
          Adapters.layerFromAdapters([adapter]),
          { databaseLayer: Layer.succeedContext(reopened), runEffectWorker: false },
        ).pipe(Layer.fresh, Layer.build);
        const reader = yield* PeerTaskLifecycle.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeedContext(b.services),
              Layer.succeedContext(restoredRuntime),
              Layer.succeedContext(reopened),
              Layer.succeed(RecoveryWaitState, {
                ...b.lifecycleRecovery,
                read: (_threadId, runId) =>
                  RecoveryHistory.readRecoveryState(runId).pipe(
                    Effect.provide(Layer.succeedContext(reopened)),
                  ),
              }),
            ),
          ),
          Layer.fresh,
          Layer.build,
        );
        const session = (yield* b.linkedSessions).find(
          (session) => session.sessionId === originalSession?.sessionId,
        );
        if (session === undefined)
          return yield* Effect.die(
            "Original authenticated peer session disappeared after reader reconstruction",
          );
        const persistedSession = yield* Context.get(reopened, SqlClient.SqlClient)<{
          expires_at: string;
          revoked_at: string | null;
        }>`SELECT expires_at,revoked_at FROM auth_sessions WHERE session_id=${session.sessionId}`;
        expect(persistedSession[0]).toEqual({
          expires_at: "9999-12-31T23:59:59.999Z",
          revoked_at: null,
        });
        const peerScope = {
          ...caller(b, childId),
          thread: undefined,
          client: {
            sessionId: session.sessionId,
            label: "A",
            access: "full-access" as const,
            linked: true,
          },
        };
        const restored = Context.get(reader, PeerTaskLifecycle.PeerTaskLifecycle);
        const request = {
          environmentId: a.environmentId,
          generation,
          pair,
          operation: { type: "observe" as const, after, wait: false },
        };
        const replayPending = yield* restored.execute(peerScope, request);
        expect(replayPending).toMatchObject({
          type: "observation",
          observation: { snapshot: { recoveryWaiting: true } },
        });
        // A decision-only commit wakes readers without requiring another run event.
        yield* RecoveryHistory.writeRecoveryOutcome({
          sourceRunId: continuation,
          threadId: childId,
          status: "decided",
          outcome: "not_retryable",
          reason: "non_retryable",
        }).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.provideService(RecoverySignals.RecoveryWaitSignals, b.signals),
        );
        const eventReads: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
        const recordEventReads = Effect.provideService(
          Statement.CurrentTransformer,
          (statement: Statement.Statement<unknown>) => {
            const compiled = statement.compile();
            if (compiled[0].includes("FROM orchestration_events")) eventReads.push(compiled);
            return Effect.succeed(statement);
          },
        );
        const decided = yield* restored.execute(peerScope, request).pipe(recordEventReads);
        if (decided.type !== "observation") return yield* Effect.die("Expected observation");
        expect(decided.observation.snapshot.recoveryWaiting).toBe(false);
        expect(decided.observation.result).toBeUndefined();
        yield* finishLifecycleRun(
          b,
          nested.childThreadId!,
          "state-nested-result",
          "completed",
          "done",
          nestedRun,
        );
        yield* nestedCompleted(b, childId, nestedTask);
        const queued = yield* activate(b, childId);
        yield* readTaskResult(b, childId, nestedTask);
        yield* finishLifecycleRun(b, childId, "state-final", "failed", "failed", queued);
        const recovered = yield* restored.execute(peerScope, request).pipe(recordEventReads);
        expect(recovered).toMatchObject({
          type: "observation",
          observation: {
            result: { runId: queued, status: "failed" },
            snapshot: { recoveryWaiting: false },
          },
        });
        expect(
          yield* restored
            .settled(peerScope, {
              environmentId: a.environmentId,
              generation,
              tasks: [{ pair, after, afterSnapshot: after }],
            })
            .pipe(recordEventReads),
        ).toEqual({ active: [taskId] });
        // A read that walks every thread's events outlives the source's request on a busy
        // machine, so the source never learns that the job finished.
        const wholeLogReads: Array<string> = [];
        for (const [query, params] of eventReads) {
          const plan = yield* sql.unsafe<{ detail: string }>(`EXPLAIN QUERY PLAN ${query}`, params);
          if (
            plan.some(({ detail }) =>
              /^(SCAN|SEARCH) orchestration_events($| USING INTEGER PRIMARY KEY \(rowid[<>])/.test(
                detail,
              ),
            )
          )
            wholeLogReads.push(query.slice(0, 120));
        }
        expect(eventReads.length).toBeGreaterThan(0);
        expect(wholeLogReads).toEqual([]);
        const replay = yield* restored.execute(peerScope, request);
        if (replay.type !== "observation") return yield* Effect.die("Expected replay");
        if (recovered.type !== "observation") return yield* Effect.die("Expected result");
        expect(replay.observation.result).toEqual(recovered.observation.result);
        expect(replay.observation.cursor).toBe(recovered.observation.cursor);
        if (recovered.type !== "observation") return yield* Effect.die("Expected observation");
        yield* restored.execute(peerScope, {
          ...request,
          operation: { type: "acknowledge", through: recovered.observation.cursor },
        });
        const ack = yield* sql<{
          cursor: number;
        }>`SELECT cursor FROM peer_task_observation_ack WHERE task_id=${taskId}`;
        expect(ack[0]?.cursor).toBe(recovered.observation.cursor);
        const forged = yield* control(b.environmentId, generation, {
          pair: { ...pair, childThreadId: nested.childThreadId! },
          operation: { type: "view", after: 0 },
        }).pipe(Effect.result);
        expect(forged._tag).toBe("Failure");
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live(
  "lifecycle381: parent Stop after the original reaches later nested work and a late result cannot wake it",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const spans: Array<Tracer.Span> = [];
        const b = yield* makeNode(descriptorOf("lifecycle-stop-b", "B")).pipe(
          Effect.withTracer(
            Tracer.make({
              span: (options) => {
                const span = new Tracer.NativeSpan(options);
                spans.push(span);
                return span;
              },
            }),
          ),
        );
        const a = yield* makeNode(descriptorOf("lifecycle-stop-a", "A"));
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("lifecycle-stop-parent");
        yield* seedParent(a, parentId);
        const receipt = yield* nativeCall(a, parentId, "delegate_task", {
          task: "Original and later nested work",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: selection.model,
          },
          clientRequestId: "stop-after-original381",
        });
        expect(receipt.isError, json(receipt.content)).not.toBe(true);
        const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
        const childId = yield* attachedChild(a, parentId, taskId);
        const original = yield* finishLifecycleRun(b, childId, "stop-original-result");
        const observed = (
          predicate: (
            task: import("@t3tools/contracts/orchestrationV2").OrchestrationV2Subagent,
          ) => boolean,
        ) =>
          a.orchestrator
            .streamStoredEventsFrom({
              threadId: parentId,
              afterSequence: 0,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === taskId &&
                  predicate(stored.event.payload),
              ),
              Stream.runHead,
              Effect.flatMap(Effect.fromOption),
            );
        yield* observed((task) => task.remoteChild?.latestResult?.runId === original);
        yield* readTaskResult(a, parentId, taskId);
        const follow = yield* nativeCall(a, parentId, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: childId,
          message: "Continue this job",
          clientRequestId: "stop-followup381",
        });
        expect(follow.isError, json(follow.content)).not.toBe(true);
        const laterRun = yield* activate(b, childId);
        const nested = yield* Effect.forEach(["listed", "archived"], (key) =>
          Effect.gen(function* () {
            const nestedReceipt = yield* nativeCall(b, childId, "delegate_task", {
              task: "Later nested work",
              target: { providerInstanceId: instanceId, model: selection.model },
              clientRequestId: `stop-nested381-${key}`,
            });
            expect(nestedReceipt.isError, json(nestedReceipt.content)).not.toBe(true);
            const { taskId: nestedId } = yield* decodeTaskReceipt(nestedReceipt.structuredContent);
            const threadId = (yield* b.threads.getThreadRecords(childId, [
              "subagents",
            ])).subagents.find((task) => task.id === nestedId)!.childThreadId!;
            return { threadId, runId: yield* activate(b, threadId) };
          }),
        );
        // Archiving a subagent leaves its run going.
        yield* b.threads.dispatch({
          type: "thread.archive",
          threadId: nested[1]!.threadId,
          commandId: CommandId.make("archive-nested381"),
        });
        yield* a.threads.dispatch({
          type: "thread.stop",
          threadId: parentId,
          commandId: CommandId.make("actual-parent-stop381"),
        });
        yield* a.threads.stopDelegatedTasks({
          threadId: parentId,
          commandId: CommandId.make("actual-parent-stop381"),
        });
        yield* observed((task) => task.remoteChild?.stop?.state === "acknowledged").pipe(
          Effect.raceFirst(
            observed((task) => task.remoteChild?.stop?.state === "unconfirmed").pipe(
              Effect.flatMap(() =>
                Effect.die(
                  new Error(
                    "The real parent Stop was denied after the parent run ended; the later destination run remains active.",
                  ),
                ),
              ),
            ),
          ),
        );
        // The snapshot covers every thread there, so reading it per descendant outlives the request.
        const authorizations = spans.filter(
          ({ name }) => name === "PeerTaskLifecycle.authorizeStop",
        );
        const snapshotReads = spans.filter((span) => {
          let parent =
            span.name === "ProjectionStore.readShellSnapshotRows" ? span.parent : Option.none();
          while (Option.isSome(parent) && parent.value._tag === "Span") {
            if (authorizations.includes(parent.value)) return true;
            parent = parent.value.parent;
          }
          return false;
        });
        expect(authorizations).toHaveLength(1);
        expect(snapshotReads).toHaveLength(0);
        yield* drainStops(b);
        expect(
          (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.find(
            (run) => run.id === laterRun,
          )?.status,
        ).toBe("interrupted");
        for (const { threadId, runId } of nested)
          expect(
            (yield* b.threads.getThreadRecords(threadId, ["runs"])).runs.find(
              (run) => run.id === runId,
            )?.status,
          ).toBe("interrupted");
        yield* observed((task) => task.remoteChild?.latestResult?.runId === laterRun);
        const stopped = yield* a.threads.getThreadRecords(parentId, ["subagents", "messages"]);
        expect(stopped.subagents.find((task) => task.id === taskId)).toMatchObject({
          result: "stop-original-result",
          remoteChild: { runId: original, stop: { state: "acknowledged" } },
          completionDelivery: { state: "disposed" },
        });
        const notices = stopped.messages
          .filter((message) => message.notification?.source.kind === "delegated_task")
          .map((message) => message.id);
        const run = (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.find(
          (run) => run.id === laterRun,
        )!;
        const now = yield* DateTime.now;
        const eventId = EventId.make("late-real-terminal381");
        yield* b.sink.write({
          events: [
            {
              id: eventId,
              type: "run.updated",
              threadId: childId,
              runId: laterRun,
              occurredAt: now,
              payload: { ...run, status: "completed", completedAt: now },
            },
          ],
        });
        yield* observed((task) => task.remoteChild?.latestResult?.eventId === eventId);
        const late = yield* a.threads.getThreadRecords(parentId, ["subagents", "messages"]);
        expect(late.subagents.find((task) => task.id === taskId)).toMatchObject({
          result: "stop-original-result",
          remoteChild: {
            runId: original,
            latestResult: { runId: laterRun, status: "completed", eventId },
          },
          completionDelivery: { state: "disposed" },
        });
        expect(
          late.messages
            .filter((message) => message.notification?.source.kind === "delegated_task")
            .map((message) => message.id),
        ).toEqual(notices);
        expect(yield* a.orchestrator.getThreadShell(childId)).toBe(null);
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live(
  "lifecycle1125: a nested thread above the Stop's mode refuses it whole and keeps its pending turn",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("whole-stop-b", "B"), "memory", {
          productionKernel: true,
        });
        const a = yield* makeNode(descriptorOf("whole-stop-a", "A"));
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("whole-stop-parent");
        yield* seedParent(a, parentId);
        const { taskId, childId } = yield* delegate(a, b, parentId, "whole-stop-job");
        yield* activate(b, childId);
        yield* nativeCall(b, childId, "delegate_task", {
          task: "Nested work",
          target: { providerInstanceId: instanceId, model: selection.model },
          clientRequestId: "whole-stop-nested",
        });
        const nestedId = (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents[0]!
          .childThreadId!;
        for (const [node, threadId] of [
          [a, parentId],
          [b, childId],
        ] as const)
          yield* node.threads.dispatch({
            type: "thread.runtime-mode.set",
            threadId,
            commandId: CommandId.make(`whole-stop-lower:${threadId}`),
            runtimeMode: "auto",
          });
        const stopped = yield* a.remote
          .requestStop(parentId, taskId, "whole-stop")
          .pipe(Effect.result);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        expect({
          starts:
            yield* sql`SELECT status FROM orchestration_v2_effect_outbox WHERE thread_id=${nestedId} AND effect_type='provider-turn.start'`,
          held: yield* isThreadRetired(nestedId).pipe(
            Effect.provideService(ProjectionStore.ProjectionStoreV2, b.projections),
          ),
        }).toEqual({ starts: [{ status: "pending" }], held: false });
        expect(stopped).toMatchObject({
          _tag: "Failure",
          failure: { code: "runtime_mode_escalation_denied" },
        });
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live(
  "lifecycle1127: an accepted Stop cancels pending descendant turns even if modes later change",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("raised-stop-b", "B"), "memory", {
          productionKernel: true,
        });
        const a = yield* makeNode(descriptorOf("raised-stop-a", "A"));
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("raised-stop-parent");
        yield* seedParent(a, parentId);
        const { taskId, childId } = yield* delegate(a, b, parentId, "raised-stop-job");
        yield* activate(b, childId);
        const startNested = Effect.fn("startNested")(function* (key: string) {
          const receipt = yield* nativeCall(b, childId, "delegate_task", {
            task: key,
            target: { providerInstanceId: instanceId, model: selection.model },
            clientRequestId: `raised-stop-${key}`,
          });
          const { taskId: nestedId } = yield* decodeTaskReceipt(receipt.structuredContent);
          return (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents.find(
            (task) => task.id === nestedId,
          )!.childThreadId!;
        });
        const setMode = (
          node: typeof a | typeof b,
          threadId: ThreadId,
          runtimeMode: "auto" | "full-access",
        ) =>
          node.threads.dispatch({
            type: "thread.runtime-mode.set",
            threadId,
            commandId: CommandId.make(`raised-stop:${threadId}:${runtimeMode}`),
            runtimeMode,
          });
        const withinId = yield* startNested("within");
        const raisedId = yield* startNested("raised");
        yield* setMode(a, parentId, "auto");
        for (const threadId of [childId, withinId, raisedId]) yield* setMode(b, threadId, "auto");

        const dispatch = b.threads.dispatch;
        let lateId: ThreadId | undefined;
        const spy = vi.spyOn(b.threads, "dispatch").mockImplementation((command) =>
          command.type !== "thread.stop" || command.threadId !== childId
            ? dispatch(command)
            : Effect.gen(function* () {
                lateId = yield* startNested("late");
                yield* setMode(b, lateId, "full-access");
                yield* setMode(b, raisedId, "full-access");
              }).pipe(Effect.orDie, Effect.andThen(dispatch(command))),
        );
        yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()));
        yield* a.remote.requestStop(parentId, taskId, "raised-stop");
        yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "subagent.updated" &&
                event.payload.remoteChild?.stop?.state === "acknowledged",
            ),
            Stream.runHead,
          );
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const starts = Effect.fn("starts")(function* (threadId: ThreadId) {
          return yield* sql`SELECT status FROM orchestration_v2_effect_outbox WHERE thread_id=${threadId} AND effect_type='provider-turn.start'`;
        });
        expect({
          within: yield* starts(withinId),
          raised: yield* starts(raisedId),
          late: yield* starts(lateId!),
        }).toEqual({
          within: [{ status: "cancelled" }],
          raised: [{ status: "cancelled" }],
          late: [{ status: "cancelled" }],
        });
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live(
  "lifecycle1125: an accepted Stop reaches late subagents and leaves unrelated threads alone",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("late-stop-b", "B"), "memory", {
          productionKernel: true,
        });
        const a = yield* makeNode(descriptorOf("late-stop-a", "A"));
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("late-stop-parent");
        yield* seedParent(a, parentId);
        const { taskId, childId } = yield* delegate(a, b, parentId, "late-stop-job");
        yield* activate(b, childId);
        yield* nativeCall(b, childId, "delegate_task", {
          task: "Nested work",
          target: { providerInstanceId: instanceId, model: selection.model },
          clientRequestId: "late-stop-nested",
        });
        const listedId = (yield* b.threads.getThreadRecords(childId, ["subagents"])).subagents[0]!
          .childThreadId!;
        yield* activate(b, listedId);
        const startedId = ThreadId.make("late-stop-started");
        const belowId = ThreadId.make("late-stop-below");
        const unrelatedId = ThreadId.make("late-stop-unrelated");
        for (const threadId of [startedId, belowId, unrelatedId]) yield* seedParent(b, threadId);
        // The Stop may reach only threads within its source's mode, so this one is refused.
        for (const [node, threadId] of [
          [a, parentId],
          ...[childId, listedId, belowId].map((id) => [b, id] as const),
        ] as const)
          yield* node.threads.dispatch({
            type: "thread.runtime-mode.set",
            threadId,
            commandId: CommandId.make(`late-stop-lower:${threadId}`),
            runtimeMode: "auto",
          });
        const stopState = (state: string) =>
          a.orchestrator
            .streamStoredEventsFrom({
              threadId: parentId,
              afterSequence: 0,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                ({ event }) =>
                  event.type === "subagent.updated" &&
                  event.payload.id === taskId &&
                  event.payload.remoteChild?.stop?.state === state,
              ),
              Stream.runHead,
            );
        yield* a.remote.requestStop(parentId, taskId, "late-stop");
        yield* stopState("acknowledged");

        // Subagents without a delegated-task record, like Spectrum Drafters.
        for (const [threadId, parentThreadId] of [
          [startedId, childId],
          [belowId, startedId],
        ] as const) {
          const { thread } = yield* b.threads.getThreadRecords(threadId, []);
          yield* b.sink.write({
            events: [
              {
                id: EventId.make(`below:${threadId}`),
                type: "thread.metadata-updated",
                threadId,
                occurredAt: yield* DateTime.now,
                payload: {
                  ...thread,
                  lineage: { ...thread.lineage, parentThreadId, relationshipToParent: "subagent" },
                },
              },
            ],
          });
        }
        for (const threadId of [startedId, belowId, unrelatedId])
          yield* activeProvider(b, threadId);
        const unrelatedSequence = yield* b.threads.getThreadEventSequence(unrelatedId);
        yield* drainStops(b);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        expect(
          yield* sql`SELECT thread_id,status FROM orchestration_v2_effect_outbox WHERE effect_type='provider-turn.interrupt' ORDER BY thread_id`,
        ).toEqual([
          { thread_id: belowId, status: "succeeded" },
          { thread_id: startedId, status: "succeeded" },
        ]);
        expect(yield* b.threads.getThreadEventSequence(unrelatedId)).toBe(unrelatedSequence);
      }),
    ).pipe(Effect.provide(lifecycleServices)),
);

it.live(
  "lifecycle381: preserves a whole long original result across bounded result and client message pages",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("lifecycle-long-b", "B"));
        const a = yield* makeNode(descriptorOf("lifecycle-long-a", "A"));
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("lifecycle-long-parent");
        yield* seedParent(a, parentId);
        const receipt = yield* nativeCall(a, parentId, "delegate_task", {
          task: "Long result",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: selection.model,
          },
          clientRequestId: "long381",
        });
        expect(receipt.isError, json(receipt.content)).not.toBe(true);
        const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
        const childId = yield* attachedChild(a, parentId, taskId);
        const text = "begin381\n" + "x".repeat(120000) + "\nend381";
        const runId = yield* finishLifecycleRun(b, childId, "long381", "completed", text);
        yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                stored.event.payload.remoteChild?.latestResult?.runId === runId,
            ),
            Stream.runHead,
          );
        const task = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
          (task) => task.id === taskId,
        )!;
        expect(task.result === text).toBe(true);
        expect(task.remoteChild?.latestResult?.text === text).toBe(true);
        expect(task.remoteChild?.latestResult?.truncated).toBe(false);
        let after = 0;
        let offset = 0;
        let combined = "";
        for (let page = 0; page < 6; page++) {
          const view = yield* a.remote.view(parentId, taskId, after, offset);
          expect(
            view.messages.reduce((count, message) => count + message.text.length, 0),
          ).toBeLessThanOrEqual(50000);
          combined += view.messages
            .filter((message) => message.role === "assistant")
            .map((message) => message.text)
            .join("");
          if (view.nextCursor === null) break;
          after = view.nextCursor;
          offset = view.nextTextOffset ?? 0;
        }
        expect(combined === text).toBe(true);
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live(
  "lifecycle381: cancellation interrupts a held result continuation without publishing its partial first result",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("lifecycle-page-stop-b", "B"));
        const a = yield* makeNode(descriptorOf("lifecycle-page-stop-a", "A"));
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("lifecycle-page-stop-parent");
        yield* seedParent(a, parentId);
        const receipt = yield* nativeCall(a, parentId, "delegate_task", {
          task: "Page cancellation",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: selection.model,
          },
          clientRequestId: "page-stop381",
        });
        expect(receipt.isError, json(receipt.content)).not.toBe(true);
        const { taskId } = yield* decodeTaskReceipt(receipt.structuredContent);
        const childId = yield* attachedChild(a, parentId, taskId);
        yield* Ref.set(a.holdResultPage, true);
        const runId = yield* finishLifecycleRun(
          b,
          childId,
          "page-stop381",
          "completed",
          "late381" + "x".repeat(60000),
        );
        yield* Deferred.await(a.resultPageStarted);
        const cancelled = yield* nativeCall(a, parentId, "task_cancel", {
          taskId,
          clientRequestId: "cancel-page381",
        });
        expect(cancelled.isError, json(cancelled.content)).not.toBe(true);
        expect(cancelled.structuredContent).toMatchObject({
          taskId,
          status: "cancel_requested",
          stopState: "acknowledged",
        });
        const event = yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                stored.event.payload.remoteChild?.stop?.state === "acknowledged",
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        // Acceptance disposes the wake; the task's result is still the destination's to give.
        expect(event.event.type === "subagent.updated" && event.event.payload).toMatchObject({
          result: null,
          completionDelivery: { state: "disposed" },
        });
        yield* Ref.set(a.holdResultPage, false);
        yield* Deferred.succeed(a.releaseResultPage, undefined);
        yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                stored.event.payload.remoteChild?.latestResult?.runId === runId,
            ),
            Stream.runHead,
          );
        const task = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
          (task) => task.id === taskId,
        )!;
        // The whole first result lands after acceptance, quietly, as a local cancel's would.
        expect(task.result).toBe("late381" + "x".repeat(60000));
        expect(task.status).toBe("completed");
        expect(task.completionDelivery?.state).toBe("disposed");
        expect(task.remoteChild?.latestResult?.text.length).toBe(60007);
        const drainWith = (failStop: boolean) =>
          EffectWorker.OrchestrationEffectWorkerV2.pipe(
            Effect.provide(
              EffectWorker.layerWithOptions({ maxAttempts: 1 }).pipe(
                Layer.provide(
                  Layer.succeed(EffectWorker.OrchestrationEffectExecutorV2, {
                    execute: (effect) =>
                      failStop && effect.request.type === "delegated-tasks.stop"
                        ? Effect.fail(
                            new EffectWorker.OrchestrationEffectExecutionError({
                              effectId: effect.id,
                              effectType: effect.request.type,
                              cause: "Fixture rejects native stop completion",
                            }),
                          )
                        : Effect.void,
                  }),
                ),
                Layer.provide(Layer.succeedContext(b.runtime)),
              ),
            ),
          );
        const stoppedObservation = (
          predicate: (
            remote: NonNullable<
              import("@t3tools/contracts/orchestrationV2").OrchestrationV2Subagent["remoteChild"]
            >,
          ) => boolean,
        ) =>
          a.orchestrator
            .streamStoredEventsFrom({
              threadId: parentId,
              afterSequence: 0,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === taskId &&
                  stored.event.payload.remoteChild !== undefined &&
                  predicate(stored.event.payload.remoteChild),
              ),
              Stream.runHead,
              Effect.flatMap(Effect.fromOption),
            );
        yield* (yield* drainWith(true)).drain();
        const failed = yield* stoppedObservation(
          (remote) =>
            remote.stop?.state === "unconfirmed" &&
            remote.snapshot?.stopExecution?.state === "failed",
        );
        expect(
          failed.event.type === "subagent.updated" &&
            failed.event.payload.remoteChild?.stoppedThere,
        ).not.toBe(true);
        const failedCommand =
          failed.event.type === "subagent.updated"
            ? failed.event.payload.remoteChild?.stop?.destinationCommandId
            : undefined;
        expect(failedCommand).toBeDefined();
        // The same key never resends a Stop whose execution failed; only a fresh cancel does.
        const bEffects = () =>
          Context.get(
            b.database,
            SqlClient.SqlClient,
          )`SELECT effect_id FROM orchestration_v2_effect_outbox ORDER BY effect_id`;
        const effectsBefore = yield* bEffects();
        const sameKey = yield* nativeCall(a, parentId, "task_cancel", {
          taskId,
          clientRequestId: "cancel-page381",
        });
        expect(sameKey.structuredContent).toMatchObject({ stopState: "unconfirmed" });
        expect(yield* bEffects()).toEqual(effectsBefore);
        const retried = yield* nativeCall(a, parentId, "task_cancel", {
          taskId,
          clientRequestId: "retry-native-stop381",
        });
        expect(retried.isError, json(retried.content)).not.toBe(true);
        yield* stoppedObservation(
          (remote) =>
            remote.stop?.state === "acknowledged" &&
            remote.stop.destinationCommandId !== undefined &&
            remote.stop.destinationCommandId !== failedCommand,
        );
        yield* (yield* drainWith(false)).drain();
        const confirmed = yield* stoppedObservation((remote) => remote.stop?.state === "confirmed");
        expect(confirmed.event.type === "subagent.updated" && confirmed.event.payload.result).toBe(
          "late381" + "x".repeat(60000),
        );
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live(
  "lifecycle381: durable stopped-parent control denies forged intent and mode escalation and replays a lost Stop without stopping later work",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("stop-control-b", "B"), "disk");
        const a = yield* makeNode(descriptorOf("stop-control-a", "A"), "disk");
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("stop-control-parent");
        yield* seedParent(a, parentId);
        const { taskId, childId } = yield* delegate(a, b, parentId, "stop-control-job");
        yield* activate(b, childId);
        yield* a.stopConnections;
        yield* a.threads.dispatch({
          type: "thread.stop",
          threadId: parentId,
          commandId: CommandId.make("stop-control-parent381"),
        });
        yield* a.threads.stopDelegatedTasks({
          threadId: parentId,
          commandId: CommandId.make("stop-control-parent381"),
        });
        yield* a.remote.requestStop(parentId, taskId, "client-stop:review-first381");
        const task = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
          (t) => t.id === taskId,
        )!;
        const remote = task.remoteChild!;
        const generation = remote.launch!.linkIdentity;
        const pair = {
          parentEnvironmentId: a.environmentId,
          parentThreadId: parentId,
          taskId,
          childEnvironmentId: b.environmentId,
          childThreadId: childId,
          childRunId: null,
        };
        const operation = { type: "stop" as const, requestId: remote.stop!.requestId };
        const sourceConflict = yield* a.remote
          .requestStop(parentId, taskId, operation.requestId, "changed semantics")
          .pipe(Effect.result);
        expect(sourceConflict._tag).toBe("Failure");
        expect(
          (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
            (candidate) => candidate.id === taskId,
          )?.remoteChild?.stop,
        ).toEqual(remote.stop);
        let connected = yield* a.reconnect();
        const state = () => b.threads.getThreadEventSequence(childId);
        const before = yield* state();
        const initialOutbox = yield* Context.get(
          b.database,
          SqlClient.SqlClient,
        )`SELECT effect_id FROM orchestration_v2_effect_outbox ORDER BY effect_id`;
        const denied = (input: Parameters<NonNullable<typeof connected.peers.taskLifecycle>>[2]) =>
          connected.peers.taskLifecycle!(b.environmentId, generation, input).pipe(
            Effect.result,
            Effect.tap((result) => Effect.sync(() => expect(result._tag).toBe("Failure"))),
          );
        yield* denied({ pair, operation: { ...operation, requestId: "never-accepted381" } });
        yield* denied({ pair: { ...pair, taskId: NodeId.make("other-task381") }, operation });
        yield* denied({ pair: { ...pair, childThreadId: parentId }, operation });
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          threadId: parentId,
          commandId: CommandId.make("stop-control-auto"),
          runtimeMode: "auto",
        });
        // A source that negotiated typed outcomes learns the refusal; nothing happens there.
        const refused = yield* connected.peers.taskLifecycle!(b.environmentId, generation, {
          pair,
          operation,
        });
        expect(refused).toEqual({ type: "stop_refused", reason: "runtime_mode" });
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          threadId: parentId,
          commandId: CommandId.make("stop-control-full"),
          runtimeMode: "full-access",
        });
        yield* a.threads.dispatch({
          type: "thread.interaction-mode.set",
          threadId: parentId,
          commandId: CommandId.make("stop-control-plan"),
          interactionMode: "plan",
        });
        expect(
          yield* connected.peers.taskLifecycle!(b.environmentId, generation, { pair, operation }),
        ).toEqual({ type: "stop_refused", reason: "interaction_mode" });
        yield* a.threads.dispatch({
          type: "thread.interaction-mode.set",
          threadId: parentId,
          commandId: CommandId.make("stop-control-default"),
          interactionMode: "default",
        });
        expect(yield* state()).toBe(before);
        expect(
          yield* Context.get(
            b.database,
            SqlClient.SqlClient,
          )`SELECT effect_id FROM orchestration_v2_effect_outbox ORDER BY effect_id`,
        ).toEqual(initialOutbox);
        const currentSession = (yield* b.linkedSessions)[0]!;
        const expiry = (yield* Context.get(b.database, SqlClient.SqlClient)<{
          expires_at: string;
        }>`SELECT expires_at FROM auth_sessions WHERE session_id=${currentSession.sessionId}`)[0]!
          .expires_at;
        yield* Context.get(
          b.database,
          SqlClient.SqlClient,
        )`UPDATE auth_sessions SET expires_at='2020-01-01T00:00:00.000Z' WHERE session_id=${currentSession.sessionId}`;
        yield* denied({ pair, operation });
        yield* Context.get(
          b.database,
          SqlClient.SqlClient,
        )`UPDATE auth_sessions SET expires_at=${expiry} WHERE session_id=${currentSession.sessionId}`;
        expect(yield* state()).toBe(before);
        yield* b.threads.dispatch({
          type: "thread.runtime-mode.set",
          threadId: childId,
          commandId: CommandId.make("stop-positive-narrow-target381"),
          runtimeMode: "auto",
        });
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          threadId: parentId,
          commandId: CommandId.make("stop-positive-narrow-source381"),
          runtimeMode: "auto",
        });
        yield* Ref.set(a.dropAckResponses, 1);
        const lost = yield* connected.peers.taskLifecycle!(b.environmentId, generation, {
          pair,
          operation,
        }).pipe(Effect.result);
        expect(lost._tag).toBe("Failure");
        yield* Deferred.await(a.ackResponseLost);
        const committed = yield* state();
        expect(committed).toBeGreaterThan(before);
        yield* connected.stop;
        connected = yield* a.reconnect();
        const replay = yield* connected.peers.taskLifecycle!(b.environmentId, generation, {
          pair,
          operation,
        });
        expect(replay.type).toBe("stop");
        expect(yield* state()).toBe(committed);
        yield* denied({ pair, operation: { ...operation, reason: "changed semantics" } });
        const effects = yield* Context.get(b.database, SqlClient.SqlClient)<{
          effect_id: string;
          thread_id: string;
        }>`SELECT effect_id,thread_id FROM orchestration_v2_effect_outbox WHERE command_id=${replay.type === "stop" ? replay.commandId : "missing"}`;
        expect(effects.length).toBeGreaterThan(0);
        expect(yield* state()).toBe(committed);
        yield* b.threads.dispatch({
          type: "thread.runtime-mode.set",
          threadId: childId,
          commandId: CommandId.make("raise-target-before-native-claim381"),
          runtimeMode: "full-access",
        });
        yield* drainStops(b);
        const stopEffects = yield* Context.get(b.database, SqlClient.SqlClient)<{
          status: string;
        }>`SELECT status FROM orchestration_v2_effect_outbox WHERE command_id=${replay.type === "stop" ? replay.commandId : "missing"}`;
        expect(stopEffects.length).toBeGreaterThan(0);
        expect(stopEffects.every((effect) => effect.status === "succeeded")).toBe(true);
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          threadId: parentId,
          commandId: CommandId.make("restore-stop-native-claim381"),
          runtimeMode: "full-access",
        });
        // A fresh local input after the accepted Stop is independent later work.
        yield* b.threads.dispatch({
          type: "message.dispatch",
          threadId: childId,
          commandId: CommandId.make("independent-after-stop381"),
          messageId: MessageId.make("independent-after-stop381"),
          text: "Independent later work",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const later = yield* activate(b, childId);
        const laterSequence = yield* state();
        const same = yield* connected.peers.taskLifecycle!(b.environmentId, generation, {
          pair,
          operation,
        });
        expect(same).toEqual(replay);
        expect(yield* state()).toBe(laterSequence);
        expect(
          (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.find((r) => r.id === later)
            ?.status,
        ).toBe("running");
        // An old lost reply cannot replace a newer deliberate obligation.
        yield* Effect.all(
          [
            a.remote.requestStop(parentId, taskId, "client-stop:review-newer381", "later work"),
            a.remote.requestStop(parentId, taskId, operation.requestId),
            a.remote.requestStop(parentId, taskId, "client-stop:review-newer381", "later work"),
          ],
          { concurrency: "unbounded" },
        );
        const newer = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
          (candidate) => candidate.id === taskId,
        )!.remoteChild!.stop;
        yield* a.remote.requestStop(parentId, taskId, operation.requestId);
        expect(
          (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
            (candidate) => candidate.id === taskId,
          )!.remoteChild!.stop,
        ).toEqual(newer);
        yield* a.threads.dispatch({
          type: "delegated_task.remote.observe",
          commandId: CommandId.make("serialized-old-replay381"),
          parentThreadId: parentId,
          taskId,
          stop: { requestId: operation.requestId, state: "pending" },
        });
        expect(
          (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
            (candidate) => candidate.id === taskId,
          )!.remoteChild!.stop,
        ).toEqual(newer);
        const historicalConflict = yield* a.remote
          .requestStop(parentId, taskId, operation.requestId, "changed historical reason")
          .pipe(Effect.result);
        expect(historicalConflict._tag).toBe("Failure");
        yield* connected.stop;
        connected = yield* a.reconnect();
        yield* Context.get(connected.services, RemoteDelegation.RemoteDelegation).start();
        const stopEvent = yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                stored.event.payload.remoteChild?.stop?.requestId ===
                  "client-stop:review-newer381" &&
                stored.event.payload.remoteChild.stop.state === "acknowledged",
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        expect(
          stopEvent.event.type === "subagent.updated" &&
            stopEvent.event.payload.remoteChild?.stop?.destinationCommandId,
        ).not.toBe(replay.type === "stop" ? replay.commandId : undefined);
        yield* drainStops(b);
        expect(
          (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.find(
            (run) => run.id === later,
          )?.status,
        ).toBe("interrupted");
        yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === taskId &&
                stored.event.payload.remoteChild?.stop?.requestId ===
                  "client-stop:review-newer381" &&
                stored.event.payload.remoteChild.stop.state === "confirmed",
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        // The newer obligation was recorded once and only moved forward; observations committed
        // while its Stop was in flight carry it unchanged.
        const stopStates = yield* Context.get(a.database, SqlClient.SqlClient)<{
          state: string;
        }>`SELECT json_extract(payload_json,'$.remoteChild.stop.state') AS state FROM orchestration_events WHERE stream_id=${parentId} AND event_type='subagent.updated' AND json_extract(payload_json,'$.id')=${taskId} AND json_extract(payload_json,'$.remoteChild.stop.requestId')='client-stop:review-newer381' ORDER BY sequence`;
        expect(
          stopStates
            .map((row) => row.state)
            .filter((state, index, states) => state !== states[index - 1]),
        ).toEqual(["pending", "acknowledged", "confirmed"]);
        yield* connected.stop;
        yield* a.threads.dispatch({
          type: "delegated_task.remote.observe",
          commandId: CommandId.make("new-stop-obligation381"),
          parentThreadId: parentId,
          taskId,
          stop: { requestId: "new-deliberate-stop381", state: "pending" },
        });
        const afterNewStopSequence = yield* state();
        const session = (yield* b.linkedSessions)[0]!;
        yield* b.auth.revokeSession(session.sessionId);
        yield* denied({ pair, operation: { type: "stop", requestId: "new-deliberate-stop381" } });
        expect(yield* state()).toBe(afterNewStopSequence);
        yield* linkTo(a.links, b, "full-access");
        yield* denied({ pair, operation: { type: "stop", requestId: "new-deliberate-stop381" } });
        expect(yield* state()).toBe(afterNewStopSequence);
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live(
  "lifecycle381: native Stop recovery carries only each hop's accepted obligation from stopped A through B to C",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const c = yield* makeNode(descriptorOf("stop-chain-c", "C"), "disk");
        const b = yield* makeNode(descriptorOf("stop-chain-b", "B"), "disk");
        const a = yield* makeNode(descriptorOf("stop-chain-a", "A"), "disk");
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(b.links, c, "full-access");
        const parentId = ThreadId.make("stop-chain-parent");
        yield* seedParent(a, parentId);
        yield* a.forwarding.call(
          caller(a, parentId),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const first = yield* delegate(a, b, parentId, "stop-chain-a-b");
        const bRun = yield* activate(b, first.childId);
        const second = yield* delegate(b, c, first.childId, "stop-chain-b-c");
        const cRun = yield* activate(c, second.childId);
        const observed = (
          node: Node,
          parent: ThreadId,
          taskId: NodeId,
          state: string,
          requestId?: string,
        ) =>
          node.orchestrator
            .streamStoredEventsFrom({
              threadId: parent,
              afterSequence: 0,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === taskId &&
                  stored.event.payload.remoteChild?.stop?.state === state &&
                  (requestId === undefined ||
                    stored.event.payload.remoteChild.stop.requestId === requestId),
              ),
              Stream.runHead,
              Effect.flatMap(Effect.fromOption),
            );
        // B is the acting parent of C. Its own modes bound this new Stop.
        yield* b.threads.dispatch({
          type: "thread.runtime-mode.set",
          threadId: first.childId,
          commandId: CommandId.make("stop-chain-lower-b"),
          runtimeMode: "auto",
        });
        const cBeforeNative = yield* c.threads.getThreadEventSequence(second.childId);
        const nativeCancel = yield* nativeCall(b, first.childId, "task_cancel", {
          taskId: second.taskId,
          clientRequestId: "stop-chain-native-ceiling",
        });
        // C refuses inline and keeps running: the cancel answers with the local mode error.
        expect(nativeCancel.isError).toBe(true);
        expect(json(nativeCancel.content)).toContain("runtime_mode_escalation_denied");
        yield* observed(b, first.childId, second.taskId, "refused");
        expect(
          (yield* b.threads.getThreadRecords(first.childId, ["subagents"])).subagents.find(
            (task) => task.id === second.taskId,
          ),
        ).toMatchObject({ result: null, remoteChild: { stop: { refusal: "runtime_mode" } } });
        expect(yield* c.threads.getThreadEventSequence(second.childId)).toBe(cBeforeNative);
        yield* a.threads.dispatch({
          type: "thread.stop",
          threadId: parentId,
          commandId: CommandId.make("stop-chain-a-first"),
        });
        yield* a.threads.stopDelegatedTasks({
          threadId: parentId,
          commandId: CommandId.make("stop-chain-a-first"),
        });
        yield* observed(a, parentId, first.taskId, "acknowledged");
        expect((yield* a.threads.getThreadShell(parentId))?.activeRunId).toBeNull();
        expect(
          (yield* b.threads.getThreadRecords(first.childId, ["runs"])).runs.find(
            (run) => run.id === bRun,
          )?.status,
        ).toBe("interrupted");
        // Before the native descendant effect executes, C is still running and A cannot confirm.
        expect(
          (yield* c.threads.getThreadRecords(second.childId, ["runs"])).runs.find(
            (run) => run.id === cRun,
          )?.status,
        ).toBe("running");
        yield* drainStops(b);
        const obligation = (yield* b.threads.getThreadRecords(first.childId, [
          "subagents",
        ])).subagents.find((task) => task.id === second.taskId)!.remoteChild!.stop!;
        // C refuses the lowered B's Stop for good; it keeps running and nothing is resent.
        yield* observed(b, first.childId, second.taskId, "refused", obligation.requestId);
        const aTask = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
          (task) => task.id === first.taskId,
        )!;
        expect(aTask.remoteChild?.stop?.state).not.toBe("confirmed");
        const cRunning = (yield* c.threads.getThreadRecords(second.childId, ["runs"])).runs.find(
          (run) => run.id === cRun,
        )!;
        expect(cRunning.status).toBe("running");
        // C ends by itself: a refused Stop is not outstanding, so B settles and A confirms its own.
        yield* finishLifecycleRun(
          c,
          second.childId,
          "stop-chain-c-done",
          "completed",
          "C done",
          cRun,
        );
        yield* drainStops(c);
        yield* observed(a, parentId, first.taskId, "confirmed");
        const bTask = (yield* b.threads.getThreadRecords(first.childId, [
          "subagents",
        ])).subagents.find((task) => task.id === second.taskId)!;
        expect(bTask.remoteChild?.stop).toMatchObject({
          requestId: obligation.requestId,
          state: "refused",
          refusal: "runtime_mode",
        });
        expect(bTask.remoteChild?.stop?.destinationCommandId).toBeUndefined();
        expect(
          (yield* c.threads.getThreadRecords(second.childId, ["runs"])).runs.find(
            (run) => run.id === cRun,
          )?.status,
        ).toBe("completed");
        expect((yield* a.threads.getThreadShell(parentId))?.activeRunId).toBeNull();
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live("lifecycle381: same public cancellation replays after an in-flight launch attaches", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("review-attach-b", "B"), "disk");
      const a = yield* makeNode(descriptorOf("review-attach-a", "A"), "disk");
      yield* linkTo(a.links, b, "full-access");
      const parentId = ThreadId.make("review-attach-parent");
      yield* seedParent(a, parentId);
      yield* Ref.set(a.holdLaunchReply, true);
      yield* nativeCall(a, parentId, "delegate_task", {
        task: "Cancel an accepted launch with a delayed reply",
        target: {
          environmentId: b.environmentId,
          projectId: b.project.id,
          providerInstanceId: instanceId,
          model: selection.model,
        },
        clientRequestId: "review-attach-launch",
      }).pipe(Effect.forkScoped);
      yield* Deferred.await(a.launchReplyHeld);
      const before = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents[0]!;
      expect(before.remoteChild?.threadId).toBeUndefined();
      const stop = { taskId: before.id, clientRequestId: "review-attach-stop" };
      const stopCredential = yield* a.registry.issue({
        threadId: parentId,
        providerInstanceId: instanceId,
        capabilities: new Set(["orchestration"]),
      });
      const accepted = yield* nativeCall(
        a,
        parentId,
        "task_cancel",
        stop,
        new Set(["orchestration"]),
        stopCredential,
      );
      expect(accepted.isError, json(accepted.content)).not.toBe(true);
      const sameBeforeAttach = yield* nativeCall(
        a,
        parentId,
        "task_cancel",
        stop,
        new Set(["orchestration"]),
        stopCredential,
      );
      expect(sameBeforeAttach.isError, json(sameBeforeAttach.content)).not.toBe(true);
      const intent = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents[0]!
        .remoteChild!.stop!;
      yield* Ref.set(a.holdLaunchReply, false);
      yield* Deferred.succeed(a.releaseLaunchReply, undefined);
      const childId = yield* attachedChild(a, parentId, before.id);
      const after = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents[0]!;
      expect(after.remoteChild?.stop?.requestId).toBe(intent.requestId);
      expect(after.remoteChild?.threadId).toBe(childId);
      const history = yield* Context.get(
        a.database,
        SqlClient.SqlClient,
      )`SELECT sequence,json_extract(payload_json,'$.remoteChild.threadId') AS target,json_extract(payload_json,'$.remoteChild.stop.requestId') AS request_id FROM orchestration_events WHERE stream_id=${parentId} AND event_type='subagent.updated' AND json_extract(payload_json,'$.remoteChild.stop.requestId')=${intent.requestId} ORDER BY sequence`;
      expect(history.some((row) => row.target === null)).toBe(true);
      expect(history.some((row) => row.target === childId)).toBe(true);
      const replay = yield* nativeCall(
        a,
        parentId,
        "task_cancel",
        stop,
        new Set(["orchestration"]),
        stopCredential,
      );

      expect(replay.isError, json(replay.content)).not.toBe(true);
      yield* a.stopConnections;
      const restored = yield* a.reconnect();
      const resumed = Context.get(restored.services, RemoteDelegation.RemoteDelegation);
      const current = (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
        (task) => task.id === before.id,
      )!;
      const destinationBefore = yield* b.threads.getThreadEventSequence(childId);
      // A projection target alone cannot mint the original accepted attachment.
      for (const changed of [
        { ...current.remoteChild!, threadId: ThreadId.make("forged-other-child") },
        {
          ...current.remoteChild!,
          environmentId: EnvironmentId.make("forged-other-environment"),
        },
        {
          ...current.remoteChild!,
          launch: { ...current.remoteChild!.launch!, linkIdentity: "replacement-generation" },
        },
        {
          ...current.remoteChild!,
          launch: { ...current.remoteChild!.launch!, clientRequestId: "replacement-launch" },
        },
      ]) {
        const event = yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(Stream.runHead, Effect.flatMap(Effect.fromOption));
        if (event.event.type !== "subagent.updated")
          return yield* Effect.die("Missing persisted task");
        yield* a.sink.write({
          events: [
            {
              ...event.event,
              id: EventId.make(
                `forged-attachment:${changed.threadId}:${changed.environmentId}:${changed.launch!.linkIdentity}:${changed.launch!.clientRequestId}`,
              ),
              payload: { ...current, remoteChild: changed },
            },
          ],
        });
        expect(
          (yield* resumed.requestStop(parentId, before.id, intent.requestId).pipe(Effect.result))
            ._tag,
        ).toBe("Failure");
      }
      const now = yield* DateTime.now;
      yield* a.sink.write({
        events: [
          {
            id: EventId.make("restore-original-attachment"),
            type: "subagent.updated",
            threadId: parentId,
            occurredAt: now,
            payload: current,
          },
        ],
      });
      expect(yield* b.threads.getThreadEventSequence(childId)).toBe(destinationBefore);
      const afterRestart = yield* nativeCall(
        a,
        parentId,
        "task_cancel",
        stop,
        new Set(["orchestration"]),
        stopCredential,
      );
      expect(afterRestart.isError, json(afterRestart.content)).not.toBe(true);
      yield* resumed.requestStop(
        parentId,
        before.id,
        "client-stop:attachment-newer",
        "later intent",
      );
      const oldRetry = yield* nativeCall(
        a,
        parentId,
        "task_cancel",
        stop,
        new Set(["orchestration"]),
        stopCredential,
      );
      expect(oldRetry.isError, json(oldRetry.content)).not.toBe(true);
      expect(
        (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
          (task) => task.id === before.id,
        )?.remoteChild?.stop?.requestId,
      ).toBe("client-stop:attachment-newer");
    }),
  ).pipe(
    Effect.provide(
      Layer.merge(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live(
  "lifecycle381: production kernel exports the authenticated lifecycle transport and registered delegation",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("native-route-b", "B"), "disk", {
          productionKernel: true,
        });
        const a = yield* makeNode(descriptorOf("native-route-a", "A"), "disk", {
          productionKernel: true,
        });
        yield* linkTo(a.links, b, "full-access");
        const session = (yield* b.linkedSessions)[0];
        expect(session).toBeDefined();
        // A lifecycle-capability probe is an authenticated peer operation, not a descriptor assertion.
        const peers = Context.get(a.services, PeerMcpClient.PeerMcpClient);
        yield* peers.requireTaskLifecycle!(b.environmentId);
        const parentId = ThreadId.make("native-route-parent");
        yield* seedParent(a, parentId);
        const launched = yield* nativeCall(a, parentId, "delegate_task", {
          task: "Return native route evidence",
          mode: "async",
          clientRequestId: "native-route-job",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
        });
        expect(launched.isError, json(launched.content)).not.toBe(true);
        const { taskId } = yield* decodeTaskReceipt(launched.structuredContent);
        const childId = yield* attachedChild(a, parentId, taskId);
        const view = yield* a.remote.view(parentId, taskId, 0);
        expect(view.threadId).toBe(childId);
        expect(view.environmentId).toBe(b.environmentId);
        expect(
          (yield* a.threads.getThreadRecords(parentId, ["subagents"])).subagents.find(
            (task) => task.id === taskId,
          )?.remoteChild?.launch?.lifecycleVersion,
        ).toBe(1);
        const http = yield* HttpClient.HttpClient;
        const unauthenticated = yield* http.execute(
          HttpClientRequest.get(`${b.url}/mcp/peer-control/tasks`),
        );
        expect(unauthenticated.status).toBe(401);
        const runId = yield* activate(b, childId);
        const stop = yield* nativeCall(a, parentId, "task_cancel", {
          taskId,
          clientRequestId: "native-route-stop",
        });
        expect(stop.isError, json(stop.content)).not.toBe(true);
        expect(stop.structuredContent).not.toMatchObject({ stopState: "unconfirmed" });
        const stoppedObservation = (state: "acknowledged" | "confirmed") =>
          a.orchestrator
            .streamStoredEventsFrom({
              threadId: parentId,
              afterSequence: 0,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === taskId &&
                  stored.event.payload.remoteChild?.stop?.state === state,
              ),
              Stream.runHead,
              Effect.flatMap(Effect.fromOption),
            );
        const accepted = yield* stoppedObservation("acknowledged");
        if (accepted.event.type !== "subagent.updated")
          return yield* Effect.die("Expected Stop projection");
        const commandId = accepted.event.payload.remoteChild!.stop!.destinationCommandId!;
        const pair = {
          parentEnvironmentId: a.environmentId,
          parentThreadId: parentId,
          taskId,
          childEnvironmentId: b.environmentId,
          childThreadId: childId,
          childRunId: null,
        };
        const generation = accepted.event.payload.remoteChild!.launch!.linkIdentity;
        const observe = () =>
          peers.taskLifecycle!(b.environmentId, generation, {
            pair,
            operation: { type: "snapshot", after: 0, wait: false, stopCommandId: commandId },
          });
        expect(yield* observe()).toMatchObject({
          type: "snapshot",
          snapshot: { stopExecution: { state: "pending" } },
        });
        const sql = Context.get(b.database, SqlClient.SqlClient);
        expect(
          yield* sql`SELECT command_id FROM peer_task_stop_receipts WHERE command_id=${commandId}`,
        ).toHaveLength(1);
        yield* drainStops(b);
        expect(yield* observe()).toMatchObject({
          type: "snapshot",
          snapshot: { stopExecution: { state: "settled" } },
        });
        yield* stoppedObservation("confirmed");
        expect(
          (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.find(
            (run) => run.id === runId,
          )?.status,
        ).toBe("interrupted");
        const effects = yield* sql<{
          effect_id: string;
          status: string;
        }>`SELECT effect_id,status FROM orchestration_v2_effect_outbox WHERE command_id=${commandId} AND effect_type='delegated-tasks.stop'`;
        expect(effects).toHaveLength(1);
        expect(effects[0]?.status).toBe("succeeded");
        yield* Effect.logInfo("Production lifecycle native receipt and shared outbox proof", {
          commandId,
          effects,
        });
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          FetchHttpClient.layer,
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
        ),
      ),
    ),
);

it.live("reviewer382: separate callers may reuse a local request key", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const node = yield* makeNode(descriptorOf("reviewer382", "Review"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const one = ThreadId.make("reviewer382-one"),
        two = ThreadId.make("reviewer382-two");
      yield* seedParent(node, one);
      yield* seedParent(node, two);
      const args = {
        message: "isolated request",
        mode: "queue",
        clientRequestId: "reviewer-shared-key",
      };
      const first = yield* nativeCall(node, one, "t3_thread_send", { ...args, threadId: one });
      expect(first.isError, json(first)).not.toBe(true);
      const second = yield* nativeCall(node, two, "t3_thread_send", { ...args, threadId: two });
      expect(second.isError, json(second)).not.toBe(true);
      for (const thread of [one, two]) {
        const renamed = yield* nativeCall(node, thread, "t3_thread_update", {
          action: "rename",
          title: `Independent ${thread}`,
          clientRequestId: "reviewer-shared-key",
        });
        expect(renamed.isError, json(renamed)).not.toBe(true);
        const scheduled = yield* nativeCall(node, thread, "schedule_task", {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          title: "Independent task",
          prompt: "Independent prompt",
          bindToCurrentThread: true,
          enabled: false,
          schedule: { type: "interval", everyMs: 3600000 },
          clientRequestId: "reviewer-shared-key",
        });
        expect(scheduled.isError, json(scheduled)).not.toBe(true);
      }
      expect((yield* node.scheduled.list()).tasks).toHaveLength(2);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live("reviewer382: legacy metadata replay preserves later title", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const node = yield* makeNode(descriptorOf("reviewer382-import", "Import"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const parent = ThreadId.make("reviewer382-import-parent");
      yield* seedParent(node, parent);
      const oldCommand = CommandId.make(
        [
          "command",
          "mcp",
          "pre-upgrade-credential",
          "thread-update",
          encodeURIComponent(parent),
          "rename",
          "old-rename",
        ].join(":"),
      );
      yield* node.threads.dispatch({
        type: "thread.metadata.update",
        commandId: oldCommand,
        threadId: parent,
        title: "Original title",
      });
      const later = yield* nativeCall(node, parent, "t3_thread_update", {
        action: "rename",
        title: "Later independent title",
        clientRequestId: "later-edit",
      });
      expect(later.isError, json(later)).not.toBe(true);
      const replay = yield* nativeCall(node, parent, "t3_thread_update", {
        action: "rename",
        title: "Original title",
        clientRequestId: "old-rename",
      });
      const shell = yield* node.threads.getThreadShell(parent);
      expect(shell?.title, json(replay)).toBe("Later independent title");
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live("reviewer382: concurrent keyed field edits retain both intents", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const node = yield* makeNode(descriptorOf("reviewer382-rivals", "Rivals"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const parent = ThreadId.make("reviewer382-rivals-parent");
      yield* seedParent(node, parent);
      const created = yield* nativeCall(node, parent, "schedule_task", {
        purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
        prompt: "Original prompt",
        title: "Original title",
        schedule: { type: "interval", everyMs: 60000 },
        clientRequestId: "reviewer-rival-create",
      });
      expect(created.isError, json(created)).not.toBe(true);
      const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
      const bothRead = yield* Deferred.make<void>();
      let reads = 0;
      const realList = node.scheduled.list;
      const spy = vi.spyOn(node.scheduled, "list").mockImplementation(() =>
        realList().pipe(
          Effect.tap(() =>
            Effect.gen(function* () {
              reads++;
              if (reads === 2) yield* Deferred.succeed(bothRead, undefined);
              if (reads <= 2) yield* Deferred.await(bothRead);
            }),
          ),
        ),
      );
      const results = yield* Effect.all(
        [
          nativeCall(node, parent, "update_scheduled_task", {
            purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
            scheduledTaskId: receipt.scheduledTaskId,
            title: "Title A",
            clientRequestId: "reviewer-rival-a",
          }),
          nativeCall(node, parent, "update_scheduled_task", {
            purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
            scheduledTaskId: receipt.scheduledTaskId,
            prompt: "Prompt B",
            clientRequestId: "reviewer-rival-b",
          }),
        ],
        { concurrency: "unbounded" },
      ).pipe(Effect.ensuring(Effect.sync(() => spy.mockRestore())));
      expect(
        results.every((r) => r.isError !== true),
        json(results),
      ).toBe(true);
      const current = (yield* realList()).tasks.find((t) => t.id === receipt.scheduledTaskId)!;
      expect({ title: current.title, prompt: current.prompt }).toEqual({
        title: "Title A",
        prompt: "Prompt B",
      });
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live("toggle584: a retried keyed disable replays its receipt after a later enable", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* makeNode(descriptorOf("toggle584-a", "A"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const b = yield* makeNode(descriptorOf("toggle584-b", "B"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("toggle584-parent");
      yield* seedParent(a, parent);
      const created = yield* nativeCall(a, parent, "schedule_task", {
        purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
        environmentId: b.environmentId,
        projectId: b.project.id,
        title: "Toggled",
        prompt: "Toggled fixture",
        schedule: { type: "interval", everyMs: 3600000 },
        clientRequestId: "toggle584-create",
      });
      expect(created.isError, json(created)).not.toBe(true);
      const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(created.structuredContent);
      const toggle = (enabled: boolean, clientRequestId: string) =>
        nativeCall(a, parent, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          enabled,
          clientRequestId,
        });
      const disable = yield* toggle(false, "toggle584-disable");
      expect(disable.isError, json(disable)).not.toBe(true);
      const enable = yield* toggle(true, "toggle584-enable");
      expect(enable.isError, json(enable)).not.toBe(true);
      // A lost acknowledgement retries the same disable; it must not apply again.
      const retried = yield* toggle(false, "toggle584-disable");
      expect(retried.structuredContent).toEqual(disable.structuredContent);
      expect((yield* b.scheduled.list()).tasks.find((t) => t.id === scheduledTaskId)?.enabled).toBe(
        true,
      );
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live("runtime382-F1: remote keyed manual admission replays native acceptance", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* makeNode(descriptorOf("manual-runtime382-a", "A"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const b = yield* makeNode(descriptorOf("manual-runtime382-b", "B"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("manual-runtime382-source"),
        target = ThreadId.make("manual-runtime382-target");
      yield* seedParent(a, parent);
      yield* seedParent(b, target);
      const created = yield* nativeCall(b, target, "schedule_task", {
        purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
        title: "Manual target",
        prompt: "One queued message",
        bindToCurrentThread: true,
        enabled: false,
        schedule: { type: "interval", everyMs: 3600000 },
        clientRequestId: "manual-runtime382-create",
      });
      expect(created.isError, json(created)).not.toBe(true);
      const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
      const sql = Context.get(b.database, SqlClient.SqlClient);
      yield* b.scheduled.setEnabled({ id: receipt.scheduledTaskId, enabled: true });
      const input = {
        environmentId: b.environmentId,
        taskId: receipt.scheduledTaskId,
        clientRequestId: "manual-runtime382-run",
      };
      const first = yield* nativeCall(a, parent, "run_scheduled_task_now", input);
      const again = yield* nativeCall(a, parent, "run_scheduled_task_now", input);
      expect(first.isError, json(first)).not.toBe(true);
      expect(again.structuredContent).toEqual(first.structuredContent);
      expect(
        (yield* b.scheduled.list()).tasks.find((t) => t.id === receipt.scheduledTaskId)?.runCount,
      ).toBe(1);
      expect(yield* sql`SELECT * FROM scheduled_manual_requests`).toHaveLength(1);
      const removed = yield* nativeCall(a, parent, "delete_scheduled_task", {
        environmentId: b.environmentId,
        scheduledTaskId: receipt.scheduledTaskId,
        clientRequestId: "manual-runtime382-delete",
      });
      expect(removed.isError, json(removed)).not.toBe(true);
      expect((yield* b.scheduled.list()).tasks).toHaveLength(0);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live(
  "migration382-S2: each legacy metadata action is target-scoped and never becomes a fresh command",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const node = yield* makeNode(descriptorOf("migration382-metadata", "Metadata"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
        });
        const parent = ThreadId.make("migration382-metadata-parent"),
          other = ThreadId.make("migration382-metadata-other");
        yield* seedParent(node, parent);
        yield* seedParent(node, other);
        const sql = Context.get(node.database, SqlClient.SqlClient);
        const pullRequest = {
          repository: "isolated/repository",
          number: 382,
          url: "https://github.com/isolated/repository/pull/382",
        };
        for (const action of [
          "rename",
          "regenerate_title",
          "link_pull_request",
          "unlink_pull_request",
        ] as const) {
          const key = `old:${action}:key`,
            commandId = CommandId.make(
              [
                "command",
                "mcp",
                "pre-upgrade-credential",
                "thread-update",
                encodeURIComponent(parent),
                action,
                encodeURIComponent(key),
              ].join(":"),
            );
          yield* node.threads.dispatch({
            type: "thread.metadata.update",
            commandId,
            threadId: parent,
            ...(action === "rename"
              ? { title: "Original title" }
              : action === "regenerate_title"
                ? { regenerateTitle: true }
                : {
                    linkedPullRequest:
                      action === "link_pull_request"
                        ? { projectId: node.project.id, ...pullRequest }
                        : null,
                  }),
          });
          const later = yield* nativeCall(node, parent, "t3_thread_update", {
            action: "rename",
            title: "Later independent title",
            clientRequestId: `later:${action}`,
          });
          expect(later.isError, json(later)).not.toBe(true);
          const before = yield* sql`SELECT command_id FROM orchestration_command_receipts`;
          const beforeThread = yield* node.threads.getThreadShell(parent);
          const replayInput = {
            action,
            ...(action === "rename"
              ? { title: "Original title" }
              : action === "link_pull_request"
                ? { pullRequest }
                : {}),
            clientRequestId: key,
          };
          if (action === "link_pull_request" || action === "unlink_pull_request") {
            expect(
              (yield* nativeInvalidParams(node, parent, "t3_thread_update", replayInput)).error
                .code,
            ).toBe(-32602);
          } else {
            const replay = yield* nativeCall(node, parent, "t3_thread_update", replayInput);
            expect(replay.isError).toBe(true);
            expect(json(replay)).toContain("legacy operation");
          }
          expect(yield* sql`SELECT command_id FROM orchestration_command_receipts`).toEqual(before);
          expect(yield* node.threads.getThreadShell(parent)).toEqual(beforeThread);
          expect((yield* node.threads.getThreadShell(parent))?.title).toBe(
            "Later independent title",
          );
          const unrelated = yield* nativeCall(node, other, "t3_thread_update", {
            action: "rename",
            title: "Independent other caller",
            clientRequestId: key,
          });
          expect(unrelated.isError, json(unrelated)).not.toBe(true);
        }
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live("Grok382-G1: owner-proved preview nondelivery leaves the same key retryable", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const node = yield* makeNode(descriptorOf("nondelivery382", "Nondelivery"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const parent = ThreadId.make("nondelivery382-parent");
      yield* seedParent(node, parent);
      let clicks = 0;
      const connect = (clientId: string) =>
        Effect.gen(function* () {
          const connected = yield* Deferred.make<void>();
          yield* Stream.runForEach(
            yield* node.browser.connect({ clientId, environmentId: node.environmentId }),
            (event) =>
              event.type === "connected"
                ? Deferred.succeed(connected, undefined)
                : Effect.gen(function* () {
                    if (event.request.operation === "click") clicks++;
                    yield* node.browser.respond({
                      clientId,
                      connectionId: event.connectionId,
                      requestId: event.request.requestId,
                      ok: true,
                      result:
                        event.request.operation === "status"
                          ? {
                              available: true,
                              visible: true,
                              tabId: null,
                              url: null,
                              title: null,
                              loading: false,
                            }
                          : {},
                    });
                  }),
          ).pipe(Effect.forkScoped);
          yield* Deferred.await(connected);
        });
      yield* connect("before-closure");
      const originalOffer = (yield* Effect.promise(() =>
        vi.importActual<typeof import("effect/Queue")>("effect/Queue"),
      )).offer;
      let closed = false;
      const closeFirstAction: typeof Queue.offer = Function.dual(
        2,
        <A, E>(queue: Queue.Enqueue<A, E>, value: A) => {
          if (
            !closed &&
            typeof value === "object" &&
            value !== null &&
            "type" in value &&
            value.type === "request" &&
            "request" in value &&
            typeof value.request === "object" &&
            value.request !== null &&
            "operation" in value.request &&
            value.request.operation === "click"
          ) {
            closed = true;
            // Fault only the actual external delivery queue; do not fake its result.
            Queue.shutdownUnsafe(queue);
          }
          return originalOffer(queue, value);
        },
      );
      const delivery = vi.spyOn(Queue, "offer").mockImplementation(closeFirstAction);
      const input = {
        locator: "role=button[name='Send']",
        clientRequestId: "nondelivery382-click",
      };
      const failed = yield* nativeCall(node, parent, "preview_click", input).pipe(
        Effect.ensuring(Effect.sync(() => delivery.mockRestore())),
      );
      expect(closed).toBe(true);
      expect(failed.isError).toBe(true);
      expect(json(failed)).not.toContain("outcome_unknown");
      expect(clicks).toBe(0);
      const sql = Context.get(node.database, SqlClient.SqlClient);
      expect(
        yield* sql<{
          state: string;
          attempt_id: string | null;
        }>`SELECT state,attempt_id FROM mcp_request_receipts`,
      ).toEqual([{ state: "bound", attempt_id: null }]);
      const active = { ...node, ...(yield* node.restartSchedulerTransport) };
      yield* connect("after-closure");
      const accepted = yield* nativeCall(active, parent, "preview_click", input);
      expect(accepted.isError, json(accepted)).not.toBe(true);
      const replay = yield* nativeCall(active, parent, "preview_click", input);
      expect(replay.structuredContent).toEqual(accepted.structuredContent);
      expect(clicks).toBe(1);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live.each(["reserve", "discard"] as const)(
  "Grok382-G2: registered discard and native claim retain the %s winner",
  (winner) =>
    Effect.scoped(
      Effect.gen(function* () {
        const node = yield* makeNode(
          descriptorOf(`discard-race382-${winner}`, "Discard race"),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const parent = ThreadId.make(`discard-race382-${winner}`);
        yield* seedParent(node, parent);
        const metadata = {
          type: "file" as const,
          name: "race.pdf",
          mimeType: "application/pdf",
          sizeBytes: 4,
        };
        const prepared = yield* nativeCall(node, parent, "t3_attachment_prepare_upload", {
          upload: metadata,
          digest: "9f64a747e1b97f131fabb6b447296c9b6f0201e79fb3c5356e6c77e89b6a806a",
          clientRequestId: "race382-upload",
        });
        expect(prepared.isError, json(prepared)).not.toBe(true);
        const issued = yield* decodePeerAttachmentUploadResult(prepared.structuredContent);
        const http = yield* HttpClient.HttpClient;
        expect(
          (yield* http.execute(
            HttpClientRequest.post(`${node.url}${issued.relativeUrl}`).pipe(
              HttpClientRequest.setBody(HttpBody.uint8Array(new Uint8Array([1, 2, 3, 4]))),
            ),
          )).status,
        ).toBe(204);
        const attachment = { ...metadata, id: issued.attachmentId };
        const staging = Option.getOrThrow(
          yield* Effect.serviceOption(AttachmentStaging.AttachmentStaging).pipe(
            Effect.provide(Layer.succeedContext(node.requestContext)),
          ),
        );
        const entered = yield* Deferred.make<void>(),
          release = yield* Deferred.make<void>();
        const file = resolveAttachmentPathById({
          attachmentsDir: node.config.attachmentsDir,
          attachmentId: attachment.id,
        })!;
        const fs = yield* FileSystem.FileSystem;
        if (winner === "reserve") {
          const actual = staging.discard;
          const paused = vi
            .spyOn(staging, "discard")
            .mockImplementation((...args) =>
              Deferred.succeed(entered, undefined).pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.andThen(actual(...args)),
              ),
            );
          const pending = yield* nativeCall(node, parent, "t3_attachment_discard", {
            attachmentId: attachment.id,
            clientRequestId: "race382-discard",
          }).pipe(Effect.forkScoped);
          yield* Deferred.await(entered);
          yield* staging.reserve(
            caller(node, parent),
            "race382-native-command",
            parent,
            attachment,
          );
          yield* Deferred.succeed(release, undefined);
          const refused = yield* Fiber.join(pending).pipe(
            Effect.ensuring(Effect.sync(() => paused.mockRestore())),
          );
          expect(refused.isError).toBe(true);
          expect(Array.from(yield* fs.readFile(file))).toEqual([1, 2, 3, 4]);
          const claimed = yield* AttachmentClaims.claimPendingAttachments({
            commandId: "race382-native-command",
            threadId: parent,
            attachments: [attachment],
          }).pipe(
            Effect.provideService(Invocation.McpInvocationContext, caller(node, parent)),
            Effect.provide(
              Layer.mergeAll(
                Layer.succeedContext(node.requestContext),
                Layer.succeed(Config.ServerConfig, node.config),
              ),
            ),
          );
          const deliveredFile = resolveAttachmentPathById({
            attachmentsDir: node.config.attachmentsDir,
            attachmentId: claimed.attachments[0]!.id,
          })!;
          expect(Array.from(yield* fs.readFile(deliveredFile))).toEqual([1, 2, 3, 4]);
          yield* node.threads.sendToThread({
            projectId: node.project.id,
            commandId: CommandId.make("race382-native-command"),
            threadId: parent,
            messageId: MessageId.make("race382-message"),
            text: "Reserved original bytes",
            attachments: claimed.attachments,
            mode: "queue",
            modelSelection: selection,
            createdBy: "agent",
            creationSource: "mcp",
          });
          const sql = Context.get(node.database, SqlClient.SqlClient);
          expect(
            yield* sql`SELECT status FROM orchestration_command_receipts WHERE command_id='race382-native-command'`,
          ).toEqual([{ status: "accepted" }]);
        } else {
          const actual = staging.bindConsumption;
          const paused = vi
            .spyOn(staging, "bindConsumption")
            .mockImplementation((...args) =>
              Deferred.succeed(entered, undefined).pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.andThen(actual(...args)),
              ),
            );
          const pending = yield* nativeCall(node, parent, "t3_thread_send_attachments", {
            threadId: parent,
            message: "Must not accept discarded bytes",
            attachments: [attachment],
            clientRequestId: "race382-send",
          }).pipe(Effect.forkScoped);
          yield* Deferred.await(entered);
          const discarded = yield* nativeCall(node, parent, "t3_attachment_discard", {
            attachmentId: attachment.id,
            clientRequestId: "race382-discard",
          });
          expect(discarded.isError, json(discarded)).not.toBe(true);
          expect(Array.from(yield* fs.readFile(file))).toEqual([1, 2, 3, 4]);
          const proofSql = Context.get(node.database, SqlClient.SqlClient);
          expect(
            yield* proofSql`SELECT consumer FROM attachment_staging WHERE id=${attachment.id}`,
          ).toEqual([{ consumer: "discarded" }]);
          const reconstructed = { ...node, ...(yield* node.restartSchedulerTransport) };
          const replayDiscard = yield* nativeCall(reconstructed, parent, "t3_attachment_discard", {
            attachmentId: attachment.id,
            clientRequestId: "race382-discard",
          });
          expect(replayDiscard.isError, json(replayDiscard)).not.toBe(true);
          expect(replayDiscard.content).toEqual(discarded.content);
          const acceptance = yield* proofSql<{
            discard_receipt: string;
            discard_cleanup: string;
          }>`SELECT discard_receipt,discard_cleanup FROM attachment_staging WHERE id=${attachment.id}`;
          expect(acceptance[0]?.discard_receipt).toContain('"inputDigest"');
          expect(acceptance[0]?.discard_receipt).toContain('"generation":"local"');
          expect(acceptance[0]?.discard_cleanup).toBe("retained");
          expect(
            (yield* nativeCall(reconstructed, parent, "t3_attachment_discard", {
              attachmentId: attachment.id,
              clientRequestId: "race382-rival-discard",
            })).isError,
          ).toBe(true);
          expect(
            (yield* nativeCall(reconstructed, parent, "t3_attachment_discard", {
              attachmentId: "pending-unrelated.pdf",
              clientRequestId: "race382-discard",
            })).isError,
          ).toBe(true);
          const other = ThreadId.make("race382-other-caller");
          yield* seedParent(node, other);
          expect(
            (yield* nativeCall(reconstructed, other, "t3_attachment_discard", {
              attachmentId: attachment.id,
              clientRequestId: "race382-discard",
            })).isError,
          ).toBe(true);
          yield* Deferred.succeed(release, undefined);
          const refused = yield* Fiber.join(pending).pipe(
            Effect.ensuring(Effect.sync(() => paused.mockRestore())),
          );
          expect(refused.isError).toBe(true);
          expect(Array.from(yield* fs.readFile(file))).toEqual([1, 2, 3, 4]);
          expect(
            (yield* node.threads.getThreadRecords(parent, ["messages"])).messages.filter(
              (message) => message.text === "Must not accept discarded bytes",
            ),
          ).toHaveLength(0);
          // Historical acceptance does not delete independently replaced bytes.
          yield* fs.writeFile(file, new Uint8Array([9, 8, 7, 6]));
          expect(
            (yield* nativeCall(reconstructed, parent, "t3_attachment_discard", {
              attachmentId: attachment.id,
              clientRequestId: "race382-discard",
            })).isError,
          ).not.toBe(true);
          expect(Array.from(yield* fs.readFile(file))).toEqual([9, 8, 7, 6]);
        }
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live(
  "Grok382-G1: native device pure refusals retry, but selection after host preparation stays unknown",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const options = {
          productionKernel: true,
          attachmentRequests: true,
          preferencesOwner: true,
          deviceOwner: true,
        };
        const node = yield* makeNode(
          descriptorOf("device-preflight382", "Preflight"),
          "disk",
          options,
        );
        const parent = ThreadId.make("device-preflight382-parent");
        yield* seedParent(node, parent);
        const input = {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "device-preflight382-open",
        };
        yield* node.fixtureSettings.updateSettings({ enableDeviceSupport: false });
        const disabled = yield* nativeCall(node, parent, "device_open", input);
        expect(disabled.isError).toBe(true);
        expect(json(disabled)).not.toContain("outcome_unknown");
        yield* node.fixtureSettings.updateSettings({ enableDeviceSupport: true });
        yield* Ref.set(node.devicePlatformAvailable, false);
        const unsupported = yield* nativeCall(node, parent, "device_open", input);
        expect(unsupported.isError).toBe(true);
        expect(json(unsupported)).not.toContain("outcome_unknown");
        expect(yield* Ref.get(node.deviceHostStarts)).toBe(0);
        expect(yield* Ref.get(node.deviceAgentStarts)).toBe(0);
        const sql = Context.get(node.database, SqlClient.SqlClient);
        expect(yield* sql`SELECT state FROM mcp_request_receipts`).toEqual([{ state: "bound" }]);
        yield* Ref.set(node.devicePlatformAvailable, true);
        const accepted = yield* nativeCall(node, parent, "device_open", input);
        expect(accepted.isError, json(accepted)).not.toBe(true);
        const count = yield* Ref.get(node.deviceHostStarts);
        expect((yield* nativeCall(node, parent, "device_open", input)).structuredContent).toEqual(
          accepted.structuredContent,
        );
        expect(yield* Ref.get(node.deviceHostStarts)).toBe(count);
        expect(yield* Ref.get(node.deviceAgentStarts)).toBe(1);
        const other = yield* makeNode(
          descriptorOf("device-selection382", "Selection"),
          "disk",
          options,
        );
        const otherParent = ThreadId.make("device-selection382-parent");
        yield* seedParent(other, otherParent);
        const missing = {
          deviceId: "not-discovered",
          platform: "android",
          clientRequestId: "device-selection382-open",
        };
        const unknown = yield* nativeCall(other, otherParent, "device_open", missing);
        expect(json(unknown)).toContain("outcome_unknown");
        const fs = yield* FileSystem.FileSystem;
        expect(
          yield* fs.readFileString(`${other.config.stateDir}/fixture-device-host-started`),
        ).toBe("Isolated native preparation footprint");
        const prepared = yield* Ref.get(other.deviceHostStarts);
        expect(prepared).toBeGreaterThan(0);
        expect(yield* Ref.get(other.deviceAgentStarts)).toBe(0);
        expect(json(yield* nativeCall(other, otherParent, "device_open", missing))).toContain(
          "outcome_unknown",
        );
        expect(yield* Ref.get(other.deviceHostStarts)).toBe(prepared);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live(
  "Grok382-G3: historical receipts survive deletion with current owner, generation and mode checks",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const options = { productionKernel: true, attachmentRequests: true };
        const a = yield* makeNode(descriptorOf("history-access382-a", "A"), "disk", options);
        const b = yield* makeNode(descriptorOf("history-access382-b", "B"), "disk", options);
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("history-access382-parent"),
          other = ThreadId.make("history-access382-other");
        yield* seedParent(a, parent);
        yield* seedParent(a, other);
        const create = {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          environmentId: b.environmentId,
          projectId: b.project.id,
          title: "Original",
          prompt: "ISOLATED_G3_PRIVATE_PROMPT_382",
          enabled: false,
          schedule: { type: "interval" as const, everyMs: 3600000 },
          clientRequestId: "history-access382-create",
        };
        const first = yield* nativeCall(a, parent, "schedule_task", create);
        expect(first.isError, json(first)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(first.structuredContent);
        const edit = {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          environmentId: b.environmentId,
          scheduledTaskId: receipt.scheduledTaskId,
          title: "Later",
          clientRequestId: "history-access382-edit",
        };
        const edited = yield* nativeCall(a, parent, "update_scheduled_task", edit);
        expect(edited.isError, json(edited)).not.toBe(true);
        const remove = {
          environmentId: b.environmentId,
          scheduledTaskId: receipt.scheduledTaskId,
          clientRequestId: "history-access382-delete",
        };
        const deleted = yield* nativeCall(a, parent, "delete_scheduled_task", remove);
        expect(deleted.isError, json(deleted)).not.toBe(true);
        const replay = () => nativeCall(a, parent, "schedule_task", create);
        expect((yield* replay()).structuredContent).toEqual(first.structuredContent);
        expect(
          (yield* nativeCall(a, parent, "update_scheduled_task", edit)).structuredContent,
        ).toEqual(edited.structuredContent);
        expect(
          (yield* nativeCall(a, parent, "delete_scheduled_task", remove)).structuredContent,
        ).toEqual(deleted.structuredContent);
        expect((yield* nativeCall(a, other, "update_scheduled_task", edit)).isError).toBe(true);
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("history-access382-narrow"),
          threadId: parent,
          runtimeMode: "auto",
        });
        expect((yield* replay()).isError).toBe(true);
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("history-access382-restore"),
          threadId: parent,
          runtimeMode: "full-access",
        });
        expect((yield* replay()).structuredContent).toEqual(first.structuredContent);

        const sql = Context.get(b.database, SqlClient.SqlClient);
        const evidence = yield* sql<{
          request_id: string;
          resource_json: string;
        }>`SELECT request_id,resource_json FROM scheduled_mutation_receipts`;
        expect(evidence).toHaveLength(3);
        expect(json(evidence)).not.toContain(create.prompt);
        expect((yield* b.scheduled.list()).tasks).toHaveLength(0);
        // An imported confirmation lacks historical proof; never backfill from absence or replacement.
        const original = evidence.find((row) => row.request_id === receipt.operationId)!;
        yield* sql`UPDATE scheduled_mutation_receipts SET resource_json=NULL WHERE request_id=${original.request_id}`;
        const unsupported = yield* replay();
        expect(unsupported.isError).toBe(true);
        expect(json(unsupported)).toContain("unsupported");
        yield* sql`UPDATE scheduled_mutation_receipts SET resource_json='{}' WHERE request_id=${original.request_id}`;
        expect((yield* replay()).isError).toBe(true);
        yield* sql`UPDATE scheduled_mutation_receipts SET resource_json=${original.resource_json} WHERE request_id=${original.request_id}`;
        expect((yield* replay()).structuredContent).toEqual(first.structuredContent);
        const session = (yield* b.linkedSessions)[0]!;
        yield* b.auth.revokeSession(session.sessionId);
        expect((yield* replay()).isError).toBe(true);
        yield* a.links.unlink(b.environmentId);
        yield* linkTo(a.links, b, "full-access");
        expect((yield* replay()).isError).toBe(true);
        expect(yield* sql`SELECT request_id FROM scheduled_mutation_receipts`).toHaveLength(3);
        expect((yield* b.scheduled.list()).tasks).toHaveLength(0);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live("reviewer382-r2: saved PNG replays through registered transport without its renderer", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const node = yield* makeNode(descriptorOf("reviewer382-r2-png", "PNG"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const parent = ThreadId.make("reviewer382-r2-png-parent");
      yield* seedParent(node, parent);
      const input = { save: true, includeImage: true, clientRequestId: "reviewer382-r2-save" };
      let screenshots = 0;
      const first = yield* Effect.scoped(
        Effect.gen(function* () {
          const ready = yield* Deferred.make<void>();
          yield* Stream.runForEach(
            yield* node.browser.connect({
              clientId: "reviewer382-r2-renderer",
              environmentId: node.environmentId,
            }),
            (event) =>
              event.type === "connected"
                ? Deferred.succeed(ready, undefined)
                : Effect.sync(() => {
                    screenshots++;
                  }).pipe(
                    Effect.andThen(
                      node.browser.respond({
                        clientId: "reviewer382-r2-renderer",
                        connectionId: event.connectionId,
                        requestId: event.request.requestId,
                        ok: true,
                        result: {
                          url: "https://isolated.example.test/",
                          title: "Fixture",
                          loading: false,
                          visibleText: "Fixture",
                          interactiveElements: [],
                          accessibilityTree: {},
                          consoleEntries: [],
                          networkEntries: [],
                          actionTimeline: [],
                          screenshot: {
                            mimeType: "image/png",
                            data: Buffer.from([112, 110, 103]).toString("base64"),
                            width: 1,
                            height: 1,
                          },
                        },
                      }),
                    ),
                  ),
          ).pipe(Effect.forkScoped);
          yield* Deferred.await(ready);
          return yield* nativeCall(node, parent, "preview_snapshot", input);
        }),
      );
      expect(first.isError, json(first)).not.toBe(true);
      const receipt = yield* decodeSavedPngReceipt(first.structuredContent);
      const fs = yield* FileSystem.FileSystem;
      expect(Array.from(yield* fs.readFile(receipt.artifact.screenshotPath))).toEqual([
        112, 110, 103,
      ]);
      const sql = Context.get(node.database, SqlClient.SqlClient);
      expect(
        yield* sql`SELECT state FROM mcp_request_receipts WHERE id=${receipt.operationId}`,
      ).toEqual([{ state: "completed" }]);
      const active = { ...node, ...(yield* node.restartSchedulerTransport) };
      const replay = yield* nativeCall(active, parent, "preview_snapshot", input);
      expect(replay.isError, json(replay)).not.toBe(true);
      expect(replay.structuredContent).toEqual(first.structuredContent);
      expect(replay.content.some((item) => item.type === "image")).toBe(true);
      expect(screenshots).toBe(1);
      const persisted = (yield* sql<{
        result_json: string;
      }>`SELECT result_json FROM mcp_request_receipts WHERE id=${receipt.operationId}`)[0]!;
      // A malformed imported binding is not a grant to read its stored path.
      yield* sql`UPDATE mcp_request_receipts SET result_json=json_set(result_json,'$.value.artifact.owner',${"f".repeat(64)}) WHERE id=${receipt.operationId}`;
      const unproved = yield* nativeCall(active, parent, "preview_snapshot", input);
      expect(unproved.isError).toBe(true);
      expect(unproved.content.some((item) => item.type === "image")).toBe(false);
      yield* sql`UPDATE mcp_request_receipts SET result_json=${persisted.result_json} WHERE id=${receipt.operationId}`;
      expect(
        (yield* nativeCall(active, parent, "preview_snapshot", input)).structuredContent,
      ).toEqual(first.structuredContent);
      const conflict = yield* nativeCall(active, parent, "preview_snapshot", {
        ...input,
        includeImage: false,
      });
      expect(conflict.isError).toBe(true);
      expect(json(conflict)).toContain("different input");
      yield* fs.writeFileString(receipt.artifact.screenshotPath, "Later independent bytes");
      const changed = yield* nativeCall(active, parent, "preview_snapshot", input);
      expect(changed.structuredContent).toEqual(first.structuredContent);
      expect(changed.content.some((item) => item.type === "image")).toBe(false);
      expect(yield* fs.readFileString(receipt.artifact.screenshotPath)).toBe(
        "Later independent bytes",
      );
      yield* fs.remove(receipt.artifact.screenshotPath);
      const missing = yield* nativeCall(active, parent, "preview_snapshot", input);
      expect(missing.structuredContent).toEqual(first.structuredContent);
      expect(missing.content.some((item) => item.type === "image")).toBe(false);
      expect(yield* fs.exists(receipt.artifact.screenshotPath)).toBe(false);
      const narrowed = yield* nativeCall(
        active,
        parent,
        "preview_snapshot",
        input,
        new Set(["orchestration"]),
      );
      expect(narrowed.isError).toBe(true);
      expect(json(narrowed)).not.toContain(receipt.artifact.screenshotPath);
      expect(screenshots).toBe(1);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
        DocumentText.layer.pipe(
          Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
        ),
      ),
    ),
  ),
);

it.live(
  "png382-authority: absent destination registration and unauthenticated contexts fail before rendering",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(descriptorOf("png-minimal382-a", "A"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
        });
        const b = yield* makeNode(descriptorOf("png-minimal382-b", "B"), "disk", {
          productionKernel: true,
        });
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("png-minimal382-parent"),
          context = ThreadId.make("png-minimal382-context");
        yield* seedParent(a, parent);
        yield* seedParent(b, context);
        const unsupported = yield* nativeCall(a, parent, "preview_snapshot", {
          environmentId: b.environmentId,
          contextThreadId: context,
          save: true,
          clientRequestId: "png-minimal382-save",
        });
        expect(unsupported.isError).toBe(true);
        expect(json(unsupported)).toContain("does not support saved-preview authorization");
        const fs = yield* FileSystem.FileSystem;
        expect(yield* fs.exists(a.config.browserArtifactsDir)).toBe(false);
        const http = yield* HttpClient.HttpClient;
        expect(
          (yield* http.execute(HttpClientRequest.get(`${a.url}/mcp/peer-control/saved-preview`)))
            .status,
        ).toBe(401);
        const credential = yield* a.registry.issue({
          threadId: parent,
          providerInstanceId: instanceId,
        });
        const body = {
          version: 1,
          purpose: "saved-preview-authorization",
          environmentId: a.environmentId,
          generation: "f".repeat(64),
          contextThreadId: parent,
          operationId: "a".repeat(64),
        };
        const refused = yield* http.execute(
          HttpClientRequest.post(`${a.url}/mcp/peer-control/saved-preview`).pipe(
            HttpClientRequest.setHeader("authorization", credential.config.authorizationHeader),
            HttpClientRequest.setBody(HttpBody.text(json(body), "application/json")),
          ),
        );
        expect(refused.status).toBe(403);
        expect(yield* refused.json).toEqual({
          code: "capability_denied",
          message:
            "Saved-preview authorization needs its authenticated original destination generation.",
        });
        const malformedInput = yield* http.execute(
          HttpClientRequest.post(`${a.url}/mcp/peer-control/saved-preview`).pipe(
            HttpClientRequest.setHeader("authorization", credential.config.authorizationHeader),
            HttpClientRequest.setBody(HttpBody.text("{}", "application/json")),
          ),
        );
        expect(malformedInput.status).toBe(403);
        expect(yield* malformedInput.json).toEqual({
          code: "invalid_request",
          message: "Invalid saved-preview authorization context.",
        });
        expect(yield* fs.exists(a.config.browserArtifactsDir)).toBe(false);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live(
  "S6: remote discard recovers lost native acceptance after renewal/reconstruction and retains current authority",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const options = { productionKernel: true, attachmentRequests: true };
        const a = yield* makeNode(descriptorOf("discard-s6-a", "A"), "disk", options);
        const b = yield* makeNode(descriptorOf("discard-s6-b", "B"), "disk", options);
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("discard-s6-parent");
        yield* seedParent(a, parent);
        const metadata = {
          type: "file",
          name: "discard.pdf",
          mimeType: "application/pdf",
          sizeBytes: 4,
        };
        const prepared = yield* nativeCall(a, parent, "t3_attachment_prepare_upload", {
          environmentId: b.environmentId,
          upload: metadata,
          digest: "9f64a747e1b97f131fabb6b447296c9b6f0201e79fb3c5356e6c77e89b6a806a",
          clientRequestId: "discard-s6-upload",
        });
        expect(prepared.isError, json(prepared)).not.toBe(true);
        const issued = yield* decodeDiscardUpload(prepared.structuredContent);
        const http = yield* HttpClient.HttpClient;
        expect(
          (yield* http.execute(
            HttpClientRequest.post(`${b.url}${issued.relativeUrl}`).pipe(
              HttpClientRequest.setBody(HttpBody.uint8Array(new Uint8Array([1, 2, 3, 4]))),
            ),
          )).status,
        ).toBe(204);
        const input = {
          environmentId: b.environmentId,
          attachmentId: issued.attachmentId,
          clientRequestId: "discard-s6-accept",
        };
        const fs = yield* FileSystem.FileSystem;
        const path = resolveAttachmentPathById({
          attachmentsDir: b.config.attachmentsDir,
          attachmentId: issued.attachmentId,
        })!;
        expect(Array.from(yield* fs.readFile(path))).toEqual([1, 2, 3, 4]);
        yield* Ref.set(a.dropCommittedToolReply, "t3_attachment_discard");
        const lost = yield* nativeCall(a, parent, "t3_attachment_discard", input);
        expect(lost.isError).toBe(true);
        expect(json(lost)).toContain("Isolated committed tool reply loss");
        expect(Array.from(yield* fs.readFile(path))).toEqual([1, 2, 3, 4]);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const accepted =
          yield* sql`SELECT consumer,discard_receipt,discard_cleanup FROM attachment_staging WHERE id=${issued.attachmentId}`;
        expect(accepted).toMatchObject([{ consumer: "discarded", discard_cleanup: "retained" }]);
        const rebuilt = { ...b, ...(yield* b.restartSchedulerTransport) };
        yield* Context.get(
          a.database,
          SqlClient.SqlClient,
        )`UPDATE peer_environment_links SET urls_json=${json([rebuilt.url])} WHERE environment_id=${b.environmentId}`;
        const recovered = yield* nativeCall(a, parent, "t3_attachment_discard", input);
        expect(recovered.isError, json(recovered)).not.toBe(true);
        expect(recovered.structuredContent).toEqual({});
        expect(
          yield* sql`SELECT consumer,discard_receipt,discard_cleanup FROM attachment_staging WHERE id=${issued.attachmentId}`,
        ).toEqual(accepted);
        expect(Array.from(yield* fs.readFile(path))).toEqual([1, 2, 3, 4]);
        const rival = ThreadId.make("discard-s6-rival");
        yield* seedParent(a, rival);
        expect((yield* nativeCall(a, rival, "t3_attachment_discard", input)).isError).toBe(true);
        expect(
          (yield* nativeCall(a, parent, "t3_attachment_discard", {
            ...input,
            attachmentId: "pending-unrelated.pdf",
          })).isError,
        ).toBe(true);
        yield* fs.writeFile(path, new Uint8Array([9, 8, 7, 6]));
        expect((yield* nativeCall(a, parent, "t3_attachment_discard", input)).isError).not.toBe(
          true,
        );
        expect(Array.from(yield* fs.readFile(path))).toEqual([9, 8, 7, 6]);
        const session = (yield* b.linkedSessions)[0]!;
        yield* b.auth.revokeSession(session.sessionId);
        expect((yield* nativeCall(a, parent, "t3_attachment_discard", input)).isError).toBe(true);
        yield* a.links.unlink(b.environmentId);
        yield* linkTo(a.links, rebuilt, "full-access");
        const enrolled = yield* nativeCall(a, parent, "t3_project_list", {
          environmentId: b.environmentId,
        });
        expect(enrolled.isError, json(enrolled)).not.toBe(true);
        expect((yield* nativeCall(a, parent, "t3_attachment_discard", input)).isError).toBe(true);
        expect(Array.from(yield* fs.readFile(path))).toEqual([9, 8, 7, 6]);
        expect(
          yield* sql`SELECT consumer,discard_receipt,discard_cleanup FROM attachment_staging WHERE id=${issued.attachmentId}`,
        ).toEqual(accepted);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

it.live(
  "S8: registered local keyed replay and deliberate unkeyed stops preserve native recording evidence",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const node = yield* makeNode(descriptorOf("recording382-local", "Local"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
        });
        const parent = ThreadId.make("recording382-local-parent");
        yield* seedParent(node, parent);
        const bytes = new Uint8Array([26, 69, 223, 163, 129, 1, 66, 134, 129, 1]);
        const uploaded = yield* AttachmentUpload.issueAttachmentUploadUrl({
          type: "file",
          name: "recording.webm",
          mimeType: "video/webm",
          sizeBytes: bytes.byteLength,
        }).pipe(
          Effect.provideService(Config.ServerConfig, node.config),
          Effect.provideService(
            AssetSigner.AssetSigner,
            Context.get(node.services, AssetSigner.AssetSigner),
          ),
          Effect.provideService(
            Secrets.ServerSecretStore,
            Context.get(node.services, Secrets.ServerSecretStore),
          ),
        );
        const http = yield* HttpClient.HttpClient;
        const post = http.execute(
          HttpClientRequest.post(`${node.url}${uploaded.relativeUrl}`).pipe(
            HttpClientRequest.setBody(HttpBody.uint8Array(bytes)),
          ),
        );
        expect((yield* post).status).toBe(204);
        const ready = yield* Deferred.make<void>();
        let rendererCalls = 0;
        yield* Stream.runForEach(
          yield* node.browser.connect({
            clientId: "recording382-local-renderer",
            environmentId: node.environmentId,
          }),
          (event) =>
            event.type === "connected"
              ? Deferred.succeed(ready, undefined)
              : Effect.gen(function* () {
                  rendererCalls++;
                  expect(event.request.operation).toBe("recordingStop");
                  yield* node.browser.respond({
                    clientId: "recording382-local-renderer",
                    connectionId: event.connectionId,
                    requestId: event.request.requestId,
                    ok: true,
                    result: {
                      id: "local-renderer-recording",
                      tabId: "local-recording-tab",
                      path: "/isolated-renderer/local.webm",
                      uploadedAttachmentId: uploaded.attachmentId,
                      mimeType: "video/webm",
                      sizeBytes: bytes.byteLength,
                      createdAt: "2026-10-18T00:00:00Z",
                    },
                  });
                }),
        ).pipe(Effect.forkScoped);
        yield* Deferred.await(ready);
        const input = { clientRequestId: "recording382-local-keyed" };
        const first = yield* nativeCall(node, parent, "preview_recording_stop", input);
        expect(first.isError, json(first)).not.toBe(true);
        const result = yield* decodeIdpath(first.structuredContent);
        const fs = yield* FileSystem.FileSystem;
        expect(Array.from(yield* fs.readFile(result.path))).toEqual(Array.from(bytes));
        yield* fs.writeFile(result.path, new Uint8Array([9, 8, 7, 6, 5, 4, 3, 2, 1, 0]));
        expect((yield* post).status).toBe(204);
        const rebuilt = { ...node, ...(yield* node.restartSchedulerTransport) };
        const replay = yield* nativeCall(rebuilt, parent, "preview_recording_stop", input);
        expect(replay.isError, json(replay)).not.toBe(true);
        expect(replay.structuredContent).toEqual(first.structuredContent);
        expect(rendererCalls).toBe(1);
        const unkeyed = yield* nativeCall(rebuilt, parent, "preview_recording_stop", {});
        expect(unkeyed.isError, json(unkeyed)).not.toBe(true);
        expect(unkeyed.structuredContent).toEqual(first.structuredContent);
        expect(rendererCalls).toBe(2); // A deliberate unkeyed action still reaches its renderer.
        expect(Array.from(yield* fs.readFile(result.path))).toEqual([9, 8, 7, 6, 5, 4, 3, 2, 1, 0]);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          DocumentText.layer.pipe(
            Layer.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices)),
          ),
        ),
      ),
    ),
);

const decodePeerAttachmentUploadResult = Schema.decodeUnknownEffect(PeerAttachmentUploadResult);
const decodeIdpath = Schema.decodeUnknownEffect(
  Schema.Struct({ id: Schema.String, path: Schema.String }),
);

it.live(
  "750: typed lifecycle outcomes are negotiated outside the body and given only to an authenticated pair",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("typed750-b", "B"), "disk");
        const a = yield* makeNode(descriptorOf("typed750-a", "A"), "disk");
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("typed750-parent");
        yield* seedParent(a, parentId);
        const gone = yield* delegate(a, b, parentId, "typed750-gone");
        yield* activate(b, gone.childId);
        const kept = yield* delegate(a, b, parentId, "typed750-kept");
        yield* activate(b, kept.childId);
        const resolved = yield* a.links.resolve(b.environmentId);
        const generation = resolved.link.launchIdentity;
        const http = yield* HttpClient.HttpClient;
        // As a source of either version would send it; only the header differs.
        const raw = (body: unknown, typed: boolean) =>
          http
            .execute(
              HttpClientRequest.post(`${b.url}/mcp/peer-control/tasks`).pipe(
                HttpClientRequest.setHeaders({
                  authorization: `Bearer ${resolved.token}`,
                  ...(typed ? { "x-t3-lifecycle-outcomes": "1" } : {}),
                }),
                HttpClientRequest.bodyJsonUnsafe(body),
              ),
            )
            .pipe(
              Effect.flatMap((response) =>
                response.status === 200
                  ? response.json.pipe(Effect.map((reply) => ({ status: 200, reply })))
                  : Effect.succeed({ status: response.status, reply: null }),
              ),
            );
        const request = (
          task: { readonly taskId: NodeId; readonly childId: ThreadId },
          operation: object,
        ) => ({
          environmentId: a.environmentId,
          generation,
          pair: {
            parentEnvironmentId: a.environmentId,
            parentThreadId: parentId,
            taskId: task.taskId,
            childEnvironmentId: b.environmentId,
            childThreadId: task.childId,
            childRunId: null,
          },
          operation,
        });
        const observe = { type: "observe", after: 0, wait: false };
        const page = {
          type: "resultText",
          eventId: "event:none",
          runId: "run:none",
          sequence: 1,
          textOffset: 0,
        };
        expect((yield* raw(request(gone, observe), true)).status).toBe(200);

        // Archived there: a typed answer for every lifecycle request that asks for one.
        yield* b.threads.dispatch({
          type: "thread.archive",
          commandId: CommandId.make("typed750-archive"),
          threadId: gone.childId,
        });
        for (const operation of [observe, page, { type: "stop", requestId: "typed750-stop" }])
          expect(yield* raw(request(gone, operation), true)).toEqual({
            status: 200,
            reply: { type: "pair_gone", reason: "archived" },
          });
        // An older source gets today's denial, and so does any other generation or pair.
        expect((yield* raw(request(gone, observe), false)).status).toBe(403);
        expect(
          (yield* raw({ ...request(gone, observe), generation: "other-generation" }, true)).status,
        ).toBe(403);
        expect(
          (yield* raw(request({ ...gone, taskId: NodeId.make("typed750-forged") }, observe), true))
            .status,
        ).toBe(403);
        const remoteOf = (taskId: NodeId) =>
          a.threads
            .getThreadRecords(parentId, ["subagents"])
            .pipe(Effect.map(({ subagents }) => subagents.find((task) => task.id === taskId)!));
        const followed = (
          taskId: NodeId,
          predicate: (
            task: import("@t3tools/contracts/orchestrationV2").OrchestrationV2Subagent,
          ) => boolean,
        ) =>
          a.orchestrator
            .streamStoredEventsFrom({
              threadId: parentId,
              afterSequence: 0,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === taskId &&
                  predicate(stored.event.payload),
              ),
              Stream.runHead,
            );
        // Archived can be reopened there, so the follower keeps trying.
        yield* followed(gone.taskId, (task) => task.remoteChild?.availability === "stale");
        expect((yield* remoteOf(gone.taskId)).result).toBeNull();
        yield* b.threads.dispatch({
          type: "thread.unarchive",
          commandId: CommandId.make("typed750-unarchive"),
          threadId: gone.childId,
        });
        expect((yield* raw(request(gone, observe), true)).status).toBe(200);
        // Deleted there is final: the task ends without claiming how its work ended.
        yield* b.threads.dispatch({
          type: "thread.delete",
          commandId: CommandId.make("typed750-delete"),
          threadId: gone.childId,
        });
        expect(yield* raw(request(gone, observe), true)).toEqual({
          status: 200,
          reply: { type: "pair_gone", reason: "deleted" },
        });
        yield* followed(gone.taskId, (task) => task.remoteChild?.availability === "lost");
        const lost = yield* followed(gone.taskId, (task) => task.result !== null);
        expect(Option.getOrThrow(lost).event).toMatchObject({
          payload: {
            status: "failed",
            result:
              "The task's thread was deleted on B. Whether its work finished there is unknown.",
          },
        });
        expect(yield* a.projections.getOpenRemoteDelegatedTasks).not.toContainEqual({
          parentThreadId: parentId,
          taskId: gone.taskId,
        });

        // A finished job waits in the shared quiet watch; its deletion there ends it as lost,
        // keeping the result it already had.
        const quiet = yield* delegate(a, b, parentId, "typed750-quiet");
        yield* finishLifecycleRun(b, quiet.childId, "typed750-quiet", "completed", "Quiet result");
        yield* followed(quiet.taskId, (task) => task.result !== null);
        // With no undelivered result holding it here, it joins the shared watch.
        yield* a.threads.dispatch({
          type: "delegated_task.completion-delivery.dispose",
          commandId: CommandId.make("typed750-quiet-read"),
          parentThreadId: parentId,
          taskId: quiet.taskId,
        });
        yield* followed(quiet.taskId, (task) => task.completionDelivery?.state === "disposed");
        yield* b.threads.dispatch({
          type: "thread.delete",
          commandId: CommandId.make("typed750-quiet-delete"),
          threadId: quiet.childId,
        });
        yield* followed(quiet.taskId, (task) => task.remoteChild?.availability === "lost");
        expect(yield* remoteOf(quiet.taskId)).toMatchObject({
          status: "completed",
          result: "Quiet result",
        });

        // Stops recorded here and sent below, by this source's client (typed) or as an older
        // source would send them (no header), over the channel the destination checks them on.
        yield* a.stopConnections;
        yield* a.remote.requestStop(parentId, kept.taskId, "typed750-partial");
        const connected = yield* a.reconnect();
        const typed = (operation: { readonly type: "stop"; readonly requestId: string }) =>
          connected.peers.taskLifecycle!(b.environmentId, generation, {
            pair: request(kept, operation).pair,
            operation,
          });
        // A request recorded there whose stop never committed: refused under a changed policy
        // with no effect, then accepted once under the original one.
        const partialStop = { type: "stop" as const, requestId: "typed750-partial" };
        const partial = request(kept, partialStop);
        const commandId = `peer-task-stop:${Hex.encode(
          sha256(new TextEncoder().encode(JSON.stringify([partial.pair, "typed750-partial"]))),
        )}`;
        const sql = Context.get(b.database, SqlClient.SqlClient);
        yield* sql`INSERT INTO peer_task_stop_receipts (command_id,semantic_json) VALUES (${commandId},${JSON.stringify(partial)})`;
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          threadId: parentId,
          commandId: CommandId.make("typed750-lower"),
          runtimeMode: "auto",
        });
        const childBefore = yield* b.threads.getThreadEventSequence(kept.childId);
        expect(yield* typed(partialStop)).toEqual({ type: "stop_refused", reason: "runtime_mode" });
        expect(yield* b.threads.getThreadEventSequence(kept.childId)).toBe(childBefore);
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          threadId: parentId,
          commandId: CommandId.make("typed750-restore"),
          runtimeMode: "full-access",
        });
        // Accepted from an older source, then replayed from a newer one and back: the outcome
        // format is a header, outside the body the destination compares.
        const accepted = yield* raw(partial, false);
        expect(accepted.reply).toEqual({ type: "stop", commandId });
        expect(yield* typed(partialStop)).toEqual(accepted.reply);
        expect(yield* raw(partial, false)).toEqual(accepted);
        expect(yield* b.threads.getThreadEventSequence(kept.childId)).toBeGreaterThan(childBefore);
        expect(
          yield* sql<{
            semantic_json: string;
          }>`SELECT semantic_json FROM peer_task_stop_receipts WHERE command_id=${commandId}`,
        ).toEqual([{ semantic_json: JSON.stringify(partial) }]);
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          FetchHttpClient.layer,
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
        ),
      ),
    ),
);

// The fork reports later runs of a task by itself, so only other threads need the notice.
it.live.each(["a thread of its own", "a task's thread"] as const)(
  "a refused send to %s on a linked machine is told once",
  (target) =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("refused-send-b", "B"));
        const a = yield* makeNode(descriptorOf("refused-send-a", "A"));
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("refused-send-parent");
        yield* seedParent(a, parentId);
        const isTask = target === "a task's thread";
        const task = isTask ? yield* delegate(a, b, parentId, "refused-send") : undefined;
        const childId = task?.childId ?? ThreadId.make("refused-send-other");
        if (!isTask) yield* seedParent(b, childId);
        yield* finishLifecycleRun(
          b,
          childId,
          "first",
          "completed",
          "first",
          isTask ? undefined : (yield* b.threads.getThreadRecords(childId, ["runs"])).runs[0]!.id,
        );
        // An unread result holds the task's later ones back.
        if (task !== undefined) {
          // The parent can acknowledge the result only after its follower records it here.
          yield* nestedCompleted(a, parentId, task.taskId);
          yield* readTaskResult(a, parentId, task.taskId);
        }
        const sent = yield* nativeCall(a, parentId, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: childId,
          message: "PINEAPPLE-42",
        });
        expect(sent.isError, json(sent.content)).not.toBe(true);
        const runId = yield* activate(b, childId);
        const run = (yield* b.threads.getThreadRecords(childId, ["runs"])).runs.find(
          ({ id }) => id === runId,
        )!;
        const now = yield* DateTime.now;
        yield* b.sink.write({
          events: [
            {
              id: EventId.make("refused-send-error"),
              type: "turn-item.updated",
              threadId: childId,
              runId,
              occurredAt: now,
              payload: {
                id: TurnItemId.make("refused-send-error"),
                threadId: childId,
                runId,
                nodeId: run.rootNodeId,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 150,
                status: "failed",
                title: null,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                type: "error",
                failure: {
                  class: "provider_error",
                  message: "Claude has background work.",
                  code: ORCHESTRATION_V2_BACKGROUND_WORK_RUNNING_CODE,
                  retryable: null,
                },
              },
            },
          ],
        });
        yield* finishLifecycleRun(b, childId, "refused", "failed", "refused", runId);
        const told = yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentId,
            afterSequence: 0,
            eventType: isTask ? "subagent.updated" : "message.updated",
          })
          .pipe(
            Stream.filter(({ event }) =>
              isTask
                ? event.type === "subagent.updated" &&
                  event.payload.remoteChild?.latestResult?.status === "failed"
                : event.type === "message.updated" && event.payload.text.includes("PINEAPPLE-42"),
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        if (!isTask)
          expect(told.event.payload).toMatchObject({
            text: expect.stringMatching(/was not delivered.*PINEAPPLE-42/),
            notification: {
              outcome: "failed",
              threads: [{ threadId: childId, environmentId: b.environmentId }],
            },
          });
        const { messages } = yield* a.threads.getThreadRecords(parentId, ["messages"]);
        expect(messages.filter(({ text }) => text.includes("PINEAPPLE-42"))).toHaveLength(
          isTask ? 0 : 1,
        );
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

// Fork: a launch whose reply was lost is recorded here without its thread.
it.live("releases a false parent claim there, never a recorded or unconfirmed task's", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(
        descriptorOf("claims-b", "B", { delegationClaims: true }),
        "memory",
        { attachmentRequests: true },
      );
      const a = yield* makeNode(descriptorOf("claims-a", "A"));
      yield* linkTo(a.links, b, "full-access");
      const parents = {
        recorded: ThreadId.make("claims-recorded-parent"),
        pending: ThreadId.make("claims-pending-parent"),
      };
      yield* seedParent(a, parents.recorded);
      yield* seedParent(a, parents.pending);
      const { childId: recorded } = yield* delegate(a, b, parents.recorded, "claims-recorded");
      const falseClaim = (parentThreadId: ThreadId, name: string) => {
        const threadId = ThreadId.make(name);
        return b.orchestrator
          .dispatch({
            type: "thread.create",
            commandId: CommandId.make(`create:${name}`),
            threadId,
            projectId: b.project.id,
            title: name,
            modelSelection: selection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "agent",
            creationSource: "mcp",
            linkOrigin: { sessionId: "link", label: "A" },
            delegatedFrom: {
              environmentId: a.environmentId,
              threadId: parentThreadId,
              title: "Parent",
            },
          })
          .pipe(Effect.as(threadId));
      };
      const unrecorded = yield* falseClaim(parents.recorded, "claims-false");
      yield* Ref.set(a.holdLaunchReply, true);
      yield* a.remote
        .delegate(caller(a, parents.pending), {
          task: "Its reply is lost",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: selection.model,
          },
          mode: "async",
          clientRequestId: "claims-pending",
        })
        .pipe(Effect.forkScoped);
      yield* Deferred.await(a.launchReplyHeld);
      const sql = Context.get(b.database, SqlClient.SqlClient);
      // A claim younger than an hour may still get its record.
      yield* sql`UPDATE orchestration_v2_projection_threads
        SET payload_json = json_set(payload_json, '$.createdAt', '2026-01-01T00:00:00.000Z')`;
      const claimed = (yield* b.projections.listThreadsDelegatedFrom(a.environmentId)).map(
        ({ id }) => id,
      );
      expect(claimed).toHaveLength(3);
      const pending = claimed.find((id) => id !== recorded && id !== unrecorded)!;

      yield* a.remote.start();
      yield* b.orchestrator
        .streamStoredEventsFrom({
          threadId: unrecorded,
          afterSequence: 0,
          eventType: "thread.tags-updated",
        })
        .pipe(Stream.runHead);
      const left = (yield* b.projections.listThreadsDelegatedFrom(a.environmentId)).map(
        ({ id }) => id,
      );
      expect(left.toSorted()).toEqual([pending, recorded].toSorted());
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
      ),
    ),
  ),
);
