import * as ServerConfig from "../config.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it, vi } from "@effect/vitest";
import { AgentScope } from "@t3tools/shared/AgentScope";
import {
  CommandId,
  ContextTransferId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RuntimeRequestId,
  ScheduledTaskId,
  type RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Deferred from "effect/Deferred";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as Ref from "effect/Ref";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { runOrderedV2StartupPhases } from "../serverRuntimeStartup.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as ProviderContinuationService from "./ProviderContinuationService.ts";
import * as EventSink from "./EventSink.ts";
import { ForkCommandInterceptor } from "../fork/ForkCommandInterceptor.ts";
import * as WightAdmission from "../wight/AdmissionHooks.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import * as BareLaunch from "./BareLaunch.ts";
import * as EventStore from "./EventStore.ts";
import * as TestClock from "effect/testing/TestClock";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";

import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as HandoffImport from "../peer/handoff/HandoffImport.ts";
import * as ThreadHandoff from "../peer/handoff/ThreadHandoff.ts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as PeerLinkRequests from "../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import { CLAUDE_PROVIDER } from "./Adapters/ClaudeAdapter.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import { OrchestrationEffectRequestV2 } from "./EffectOutbox.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ThreadLaunchService from "./ThreadLaunchService.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { isThreadRetired } from "../childThreads/retirement.ts";
import { pendingStoppedDelegatedTasks } from "./RestartBackgroundNote.ts";

const layerIdAllocator = IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom));

const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "gpt-5.1-codex" };
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("Runs here never reach a provider"),
} as ProviderAdapter.ProviderAdapter["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = ThreadManagementService.layer.pipe(
  Layer.provideMerge(
    Layer.mergeAll(
      layerDatabase,
      ProjectionStore.layer.pipe(
        Layer.provide(NodeCrypto.layerDigest),
        Layer.provide(layerDatabase),
      ),
      EventStore.layer.pipe(Layer.provide(layerDatabase)),
      EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
      ProviderReplayHarness.layerWithRegistry(
        { name: "thread-stop" },
        ProviderAdapterRegistry.layerFromAdapters([adapter]),
        {
          databaseLayer: layerDatabase,
          runEffectWorker: false,
          runContinuationWorker: false,
          enableRegistryInstances: true,
        },
      ),
    ),
  ),
  Layer.provideMerge(ServerSettings.layerTest()),
  Layer.provideMerge(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
  Layer.provideMerge(ThreadCommandExecutor.layer),
);

const encodeEffectRequest = Schema.encodeSync(Schema.fromJsonString(OrchestrationEffectRequestV2));
const decodeClientCommand = Schema.decodeUnknownEffect(OrchestrationV2Command);

// task_status uses real thread records and acknowledgement; unrelated MCP capabilities stay unused.
const layerTaskStatus = OrchestratorMcpService.layer.pipe(
  Layer.provide(
    ServerConfig.layerTest(process.cwd(), { prefix: "t3-thread-stop-" }).pipe(
      Layer.provide(NodeServices.layer),
    ),
  ),
  Layer.provide(
    Layer.mergeAll(
      Layer.merge(NodeServices.layer, NodeCrypto.layer),
      Layer.mock(BareLaunch.BareLaunch)({}),
      Layer.mock(ProviderRegistry.ProviderRegistry)({}),
      ProviderAdapterRegistry.layerFromAdapters([adapter]),
      Layer.mock(ScheduledTaskService.ScheduledTaskService)({}),
      Layer.mock(ProjectService.ProjectService)({}),
      Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
      Layer.mock(GitVcsDriver.GitVcsDriver)({}),
      Layer.mock(RemoteDelegation.RemoteDelegation)({}),
      Layer.mock(SecretRequests.SecretRequests)({}),
    ),
  ),
);

it.effect(
  "a delayed descendant Stop cannot retire a human turn that acknowledged its ancestor token",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const parentId = ThreadId.make("delayed-stop-parent");
      const childId = ThreadId.make("delayed-stop-child");
      yield* createWatchingThread(parentId, 20);
      yield* createWatchingThread(childId, 21);
      const child = (yield* orchestrator.getThreadProjection(childId)).thread;
      yield* projections.apply({
        id: EventId.make("delayed-stop-lineage"),
        type: "thread.metadata-updated",
        threadId: childId,
        providerInstanceId: instanceId,
        occurredAt: yield* DateTime.now,
        payload: {
          ...child,
          lineage: {
            parentThreadId: parentId,
            rootThreadId: parentId,
            relationshipToParent: "subagent",
          },
        },
      });
      const commandId = CommandId.make("delayed-ancestor-stop");
      yield* orchestrator.dispatch({ type: "thread.stop", commandId, threadId: parentId });
      yield* send(childId, "explicit human revival", "start_immediately");
      const resumed = yield* orchestrator.getThreadProjection(childId);
      assert.include(resumed.thread.forkResumedRetirements ?? [], commandId);
      assert.equal(resumed.thread.activeProviderThreadId, resumed.runs.at(-1)?.providerThreadId);
      assert.isNotNull(resumed.thread.activeProviderThreadId);
      assert.deepEqual(
        yield* sql`SELECT command_id, status FROM orchestration_command_receipts
        WHERE command_id IN (${commandId}, ${`send:${childId}:explicit human revival`}) ORDER BY command_id`,
        [
          { command_id: commandId, status: "accepted" },
          { command_id: `send:${childId}:explicit human revival`, status: "accepted" },
        ],
      );
      assert.deepEqual(
        yield* sql`SELECT effect_type FROM orchestration_v2_effect_outbox
        WHERE command_id = ${commandId} AND effect_type = 'delegated-tasks.stop'`,
        [{ effect_type: "delegated-tasks.stop" }],
      );
      // Execute the actual durable effect's service after the human admission committed.
      yield* threads.stopDelegatedTasks({ threadId: parentId, commandId });
      const after = yield* orchestrator.getThreadProjection(childId);
      assert.deepEqual(
        {
          acknowledgements: after.thread.forkResumedRetirements,
          runs: after.runs.map((run) => run.status),
          token: after.thread.forkRetirement?.token,
        },
        {
          acknowledgements: resumed.thread.forkResumedRetirements,
          runs: resumed.runs.map((run) => run.status),
          token: resumed.thread.forkRetirement?.token,
        },
      );
    }).pipe(Effect.provide(layerTest)),
);

const pullRequest = (number: number) => ({
  host: "github.com",
  repository: "pingdotgg/t3code",
  number,
});

it.effect(
  "flat native propagation crosses a resumed intermediate and stops its unresumed grandchild",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const rootId = ThreadId.make("flat-native-root");
      const childId = ThreadId.make("flat-native-child");
      const grandchildId = ThreadId.make("flat-native-grandchild");
      for (const [id, parent] of [
        [rootId, null],
        [childId, rootId],
        [grandchildId, childId],
      ] as const) {
        yield* createWatchingThread(id, 40);
        if (parent !== null) {
          const thread = (yield* orchestrator.getThreadProjection(id)).thread;
          yield* projections.apply({
            id: EventId.make(`flat-lineage:${id}`),
            type: "thread.metadata-updated",
            threadId: id,
            providerInstanceId: instanceId,
            occurredAt: yield* DateTime.now,
            payload: {
              ...thread,
              lineage: {
                parentThreadId: parent,
                rootThreadId: rootId,
                relationshipToParent: "subagent",
              },
            },
          });
        }
      }
      yield* send(grandchildId, "old grandchild work", "start_immediately");
      const commandId = CommandId.make("flat-root-stop");
      yield* orchestrator.dispatch({ type: "thread.stop", commandId, threadId: rootId });
      yield* send(childId, "human intermediate revival", "start_immediately");
      yield* threads.stopDelegatedTasks({ threadId: rootId, commandId });
      const child = yield* orchestrator.getThreadProjection(childId);
      const grandchild = yield* orchestrator.getThreadProjection(grandchildId);
      assert.deepEqual(
        child.runs.map((run) => run.status),
        ["starting"],
      );
      assert.isFalse(yield* isThreadRetired(childId));
      assert.deepEqual(
        grandchild.runs.map((run) => run.status),
        ["interrupted"],
      );
      assert.equal(grandchild.thread.forkRetirement?.token, commandId);
      assert.isTrue(yield* isThreadRetired(grandchildId));
      assert.lengthOf((yield* orchestrator.getThreadProjection(rootId)).subagents, 0);
      assert.lengthOf(child.subagents, 0);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("client commands cannot forge internal propagated Stop provenance", () =>
  Effect.gen(function* () {
    // Clients may stop a thread, but the trusted propagation field is stripped.
    const stop = yield* decodeClientCommand({
      type: "thread.stop",
      commandId: "forged",
      threadId: "target",
      forkRetirementStop: { ancestorThreadId: "root", originalToken: "old" },
    });
    assert.notProperty(stop, "forkRetirementStop");
    const parsed = yield* decodeClientCommand({
      type: "message.dispatch",
      commandId: "client",
      threadId: "target",
      messageId: "message",
      text: "Human",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
      forkRetirementStop: { ancestorThreadId: "root", originalToken: "old" },
    });
    assert.notProperty(parsed, "forkRetirementStop");
  }),
);

it.effect.each(["no-resume", "newer-token"] as const)(
  "delayed native descendant Stop respects %s",
  (ordering) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const parentId = ThreadId.make(`delayed:${ordering}:parent`);
      const childId = ThreadId.make(`delayed:${ordering}:child`);
      yield* createWatchingThread(parentId, 30);
      yield* createWatchingThread(childId, 31);
      const child = (yield* orchestrator.getThreadProjection(childId)).thread;
      yield* projections.apply({
        id: EventId.make(`delayed:${ordering}:lineage`),
        type: "thread.metadata-updated",
        threadId: childId,
        providerInstanceId: instanceId,
        occurredAt: yield* DateTime.now,
        payload: {
          ...child,
          lineage: {
            parentThreadId: parentId,
            rootThreadId: parentId,
            relationshipToParent: "subagent",
          },
        },
      });
      yield* send(childId, "original work", "start_immediately");
      const originalToken = CommandId.make(`delayed:${ordering}:old`);
      yield* orchestrator.dispatch({
        type: "thread.stop",
        threadId: parentId,
        commandId: originalToken,
      });
      const newerToken = CommandId.make(`delayed:${ordering}:new`);
      if (ordering === "newer-token")
        yield* orchestrator.dispatch({
          type: "thread.stop",
          threadId: parentId,
          commandId: newerToken,
        });
      const before = yield* orchestrator.getThreadProjection(childId);
      yield* threads.stopDelegatedTasks({ threadId: parentId, commandId: originalToken });
      const after = yield* orchestrator.getThreadProjection(childId);
      if (ordering === "no-resume") {
        assert.deepEqual(
          after.runs.map((run) => run.status),
          ["interrupted"],
        );
        assert.isDefined(after.thread.forkRetirement);
      } else {
        assert.deepEqual(
          after.runs.map((run) => run.status),
          before.runs.map((run) => run.status),
        );
        assert.equal(after.thread.forkRetirement?.token, before.thread.forkRetirement?.token);
        const propagatedId = CommandId.make(`${originalToken}:stop:${childId}`);
        assert.deepEqual(
          yield* sql`SELECT status FROM orchestration_command_receipts WHERE command_id = ${propagatedId}`,
          [{ status: "accepted" }],
        );
        assert.lengthOf(
          yield* sql`SELECT event_id FROM orchestration_events WHERE command_id = ${propagatedId}`,
          0,
        );
        assert.lengthOf(
          yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE command_id = ${propagatedId}`,
          0,
        );
        yield* threads.stopDelegatedTasks({ threadId: parentId, commandId: newerToken });
        assert.deepEqual(
          (yield* orchestrator.getThreadProjection(childId)).runs.map((run) => run.status),
          ["interrupted"],
        );
        assert.equal(
          (yield* orchestrator.getThreadProjection(parentId)).thread.forkRetirement?.token,
          newerToken,
        );
      }
    }).pipe(Effect.provide(layerTest)),
);

const createWatchingThread = (threadId: ThreadId, number: number) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${threadId}`),
      threadId,
      projectId: ProjectId.make("project:thread-stop"),
      title: threadId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* watch(threadId, number);
  });

const watch = (threadId: ThreadId, number: number) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "thread.pull-request.watch",
      commandId: CommandId.make(`watch:${threadId}:${number}`),
      threadId,
      ...pullRequest(number),
      watching: true,
      purposeIntent: { version: 1, intent: { type: "unscoped" } } as const,
      link: { url: `https://github.com/pingdotgg/t3code/pull/${number}`, source: "agent" },
    });
  });

const send = (threadId: ThreadId, text: string, type: "start_immediately" | "queue_after_active") =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`send:${threadId}:${text}`),
      threadId,
      messageId: MessageId.make(`message:${threadId}:${text}`),
      text,
      attachments: [],
      dispatchMode: { type },
      createdBy: "user",
      creationSource: "web",
    });
  });

const delegate = (parentThreadId: ThreadId, task: string) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs.at(-1)!;
    yield* orchestrator.dispatch({
      type: "delegated_task.request",
      commandId: CommandId.make(`delegate:${task}`),
      parentThreadId,
      parentRunId: parentRun.id,
      parentNodeId: parentRun.rootNodeId!,
      task,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      completionWake: "always",
      createdBy: "agent",
      creationSource: "mcp",
    });
    const projection = yield* orchestrator.getThreadProjection(parentThreadId);
    return projection.subagents.find((candidate) => candidate.prompt === task)!.childThreadId!;
  });

const threadState = (threadId: ThreadId) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projection = yield* orchestrator.getThreadProjection(threadId);
    return {
      runs: projection.runs.map((run) => `${run.status}${run.queueHeld === true ? ":held" : ""}`),
      watched: (projection.thread.pullRequests ?? [])
        .filter((link) => link.watch !== undefined)
        .map((link) => link.number),
    };
  });

// Runtime reconciliation's run ends start no run-end reaction; an ordinary end does.
const completeRunWithoutProvider = (
  threadId: ThreadId,
  runId: RunId,
  name: string,
  settledBy: "runtime-reconcile" | "run-end" = "runtime-reconcile",
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const run = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
      (run) => run.id === runId,
    )!;
    const now = yield* DateTime.now;
    yield* sink.write({
      commandId: CommandId.make(`command:${settledBy}:${name}`),
      events: [
        {
          id: EventId.make(name),
          type: "run.updated",
          threadId,
          runId,
          occurredAt: now,
          payload: { ...run, status: "completed", completedAt: now },
        },
      ],
    });
  });

const consumeCompletion = (request: ProviderContinuationRequests.ProviderContinuationRequest) =>
  Effect.gen(function* () {
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const completion = request.delegatedCompletion!;
    const projection = yield* threads.getThreadRecords(request.threadId, ["runs"]);
    const delivery = projection.runs.find((run) => run.id === completion.parentRunId)!
      .delegatedCompletion!.delivery!;
    yield* threads.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`consume:${completion.messageId}:${projection.runs.length}`),
      threadId: request.threadId,
      messageId: completion.messageId,
      text: "Read the delegated result with task_status.",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "server",
      delegatedCompletion: {
        parentRunId: completion.parentRunId,
        generation: delivery.generation,
        taskIds: delivery.taskIds,
      },
    });
  });

// A parked completion is pending visible work, not a lost result. A user's
// message releases a Stop hold; a restart hold waits for queue.resume. Replay
// cannot start the wake twice.
const resumeHeldCompletion = (
  threadId: ThreadId,
  messageId: MessageId,
  hold: "released-by-message" | "released-and-started" | "held-until-resume",
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const before = yield* orchestrator.getThreadProjection(threadId);
    const sql = yield* SqlClient.SqlClient;
    // A restart hold stays queued until queue.resume. A message-released wake is queued, or
    // already starting when the user's own run settled ahead of it.
    const wake = before.runs.find(
      (run) =>
        run.userMessageId === messageId && (run.status === "queued" || run.status === "starting"),
    )!;
    assert.isDefined(wake);
    // The user's run ended normally, so its run-end reaction, ordered after the replaced wake's,
    // starts the wake, possibly after these reads.
    if (hold === "released-and-started")
      yield* (yield* EventSink.EventSinkV2)
        .stream({ afterSequence: 0, threadId, eventType: "run.updated" })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "run.updated" &&
              stored.event.payload.id === wake.id &&
              stored.event.payload.status === "starting",
          ),
          Stream.take(1),
          Stream.runDrain,
        );
    const current = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
      (run) => run.id === wake.id,
    )!;
    assert.equal(current.status, hold === "released-and-started" ? "starting" : "queued");
    assert.equal(wake.queueHeld === true, hold === "held-until-resume");
    assert.isTrue(
      before.runs.some(
        (run) =>
          run.delegatedCompletion?.delivery?.messageId === messageId &&
          run.delegatedCompletion.delivery.taskIds.length > 0,
      ),
    );
    const starts = () =>
      sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE effect_type = 'provider-turn.start' AND json_extract(payload_json, '$.runId') = ${wake.id} AND status IN ('pending', 'running')`;
    assert.lengthOf(yield* starts(), hold === "released-and-started" ? 1 : 0);
    yield* orchestrator.resumeQueuedRuns;
    if (hold === "held-until-resume") {
      assert.equal(
        (yield* orchestrator.getThreadProjection(threadId)).runs.find((run) => run.id === wake.id)!
          .status,
        "queued",
      );
      assert.lengthOf(yield* starts(), 0);
    }
    const command = {
      type: "queue.resume" as const,
      threadId,
      commandId: CommandId.make(`resume-held:${threadId}:${messageId}`),
    };
    yield* orchestrator.dispatch(command);
    yield* orchestrator.dispatch(command);
    yield* orchestrator.resumeQueuedRuns;
    const after = yield* orchestrator.getThreadProjection(threadId);
    assert.lengthOf(
      after.runs.filter((run) => run.userMessageId === messageId && run.status === "starting"),
      1,
    );
    assert.lengthOf(yield* starts(), 1);
  });

it.effect.each(["queued", "starting"] as const)(
  "retains an unread %s delivery until its ordinary queue is resumed",
  (phase) =>
    Effect.gen(function* () {
      const offers =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const parentId = ThreadId.make(`unread-${phase}`);
        yield* createWatchingThread(parentId, 103);
        yield* send(parentId, "delegate", "start_immediately");
        const parentRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
        const childId = yield* delegate(parentId, `unread child ${phase}`);
        const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
        if (phase === "starting")
          yield* completeRunWithoutProvider(parentId, parentRun.id, `parent-finished-${phase}`);
        else yield* send(parentId, "held instructions", "queue_after_active");
        yield* completeRunWithoutProvider(childId, childRun.id, `child-finished-${phase}`);
        yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
        const first = yield* Queue.take(offers);
        yield* first.dispatchIfCurrent!(consumeCompletion(first));
        const dispatched = yield* orchestrator.getThreadProjection(parentId);
        assert.equal(
          dispatched.runs.find((run) => run.userMessageId === first.delegatedCompletion!.messageId)
            ?.status,
          phase,
        );
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make(`stop-unread-${phase}`),
          threadId: parentId,
        });
        yield* orchestrator.recoverDelegatedTasks;
        const stopped = yield* orchestrator.getThreadProjection(parentId);
        assert.equal(stopped.subagents[0]?.completionDelivery?.state, "claimed");
        const pending = stopped.runs.find((run) => run.id === parentRun.id)!.delegatedCompletion!
          .delivery;
        assert.isNotNull(pending);
        yield* send(parentId, "resume unread result", "start_immediately");
        const next = yield* Queue.take(offers);
        yield* next.dispatchIfCurrent!(consumeCompletion(next));
        const resumed = yield* orchestrator.getThreadProjection(parentId);
        const resumeRun = resumed.runs.find(
          (run) => run.userMessageId === MessageId.make(`message:${parentId}:resume unread result`),
        )!;
        yield* completeRunWithoutProvider(
          parentId,
          resumeRun.id,
          `resume-finished-${phase}`,
          phase === "queued" ? "run-end" : "runtime-reconcile",
        );
        if (phase === "queued")
          yield* resumeHeldCompletion(parentId, pending!.messageId, "released-and-started");
        else yield* orchestrator.resumeQueuedRuns;
        const scheduled = yield* orchestrator.getThreadProjection(parentId);
        assert.equal(
          scheduled.runs.find(
            (run) => run.userMessageId === pending!.messageId && run.status === "starting",
          )?.status,
          "starting",
        );
        assert.equal(
          scheduled.runs.filter(
            (run) => run.userMessageId === pending!.messageId && run.status === "starting",
          ).length,
          1,
        );
        if (phase === "queued")
          assert.isFalse(
            scheduled.runs.find(
              (run) =>
                run.userMessageId === MessageId.make(`message:${parentId}:held instructions`),
            )?.queueHeld,
          );
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
          take: Effect.never,
        }),
      );
    }),
);

it.effect("retries the same unread mailbox identity when finalization follows resume", () =>
  Effect.gen(function* () {
    const offers =
      yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const parentId = ThreadId.make("late-unread-finalization");
      yield* createWatchingThread(parentId, 106);
      yield* send(parentId, "delegate", "start_immediately");
      const parentRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
      const childId = yield* delegate(parentId, "late finalization child");
      const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
      yield* completeRunWithoutProvider(parentId, parentRun.id, "late-parent-finished");
      yield* completeRunWithoutProvider(childId, childRun.id, "late-child-finished");
      yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
      const first = yield* Queue.take(offers);
      yield* first.dispatchIfCurrent!(consumeCompletion(first));
      yield* send(parentId, "held instructions", "queue_after_active");
      // Runtime reconciliation's existing event marker defers terminal-listener
      // settlement so explicit resume wins before the public recovery pass.
      yield* orchestrator.dispatch({
        type: "thread.stop",
        threadId: parentId,
        commandId: CommandId.make("command:runtime-reconcile:stop-before-late-finalization"),
      });
      yield* send(parentId, "resume unread result", "start_immediately");
      const beforeFinalization = yield* orchestrator.getThreadProjection(parentId);
      const delivery = beforeFinalization.runs.find((run) => run.id === parentRun.id)!
        .delegatedCompletion!.delivery!;
      assert.equal(delivery.messageId, first.delegatedCompletion!.messageId);
      yield* orchestrator.recoverDelegatedTasks;
      const successor = yield* Queue.take(offers);
      assert.equal(successor.delegatedCompletion!.messageId, first.delegatedCompletion!.messageId);
      yield* successor.dispatchIfCurrent!(consumeCompletion(successor));
      const resumed = yield* orchestrator.getThreadProjection(parentId);
      const resumeRun = resumed.runs.find(
        (run) => run.userMessageId === MessageId.make(`message:${parentId}:resume unread result`),
      )!;
      yield* completeRunWithoutProvider(parentId, resumeRun.id, "late-resume-finished");
      yield* resumeHeldCompletion(
        parentId,
        successor.delegatedCompletion!.messageId,
        "released-by-message",
      );
      const scheduled = yield* orchestrator.getThreadProjection(parentId);
      assert.equal(
        scheduled.runs.find(
          (run) =>
            run.userMessageId === successor.delegatedCompletion!.messageId &&
            run.status === "starting",
        )?.status,
        "starting",
      );
      assert.isFalse(
        scheduled.runs.find(
          (run) => run.userMessageId === MessageId.make(`message:${parentId}:held instructions`),
        )?.queueHeld,
      );
      assert.lengthOf(
        scheduled.runs.filter(
          (run) =>
            run.userMessageId === successor.delegatedCompletion!.messageId &&
            run.status === "starting",
        ),
        1,
      );
    }).pipe(
      Effect.provide(layerTest),
      Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
        offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
        take: Effect.never,
      }),
    );
  }),
);

it.effect.each(["thread", "ancestor"] as const)(
  "serializes an eligible consumer with a concurrent %s Stop without inheriting its lock into child fibers",
  (stopTarget) =>
    Effect.gen(function* () {
      const offers =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const locks = yield* ThreadCommandExecutor.ThreadCommandExecutor;
        const ancestorId = ThreadId.make("consumer-stop-ancestor");
        let parentId = ThreadId.make("consumer-stop-race");
        if (stopTarget === "ancestor") {
          yield* createWatchingThread(ancestorId, 104);
          yield* send(ancestorId, "delegate", "start_immediately");
          parentId = yield* delegate(ancestorId, "middle parent");
        } else {
          yield* createWatchingThread(parentId, 104);
          yield* send(parentId, "delegate", "start_immediately");
        }
        const childId = yield* delegate(parentId, "race child");
        const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
        yield* completeRunWithoutProvider(childId, childRun.id, "race-child-finished");
        yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
        const request = yield* Queue.take(offers);
        const stopped = yield* request.dispatchIfCurrent!(
          Effect.gen(function* () {
            // The offered consumer owns the same public command serialization interval.
            assert.include(yield* locks.activeKeys, parentId);
            if (stopTarget === "ancestor") assert.include(yield* locks.activeKeys, ancestorId);
            const stop = yield* orchestrator
              .dispatch({
                type: "thread.stop",
                threadId: stopTarget === "ancestor" ? ancestorId : parentId,
                commandId: CommandId.make("concurrent-stop"),
              })
              .pipe(Effect.forkChild);
            yield* consumeCompletion(request);
            assert.isFalse(yield* isThreadRetired(parentId));
            return stop;
          }),
        );
        yield* Fiber.join(Option.getOrThrow(stopped));
        assert.isTrue(yield* isThreadRetired(parentId));
        let dispatchedAfterStop = false;
        yield* request.dispatchIfCurrent!(
          Effect.sync(() => {
            dispatchedAfterStop = true;
          }),
        );
        assert.isFalse(dispatchedAfterStop);
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
          take: Effect.never,
        }),
      );
    }).pipe(Effect.scoped),
);

it.effect.each(["archived", "disabled"] as const)(
  "cleans up an actual app-owned offer for an %s parent without retaining the command lock",
  (reason) =>
    Effect.gen(function* () {
      const incoming =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      const idle = yield* Queue.unbounded<void>();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const parentId = ThreadId.make(`completion-cleanup-${reason}`);
        yield* createWatchingThread(parentId, 105);
        yield* send(parentId, "delegate", "start_immediately");
        const childId = yield* delegate(parentId, `cleanup child ${reason}`);
        const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
        yield* completeRunWithoutProvider(childId, childRun.id, `cleanup-child-finished-${reason}`);
        yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
        if (reason === "archived") {
          yield* orchestrator.dispatch({
            type: "thread.archive",
            threadId: parentId,
            commandId: CommandId.make("archive-before-consume"),
          });
        } else {
          const settings = yield* ServerSettings.ServerSettingsService;
          yield* settings.updateSettings({
            projectSettingsOverrides: {
              [ProjectId.make("project:thread-stop")]: {
                providerInstances: { [instanceId]: { enabled: false } },
              },
            },
          });
          assert.equal(
            (yield* settings.getSettings).projectSettingsOverrides[
              ProjectId.make("project:thread-stop")
            ]?.providerInstances?.[instanceId]?.enabled,
            false,
          );
        }
        yield* Layer.build(
          ProviderContinuationService.layer.pipe(
            Layer.provide(layerIdAllocator),
            Layer.provide(
              Layer.fresh(ThreadManagementService.layer).pipe(
                Layer.provide(
                  Layer.succeed(
                    ServerSettings.ServerSettingsService,
                    yield* ServerSettings.ServerSettingsService,
                  ),
                ),
              ),
            ),
          ),
        );
        yield* Queue.take(idle);
        yield* Queue.take(idle);
        const settled = yield* orchestrator.getThreadProjection(parentId);
        assert.equal(
          settled.subagents[0]?.completionDelivery?.state,
          // An unobserved acknowledgement now wakes, so a disabled parent's offer is disposed.
          "disposed",
        );
        // Both the shared worker and a subsequent command on this parent must remain live.
        yield* threads.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make(`after-cleanup-${reason}`),
          threadId: parentId,
          title: "Cleanup completed",
        });
        assert.equal(
          (yield* orchestrator.getThreadRecords(parentId, [])).thread.title,
          "Cleanup completed",
        );
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Queue.offer(incoming, request).pipe(Effect.asVoid),
          take: Queue.offer(idle, undefined).pipe(
            Effect.andThen(Queue.take(incoming)),
            Effect.map((request) => ({ request, release: () => {}, settle: () => {} })),
          ),
        }),
      );
    }).pipe(Effect.scoped),
);

it.effect.each([
  "before-stop",
  "after-stop",
  "after-resume",
  "after-stop with queue resume",
] as const)(
  "parks child results offered %s until explicit resume and delivers each identity once",
  (timing) =>
    Effect.gen(function* () {
      const resumeQueue = timing === "after-stop with queue resume";
      const stopBeforeResult = timing === "after-stop" || resumeQueue;
      const incoming =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      const idle = yield* Queue.unbounded<void>();
      const offers = yield* Ref.make(0);
      const requests = {
        offer: (request: ProviderContinuationRequests.ProviderContinuationRequest) =>
          Ref.update(offers, (n) => n + 1).pipe(
            Effect.andThen(Queue.offer(incoming, request)),
            Effect.asVoid,
          ),
        take: Queue.offer(idle, undefined).pipe(
          Effect.andThen(Queue.take(incoming)),
          Effect.map((request) => ({ request, release: () => {}, settle: () => {} })),
        ),
      };
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const parentId = ThreadId.make("parked-parent");
        yield* createWatchingThread(parentId, 101);
        yield* send(parentId, "delegate work", "start_immediately");
        const childId = yield* delegate(parentId, "late child result");
        const readChildId = yield* delegate(parentId, "result read through task_status");
        const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
        const readChildRun = (yield* orchestrator.getThreadProjection(readChildId)).runs[0]!;
        yield* send(parentId, "unrelated queued work", "queue_after_active");
        const stop = orchestrator.dispatch({
          type: "thread.stop",
          threadId: parentId,
          commandId: CommandId.make("park-parent"),
        });
        if (stopBeforeResult) yield* stop;
        const now = yield* DateTime.now;
        // A provider finishes while the durable descendant Stop effect is still pending.
        yield* sink.write({
          commandId: CommandId.make("command:runtime-reconcile:late-child"),
          events: [
            {
              id: EventId.make("late-child-completed"),
              type: "run.updated",
              threadId: childId,
              runId: childRun.id,
              occurredAt: now,
              payload: { ...childRun, status: "completed", completedAt: now },
            },
          ],
        });
        yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
        if (!stopBeforeResult) yield* stop;
        assert.equal(yield* Ref.get(offers), stopBeforeResult ? 0 : 1);
        yield* sink.write({
          commandId: CommandId.make("command:runtime-reconcile:readable-child"),
          events: [
            {
              id: EventId.make("readable-child-completed"),
              type: "run.updated",
              threadId: readChildId,
              runId: readChildRun.id,
              occurredAt: now,
              payload: { ...readChildRun, status: "completed", completedAt: now },
            },
          ],
        });
        yield* orchestrator.recoverDelegatedTask(readChildId, { sourceRunId: readChildRun.id });
        const readableTask = (yield* orchestrator.getThreadProjection(parentId)).subagents.find(
          (task) => task.childThreadId === readChildId,
        )!;
        const status = yield* Effect.gen(function* () {
          const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* mcp.taskStatus(
            {
              environmentId: EnvironmentId.make("parked-result-test"),
              afterResponseSent: (work) => work,
              capabilities: new Set(["orchestration"]),
              issuedAt: 0,
              requestNamespace: "parked-result-test",
              client: undefined,
              thread: {
                threadId: parentId,
                providerSessionId: "parked-parent-session",
                providerInstanceId: instanceId,
              },
            },
            readableTask.id,
          );
        }).pipe(Effect.provide(layerTaskStatus));
        assert.equal(status.status, "completed");
        assert.equal(status.summary, readableTask.result);
        assert.isNotNull(status.summary);
        // Reading a terminal task acknowledges it, so only the unread result wakes on resume.
        const parked = yield* orchestrator.getThreadProjection(parentId);
        const task = parked.subagents[0]!;
        assert.equal(task.status, "completed");
        assert.isNotNull(task.result);
        assert.equal(task.completionDelivery?.state, "claimed");
        const delivery = parked.runs[0]!.delegatedCompletion!.delivery!;
        assert.deepEqual(delivery.taskIds, [task.id]);
        assert.isFalse(parked.messages.some((message) => message.id === delivery.messageId));
        if (timing === "after-resume")
          yield* send(parentId, "explicit resume", "start_immediately");

        // The real continuation worker acknowledges each consumed queue item by taking again.
        const threads = yield* ThreadManagementService.ThreadManagementService;
        let dispatches = 0;
        let reads = 0;
        // The worker hands each request to its thread's lock and takes the next at once, so a
        // take marks receipt, not completion; the delivery's dispatch marks completion.
        const delivered = yield* Deferred.make<void>();
        yield* Layer.build(
          ProviderContinuationService.layer.pipe(
            Layer.provide(layerIdAllocator),
            Layer.provide(
              Layer.succeed(ThreadManagementService.ThreadManagementService, {
                ...threads,
                getThreadRecords: (...args) => {
                  reads++;
                  return threads.getThreadRecords(...args);
                },
                dispatch: (command) => {
                  dispatches++;
                  return threads
                    .dispatch(command)
                    .pipe(
                      Effect.tap(() =>
                        command.type === "message.dispatch" &&
                        command.messageId === delivery.messageId
                          ? Deferred.succeed(delivered, undefined)
                          : Effect.void,
                      ),
                    );
                },
              }),
            ),
          ),
        );
        yield* Queue.take(idle);
        if (timing === "before-stop") yield* Queue.take(idle);
        if (timing === "after-resume") {
          // The ordinary pre-Stop offer wins FIFO consumption, followed by the resume offer.
          yield* Queue.take(idle);
          yield* Queue.take(idle);
        } else {
          // A stale offer is discarded before dispatch, including the recovery reads it triggers.
          assert.equal(reads, 0);
          assert.equal(dispatches, 0);
          if (resumeQueue) {
            yield* threads.dispatch({
              type: "queue.resume",
              threadId: parentId,
              commandId: CommandId.make("resume-parked-parent-queue"),
              personRequested: true,
            });
            assert.equal(yield* Ref.get(offers), 1, "Resume must reoffer the parked result");
          } else {
            yield* send(parentId, "explicit resume", "start_immediately");
          }
          yield* Queue.take(idle);
        }
        yield* Deferred.await(delivered);
        const resumed = yield* orchestrator.getThreadProjection(parentId);
        assert.equal(
          resumed.messages.filter((message) => message.id === delivery.messageId).length,
          1,
        );
        assert.equal(
          resumed.runs.filter((run) => run.userMessageId === delivery.messageId).length,
          1,
        );
        const resumeText = resumeQueue ? "unrelated queued work" : "explicit resume";
        const resumeRun = resumed.runs.find(
          (run) => run.userMessageId === MessageId.make(`message:${parentId}:${resumeText}`),
        )!;
        assert.equal(resumeRun.status, "starting");
        yield* sink.write({
          commandId: CommandId.make("command:runtime-reconcile:resume-finished"),
          events: [
            {
              id: EventId.make("resume-finished"),
              type: "run.updated",
              threadId: parentId,
              runId: resumeRun.id,
              occurredAt: now,
              payload: { ...resumeRun, status: "completed", completedAt: now },
            },
          ],
        });
        yield* resumeHeldCompletion(parentId, delivery.messageId, "released-by-message");
        const scheduled = yield* orchestrator.getThreadProjection(parentId);
        assert.equal(
          scheduled.runs.find((run) => run.userMessageId === delivery.messageId)?.status,
          "starting",
        );
        assert.isFalse(
          scheduled.runs.find(
            (run) =>
              run.userMessageId === MessageId.make(`message:${parentId}:unrelated queued work`),
          )?.queueHeld,
        );
        // Reconciliation and a second explicit resume cannot create a second delivery.
        yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
        yield* send(parentId, "resume again", "queue_after_active");
        assert.equal(yield* Ref.get(offers), stopBeforeResult ? 1 : 2);
        assert.equal(dispatches, 1);
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, requests),
      );
    }).pipe(Effect.scoped),
);

it.effect("rejects stopped commands before Wight admission and feature interception", () =>
  Effect.gen(function* () {
    let intercepts = 0;
    let wightChecks = 0;
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = ThreadId.make("stop-before-interceptors");
      yield* createWatchingThread(threadId, 102);
      yield* orchestrator.dispatch({
        type: "thread.stop",
        threadId,
        commandId: CommandId.make("stop-before-hooks"),
      });
      intercepts = 0;
      wightChecks = 0;
      const exit = yield* Effect.exit(
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("refused-before-hooks"),
          threadId,
          messageId: MessageId.make("refused-before-hooks"),
          text: "automatic work",
          attachments: [],
          createdBy: "agent",
          creationSource: "server",
          dispatchMode: { type: "queue_after_active" },
        }),
      );
      assert.isTrue(Exit.isFailure(exit));
      assert.equal(wightChecks, 0);
      assert.equal(intercepts, 0);
    }).pipe(
      Effect.provide(layerTest),
      Effect.provideService(ForkCommandInterceptor, {
        plan: () =>
          Effect.sync(() => {
            intercepts++;
            return null;
          }),
      }),
      Effect.provideService(WightAdmission.AdmissionHooks, {
        permits: () =>
          Effect.sync(() => {
            wightChecks++;
            return true;
          }),
      }),
    );
  }),
);

it.effect.each([
  ["idle", "thread.stop"],
  ["idle", "run.interrupt"],
  ["idle", "subagent.stop"],
  ["running", "subagent.stop"],
  ["bound", "subagent.stop"],
  ["correlated", "subagent.stop"],
  ["archived", "thread.stop"],
  ["missing", "thread.stop"],
  ["running", "thread.stop"],
  ["queued", "thread.stop"],
  ["waiting", "thread.stop"],
  ["correlated", "thread.stop"],
  ["provider-active", "thread.stop"],
  ["roster", "thread.stop"],
  ["background", "thread.stop"],
  ["question", "thread.stop"],
  ["restart", "thread.stop"],
] as const)(
  "Stop clears an orphaned follow-up when its child is finished; its own Stop does unless a run is bound (%s via %s)",
  ([childState, type]) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const parentThreadId = ThreadId.make(`thread:orphan-parent:${childState}`);
      yield* createWatchingThread(parentThreadId, 1);
      yield* send(parentThreadId, "parent", "start_immediately");
      const childThreadId = yield* delegate(parentThreadId, "original task");
      const parent = yield* orchestrator.getThreadProjection(parentThreadId);
      const child = yield* orchestrator.getThreadProjection(childThreadId);
      const original = parent.subagents[0]!;
      const originalItem = parent.turnItems.find((item) => item.type === "subagent")!;
      const originalNode = parent.nodes.find((node) => node.id === original.id)!;
      const taskId = NodeId.make(`node:orphan-followup:${childState}`);
      const itemId = TurnItemId.make(`item:orphan-followup:${childState}`);
      const followupChildThreadId =
        childState === "missing" ? ThreadId.make("thread:missing-child") : childThreadId;
      const now = yield* DateTime.now;
      const sql = yield* SqlClient.SqlClient;
      let sequence = 0;
      const apply = (event: Omit<OrchestrationV2DomainEvent, "id">) =>
        projections.apply({
          ...event,
          id: EventId.make(`event:orphan:${childState}:${sequence++}`),
        } as OrchestrationV2DomainEvent);
      yield* apply({
        type: "subagent.updated",
        threadId: parentThreadId,
        occurredAt: now,
        payload: {
          ...original,
          status: "completed",
          result: "Original result",
          completedAt: now,
          completionDelivery: { state: "acknowledged", observedByRunId: null },
        },
      });
      yield* apply({
        type: "context-transfer.created",
        threadId: parentThreadId,
        occurredAt: now,
        payload: {
          ...child.contextTransfers[0]!,
          id: ContextTransferId.make(`transfer:original-result:${childState}`),
          type: "subagent_result",
          sourceThreadId: childThreadId,
          targetThreadId: parentThreadId,
          sourcePoint: { threadId: childThreadId, runId: child.runs[0]!.id },
          targetRunId: parent.runs[0]!.id,
        },
      });
      yield* apply({
        type: "node.updated",
        threadId: parentThreadId,
        occurredAt: now,
        payload: { ...originalNode, status: "completed", completedAt: now },
      });
      yield* apply({
        type: "turn-item.updated",
        threadId: parentThreadId,
        occurredAt: now,
        payload: { ...originalItem, status: "completed", completedAt: now },
      });
      yield* apply({
        type: "subagent.updated",
        threadId: parentThreadId,
        occurredAt: now,
        payload: {
          ...original,
          id: taskId,
          childThreadId: followupChildThreadId,
          status: "running",
          result: null,
          completedAt: null,
        },
      });
      yield* apply({
        type: "node.updated",
        threadId: parentThreadId,
        occurredAt: now,
        payload: { ...originalNode, id: taskId, status: "running" },
      });
      assert.equal(originalItem.type, "subagent");
      if (originalItem.type !== "subagent") return;
      yield* apply({
        type: "turn-item.updated",
        threadId: parentThreadId,
        occurredAt: now,
        payload: {
          ...originalItem,
          id: itemId,
          nodeId: taskId,
          subagentId: taskId,
          childThreadId: followupChildThreadId,
          status: "running",
        },
      });
      // Fork: the delegate stamps the original task; a follow-up turn's snapshot does not carry it.
      const { delegatedTaskId: _originalTask, ...runAtStart } = child.runs[0]!;
      const childRunStatus =
        childState === "running" || childState === "queued" || childState === "waiting"
          ? childState
          : childState === "bound"
            ? "running"
            : "completed";
      yield* apply({
        type: "run.updated",
        threadId: childThreadId,
        occurredAt: now,
        payload: { ...runAtStart, status: "running", delegatedTaskId: taskId },
      });
      assert.equal(
        (yield* orchestrator.getThreadProjection(childThreadId)).runs[0]?.delegatedTaskId,
        taskId,
      );
      // A terminal write based on the attempt's start snapshot loses a later steer binding.
      yield* apply({
        type: "run.updated",
        threadId: childThreadId,
        occurredAt: now,
        payload: {
          ...runAtStart,
          status: childRunStatus,
          completedAt: childRunStatus === "completed" ? now : null,
          ...(childState === "correlated" || childState === "bound"
            ? { delegatedTaskId: taskId }
            : {}),
        },
      });
      // Run updates keep the binding, so only the stored row can lose it.
      if (childState !== "correlated" && childState !== "bound")
        yield* sql`UPDATE orchestration_v2_projection_runs
          SET payload_json = json_remove(payload_json, '$.delegatedTaskId')
          WHERE run_id = ${runAtStart.id}`;
      assert.equal(
        (yield* orchestrator.getThreadProjection(childThreadId)).runs[0]?.delegatedTaskId,
        childState === "correlated" || childState === "bound" ? taskId : undefined,
      );
      if (childState === "provider-active" || childState === "roster") {
        yield* apply({
          type: "provider-thread.updated",
          threadId: childThreadId,
          occurredAt: now,
          payload: {
            ...child.providerThreads[0]!,
            status: childState === "provider-active" ? "active" : "idle",
            pendingBackgroundTasks:
              childState === "roster" ? [{ taskId: "background-task", kind: "command" }] : [],
          },
        });
      }
      if (childState === "background") {
        yield* apply({
          type: "turn-item.updated",
          threadId: childThreadId,
          occurredAt: now,
          payload: {
            ...originalItem,
            id: TurnItemId.make("item:child-background"),
            threadId: childThreadId,
            runId: runAtStart.id,
            nodeId: runAtStart.rootNodeId,
            type: "command_execution",
            status: "running",
            input: "test background work",
          },
        });
      }
      if (childState === "question") {
        yield* apply({
          type: "runtime-request.updated",
          threadId: childThreadId,
          occurredAt: now,
          payload: {
            id: RuntimeRequestId.make("request:child-question"),
            nodeId: runAtStart.rootNodeId!,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: now,
            resolvedAt: null,
          },
        });
      }
      if (childState === "restart") {
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        yield* outbox.enqueue([
          {
            id: `effect:restart-continuation:${runAtStart.id}`,
            commandId: CommandId.make("command:child-restart"),
            threadId: childThreadId,
            request: { type: "provider-runtime.continue", sourceRunId: runAtStart.id },
          },
        ]);
      }
      yield* apply({
        type: "run.updated",
        threadId: parentThreadId,
        occurredAt: now,
        payload: { ...parent.runs[0]!, status: "completed", completedAt: now },
      });
      if (type === "run.interrupt") {
        const run = parent.runs[0]!;
        yield* apply({
          type: "provider-turn.updated",
          threadId: parentThreadId,
          occurredAt: now,
          payload: {
            id: ProviderTurnId.make("provider-turn:orphan-parent"),
            providerThreadId: run.providerThreadId!,
            nodeId: run.rootNodeId!,
            runAttemptId: run.activeAttemptId!,
            nativeTurnRef: null,
            ordinal: 1,
            status: "completed",
            startedAt: now,
            completedAt: now,
          },
        });
        yield* apply({
          type: "run-attempt.updated",
          threadId: parentThreadId,
          occurredAt: now,
          payload: { ...parent.attempts[0]!, status: "completed", completedAt: now },
        });
        yield* apply({
          type: "node.updated",
          threadId: parentThreadId,
          occurredAt: now,
          payload: {
            ...parent.nodes.find((node) => node.id === run.rootNodeId)!,
            status: "completed",
            completedAt: now,
          },
        });
      }
      if (childState === "archived") {
        yield* apply({
          type: "thread.archived",
          threadId: childThreadId,
          occurredAt: now,
          payload: { ...child.thread, archivedAt: now },
        });
      }
      const childBeforeStop = yield* orchestrator.getThreadProjection(childThreadId);
      assert.lengthOf(
        ((yield* orchestrator.getThreadShell(parentThreadId))?.pendingBackgroundTasks ?? []).filter(
          (task) => task.kind === "subagent",
        ),
        1,
      );
      const stop = {
        commandId: CommandId.make(`stop-orphan:${childState}`),
        threadId: parentThreadId,
      };
      const parentBeforeStop = yield* orchestrator.getThreadProjection(parentThreadId);
      yield* TestClock.adjust("1 day");
      yield* orchestrator.dispatch(
        type === "run.interrupt"
          ? { ...stop, type, runId: parent.runs.at(-1)!.id, holdQueue: true }
          : type === "subagent.stop"
            ? { ...stop, type, runId: original.runId!, subagentId: taskId }
            : { ...stop, type },
      );
      const after = yield* orchestrator.getThreadProjection(parentThreadId);
      // Stopping a task nothing is running is not activity on the thread.
      if (type === "subagent.stop") {
        assert.deepEqual(after.thread.updatedAt, parentBeforeStop.thread.updatedAt);
        assert.deepEqual(
          (yield* orchestrator.getThreadShell(parentThreadId))?.updatedAt,
          parentBeforeStop.thread.updatedAt,
        );
      }
      // The Lineage stop of one subagent leaves the parent's watches alone.
      assert.lengthOf(
        (after.thread.pullRequests ?? []).filter((link) => link.watch !== undefined),
        type === "subagent.stop" ? 1 : 0,
      );
      // A task with a bound run, live or ended, keeps its settlement path.
      const expected =
        childState === "bound" || childState === "correlated"
          ? "running"
          : type === "subagent.stop" || childState === "idle" || childState === "archived"
            ? "cancelled"
            : "running";
      assert.equal(after.subagents.find((task) => task.id === taskId)?.status, expected);
      assert.equal(after.nodes.find((node) => node.id === taskId)?.status, expected);
      assert.equal(after.turnItems.find((item) => item.id === itemId)?.status, expected);
      // Fork: Stop parks a live task's completion until resume instead of disposing it.
      assert.equal(
        after.subagents.find((task) => task.id === taskId)?.completionDelivery?.state,
        expected === "running" ? undefined : "disposed",
      );
      assert.equal(
        after.subagents.find((task) => task.id === original.id)?.result,
        "Original result",
      );
      assert.deepEqual(yield* orchestrator.getThreadProjection(childThreadId), childBeforeStop);
      if (expected === "cancelled") {
        assert.lengthOf(
          (
            (yield* orchestrator.getThreadShell(parentThreadId))?.pendingBackgroundTasks ?? []
          ).filter((task) => task.kind === "subagent"),
          0,
        );
        yield* orchestrator.recoverDelegatedTasks;
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make(`stop-orphan-again:${childState}`),
          threadId: parentThreadId,
        });
        const repeated = yield* orchestrator.getThreadProjection(parentThreadId);
        assert.equal(repeated.subagents.find((task) => task.id === taskId)?.status, "cancelled");
        assert.deepEqual(repeated.messages, after.messages);
        assert.deepEqual(repeated.contextTransfers, after.contextTransfers);
        if (type === "subagent.stop") {
          // A client that missed the cancel, such as one resumed from an older cache, still
          // shows the task as running. Its Stop gets the ended task back.
          const eventStore = yield* EventStore.EventStoreV2;
          const afterSequence = yield* eventStore.latestSequence({ threadId: parentThreadId });
          yield* orchestrator.dispatch({
            ...stop,
            commandId: CommandId.make(`stop-orphan-stale-client:${childState}`),
            type,
            runId: original.runId!,
            subagentId: taskId,
          });
          const resent = yield* eventStore
            .read({ threadId: parentThreadId, afterSequence })
            .pipe(Stream.runCollect);
          assert.deepEqual(
            resent.flatMap(({ event }) =>
              event.type === "subagent.updated" ? [event.payload.status] : [],
            ),
            ["cancelled"],
          );
        }
      }
      // The client follows the task's Stop with one on its child. A child that already
      // finished keeps its place in recency order and still records that Stop reached it.
      if (type === "subagent.stop" && childState === "idle") {
        yield* orchestrator.dispatch({
          type: "thread.settle",
          commandId: CommandId.make("settle-orphan-child"),
          threadId: childThreadId,
        });
        const settledChild = yield* orchestrator.getThreadProjection(childThreadId);
        assert.isNotNull(settledChild.thread.settledAt);
        const eventStore = yield* EventStore.EventStoreV2;
        const afterSequence = yield* eventStore.latestSequence({ threadId: childThreadId });
        yield* TestClock.adjust("1 day");
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop-orphan-child"),
          threadId: childThreadId,
        });
        const written = yield* eventStore
          .read({ threadId: childThreadId, afterSequence })
          .pipe(Stream.runCollect);
        // Fork: Stop also records the child's retirement in its metadata.
        assert.deepEqual(
          written
            .filter(({ event }) => event.type !== "thread.metadata-updated")
            .map(({ event }) => [
              event.type,
              event.type === "turn-item.updated" ? event.payload.type : null,
            ]),
          [["turn-item.updated", "run_interrupt_request"]],
        );
        const stoppedChild = yield* orchestrator.getThreadProjection(childThreadId);
        assert.deepEqual(stoppedChild.thread.settledAt, settledChild.thread.settledAt);
        assert.deepEqual(stoppedChild.thread.updatedAt, settledChild.thread.updatedAt);
        assert.deepEqual(
          (yield* orchestrator.getThreadShell(childThreadId))?.updatedAt,
          settledChild.thread.updatedAt,
        );
      }
    }).pipe(Effect.provide(layerTest)),
);

it.effect("Stop still stops the thread when a delegated child cannot be read", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sql = yield* SqlClient.SqlClient;
    const parentThreadId = ThreadId.make("thread:unreadable-child-parent");
    yield* createWatchingThread(parentThreadId, 1);
    yield* send(parentThreadId, "parent", "start_immediately");
    const childThreadId = yield* delegate(parentThreadId, "unreadable child");
    yield* sql`
      UPDATE orchestration_v2_projection_runs
      SET payload_json = '{"obsolete":true}'
      WHERE thread_id = ${childThreadId}
    `;
    yield* orchestrator.dispatch({
      type: "run.interrupt",
      commandId: CommandId.make("stop:unreadable-child"),
      threadId: parentThreadId,
      runId: (yield* orchestrator.getThreadProjection(parentThreadId)).runs.at(-1)!.id,
      holdQueue: true,
    });
    assert.deepEqual(yield* threadState(parentThreadId), { runs: ["interrupted"], watched: [] });
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["run.interrupt", "thread.stop"] as const)(
  "%s Stop ends watches, holds queues, and stops the delegated tasks under the thread",
  (type) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const sql = yield* SqlClient.SqlClient;
      const parentThreadId = ThreadId.make("thread:stop-parent");
      yield* createWatchingThread(parentThreadId, 1);
      yield* send(parentThreadId, "first", "start_immediately");
      const childThreadId = yield* delegate(parentThreadId, "child task");
      assert.isTrue(Exit.isFailure(yield* Effect.exit(watch(childThreadId, 2))));
      const grandchildThreadId = yield* delegate(childThreadId, "grandchild task");
      yield* send(childThreadId, "child follow-up", "queue_after_active");

      const now = yield* DateTime.now;
      const firstRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
      yield* projections.apply({
        id: EventId.make("event:stop-parent:first-run-completed"),
        type: "run.updated",
        threadId: parentThreadId,
        runId: firstRun.id,
        occurredAt: now,
        payload: { ...firstRun, status: "completed", completedAt: now },
      });
      yield* send(parentThreadId, "second", "start_immediately");
      const secondRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs.at(-1)!;

      const stopCommandId = CommandId.make("stop-parent");
      yield* orchestrator.dispatch(
        type === "thread.stop"
          ? { type, commandId: stopCommandId, threadId: parentThreadId }
          : {
              type,
              commandId: stopCommandId,
              threadId: parentThreadId,
              runId: secondRun.id,
              holdQueue: true,
            },
      );

      assert.deepEqual(yield* threadState(parentThreadId), {
        runs: ["completed", "interrupted"],
        watched: [],
      });
      const parent = yield* orchestrator.getThreadProjection(parentThreadId);
      // Durable Stop parks results; it no longer disposes the child's mailbox ownership.
      assert.isUndefined(parent.subagents[0]?.completionDelivery);
      const effects = yield* sql<{ readonly effect_type: string }>`
      SELECT effect_type FROM orchestration_v2_effect_outbox WHERE command_id = ${stopCommandId}
    `;
      assert.include(
        effects.map((row) => row.effect_type),
        "delegated-tasks.stop",
      );

      yield* threads.stopDelegatedTasks({ threadId: parentThreadId, commandId: stopCommandId });
      assert.deepEqual(yield* threadState(childThreadId), {
        runs: ["interrupted", "queued:held"],
        watched: [],
      });
      assert.deepEqual((yield* threadState(grandchildThreadId)).runs, ["interrupted"]);

      yield* threads.stopDelegatedTasks({ threadId: parentThreadId, commandId: stopCommandId });
      assert.deepEqual((yield* threadState(childThreadId)).runs, ["interrupted", "queued:held"]);
      // The walk stops each level itself, so the child stops it sends queue no walk of their own.
      const walks = yield* sql<{ readonly command_id: string }>`
      SELECT command_id FROM orchestration_v2_effect_outbox
      WHERE effect_type = 'delegated-tasks.stop'
    `;
      assert.deepEqual(
        walks.map((row) => row.command_id),
        [stopCommandId],
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "stopDelegatedTasks skips idle completed children while still stopping active follow-ups and grandchildren",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const parentThreadId = ThreadId.make("thread:stop-skip-idle-parent");
      yield* createWatchingThread(parentThreadId, 30);
      yield* send(parentThreadId, "parent", "start_immediately");
      const idleChildId = yield* delegate(parentThreadId, "idle completed child");
      const intermediateChildId = yield* delegate(
        parentThreadId,
        "completed child with active grandchild",
      );
      const activeGrandchildId = yield* delegate(intermediateChildId, "running grandchild");
      const followupChildId = yield* delegate(parentThreadId, "completed child with follow-up");

      const now = yield* DateTime.now;
      const completeThreadRun = (threadId: ThreadId, eventPrefix: string) =>
        Effect.gen(function* () {
          const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
          yield* projections.apply({
            id: EventId.make(`event:${eventPrefix}:run-completed`),
            type: "run.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: { ...run, status: "completed", startedAt: now, completedAt: now },
          });
        });

      yield* completeThreadRun(idleChildId, "stop-skip-idle:leaf");
      yield* completeThreadRun(intermediateChildId, "stop-skip-idle:intermediate");
      yield* completeThreadRun(followupChildId, "stop-skip-idle:followup");

      const parentSubagents = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents;
      for (const task of parentSubagents) {
        yield* projections.apply({
          id: EventId.make(`event:stop-skip-idle:task:${task.id}`),
          type: "subagent.updated",
          threadId: parentThreadId,
          runId: task.runId!,
          nodeId: task.id,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            ...task,
            status: "completed",
            result: "done",
            completedAt: now,
            completionDelivery: { state: "acknowledged", observedByRunId: null },
          },
        });
      }

      // Mark the intermediate child's task for its grandchild completed too, while leaving the
      // grandchild's own run active, so recursion must still inspect descendants.
      const intermediateBefore = yield* orchestrator.getThreadProjection(intermediateChildId);
      const intermediateTask = intermediateBefore.subagents[0]!;
      const intermediateTaskItem = intermediateBefore.turnItems.find(
        (item) => item.type === "subagent" && item.subagentId === intermediateTask.id,
      )!;
      yield* projections.apply({
        id: EventId.make("event:stop-skip-idle:grandchild-task"),
        type: "subagent.updated",
        threadId: intermediateChildId,
        runId: intermediateTask.runId!,
        nodeId: intermediateTask.id,
        providerInstanceId: instanceId,
        occurredAt: now,
        payload: {
          ...intermediateTask,
          status: "completed",
          result: "done",
          completedAt: now,
          completionDelivery: { state: "acknowledged", observedByRunId: null },
        },
      });
      yield* projections.apply({
        id: EventId.make("event:stop-skip-idle:grandchild-task-item"),
        type: "turn-item.updated",
        threadId: intermediateChildId,
        runId: intermediateTask.runId!,
        nodeId: intermediateTask.id,
        providerInstanceId: instanceId,
        occurredAt: now,
        payload: { ...intermediateTaskItem, status: "completed", completedAt: now, updatedAt: now },
      });

      // Start a new follow-up turn directly on the third child after its original task completed.
      yield* send(followupChildId, "follow-up work", "start_immediately");

      // Fork: a propagated child stop acts only under its ancestor's durable Stop.
      const stopCommandId = CommandId.make("stop-skip-idle");
      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: stopCommandId,
        threadId: parentThreadId,
      });
      yield* threads.stopDelegatedTasks({ threadId: parentThreadId, commandId: stopCommandId });

      const idleProjection = yield* orchestrator.getThreadProjection(idleChildId);
      assert.isEmpty(
        idleProjection.turnItems.filter((item) => item.type === "run_interrupt_request"),
      );
      assert.isFalse((yield* projections.getThreadShell(idleChildId))?.latestRunStopRequested);

      const intermediateProjection = yield* orchestrator.getThreadProjection(intermediateChildId);
      assert.isEmpty(
        intermediateProjection.turnItems.filter((item) => item.type === "run_interrupt_request"),
      );
      // Fork: idle children still take the ancestor's retirement, so a later automatic
      // admission into them is refused (childThreads/retirement.ts).
      for (const childId of [idleChildId, intermediateChildId]) {
        const child = yield* orchestrator.getThreadProjection(childId);
        assert.equal(child.thread.forkRetirement?.token, stopCommandId);
        assert.deepEqual(
          child.runs.map((run) => run.status),
          ["completed"],
        );
      }
      assert.deepEqual((yield* threadState(activeGrandchildId)).runs, ["interrupted"]);
      assert.deepEqual((yield* threadState(followupChildId)).runs, ["completed", "interrupted"]);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("a repeated Stop that changes nothing still stops the delegated tasks", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sql = yield* SqlClient.SqlClient;
    const parentThreadId = ThreadId.make("thread:stop-again");
    yield* createWatchingThread(parentThreadId, 1);
    yield* send(parentThreadId, "first", "start_immediately");
    yield* delegate(parentThreadId, "stop-again child");
    const now = yield* DateTime.now;
    const run = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
    yield* projections.apply({
      id: EventId.make("event:stop-again:run-completed"),
      type: "run.updated",
      threadId: parentThreadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...run, status: "completed", completedAt: now },
    });
    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("stop-again:first"),
      threadId: parentThreadId,
    });

    // The first Stop already disposed the delivery and ended the watch, like Stop on a thread an
    // older server stopped without stopping its children. Fork: each Stop still records a fresh
    // retirement token so descendants resumed from the earlier one stop again.
    const again = yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("stop-again:second"),
      threadId: parentThreadId,
    });
    assert.deepEqual(
      again.storedEvents.map(({ event }) =>
        event.type === "thread.metadata-updated"
          ? String(event.payload.forkRetirement?.token)
          : event.type,
      ),
      ["stop-again:second"],
    );
    const walks = yield* sql<{ readonly command_id: string }>`
      SELECT command_id FROM orchestration_v2_effect_outbox
      WHERE effect_type = 'delegated-tasks.stop'
    `;
    assert.deepEqual(
      walks.map((row) => row.command_id),
      ["stop-again:first", "stop-again:second"],
    );
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["thread.stop", "run.interrupt"] as const)(
  "%s cancels buffered wakes and preserves durable queued messages",
  (type) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = ThreadId.make(`thread:stop-buffered:${type}`);
      yield* createWatchingThread(threadId, 5);
      yield* send(threadId, "active", "start_immediately");
      yield* send(threadId, "user follow-up", "queue_after_active");
      for (const creationSource of ["provider", "server"] as const) {
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`notification:${type}:${creationSource}`),
          threadId,
          messageId: MessageId.make(`notification:${type}:${creationSource}`),
          text: "Background activity updated",
          attachments: [],
          createdBy: "agent",
          creationSource,
          notification: {
            source: { kind: "background_task" },
            outcome: "updated",
            summary: "Background activity updated",
          },
          dispatchMode: { type: "queue_after_active" },
        });
      }
      const before = yield* orchestrator.getThreadProjection(threadId);
      const buffered = before.runs.find((run) =>
        before.messages.some(
          (message) => message.id === run.userMessageId && message.creationSource === "provider",
        ),
      )!;
      const stop = { commandId: CommandId.make(`stop:${type}`), threadId };
      yield* orchestrator.dispatch(
        type === "run.interrupt"
          ? { ...stop, type, runId: before.runs[0]!.id, holdQueue: true }
          : { ...stop, type },
      );
      const stopped = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(stopped.runs.find((run) => run.id === buffered.id)?.status, "cancelled");
      assert.equal(
        stopped.attempts.find((attempt) => attempt.runId === buffered.id)?.status,
        "cancelled",
      );
      assert.equal(
        stopped.nodes.find((node) => node.id === buffered.rootNodeId)?.status,
        "cancelled",
      );
      assert.deepEqual(
        stopped.runs.filter((run) => run.status === "queued").map((run) => run.queueHeld),
        [true, true],
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect("a message the user sends after Stop releases the held queue; an agent's does not", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:stop-release");
    const agentSend = (text: string) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`agent-send:${text}`),
        threadId,
        messageId: MessageId.make(`message:${threadId}:${text}`),
        text,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "mcp",
      });
    yield* createWatchingThread(threadId, 6);
    yield* send(threadId, "active", "start_immediately");
    yield* send(threadId, "queued before the stop", "queue_after_active");
    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("stop-release"),
      threadId,
    });
    assert.deepEqual((yield* threadState(threadId)).runs, ["interrupted", "queued:held"]);

    // An agent's message starts on the idle thread, but the hold is the user's.
    yield* agentSend("agent nudge");
    assert.deepEqual((yield* threadState(threadId)).runs, [
      "interrupted",
      "queued:held",
      "starting",
    ]);
    const nudge = (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)!;
    const now = yield* DateTime.now;
    yield* projections.apply({
      id: EventId.make("event:stop-release:nudge-completed"),
      type: "run.updated",
      threadId,
      runId: nudge.id,
      occurredAt: now,
      payload: { ...nudge, status: "completed", completedAt: now },
    });

    // A scheduled task the user created is not the user coming back.
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("scheduled-send"),
      threadId,
      messageId: MessageId.make(`message:${threadId}:scheduled`),
      text: "Nightly check",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
      scheduledTaskId: ScheduledTaskId.make("scheduled:nightly"),
    });
    const scheduled = (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)!;
    assert.deepEqual((yield* threadState(threadId)).runs, [
      "interrupted",
      "queued:held",
      "completed",
      "starting",
    ]);
    yield* projections.apply({
      id: EventId.make("event:stop-release:scheduled-completed"),
      type: "run.updated",
      threadId,
      runId: scheduled.id,
      occurredAt: now,
      payload: { ...scheduled, status: "completed", completedAt: now },
    });

    // The user is back: the held message follows their run, and a wake that
    // queues behind it is not held by the old Stop.
    yield* send(threadId, "back", "start_immediately");
    yield* agentSend("task finished");
    assert.deepEqual((yield* threadState(threadId)).runs, [
      "interrupted",
      "queued",
      "completed",
      "completed",
      "starting",
      "queued",
    ]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "an agent's auto send queues behind a run that is still stopping instead of steering it",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const threadId = ThreadId.make("thread:stop-mcp-send");
      yield* createWatchingThread(threadId, 6);
      yield* send(threadId, "active", "start_immediately");
      const initial = yield* orchestrator.getThreadProjection(threadId);
      const run = initial.runs[0]!;
      const providerSessionId = ProviderSessionId.make("session:stop-mcp-send");
      const now = yield* DateTime.now;
      yield* projections.apply({
        id: EventId.make("event:stop-mcp-send:session"),
        type: "provider-session.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: providerSessionId,
          driver: adapter.driver,
          providerInstanceId: instanceId,
          status: "ready",
          cwd: "/repo",
          model: modelSelection.model,
          capabilities: CodexProviderCapabilities,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
      });
      yield* projections.apply({
        id: EventId.make("event:stop-mcp-send:provider-thread"),
        type: "provider-thread.updated",
        threadId,
        occurredAt: now,
        payload: { ...initial.providerThreads[0]!, providerSessionId },
      });
      yield* projections.apply({
        id: EventId.make("event:stop-mcp-send:running"),
        type: "run.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: { ...run, status: "running", startedAt: now },
      });
      yield* projections.apply({
        id: EventId.make("event:stop-mcp-send:turn"),
        type: "provider-turn.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: ProviderTurnId.make("provider-turn:stop-mcp-send"),
          providerThreadId: run.providerThreadId!,
          nodeId: run.rootNodeId!,
          runAttemptId: run.activeAttemptId!,
          nativeTurnRef: null,
          ordinal: 1,
          status: "running",
          startedAt: now,
          completedAt: null,
        },
      });
      yield* send(threadId, "queued before the stop", "queue_after_active");
      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("stop-mcp-send"),
        threadId,
      });
      assert.deepEqual((yield* threadState(threadId)).runs, ["running", "queued:held"]);

      const result = yield* threads.sendToThread({
        projectId: ProjectId.make("project:thread-stop"),
        commandId: CommandId.make("command:stop-mcp-send"),
        threadId,
        messageId: MessageId.make("message:stop-mcp-send"),
        text: "Follow up after Stop",
        attachments: [],
        mode: "auto",
        createdBy: "agent",
        creationSource: "mcp",
      });
      assert.equal(result.delivery, "queued");
      assert.deepEqual((yield* threadState(threadId)).runs, [
        "running",
        "queued:held",
        "queued:held",
      ]);
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "thread.stop ends an idle thread's watches and accepts a thread with nothing to stop",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = ThreadId.make("thread:stop-idle");
      yield* createWatchingThread(threadId, 3);

      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("stop-idle"),
        threadId,
      });
      assert.deepEqual(yield* threadState(threadId), { runs: [], watched: [] });

      const again = yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("stop-idle-again"),
        threadId,
      });
      assert.isTrue(
        again.storedEvents.some(
          (stored) =>
            stored.event.type === "thread.metadata-updated" &&
            stored.event.payload.forkRetirement?.token === CommandId.make("stop-idle-again"),
        ),
      );
      assert.deepEqual(yield* threadState(threadId), { runs: [], watched: [] });
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each([false, true])(
  "a completed watch records whether it ended through Stop (%s)",
  (stopped) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make(`thread:watch-completion:${stopped}`);
      yield* createWatchingThread(threadId, 7);
      yield* send(threadId, "watch", "start_immediately");
      const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
      const now = yield* DateTime.now;
      const completedRun = {
        ...run,
        providerThreadId: run.providerThreadId ?? ProviderThreadId.make("provider-thread:watch"),
        status: "completed" as const,
        startedAt: now,
        completedAt: now,
      };
      yield* projections.apply({
        id: EventId.make("event:watch-completed"),
        type: "run.updated",
        threadId,
        occurredAt: now,
        payload: completedRun,
      });
      assert.isFalse((yield* projections.getThreadShell(threadId))?.latestRunStopRequested);

      yield* orchestrator.dispatch(
        stopped
          ? { type: "thread.stop", commandId: CommandId.make("stop-watch"), threadId }
          : {
              type: "thread.pull-request.watch",
              commandId: CommandId.make("finish-watch"),
              threadId,
              ...pullRequest(7),
              watching: false,
            },
      );
      const shell = yield* projections.getThreadShell(threadId);
      const snapshot = (yield* projections.getShellSnapshot()).threads.find(
        (thread) => thread.id === threadId,
      );
      const memoryShell = ProjectionStore.threadShellFromProjection(
        yield* orchestrator.getThreadProjection(threadId),
      );
      for (const result of [shell, snapshot, memoryShell]) {
        assert.equal(result?.status, "completed");
        assert.isEmpty(result?.pendingBackgroundTasks ?? []);
        assert.equal(result?.latestRunStopRequested, stopped);
      }

      yield* send(threadId, "next", "start_immediately");
      assert.isFalse((yield* projections.getThreadShell(threadId))?.latestRunStopRequested);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("a run Stop reached cannot delegate or start a watch, even after it ends", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:stop-barrier");
    yield* createWatchingThread(threadId, 4);
    yield* send(threadId, "work", "start_immediately");
    const now = yield* DateTime.now;
    const run = { ...(yield* orchestrator.getThreadProjection(threadId)).runs[0]!, startedAt: now };
    yield* projections.apply({
      id: EventId.make("event:stop-barrier:running"),
      type: "run.updated",
      threadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...run, status: "running" },
    });
    yield* send(threadId, "queued", "queue_after_active");
    const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)!;
    yield* orchestrator.dispatch({
      type: "queued-run.cancel",
      commandId: CommandId.make("cancel-queued"),
      threadId,
      runId: queued.id,
    });
    yield* projections.apply({
      id: EventId.make("event:stop-barrier:interrupt-request"),
      type: "turn-item.updated",
      threadId,
      runId: run.id,
      occurredAt: now,
      payload: {
        id: TurnItemId.make("turn-item:stop-barrier:interrupt-request"),
        threadId,
        runId: run.id,
        nodeId: run.rootNodeId!,
        providerThreadId: run.providerThreadId!,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1_000,
        status: "completed",
        title: "Interrupt requested",
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        type: "run_interrupt_request",
        message: "Stop",
      },
    });

    assert.isTrue(Exit.isFailure(yield* Effect.exit(delegate(threadId, "late task"))));
    assert.isTrue(Exit.isFailure(yield* Effect.exit(watch(threadId, 5))));

    yield* projections.apply({
      id: EventId.make("event:stop-barrier:interrupted"),
      type: "run.updated",
      threadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...run, status: "interrupted", completedAt: now },
    });
    assert.isTrue(Exit.isFailure(yield* Effect.exit(watch(threadId, 5))));
    assert.deepEqual(yield* threadState(threadId), {
      runs: ["interrupted", "cancelled"],
      watched: [4],
    });

    for (const watching of [false, true]) {
      yield* orchestrator.dispatch({
        type: "thread.pull-request.watch",
        commandId: CommandId.make(`manual-watch:${watching}`),
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        threadId,
        ...pullRequest(4),
        watching,
      });
    }
    assert.deepEqual((yield* threadState(threadId)).watched, [4]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("thread.stop keeps a restart continuation of the stopped run from starting", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sql = yield* SqlClient.SqlClient;
    const threadId = ThreadId.make("thread:stop-restart");
    yield* createWatchingThread(threadId, 8);
    yield* send(threadId, "work", "start_immediately");
    const now = yield* DateTime.now;
    const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
    yield* projections.apply({
      id: EventId.make("event:stop-restart:cancelled"),
      type: "run.updated",
      threadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...run, status: "cancelled", startedAt: null, completedAt: now },
    });
    const at = DateTime.formatIso(now);
    yield* sql`
      INSERT INTO orchestration_v2_effect_outbox (
        effect_id, command_id, thread_id, effect_type, payload_json, status,
        attempt_count, available_at, created_at, updated_at
      ) VALUES (
        ${`effect:restart-continuation:${run.id}`}, 'command:restart', ${threadId},
        'provider-runtime.continue',
        ${encodeEffectRequest({ type: "provider-runtime.continue", sourceRunId: run.id })},
        'pending', 0, ${at}, ${at}, ${at}
      )
    `;

    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("stop-restart"),
      threadId,
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("restart-continuation"),
      threadId,
      messageId: MessageId.make("message:restart-continuation"),
      text: "Continue.",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "server",
      restartContinuationOfRunId: run.id,
    });
    assert.deepEqual(yield* threadState(threadId), { runs: ["cancelled"], watched: [] });
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each([
  { ending: "interrupted", question: "resolved" },
  { ending: "completed", question: "pending" },
] as const)(
  "a $ending delegated task leaves its async question $question",
  ({ ending, question }) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const parentThreadId = ThreadId.make(`thread:stop-question-parent:${ending}`);
      yield* createWatchingThread(parentThreadId, 20);
      yield* send(parentThreadId, "first", "start_immediately");
      const childThreadId = yield* delegate(parentThreadId, `question task ${ending}`);
      const childRun = (yield* orchestrator.getThreadProjection(childThreadId)).runs[0]!;
      assert.equal(
        (yield* orchestrator.getThreadProjection(childThreadId)).nodes.find(
          (node) => node.id === childRun.rootNodeId,
        )?.runId,
        childRun.id,
      );
      const now = yield* DateTime.now;
      yield* projections.apply({
        id: EventId.make("event:stop-question:request"),
        type: "runtime-request.updated",
        threadId: childThreadId,
        runId: childRun.id,
        occurredAt: now,
        payload: {
          id: RuntimeRequestId.make("request:stop-question"),
          nodeId: childRun.rootNodeId!,
          providerTurnId: null,
          nativeRequestRef: null,
          kind: "user_input",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: now,
          resolvedAt: null,
        },
      });
      const request = Effect.map(
        orchestrator.getThreadProjection(childThreadId),
        (projection) => projection.runtimeRequests[0],
      );

      yield* orchestrator.recoverDelegatedTask(childThreadId, { sourceRunId: childRun.id });
      assert.equal((yield* request)?.status, "pending");
      if (ending === "interrupted") {
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop-question-child"),
          threadId: childThreadId,
        });
      } else {
        yield* projections.apply({
          id: EventId.make(`event:stop-question:${ending}`),
          type: "run.updated",
          threadId: childThreadId,
          runId: childRun.id,
          occurredAt: now,
          payload: { ...childRun, status: ending, startedAt: now, completedAt: now },
        });
      }
      yield* orchestrator.recoverDelegatedTask(childThreadId, { sourceRunId: childRun.id });
      assert.equal((yield* request)?.status, question);
      assert.equal((yield* request)?.decision, question === "resolved" ? "cancel" : undefined);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("thread.stop marks a turn it cannot interrupt so a late agent watch is refused", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:stop-lost-session");
    yield* createWatchingThread(threadId, 11);
    yield* send(threadId, "work", "start_immediately");
    const now = yield* DateTime.now;
    const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
    yield* projections.apply({
      id: EventId.make("event:stop-lost-session:running"),
      type: "run.updated",
      threadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...run, status: "running", startedAt: now },
    });
    yield* projections.apply({
      id: EventId.make("event:stop-lost-session:turn"),
      type: "provider-turn.updated",
      threadId,
      occurredAt: now,
      payload: {
        id: ProviderTurnId.make("provider-turn:stop-lost-session"),
        providerThreadId: run.providerThreadId!,
        nodeId: run.rootNodeId!,
        runAttemptId: run.activeAttemptId!,
        nativeTurnRef: null,
        ordinal: 1,
        status: "running",
        startedAt: now,
        completedAt: null,
      },
    });

    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("stop-lost-session"),
      threadId,
    });
    assert.isTrue(Exit.isFailure(yield* Effect.exit(watch(threadId, 12))));
    assert.deepEqual(yield* threadState(threadId), { runs: ["running"], watched: [] });
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["missing session", "completed", "failed", "cancelled"] as const)(
  "a native child Stop only settles a confirmed %s outcome and preserves its owner and sibling",
  (providerState) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const threadId = ThreadId.make("thread:native-child-stop");
      yield* createWatchingThread(threadId, 20);
      yield* send(threadId, "owner", "start_immediately");
      yield* delegate(threadId, "native-child-fixture");
      const before = yield* orchestrator.getThreadProjection(threadId);
      const run = before.runs[0]!;
      const now = yield* DateTime.now;
      const subagent = {
        ...before.subagents[0]!,
        origin: "provider_native" as const,
        driver: CLAUDE_PROVIDER,
        providerInstanceId: ProviderInstanceId.make("claudeAgent"),
        nativeTaskRef: {
          driver: CLAUDE_PROVIDER,
          nativeId: "claude-task",
          strength: "strong" as const,
        },
        status: "running" as const,
        startedAt: now,
      };
      yield* projections.apply({
        id: EventId.make("event:native-child-stop:agent"),
        type: "subagent.updated",
        threadId,
        runId: run.id,
        nodeId: subagent.id,
        occurredAt: now,
        payload: subagent,
      });
      const sibling = {
        ...subagent,
        id: NodeId.make("node:native-stop-sibling"),
        childThreadId: null,
      };
      yield* projections.apply({
        id: EventId.make("event:native-child-stop:sibling"),
        type: "subagent.updated",
        threadId,
        runId: run.id,
        nodeId: sibling.id,
        occurredAt: now,
        payload: sibling,
      });
      const item = before.turnItems.find(
        (item) => item.type === "subagent" && item.subagentId === subagent.id,
      )!;
      yield* projections.apply({
        id: EventId.make("event:native-child-stop:item"),
        type: "turn-item.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: { ...item, status: "running", completedAt: null },
      });
      const childRoot = {
        ...before.nodes.find((node) => node.id === run.rootNodeId)!,
        id: NodeId.make("node:native-stop-child-root"),
        threadId: subagent.childThreadId!,
        runId: null,
        parentNodeId: null,
        status: "running" as const,
        countsForRun: false,
        completedAt: null,
      };
      yield* projections.apply({
        id: EventId.make("event:native-child-stop:child-root"),
        type: "node.updated",
        threadId: childRoot.threadId,
        nodeId: childRoot.id,
        occurredAt: now,
        payload: childRoot,
      });
      const childTurnId = ProviderTurnId.make("turn:native-stop-child");
      yield* projections.apply({
        id: EventId.make("event:native-child-stop:child-turn"),
        type: "provider-turn.updated",
        threadId: childRoot.threadId,
        nodeId: childRoot.id,
        occurredAt: now,
        payload: {
          id: childTurnId,
          providerThreadId: ProviderThreadId.make("provider-thread:native-stop-child"),
          nodeId: childRoot.id,
          runAttemptId: null,
          nativeTurnRef: null,
          ordinal: 1,
          status: "running",
          startedAt: now,
          completedAt: null,
        },
      });
      const providerThread = before.providerThreads.find(
        (thread) => thread.id === run.providerThreadId,
      )!;
      yield* projections.apply({
        id: EventId.make("event:native-child-stop:provider-thread"),
        type: "provider-thread.updated",
        threadId,
        occurredAt: now,
        payload: {
          ...providerThread,
          driver: CLAUDE_PROVIDER,
          providerInstanceId: ProviderInstanceId.make("claudeAgent"),
          providerSessionId: ProviderSessionId.make("session:native-child-stop"),
        },
      });
      const providerTurnId = ProviderTurnId.make("turn:native-child-stop");
      yield* projections.apply({
        id: EventId.make("event:native-child-stop:provider-turn"),
        type: "provider-turn.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: providerTurnId,
          providerThreadId: providerThread.id,
          nodeId: run.rootNodeId!,
          runAttemptId: run.activeAttemptId!,
          nativeTurnRef: null,
          ordinal: 1,
          status: "completed",
          startedAt: now,
          completedAt: now,
        },
      });
      yield* projections.apply({
        id: EventId.make("event:native-child-stop:owner-completed"),
        type: "run.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: { ...run, status: "completed", startedAt: now, completedAt: now },
      });
      yield* send(threadId, "queued", "queue_after_active");
      const stateBefore = yield* threadState(threadId);
      const eventStore = yield* EventStore.EventStoreV2;
      const afterSequence = yield* eventStore.latestSequence({ threadId });
      const confirmedStatus =
        providerState === "completed" || providerState === "failed" || providerState === "cancelled"
          ? providerState
          : null;
      const confirmedOutcome =
        confirmedStatus === null
          ? undefined
          : { status: confirmedStatus, completedAt: now, result: "Actual provider outcome" };
      const commandId = CommandId.make("stop-native-child");
      yield* orchestrator.dispatch({
        type: "subagent.stop",
        commandId,
        threadId,
        runId: run.id,
        subagentId: subagent.id,
      });
      assert.deepEqual(yield* threadState(threadId), stateBefore);
      const effects = yield* sql<{ payload_json: string }>`
      SELECT payload_json FROM orchestration_v2_effect_outbox WHERE command_id = ${commandId}
    `;
      assert.equal(effects.length, 1);
      assert.deepEqual(JSON.parse(effects[0]!.payload_json), {
        type: "provider-turn.interrupt",
        providerSessionId: "session:native-child-stop",
        providerThreadId: providerThread.id,
        providerTurnId,
        subagent: { id: subagent.id, nativeTaskId: "claude-task" },
      });
      assert.equal(
        (yield* orchestrator.getThreadProjection(threadId)).subagents[0]?.status,
        "running",
      );
      const unrelated = yield* Effect.exit(
        orchestrator.dispatch({
          type: "subagent.stop",
          commandId: CommandId.make("stop-unknown-child"),
          threadId,
          runId: run.id,
          subagentId: NodeId.make("unknown-child"),
        }),
      );
      assert.isTrue(Exit.isFailure(unrelated));
      yield* TestClock.adjust("1 second");
      yield* sql`DELETE FROM orchestration_v2_effect_outbox WHERE command_id != ${commandId}`;
      if (providerState === "missing session") {
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        yield* worker.drain();
      } else {
        yield* orchestrator.dispatch({
          type: "thread.background-work.settle",
          commandId: CommandId.make("repair-native-child"),
          threadId,
          providerThreadId: providerThread.id,
          providerTurnId,
          subagent: { id: subagent.id, stoppedAt: now, outcome: confirmedOutcome! },
        });
      }
      const settled = yield* orchestrator.getThreadProjection(threadId);
      const cancelled = settled.subagents.find((task) => task.id === subagent.id)!;
      if (confirmedOutcome === undefined) {
        const events = yield* eventStore.read({ threadId, afterSequence }).pipe(Stream.runCollect);
        assert.isFalse(
          events.some(
            ({ event }) =>
              (event.type === "subagent.updated" ||
                event.type === "node.updated" ||
                event.type === "turn-item.updated") &&
              ["completed", "failed", "cancelled", "interrupted"].includes(event.payload.status),
          ),
        );
        assert.equal(cancelled.status, "running");
        assert.equal(
          (yield* orchestrator.getThreadProjection(childRoot.threadId)).nodes.find(
            (node) => node.id === childRoot.id,
          )?.status,
          "running",
        );
        assert.deepEqual(yield* threadState(threadId), stateBefore);
        return;
      }

      const repaired = yield* eventStore.read({ threadId, afterSequence }).pipe(Stream.runCollect);
      const terminal = repaired.flatMap(({ event }) =>
        (event.type === "subagent.updated" ||
          event.type === "node.updated" ||
          event.type === "turn-item.updated") &&
        event.payload.status === confirmedStatus
          ? [event]
          : [],
      );
      assert.deepEqual(terminal.map((event) => event.type).sort(), [
        "node.updated",
        "subagent.updated",
        "turn-item.updated",
      ]);
      for (const event of terminal) {
        assert.equal(event.nodeId, subagent.id);
        assert.equal(
          DateTime.toEpochMillis(event.payload.completedAt!),
          DateTime.toEpochMillis(confirmedOutcome!.completedAt),
        );
        if (event.type === "subagent.updated" || event.type === "turn-item.updated") {
          assert.isDefined(event.payload.updatedAt);
        }
      }

      assert.equal(cancelled.status, confirmedStatus);
      assert.isNotNull(cancelled.completedAt);
      assert.equal(
        DateTime.toEpochMillis(cancelled.completedAt!),
        DateTime.toEpochMillis(confirmedOutcome!.completedAt),
      );
      assert.equal(cancelled.result, confirmedOutcome!.result);
      assert.equal(
        settled.turnItems.find((candidate) => candidate.id === item.id)?.status,
        confirmedStatus,
      );
      const child = yield* orchestrator.getThreadProjection(childRoot.threadId);
      assert.equal(child.nodes.find((node) => node.id === childRoot.id)?.status, confirmedStatus);
      assert.equal(
        child.providerTurns.find((turn) => turn.id === childTurnId)?.status,
        confirmedStatus,
      );
      assert.isNotNull(child.nodes.find((node) => node.id === childRoot.id)?.completedAt);
      assert.equal(settled.subagents.find((task) => task.id === sibling.id)?.status, "running");
      assert.deepEqual(yield* threadState(threadId), stateBefore);
      yield* TestClock.adjust("1 second");
      const resumedAt = yield* DateTime.now;
      yield* projections.apply({
        id: EventId.make("event:native-child-stop:resume"),
        type: "subagent.updated",
        threadId,
        runId: run.id,
        nodeId: subagent.id,
        occurredAt: resumedAt,
        payload: { ...cancelled, status: "running", startedAt: resumedAt, completedAt: null },
      });
      yield* orchestrator.dispatch({
        type: "thread.background-work.settle",
        commandId: CommandId.make("old-stop-after-resume"),
        threadId,
        providerThreadId: providerThread.id,
        providerTurnId,
        subagent: { id: subagent.id, stoppedAt: now, outcome: confirmedOutcome },
      });
      assert.equal(
        (yield* orchestrator.getThreadProjection(threadId)).subagents.find(
          (task) => task.id === subagent.id,
        )?.status,
        "running",
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect("Force stop succeeds when its target finishes before the interrupt", () =>
  Effect.gen(function* () {
    const preflightFinished = yield* Deferred.make<void>();
    const resumeForceStop = yield* Deferred.make<void>();
    const layerRace = layerTest.pipe(
      Layer.provide(
        Layer.succeed(AgentScope, {
          ...AgentScope.defaultValue(),
          kill: () =>
            Deferred.succeed(preflightFinished, undefined).pipe(
              Effect.andThen(Deferred.await(resumeForceStop)),
              Effect.as(false),
            ),
        }),
      ),
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const threadId = ThreadId.make("thread:force-stop-finished-target");
      yield* createWatchingThread(threadId, 1);
      yield* send(threadId, "finishes during Force stop", "start_immediately");
      const {
        runs: [run],
      } = yield* projections.getThreadRecords(threadId, ["runs"]);
      assert.isDefined(run);

      const stopping = yield* threads
        .forceStopThread({ threadId, runId: run.id })
        .pipe(Effect.forkChild);
      yield* Deferred.await(preflightFinished);
      const now = yield* DateTime.now;
      yield* projections.apply({
        id: EventId.make("event:force-stop-finished-target:completed"),
        type: "run.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: { ...run, status: "completed", startedAt: now, completedAt: now },
      });
      yield* Deferred.succeed(resumeForceStop, undefined);

      assert.equal((yield* Fiber.join(stopping)).outcome, "released");
      assert.equal(
        (yield* orchestrator.getThreadProjection(threadId)).runs[0]?.status,
        "completed",
      );
    }).pipe(Effect.provide(layerRace));
  }),
);

it.effect("an unanswered Stop is flagged until Force stop ends the run with its own reason", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:force-stop");
    yield* createWatchingThread(threadId, 6);
    yield* send(threadId, "work", "start_immediately");
    const now = yield* DateTime.now;
    const started = yield* orchestrator.getThreadProjection(threadId);
    const run = started.runs[0]!;
    const providerThreadId = run.providerThreadId!;
    const providerTurnId = ProviderTurnId.make("provider-turn:force-stop");
    const apply = (event: Omit<OrchestrationV2DomainEvent, "id" | "threadId">) =>
      projections.apply({
        ...event,
        id: EventId.make(`event:force-stop:${event.type}`),
        threadId,
      } as OrchestrationV2DomainEvent);
    const attempt = started.attempts[0]!;
    const attemptId = attempt.id;
    yield* apply({
      type: "run.updated",
      runId: run.id,
      occurredAt: now,
      payload: { ...run, status: "running", startedAt: now, activeAttemptId: attemptId },
    });
    yield* apply({
      type: "run-attempt.updated",
      occurredAt: now,
      payload: { ...attempt, status: "running", startedAt: now },
    });
    yield* apply({
      type: "provider-turn.updated",
      occurredAt: now,
      payload: {
        id: providerTurnId,
        providerThreadId,
        nodeId: run.rootNodeId!,
        runAttemptId: attemptId,
        nativeTurnRef: null,
        ordinal: 1,
        status: "running",
        startedAt: now,
        completedAt: null,
      },
    });
    yield* apply({
      type: "turn-item.updated",
      runId: run.id,
      occurredAt: now,
      payload: {
        id: TurnItemId.make("turn-item:force-stop:interrupt-request"),
        threadId,
        runId: run.id,
        nodeId: run.rootNodeId!,
        providerThreadId,
        providerTurnId,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1_000,
        status: "completed",
        title: "Interrupt requested",
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        type: "run_interrupt_request",
        message: "Stopped by user",
      },
    });
    const target = { threadId, providerThreadId, providerTurnId };
    const request = Effect.map(orchestrator.getThreadProjection(threadId), (projection) =>
      projection.turnItems.find((item) => item.type === "run_interrupt_request"),
    );

    yield* orchestrator.dispatch({
      ...target,
      type: "thread.interrupt.unresponsive",
      commandId: CommandId.make("force-stop:unresponsive"),
    });
    const flagged = yield* request;
    assert.isTrue(
      flagged?.type === "run_interrupt_request" && flagged.unresponsiveAt !== undefined,
    );
    assert.deepEqual((yield* threadState(threadId)).runs, ["running"]);

    yield* orchestrator.dispatch({
      ...target,
      type: "thread.background-work.settle",
      commandId: CommandId.make("force-stop:settle"),
      reason: "Force stopped by user",
    });
    const settled = yield* orchestrator.getThreadProjection(threadId);
    assert.deepEqual(
      settled.runs.map((candidate) => candidate.status),
      ["interrupted"],
    );
    const result = settled.turnItems.find((item) => item.type === "run_interrupt_result");
    assert.equal(
      result?.type === "run_interrupt_result" ? result.message : undefined,
      "Force stopped by user",
    );

    // A provider confirming late changes nothing once the run has ended.
    const late = yield* orchestrator.dispatch({
      ...target,
      type: "thread.interrupt.unresponsive",
      commandId: CommandId.make("force-stop:late-unresponsive"),
    });
    assert.lengthOf(late.storedEvents, 0);
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["Stop", "Force stop"] as const)(
  "%s ends a running run whose provider turn already completed",
  (action) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:stop-completed-turn");
      yield* createWatchingThread(threadId, 7);
      yield* send(threadId, "go", "start_immediately");
      const now = yield* DateTime.now;
      const started = yield* orchestrator.getThreadProjection(threadId);
      const run = started.runs[0]!;
      const attempt = started.attempts[0]!;
      const providerThreadId = run.providerThreadId!;
      const providerTurnId = ProviderTurnId.make("provider-turn:stop-completed-turn");
      const apply = (event: Omit<OrchestrationV2DomainEvent, "id" | "threadId">) =>
        projections.apply({
          ...event,
          id: EventId.make(`event:stop-completed-turn:${event.type}`),
          threadId,
        } as OrchestrationV2DomainEvent);
      yield* apply({
        type: "run.updated",
        runId: run.id,
        occurredAt: now,
        payload: { ...run, status: "running", startedAt: now, activeAttemptId: attempt.id },
      });
      yield* apply({
        type: "run-attempt.updated",
        occurredAt: now,
        payload: { ...attempt, status: "completed", startedAt: now, completedAt: now },
      });
      yield* apply({
        type: "provider-turn.updated",
        occurredAt: now,
        payload: {
          id: providerTurnId,
          providerThreadId,
          nodeId: run.rootNodeId!,
          runAttemptId: attempt.id,
          nativeTurnRef: null,
          ordinal: 1,
          status: "completed",
          startedAt: now,
          completedAt: now,
        },
      });
      // The provider session was already released.
      yield* apply({
        type: "provider-thread.updated",
        occurredAt: now,
        payload: {
          ...started.providerThreads.find((thread) => thread.id === providerThreadId)!,
          providerSessionId: ProviderSessionId.make("session:gone"),
        },
      });
      yield* send(threadId, "follow", "queue_after_active");

      if (action === "Stop") {
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop-completed-turn"),
          threadId,
        });
      } else {
        const threads = yield* ThreadManagementService.ThreadManagementService;
        yield* threads.forceStopThread({ threadId });
      }
      const stopped = yield* orchestrator.getThreadProjection(threadId);
      assert.notEqual(stopped.runs[0]?.status, "running", "the stopped run is still running");
      assert.deepInclude(stopped.attempts[0], { status: "completed", completedAt: now });
      assert.isTrue(
        stopped.turnItems.some((item) => item.type === "run_interrupt_result"),
        "the stopped run has no interrupt result",
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each([
  { followUp: "started its turn", startedBeforeRelease: true },
  { followUp: "was promoted", startedBeforeRelease: false },
  { followUp: "switched provider instance", startedBeforeRelease: true, switchesInstance: true },
  { followUp: "has fresh context", startedBeforeRelease: true, freshContext: true },
  { followUp: "is sent over MCP after Force stop", startedBeforeRelease: false, viaMcp: true },
])(
  "Force stop keeps only the session of a follow-up that $followUp",
  ({ startedBeforeRelease, switchesInstance = false, freshContext = false, viaMcp = false }) =>
    Effect.gen(function* () {
      const cwd = yield* checkpointWorkspace("thread-stop-force-stop-follow-up");
      const driver = adapter.driver;
      const otherInstanceId = ProviderInstanceId.make("codex-other");
      const eventQueues = new Map<
        ProviderSessionId,
        Queue.Queue<ProviderAdapter.ProviderAdapterEvent>
      >();
      const started: Array<ProviderAdapter.ProviderAdapterTurnInput> = [];
      const interrupted: Array<ProviderAdapter.ProviderAdapterInterruptInput> = [];
      const interruptStarted = yield* Deferred.make<void>();
      let opened = 0;
      // Fresh context on a one-thread-per-session provider puts the follow-up on its own session.
      // The session itself reports shared threads so fresh-context cleanup leaves the stopped
      // run's session to Force stop, as pending background work would.
      const adapterCapabilities = freshContext
        ? {
            ...CodexProviderCapabilities,
            sessions: {
              ...CodexProviderCapabilities.sessions,
              supportsMultipleProviderThreadsPerSession: false,
            },
          }
        : CodexProviderCapabilities;
      const liveAdapter = (
        instanceId: ProviderInstanceId,
      ): ProviderAdapter.ProviderAdapter["Service"] => ({
        ...adapter,
        instanceId,
        getCapabilities: () => Effect.succeed(adapterCapabilities),
        openSession: (input) =>
          Effect.gen(function* () {
            opened += 1;
            const now = yield* DateTime.now;
            const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
            eventQueues.set(input.providerSessionId, events);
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
                capabilities: CodexProviderCapabilities,
                createdAt: now,
                updatedAt: now,
                lastError: null,
              },
              events: Stream.fromQueue(events),
              ensureThread: ({ threadId }) =>
                Effect.succeed({
                  id: ProviderThreadId.make(
                    `provider-thread:${input.providerSessionId}:${threadId}`,
                  ),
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
              steerTurn: () => Effect.die("unused"),
              interruptTurn: (interrupt) =>
                Effect.sync(() => interrupted.push(interrupt)).pipe(
                  Effect.andThen(
                    viaMcp
                      ? Deferred.succeed(interruptStarted, undefined).pipe(
                          Effect.andThen(Effect.never),
                        )
                      : Effect.void,
                  ),
                ),
              respondToRuntimeRequest: () => Effect.die("unused"),
              readThreadSnapshot: () => Effect.die("unused"),
              rollbackThread: () => Effect.die("unused"),
              forkThread: () => Effect.die("unused"),
            };
          }),
      });
      // The settlement promotes the follow-up; optionally its turn starts before Force stop releases.
      const layerSessionsStartingFollowUpFirst = Layer.effect(
        ProviderSessionManager.ProviderSessionManagerV2,
        Effect.gen(function* () {
          const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          return ProviderSessionManager.ProviderSessionManagerV2.of({
            ...sessions,
            releaseUnlessBusy: (input) =>
              (startedBeforeRelease ? worker.drain().pipe(Effect.orDie) : Effect.void).pipe(
                Effect.andThen(sessions.releaseUnlessBusy(input)),
              ),
          });
        }),
      );
      const layerLive = ThreadManagementService.layer.pipe(
        Layer.provide(layerSessionsStartingFollowUpFirst),
        Layer.provideMerge(
          Layer.mergeAll(
            layerDatabase,
            ProjectionStore.layer.pipe(
              Layer.provide(NodeCrypto.layerDigest),
              Layer.provide(layerDatabase),
            ),
            EventStore.layer.pipe(Layer.provide(layerDatabase)),
            EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
            ProviderReplayHarness.layerWithRegistry(
              { name: "thread-stop-force-stop-follow-up" },
              ProviderAdapterRegistry.layerFromAdapters([
                liveAdapter(instanceId),
                liveAdapter(otherInstanceId),
              ]),
              {
                databaseLayer: layerDatabase,
                runEffectWorker: false,
                runContinuationWorker: false,
                enableRegistryInstances: true,
              },
            ),
          ),
        ),
        Layer.provideMerge(ServerSettings.layerTest()),
        Layer.provideMerge(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
      );
      const layerMcp = McpHttpServer.layerOrchestratorToolkit.pipe(
        Layer.provide(
          ServerConfig.layerTest(process.cwd(), { prefix: "t3-thread-stop-" }).pipe(
            Layer.provide(NodeServices.layer),
          ),
        ),
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
        Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
        Layer.provide(Layer.mock(ProviderRegistry.ProviderRegistry)({})),
        Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
        Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
        Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
        Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
        Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
        Layer.provide(Layer.mock(ThreadHandoff.ThreadHandoff)({})),
        Layer.provide(Layer.mock(HandoffImport.HandoffImport)({})),
        Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
        Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
        Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
        Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
        Layer.provide(NodeCrypto.layer),
        Layer.provideMerge(layerLive),
      );

      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const threadId = ThreadId.make("thread:force-stop-follow-up");
        const runningTurn = orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create:force-stop-follow-up"),
          threadId,
          projectId: ProjectId.make("project:thread-stop"),
          title: "Force stop follow-up",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        const firstRunning = yield* runningTurn;
        yield* send(threadId, "first", "start_immediately");
        yield* worker.drain();
        yield* Fiber.join(firstRunning);
        const queueFollowUp = orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send:force-stop-follow-up"),
          threadId,
          messageId: MessageId.make("message:force-stop-follow-up"),
          text: "follow-up",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          ...(switchesInstance
            ? { modelSelection: { ...modelSelection, instanceId: otherInstanceId } }
            : {}),
          ...(freshContext ? { freshContext } : {}),
          createdBy: "user",
          creationSource: "web",
        });

        const result = yield* viaMcp
          ? Effect.gen(function* () {
              const server = yield* McpServer.McpServer;
              const clientInfo = { name: "force-stop-test", version: "1" };
              const call = (name: string, args: Record<string, unknown>) =>
                server.callTool({ name, arguments: { threadId, ...args } }).pipe(
                  Effect.provideService(McpInvocationContext.McpInvocationContext, {
                    environmentId: EnvironmentId.make("environment:mcp-force-stop"),
                    requestNamespace: "client:force-stop-test",
                    thread: undefined,
                    client: { sessionId: "force-stop-test", label: "Test", access: "full-access" },
                    capabilities: new Set<McpInvocationContext.McpCapability>(["orchestration"]),
                    issuedAt: 0,
                  }),
                  Effect.provideService(McpSchema.McpServerClient, {
                    clientId: 1,
                    protocolVersion: "2025-06-18",
                    clientCapabilities: {},
                    clientInfo,
                    initializePayload: {
                      protocolVersion: "2025-06-18",
                      capabilities: {},
                      clientInfo,
                    },
                    getClient: Effect.die("unused"),
                  }),
                );
              const runId = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!.id;
              const stop = yield* call("t3_thread_interrupt", { stop: true });
              assert.deepInclude(stop.structuredContent, { runId, status: "interrupt_requested" });
              const stopWorker = yield* worker.drain().pipe(Effect.forkScoped);
              yield* Deferred.await(interruptStarted);
              yield* TestClock.adjust(ProviderSessionManager.PROVIDER_INTERRUPT_TIMEOUT_MS);
              yield* Fiber.join(stopWorker);
              assert.lengthOf(interrupted, 1);
              assert.equal(
                (yield* orchestrator.getThreadProjection(threadId)).runs[0]?.status,
                "running",
              );

              const result = yield* call("t3_thread_force_stop", { runId });
              assert.deepEqual(result.structuredContent, {
                outcome: "released",
                sharedWithThreadIds: [],
              });
              assert.equal(
                (yield* orchestrator.getThreadProjection(threadId)).runs[0]?.status,
                "interrupted",
              );
              assert.isFalse(yield* sessions.isLive(started[0]!.providerThread.providerSessionId!));

              const followUp = yield* call("t3_thread_send", { message: "follow-up" });
              assert.isNotTrue(followUp.isError);
              yield* worker.drain();
              const retry = yield* call("t3_thread_force_stop", { runId });
              assert.isTrue(retry.isError);
              const error = retry.content[0];
              assert.equal(
                error?.type === "text" && JSON.parse(error.text).code,
                "thread_not_interruptible",
              );
              return result.structuredContent;
            })
          : queueFollowUp.pipe(Effect.andThen(threads.forceStopThread({ threadId })));
        yield* worker.drain();

        assert.deepEqual(
          started.map((turn) => turn.runOrdinal),
          [1, 2],
          "the follow-up did not start its turn",
        );
        assert.equal(
          opened,
          switchesInstance || freshContext || viaMcp ? 2 : 1,
          "unexpected number of provider sessions",
        );
        const [stopped, followUp] = [started[0]!, started[1]!];
        const providerSessionId = followUp.providerThread.providerSessionId!;
        if (!viaMcp) {
          assert.equal(
            yield* sessions.isLive(stopped.providerThread.providerSessionId!),
            !switchesInstance && !freshContext,
            "Force stop kept the stopped run's session for a follow-up on another session",
          );
        }
        assert.isFalse(
          interrupted.some((interrupt) =>
            String(interrupt.providerTurnId).includes(followUp.attemptId),
          ),
          "Force stop of the first run interrupted the follow-up's turn",
        );
        assert.isTrue(
          yield* sessions.isLive(providerSessionId),
          "Force stop of the first run released the session the follow-up's turn is running on",
        );
        assert.deepEqual(
          result,
          { outcome: "released", sharedWithThreadIds: [] },
          "Force stop detached the thread the follow-up runs on as if its session were shared",
        );

        // The first run's provider never confirms the stop; the follow-up's turn ends normally.
        yield* Queue.offer(eventQueues.get(providerSessionId)!, {
          type: "message.updated",
          driver,
          message: {
            id: MessageId.make(`message:${followUp.attemptId}`),
            threadId,
            runId: followUp.runId,
            nodeId: null,
            role: "assistant",
            text: "Done.",
            attachments: [],
            streaming: false,
            createdBy: "agent",
            creationSource: "provider",
            createdAt: DateTime.makeUnsafe(0),
            updatedAt: DateTime.makeUnsafe(0),
          },
        });
        yield* Queue.offer(eventQueues.get(providerSessionId)!, {
          type: "turn.terminal",
          driver,
          providerThreadId: followUp.providerThread.id,
          providerTurnId: ProviderTurnId.make(`provider-turn:${followUp.attemptId}`),
          runOrdinal: followUp.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* worker.drain();
        yield* TestClock.adjust("31 minutes");
        assert.equal(
          (yield* orchestrator.getThreadProjection(threadId)).runs[1]?.status,
          "completed",
        );
        assert.isFalse(
          yield* sessions.isLive(providerSessionId),
          "the stopped run's unconfirmed turn kept the session from going idle",
        );
      }).pipe(Effect.provide(layerMcp));
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect(
  "a child the user resumes after the parent's Stop wakes the parent when it finishes",
  () =>
    Effect.gen(function* () {
      const offers =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const parentThreadId = ThreadId.make("thread:stop-resume-parent");
        yield* createWatchingThread(parentThreadId, 3);
        yield* send(parentThreadId, "first", "start_immediately");
        const childThreadId = yield* delegate(parentThreadId, "resumed child task");
        const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
        const stopCommandId = CommandId.make("stop-resume-parent");
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: stopCommandId,
          threadId: parentThreadId,
          runId: parentRun.id,
          holdQueue: true,
        });
        yield* threads.stopDelegatedTasks({ threadId: parentThreadId, commandId: stopCommandId });
        yield* orchestrator.recoverDelegatedTasks;
        const interrupted = (yield* orchestrator.getThreadProjection(childThreadId)).runs[0]!;
        assert.equal(interrupted.status, "interrupted");
        const childTask = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
        assert.equal(childTask.status, "interrupted");

        // The user presses Resume on the stopped child.
        const resumeMessageId = MessageId.make("message:stop-resume-child:resume");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("resume:stop-resume-child"),
          threadId: childThreadId,
          messageId: resumeMessageId,
          text: "",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          manualContinuationOfRunId: interrupted.id,
          createdBy: "user",
          creationSource: "web",
        });
        const resumed = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
          (run) => run.userMessageId === resumeMessageId,
        )!;
        // The fork continues the original task rather than opening a new one.
        assert.equal(resumed.delegatedTaskId, childTask.id);

        const now = yield* DateTime.now;
        yield* projections.apply({
          id: EventId.make("event:stop-resume-child:answer"),
          type: "message.updated",
          threadId: childThreadId,
          runId: resumed.id,
          occurredAt: now,
          payload: {
            id: MessageId.make("message:stop-resume-child:answer"),
            threadId: childThreadId,
            runId: resumed.id,
            nodeId: null,
            role: "assistant",
            text: "CHILD_DONE",
            attachments: [],
            streaming: false,
            createdBy: "agent",
            creationSource: "server",
            createdAt: now,
            updatedAt: now,
          },
        });
        yield* projections.apply({
          id: EventId.make("event:stop-resume-child:completed"),
          type: "run.updated",
          threadId: childThreadId,
          runId: resumed.id,
          occurredAt: now,
          payload: { ...resumed, status: "completed", startedAt: now, completedAt: now },
        });
        yield* orchestrator.recoverDelegatedTasks;

        const parent = yield* orchestrator.getThreadProjection(parentThreadId);
        const followup = parent.subagents.find((task) => task.id === childTask.id)!;
        assert.equal(followup.followUpResult, "CHILD_DONE");
        // The resume came after the Stop, so its result is owed to the parent like any follow-up's.
        assert.equal(followup.completionDelivery?.state, "claimed");
        const cohort = parent.runs.find((run) => run.id === parentRun.id)!.delegatedCompletion!;
        assert.equal(cohort.disposition, "open");
        assert.deepEqual(
          cohort.delivery?.purposeCauses?.map((cause) => [cause.taskId, cause.runId]),
          [[childTask.id, resumed.id]],
        );
        // The interrupted outcome stays on the task beside the follow-up's result.
        assert.equal(followup.status, "interrupted");
        assert.include(followup.result, "interrupted");
        // Resuming the child does not resume its Stopped parent; the owed wake parks until it is.
        assert.isTrue(Option.isNone(yield* Queue.poll(offers)));

        yield* send(parentThreadId, "resume parent", "start_immediately");
        yield* orchestrator.recoverDelegatedTasks;
        const wake = yield* Queue.take(offers);
        assert.equal(wake.threadId, parentThreadId);
        // The wake carries the delivery that owes the follow-up's result.
        assert.deepEqual(wake.delegatedCompletion, {
          parentRunId: parentRun.id,
          generation: cohort.delivery!.generation,
          messageId: cohort.delivery!.messageId,
        });
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
          take: Effect.never,
        }),
      );
    }),
);

it.effect(
  "a child the user resumes after a non-holding Stop wakes the parent and keeps its sibling's Stop note",
  () =>
    Effect.gen(function* () {
      const offers =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const parentThreadId = ThreadId.make("thread:open-stop-resume-parent");
        yield* createWatchingThread(parentThreadId, 4);
        yield* send(parentThreadId, "first", "start_immediately");
        const childThreadId = yield* delegate(parentThreadId, "resumed child task");
        const siblingThreadId = yield* delegate(parentThreadId, "sibling left stopped");
        const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
        // A non-holding Stop leaves the children running, so each is stopped on its own.
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("open-stop-resume-parent"),
          threadId: parentThreadId,
          runId: parentRun.id,
        });
        for (const threadId of [childThreadId, siblingThreadId])
          yield* orchestrator.dispatch({
            type: "thread.stop",
            commandId: CommandId.make(`open-stop-resume:${threadId}`),
            threadId,
          });
        yield* orchestrator.recoverDelegatedTasks;
        const stopped = yield* orchestrator.getThreadProjection(parentThreadId);
        assert.equal(
          stopped.runs.find((run) => run.id === parentRun.id)!.delegatedCompletion!.disposition,
          "stopped",
        );
        const childTask = stopped.subagents.find((task) => task.childThreadId === childThreadId)!;
        const siblingTask = stopped.subagents.find((task) => task.id !== childTask.id)!;
        assert.equal(childTask.status, "interrupted");
        assert.equal(siblingTask.status, "interrupted");
        const interrupted = (yield* orchestrator.getThreadProjection(childThreadId)).runs[0]!;

        const resumeMessageId = MessageId.make("message:open-stop-resume-child:resume");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("resume:open-stop-resume-child"),
          threadId: childThreadId,
          messageId: resumeMessageId,
          text: "",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          manualContinuationOfRunId: interrupted.id,
          createdBy: "user",
          creationSource: "web",
        });
        const reopened = (yield* orchestrator.getThreadProjection(parentThreadId)).runs.find(
          (run) => run.id === parentRun.id,
        )!.delegatedCompletion!;
        assert.equal(reopened.disposition, "open");
        assert.isTrue(reopened.reopenedAfterStop);
        const resumed = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
          (run) => run.userMessageId === resumeMessageId,
        )!;
        assert.equal(resumed.delegatedTaskId, childTask.id);

        const now = yield* DateTime.now;
        yield* projections.apply({
          id: EventId.make("event:open-stop-resume-child:answer"),
          type: "message.updated",
          threadId: childThreadId,
          runId: resumed.id,
          occurredAt: now,
          payload: {
            id: MessageId.make("message:open-stop-resume-child:answer"),
            threadId: childThreadId,
            runId: resumed.id,
            nodeId: null,
            role: "assistant",
            text: "CHILD_DONE",
            attachments: [],
            streaming: false,
            createdBy: "agent",
            creationSource: "server",
            createdAt: now,
            updatedAt: now,
          },
        });
        yield* projections.apply({
          id: EventId.make("event:open-stop-resume-child:completed"),
          type: "run.updated",
          threadId: childThreadId,
          runId: resumed.id,
          occurredAt: now,
          payload: { ...resumed, status: "completed", startedAt: now, completedAt: now },
        });
        yield* orchestrator.recoverDelegatedTasks;

        const parent = yield* orchestrator.getThreadProjection(parentThreadId);
        const followup = parent.subagents.find((task) => task.id === childTask.id)!;
        assert.equal(followup.followUpResult, "CHILD_DONE");
        assert.equal(followup.completionDelivery?.state, "claimed");
        const cohort = parent.runs.find((run) => run.id === parentRun.id)!.delegatedCompletion!;
        // Without a held queue the follow-up's result wakes the parent at once.
        const wake = yield* Queue.take(offers);
        assert.equal(wake.threadId, parentThreadId);
        assert.deepEqual(wake.delegatedCompletion, {
          parentRunId: parentRun.id,
          generation: cohort.delivery!.generation,
          messageId: cohort.delivery!.messageId,
        });
        // The reopened cohort still tells the parent about the sibling the Stop left stopped;
        // the resumed child reports back, so the note no longer lists it.
        assert.deepEqual(
          pendingStoppedDelegatedTasks({
            providerThreadId: parentRun.providerThreadId,
            runs: parent.runs,
            providerTurns: parent.providerTurns,
            attempts: parent.attempts,
            subagents: parent.subagents,
            compactionMessageIds: new Set(),
          }).map((task) => task.id),
          [siblingTask.id],
        );
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
          take: Effect.never,
        }),
      );
    }),
);

it.effect(
  "explicit messages resume only their named descendant while automatic reset messages stay retired",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const parentId = ThreadId.make("thread:retirement-resume:root");
      yield* createWatchingThread(parentId, 80);
      yield* send(parentId, "parent work", "start_immediately");
      const childId = yield* delegate(parentId, "resume child");
      const grandchildId = yield* delegate(childId, "resume grandchild");
      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("stop:retirement-resume"),
        threadId: parentId,
      });
      yield* threads.stopDelegatedTasks({
        threadId: parentId,
        commandId: CommandId.make("stop:retirement-resume"),
      });
      const child = yield* orchestrator.getThreadProjection(childId);
      const reset = {
        type: "message.dispatch" as const,
        commandId: CommandId.make("reset:retirement-resume"),
        threadId: childId,
        messageId: MessageId.make("reset:retirement-resume"),
        text: "Continue after limit reset",
        attachments: [],
        dispatchMode: { type: "start_immediately" as const },
        createdBy: "user" as const,
        creationSource: "server" as const,
        usageLimitContinuationOfRunId: child.runs[0]!.id,
      };
      assert.equal((yield* orchestrator.dispatch(reset).pipe(Effect.result))._tag, "Failure");
      assert.deepEqual(
        (yield* orchestrator.getThreadProjection(childId)).thread.forkResumedRetirements,
        [],
      );
      yield* send(childId, "explicit resume", "start_immediately");
      const resumed = yield* orchestrator.getThreadProjection(childId);
      assert.equal(resumed.runs.at(-1)?.status, "starting");
      assert.isAbove(resumed.thread.forkResumedRetirements?.length ?? 0, 0);
      const grandchild = yield* orchestrator.getThreadProjection(grandchildId);
      assert.deepEqual(grandchild.thread.forkResumedRetirements, []);
      assert.equal(
        (yield* orchestrator
          .dispatch({
            ...reset,
            commandId: CommandId.make("reset:grandchild"),
            messageId: MessageId.make("reset:grandchild"),
            threadId: grandchildId,
            usageLimitContinuationOfRunId: grandchild.runs[0]!.id,
          })
          .pipe(Effect.result))._tag,
        "Failure",
      );
      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("stop:retirement-resume:again"),
        threadId: parentId,
      });
      assert.equal(
        (yield* orchestrator
          .dispatch({
            ...reset,
            commandId: CommandId.make("reset:after-new-stop"),
            messageId: MessageId.make("reset:after-new-stop"),
          })
          .pipe(Effect.result))._tag,
        "Failure",
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect("Stop reaches the provider while a steer on the same turn is still running", () =>
  Effect.gen(function* () {
    const cwd = yield* checkpointWorkspace("thread-stop-behind-steer");
    const driver = adapter.driver;
    const steerStarted = yield* Deferred.make<void>();
    const blockingSteerAdapter: ProviderAdapter.ProviderAdapter["Service"] = {
      ...adapter,
      openSession: (input) =>
        Effect.gen(function* () {
          const now = yield* DateTime.now;
          const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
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
              capabilities: CodexProviderCapabilities,
              createdAt: now,
              updatedAt: now,
              lastError: null,
            },
            events: Stream.fromQueue(events),
            ensureThread: ({ threadId }) =>
              Effect.succeed({
                id: ProviderThreadId.make(`provider-thread:${input.providerSessionId}:${threadId}`),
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
                  status: "running",
                  startedAt: now,
                  completedAt: null,
                },
              }).pipe(Effect.asVoid),
            // Cursor holds run.steer for minutes while the agent waits on its subagents.
            steerTurn: () =>
              Deferred.succeed(steerStarted, undefined).pipe(Effect.andThen(Effect.never)),
            interruptTurn: () => Effect.void,
            respondToRuntimeRequest: () => Effect.die("unused"),
            readThreadSnapshot: () => Effect.die("unused"),
            rollbackThread: () => Effect.die("unused"),
            forkThread: () => Effect.die("unused"),
          };
        }),
    };
    const layerLive = ThreadManagementService.layer.pipe(
      Layer.provideMerge(
        Layer.mergeAll(
          layerDatabase,
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provide(layerDatabase),
          ),
          EventStore.layer.pipe(Layer.provide(layerDatabase)),
          EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
          ProviderReplayHarness.layerWithRegistry(
            { name: "thread-stop-behind-steer" },
            ProviderAdapterRegistry.layerFromAdapters([blockingSteerAdapter]),
            {
              databaseLayer: layerDatabase,
              runEffectWorker: false,
              runContinuationWorker: false,
              enableRegistryInstances: true,
            },
          ),
        ),
      ),
      Layer.provideMerge(ServerSettings.layerTest()),
      Layer.provideMerge(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
    );

    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const threadId = ThreadId.make("thread:stop-behind-steer");
      const runningTurn = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:stop-behind-steer"),
        threadId,
        projectId: ProjectId.make("project:thread-stop"),
        title: "Stop behind steer",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: cwd,
        createdBy: "user",
        creationSource: "web",
      });
      yield* send(threadId, "work", "start_immediately");
      yield* worker.drain();
      yield* Fiber.join(runningTurn);
      const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;

      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("steer:stop-behind-steer"),
        threadId,
        messageId: MessageId.make("message:stop-behind-steer:steer"),
        text: "Also do this.",
        attachments: [],
        dispatchMode: { type: "steer_active", targetRunId: run.id },
        createdBy: "user",
        creationSource: "web",
      });
      yield* worker.drain().pipe(Effect.forkScoped);
      yield* Deferred.await(steerStarted);

      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("stop-behind-steer"),
        threadId,
      });
      const stopEffects = yield* outbox.listByCommandId(CommandId.make("stop-behind-steer"));
      assert.deepEqual(
        stopEffects.map((effect) => `${effect.request.type}:${effect.status}`).sort(),
        // Fork: a human Stop also queues the delegated-task tree stop for fork retirement.
        ["delegated-tasks.stop:pending", "provider-turn.interrupt:pending"],
      );
      const next = yield* outbox.claimNext({ workerId: "stop-behind-steer-worker" });
      assert.equal(
        Option.getOrUndefined(next)?.request.type,
        "provider-turn.interrupt",
        "Stop waited behind a steer the provider had not answered",
      );
    }).pipe(Effect.provide(layerLive));
  }),
);

it.effect(
  "incomplete native ancestry refuses MCP and recovery but records a human turn override without unknown exemptions",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const childId = ThreadId.make("thread:incomplete:child");
      const missingId = ThreadId.make("thread:incomplete:missing");
      yield* createWatchingThread(childId, 81);
      const child = (yield* orchestrator.getThreadProjection(childId)).thread;
      const now = yield* DateTime.now;
      yield* projections.apply({
        id: EventId.make("event:incomplete:link"),
        type: "thread.metadata-updated",
        threadId: childId,
        providerInstanceId: instanceId,
        occurredAt: now,
        payload: {
          ...child,
          lineage: {
            rootThreadId: missingId,
            parentThreadId: missingId,
            relationshipToParent: "subagent",
          },
        },
      });
      const message = {
        type: "message.dispatch" as const,
        commandId: CommandId.make("message:incomplete:mcp"),
        threadId: childId,
        messageId: MessageId.make("message:incomplete:mcp"),
        text: "Work",
        attachments: [],
        dispatchMode: { type: "start_immediately" as const },
        createdBy: "agent" as const,
        creationSource: "mcp" as const,
      };
      const refused = yield* orchestrator.dispatch(message).pipe(Effect.flip);
      assert.equal(refused._tag, "OrchestratorCommandRejectedError");
      if (refused._tag === "OrchestratorCommandRejectedError")
        assert.equal(refused.cause, "Fork transaction rejected: lineage_incomplete.");
      assert.lengthOf((yield* orchestrator.getThreadProjection(childId)).messages, 0);
      assert.equal(
        (yield* orchestrator
          .dispatch({
            ...message,
            commandId: CommandId.make("message:incomplete:server"),
            messageId: MessageId.make("message:incomplete:server"),
            createdBy: "user",
            creationSource: "server",
          })
          .pipe(Effect.result))._tag,
        "Failure",
      );
      yield* send(childId, "authenticated human", "start_immediately");
      const admitted = yield* orchestrator.getThreadProjection(childId);
      assert.equal(admitted.thread.forkLineageOverride?.runId, admitted.runs.at(-1)?.id);
      assert.deepEqual(admitted.thread.forkResumedRetirements, []);
      // Repair discovers an ancestor that the override could never acknowledge.
      yield* createWatchingThread(missingId, 82);
      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("stop:incomplete:discovered"),
        threadId: missingId,
      });
      assert.equal(
        (yield* orchestrator
          .dispatch({
            ...message,
            commandId: CommandId.make("message:incomplete:after-repair"),
            messageId: MessageId.make("message:incomplete:after-repair"),
            creationSource: "server",
          })
          .pipe(Effect.result))._tag,
        "Failure",
      );
      assert.deepEqual(
        (yield* orchestrator.getThreadProjection(childId)).thread.forkResumedRetirements,
        [],
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["before settlement", "after reservation", "after queue"] as const)(
  "a parked sibling survives consumed wake settlement while a later result finishes %s",
  (laterPhase) =>
    Effect.gen(function* () {
      const offers =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const parentId = ThreadId.make("review-consumed-finalization");
        yield* createWatchingThread(parentId, 106);
        yield* send(parentId, "delegate", "start_immediately");
        const parentRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
        const childId = yield* delegate(parentId, "late finalization child");
        const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
        const siblingId = yield* delegate(parentId, "parked sibling");
        const siblingRun = (yield* orchestrator.getThreadProjection(siblingId)).runs[0]!;
        const laterId = yield* delegate(parentId, "later result");
        const laterRun = (yield* orchestrator.getThreadProjection(laterId)).runs[0]!;
        yield* completeRunWithoutProvider(parentId, parentRun.id, "late-parent-finished");
        yield* completeRunWithoutProvider(childId, childRun.id, "late-child-finished");
        yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
        const first = yield* Queue.take(offers);
        yield* first.dispatchIfCurrent!(consumeCompletion(first));
        const sink = yield* EventSink.EventSinkV2;
        const active = yield* orchestrator.getThreadProjection(parentId);
        const wakeRun = active.runs.find(
          (run) => run.userMessageId === first.delegatedCompletion!.messageId,
        )!;
        const attempt = active.attempts.find((attempt) => attempt.id === wakeRun.activeAttemptId)!;
        const now = yield* DateTime.now;
        const turnId = ProviderTurnId.make("review-accepted-wake");
        // External provider acceptance is represented by its normal persisted records.
        yield* sink.write({
          commandId: CommandId.make("command:runtime-reconcile:review-provider-start"),
          events: [
            {
              id: EventId.make("review-provider-start-run"),
              type: "run.updated",
              threadId: parentId,
              runId: wakeRun.id,
              occurredAt: now,
              payload: { ...wakeRun, status: "running", startedAt: now },
            },
            {
              id: EventId.make("review-provider-start-attempt"),
              type: "run-attempt.updated",
              threadId: parentId,
              runId: wakeRun.id,
              occurredAt: now,
              payload: { ...attempt, status: "running", providerTurnId: turnId, startedAt: now },
            },
            {
              id: EventId.make("review-provider-start-turn"),
              type: "provider-turn.updated",
              threadId: parentId,
              runId: wakeRun.id,
              occurredAt: now,
              payload: {
                id: turnId,
                providerThreadId: wakeRun.providerThreadId!,
                nodeId: wakeRun.rootNodeId!,
                runAttemptId: attempt.id,
                nativeTurnRef: null,
                ordinal: 1,
                status: "running",
                startedAt: now,
                completedAt: null,
              },
            },
          ],
        });
        yield* completeRunWithoutProvider(siblingId, siblingRun.id, "review-sibling-finished");
        yield* orchestrator.recoverDelegatedTask(siblingId, { sourceRunId: siblingRun.id });
        assert.equal(
          (yield* orchestrator.getThreadProjection(parentId)).subagents.find(
            (task) => task.childThreadId === siblingId,
          )?.completionDelivery?.state,
          "pending",
        );

        yield* send(parentId, "held instructions", "queue_after_active");
        // Runtime reconciliation's existing event marker defers terminal-listener
        // settlement so explicit resume wins before the public recovery pass.
        yield* orchestrator.dispatch({
          type: "thread.stop",
          threadId: parentId,
          commandId: CommandId.make("command:runtime-reconcile:stop-before-late-finalization"),
        });

        // Provider interruption arrives after Stop; defer only terminal-listener settlement.
        const stoppedWake = (yield* orchestrator.getThreadProjection(parentId)).runs.find(
          (run) => run.id === wakeRun.id,
        )!;
        yield* sink.write({
          commandId: CommandId.make("command:runtime-reconcile:review-provider-ended"),
          events: [
            {
              id: EventId.make("review-provider-ended"),
              type: "run.updated",
              threadId: parentId,
              runId: wakeRun.id,
              occurredAt: now,
              payload: { ...stoppedWake, status: "interrupted", completedAt: now },
            },
          ],
        });
        yield* send(parentId, "resume unread result", "start_immediately");
        const beforeFinalization = yield* orchestrator.getThreadProjection(parentId);
        const delivery = beforeFinalization.runs.find((run) => run.id === parentRun.id)!
          .delegatedCompletion!.delivery!;
        assert.equal(delivery.messageId, first.delegatedCompletion!.messageId);
        // Later results use the same ordinary mailbox path, without resume permissions.
        const finishLater = completeRunWithoutProvider(
          laterId,
          laterRun.id,
          "later-child-finished",
        ).pipe(
          Effect.andThen(orchestrator.recoverDelegatedTask(laterId, { sourceRunId: laterRun.id })),
        );
        if (laterPhase === "before settlement") yield* finishLater;
        yield* orchestrator.recoverDelegatedTasks;
        const successor = yield* Queue.take(offers);
        assert.notEqual(
          successor.delegatedCompletion!.messageId,
          first.delegatedCompletion!.messageId,
        );
        if (laterPhase === "after reservation") yield* finishLater;
        yield* successor.dispatchIfCurrent!(consumeCompletion(successor));
        if (laterPhase === "after queue") yield* finishLater;
        const resumed = yield* orchestrator.getThreadProjection(parentId);
        assert.includeMembers(
          [
            ...resumed.runs.find((run) => run.id === parentRun.id)!.delegatedCompletion!.delivery!
              .taskIds,
          ],
          resumed.subagents
            .filter((task) => task.childThreadId === siblingId || task.childThreadId === laterId)
            .map((task) => task.id),
        );
        const resumeRun = resumed.runs.find(
          (run) => run.userMessageId === MessageId.make(`message:${parentId}:resume unread result`),
        )!;
        yield* completeRunWithoutProvider(parentId, resumeRun.id, "late-resume-finished");
        yield* resumeHeldCompletion(
          parentId,
          successor.delegatedCompletion!.messageId,
          "released-by-message",
        );
        const scheduled = yield* orchestrator.getThreadProjection(parentId);
        assert.equal(
          scheduled.runs.find(
            (run) => run.userMessageId === successor.delegatedCompletion!.messageId,
          )?.status,
          "starting",
        );
        assert.isFalse(
          scheduled.runs.find(
            (run) => run.userMessageId === MessageId.make(`message:${parentId}:held instructions`),
          )?.queueHeld,
        );
        assert.lengthOf(
          scheduled.runs.filter(
            (run) => run.userMessageId === successor.delegatedCompletion!.messageId,
          ),
          1,
        );
        const resumedWake = scheduled.runs.find(
          (run) => run.userMessageId === successor.delegatedCompletion!.messageId,
        )!;
        yield* completeRunWithoutProvider(parentId, resumedWake.id, "parked-siblings-consumed");
        yield* orchestrator.recoverDelegatedTasks;
        const final = yield* orchestrator.getThreadProjection(parentId);
        for (const child of [siblingId, laterId])
          assert.equal(
            final.subagents.find((task) => task.childThreadId === child)!.completionDelivery?.state,
            "delivered",
          );
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
          take: Effect.never,
        }),
      );
    }),
);

it.effect("ancestor Stop wins before producer offer", () =>
  Effect.gen(function* () {
    const offers = yield* Ref.make(0);
    const reached = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const rootId = ThreadId.make("review-offer-root");
      yield* createWatchingThread(rootId, 109);
      yield* send(rootId, "delegate", "start_immediately");
      const parentId = yield* delegate(rootId, "nested parent");
      const childId = yield* delegate(parentId, "nested result");
      const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
      yield* completeRunWithoutProvider(childId, childRun.id, "review-offer-child-end");
      const original = projections.getThreadRecords;
      let pause = true;
      // Hold the existing records boundary after offer eligibility has been read.
      const delayedRead = vi
        .spyOn(projections, "getThreadRecords")
        .mockImplementation((threadId, fields, filter) => {
          const read = original(threadId, fields, filter);
          return threadId === parentId &&
            pause &&
            fields.includes("providerThreads") &&
            filter?.providerThreadIds !== undefined
            ? Effect.gen(function* () {
                pause = false;
                yield* Deferred.succeed(reached, undefined);
                yield* Deferred.await(release);
                return yield* read;
              })
            : read;
        });
      const finalization = yield* orchestrator
        .recoverDelegatedTask(childId, { sourceRunId: childRun.id })
        .pipe(Effect.forkChild);
      yield* Deferred.await(reached);
      yield* orchestrator.dispatch({
        type: "thread.stop",
        threadId: rootId,
        commandId: CommandId.make("review-offer-root-stop"),
      });
      assert.isTrue(yield* isThreadRetired(parentId));
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(finalization);
      delayedRead.mockRestore();
      assert.equal(yield* Ref.get(offers), 0);
    }).pipe(
      Effect.provide(layerTest),
      Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
        offer: () => Ref.update(offers, (n) => n + 1),
        take: Effect.never,
      }),
    );
  }).pipe(Effect.scoped),
);

// A Stopped child parks its grandchild's completion until resume; the parked
// wake must not hold the child's own task open.
it.effect.each(["finishes after Stop", "was claimed before Stop and startup repairs"] as const)(
  "a Stopped child settles while its grandchild result %s",
  (ordering) =>
    Effect.gen(function* () {
      const offers =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const before = ordering !== "finishes after Stop";
        const rootId = ThreadId.make(`retired-settle-root:${before}`);
        yield* createWatchingThread(rootId, 112);
        yield* send(rootId, "delegate", "start_immediately");
        const childId = yield* delegate(rootId, `cancelled child ${before}`);
        const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
        const grandchildId = yield* delegate(childId, `parked grandchild ${before}`);
        const grandchildRun = (yield* orchestrator.getThreadProjection(grandchildId)).runs[0]!;
        const finishGrandchild = completeRunWithoutProvider(
          grandchildId,
          grandchildRun.id,
          `retired-settle-grandchild:${before}`,
        ).pipe(
          Effect.andThen(
            orchestrator.recoverDelegatedTask(grandchildId, { sourceRunId: grandchildRun.id }),
          ),
        );
        // The claimed wake was never dispatched before the server restarted.
        if (before) {
          // The parent update and recovery may each offer the same wake; delivery dedupes it.
          const claimed = yield* finishGrandchild.pipe(Effect.andThen(Queue.take(offers)));
          for (const offer of yield* Queue.clear(offers))
            assert.deepEqual(
              [offer.threadId, offer.delegatedCompletion],
              [childId, claimed.delegatedCompletion],
            );
        }
        yield* orchestrator.dispatch({
          type: "thread.stop",
          threadId: childId,
          commandId: CommandId.make(`retired-settle-stop:${before}`),
        });
        yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
        if (before) yield* orchestrator.recoverDelegatedTasks;
        else {
          // A grandchild that is still working keeps the Stopped child's task open.
          const waiting = (yield* orchestrator.getThreadProjection(rootId)).subagents.find(
            (candidate) => candidate.childThreadId === childId,
          )!;
          assert.deepEqual(
            { status: waiting.status, settled: waiting.result !== null },
            { status: "running", settled: false },
          );
          assert.isTrue(yield* orchestrator.delegatedTaskResultPending(childId));
          assert.isTrue(Option.isNone(yield* Queue.poll(offers)));
          yield* finishGrandchild;
        }

        const child = yield* orchestrator.getThreadProjection(childId);
        assert.equal(child.subagents[0]?.completionDelivery?.state, "claimed");
        const task = (yield* orchestrator.getThreadProjection(rootId)).subagents.find(
          (candidate) => candidate.childThreadId === childId,
        )!;
        assert.deepEqual(
          { status: task.status, settled: task.result !== null },
          { status: "interrupted", settled: true },
        );
        assert.isFalse(yield* orchestrator.delegatedTaskResultPending(childId));
        // Only the root, which owes A's result, is woken; startup may re-offer it.
        assert.deepEqual(
          [...new Set((yield* Queue.clear(offers)).map((offer) => offer.threadId))],
          [rootId],
        );
        yield* send(childId, "resume after cancel", "start_immediately");
        yield* orchestrator.recoverDelegatedTasks;
        const wake = yield* Queue.take(offers);
        assert.equal(wake.threadId, childId);
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
          take: Effect.never,
        }),
      );
    }),
);

it.effect("a queued completion survives startup held until queue.resume", () =>
  Effect.gen(function* () {
    const offers =
      yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const parentId = ThreadId.make("review-consumed-finalization");
      yield* createWatchingThread(parentId, 106);
      yield* send(parentId, "delegate", "start_immediately");
      const parentRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
      const childId = yield* delegate(parentId, "late finalization child");
      const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
      const siblingId = yield* delegate(parentId, "parked sibling");
      const siblingRun = (yield* orchestrator.getThreadProjection(siblingId)).runs[0]!;
      yield* completeRunWithoutProvider(parentId, parentRun.id, "late-parent-finished");
      yield* completeRunWithoutProvider(childId, childRun.id, "late-child-finished");
      yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
      const first = yield* Queue.take(offers);
      yield* first.dispatchIfCurrent!(consumeCompletion(first));
      const sink = yield* EventSink.EventSinkV2;
      const active = yield* orchestrator.getThreadProjection(parentId);
      const wakeRun = active.runs.find(
        (run) => run.userMessageId === first.delegatedCompletion!.messageId,
      )!;
      const attempt = active.attempts.find((attempt) => attempt.id === wakeRun.activeAttemptId)!;
      const now = yield* DateTime.now;
      const turnId = ProviderTurnId.make("review-accepted-wake");
      // External provider acceptance is represented by its normal persisted records.
      yield* sink.write({
        commandId: CommandId.make("command:runtime-reconcile:review-provider-start"),
        events: [
          {
            id: EventId.make("review-provider-start-run"),
            type: "run.updated",
            threadId: parentId,
            runId: wakeRun.id,
            occurredAt: now,
            payload: { ...wakeRun, status: "running", startedAt: now },
          },
          {
            id: EventId.make("review-provider-start-attempt"),
            type: "run-attempt.updated",
            threadId: parentId,
            runId: wakeRun.id,
            occurredAt: now,
            payload: { ...attempt, status: "running", providerTurnId: turnId, startedAt: now },
          },
          {
            id: EventId.make("review-provider-start-turn"),
            type: "provider-turn.updated",
            threadId: parentId,
            runId: wakeRun.id,
            occurredAt: now,
            payload: {
              id: turnId,
              providerThreadId: wakeRun.providerThreadId!,
              nodeId: wakeRun.rootNodeId!,
              runAttemptId: attempt.id,
              nativeTurnRef: null,
              ordinal: 1,
              status: "running",
              startedAt: now,
              completedAt: null,
            },
          },
        ],
      });
      yield* completeRunWithoutProvider(siblingId, siblingRun.id, "review-sibling-finished");
      yield* orchestrator.recoverDelegatedTask(siblingId, { sourceRunId: siblingRun.id });
      assert.equal(
        (yield* orchestrator.getThreadProjection(parentId)).subagents.find(
          (task) => task.childThreadId === siblingId,
        )?.completionDelivery?.state,
        "pending",
      );

      yield* send(parentId, "held instructions", "queue_after_active");
      // Runtime reconciliation's existing event marker defers terminal-listener
      // settlement so explicit resume wins before the public recovery pass.
      yield* orchestrator.dispatch({
        type: "thread.stop",
        threadId: parentId,
        commandId: CommandId.make("command:runtime-reconcile:stop-before-late-finalization"),
      });

      // Provider interruption arrives after Stop; defer only terminal-listener settlement.
      const stoppedWake = (yield* orchestrator.getThreadProjection(parentId)).runs.find(
        (run) => run.id === wakeRun.id,
      )!;
      yield* sink.write({
        commandId: CommandId.make("command:runtime-reconcile:review-provider-ended"),
        events: [
          {
            id: EventId.make("review-provider-ended"),
            type: "run.updated",
            threadId: parentId,
            runId: wakeRun.id,
            occurredAt: now,
            payload: { ...stoppedWake, status: "interrupted", completedAt: now },
          },
        ],
      });
      yield* send(parentId, "resume unread result", "start_immediately");
      const beforeFinalization = yield* orchestrator.getThreadProjection(parentId);
      const delivery = beforeFinalization.runs.find((run) => run.id === parentRun.id)!
        .delegatedCompletion!.delivery!;
      assert.equal(delivery.messageId, first.delegatedCompletion!.messageId);
      yield* orchestrator.recoverDelegatedTasks;
      const successor = yield* Queue.take(offers);
      assert.notEqual(
        successor.delegatedCompletion!.messageId,
        first.delegatedCompletion!.messageId,
      );
      yield* successor.dispatchIfCurrent!(consumeCompletion(successor));
      const resumed = yield* orchestrator.getThreadProjection(parentId);
      const resumeRun = resumed.runs.find(
        (run) => run.userMessageId === MessageId.make(`message:${parentId}:resume unread result`),
      )!;
      yield* completeRunWithoutProvider(parentId, resumeRun.id, "late-resume-finished");
      const recovery = yield* ProviderRuntimeRecovery.make.pipe(Effect.provide(layerIdAllocator));
      yield* runOrderedV2StartupPhases({
        importLegacyShells: Effect.void,
        recover: recovery.recover,
        recoverDelegatedTasks: orchestrator.recoverDelegatedTasks,
        startEffectWorker: Effect.void,
        autoBootstrap: Effect.void,
      });
      const scheduled = yield* orchestrator.getThreadProjection(parentId);
      const wake = scheduled.runs.find(
        (run) => run.userMessageId === successor.delegatedCompletion!.messageId,
      )!;
      const sql = yield* SqlClient.SqlClient;
      const startEffects =
        yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE effect_type = 'provider-turn.start' AND json_extract(payload_json, '$.runId') = ${wake.id} AND status IN ('pending', 'running')`;
      assert.lengthOf(startEffects, 0);
      assert.isTrue(wake.queueHeld);
      yield* resumeHeldCompletion(
        parentId,
        successor.delegatedCompletion!.messageId,
        "held-until-resume",
      );
      const released = yield* orchestrator.getThreadProjection(parentId);
      assert.equal(
        released.runs.find((run) => run.userMessageId === successor.delegatedCompletion!.messageId)
          ?.status,
        "starting",
      );
      assert.isFalse(
        released.runs.find(
          (run) => run.userMessageId === MessageId.make(`message:${parentId}:held instructions`),
        )?.queueHeld,
      );
      assert.lengthOf(
        scheduled.runs.filter(
          (run) => run.userMessageId === successor.delegatedCompletion!.messageId,
        ),
        1,
      );
    }).pipe(
      Effect.provide(layerTest),
      Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
        offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
        take: Effect.never,
      }),
    );
  }),
);

it.effect("acknowledging one queued completion preserves another result", () =>
  Effect.gen(function* () {
    const offers =
      yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const parentId = ThreadId.make("review-consumed-finalization");
      yield* createWatchingThread(parentId, 106);
      yield* send(parentId, "delegate", "start_immediately");
      const parentRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
      const childId = yield* delegate(parentId, "late finalization child");
      const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
      const siblingId = yield* delegate(parentId, "parked sibling");
      const siblingRun = (yield* orchestrator.getThreadProjection(siblingId)).runs[0]!;
      const laterId = yield* delegate(parentId, "review later result");
      const laterRun = (yield* orchestrator.getThreadProjection(laterId)).runs[0]!;
      yield* completeRunWithoutProvider(parentId, parentRun.id, "late-parent-finished");
      yield* completeRunWithoutProvider(childId, childRun.id, "late-child-finished");
      yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
      const first = yield* Queue.take(offers);
      yield* first.dispatchIfCurrent!(consumeCompletion(first));
      const sink = yield* EventSink.EventSinkV2;
      const active = yield* orchestrator.getThreadProjection(parentId);
      const wakeRun = active.runs.find(
        (run) => run.userMessageId === first.delegatedCompletion!.messageId,
      )!;
      const attempt = active.attempts.find((attempt) => attempt.id === wakeRun.activeAttemptId)!;
      const now = yield* DateTime.now;
      const turnId = ProviderTurnId.make("review-accepted-wake");
      // External provider acceptance is represented by its normal persisted records.
      yield* sink.write({
        commandId: CommandId.make("command:runtime-reconcile:review-provider-start"),
        events: [
          {
            id: EventId.make("review-provider-start-run"),
            type: "run.updated",
            threadId: parentId,
            runId: wakeRun.id,
            occurredAt: now,
            payload: { ...wakeRun, status: "running", startedAt: now },
          },
          {
            id: EventId.make("review-provider-start-attempt"),
            type: "run-attempt.updated",
            threadId: parentId,
            runId: wakeRun.id,
            occurredAt: now,
            payload: { ...attempt, status: "running", providerTurnId: turnId, startedAt: now },
          },
          {
            id: EventId.make("review-provider-start-turn"),
            type: "provider-turn.updated",
            threadId: parentId,
            runId: wakeRun.id,
            occurredAt: now,
            payload: {
              id: turnId,
              providerThreadId: wakeRun.providerThreadId!,
              nodeId: wakeRun.rootNodeId!,
              runAttemptId: attempt.id,
              nativeTurnRef: null,
              ordinal: 1,
              status: "running",
              startedAt: now,
              completedAt: null,
            },
          },
        ],
      });
      yield* completeRunWithoutProvider(siblingId, siblingRun.id, "review-sibling-finished");
      yield* orchestrator.recoverDelegatedTask(siblingId, { sourceRunId: siblingRun.id });
      assert.equal(
        (yield* orchestrator.getThreadProjection(parentId)).subagents.find(
          (task) => task.childThreadId === siblingId,
        )?.completionDelivery?.state,
        "pending",
      );

      yield* send(parentId, "held instructions", "queue_after_active");
      // Runtime reconciliation's existing event marker defers terminal-listener
      // settlement so explicit resume wins before the public recovery pass.
      yield* orchestrator.dispatch({
        type: "thread.stop",
        threadId: parentId,
        commandId: CommandId.make("command:runtime-reconcile:stop-before-late-finalization"),
      });

      // Provider interruption arrives after Stop; defer only terminal-listener settlement.
      const stoppedWake = (yield* orchestrator.getThreadProjection(parentId)).runs.find(
        (run) => run.id === wakeRun.id,
      )!;
      yield* sink.write({
        commandId: CommandId.make("command:runtime-reconcile:review-provider-ended"),
        events: [
          {
            id: EventId.make("review-provider-ended"),
            type: "run.updated",
            threadId: parentId,
            runId: wakeRun.id,
            occurredAt: now,
            payload: { ...stoppedWake, status: "interrupted", completedAt: now },
          },
        ],
      });
      yield* send(parentId, "resume unread result", "start_immediately");
      const beforeFinalization = yield* orchestrator.getThreadProjection(parentId);
      const delivery = beforeFinalization.runs.find((run) => run.id === parentRun.id)!
        .delegatedCompletion!.delivery!;
      assert.equal(delivery.messageId, first.delegatedCompletion!.messageId);
      yield* orchestrator.recoverDelegatedTasks;
      const successor = yield* Queue.take(offers);
      yield* completeRunWithoutProvider(laterId, laterRun.id, "review-later-finished");
      yield* orchestrator.recoverDelegatedTask(laterId, { sourceRunId: laterRun.id });
      assert.notEqual(
        successor.delegatedCompletion!.messageId,
        first.delegatedCompletion!.messageId,
      );
      yield* successor.dispatchIfCurrent!(consumeCompletion(successor));
      const beforeAck = yield* orchestrator.getThreadProjection(parentId);
      const siblingTask = beforeAck.subagents.find((task) => task.childThreadId === siblingId)!;
      const laterTask = beforeAck.subagents.find((task) => task.childThreadId === laterId)!;
      assert.equal(laterTask.completionDelivery?.state, "claimed");
      yield* orchestrator.dispatch({
        type: "delegated_task.completion-delivery.acknowledge",
        commandId: CommandId.make("review-ack-resumed-batch"),
        parentThreadId: parentId,
        taskId: siblingTask.id,
        observedByRunId: null,
      });
      yield* orchestrator.recoverDelegatedTasks;
      const afterAck = yield* orchestrator.getThreadProjection(parentId);
      assert.include(
        afterAck.runs.find((run) => run.id === parentRun.id)!.delegatedCompletion!.delivery
          ?.taskIds ?? [],
        laterTask.id,
      );
    }).pipe(
      Effect.provide(layerTest),
      Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
        offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
        take: Effect.never,
      }),
    );
  }),
);

it.effect(
  "acknowledging a cancelled queued wake preserves another pending result while Stopped",
  () =>
    Effect.gen(function* () {
      const offers =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const parentId = ThreadId.make("ack-cancelled-mailbox");
        yield* createWatchingThread(parentId, 111);
        yield* send(parentId, "delegate", "start_immediately");
        const parentRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
        const firstChild = yield* delegate(parentId, "first queued result");
        const otherChild = yield* delegate(parentId, "other pending result");
        const firstRun = (yield* orchestrator.getThreadProjection(firstChild)).runs[0]!;
        const otherRun = (yield* orchestrator.getThreadProjection(otherChild)).runs[0]!;
        yield* completeRunWithoutProvider(firstChild, firstRun.id, "ack-first-child-finished");
        yield* orchestrator.recoverDelegatedTask(firstChild, { sourceRunId: firstRun.id });
        const first = yield* Queue.take(offers);
        yield* first.dispatchIfCurrent!(consumeCompletion(first));
        yield* orchestrator.dispatch({
          type: "thread.stop",
          threadId: parentId,
          commandId: CommandId.make("command:runtime-reconcile:stop-queued-ack"),
        });
        yield* completeRunWithoutProvider(otherChild, otherRun.id, "ack-other-child-finished");
        yield* orchestrator.recoverDelegatedTask(otherChild, { sourceRunId: otherRun.id });
        const beforeAck = yield* orchestrator.getThreadProjection(parentId);
        const firstTask = beforeAck.subagents.find((task) => task.childThreadId === firstChild)!;
        const otherTask = beforeAck.subagents.find((task) => task.childThreadId === otherChild)!;
        assert.equal(otherTask.completionDelivery?.state, "pending");
        yield* orchestrator.dispatch({
          type: "delegated_task.completion-delivery.acknowledge",
          parentThreadId: parentId,
          commandId: CommandId.make("ack-cancelled-first"),
          taskId: firstTask.id,
          observedByRunId: null,
        });
        const stopped = yield* orchestrator.getThreadProjection(parentId);
        assert.deepEqual(
          stopped.runs.find((run) => run.id === parentRun.id)!.delegatedCompletion!.delivery!
            .taskIds,
          [otherTask.id],
        );
        yield* send(parentId, "resume other result", "start_immediately");
        const resumedOffer = yield* Queue.take(offers);
        assert.equal(
          resumedOffer.delegatedCompletion!.messageId,
          first.delegatedCompletion!.messageId,
        );
        yield* resumedOffer.dispatchIfCurrent!(consumeCompletion(resumedOffer));
        const resumed = yield* orchestrator.getThreadProjection(parentId);
        const resumeRun = resumed.runs.find(
          (run) => run.userMessageId === MessageId.make(`message:${parentId}:resume other result`),
        )!;
        yield* completeRunWithoutProvider(parentId, resumeRun.id, "ack-resume-finished");
        yield* orchestrator.resumeQueuedRuns;
        const scheduled = yield* orchestrator.getThreadProjection(parentId);
        assert.lengthOf(
          scheduled.runs.filter(
            (run) =>
              run.userMessageId === first.delegatedCompletion!.messageId &&
              run.status === "starting",
          ),
          1,
        );
        assert.equal(
          scheduled.subagents.find((task) => task.id === firstTask.id)!.completionDelivery?.state,
          "acknowledged",
        );
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
          take: Effect.never,
        }),
      );
    }),
);

it.effect.each(["live", "startup", "preparing-restart"] as const)(
  "completion obeys workspace and restart queue holds (%s)",
  (phase) =>
    Effect.gen(function* () {
      const offers =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const parentId = ThreadId.make("review-worktree-guard");
        yield* createWatchingThread(parentId, 112);
        yield* send(parentId, "delegate before new workspace", "start_immediately");
        const parentRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
        const childId = yield* delegate(parentId, "child finishes after workspace setup fails");
        const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
        const siblingId = yield* delegate(parentId, "sibling reports later");
        const siblingRun = (yield* orchestrator.getThreadProjection(siblingId)).runs[0]!;
        yield* completeRunWithoutProvider(parentId, parentRun.id, "review-prior-turn-finished");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("review-prepare-new-worktree"),
          threadId: parentId,
          messageId: MessageId.make("review-prepare-new-worktree"),
          text: "work in a new worktree",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
          dispatchMode: {
            type: "defer_start",
            workspaceStrategy: { type: "worktree", baseRef: "HEAD", startFromOrigin: false },
          },
        });
        const prepared = (yield* orchestrator.getThreadProjection(parentId)).runs.at(-1)!;
        assert.equal(prepared.status, "preparing");
        // Workspace preparation reports its ordinary terminal failure before producing a checkout.
        const sink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        if (phase !== "preparing-restart")
          yield* sink.write({
            commandId: CommandId.make("command:runtime-reconcile:review-worktree-setup-failure"),
            events: [
              {
                id: EventId.make("review-worktree-setup-failed"),
                type: "run.updated",
                threadId: parentId,
                runId: prepared.id,
                occurredAt: now,
                payload: { ...prepared, status: "failed", completedAt: now },
              },
            ],
          });
        yield* send(parentId, "ordinary queued message", "queue_after_active");
        yield* completeRunWithoutProvider(childId, childRun.id, "review-worktree-child-complete");
        yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
        const request = yield* Queue.take(offers);
        yield* request.dispatchIfCurrent!(consumeCompletion(request));
        const queued = yield* orchestrator.getThreadProjection(parentId);
        assert.isNull(queued.thread.worktreePath);
        assert.equal(
          queued.runs.find((run) => run.userMessageId === request.delegatedCompletion!.messageId)
            ?.status,
          "queued",
        );
        yield* completeRunWithoutProvider(
          siblingId,
          siblingRun.id,
          "review-worktree-sibling-complete",
        );
        yield* orchestrator.recoverDelegatedTask(siblingId, { sourceRunId: siblingRun.id });
        if (phase !== "live") {
          const recovery = yield* ProviderRuntimeRecovery.make.pipe(
            Effect.provide(layerIdAllocator),
          );
          yield* runOrderedV2StartupPhases({
            importLegacyShells: Effect.void,
            recover: recovery.recover,
            recoverDelegatedTasks: orchestrator.recoverDelegatedTasks,
            startEffectWorker: Effect.void,
            autoBootstrap: Effect.void,
          });
        }
        const scanned = yield* orchestrator.getThreadProjection(parentId);
        const heldWake = scanned.runs.find(
          (run) => run.userMessageId === request.delegatedCompletion!.messageId,
        )!;
        assert.isTrue(heldWake.queueHeld);
        const sql = yield* SqlClient.SqlClient;
        const starts =
          yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE effect_type = 'provider-turn.start' AND json_extract(payload_json, '$.runId') = ${heldWake.id} AND status IN ('pending', 'running')`;
        assert.lengthOf(starts, 0);
        assert.equal(
          scanned.runs.find((run) => run.userMessageId === request.delegatedCompletion!.messageId)
            ?.status,
          "queued",
        );
      }).pipe(
        Effect.provide(layerTest),
        Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
          take: Effect.never,
        }),
      );
    }),
);

it.effect("review r4: provider-failure queue hold is inherited by a later completion", () =>
  Effect.gen(function* () {
    const offers =
      yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const parentId = ThreadId.make("r4-operational-inheritance");
      yield* createWatchingThread(parentId, 115);
      yield* send(parentId, "delegate work", "start_immediately");
      const activeRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
      const childId = yield* delegate(parentId, "result after provider-failure hold");
      const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
      yield* send(parentId, "queued user work", "queue_after_active");
      const queuedUser = (yield* orchestrator.getThreadProjection(parentId)).runs.at(-1)!;
      const held = yield* Deferred.make<void>();
      const seq = yield* orchestrator.getThreadEventSequence(parentId);
      yield* sink.stream({ threadId: parentId, afterSequence: seq }).pipe(
        Stream.runForEach((stored) =>
          stored.event.type === "run.updated" &&
          stored.event.payload.id === queuedUser.id &&
          stored.event.payload.queueHeld === true
            ? Deferred.succeed(held, undefined)
            : Effect.void,
        ),
        Effect.forkScoped,
      );
      yield* Effect.yieldNow;
      const now = yield* DateTime.now;
      yield* sink.write({
        commandId: CommandId.make("r4-real-provider-failure"),
        events: [
          {
            id: EventId.make("r4-provider-error"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: activeRun.id,
            nodeId: activeRun.rootNodeId!,
            providerInstanceId: activeRun.providerInstanceId,
            occurredAt: now,
            payload: {
              id: TurnItemId.make("r4-provider-error"),
              type: "error",
              threadId: parentId,
              runId: activeRun.id,
              nodeId: activeRun.rootNodeId!,
              providerThreadId: activeRun.providerThreadId,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 2,
              status: "failed",
              title: "Provider failure",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              failure: {
                class: "provider_error",
                message: "Provider failed.",
                code: "provider_failed",
                retryable: null,
              },
            },
          },
          {
            id: EventId.make("r4-run-failed"),
            type: "run.updated",
            threadId: parentId,
            runId: activeRun.id,
            nodeId: activeRun.rootNodeId!,
            providerInstanceId: activeRun.providerInstanceId,
            occurredAt: now,
            payload: { ...activeRun, status: "failed", completedAt: now },
          },
        ],
      });
      yield* Deferred.await(held);
      assert.isTrue(
        (yield* orchestrator.getThreadProjection(parentId)).runs.find((r) => r.id === queuedUser.id)
          ?.queueHeld,
      );
      // A new explicit turn does not resume the held queue.
      yield* send(parentId, "separate user turn", "start_immediately");
      const busy = (yield* orchestrator.getThreadProjection(parentId)).runs.at(-1)!;
      assert.equal(busy.status, "starting");
      yield* completeRunWithoutProvider(childId, childRun.id, "r4-child-completed");
      yield* orchestrator.recoverDelegatedTask(childId, { sourceRunId: childRun.id });
      const offer = yield* Queue.take(offers);
      yield* offer.dispatchIfCurrent!(consumeCompletion(offer));
      const before = yield* orchestrator.getThreadProjection(parentId);
      const wake = before.runs.find(
        (r) => r.userMessageId === offer.delegatedCompletion!.messageId,
      )!;
      assert.equal(wake.status, "queued");
      yield* completeRunWithoutProvider(parentId, busy.id, "r4-separate-turn-completed");
      const recovery = yield* ProviderRuntimeRecovery.make.pipe(Effect.provide(layerIdAllocator));
      yield* runOrderedV2StartupPhases({
        importLegacyShells: Effect.void,
        recover: recovery.recover,
        recoverDelegatedTasks: orchestrator.recoverDelegatedTasks,
        startEffectWorker: Effect.void,
        autoBootstrap: Effect.void,
      });
      const after = yield* orchestrator.getThreadProjection(parentId);
      const afterWake = after.runs.find((r) => r.id === wake.id)!;
      const sql = yield* SqlClient.SqlClient;
      const starts =
        yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE effect_type = 'provider-turn.start' AND json_extract(payload_json, '$.runId') = ${wake.id} AND status IN ('pending', 'running')`;
      assert.equal(afterWake.status, "queued");
      assert.lengthOf(starts, 0);
    }).pipe(
      Effect.provide(layerTest),
      Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
        offer: (request) => Queue.offer(offers, request).pipe(Effect.asVoid),
        take: Effect.never,
      }),
    );
  }),
);

it.effect("queue resume refused by Stop remains retryable with the same command id", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sql = yield* SqlClient.SqlClient;
    const threadId = ThreadId.make("stop-retry-queue");
    yield* createWatchingThread(threadId, 501);
    yield* send(threadId, "first", "start_immediately");
    yield* send(threadId, "held", "queue_after_active");
    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("stop-retry-queue:stop"),
      threadId,
    });
    const command = {
      type: "queue.resume" as const,
      commandId: CommandId.make("stop-retry-queue:resume"),
      threadId,
    };
    yield* orchestrator.dispatch(command).pipe(Effect.flip);
    assert.deepEqual(
      yield* sql`SELECT status FROM orchestration_command_receipts WHERE command_id = ${command.commandId}`,
      [],
    );
    yield* send(threadId, "explicit resume", "start_immediately");
    yield* orchestrator.dispatch(command);
    const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.filter(
      (run) => run.status === "queued",
    );
    assert.deepEqual(
      queued.map((run) => run.queueHeld),
      [false],
    );
    assert.deepEqual(
      yield* sql`SELECT status FROM orchestration_command_receipts WHERE command_id = ${command.commandId}`,
      [{ status: "accepted" }],
    );
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["before propagation", "after descendant read"] as const)(
  "Stop reaches remote work under every stopped local descendant (%s)",
  (ordering) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const root = ThreadId.make("review-root");
      yield* createWatchingThread(root, 900);
      yield* send(root, "root turn", "start_immediately");
      const child = yield* delegate(root, "local child");
      const resumed = yield* delegate(root, "resumed child");
      for (const parent of [root, child, resumed]) {
        const run = (yield* orchestrator.getThreadProjection(parent)).runs.at(-1)!;
        yield* orchestrator.dispatch({
          type: "delegated_task.remote.request",
          commandId: CommandId.make("remote:" + parent),
          parentThreadId: parent,
          parentRunId: run.id,
          parentNodeId: run.rootNodeId!,
          task: "remote " + parent,
          driver: ProviderDriverKind.make("codex"),
          modelSelection,
          remoteChild: {
            environmentId: EnvironmentId.make("review-remote"),
            label: "Remote",
            threadId: ThreadId.make("remote:" + parent),
          },
          completionWake: "always",
        });
      }
      const stop = CommandId.make("review-stop");
      yield* orchestrator.dispatch({ type: "thread.stop", commandId: stop, threadId: root });
      yield* send(resumed, "explicit human revival", "start_immediately");
      const reached = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const original = orchestrator.getThreadRecords;
      let pause = ordering === "after descendant read";
      using _read = vi
        .spyOn(orchestrator, "getThreadRecords")
        .mockImplementation((id, fields, filter) => {
          const read = original(id, fields, filter);
          if (id !== child || fields.length !== 1 || fields[0] !== "subagents" || !pause)
            return read;
          return Effect.gen(function* () {
            const result = yield* read;
            pause = false;
            yield* Deferred.succeed(reached, undefined);
            yield* Deferred.await(release);
            return result;
          });
        });
      const stopping = yield* threads
        .stopDelegatedTasks({ threadId: root, commandId: stop })
        .pipe(Effect.forkChild);
      if (ordering === "after descendant read") {
        yield* Deferred.await(reached);
        yield* send(child, "human revival after descendant read", "start_immediately");
        yield* Deferred.succeed(release, undefined);
      }
      yield* Fiber.join(stopping);
      yield* threads.stopDelegatedTasks({ threadId: root, commandId: stop });
      const rootRemote = (yield* orchestrator.getThreadProjection(root)).subagents.find(
        (task) => task.remoteChild !== undefined,
      )!;
      const childProjection = yield* orchestrator.getThreadProjection(child);
      const childRemote = childProjection.subagents.find((task) => task.remoteChild !== undefined)!;
      const resumedRemote = (yield* orchestrator.getThreadProjection(resumed)).subagents.find(
        (task) => task.remoteChild !== undefined,
      )!;
      assert.isUndefined(resumedRemote.remoteChild?.stop);
      assert.isFalse(yield* isThreadRetired(resumed));
      assert.equal(rootRemote.remoteChild?.stop?.state, "pending", "root remote task is stopped");
      if (ordering === "after descendant read") {
        assert.isFalse(yield* isThreadRetired(child));
        assert.isUndefined(childRemote.remoteChild?.stop, "resumed child keeps its remote work");
      } else {
        assert.equal(childProjection.runs.at(-1)?.status, "interrupted", "local child is stopped");
        assert.equal(
          childRemote.remoteChild?.stop?.state,
          "pending",
          "remote work under child must also be stopped",
        );
      }
    }).pipe(Effect.provide(layerTest)),
);

it.effect("a retired descendant cannot create local or remote delegation", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const root = ThreadId.make("review-admission-root");
    yield* createWatchingThread(root, 901);
    yield* send(root, "root turn", "start_immediately");
    const child = yield* delegate(root, "review-admission-child");
    const run = (yield* orchestrator.getThreadProjection(child)).runs.at(-1)!;
    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("review-admission-stop"),
      threadId: root,
    });
    assert.isTrue(yield* isThreadRetired(child));
    const local = yield* Effect.result(
      orchestrator.dispatch({
        type: "delegated_task.request",
        commandId: CommandId.make("review-late-local"),
        parentThreadId: child,
        parentRunId: run.id,
        parentNodeId: run.rootNodeId!,
        task: "late local",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        createdBy: "agent",
        creationSource: "mcp",
      }),
    );
    assert.equal(local._tag, "Failure", "local delegation is blocked after ancestor Stop");
    const remote = yield* Effect.result(
      orchestrator.dispatch({
        type: "delegated_task.remote.request",
        commandId: CommandId.make("review-late-remote"),
        parentThreadId: child,
        parentRunId: run.id,
        parentNodeId: run.rootNodeId!,
        task: "late remote",
        driver: ProviderDriverKind.make("codex"),
        modelSelection,
        remoteChild: {
          environmentId: EnvironmentId.make("review-remote"),
          label: "Remote",
          threadId: ThreadId.make("review-admission-remote"),
        },
      }),
    );
    assert.equal(
      remote._tag,
      "Failure",
      "remote delegation must also be blocked after ancestor Stop",
    );
  }).pipe(Effect.provide(layerTest)),
);
