import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CheckpointScopeId,
  CommandId,
  ContextTransferId,
  IsoDateTime,
  MessageId,
  NodeId,
  NonNegativeInt,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2CheckpointScope,
  OrchestrationV2ExecutionNode,
  OrchestrationV2ProviderThread,
  OrchestrationV2Run,
  OrchestrationV2RunAttempt,
} from "@t3tools/contracts/orchestrationV2";
import { PromachosVoiceCallId } from "@t3tools/contracts/promachosVoice";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ClaudeSettings } from "@t3tools/contracts/settings";
import * as AcpAdapter from "@t3tools/provider-acp/server/adapter";
import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as EffectAcpErrors from "effect-acp/errors";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import * as Stream from "effect/Stream";

import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ContextmdServing from "../../contextmd/ContextmdServing.ts";
import * as McpAppModelContext from "../../mcpApps/McpAppModelContext.ts";
import * as ClaudeAdapter from "../../orchestration-v2/Adapters/ClaudeAdapter.ts";
import * as CodexAdapter from "../../orchestration-v2/Adapters/CodexAdapter.ts";
import * as BareLaunch from "../../orchestration-v2/BareLaunch.ts";
import * as CheckpointService from "../../orchestration-v2/CheckpointService.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ContextHandoffService from "../../orchestration-v2/ContextHandoffService.ts";
import * as EffectOutbox from "../../orchestration-v2/EffectOutbox.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as EventStore from "../../orchestration-v2/EventStore.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProviderEventIngestor from "../../orchestration-v2/ProviderEventIngestor.ts";
import * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import * as ProviderTurnStartService from "../../orchestration-v2/ProviderTurnStartService.ts";
import * as ProviderTurnStartServiceTestkit from "../../../testkit/ProviderTurnStartFixtures.ts";
import * as RunExecutionService from "../../orchestration-v2/RunExecutionService.ts";
import * as RuntimePolicy from "../../orchestration-v2/RuntimePolicy.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadViewers from "../../orchestration-v2/ThreadViewers.ts";
import * as TurnItemPositionStore from "../../orchestration-v2/TurnItemPositionStore.ts";
import * as OrchestrationCommandReceipts from "../../persistence/OrchestrationCommandReceipts.ts";
import * as OrchestrationEventStore from "../../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as PreviewAgentActivity from "../../preview/PreviewAgentActivity.ts";
import * as ProviderAuthService from "../../provider/ProviderAuthService.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as ProviderUsageAnalytics from "../../telemetry/ProviderUsageAnalytics.ts";
import { ThreadWorktreeRestore } from "../../workspace/restoreMissingWorktree.ts";
import * as PromachosVoiceStore from "./PromachosVoiceStore.ts";
import { layerDelegateLaunchesTest } from "../../../testkit/DelegateLaunchesFixtures.ts";

const SPOKEN_FACT = "spoken-only-fact: launch-codename-aurora-77";
const DEFAULT_CLAUDE_SETTINGS = Schema.decodeSync(ClaudeSettings)({});

const makeTestLayer = (baseDir: string) => {
  const layerDb = SqlitePersistence.layerMemory;
  const layerConfig = ServerConfig.layerTest(baseDir, { prefix: "t3-voice-continuity-" });
  const layerSecrets = ServerSecretStore.layer.pipe(
    Layer.provide(layerConfig),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(NodeServices.layer),
  );
  const layerSettings = ServerSettings.layer.pipe(
    Layer.provide(layerSecrets),
    Layer.provideMerge(ManagedPolicy.layer),
    Layer.provideMerge(layerDb),
    Layer.provide(layerConfig),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(NodeServices.layer),
  );
  const layerEventInfra = Layer.mergeAll(
    OrchestrationEventStore.layer,
    OrchestrationCommandReceipts.layer,
  ).pipe(Layer.provide(layerDb));
  const layerEventStore = EventStore.layerFromOrchestrationEventStore.pipe(
    Layer.provide(layerEventInfra),
  );
  const layerReceipts = CommandReceiptStore.layerFromApplicationReceipts.pipe(
    Layer.provide(layerEventInfra),
  );
  const layerProjectionStore = ProjectionStore.layer.pipe(
    Layer.provide(NodeCrypto.layerDigest),
    Layer.provide(layerDb),
  );
  const layerStores = Layer.mergeAll(
    layerEventInfra,
    layerEventStore,
    layerProjectionStore,
    ProjectStore.layer,
    layerReceipts,
    EffectOutbox.layer,
    TurnItemPositionStore.layer,
  ).pipe(Layer.provide(layerDb));
  const layerEventSink = EventSink.layerFromStores.pipe(
    Layer.provide(Layer.merge(layerStores, ThreadViewers.layer)),
    Layer.provide(layerDb),
  );
  const layerVoiceStore = PromachosVoiceStore.layer.pipe(Layer.provide(layerDb));
  const layerContextHandoff = ContextHandoffService.layer.pipe(
    Layer.provide(Layer.mergeAll(IdAllocator.layer, layerProjectionStore, layerVoiceStore)),
    Layer.provide(layerConfig),
  );
  const layerRunExecution = RunExecutionService.layer.pipe(
    Layer.provide(layerDelegateLaunchesTest),
    Layer.provide(ThreadViewers.layer),
    Layer.provide(
      Layer.mergeAll(
        McpAppModelContext.layerEmpty,
        layerVoiceStore,
        PreviewAgentActivity.layer,
        Layer.mock(CheckpointService.CheckpointServiceV2)({ captureBaseline: () => Effect.void }),
        layerEventSink,
        IdAllocator.layer,
        Layer.mock(ProviderEventIngestor.ProviderEventIngestorV2)({
          ingestNormalized: () => Effect.succeed([]),
        }),
        TurnItemPositionStore.layer.pipe(Layer.provide(layerDb)),
        ThreadCommandExecutor.layer,
        layerSettings,
      ),
    ),
  );

  return Layer.mergeAll(
    layerDb,
    layerEventSink,
    layerVoiceStore,
    layerContextHandoff,
    layerRunExecution,
    layerProjectionStore,
    IdAllocator.layer,
    NodeCrypto.layerDigest,
  ).pipe(Layer.provideMerge(NodeCrypto.layer), Layer.provideMerge(NodeServices.layer));
};

function makeAppThread(threadId: ThreadId, now: DateTime.Utc): OrchestrationV2AppThread {
  return {
    id: threadId,
    projectId: ProjectId.make("proj-promachos"),
    title: "Promachos voice continuity",
    providerInstanceId: ProviderInstanceId.make("codex"),
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: {
      parentThreadId: null,
      rootThreadId: threadId,
      relationshipToParent: null,
    },
    forkedFrom: null,
    prismRole: "promachos",
    createdBy: "user",
    creationSource: "server",
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
}

function makeProviderThread(
  threadId: ThreadId,
  providerThreadId: ProviderThreadId,
  driver: ProviderDriverKind,
  instanceId: ProviderInstanceId,
  nativeId: string,
  now: DateTime.Utc,
): OrchestrationV2ProviderThread {
  return {
    id: providerThreadId,
    appThreadId: threadId,
    ownerNodeId: null,
    driver,
    providerInstanceId: instanceId,
    providerSessionId: ProviderSessionId.make(`ps-${providerThreadId}`),
    nativeThreadRef: { driver, nativeId, strength: "strong" },
    nativeConversationHeadRef: null,
    status: "active",
    firstRunOrdinal: 1,
    lastRunOrdinal: 1,
    handoffIds: [],
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
  };
}

describe("Promachos voice cross-provider appContext continuity (#1224)", () => {
  it.effect(
    "injects spoken-only fact into RunExecutionService turns, avoids same-session duplication, re-injects on failed-start retry and session switch, respects /clear and byte budget, and carries across fork handoff",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-voice-cont-" });
        const layer = makeTestLayer(baseDir);

        yield* Effect.gen(function* () {
          const voiceStore = yield* PromachosVoiceStore.PromachosVoiceStore;
          const eventSink = yield* EventSink.EventSinkV2;
          const ids = yield* IdAllocator.IdAllocatorV2;
          const runExec = yield* RunExecutionService.RunExecutionServiceV2;
          const handoffService = yield* ContextHandoffService.ContextHandoffServiceV2;

          const now = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 14, 0, 0));
          const threadId = ThreadId.make("thread-continuity-1");
          const appThread = makeAppThread(threadId, now);

          yield* eventSink.write({
            events: [
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("cont:create-thread"),
                }),
                type: "thread.created",
                threadId,
                occurredAt: now,
                payload: appThread,
              },
            ],
          });

          // Finalize Call 1 with a spoken-only fact that was NEVER typed in chat.
          const call1 = PromachosVoiceCallId.make("voice:call-1");
          yield* voiceStore.createCall({
            callId: call1,
            threadId,
            model: "gemini-4-live",
            voice: "Puck",
            language: "en-US",
            startedAt: IsoDateTime.make("2026-12-09T14:00:00.000Z"),
            afterRunOrdinal: 0,
          });
          yield* voiceStore.finalizeCall({
            callId: call1,
            title: "Launch codename",
            endedAt: IsoDateTime.make("2026-12-09T14:01:00.000Z"),
            durationSeconds: 60,
            endReason: "hangup",
            afterRunOrdinal: 0,
            receiptTurnItemId: TurnItemId.make("voice-call:call-1"),
            entries: [
              {
                id: "e1",
                speaker: "user",
                text: `Remember this for later: ${SPOKEN_FACT}`,
                timestamp: IsoDateTime.make("2026-12-09T14:00:20.000Z"),
              },
              {
                id: "e2",
                speaker: "assistant",
                text: "Got it, I will remember launch codename aurora-77.",
                timestamp: IsoDateTime.make("2026-12-09T14:00:35.000Z"),
              },
            ],
          });

          const recordedTurns: Array<ProviderAdapter.ProviderAdapterTurnInput> = [];
          let failNextStart = true;

          const makeFakeSession = (driver: ProviderDriverKind) =>
            ({
              driver,
              events: Stream.empty,
              ensureThread: () => Effect.die("unused"),
              startTurn: (input: ProviderAdapter.ProviderAdapterTurnInput) => {
                recordedTurns.push(input);
                if (failNextStart) {
                  failNextStart = false;
                  return Effect.fail(
                    new ProviderAdapter.ProviderAdapterTurnStartError({
                      driver,
                      threadId: input.threadId,
                      providerThreadId: input.providerThread.id,
                      runId: input.runId,
                      cause: new Error("simulated transient start failure"),
                    }),
                  );
                }
                return Effect.void;
              },
              interruptTurn: () => Effect.void,
              steerTurn: () => Effect.void,
              respondToRequest: () => Effect.void,
              close: Effect.void,
            }) as unknown as ProviderAdapter.ProviderAdapterSessionRuntime;

          const runTurnThroughExec = (params: {
            readonly runOrdinal: number;
            readonly providerThread: OrchestrationV2ProviderThread;
            readonly driver: ProviderDriverKind;
            readonly instanceId: ProviderInstanceId;
            readonly text: string;
          }) =>
            Effect.gen(function* () {
              const runId = RunId.make(`run-${params.runOrdinal}-${recordedTurns.length}`);
              const attemptId = RunAttemptId.make(`att-${runId}`);
              const rootNodeId = NodeId.make(`node-${runId}`);
              const msgId = MessageId.make(`msg-${runId}`);
              const scopeId = CheckpointScopeId.make(`scope-${runId}`);
              const run: OrchestrationV2Run = {
                id: runId,
                threadId,
                ordinal: params.runOrdinal,
                status: "running",
                userMessageId: msgId,
                modelSelection: { instanceId: params.instanceId, model: "test-model" },
                providerInstanceId: params.instanceId,
                providerThreadId: params.providerThread.id,
                rootNodeId,
                activeAttemptId: attemptId,
                requestedAt: now,
                startedAt: now,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              };
              const attempt: OrchestrationV2RunAttempt = {
                id: attemptId,
                runId,
                attemptOrdinal: 1,
                providerInstanceId: params.instanceId,
                providerThreadId: params.providerThread.id,
                providerTurnId: null,
                rootNodeId,
                reason: "initial",
                status: "running",
                startedAt: now,
                completedAt: null,
              };
              const rootNode: OrchestrationV2ExecutionNode = {
                id: rootNodeId,
                threadId,
                runId,
                parentNodeId: null,
                rootNodeId,
                kind: "root_turn",
                status: "running",
                countsForRun: true,
                providerThreadId: params.providerThread.id,
                providerTurnId: null,
                nativeItemRef: null,
                runtimeRequestId: null,
                checkpointScopeId: scopeId,
                startedAt: now,
                completedAt: null,
              };
              const checkpointScope: OrchestrationV2CheckpointScope = {
                id: scopeId,
                threadId,
                runId,
                nodeId: rootNodeId,
                parentScopeId: null,
                providerThreadId: params.providerThread.id,
                kind: "root_run",
                ordinalWithinParent: 0,
                advancesAppRunCount: true,
                cwd: baseDir,
                createdAt: now,
              };
              yield* runExec.startRootRun({
                commandId: CommandId.make(`cmd-${runId}`),
                appThread,
                providerSessionId: params.providerThread.providerSessionId!,
                run,
                attempt,
                attemptId,
                rootNode,
                providerThread: params.providerThread,
                providerTurnOrdinal: params.runOrdinal,
                checkpointScope,
                session: makeFakeSession(params.driver),
                modelSelection: run.modelSelection,
                runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                  runtimeMode: "full-access",
                  interactionMode: "default",
                  cwd: baseDir,
                }),
                message: {
                  messageId: msgId,
                  text: params.text,
                  attachments: [],
                  createdBy: "user",
                  creationSource: "server",
                },
              });
            });

          const ptCodex = makeProviderThread(
            threadId,
            ProviderThreadId.make("pt-codex-1"),
            ProviderDriverKind.make("codex"),
            ProviderInstanceId.make("codex"),
            "native-codex-1",
            now,
          );

          // 1. Failed-start attempt: carries spoken fact, fails to start -> MUST NOT mark delivered!
          yield* runTurnThroughExec({
            runOrdinal: 1,
            providerThread: ptCodex,
            driver: ProviderDriverKind.make("codex"),
            instanceId: ProviderInstanceId.make("codex"),
            text: "First attempt (will fail)",
          });
          assert.equal(recordedTurns.length, 1);
          assert.include(recordedTurns[0]!.appContext?.[0]?.text ?? "", SPOKEN_FACT);

          // 2. Retry on same session: still carries spoken fact and succeeds -> marks delivered!
          yield* runTurnThroughExec({
            runOrdinal: 1,
            providerThread: ptCodex,
            driver: ProviderDriverKind.make("codex"),
            instanceId: ProviderInstanceId.make("codex"),
            text: "Retry attempt (succeeds)",
          });
          assert.equal(recordedTurns.length, 2);
          assert.include(recordedTurns[1]!.appContext?.[0]?.text ?? "", SPOKEN_FACT);

          // 3. Second turn on SAME session: NO duplicate injection!
          yield* runTurnThroughExec({
            runOrdinal: 2,
            providerThread: ptCodex,
            driver: ProviderDriverKind.make("codex"),
            instanceId: ProviderInstanceId.make("codex"),
            text: "Follow-up on same Codex session",
          });
          assert.equal(recordedTurns.length, 3);
          assert.isUndefined(recordedTurns[2]!.appContext);

          // 4. Provider / model session switch (new providerThreadId -> Claude): RE-INJECTS spoken fact!
          const ptClaude = makeProviderThread(
            threadId,
            ProviderThreadId.make("pt-claude-2"),
            ProviderDriverKind.make("claudeAgent"),
            ProviderInstanceId.make("claudeAgent"),
            "native-claude-2",
            now,
          );
          yield* runTurnThroughExec({
            runOrdinal: 3,
            providerThread: ptClaude,
            driver: ProviderDriverKind.make("claudeAgent"),
            instanceId: ProviderInstanceId.make("claudeAgent"),
            text: "Switched to Claude: what was our codename?",
          });
          assert.equal(recordedTurns.length, 4);
          assert.include(recordedTurns[3]!.appContext?.[0]?.text ?? "", SPOKEN_FACT);

          // 5. Fresh-context boundary (/clear run ordinal 4): excludes call1 (afterRunOrdinal=0 < 4)!
          const clearRunId = RunId.make("run-clear-4");
          yield* eventSink.write({
            events: [
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("cont:clear-run"),
                }),
                type: "run.created",
                threadId,
                runId: clearRunId,
                occurredAt: now,
                payload: {
                  id: clearRunId,
                  threadId,
                  ordinal: 4,
                  status: "completed",
                  freshContext: true,
                  userMessageId: MessageId.make("msg-clear-4"),
                  modelSelection: {
                    instanceId: ProviderInstanceId.make("claudeAgent"),
                    model: "claude-sonnet",
                  },
                  providerInstanceId: ProviderInstanceId.make("claudeAgent"),
                  providerThreadId: ptClaude.id,
                  rootNodeId: NodeId.make("node-clear-4"),
                  activeAttemptId: null,
                  requestedAt: now,
                  startedAt: now,
                  completedAt: now,
                  checkpointId: null,
                  contextHandoffId: null,
                },
              },
            ],
          });

          const ptAfterClear = makeProviderThread(
            threadId,
            ProviderThreadId.make("pt-after-clear"),
            ProviderDriverKind.make("codex"),
            ProviderInstanceId.make("codex"),
            "native-after-clear",
            now,
          );
          const unseenAfterClear = yield* voiceStore.listUnseenForProvider({
            threadId,
            providerThreadId: ptAfterClear.id,
            nativeThreadId: "native-after-clear",
          });
          assert.equal(unseenAfterClear.entries.length, 0);

          // A new voice call finalized AFTER /clear (afterRunOrdinal=4) IS included!
          const call2 = PromachosVoiceCallId.make("voice:call-2");
          yield* voiceStore.createCall({
            callId: call2,
            threadId,
            model: "gemini-4-live",
            voice: "Puck",
            language: "auto",
            startedAt: IsoDateTime.make("2026-12-09T14:10:00.000Z"),
            afterRunOrdinal: 4,
          });
          yield* voiceStore.finalizeCall({
            callId: call2,
            title: "Post-clear sync",
            endedAt: IsoDateTime.make("2026-12-09T14:11:00.000Z"),
            durationSeconds: 60,
            endReason: "hangup",
            afterRunOrdinal: 4,
            receiptTurnItemId: TurnItemId.make("voice-call:call-2"),
            entries: [
              {
                id: "e3",
                speaker: "user",
                text: "Older utterance that gets trimmed when byte budget is tiny.",
                timestamp: IsoDateTime.make("2026-12-09T14:10:10.000Z"),
              },
              {
                id: "e4",
                speaker: "user",
                text: "Newest fact: deploy-window-tuesday",
                timestamp: IsoDateTime.make("2026-12-09T14:10:40.000Z"),
              },
            ],
          });

          // Bounded byte budget keeps newest spoken fact within maxBytes.
          const bounded = yield* voiceStore.listUnseenForProvider({
            threadId,
            providerThreadId: ptAfterClear.id,
            nativeThreadId: "native-after-clear",
            maxBytes: 160,
          });
          assert.equal(bounded.entries.length, 1);
          assert.isAtMost(Buffer.byteLength(bounded.entries[0]!.text, "utf8"), 160);
          assert.include(bounded.entries[0]!.text, "deploy-window-tuesday");

          // 6. Fork handoff carries finalized voice call transcript from source thread to forked thread.
          const forkedThreadId = ThreadId.make("thread-forked-child");
          yield* eventSink.write({
            events: [
              {
                id: yield* ids.allocate.event({
                  threadId: forkedThreadId,
                  commandId: CommandId.make("cont:create-fork"),
                }),
                type: "thread.created",
                threadId: forkedThreadId,
                occurredAt: now,
                payload: makeAppThread(forkedThreadId, now),
              },
            ],
          });
          const forkHandoff = yield* handoffService.prepareForkDelta({
            sourceThreadId: threadId,
            targetThreadId: forkedThreadId,
            targetRunId: RunId.make("run-fork-1"),
            transferId: ContextTransferId.make("transfer-fork-1"),
            fromProviderThreadIds: [ptCodex.id],
            toProviderThreadId: ProviderThreadId.make("pt-fork-1"),
            fromProviderInstanceId: ProviderInstanceId.make("codex"),
            toProviderInstanceId: ProviderInstanceId.make("claudeAgent"),
            coveredRunOrdinals: { from: 1, to: 1 },
            deltaItems: [
              {
                id: TurnItemId.make("voice-call:call-1"),
                threadId,
                runId: null,
                nodeId: null,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                status: "completed",
                title: "Launch codename",
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                type: "system_notice",
                message: "Launch codename · 01:00",
                voiceCallReceipt: {
                  callId: call1,
                  title: "Launch codename",
                  durationSeconds: 60,
                  startedAt: IsoDateTime.make("2026-12-09T14:00:00.000Z"),
                  endedAt: IsoDateTime.make("2026-12-09T14:01:00.000Z"),
                  entryCount: 2,
                },
              },
            ],
            createdAt: now,
          });
          assert.isTrue(
            forkHandoff.history?.messages.some((msg) => msg.text.includes(SPOKEN_FACT)) ?? false,
          );
        }).pipe(Effect.provide(layer));
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
  );

  it.effect(
    "delivers spoken-only fact in real outgoing provider inputs across Codex, Claude, and ACP adapters",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-voice-adapters-" });
        const layerDb = SqlitePersistence.layerMemory;
        const layerVoice = PromachosVoiceStore.layer.pipe(Layer.provide(layerDb));

        const appContext = yield* Effect.gen(function* () {
          const store = yield* PromachosVoiceStore.PromachosVoiceStore;
          const threadId = ThreadId.make("thread-adapter-proof");
          const callId = PromachosVoiceCallId.make("voice:adapter-call-1");
          yield* store.createCall({
            callId,
            threadId,
            model: "gemini-4-live",
            voice: "Puck",
            language: "auto",
            startedAt: IsoDateTime.make("2026-12-09T15:00:00.000Z"),
            afterRunOrdinal: 0,
          });
          yield* store.finalizeCall({
            callId,
            title: "Architecture review",
            endedAt: IsoDateTime.make("2026-12-09T15:01:30.000Z"),
            durationSeconds: 90,
            endReason: "hangup",
            afterRunOrdinal: 0,
            receiptTurnItemId: TurnItemId.make("voice-call:adapter-1"),
            entries: [
              {
                id: "e1",
                speaker: "user",
                text: `Use ${SPOKEN_FACT} for the rollout.`,
                timestamp: IsoDateTime.make("2026-12-09T15:00:15.000Z"),
              },
            ],
          });
          return (yield* store.listUnseenForProvider({
            threadId,
            providerThreadId: ProviderThreadId.make("pt-any"),
            nativeThreadId: "native-any",
          })).entries;
        }).pipe(Effect.provide(layerVoice));

        assert.equal(appContext.length, 1);
        const expectedKey = appContext[0]!.key;
        assert.isTrue(expectedKey.startsWith("promachos_voice_"));

        // Verify Codex adapter outgoing turn/start params carry untrusted appContext.
        const codexParams = yield* CodexAdapter.buildCodexTurnStartParams({
          nativeThreadId: "native-codex-voice",
          codexInput: [{ type: "text", text: "What codename did we pick?" }],
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: baseDir },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          appContext,
        });
        assert.deepEqual(codexParams.additionalContext?.[expectedKey], {
          kind: "untrusted",
          value: appContext[0]!.text,
        });
        assert.include(codexParams.additionalContext?.[expectedKey]?.value ?? "", SPOKEN_FACT);

        // Verify Claude adapter outgoing SDKUserMessage embeds external appContext block.
        const claudeMessages: Array<string> = [];
        const claudeInbound = yield* Queue.unbounded<unknown>();
        const idAllocator = yield* IdAllocator.IdAllocatorV2.pipe(
          Effect.provide(IdAllocator.layer),
        );
        const random = yield* SecureRandom.SecureRandom.pipe(Effect.provide(NodeCrypto.layer));
        const claudeAdapter = yield* ClaudeAdapter.makeClaudeAdapter({
          instanceId: ClaudeAdapter.CLAUDE_DEFAULT_INSTANCE_ID,
          settings: DEFAULT_CLAUDE_SETTINGS,
          environment: {},
          attachmentsDir: baseDir,
          fileSystem: fs,
          path: pathSvc,
          random,
          idAllocator,
          queryRunner: {
            allocateSessionId: Effect.succeed("native-claude-voice-1"),
            open: () =>
              Effect.succeed({
                messages: Stream.fromQueue(claudeInbound) as never,
                offer: (msg) =>
                  Effect.sync(() => {
                    const content = msg.message.content;
                    const flat =
                      typeof content === "string"
                        ? content
                        : content
                            .map((block) => (block.type === "text" ? block.text : ""))
                            .join("\n");
                    claudeMessages.push(flat);
                  }),
                setModel: () => Effect.void,
                applyFlagSettings: () => Effect.void,
                setPermissionMode: () => Effect.void,
                renameSession: () => Effect.void,
                hasListeningServer: Effect.succeed(false),
                backgroundTasks: () => Effect.succeed(false),
                mcpServerStatus: Effect.succeed([]),
                readMcpResource: () => Effect.die("unused"),
                callMcpTool: () => Effect.die("unused"),
                mcpAuthenticate: () => Effect.die("unused"),
                mcpSubmitOAuthCallbackUrl: () => Effect.die("unused"),
                reconnectMcpServer: () => Effect.die("unused"),
                listPermissionRules: Effect.die("unused"),
                stopTask: () => Effect.void,
                interrupt: Effect.void,
                close: Effect.void,
              }),
            forkSession: () => Effect.die("unused"),
            subagentLaunchToolUseId: () => Effect.succeed(null),
            subagentModel: () => Effect.succeed(null),
            assertComplete: Effect.void,
          },
        });
        const claudeThreadId = ThreadId.make("thread-claude-voice-proof");
        const claudeRuntimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: baseDir,
        });
        const claudeSelection = {
          instanceId: ClaudeAdapter.CLAUDE_DEFAULT_INSTANCE_ID,
          model: "claude-sonnet-4-5",
        } as const;
        const claudeSession = yield* claudeAdapter.openSession({
          threadId: claudeThreadId,
          providerSessionId: ProviderSessionId.make("ps-claude-voice"),
          modelSelection: claudeSelection,
          runtimePolicy: claudeRuntimePolicy,
        });
        const claudeProviderThread = yield* claudeSession.ensureThread({
          threadId: claudeThreadId,
          modelSelection: claudeSelection,
          runtimePolicy: claudeRuntimePolicy,
        });
        const now = yield* DateTime.now;
        yield* claudeSession.startTurn({
          appThread: makeAppThread(claudeThreadId, now),
          threadId: claudeThreadId,
          runId: RunId.make("run-claude-voice-1"),
          runOrdinal: 1,
          providerTurnOrdinal: 1,
          attemptId: RunAttemptId.make("att-claude-voice-1"),
          rootNodeId: NodeId.make("node-claude-voice-1"),
          providerThread: claudeProviderThread,
          modelSelection: claudeSelection,
          runtimePolicy: claudeRuntimePolicy,
          message: {
            messageId: MessageId.make("msg-claude-voice-1"),
            text: "What codename did we pick?",
            attachments: [],
            createdBy: "user",
            creationSource: "server",
          },
          appContext,
        });
        assert.equal(claudeMessages.length, 1);
        assert.include(claudeMessages[0]!, `<external_${expectedKey}`);
        assert.include(claudeMessages[0]!, SPOKEN_FACT);

        // Verify ACP adapter outgoing session/prompt embeds external appContext block.
        const acpPrompts: Array<string> = [];
        const acpDriver = ProviderDriverKind.make("grok");
        const acpInstanceId = ProviderInstanceId.make("grok");
        const acpThreadId = ThreadId.make("thread-acp-voice-proof");
        const fakeAcpRuntime: AcpSessionRuntime.AcpSessionRuntime["Service"] = {
          handleRequestPermission: () => Effect.void,
          handleElicitation: () => Effect.void,
          handleMcpConnect: () => Effect.void,
          handleMcpMessage: () => Effect.void,
          handleMcpDisconnect: () => Effect.void,
          handleMcpNotification: () => Effect.void,
          handleReadTextFile: () => Effect.void,
          handleWriteTextFile: () => Effect.void,
          handleCreateTerminal: () => Effect.void,
          handleTerminalOutput: () => Effect.void,
          handleTerminalWaitForExit: () => Effect.void,
          handleTerminalKill: () => Effect.void,
          handleTerminalRelease: () => Effect.void,
          handleSessionUpdate: () => Effect.void,
          handleElicitationComplete: () => Effect.void,
          handleUnknownExtRequest: () => Effect.void,
          handleUnknownExtNotification: () => Effect.void,
          handleExtRequest: () => Effect.void,
          handleExtNotification: () => Effect.void,
          initialize: () =>
            Effect.succeed({
              protocolVersion: 1,
              agentCapabilities: {},
              authMethods: [],
            }),
          start: () =>
            Effect.succeed({
              sessionId: "native-acp-voice-1",
              initializeResult: { protocolVersion: 1, agentCapabilities: {}, authMethods: [] },
              sessionSetupResult: { sessionId: "native-acp-voice-1" },
              modelConfigId: undefined,
            }),
          getEvents: () => Stream.empty,
          drainEvents: Effect.void,
          getModeState: Effect.undefined,
          getConfigOptions: Effect.succeed([]),
          configOptionChanges: Stream.empty,
          newSession: () =>
            Effect.succeed({
              sessionId: "native-acp-voice-2",
              initializeResult: { protocolVersion: 1, agentCapabilities: {}, authMethods: [] },
              sessionSetupResult: { sessionId: "native-acp-voice-2" },
              modelConfigId: undefined,
            }),
          loadSession: () => Effect.die("unused"),
          resumeSession: () => Effect.die("unused"),
          forkSession: () => Effect.die("unused"),
          listSessions: () => Effect.succeed({ sessions: [] }),
          setSessionMode: () => Effect.void,
          setConfigOption: () => Effect.succeed({ configOptions: [] }),
          setModel: () => Effect.void,
          prompt: (
            payload: {
              readonly prompt: ReadonlyArray<{ readonly type: string; readonly text?: string }>;
            },
            promptOptions?: { readonly dispatched?: Deferred.Deferred<void> },
          ) =>
            Effect.gen(function* () {
              acpPrompts.push(
                payload.prompt
                  .flatMap((block) =>
                    block.type === "text" && typeof block.text === "string" ? [block.text] : [],
                  )
                  .join("\n"),
              );
              if (promptOptions?.dispatched) {
                yield* Deferred.succeed(promptOptions.dispatched, undefined);
              }
              return { stopReason: "end_turn" as const };
            }),
          cancel: Effect.void,
          sendExtRequest: () => Effect.die("unused"),
          sendExtNotification: () => Effect.void,
          stop: Effect.void,
        } as unknown as AcpSessionRuntime.AcpSessionRuntime["Service"];

        const selfInvocation = yield* resolveSelfInvocation();
        const acpAdapter = yield* AcpAdapter.makeAcpAdapter({
          instanceId: acpInstanceId,
          flavor: {
            driver: acpDriver,
            capabilities: AcpAdapter.AcpProviderCapabilities,
            makeRuntime: () => Effect.succeed(fakeAcpRuntime),
          },
          selfInvocation,
        });
        const acpRuntimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: baseDir,
        });
        const acpSelection = { instanceId: acpInstanceId, model: "default" } as const;
        const acpSession = yield* acpAdapter.openSession({
          threadId: acpThreadId,
          providerSessionId: ProviderSessionId.make("ps-acp-voice"),
          modelSelection: acpSelection,
          runtimePolicy: acpRuntimePolicy,
        });
        const acpProviderThread = yield* acpSession.ensureThread({
          threadId: acpThreadId,
          modelSelection: acpSelection,
          runtimePolicy: acpRuntimePolicy,
        });
        yield* acpSession.startTurn({
          appThread: makeAppThread(acpThreadId, now),
          threadId: acpThreadId,
          runId: RunId.make("run-acp-voice-1"),
          runOrdinal: 1,
          providerTurnOrdinal: 1,
          attemptId: RunAttemptId.make("att-acp-voice-1"),
          rootNodeId: NodeId.make("node-acp-voice-1"),
          providerThread: acpProviderThread,
          modelSelection: acpSelection,
          runtimePolicy: acpRuntimePolicy,
          message: {
            messageId: MessageId.make("msg-acp-voice-1"),
            text: "What codename did we pick?",
            attachments: [],
            createdBy: "user",
            creationSource: "server",
          },
          appContext,
        });
        yield* acpSession.events.pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runDrain,
        );
        assert.equal(acpPrompts.length, 1);
        assert.include(acpPrompts[0]!, `<external_${expectedKey}`);
        assert.include(acpPrompts[0]!, SPOKEN_FACT);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
            McpProviderSessions.layer,
            TestProviderHost.layer().pipe(
              Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
            ),
          ),
        ),
      ),
  );

  it.effect(
    "recomputes unseen voice calls for fresh replacement native session when ProviderTurnStartService recovers a lost session",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-voice-recovery-" });

        const driver = ProviderDriverKind.make("grok");
        const instanceId = ProviderInstanceId.make("grok");
        const threadId = ThreadId.make("thread-recovery-voice");
        const providerThreadId = ProviderThreadId.make("pt-recovery-1");
        const providerSessionId = ProviderSessionId.make("ps-recovery-1");
        const now = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 16, 0, 0));

        const capturedStarts: Array<{
          readonly nativeThreadId: string | null | undefined;
          readonly appContext: ProviderAdapter.ProviderAdapterTurnInput["appContext"];
        }> = [];
        let generation = 0;

        const ptSessionA = makeProviderThread(
          threadId,
          providerThreadId,
          driver,
          instanceId,
          "native-session-A",
          now,
        );
        const fakeSession = {
          driver,
          providerSession: {
            id: providerSessionId,
            driver,
            providerInstanceId: instanceId,
            status: "ready" as const,
            cwd: baseDir,
            model: "default",
            capabilities: AcpAdapter.AcpProviderCapabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.empty,
          resumeThread: () => Effect.succeed(ptSessionA),
          ensureThread: (input: { readonly forceNewNativeThread?: boolean }) =>
            Effect.sync(() => {
              if (input.forceNewNativeThread) {
                generation += 1;
              }
              const nativeId =
                generation === 0 ? "native-session-A" : `native-session-B-${generation}`;
              return {
                id: providerThreadId,
                appThreadId: threadId,
                ownerNodeId: null,
                driver,
                providerInstanceId: instanceId,
                providerSessionId,
                nativeThreadRef: { driver, nativeId, strength: "strong" as const },
                nativeConversationHeadRef: null,
                status: "active" as const,
                firstRunOrdinal: 1,
                lastRunOrdinal: 1,
                handoffIds: [],
                forkedFrom: null,
                createdAt: now,
                updatedAt: now,
              } satisfies OrchestrationV2ProviderThread;
            }),
          startTurn: (input: ProviderAdapter.ProviderAdapterTurnInput) => {
            const nativeThreadId = input.providerThread.nativeThreadRef?.nativeId;
            capturedStarts.push({ nativeThreadId, appContext: input.appContext });
            if (nativeThreadId === "native-session-A") {
              return Effect.fail(
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver,
                  threadId: input.threadId,
                  providerThreadId: input.providerThread.id,
                  runId: input.runId,
                  cause: new EffectAcpErrors.AcpTransportError({
                    detail: "native session A lost during session/load",
                    cause: new Error("lost"),
                  }),
                }),
              );
            }
            return Effect.void;
          },
          interruptTurn: () => Effect.void,
          steerTurn: () => Effect.void,
          respondToRequest: () => Effect.void,
          close: Effect.void,
        } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime;

        const layerDb = SqlitePersistence.layerMemory;
        const layerConfig = ServerConfig.layerTest(baseDir, { prefix: "t3-voice-rec-" });
        const layerSecrets = ServerSecretStore.layer.pipe(
          Layer.provide(layerConfig),
          Layer.provide(NodeCrypto.layer),
          Layer.provide(NodeServices.layer),
        );
        const layerSettings = ServerSettings.layer.pipe(
          Layer.provide(layerSecrets),
          Layer.provideMerge(ManagedPolicy.layer),
          Layer.provideMerge(layerDb),
          Layer.provide(layerConfig),
          Layer.provide(NodeCrypto.layer),
          Layer.provide(NodeServices.layer),
        );
        const layerEventInfra = Layer.mergeAll(
          OrchestrationEventStore.layer,
          OrchestrationCommandReceipts.layer,
        ).pipe(Layer.provide(layerDb));
        const layerEventStore = EventStore.layerFromOrchestrationEventStore.pipe(
          Layer.provide(layerEventInfra),
        );
        const layerReceipts = CommandReceiptStore.layerFromApplicationReceipts.pipe(
          Layer.provide(layerEventInfra),
        );
        const layerProjectionStore = ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provide(layerDb),
        );
        const layerStores = Layer.mergeAll(
          layerEventInfra,
          layerEventStore,
          layerProjectionStore,
          ProjectStore.layer,
          layerReceipts,
          EffectOutbox.layer,
          TurnItemPositionStore.layer,
        ).pipe(Layer.provide(layerDb));
        const layerEventSink = EventSink.layerFromStores.pipe(
          Layer.provide(Layer.merge(layerStores, ThreadViewers.layer)),
          Layer.provide(layerDb),
        );
        const layerVoiceStore = PromachosVoiceStore.layer.pipe(Layer.provide(layerDb));
        const layerContextHandoff = ContextHandoffService.layer.pipe(
          Layer.provide(Layer.mergeAll(IdAllocator.layer, layerProjectionStore, layerVoiceStore)),
          Layer.provide(layerConfig),
        );
        const layerRunExecution = RunExecutionService.layer.pipe(
          Layer.provide(layerDelegateLaunchesTest),
          Layer.provide(ThreadViewers.layer),
          Layer.provide(
            Layer.mergeAll(
              McpAppModelContext.layerEmpty,
              layerVoiceStore,
              PreviewAgentActivity.layer,
              Layer.mock(CheckpointService.CheckpointServiceV2)({
                captureBaseline: () => Effect.void,
              }),
              layerEventSink,
              IdAllocator.layer,
              Layer.mock(ProviderEventIngestor.ProviderEventIngestorV2)({
                ingestNormalized: () => Effect.succeed([]),
              }),
              TurnItemPositionStore.layer.pipe(Layer.provide(layerDb)),
              ThreadCommandExecutor.layer,
              layerSettings,
            ),
          ),
        );
        const layerTurnStart = ProviderTurnStartService.layer.pipe(
          Layer.provide(layerDelegateLaunchesTest),
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(BareLaunch.BareLaunch)({}),
              layerContextHandoff,
              layerVoiceStore,
              layerEventSink,
              IdAllocator.layer,
              layerStores,
              layerRunExecution,
              layerConfig,
              layerSettings,
              ProviderTurnStartServiceTestkit.layer,
              Layer.mock(ProviderAuthService.ProviderAuthService)({
                tryHandlePromptCommand: () => Effect.succeed(false),
              }),
              Layer.mock(ProviderUsageAnalytics.ProviderTurnAnalytics)({}),
              Layer.mock(ContextmdServing.ContextmdServing)({
                stageSessionInstructions: () =>
                  Effect.succeed({ reservation: null, text: undefined }),
                releaseSessionInstructions: () => Effect.void,
                recordInstallations: () => Effect.void,
                attachSessionInstructions: () => Effect.void,
                nativeSessionRegistered: () => Effect.succeed(false),
              }),
              Layer.mock(RuntimePolicy.RuntimePolicyV2)({
                resolve: () =>
                  Effect.succeed(
                    ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                      runtimeMode: "full-access",
                      interactionMode: "default",
                      cwd: baseDir,
                    }),
                  ),
              }),
              Layer.mock(ThreadWorktreeRestore)({
                markSetupPending: () => Effect.void,
                pendingSetup: () => Effect.undefined,
                setupDone: () => Effect.void,
                runSetupOnce: (_worktreePath, setup) => setup,
              }),
              Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({
                open: () => Effect.succeed(fakeSession),
                holdForTurnStart: (_input, effect) => effect,
              }),
            ).pipe(
              Layer.provideMerge(
                Layer.mergeAll(NodeCrypto.layer, NodeCrypto.layerDigest, NodeServices.layer),
              ),
            ),
          ),
        );

        const layerAll = Layer.mergeAll(
          layerDb,
          layerEventSink,
          layerVoiceStore,
          layerProjectionStore,
          layerTurnStart,
          IdAllocator.layer,
        ).pipe(
          Layer.provideMerge(
            Layer.mergeAll(NodeCrypto.layer, NodeCrypto.layerDigest, NodeServices.layer),
          ),
        );

        yield* Effect.gen(function* () {
          const voiceStore = yield* PromachosVoiceStore.PromachosVoiceStore;
          const eventSink = yield* EventSink.EventSinkV2;
          const ids = yield* IdAllocator.IdAllocatorV2;
          const turnStart = yield* ProviderTurnStartService.ProviderTurnStartServiceV2;

          const appThread: OrchestrationV2AppThread = {
            ...makeAppThread(threadId, now),
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "default" },
            activeProviderThreadId: providerThreadId,
          };
          const ptSessionA = makeProviderThread(
            threadId,
            providerThreadId,
            driver,
            instanceId,
            "native-session-A",
            now,
          );
          const run2Id = RunId.make("run-recover-2");
          const attempt2Id = RunAttemptId.make("att-recover-2");
          const rootNode2Id = NodeId.make("node-recover-2");
          const scope2Id = CheckpointScopeId.make("scope-recover-2");
          const msg2Id = MessageId.make("msg-recover-2");

          yield* eventSink.write({
            events: [
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("rec:thread"),
                }),
                type: "thread.created",
                threadId,
                occurredAt: now,
                payload: appThread,
              },
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("rec:pt"),
                }),
                type: "provider-thread.updated",
                threadId,
                occurredAt: now,
                payload: ptSessionA,
              },
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("rec:run2"),
                }),
                type: "run.created",
                threadId,
                runId: run2Id,
                occurredAt: now,
                payload: {
                  id: run2Id,
                  threadId,
                  ordinal: 2,
                  status: "starting",
                  userMessageId: msg2Id,
                  modelSelection: { instanceId, model: "default" },
                  providerInstanceId: instanceId,
                  providerThreadId,
                  rootNodeId: rootNode2Id,
                  activeAttemptId: attempt2Id,
                  requestedAt: now,
                  startedAt: now,
                  completedAt: null,
                  checkpointId: null,
                  contextHandoffId: null,
                },
              },
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("rec:scope2"),
                }),
                type: "checkpoint-scope.created",
                threadId,
                runId: run2Id,
                occurredAt: now,
                payload: {
                  id: scope2Id,
                  threadId,
                  runId: run2Id,
                  nodeId: rootNode2Id,
                  parentScopeId: null,
                  providerThreadId,
                  kind: "root_run",
                  ordinalWithinParent: 0,
                  advancesAppRunCount: true,
                  cwd: baseDir,
                  createdAt: now,
                },
              },
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("rec:node2"),
                }),
                type: "node.updated",
                threadId,
                runId: run2Id,
                nodeId: rootNode2Id,
                occurredAt: now,
                payload: {
                  id: rootNode2Id,
                  threadId,
                  runId: run2Id,
                  parentNodeId: null,
                  rootNodeId: rootNode2Id,
                  kind: "root_turn",
                  status: "pending",
                  countsForRun: true,
                  providerThreadId,
                  providerTurnId: null,
                  nativeItemRef: null,
                  runtimeRequestId: null,
                  checkpointScopeId: scope2Id,
                  startedAt: now,
                  completedAt: null,
                },
              },
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("rec:att2"),
                }),
                type: "run-attempt.updated",
                threadId,
                runId: run2Id,
                occurredAt: now,
                payload: {
                  id: attempt2Id,
                  runId: run2Id,
                  attemptOrdinal: 1,
                  providerInstanceId: instanceId,
                  providerThreadId,
                  providerTurnId: null,
                  rootNodeId: rootNode2Id,
                  reason: "initial",
                  status: "pending",
                  startedAt: now,
                  completedAt: null,
                },
              },
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("rec:msg2"),
                }),
                type: "message.updated",
                threadId,
                runId: run2Id,
                occurredAt: now,
                payload: {
                  id: msg2Id,
                  threadId,
                  runId: run2Id,
                  nodeId: rootNode2Id,
                  role: "user",
                  text: "Continue using the codename we agreed in voice.",
                  attachments: [],
                  streaming: false,
                  createdBy: "user",
                  creationSource: "server",
                  createdAt: now,
                  updatedAt: now,
                },
              },
            ],
          });

          // Finalize voice call AND mark it ALREADY delivered to session A!
          const callId = PromachosVoiceCallId.make("voice:recovery-call-1");
          yield* voiceStore.createCall({
            callId,
            threadId,
            model: "gemini-4-live",
            voice: "Puck",
            language: "auto",
            startedAt: IsoDateTime.make("2026-12-09T15:55:00.000Z"),
            afterRunOrdinal: 0,
          });
          yield* voiceStore.finalizeCall({
            callId,
            title: "Codename confirmation",
            endedAt: IsoDateTime.make("2026-12-09T15:56:00.000Z"),
            durationSeconds: 60,
            endReason: "hangup",
            afterRunOrdinal: 0,
            receiptTurnItemId: TurnItemId.make("voice-call:recovery-1"),
            entries: [
              {
                id: "e-rec-1",
                speaker: "user",
                text: `Confirmed: ${SPOKEN_FACT}`,
                timestamp: IsoDateTime.make("2026-12-09T15:55:30.000Z"),
              },
            ],
          });
          yield* voiceStore.markDelivered({
            callIds: [callId],
            providerThreadId,
            nativeThreadId: "native-session-A",
          });

          // Start run 2: session A fails as lost -> recovery creates session B -> MUST inject SPOKEN_FACT!
          yield* turnStart.start({ threadId, runId: run2Id });

          assert.equal(capturedStarts.length, 2);
          assert.equal(capturedStarts[0]!.nativeThreadId, "native-session-A");
          assert.isUndefined(capturedStarts[0]!.appContext);

          assert.equal(capturedStarts[1]!.nativeThreadId, "native-session-B-1");
          assert.isDefined(capturedStarts[1]!.appContext);
          assert.include(capturedStarts[1]!.appContext?.[0]?.text ?? "", SPOKEN_FACT);

          // Verify delivery was recorded for replacement session B so a subsequent turn won't duplicate it!
          const unseenAfterRecovery = yield* voiceStore.listUnseenForProvider({
            threadId,
            providerThreadId,
            nativeThreadId: "native-session-B-1",
          });
          assert.equal(unseenAfterRecovery.entries.length, 0);
        }).pipe(Effect.provide(layerAll));
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "bounds SQLite reads newest-first when many historical finalized voice calls exist on a thread",
    () =>
      Effect.gen(function* () {
        let voiceCallRowsFetched = 0;
        let voiceCallBatchQueries = 0;

        const layerDb = SqlitePersistence.layerMemory;
        const layerInstrumentedSql = Layer.effect(
          SqlClient.SqlClient,
          Effect.map(SqlClient.SqlClient, (baseSql) => {
            return new Proxy(baseSql, {
              apply(target, thisArg, argArray) {
                const queryEffect = Reflect.apply(target, thisArg, argArray) as Effect.Effect<
                  ReadonlyArray<Record<string, unknown>>,
                  SqlError.SqlError
                >;
                const strings = argArray[0];
                const sqlText = Array.isArray(strings) ? strings.join("?") : "";
                if (sqlText.includes("FROM fork_promachos_voice_calls")) {
                  return Effect.tap(queryEffect, (rows) =>
                    Effect.sync(() => {
                      if (Array.isArray(rows)) {
                        voiceCallBatchQueries += 1;
                        voiceCallRowsFetched += rows.length;
                      }
                    }),
                  );
                }
                return queryEffect;
              },
            });
          }),
        ).pipe(Layer.provide(layerDb));

        const layerVoice = PromachosVoiceStore.layer.pipe(Layer.provide(layerInstrumentedSql));

        yield* Effect.gen(function* () {
          const store = yield* PromachosVoiceStore.PromachosVoiceStore;
          const threadId = ThreadId.make("thread-many-calls");

          // Seed 40 historical finalized voice calls on the same thread.
          for (let i = 1; i <= 40; i += 1) {
            const callId = PromachosVoiceCallId.make(`voice:hist-${String(i).padStart(2, "0")}`);
            const minute = String(i).padStart(2, "0");
            const startedAt = IsoDateTime.make(`2026-12-09T10:${minute}:00.000Z`);
            const endedAt = IsoDateTime.make(`2026-12-09T10:${minute}:30.000Z`);
            yield* store.createCall({
              callId,
              threadId,
              model: "gemini-4-live",
              voice: "Puck",
              language: "auto",
              startedAt,
              afterRunOrdinal: 0,
            });
            yield* store.finalizeCall({
              callId,
              title: `Historical call ${i}`,
              endedAt,
              durationSeconds: 30,
              endReason: "hangup",
              afterRunOrdinal: 0,
              receiptTurnItemId: TurnItemId.make(`voice-call:hist-${i}`),
              entries: [
                {
                  id: `e-${i}`,
                  speaker: "user",
                  text: `Spoken payload number ${i}: ${"x".repeat(120)}`,
                  timestamp: startedAt,
                },
              ],
            });
          }

          voiceCallRowsFetched = 0;
          voiceCallBatchQueries = 0;

          const result = yield* store.listUnseenForProvider({
            threadId,
            providerThreadId: ProviderThreadId.make("pt-bounded"),
            nativeThreadId: "native-bounded",
            maxBytes: 260,
          });

          assert.equal(result.entries.length, 1);
          assert.include(result.entries[0]!.text, "Spoken payload number 40");
          assert.isAtMost(Buffer.byteLength(result.entries[0]!.text, "utf8"), 260);
          // Must fetch at most one bounded batch (8 rows), never all 40 historical rows!
          assert.equal(voiceCallBatchQueries, 1);
          assert.isAtMost(voiceCallRowsFetched, 8);
        }).pipe(Effect.provide(layerVoice));
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "uses SQLite 3.51.0-compatible split boundary lookups (no correlated ORDER BY) and keeps speech across scheduled freshContext runs while clearing on manual /clear",
    () =>
      Effect.gen(function* () {
        const boundarySqlStatements: string[] = [];
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-voice-sql351-" });

        const layerDb = SqlitePersistence.layerMemory;
        const layerInstrumentedSql = Layer.effect(
          SqlClient.SqlClient,
          Effect.map(SqlClient.SqlClient, (baseSql) => {
            return new Proxy(baseSql, {
              apply(target, thisArg, argArray) {
                const strings = argArray[0];
                const sqlText = Array.isArray(strings) ? strings.join("?") : "";
                if (sqlText.includes("FROM orchestration_v2_projection_runs AS b")) {
                  boundarySqlStatements.push(sqlText);
                }
                return Reflect.apply(target, thisArg, argArray);
              },
            });
          }),
        ).pipe(Layer.provide(layerDb));

        const layerEventInfra = Layer.mergeAll(
          OrchestrationEventStore.layer,
          OrchestrationCommandReceipts.layer,
        ).pipe(Layer.provide(layerDb));
        const layerEventStore = EventStore.layerFromOrchestrationEventStore.pipe(
          Layer.provide(layerEventInfra),
        );
        const layerReceipts = CommandReceiptStore.layerFromApplicationReceipts.pipe(
          Layer.provide(layerEventInfra),
        );
        const layerProjectionStore = ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provide(layerDb),
        );
        const layerStores = Layer.mergeAll(
          layerEventInfra,
          layerEventStore,
          layerProjectionStore,
          ProjectStore.layer,
          layerReceipts,
          EffectOutbox.layer,
          TurnItemPositionStore.layer,
        ).pipe(Layer.provide(layerDb));
        const layerEventSink = EventSink.layerFromStores.pipe(
          Layer.provide(Layer.merge(layerStores, ThreadViewers.layer)),
          Layer.provide(layerDb),
        );
        const layerVoice = PromachosVoiceStore.layer.pipe(Layer.provide(layerInstrumentedSql));
        const layerAll = Layer.mergeAll(
          layerDb,
          layerEventSink,
          layerVoice,
          IdAllocator.layer,
        ).pipe(
          Layer.provideMerge(
            Layer.mergeAll(NodeCrypto.layer, NodeCrypto.layerDigest, NodeServices.layer),
          ),
        );

        yield* Effect.gen(function* () {
          const store = yield* PromachosVoiceStore.PromachosVoiceStore;
          const eventSink = yield* EventSink.EventSinkV2;
          const ids = yield* IdAllocator.IdAllocatorV2;
          const now = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 17, 0, 0));
          const threadId = ThreadId.make(`thread-sql351-${baseDir.slice(-6)}`);
          const ptId = ProviderThreadId.make("pt-sql351");

          yield* eventSink.write({
            events: [
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("sql351:thread"),
                }),
                type: "thread.created",
                threadId,
                occurredAt: now,
                payload: makeAppThread(threadId, now),
              },
            ],
          });

          const callId = PromachosVoiceCallId.make("voice:sql351-call-1");
          yield* store.createCall({
            callId,
            threadId,
            model: "gemini-4-live",
            voice: "Puck",
            language: "auto",
            startedAt: IsoDateTime.make("2026-12-09T17:00:00.000Z"),
            afterRunOrdinal: 0,
          });
          yield* store.finalizeCall({
            callId,
            title: "SQLite 3.51 proof",
            endedAt: IsoDateTime.make("2026-12-09T17:01:00.000Z"),
            durationSeconds: 60,
            endReason: "hangup",
            afterRunOrdinal: 0,
            receiptTurnItemId: TurnItemId.make("voice-call:sql351-1"),
            entries: [
              {
                id: "e-sql351",
                speaker: "user",
                text: SPOKEN_FACT,
                timestamp: IsoDateTime.make("2026-12-09T17:00:10.000Z"),
              },
            ],
          });

          // 1. Seed a scheduled freshContext run (ordinal 1) -> must NOT clear earlier speech!
          const schedRunId = RunId.make("run-sched-fresh-1");
          const schedMsgId = MessageId.make("msg-sched-fresh-1");
          yield* eventSink.write({
            events: [
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("sql351:sched-run"),
                }),
                type: "run.created",
                threadId,
                runId: schedRunId,
                occurredAt: now,
                payload: {
                  id: schedRunId,
                  threadId,
                  ordinal: 1,
                  status: "completed",
                  freshContext: true,
                  userMessageId: schedMsgId,
                  modelSelection: {
                    instanceId: ProviderInstanceId.make("codex"),
                    model: "gpt-5.4",
                  },
                  providerInstanceId: ProviderInstanceId.make("codex"),
                  providerThreadId: ptId,
                  rootNodeId: NodeId.make("node-sched-1"),
                  activeAttemptId: null,
                  requestedAt: now,
                  startedAt: now,
                  completedAt: now,
                  checkpointId: null,
                  contextHandoffId: null,
                },
              },
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("sql351:sched-item"),
                }),
                type: "turn-item.updated",
                threadId,
                runId: schedRunId,
                occurredAt: now,
                payload: {
                  id: TurnItemId.make("item-sched-msg-1"),
                  threadId,
                  runId: schedRunId,
                  nodeId: NodeId.make("node-sched-1"),
                  providerThreadId: ptId,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 0,
                  status: "completed",
                  title: null,
                  startedAt: now,
                  completedAt: now,
                  updatedAt: now,
                  type: "user_message",
                  messageId: schedMsgId,
                  inputIntent: "turn_start",
                  text: "Scheduled check",
                  attachments: [],
                  createdBy: "user",
                  creationSource: "server",
                  scheduledTaskId: ScheduledTaskId.make("sched-task-1"),
                },
              },
            ],
          });

          const afterScheduled = yield* store.listUnseenForProvider({
            threadId,
            providerThreadId: ptId,
            nativeThreadId: "native-sql351-1",
          });
          assert.equal(afterScheduled.entries.length, 1);
          assert.include(afterScheduled.entries[0]!.text, SPOKEN_FACT);

          // Verify SQL avoids correlated outer table reference in ORDER BY (SQLite 3.51.0 constraint).
          assert.isAtLeast(boundarySqlStatements.length, 1);
          for (const stmt of boundarySqlStatements) {
            assert.isFalse(
              /ORDER\s+BY[^)]*\bb\./i.test(stmt),
              `Boundary SQL must not reference outer alias 'b.' in ORDER BY: ${stmt}`,
            );
          }

          // 2. Seed a manual non-scheduled /clear run (ordinal 2) -> MUST clear earlier speech!
          const manualRunId = RunId.make("run-manual-clear-2");
          yield* eventSink.write({
            events: [
              {
                id: yield* ids.allocate.event({
                  threadId,
                  commandId: CommandId.make("sql351:manual-run"),
                }),
                type: "run.created",
                threadId,
                runId: manualRunId,
                occurredAt: now,
                payload: {
                  id: manualRunId,
                  threadId,
                  ordinal: 2,
                  status: "completed",
                  freshContext: true,
                  userMessageId: MessageId.make("msg-manual-clear-2"),
                  modelSelection: {
                    instanceId: ProviderInstanceId.make("codex"),
                    model: "gpt-5.4",
                  },
                  providerInstanceId: ProviderInstanceId.make("codex"),
                  providerThreadId: ptId,
                  rootNodeId: NodeId.make("node-manual-2"),
                  activeAttemptId: null,
                  requestedAt: now,
                  startedAt: now,
                  completedAt: now,
                  checkpointId: null,
                  contextHandoffId: null,
                },
              },
            ],
          });

          const afterManualClear = yield* store.listUnseenForProvider({
            threadId,
            providerThreadId: ptId,
            nativeThreadId: "native-sql351-2",
          });
          assert.equal(afterManualClear.entries.length, 0);
        }).pipe(Effect.provide(layerAll));
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "bounds voice call transcript reads in ContextHandoffService.prepareForkDelta once the combined history budget is spent",
    () =>
      Effect.gen(function* () {
        let getCallCount = 0;
        const layerDb = SqlitePersistence.layerMemory;
        const layerBaseVoice = PromachosVoiceStore.layer.pipe(Layer.provide(layerDb));
        const layerCountingVoice = Layer.effect(
          PromachosVoiceStore.PromachosVoiceStore,
          Effect.map(PromachosVoiceStore.PromachosVoiceStore, (base) => ({
            ...base,
            getCall: (threadId, callId) => {
              getCallCount += 1;
              return base.getCall(threadId, callId);
            },
          })),
        ).pipe(Layer.provide(layerBaseVoice));
        const layerProjectionStore = ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provide(layerDb),
        );
        const layerHandoff = ContextHandoffService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(IdAllocator.layer, layerProjectionStore, layerCountingVoice),
          ),
          Layer.provide(
            ServerConfig.layerTest(process.cwd(), { prefix: "t3-voice-handoff-" }).pipe(
              Layer.provide(NodeServices.layer),
            ),
          ),
        );
        const layerAll = Layer.mergeAll(
          layerDb,
          layerProjectionStore,
          layerCountingVoice,
          layerHandoff,
          IdAllocator.layer,
        ).pipe(
          Layer.provideMerge(
            Layer.mergeAll(NodeCrypto.layer, NodeCrypto.layerDigest, NodeServices.layer),
          ),
        );

        yield* Effect.gen(function* () {
          const voiceStore = yield* PromachosVoiceStore.PromachosVoiceStore;
          const handoffService = yield* ContextHandoffService.ContextHandoffServiceV2;
          const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
          const ids = yield* IdAllocator.IdAllocatorV2;
          const now = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 18, 0, 0));
          const sourceThreadId = ThreadId.make("thread-fork-source-bounded");
          const targetThreadId = ThreadId.make("thread-fork-target-bounded");

          yield* projectionStore.apply({
            id: yield* ids.allocate.event({
              threadId: sourceThreadId,
              commandId: CommandId.make("cont:create-fork-bounded-source"),
            }),
            type: "thread.created",
            threadId: sourceThreadId,
            occurredAt: now,
            payload: makeAppThread(sourceThreadId, now),
          });
          yield* projectionStore.apply({
            id: yield* ids.allocate.event({
              threadId: targetThreadId,
              commandId: CommandId.make("cont:create-fork-bounded-target"),
            }),
            type: "thread.created",
            threadId: targetThreadId,
            occurredAt: now,
            payload: makeAppThread(targetThreadId, now),
          });

          // Seed 30 finalized voice calls each with ~6 KiB of spoken text (> 180 KiB total).
          const receiptItems = [];
          for (let i = 1; i <= 30; i += 1) {
            const callId = PromachosVoiceCallId.make(
              `voice:fork-hist-${String(i).padStart(2, "0")}`,
            );
            const startedAt = IsoDateTime.make(
              `2026-12-09T18:${String(i).padStart(2, "0")}:00.000Z`,
            );
            const endedAt = IsoDateTime.make(`2026-12-09T18:${String(i).padStart(2, "0")}:30.000Z`);
            yield* voiceStore.createCall({
              callId,
              threadId: sourceThreadId,
              model: "gemini-4-live",
              voice: "Puck",
              language: "auto",
              startedAt,
              afterRunOrdinal: 0,
            });
            yield* voiceStore.finalizeCall({
              callId,
              title: `Fork call ${i}`,
              endedAt,
              durationSeconds: 30,
              endReason: "hangup",
              afterRunOrdinal: 0,
              receiptTurnItemId: TurnItemId.make(`voice-call:fork-hist-${i}`),
              entries: [
                {
                  id: `e-fork-${i}`,
                  speaker: "user",
                  text: `Fork spoken payload ${i}: ${"z".repeat(6000)}`,
                  timestamp: startedAt,
                },
              ],
            });
            receiptItems.push({
              id: TurnItemId.make(`voice-call:fork-hist-${i}`),
              threadId: sourceThreadId,
              runId: null,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: i,
              status: "completed" as const,
              title: `Fork call ${i}`,
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              type: "system_notice" as const,
              message: `Fork call ${i} · 00:30`,
              voiceCallReceipt: {
                callId,
                title: `Fork call ${i}`,
                durationSeconds: 30,
                startedAt,
                endedAt,
                entryCount: 1,
              },
            });
          }

          getCallCount = 0;
          const handoff = yield* handoffService.prepareForkDelta({
            sourceThreadId,
            targetThreadId,
            targetRunId: RunId.make("run-fork-bounded-1"),
            transferId: ContextTransferId.make("transfer-fork-bounded-1"),
            fromProviderThreadIds: [ProviderThreadId.make("pt-fork-src")],
            toProviderThreadId: ProviderThreadId.make("pt-fork-dst"),
            fromProviderInstanceId: ProviderInstanceId.make("codex"),
            toProviderInstanceId: ProviderInstanceId.make("claudeAgent"),
            coveredRunOrdinals: { from: 1, to: 1 },
            deltaItems: receiptItems,
            createdAt: now,
          });

          // Combined default fork history budget (~64 KiB) fills long before reading all 30 receipts!
          assert.isBelow(getCallCount, 30);
          assert.isAtLeast(getCallCount, 1);
          assert.isTrue(
            handoff.history?.messages.some((msg) => msg.text.includes("Fork spoken payload 30")) ??
              false,
          );
        }).pipe(Effect.provide(layerAll));
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "preserves chronological source order in fork handoff, does not charge skipped oversized messages against voice budget, and skips getCall for entryCount=0 receipts",
    () =>
      Effect.gen(function* () {
        let getCallCount = 0;
        const layerDb = SqlitePersistence.layerMemory;
        const layerBaseVoice = PromachosVoiceStore.layer.pipe(Layer.provide(layerDb));
        const layerCountingVoice = Layer.effect(
          PromachosVoiceStore.PromachosVoiceStore,
          Effect.map(PromachosVoiceStore.PromachosVoiceStore, (base) => ({
            ...base,
            getCall: (threadId, callId) => {
              getCallCount += 1;
              return base.getCall(threadId, callId);
            },
          })),
        ).pipe(Layer.provide(layerBaseVoice));
        const layerProjectionStore = ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provide(layerDb),
        );
        const layerHandoff = ContextHandoffService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(IdAllocator.layer, layerProjectionStore, layerCountingVoice),
          ),
          Layer.provide(
            ServerConfig.layerTest(process.cwd(), { prefix: "t3-voice-handoff-" }).pipe(
              Layer.provide(NodeServices.layer),
            ),
          ),
        );
        const layerAll = Layer.mergeAll(
          layerDb,
          layerProjectionStore,
          layerCountingVoice,
          layerHandoff,
          IdAllocator.layer,
        ).pipe(
          Layer.provideMerge(
            Layer.mergeAll(NodeCrypto.layer, NodeCrypto.layerDigest, NodeServices.layer),
          ),
        );

        yield* Effect.gen(function* () {
          const voiceStore = yield* PromachosVoiceStore.PromachosVoiceStore;
          const handoffService = yield* ContextHandoffService.ContextHandoffServiceV2;
          const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
          const ids = yield* IdAllocator.IdAllocatorV2;
          const now = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 19, 0, 0));
          const sourceThreadId = ThreadId.make("thread-fork-order-source");
          const targetThreadId = ThreadId.make("thread-fork-order-target");

          yield* projectionStore.apply({
            id: yield* ids.allocate.event({
              threadId: sourceThreadId,
              commandId: CommandId.make("cont:fork-order-source"),
            }),
            type: "thread.created",
            threadId: sourceThreadId,
            occurredAt: now,
            payload: makeAppThread(sourceThreadId, now),
          });
          yield* projectionStore.apply({
            id: yield* ids.allocate.event({
              threadId: targetThreadId,
              commandId: CommandId.make("cont:fork-order-target"),
            }),
            type: "thread.created",
            threadId: targetThreadId,
            occurredAt: now,
            payload: makeAppThread(targetThreadId, now),
          });

          const seedVoiceCall = (id: string, spokenText: string, minute: number) =>
            Effect.gen(function* () {
              const callId = PromachosVoiceCallId.make(id);
              const startedAt = IsoDateTime.make(
                `2026-12-09T19:${String(minute).padStart(2, "0")}:00.000Z`,
              );
              const endedAt = IsoDateTime.make(
                `2026-12-09T19:${String(minute).padStart(2, "0")}:30.000Z`,
              );
              yield* voiceStore.createCall({
                callId,
                threadId: sourceThreadId,
                model: "gemini-4-live",
                voice: "Puck",
                language: "auto",
                startedAt,
                afterRunOrdinal: 0,
              });
              yield* voiceStore.finalizeCall({
                callId,
                title: `Call ${id}`,
                endedAt,
                durationSeconds: 30,
                endReason: "hangup",
                afterRunOrdinal: 0,
                receiptTurnItemId: TurnItemId.make(`voice-call:${id}`),
                entries: [
                  {
                    id: `entry-${id}`,
                    speaker: "user",
                    text: spokenText,
                    timestamp: startedAt,
                  },
                ],
              });
              return {
                id: TurnItemId.make(`voice-call:${id}`),
                threadId: sourceThreadId,
                runId: null,
                nodeId: null,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: minute,
                status: "completed" as const,
                title: `Call ${id}`,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                type: "system_notice" as const,
                message: `Call ${id} · 00:30`,
                voiceCallReceipt: {
                  callId,
                  title: `Call ${id}`,
                  durationSeconds: 30,
                  startedAt,
                  endedAt,
                  entryCount: 1,
                },
              };
            });

          // (a) Chronological source order: voice receipt BEFORE later assistant correction must
          // stay BEFORE the assistant correction in the selected handoff history.
          const voiceBeforeCorrection = yield* seedVoiceCall(
            "voice:order-1",
            "Spoken request: target staging cluster.",
            1,
          );
          const laterAssistantCorrection = {
            id: TurnItemId.make("assistant-correction-after-voice"),
            threadId: sourceThreadId,
            runId: RunId.make("run-order-1"),
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 2,
            status: "completed" as const,
            title: "Assistant reply",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "assistant_message" as const,
            messageId: MessageId.make("msg-assistant-correction-after-voice"),
            streaming: false,
            text: "Correction after voice call: use production cluster instead.",
          };

          const orderHandoff = yield* handoffService.prepareForkDelta({
            sourceThreadId,
            targetThreadId,
            targetRunId: RunId.make("run-fork-order-1"),
            transferId: ContextTransferId.make("transfer-fork-order-1"),
            fromProviderThreadIds: [ProviderThreadId.make("pt-order-src")],
            toProviderThreadId: ProviderThreadId.make("pt-order-dst"),
            fromProviderInstanceId: ProviderInstanceId.make("codex"),
            toProviderInstanceId: ProviderInstanceId.make("claudeAgent"),
            coveredRunOrdinals: { from: 1, to: 1 },
            deltaItems: [voiceBeforeCorrection, laterAssistantCorrection],
            createdAt: now,
          });
          const orderMessages = orderHandoff.history?.messages ?? [];
          const voiceIdx = orderMessages.findIndex((msg) =>
            msg.text.includes("target staging cluster"),
          );
          const assistantIdx = orderMessages.findIndex((msg) =>
            msg.text.includes("Correction after voice call: use production cluster"),
          );
          assert.isAtLeast(voiceIdx, 0);
          assert.isAtLeast(assistantIdx, 0);
          assert.isBelow(voiceIdx, assistantIdx);

          // (b) Oversized latest assistant message (256 KiB, skipped by selectHistory) MUST NOT
          // consume the pre-pass budget and block older spoken facts from being read & included.
          const olderSpokenReceipt = yield* seedVoiceCall(
            "voice:oversized-guard",
            "Older spoken fact: ALPHA_BRAVO_OVERSIZED_SURVIVES.",
            5,
          );
          const hugeAssistantItem = {
            id: TurnItemId.make("assistant-huge-256k"),
            threadId: sourceThreadId,
            runId: RunId.make("run-order-2"),
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 6,
            status: "completed" as const,
            title: "Huge reply",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "assistant_message" as const,
            messageId: MessageId.make("msg-assistant-huge-256k"),
            streaming: false,
            text: "X".repeat(256 * 1024),
          };
          getCallCount = 0;
          const oversizedHandoff = yield* handoffService.prepareForkDelta({
            sourceThreadId,
            targetThreadId,
            targetRunId: RunId.make("run-fork-oversized-1"),
            transferId: ContextTransferId.make("transfer-fork-oversized-1"),
            fromProviderThreadIds: [ProviderThreadId.make("pt-over-src")],
            toProviderThreadId: ProviderThreadId.make("pt-over-dst"),
            fromProviderInstanceId: ProviderInstanceId.make("codex"),
            toProviderInstanceId: ProviderInstanceId.make("claudeAgent"),
            coveredRunOrdinals: { from: 1, to: 2 },
            deltaItems: [olderSpokenReceipt, hugeAssistantItem],
            createdAt: now,
          });
          assert.equal(getCallCount, 1);
          assert.isTrue(
            oversizedHandoff.history?.messages.some((msg) =>
              msg.text.includes("ALPHA_BRAVO_OVERSIZED_SURVIVES"),
            ) ?? false,
          );

          // (c) 29 newer known-empty receipts (entryCount: 0) MUST skip getCall entirely so
          // 1 older spoken call is retained with getCallCount === 1.
          const olderGemReceipt = yield* seedVoiceCall(
            "voice:older-gem",
            "Older spoken gem: OMEGA_EMPTY_SKIP_77.",
            10,
          );
          const emptyReceipts = Array.from({ length: 29 }, (_, idx) => {
            const callId = PromachosVoiceCallId.make(`voice:empty-${idx + 1}`);
            const ts = IsoDateTime.make(
              `2026-12-09T19:${String(11 + idx).padStart(2, "0")}:00.000Z`,
            );
            return {
              id: TurnItemId.make(`voice-call:empty-${idx + 1}`),
              threadId: sourceThreadId,
              runId: null,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 11 + idx,
              status: "completed" as const,
              title: `Empty call ${idx + 1}`,
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              type: "system_notice" as const,
              message: `Empty call ${idx + 1} · 00:05`,
              voiceCallReceipt: {
                callId,
                title: `Empty call ${idx + 1}`,
                durationSeconds: 5,
                startedAt: ts,
                endedAt: ts,
                entryCount: 0,
              },
            };
          });
          getCallCount = 0;
          const emptySkipHandoff = yield* handoffService.prepareForkDelta({
            sourceThreadId,
            targetThreadId,
            targetRunId: RunId.make("run-fork-empty-skip-1"),
            transferId: ContextTransferId.make("transfer-fork-empty-skip-1"),
            fromProviderThreadIds: [ProviderThreadId.make("pt-empty-src")],
            toProviderThreadId: ProviderThreadId.make("pt-empty-dst"),
            fromProviderInstanceId: ProviderInstanceId.make("codex"),
            toProviderInstanceId: ProviderInstanceId.make("claudeAgent"),
            coveredRunOrdinals: { from: 1, to: 3 },
            deltaItems: [olderGemReceipt, ...emptyReceipts],
            createdAt: now,
          });
          assert.equal(getCallCount, 1);
          assert.isTrue(
            emptySkipHandoff.history?.messages.some((msg) =>
              msg.text.includes("OMEGA_EMPTY_SKIP_77"),
            ) ?? false,
          );

          // (d) Spanning call across a manual /clear boundary (ordinal 4) keeps its full title in
          // getCall, while BOTH PromachosVoiceStore.forProvider AND ContextHandoffService.prepareForkDelta
          // strip pre-clear entries AND replace the header with neutral "Voice chat".
          const clearRunId = RunId.make("run-spanning-clear-4");
          yield* projectionStore.apply({
            id: yield* ids.allocate.event({
              threadId: sourceThreadId,
              commandId: CommandId.make("cont:spanning-clear-4"),
            }),
            type: "run.created",
            threadId: sourceThreadId,
            runId: clearRunId,
            occurredAt: now,
            payload: {
              id: clearRunId,
              threadId: sourceThreadId,
              ordinal: 4,
              status: "completed",
              userMessageId: MessageId.make("msg-spanning-clear-4"),
              modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
              providerInstanceId: ProviderInstanceId.make("codex"),
              providerThreadId: ProviderThreadId.make("pt-spanning-clear-4"),
              rootNodeId: NodeId.make("node-spanning-clear-4"),
              activeAttemptId: null,
              requestedAt: now,
              startedAt: now,
              completedAt: now,
              checkpointId: null,
              contextHandoffId: null,
              freshContext: true,
            },
          });

          const spanningCallId = PromachosVoiceCallId.make("voice:spanning-title-guard");
          const spanningStart = IsoDateTime.make("2026-12-09T19:50:00.000Z");
          const spanningEnd = IsoDateTime.make("2026-12-09T19:51:30.000Z");
          yield* voiceStore.createCall({
            callId: spanningCallId,
            threadId: sourceThreadId,
            model: "gemini-4-live",
            voice: "Puck",
            language: "auto",
            startedAt: spanningStart,
            afterRunOrdinal: 3,
          });
          yield* voiceStore.finalizeCall({
            callId: spanningCallId,
            title: "SECRET_PRE_CLEAR_TITLE_LEAK",
            endedAt: spanningEnd,
            durationSeconds: 90,
            endReason: "hangup",
            afterRunOrdinal: 4,
            receiptTurnItemId: TurnItemId.make(`voice-call:${spanningCallId}`),
            entries: [
              {
                id: "e-span-pre",
                speaker: "user",
                text: "SPANNING_PRE_CLEAR_ENTRY",
                timestamp: spanningStart,
                freshContextOrdinal: NonNegativeInt.make(3),
              },
              {
                id: "e-span-post",
                speaker: "user",
                text: "SPANNING_POST_CLEAR_ENTRY",
                timestamp: spanningEnd,
                freshContextOrdinal: NonNegativeInt.make(4),
              },
            ],
          });

          // getCall (user-visible transcript RPC) keeps the full title and both entries.
          const fullSpanning = yield* voiceStore.getCall(sourceThreadId, spanningCallId);
          assert.isTrue(Option.isSome(fullSpanning));
          if (Option.isSome(fullSpanning)) {
            assert.equal(fullSpanning.value.title, "SECRET_PRE_CLEAR_TITLE_LEAK");
            assert.equal(fullSpanning.value.entries.length, 2);
          }

          // forProvider strips pre-clear entry AND replaces title with neutral "Voice chat".
          const providerSpanning = yield* PromachosVoiceStore.forProvider(Option.some(voiceStore), {
            threadId: sourceThreadId,
            providerThreadId: ProviderThreadId.make("pt-span-next"),
            nativeThreadId: "native-span-next",
          });
          assert.deepEqual(providerSpanning.callIds, [spanningCallId]);
          const providerSpanningText = providerSpanning.entries.map((e) => e.text).join("\n");
          assert.include(providerSpanningText, "SPANNING_POST_CLEAR_ENTRY");
          assert.include(providerSpanningText, "Voice chat");
          assert.notInclude(providerSpanningText, "SPANNING_PRE_CLEAR_ENTRY");
          assert.notInclude(providerSpanningText, "SECRET_PRE_CLEAR_TITLE_LEAK");

          // prepareForkDelta against real SQLite boundary lookup ALSO strips pre-clear entry and title.
          const spanningReceiptItem = {
            id: TurnItemId.make(`voice-call:${spanningCallId}`),
            threadId: sourceThreadId,
            runId: clearRunId,
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 50,
            status: "completed" as const,
            title: "SECRET_PRE_CLEAR_TITLE_LEAK",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "system_notice" as const,
            message: "SECRET_PRE_CLEAR_TITLE_LEAK · 01:30",
            voiceCallReceipt: {
              callId: spanningCallId,
              title: "SECRET_PRE_CLEAR_TITLE_LEAK",
              durationSeconds: 90,
              startedAt: spanningStart,
              endedAt: spanningEnd,
              entryCount: 2,
            },
          };
          const forkSpanning = yield* handoffService.prepareForkDelta({
            sourceThreadId,
            targetThreadId,
            targetRunId: RunId.make("run-fork-spanning-clear-4"),
            transferId: ContextTransferId.make("transfer-fork-spanning-clear-4"),
            fromProviderThreadIds: [ProviderThreadId.make("pt-span-src")],
            toProviderThreadId: ProviderThreadId.make("pt-span-dst"),
            fromProviderInstanceId: ProviderInstanceId.make("codex"),
            toProviderInstanceId: ProviderInstanceId.make("claudeAgent"),
            coveredRunOrdinals: { from: 4, to: 4 },
            deltaItems: [spanningReceiptItem],
            createdAt: now,
          });
          const forkSpanningText = (forkSpanning.history?.messages ?? [])
            .map((msg) => msg.text)
            .join("\n");
          assert.include(forkSpanningText, "SPANNING_POST_CLEAR_ENTRY");
          assert.include(forkSpanningText, "Voice chat");
          assert.notInclude(forkSpanningText, "SPANNING_PRE_CLEAR_ENTRY");
          assert.notInclude(forkSpanningText, "SECRET_PRE_CLEAR_TITLE_LEAK");
        }).pipe(Effect.provide(layerAll));
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});
