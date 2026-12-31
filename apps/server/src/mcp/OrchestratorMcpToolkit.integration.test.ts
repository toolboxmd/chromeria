import * as NodeURL from "node:url";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  ContextTransferId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { PurposeIntent } from "@t3tools/contracts/executionPurpose";
import { ChatAttachmentId } from "@t3tools/contracts/chatAttachment";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  isProviderNativeSubagentThread,
} from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpDelegateTaskResult,
  OrchestratorMcpThreadInterruptResult,
  OrchestratorMcpThreadSendResult,
  OrchestratorMcpThreadReadPage,
} from "@t3tools/contracts/orchestratorMcp";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import {
  decodeProviderReplayNdjson,
  materializeReplayTranscriptWorkspace,
} from "@t3tools/provider-testing/replayTranscript";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import { CONSULTATION_MESSAGE_INSTRUCTION } from "@t3tools/contracts/consultation";
import { OrchestratorMcpThreadConsultResult } from "@t3tools/contracts/orchestratorMcpConsult";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as AssetSigner from "../assets/AssetSigner.ts";
import { createPendingAttachmentId, resolveAttachmentPath } from "../attachmentStore.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import { CodexOrchestratorReplayHarness } from "../orchestration-v2/Adapters/CodexAdapter.testkit.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as McpHttpServer from "./McpHttpServer.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";

/** A task delegated here always has a local child thread. */
const localChild = (childThreadId: ThreadId | null): ThreadId => {
  if (childThreadId === null) throw new Error("expected a local delegated child");
  return childThreadId;
};

const parentThreadId = ThreadId.make("thread:mcp-orchestrator-parent");
const projectId = ProjectId.make("project:mcp-orchestrator");
const codexInstanceId = ProviderInstanceId.make("codex");
const codexModel = "gpt-5.4";
const parentPrompt = "Keep this parent turn active while orchestration tools are tested.";
const delegatedPrompt = "Inspect the delegated API boundary and return the result.";
const delegatedResult = "Delegated API boundary inspected.";
const cancellationPrompt = "Remain active until the parent cancels this delegated task.";
const queuedFollowupPrompt = "Complete the queued follow-up and return the final result.";
const queuedFollowupResult = "Queued delegated follow-up completed.";
const decodeThreadRead = Schema.decodeUnknownEffect(OrchestratorMcpThreadReadPage);
const longFollowupResult = "Long delegated follow-up line. ".repeat(1_500);

const decodeDelegateTaskResult = Schema.decodeUnknownEffect(OrchestratorMcpDelegateTaskResult);
const decodeThreadInterruptResult = Schema.decodeUnknownEffect(
  OrchestratorMcpThreadInterruptResult,
);
const decodeConsult = Schema.decodeUnknownEffect(OrchestratorMcpThreadConsultResult);
const decodeThreadSendResult = Schema.decodeUnknownEffect(OrchestratorMcpThreadSendResult);

const codexSelection = {
  instanceId: codexInstanceId,
  model: codexModel,
} satisfies ModelSelection;

const delegatedTaskStatusTranscriptFile = new URL(
  "../../testkit/fixtures/delegated_task_status/codex_transcript.ndjson",
  import.meta.url,
);

const readDelegatedTaskStatusTranscript = Effect.fn("readDelegatedTaskStatusTranscript")(
  function* (followupResult: string) {
    const fs = yield* FileSystem.FileSystem;
    const text = yield* fs.readFileString(NodeURL.fileURLToPath(delegatedTaskStatusTranscriptFile));
    // The recording names the parent, then the child, after the fixture's titles; this test's differ.
    const threadNames = ["MCP replay parent", delegatedPrompt];
    const transcript = yield* decodeProviderReplayNdjson(
      text
        .replaceAll(queuedFollowupResult, followupResult)
        .replace(
          /"name":"Replay fixture: delegated_task_status"/g,
          () => `"name":${JSON.stringify(threadNames.shift())}`,
        ),
    );
    // The recording ends when the recorder closes the app-server while the parent
    // turn is still open. This test keeps acting as that parent afterwards, and
    // replaying the exit would kill the shared process and fail the parent run.
    return {
      ...transcript,
      entries: transcript.entries.filter((entry) => entry.type !== "runtime_exit"),
    };
  },
  Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const codexProviderSnapshot: ServerProvider = {
  instanceId: codexInstanceId,
  driver: ProviderDriverKind.make("codex"),
  enabled: true,
  installed: true,
  version: "test",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-06-17T00:00:00.000Z",
  models: [{ slug: codexModel, name: codexModel, isCustom: false, capabilities: null }],
  slashCommands: [],
  skills: [],
};

const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "orchestrator-mcp-test", version: "1.0.0" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "orchestrator-mcp-test", version: "1.0.0" },
  },
  getClient: Effect.die("unused"),
});

// Fork: declared tool failures carry JSON text instead of structured content.
const declaredFailure = (result: McpSchema.CallToolResult) => {
  const text = result.content[0];
  return result.isError === true && text?.type === "text" ? JSON.parse(text.text) : undefined;
};

interface CapturedTurn {
  readonly instanceId: ProviderInstanceId;
  readonly threadId: ThreadId;
  readonly text: string;
}

function unsupported(driver: ProviderDriverKind, detail: string) {
  return Effect.fail(new ProviderAdapter.ProviderAdapterProtocolError({ driver, detail }));
}

function makeDeterministicAdapter(input: {
  readonly instanceId: ProviderInstanceId;
  readonly driver: ProviderDriverKind;
  readonly capabilities: OrchestrationV2ProviderCapabilities;
  readonly capturedTurns: Ref.Ref<ReadonlyArray<CapturedTurn>>;
  readonly shouldComplete: (turn: ProviderAdapter.ProviderAdapterTurnInput) => boolean;
  readonly terminalGate?: (
    turn: ProviderAdapter.ProviderAdapterTurnInput,
  ) => Deferred.Deferred<void> | undefined;
  readonly response: (turn: ProviderAdapter.ProviderAdapterTurnInput) => string;
}): ProviderAdapter.ProviderAdapter["Service"] {
  return {
    instanceId: input.instanceId,
    driver: input.driver,
    getCapabilities: () => Effect.succeed(input.capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (sessionInput) =>
      Effect.gen(function* () {
        const events = yield* PubSub.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const now = yield* DateTime.now;
        const providerSession: OrchestrationV2ProviderSession = {
          id: sessionInput.providerSessionId,
          driver: input.driver,
          providerInstanceId: input.instanceId,
          status: "ready",
          cwd: sessionInput.runtimePolicy.cwd ?? process.cwd(),
          model: sessionInput.modelSelection.model,
          capabilities: input.capabilities,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        };

        const publish = (providerEvents: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
          Effect.forEach(providerEvents, (event) => PubSub.publish(events, event), {
            discard: true,
          });
        const runOrdinals = new Map<ProviderTurnId, number>();
        const turnInputs = new Map<ProviderTurnId, ProviderAdapter.ProviderAdapterTurnInput>();

        return {
          instanceId: input.instanceId,
          driver: input.driver,
          providerSessionId: sessionInput.providerSessionId,
          providerSession,
          events: Stream.fromPubSub(events),
          ensureThread: (threadInput) =>
            Effect.gen(function* () {
              const createdAt = yield* DateTime.now;
              const nativeThreadId = `${input.driver}:${threadInput.threadId}`;
              return {
                id: ProviderThreadId.make(`provider-thread:${nativeThreadId}`),
                driver: input.driver,
                providerInstanceId: input.instanceId,
                providerSessionId: sessionInput.providerSessionId,
                appThreadId: threadInput.threadId,
                ownerNodeId: null,
                nativeThreadRef: {
                  driver: input.driver,
                  nativeId: nativeThreadId,
                  strength: "strong",
                },
                nativeConversationHeadRef: null,
                status: "idle",
                firstRunOrdinal: null,
                lastRunOrdinal: null,
                handoffIds: [],
                forkedFrom: null,
                createdAt,
                updatedAt: createdAt,
              } satisfies OrchestrationV2ProviderThread;
            }),
          resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
          startTurn: (turnInput) =>
            Effect.gen(function* () {
              yield* Ref.update(input.capturedTurns, (turns) => [
                ...turns,
                {
                  instanceId: input.instanceId,
                  threadId: turnInput.threadId,
                  text: turnInput.message.text,
                },
              ]);
              const eventTime = yield* DateTime.now;
              const providerTurnId = ProviderTurnId.make(
                `provider-turn:${input.instanceId}:${turnInput.threadId}:${turnInput.runOrdinal}`,
              );
              runOrdinals.set(providerTurnId, turnInput.runOrdinal);
              turnInputs.set(providerTurnId, turnInput);
              yield* publish([
                {
                  type: "provider_turn.updated",
                  driver: input.driver,
                  providerTurn: {
                    id: providerTurnId,
                    providerThreadId: turnInput.providerThread.id,
                    nodeId: turnInput.rootNodeId,
                    runAttemptId: turnInput.attemptId,
                    nativeTurnRef: {
                      driver: input.driver,
                      nativeId: `native-turn:${turnInput.threadId}:${turnInput.runOrdinal}`,
                      strength: "strong",
                    },
                    ordinal: turnInput.providerTurnOrdinal,
                    status: "running",
                    startedAt: eventTime,
                    completedAt: null,
                  },
                },
              ]);
              const terminalGate = input.terminalGate?.(turnInput);
              if (terminalGate !== undefined) {
                yield* Deferred.await(terminalGate);
              } else if (!input.shouldComplete(turnInput)) {
                return;
              }
              const response = input.response(turnInput);
              yield* publish([
                {
                  type: "provider_turn.updated",
                  driver: input.driver,
                  providerTurn: {
                    id: providerTurnId,
                    providerThreadId: turnInput.providerThread.id,
                    nodeId: turnInput.rootNodeId,
                    runAttemptId: turnInput.attemptId,
                    nativeTurnRef: {
                      driver: input.driver,
                      nativeId: `native-turn:${turnInput.threadId}:${turnInput.runOrdinal}`,
                      strength: "strong",
                    },
                    ordinal: turnInput.providerTurnOrdinal,
                    status: "completed",
                    startedAt: eventTime,
                    completedAt: eventTime,
                  },
                },
                {
                  type: "turn_item.updated",
                  driver: input.driver,
                  turnItem: {
                    id: TurnItemId.make(
                      `turn-item:${input.instanceId}:${turnInput.threadId}:${turnInput.runOrdinal}:assistant`,
                    ),
                    threadId: turnInput.threadId,
                    runId: turnInput.runId,
                    nodeId: turnInput.rootNodeId,
                    providerThreadId: turnInput.providerThread.id,
                    providerTurnId,
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: turnInput.runOrdinal * 100 + 1,
                    status: "completed",
                    title: null,
                    startedAt: eventTime,
                    completedAt: eventTime,
                    updatedAt: eventTime,
                    type: "assistant_message",
                    messageId: MessageId.make(
                      `message:${input.instanceId}:${turnInput.threadId}:${turnInput.runOrdinal}:assistant`,
                    ),
                    text: response,
                    streaming: false,
                  },
                },
                {
                  type: "turn.terminal",
                  driver: input.driver,
                  providerThreadId: turnInput.providerThread.id,
                  providerTurnId,
                  runOrdinal: turnInput.runOrdinal,
                  status: "completed",
                  failure: null,
                  threadDisposition: "reusable",
                },
              ]);
            }),
          steerTurn: () => Effect.void,
          interruptTurn: ({ providerThread, providerTurnId }) =>
            Effect.gen(function* () {
              const turnInput = turnInputs.get(providerTurnId);
              const completedAt = yield* DateTime.now;
              if (turnInput !== undefined) {
                yield* publish([
                  {
                    type: "provider_turn.updated",
                    driver: input.driver,
                    providerTurn: {
                      id: providerTurnId,
                      providerThreadId: providerThread.id,
                      nodeId: turnInput.rootNodeId,
                      runAttemptId: turnInput.attemptId,
                      nativeTurnRef: {
                        driver: input.driver,
                        nativeId: `native-turn:${turnInput.threadId}:${turnInput.runOrdinal}`,
                        strength: "strong",
                      },
                      ordinal: turnInput.providerTurnOrdinal,
                      status: "interrupted",
                      startedAt: completedAt,
                      completedAt,
                    },
                  },
                ]);
              }
              yield* publish([
                {
                  type: "turn.terminal",
                  driver: input.driver,
                  providerThreadId: providerThread.id,
                  providerTurnId,
                  runOrdinal: runOrdinals.get(providerTurnId) ?? 1,
                  status: "interrupted",
                  failure: null,
                  threadDisposition: "reusable",
                },
              ]);
            }),
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () =>
            unsupported(input.driver, "readThreadSnapshot is unused in this test"),
          rollbackThread: () => unsupported(input.driver, "rollbackThread is unused in this test"),
          forkThread: () => unsupported(input.driver, "forkThread is unused in this test"),
        };
      }),
  };
}

const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
const layerConfig = ServerConfig.layerTest(process.cwd(), {
  prefix: "t3-orchestrator-mcp-toolkit-",
}).pipe(Layer.provide(NodeServices.layer));
const layerSettings = ServerSettings.layerTest();
const environmentId = EnvironmentId.make("environment:mcp-replay");
const layerEnvironment = Layer.succeed(
  ServerEnvironment.ServerEnvironment,
  ServerEnvironment.ServerEnvironment.of({
    getEnvironmentId: Effect.succeed(environmentId),
    getDescriptor: Effect.succeed(descriptorOf(environmentId, "MCP Replay")),
  }),
);
const layerSecrets = ServerSecretStore.layer.pipe(
  Layer.provideMerge(layerConfig),
  Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);
const layerStores = Layer.mergeAll(
  CommandReceiptStore.layer,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer)),
).pipe(Layer.provideMerge(layerDatabase));
const layerPeers = PeerMcpClient.layer.pipe(
  Layer.provideMerge(PeerLinks.layer),
  Layer.provide(FetchHttpClient.layer),
);
const layerSupport = McpToolkitSupport.layerMcpToolkitSupport.pipe(
  Layer.provideMerge(layerPeers),
  Layer.provideMerge(layerEnvironment),
  Layer.provideMerge(layerSecrets),
  Layer.provide(FetchHttpClient.layer),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);
const layerProviderRegistry = ProviderRegistryMock.layer([codexProviderSnapshot]);

/** Fork: a provider and the real MCP tools for consultations (toolboxmd/chromeria#1601). */
const consultationLayers = (
  name: string,
  input: Pick<
    Parameters<typeof makeDeterministicAdapter>[0],
    "capturedTurns" | "terminalGate" | "response"
  >,
) => {
  const base = makeDeterministicAdapter({
    instanceId: codexInstanceId,
    driver: ProviderDriverKind.make("codex"),
    capabilities: CodexProviderCapabilities,
    ...input,
    shouldComplete: () => true,
  });
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    ...base,
    openSession: (input) =>
      Effect.gen(function* () {
        const scope = yield* Effect.scope;
        const runtime = yield* base.openSession(input);
        return {
          ...runtime,
          startTurn: (turn) => runtime.startTurn(turn).pipe(Effect.forkIn(scope), Effect.asVoid),
          forkThread: (fork) =>
            runtime.ensureThread({
              threadId: fork.targetThreadId,
              modelSelection: codexSelection,
              runtimePolicy: input.runtimePolicy,
            }),
        };
      }),
  };
  const registry = ProviderAdapterRegistry.layerFromAdapters([adapter]);
  const replay = ProviderReplayHarness.layerWithRegistry({ name }, registry, {
    databaseLayer: layerDatabase,
  });
  const threads = ThreadManagementService.layer.pipe(
    Layer.provideMerge(layerStores),
    Layer.provideMerge(Layer.merge(replay, layerSettings)),
  );
  return McpHttpServer.layerOrchestratorToolkit.pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provide(registry),
    Layer.provide(layerProviderRegistry),
    Layer.provideMerge(layerSupport.pipe(Layer.provideMerge(threads))),
  );
};

const consultationTools = Effect.fn("consultationTools")(function* (name: string, cwd: string) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const server = yield* McpServer.McpServer;
  const createThread = (
    threadId: ThreadId,
    title: string,
    runtimeMode: "full-access" | "approval-required" = "full-access",
  ) =>
    orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`${threadId}:create`),
      threadId,
      projectId,
      title,
      modelSelection: codexSelection,
      runtimeMode,
      interactionMode: "default",
      branch: null,
      worktreePath: cwd,
      createdBy: "user",
      creationSource: "web",
    });
  const say = (threadId: ThreadId, id: string, text: string, purposeIntent?: PurposeIntent) =>
    orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(id),
      threadId,
      messageId: MessageId.make(id),
      text,
      attachments: [],
      ...(purposeIntent === undefined ? {} : { purposeIntent }),
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    });
  const awaitRun = (
    threadId: ThreadId,
    status: "running" | "completed" | "interrupted",
    runId?: RunId,
  ) =>
    orchestrator.streamStoredEventsFrom({ threadId, afterSequence: 0 }).pipe(
      Stream.filter(
        ({ event }) =>
          event.type === "run.updated" &&
          event.payload.status === status &&
          (runId === undefined || event.payload.id === runId),
      ),
      Stream.take(1),
      Stream.runDrain,
    );
  const scopeOf = (threadId: ThreadId): McpInvocationContext.McpInvocationScope => ({
    environmentId: EnvironmentId.make(`${name}:environment`),
    requestNamespace: `${name}:${threadId}`,
    thread: {
      threadId,
      providerSessionId: `${name}:${threadId}`,
      providerInstanceId: codexInstanceId,
    },
    client: undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  });
  const invokeAs = (
    scope: McpInvocationContext.McpInvocationScope,
    tool: string,
    args: Record<string, unknown>,
  ) =>
    server
      .callTool({ name: tool, arguments: args })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
  return { orchestrator, createThread, say, awaitRun, scopeOf, invokeAs };
});

describe("orchestrator MCP toolkit", () => {
  // Fork: a child can notify its parent without steering the active user turn.
  it.live("child text and attachment updates queue as notices on a steerable user turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("ancestor-mcp-notices");
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const started = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterTurnInput>();
        const parentGate = yield* Deferred.make<void>();
        const childGate = yield* Deferred.make<void>();
        const calls: string[] = [];
        const base = makeDeterministicAdapter({
          instanceId: codexInstanceId,
          driver: ProviderDriverKind.make("codex"),
          capabilities: CodexProviderCapabilities,
          capturedTurns,
          shouldComplete: () => true,
          terminalGate: (turn) =>
            turn.runOrdinal === 1
              ? turn.threadId === parentThreadId
                ? parentGate
                : childGate
              : undefined,
          response: () => "Work complete.",
        });
        const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
          ...base,
          openSession: (input) =>
            Effect.gen(function* () {
              const scope = yield* Effect.scope;
              const runtime = yield* base.openSession(input);
              return {
                ...runtime,
                startTurn: (turn) =>
                  Queue.offer(started, turn).pipe(
                    Effect.andThen(runtime.startTurn(turn).pipe(Effect.forkIn(scope))),
                    Effect.asVoid,
                  ),
                steerTurn: (turn) =>
                  Effect.sync(() => {
                    calls.push("steer");
                  }).pipe(Effect.andThen(runtime.steerTurn(turn))),
                interruptTurn: (turn) =>
                  Effect.sync(() => {
                    calls.push("interrupt");
                  }).pipe(Effect.andThen(runtime.interruptTurn(turn))),
              };
            }),
        };
        const registry = ProviderAdapterRegistry.layerFromAdapters([adapter]);

        const replay = ProviderReplayHarness.layerWithRegistry(
          { name: "ancestor-mcp-notices" },
          registry,
          { databaseLayer: layerDatabase },
        );
        const threads = ThreadManagementService.layer.pipe(
          Layer.provideMerge(layerStores),
          Layer.provideMerge(Layer.merge(replay, layerSettings)),
        );
        const layers = Layer.merge(
          McpHttpServer.layerOrchestratorToolkit,
          McpHttpServer.layerAttachmentToolkit,
        ).pipe(
          Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
          Layer.provide(AssetSigner.layer),
          Layer.provide(registry),
          Layer.provide(layerProviderRegistry),
          Layer.provideMerge(layerSupport.pipe(Layer.provideMerge(threads))),
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const server = yield* McpServer.McpServer;
          const create = yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("ancestor:mcp-create"),
            threadId: parentThreadId,
            projectId,
            title: "User planner",
            modelSelection: codexSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("ancestor:mcp-start"),
            threadId: parentThreadId,
            messageId: MessageId.make("ancestor:mcp-user"),
            text: parentPrompt,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          const waitForRun = (
            threadId: ThreadId,
            afterSequence: number,
            status: "running" | "completed",
            runId?: RunId,
          ) =>
            orchestrator.streamStoredEventsFrom({ threadId, afterSequence }).pipe(
              Stream.filter(
                ({ event }) =>
                  event.type === "run.updated" &&
                  event.payload.status === status &&
                  (runId === undefined || event.payload.id === runId),
              ),
              Stream.take(1),
              Stream.runDrain,
            );
          yield* waitForRun(parentThreadId, create.sequence, "running");
          const parentInput = yield* Queue.take(started);
          const delegated = yield* orchestrator.dispatch({
            type: "delegated_task.request",
            commandId: CommandId.make("ancestor:mcp-delegate"),
            parentThreadId,
            parentRunId: parentInput.runId,
            parentNodeId: parentInput.rootNodeId,
            task: "Build and report",
            modelSelection: codexSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "settled_only",
            createdBy: "agent",
            creationSource: "mcp",
          });
          const childId = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!
            .childThreadId!;
          yield* waitForRun(childId, delegated.sequence, "running");
          yield* Queue.take(started);
          yield* worker.drain();
          const invocation = (threadId: ThreadId): McpInvocationContext.McpInvocationScope => ({
            environmentId: EnvironmentId.make("ancestor:mcp-environment"),
            requestNamespace: `ancestor:${threadId}`,
            thread: {
              threadId,
              providerSessionId: `ancestor:${threadId}`,
              providerInstanceId: codexInstanceId,
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          });
          const invoke = (threadId: ThreadId, name: string, args: Record<string, unknown>) =>
            server
              .callTool({ name, arguments: args })
              .pipe(
                Effect.provideService(
                  McpInvocationContext.McpInvocationContext,
                  invocation(threadId),
                ),
                Effect.provideService(McpSchema.McpServerClient, client),
              );
          const sink = yield* EventSink.EventSinkV2;
          const now = yield* DateTime.now;
          const active = yield* orchestrator.getThreadProjection(parentThreadId);
          const request = {
            id: RuntimeRequestId.make("ancestor:pending-question"),
            nodeId: parentInput.rootNodeId,
            providerTurnId: active.providerTurns[0]!.id,
            nativeRequestRef: null,
            kind: "user_input" as const,
            status: "pending" as const,
            responseCapability: { type: "message" as const },
            createdAt: now,
            resolvedAt: null,
          };
          const tool = {
            id: TurnItemId.make("ancestor:open-tool"),
            threadId: parentThreadId,
            runId: parentInput.runId,
            nodeId: parentInput.rootNodeId,
            providerThreadId: parentInput.providerThread.id,
            providerTurnId: active.providerTurns[0]!.id,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1000,
            status: "running" as const,
            title: "User's pending check",
            startedAt: now,
            completedAt: null,
            updatedAt: now,
            type: "dynamic_tool" as const,
            toolName: "check",
            input: { check: "pending" },
          };
          yield* sink.write({
            events: [
              {
                id: EventId.make("ancestor:tool-open"),
                threadId: parentThreadId,
                occurredAt: now,
                type: "turn-item.updated",
                payload: tool,
              },
              {
                id: EventId.make("ancestor:question-pending"),
                threadId: parentThreadId,
                occurredAt: now,
                type: "runtime-request.updated",
                payload: request,
              },
            ],
          });
          const before = yield* orchestrator.getThreadProjection(parentThreadId);
          expect(before.runs[0]!.status).toBe("running");
          expect(before.providerSessions[0]!.capabilities?.turns.supportsActiveSteering).toBe(true);
          const text = "The implementation and UI proof are ready.\nReview the detailed result.";
          const sentCall = yield* invoke(childId, "t3_thread_send", {
            threadId: parentThreadId,
            message: text,
            clientRequestId: "ancestor-update",
          });
          expect(sentCall.isError).not.toBe(true);
          const sent = yield* decodeThreadSendResult(sentCall.structuredContent);
          expect(sent.delivery).toBe("queued");
          for (const mode of ["steer", "restart"]) {
            const refusal = yield* invoke(childId, "t3_thread_send", {
              threadId: parentThreadId,
              message: text,
              mode,
              clientRequestId: "ancestor-update",
            });
            expect(declaredFailure(refusal)).toMatchObject({ code: "invalid_request" });
          }
          const fileSystem = yield* FileSystem.FileSystem;
          const config = yield* ServerConfig.ServerConfig;
          const id = ChatAttachmentId.make(createPendingAttachmentId()!);
          yield* fileSystem.writeFile(
            `${config.attachmentsDir}/${id}.png`,
            new Uint8Array([1, 2, 3]),
          );
          const attachmentCall = yield* invoke(childId, "t3_thread_send_attachments", {
            threadId: parentThreadId,
            attachments: [
              { type: "image", id, name: "proof.png", mimeType: "image/png", sizeBytes: 3 },
            ],
          });
          expect(attachmentCall.isError).not.toBe(true);
          const after = yield* orchestrator.getThreadProjection(parentThreadId);
          const notices = after.messages.filter((message) => message.senderThreadId === childId);
          expect(notices).toHaveLength(2);
          expect(
            notices.every(
              (message) =>
                message.notification !== undefined &&
                message.delegatedCompletion === undefined &&
                message.creationSource === "server",
            ),
          ).toBe(true);
          const imageMessage = notices.find((message) => message.attachments.length > 0)!;
          expect(imageMessage.notification?.summary).toMatch(/^1 attachment.*proof\.png/);
          const claimed = resolveAttachmentPath({
            attachmentsDir: config.attachmentsDir,
            attachment: imageMessage.attachments[0]!,
          });
          expect(claimed).not.toBeNull();
          expect(Array.from(yield* fileSystem.readFile(claimed!))).toEqual([1, 2, 3]);
          expect(after.runs.find((run) => run.id === parentInput.runId)).toEqual(before.runs[0]);
          expect(after.attempts.filter((attempt) => attempt.runId === parentInput.runId)).toEqual(
            before.attempts.filter((attempt) => attempt.runId === parentInput.runId),
          );
          expect(after.providerTurns).toEqual(before.providerTurns);
          expect(after.runtimeRequests).toEqual(before.runtimeRequests);
          expect(after.turnItems.filter((item) => item.runId === parentInput.runId)).toEqual(
            before.turnItems.filter((item) => item.runId === parentInput.runId),
          );
          yield* worker.drain();
          expect(calls).toEqual([]);
          const replacement = yield* invoke(childId, "t3_thread_send", {
            threadId: parentThreadId,
            message: "A replacement must not run",
            clientRequestId: "ancestor-update",
          });
          expect(declaredFailure(replacement)).toMatchObject({ code: "invalid_request" });
          const repeat = yield* invoke(childId, "t3_thread_send", {
            threadId: parentThreadId,
            message: text,
            clientRequestId: "ancestor-update",
          });
          expect((yield* decodeThreadSendResult(repeat.structuredContent)).messageId).toBe(
            sent.messageId,
          );
          expect(
            (yield* orchestrator.getThreadProjection(parentThreadId)).messages.filter(
              (message) => message.senderThreadId === childId,
            ),
          ).toHaveLength(2);

          // A positive control proves this fake can steer an ordinary active target.
          const ordinary = yield* invoke(parentThreadId, "t3_thread_send", {
            threadId: childId,
            message: "Parent guidance",
            clientRequestId: "ordinary-control",
          });
          expect((yield* decodeThreadSendResult(ordinary.structuredContent)).delivery).toBe(
            "steered",
          );
          yield* worker.drain();
          expect(calls).toEqual(["steer"]);
          yield* orchestrator.dispatch({
            type: "thread.runtime-mode.set",
            commandId: CommandId.make("ancestor:lower-caller"),
            threadId: childId,
            runtimeMode: "approval-required",
          });
          const limited = yield* invoke(childId, "t3_thread_send", {
            threadId: parentThreadId,
            message: "Must be refused",
            clientRequestId: "ancestor-limited",
          });
          expect(limited.isError).toBe(true);
          expect(
            (yield* orchestrator.getThreadProjection(parentThreadId)).messages.filter(
              (message) => message.senderThreadId === childId,
            ),
          ).toHaveLength(2);
          yield* sink.write({
            events: [
              {
                id: EventId.make("ancestor:tool-complete"),
                threadId: parentThreadId,
                occurredAt: now,
                type: "turn-item.updated",
                payload: { ...tool, status: "completed", completedAt: now },
              },
              {
                id: EventId.make("ancestor:question-resolved"),
                threadId: parentThreadId,
                occurredAt: now,
                type: "runtime-request.updated",
                payload: { ...request, status: "resolved", resolvedAt: now },
              },
            ],
          });
          yield* Deferred.succeed(childGate, undefined);
          yield* waitForRun(childId, delegated.sequence, "completed");
          yield* Deferred.succeed(parentGate, undefined);
          yield* waitForRun(parentThreadId, create.sequence, "completed");
          yield* worker.drain();
          const noticeInputs: ProviderAdapter.ProviderAdapterTurnInput[] = [];
          while (noticeInputs.length < notices.length) {
            const next = yield* Queue.take(started);
            if (notices.some((message) => message.id === next.message.messageId))
              noticeInputs.push(next);
          }
          for (const message of notices) {
            const providerInput = noticeInputs.find(
              (input) => input.message.messageId === message.id,
            )!;
            expect(providerInput.message.text).toBe(message.text);
            expect(providerInput.message.attachments).toEqual(message.attachments);
            expect(providerInput.message.createdBy).toBe("agent");
            expect(providerInput.message.creationSource).toBe("server");
            yield* waitForRun(parentThreadId, create.sequence, "completed", providerInput.runId);
          }
          expect(
            noticeInputs.find((input) => input.message.messageId === sent.messageId)?.message.text,
          ).toContain(text);
          const final = yield* orchestrator.getThreadProjection(parentThreadId);
          for (const message of notices) {
            expect(
              final.turnItems.some(
                (item) => item.type === "notification" && item.runId === message.runId,
              ),
            ).toBe(true);
            expect(
              final.turnItems.some(
                (item) => item.type === "user_message" && item.messageId === message.id,
              ),
            ).toBe(false);
          }
          const oldCaller = yield* invoke(childId, "t3_thread_send", {
            threadId: parentThreadId,
            message: text,
            clientRequestId: "ancestor-update",
          });
          expect(declaredFailure(oldCaller)).toMatchObject({ code: "parent_not_active" });
        }).pipe(Effect.provide(layers));
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, NodeCrypto.layer),
          DocumentText.layer.pipe(Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
        ),
      ),
    ),
  );

  // Fork: an agent consults another thread through the real tools (toolboxmd/chromeria#1601).
  it.live("a consultation is opened, waited for, read by run and continued", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("consult-mcp");
        const consultedId = ThreadId.make("consult-mcp:consulted");
        const callerId = ThreadId.make("consult-mcp:caller");
        const callerGate = yield* Deferred.make<void>();
        const answerGate = yield* Deferred.make<void>();
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const layers = consultationLayers("consult-mcp", {
          capturedTurns,
          terminalGate: (turn) =>
            turn.threadId === callerId
              ? callerGate
              : turn.threadId !== consultedId && turn.message.text.includes("Which token names")
                ? answerGate
                : undefined,
          response: (turn) =>
            `Reply to: ${/Which token names|dark theme|spacing scale/.exec(turn.message.text)?.[0] ?? "other"}`,
        });
        yield* Effect.gen(function* () {
          const { orchestrator, createThread, say, awaitRun, scopeOf, invokeAs } =
            yield* consultationTools("consult-mcp", cwd);
          const invoke = (name: string, args: Record<string, unknown>, scope = scopeOf(callerId)) =>
            invokeAs(scope, name, args);
          yield* createThread(consultedId, "Design system");
          yield* say(consultedId, "consult-mcp:consulted-work", "Design the tokens.");
          yield* awaitRun(consultedId, "completed");
          yield* createThread(callerId, "Site rebuild");
          yield* say(callerId, "consult-mcp:caller-work", "Align with the design thread.");
          yield* awaitRun(callerId, "running");

          const consult = {
            threadId: consultedId,
            message: "Which token names are final?",
            clientRequestId: "consult-1",
          };

          const opened = yield* invoke("t3_thread_consult", consult);
          expect(opened.isError, JSON.stringify(opened)).not.toBe(true);
          const first = yield* decodeConsult(opened.structuredContent);
          expect(first.consultedThreadId).toBe(consultedId);
          expect(first.link).toContain(first.threadId);
          expect(first.next).toContain(
            JSON.stringify({ threadId: first.threadId, runId: first.runId }),
          );
          const wait = (runId: RunId, timeoutMs: number) =>
            invoke("t3_thread_wait", { threadId: first.threadId, runId, timeoutMs }).pipe(
              Effect.map((result) => result.structuredContent),
            );
          // A provider that answers late: the wait times out, and the same wait gets the reply.
          expect(yield* wait(first.runId, 1)).toMatchObject({ timedOut: true });
          // The user writes there meanwhile.
          yield* say(first.threadId, "consult-mcp:user-turn", "Mind the dark theme.");
          yield* Deferred.succeed(answerGate, undefined);
          expect(yield* wait(first.runId, 30_000)).toMatchObject({
            runId: first.runId,
            status: "completed",
            timedOut: false,
          });
          const answersOf = (runId: RunId) =>
            invoke("t3_thread_read", { threadId: first.threadId, limit: 100 }).pipe(
              Effect.flatMap((page) => decodeThreadRead(page.structuredContent)),
              Effect.map((page) =>
                page.items.flatMap((item) =>
                  item.type === "assistant_message" && item.runId === runId ? [item.text] : [],
                ),
              ),
            );
          expect(yield* answersOf(first.runId)).toEqual(["Reply to: Which token names"]);

          const later = yield* invoke("t3_thread_send", {
            threadId: first.threadId,
            message: "And the spacing scale?",
            mode: "queue",
          }).pipe(Effect.flatMap((sent) => decodeThreadSendResult(sent.structuredContent)));
          // The later round is waited for like the first one, never promoted into another run.
          expect(later).toMatchObject({
            next: expect.stringMatching(new RegExp(`t3_thread_wait.*"runId":"${later.runId}"`)),
          });
          expect(JSON.stringify(later)).not.toContain("t3_queue_promote_to_steer");
          expect(yield* wait(RunId.make(later.runId!), 30_000)).toMatchObject({
            status: "completed",
            timedOut: false,
          });
          expect(yield* answersOf(RunId.make(later.runId!))).toEqual(["Reply to: spacing scale"]);
          // The answer to the user belongs to neither round.
          const sideChat = yield* orchestrator.getThreadProjection(first.threadId);
          const userRun = sideChat.runs.find(
            (run) => run.userMessageId === "consult-mcp:user-turn",
          )!;
          expect([first.runId, later.runId]).not.toContain(userRun.id);

          // Each message from the opener reaches the provider with the instruction; the user's not.
          const prompts = (yield* Ref.get(capturedTurns)).filter(
            (turn) => turn.threadId === first.threadId,
          );
          const promptWith = (text: string) =>
            prompts.find((turn) => turn.text.includes(text))!.text;
          expect(promptWith("Which token names")).toContain(CONSULTATION_MESSAGE_INSTRUCTION);
          expect(promptWith("spacing scale")).toContain(CONSULTATION_MESSAGE_INSTRUCTION);
          expect(promptWith("dark theme")).not.toContain(CONSULTATION_MESSAGE_INSTRUCTION);
          expect((yield* orchestrator.getThreadProjection(consultedId)).runs).toHaveLength(1);

          // A retry returns the first result whole, though its run ended and it got another title.
          yield* orchestrator.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("consult-mcp:rename"),
            threadId: first.threadId,
            title: "Token names",
          });
          const retried = yield* invoke("t3_thread_consult", consult).pipe(
            Effect.flatMap((result) => decodeConsult(result.structuredContent)),
          );
          expect(retried).toEqual(first);

          const emptyId = ThreadId.make("consult-mcp:empty");
          const archivedId = ThreadId.make("consult-mcp:archived");
          const subagentId = ThreadId.make("consult-mcp:subagent");
          const guardedId = ThreadId.make("consult-mcp:guarded");
          yield* createThread(emptyId, "Never started");
          yield* createThread(guardedId, "Guarded caller", "approval-required");
          yield* say(guardedId, "consult-mcp:guarded-work", "Work carefully.");
          const sink = yield* EventSink.EventSinkV2;
          const consulted = (yield* orchestrator.getThreadProjection(consultedId)).thread;
          const now = yield* DateTime.now;
          const stored = [
            {
              ...consulted,
              id: subagentId,
              lineage: {
                ...consulted.lineage,
                rootThreadId: consultedId,
                parentThreadId: consultedId,
                relationshipToParent: "subagent" as const,
              },
            },
            { ...consulted, id: archivedId, archivedAt: now },
          ];
          yield* sink.write({
            events: stored.map((thread) => ({
              id: EventId.make(`${thread.id}:created`),
              type: "thread.created" as const,
              threadId: thread.id,
              occurredAt: now,
              payload: thread,
            })),
          });
          const refusal = (
            args: Record<string, unknown>,
            scope?: McpInvocationContext.McpInvocationScope,
          ) =>
            invoke(
              "t3_thread_consult",
              { message: "Which token names are final?", ...args },
              scope,
            ).pipe(
              Effect.map((result) => {
                expect(result.isError).toBe(true);
                return JSON.stringify(result);
              }),
            );
          const countThreads = orchestrator
            .getShellSnapshot()
            .pipe(Effect.map((snapshot) => snapshot.threads.length));
          const before = yield* countThreads;
          expect(yield* refusal({ ...consult, message: "Something else?" })).toContain(
            "already used",
          );
          expect(yield* refusal({ threadId: callerId })).toContain("cannot consult itself");
          expect(yield* refusal({ threadId: first.threadId })).toContain(
            `side chat of thread ${consultedId}`,
          );
          expect(yield* refusal({ threadId: subagentId })).toContain(
            `subagent of thread ${consultedId}`,
          );
          expect(yield* refusal({ threadId: archivedId })).toContain("archived");
          expect(yield* refusal({ threadId: emptyId })).toContain("no provider conversation");
          expect(yield* refusal({ threadId: "consult-mcp:missing" })).toContain("not found");
          // The tool's own schema stops a message this long before the handler runs.
          const tooLong = yield* invoke("t3_thread_consult", {
            threadId: consultedId,
            message: "a".repeat(120_001),
          }).pipe(Effect.exit);
          expect(tooLong._tag).toBe("Failure");
          // The consulted thread has broader permissions than this caller.
          expect(yield* refusal({ threadId: consultedId }, scopeOf(guardedId))).toContain(
            "full-access",
          );
          // Another environment, a linked caller, and a peer-selected thread, before any routing.
          const elsewhere = "works only from a thread on this environment";
          const linked: McpInvocationContext.McpInvocationScope = {
            ...scopeOf(callerId),
            thread: undefined,
            client: {
              sessionId: "consult-mcp:link",
              label: "Peer",
              access: "full-access",
              linked: true,
            },
          };
          for (const [args, scope] of [
            [{ environmentId: "environment:other" }, undefined],
            [{}, linked],
            [{ contextThreadId: callerId }, linked],
            [{ contextThreadId: consultedId }, undefined],
          ] as const)
            expect(yield* refusal({ threadId: consultedId, ...args }, scope)).toContain(elsewhere);
          expect(yield* countThreads).toBe(before);
          yield* Deferred.succeed(callerGate, undefined);
        }).pipe(Effect.provide(layers));
      }),
    ).pipe(
      Effect.provide(
        FetchHttpClient.layer.pipe(
          Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    ),
  );

  // Fork: two agents settle something, and the consulted thread gets it (toolboxmd/chromeria#1602).
  it.live("an agreement reaches the consulted thread once and marks the asking chat", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = "agree-mcp";
        const cwd = yield* checkpointWorkspace(name);
        const id = (suffix: string) => ThreadId.make(`${name}:${suffix}`);
        const [callerId, otherId, childId] = [id("caller"), id("other"), id("child")];
        const [idleId, busyId, archivedId] = [id("idle"), id("busy"), id("archived")];
        const callers = [callerId, otherId, childId];
        const gate = yield* Deferred.make<void>();
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const layers = consultationLayers(name, {
          capturedTurns,
          terminalGate: (turn) =>
            callers.includes(turn.threadId) ||
            // A side chat's prompt quotes the main thread's messages, so the text alone is no test.
            ([busyId, archivedId].includes(turn.threadId) &&
              /Long work|Use 8px/.test(turn.message.text))
              ? gate
              : undefined,
          response: () => "Yes, agreed.",
        });
        yield* Effect.gen(function* () {
          const { orchestrator, createThread, say, awaitRun, scopeOf, invokeAs } =
            yield* consultationTools(name, cwd);
          const sink = yield* EventSink.EventSinkV2;
          for (const threadId of [idleId, busyId, archivedId]) {
            yield* createThread(threadId, `Design ${threadId}`);
            yield* say(threadId, `${threadId}:first`, "Design the tokens.");
            yield* awaitRun(threadId, "completed");
          }
          yield* createThread(callerId, "Site rebuild");
          yield* createThread(otherId, "Another thread");
          // A child of the thread it consults, whose ordinary sends there are child notices.
          const idle = (yield* orchestrator.getThreadProjection(idleId)).thread;
          yield* sink.write({
            events: [
              {
                id: EventId.make(`${childId}:created`),
                type: "thread.created" as const,
                threadId: childId,
                occurredAt: yield* DateTime.now,
                payload: {
                  ...idle,
                  id: childId,
                  title: "Child of idle",
                  activeProviderThreadId: null,
                  lineage: {
                    ...idle.lineage,
                    rootThreadId: idleId,
                    parentThreadId: idleId,
                    relationshipToParent: "subagent" as const,
                  },
                },
              },
            ],
          });
          for (const threadId of callers) {
            yield* say(threadId, `${threadId}:work`, "Agree with the design thread.");
            yield* awaitRun(threadId, "running");
          }

          const consult = Effect.fn(function* (threadId: ThreadId, askingId = callerId) {
            const opened = yield* invokeAs(scopeOf(askingId), "t3_thread_consult", {
              threadId,
              message: "Do we agree?",
            });
            expect(opened.isError, JSON.stringify(opened)).not.toBe(true);
            const consultation = yield* decodeConsult(opened.structuredContent);
            yield* awaitRun(consultation.threadId, "completed", consultation.runId);
            return consultation.threadId;
          });
          const send = (args: Record<string, unknown>, scope = scopeOf(callerId)) =>
            invokeAs(scope, "t3_thread_send", args);
          const agree = Effect.fn(function* (
            args: Record<string, unknown>,
            scope?: McpInvocationContext.McpInvocationScope,
          ) {
            const sent = yield* send(args, scope);
            expect(sent.isError, JSON.stringify(sent)).not.toBe(true);
            const result = yield* decodeThreadSendResult(sent.structuredContent);
            return { ...result, runId: RunId.make(result.runId!) };
          });
          const refusal = (
            args: Record<string, unknown>,
            scope?: McpInvocationContext.McpInvocationScope,
          ) =>
            send(args, scope).pipe(
              Effect.map((result) => {
                expect(result.isError, JSON.stringify(result)).toBe(true);
                return JSON.stringify(result);
              }),
            );
          const lineState = (sideChatId: ThreadId, askingId = callerId) =>
            orchestrator
              .getThreadProjection(askingId)
              .pipe(
                Effect.map(
                  ({ turnItems }) =>
                    turnItems.flatMap((item) =>
                      item.type === "thread_created" && item.targetThreadId === sideChatId
                        ? [item.consultation?.agreement?.state]
                        : [],
                    )[0],
                ),
              );
          const messagesOf = (threadId: ThreadId, messageId: MessageId) =>
            orchestrator.getThreadProjection(threadId).pipe(
              Effect.map(({ messages, runs, turnItems }) => ({
                message: messages.find((message) => message.id === messageId),
                runs: runs.filter((run) => run.userMessageId === messageId),
                item: turnItems.find(
                  (item) => item.type === "user_message" && item.messageId === messageId,
                ),
              })),
            );

          // Refused before anything is sent: each of these leaves the consultation open.
          const first = yield* consult(idleId);
          const outcome = {
            threadId: idleId,
            message: "/health returned 503, so we retry twice.",
            consultationThreadId: first,
          };
          const linked: McpInvocationContext.McpInvocationScope = {
            ...scopeOf(callerId),
            thread: undefined,
            client: {
              sessionId: `${name}:link`,
              label: "Peer",
              access: "full-access",
              linked: true,
            },
          };
          const elsewhere = "only from the thread that opened the consultation";
          expect(yield* refusal(outcome, scopeOf(otherId))).toContain("opened no consultation");
          expect(yield* refusal({ ...outcome, threadId: busyId })).toContain(
            `Pass threadId ${idleId}`,
          );
          expect(yield* refusal({ ...outcome, environmentId: "environment:other" })).toContain(
            elsewhere,
          );
          expect(yield* refusal(outcome, linked)).toContain(elsewhere);
          expect(yield* refusal({ ...outcome, contextThreadId: callerId }, linked)).toContain(
            elsewhere,
          );
          expect(yield* refusal({ ...outcome, message: "a".repeat(120_000) })).toContain(
            "too long",
          );
          expect(yield* lineState(first)).toBeUndefined();
          expect((yield* orchestrator.getThreadProjection(idleId)).runs).toHaveLength(1);
          // A stored refusal of an earlier attempt sent nothing, so it must not use up the agreement.
          yield* orchestrator
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`command:agreement:${first}:0`),
              threadId: idleId,
              messageId: MessageId.make(`${name}:refused`),
              text: "a".repeat(2_000_000),
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "mcp",
            })
            .pipe(Effect.flip);

          // Idle: starts at once, as text though it begins like a command.
          const started = yield* agree(outcome);
          expect(started).toMatchObject({ threadId: idleId, delivery: "started" });
          expect(yield* lineState(first)).toBe("agreed");
          yield* awaitRun(idleId, "completed", started.runId);
          const prompt = (yield* Ref.get(capturedTurns)).find(
            (turn) => turn.threadId === idleId && turn.text.includes("/health returned 503"),
          );
          expect(prompt?.text).toContain(`the agent in T3 thread "${callerId}" sent this message`);
          expect(yield* messagesOf(idleId, started.messageId)).toMatchObject({
            message: {
              senderThreadId: callerId,
              context: { agreement: { consultationThreadId: first, askingTitle: "Site rebuild" } },
            },
            item: { context: { agreement: { consultationThreadId: first } } },
          });

          // A retry returns the first result, with any key, after the run ended, both threads were
          // renamed and the side chat was deleted. The asking chat keeps its line.
          for (const threadId of [idleId, callerId])
            yield* orchestrator.dispatch({
              type: "thread.metadata.update",
              commandId: CommandId.make(`${threadId}:rename`),
              threadId,
              title: "Renamed",
            });
          yield* orchestrator.dispatch({
            type: "thread.delete",
            commandId: CommandId.make(`${first}:delete`),
            threadId: first,
          });
          expect(yield* agree(outcome)).toEqual(started);
          expect(yield* agree({ ...outcome, clientRequestId: "lost" })).toEqual(started);
          expect(yield* refusal({ ...outcome, message: "We retry once." })).toContain(
            "already sent a different agreement",
          );
          expect(yield* lineState(first)).toBe("agreed");
          expect((yield* orchestrator.getThreadProjection(idleId)).runs).toHaveLength(2);

          // Busy: waits behind the running turn, whatever mode is asked for, and cannot be edited.
          const forIssue = (number: number): PurposeIntent => ({
            version: 1,
            intent: {
              type: "reference",
              reference: { host: "github.com", repository: "example/repo", kind: "issue", number },
            },
          });
          yield* say(busyId, `${busyId}:long`, "Long work.", forIssue(1));
          const long = (yield* messagesOf(busyId, MessageId.make(`${busyId}:long`))).runs[0]!;
          // A steer joins only a turn the provider has started.
          yield* orchestrator.streamStoredEventsFrom({ threadId: busyId, afterSequence: 0 }).pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "provider-turn.updated" &&
                event.runId === long.id &&
                event.payload.status === "running",
            ),
            Stream.take(1),
            Stream.runDrain,
          );
          const promoted = yield* consult(busyId);
          const queued = yield* agree({
            threadId: busyId,
            message: "Use 8px.",
            consultationThreadId: promoted,
            mode: "restart",
          });
          expect(queued).toMatchObject({ status: "queued", delivery: "queued" });
          const edit = yield* orchestrator
            .dispatch({
              type: "queued-run.edit",
              commandId: CommandId.make(`${name}:edit`),
              threadId: busyId,
              runId: queued.runId,
              text: "Use 9px.",
            })
            .pipe(Effect.flip);
          expect(String("cause" in edit ? edit.cause : edit)).toContain("cannot be edited");
          expect(
            (yield* orchestrator.getThreadProjection(busyId)).runs.find((run) => run.id === long.id)
              ?.status,
          ).toBe("running");
          const sendNow = (runId: RunId) =>
            orchestrator.dispatch({
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make(`${name}:send-now:${runId}`),
              threadId: busyId,
              queuedRunId: runId,
              targetRunId: long.id,
              createdBy: "user",
              creationSource: "web",
            });
          // The turn works on an Issue. An agreement for another one stays out, and so does another
          // agent's ordinary message.
          const elsewhereAgreed = yield* agree({
            threadId: busyId,
            message: "Use 4px.",
            consultationThreadId: yield* consult(busyId),
            purposeIntent: forIssue(2),
          });
          const plain = yield* agree({ threadId: busyId, message: "FYI.", mode: "queue" });
          for (const runId of [elsewhereAgreed.runId, plain.runId]) {
            const refused = yield* sendNow(runId).pipe(Effect.flip);
            expect(String("cause" in refused ? refused.cause : refused)).toContain(
              "differs from the running turn's purpose",
            );
            yield* orchestrator.dispatch({
              type: "queued-run.cancel",
              commandId: CommandId.make(`${name}:cancel:${runId}`),
              threadId: busyId,
              runId,
            });
          }
          // Send now moves the message into the running turn, still as the agreement.
          yield* sendNow(queued.runId);
          expect(yield* messagesOf(busyId, queued.messageId)).toMatchObject({
            message: {
              runId: long.id,
              context: { agreement: { consultationThreadId: promoted } },
            },
            item: { context: { agreement: { consultationThreadId: promoted } } },
          });
          expect(yield* lineState(promoted)).toBe("agreed");
          expect(
            yield* agree({
              threadId: busyId,
              message: "Use 8px.",
              consultationThreadId: promoted,
            }),
          ).toEqual(queued);

          // Held: joins the paused queue. Cancelling it marks the line, and a retry stays cancelled.
          yield* say(busyId, `${busyId}:later`, "Later.");
          const dropped = yield* consult(busyId);
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make(`${name}:stop`),
            threadId: busyId,
            runId: long.id,
            holdQueue: true,
          });
          const plan = {
            threadId: busyId,
            message: "Use 12px.",
            consultationThreadId: dropped,
          };
          const held = yield* agree(plan);
          expect(held.delivery).toBe("queued");
          expect((yield* messagesOf(busyId, held.messageId)).runs).toMatchObject([
            { id: held.runId, status: "queued", queueHeld: true },
          ]);
          yield* orchestrator.dispatch({
            type: "queued-run.cancel",
            commandId: CommandId.make(`${name}:cancel`),
            threadId: busyId,
            runId: held.runId,
          });
          expect(yield* lineState(dropped)).toBe("cancelled");
          expect(yield* agree(plan)).toEqual(held);
          expect(yield* lineState(dropped)).toBe("cancelled");
          expect((yield* messagesOf(busyId, held.messageId)).runs).toMatchObject([
            { id: held.runId, status: "cancelled" },
          ]);

          // Still held once the stopped turn has ended: it waits for the user to resume the queue.
          yield* awaitRun(busyId, "interrupted", long.id);
          const paused = yield* consult(busyId);
          const waiting = yield* agree({
            threadId: busyId,
            message: "Use 14px.",
            consultationThreadId: paused,
          });
          expect(waiting).toMatchObject({ status: "queued", delivery: "queued" });
          expect(yield* lineState(paused)).toBe("agreed");
          expect((yield* messagesOf(busyId, waiting.messageId)).runs).toMatchObject([
            { id: waiting.runId, status: "queued", queueHeld: true },
          ]);
          // Ordinary agent messages still run, and the first one's end releases the second. It must not
          // release the agreement, which would then overtake the user's held message.
          yield* agree({ threadId: busyId, message: "First note.", mode: "queue" });
          const second = yield* agree({ threadId: busyId, message: "Second note.", mode: "queue" });
          yield* awaitRun(busyId, "completed", second.runId);
          expect((yield* messagesOf(busyId, waiting.messageId)).runs).toMatchObject([
            { id: waiting.runId, status: "queued", queueHeld: true },
          ]);
          yield* orchestrator.dispatch({
            type: "queue.resume",
            commandId: CommandId.make(`${name}:resume`),
            threadId: busyId,
          });
          yield* awaitRun(busyId, "completed", waiting.runId);
          expect(
            (yield* Ref.get(capturedTurns)).flatMap((turn) =>
              turn.threadId === busyId
                ? (/(First note\.|Second note\.|Later\.|Use 14px\.)$/.exec(turn.text)?.[1] ?? [])
                : [],
            ),
          ).toEqual(["First note.", "Second note.", "Later.", "Use 14px."]);

          // Archiving the consulted thread cancels its queue, the agreement included.
          yield* say(archivedId, `${archivedId}:long`, "Long work.");
          const unread = yield* consult(archivedId);
          yield* agree({
            threadId: archivedId,
            message: "Use 16px.",
            consultationThreadId: unread,
          });
          yield* orchestrator.dispatch({
            type: "thread.archive",
            commandId: CommandId.make(`${name}:archive`),
            threadId: archivedId,
          });
          expect(yield* lineState(unread)).toBe("cancelled");

          // From a child of the consulted thread it is a message like any other, not a notice.
          const fromChild = yield* consult(idleId, childId);
          const own = yield* agree(
            { threadId: idleId, message: "Use 20px.", consultationThreadId: fromChild },
            scopeOf(childId),
          );
          expect(own.delivery).toBe("started");
          const { message } = yield* messagesOf(idleId, own.messageId);
          expect(message).toMatchObject({ createdBy: "agent", senderThreadId: childId });
          expect(message?.notification).toBeUndefined();
          expect(yield* lineState(fromChild, childId)).toBe("agreed");

          // The opener's own turn must still run.
          const late = yield* consult(idleId, otherId);
          yield* Deferred.succeed(gate, undefined);
          yield* awaitRun(otherId, "completed");
          expect(
            yield* refusal(
              { threadId: idleId, message: "Use 24px.", consultationThreadId: late },
              scopeOf(otherId),
            ),
          ).toContain("no longer owns an active thread run");
          expect(yield* lineState(late, otherId)).toBeUndefined();
        }).pipe(Effect.provide(layers));
      }),
    ).pipe(
      Effect.provide(
        FetchHttpClient.layer.pipe(
          Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    ),
  );

  it.live("reports long child results", () =>
    Effect.gen(function* () {
      const result = longFollowupResult;
      const cwd = yield* checkpointWorkspace("delegated-task-status");
      const rawTranscript = yield* readDelegatedTaskStatusTranscript(result);
      const transcript = yield* CodexOrchestratorReplayHarness.decodeTranscript(
        materializeReplayTranscriptWorkspace(rawTranscript, cwd),
      );
      const layerOrchestrator = ProviderReplayHarness.layerProviderReplay(
        {
          name: "delegated-task-status/codex",
          transcript,
          commands: [],
          runtimePolicyOverride: { cwd },
        },
        CodexOrchestratorReplayHarness,
        // The transcript ends before the parent's wake, so wakes are dropped.
        {
          databaseLayer: layerDatabase,
          continuationRequests: Layer.succeed(
            ProviderContinuationRequests.ProviderContinuationRequests,
            { offer: () => Effect.void, take: Effect.never },
          ),
        },
      );
      // SQL spans carry no bound parameters, so this records which thread each tool read.
      const threadRecordReads: Array<{
        readonly threadId: ThreadId;
        readonly fields: ReadonlyArray<string>;
      }> = [];
      // Runs once, right before an acknowledgement commits.
      const acknowledgedRunIds: Array<RunId | undefined> = [];
      let beforeAcknowledgement: Effect.Effect<unknown> | undefined;
      const layerThreads = Layer.effect(
        ThreadManagementService.ThreadManagementService,
        Effect.map(ThreadManagementService.ThreadManagementService, (service) =>
          ThreadManagementService.ThreadManagementService.of({
            ...service,
            dispatch: (command) =>
              Effect.suspend(() => {
                if (command.type === "delegated_task.completion-delivery.acknowledge")
                  acknowledgedRunIds.push(command.resultRunId);
                const hook = beforeAcknowledgement;
                if (
                  hook === undefined ||
                  command.type !== "delegated_task.completion-delivery.acknowledge"
                )
                  return service.dispatch(command);
                beforeAcknowledgement = undefined;
                return hook.pipe(Effect.andThen(service.dispatch(command)));
              }),
            getThreadRecords: (threadId, fields, filter) =>
              Effect.sync(() => threadRecordReads.push({ threadId, fields })).pipe(
                Effect.andThen(service.getThreadRecords(threadId, fields, filter)),
              ),
          }),
        ),
      ).pipe(
        Layer.provide(ThreadManagementService.layer),
        Layer.provideMerge(layerStores),
        Layer.provideMerge(Layer.merge(layerOrchestrator, layerSettings)),
      );
      const layerAdapterRegistry = CodexOrchestratorReplayHarness.makeProviderAdapterRegistryLayer(
        transcript,
      ).pipe(Layer.provide(McpProviderSessions.layer));
      const layerTest = Layer.mergeAll(
        McpHttpServer.layerOrchestratorToolkit,
        McpHttpServer.layerThreadToolkit,
      ).pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(layerAdapterRegistry),
        Layer.provide(layerProviderRegistry),
        Layer.provideMerge(layerSupport.pipe(Layer.provideMerge(layerThreads))),
      );

      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const server = yield* McpServer.McpServer;
        const parentCreate = yield* orchestrator.dispatch({
          type: "thread.create",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("command:mcp-replay-parent:create"),
          threadId: parentThreadId,
          projectId,
          title: "MCP replay parent",
          modelSelection: codexSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("command:mcp-replay-parent:start"),
          threadId: parentThreadId,
          messageId: MessageId.make("message:mcp-replay-parent:start"),
          text: parentPrompt,
          attachments: [],
          modelSelection: codexSelection,
          dispatchMode: { type: "start_immediately" },
        });
        yield* orchestrator
          .streamStoredEventsFrom({
            threadId: parentThreadId,
            afterSequence: parentCreate.sequence,
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "provider-turn.updated" &&
                stored.event.payload.status === "running",
            ),
            Stream.runHead,
            Effect.flatMap(
              Option.match({
                onNone: () => Effect.die("Parent provider turn did not start."),
                onSome: () => Effect.void,
              }),
            ),
          );

        const invocation: McpInvocationContext.McpInvocationScope = {
          environmentId: EnvironmentId.make("environment:mcp-replay"),
          requestNamespace: "mcp-provider-session-replay-parent",
          thread: {
            threadId: parentThreadId,
            providerSessionId: "mcp-provider-session-replay-parent",
            providerInstanceId: codexInstanceId,
          },
          client: undefined,
          capabilities: new Set(["orchestration"]),
          issuedAt: 1,
        };
        const invoke = (name: string, args: Record<string, unknown>, scope = invocation) =>
          server
            .callTool({ name, arguments: args })
            .pipe(
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
              Effect.provideService(McpSchema.McpServerClient, client),
            );

        const delegationStartSequence = yield* orchestrator.getThreadEventSequence(parentThreadId);
        const delegatedCall = yield* invoke("delegate_task", {
          task: delegatedPrompt,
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
          target: {
            providerInstanceId: codexInstanceId,
            model: codexModel,
          },
          mode: "async",
          clientRequestId: "delegate-codex-replay-1",
        });
        const delegatedStart = yield* decodeDelegateTaskResult(
          delegatedCall.structuredContent,
        ).pipe(Effect.orDie);
        expect(delegatedStart.childRunId).not.toBeNull();
        yield* orchestrator
          .streamStoredEventsFrom({
            threadId: parentThreadId,
            afterSequence: delegationStartSequence,
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "context-transfer.created" &&
                stored.event.payload.type === "subagent_result" &&
                stored.event.payload.sourceThreadId === delegatedStart.childThreadId &&
                stored.event.payload.sourcePoint.runId === delegatedStart.childRunId,
            ),
            Stream.runHead,
            Effect.flatMap(
              Option.match({
                onNone: () => Effect.die("Delegated result transfer was not created."),
                onSome: () => Effect.void,
              }),
            ),
          );
        const delegatedStatusCall = yield* invoke("task_status", {
          taskId: delegatedStart.taskId,
        });
        const delegated = yield* decodeDelegateTaskResult(
          delegatedStatusCall.structuredContent,
        ).pipe(Effect.orDie);
        expect(delegated).toMatchObject({
          status: "completed",
          summary: delegatedResult,
          providerInstanceId: codexInstanceId,
          hasPendingChildRuns: false,
          latestTerminalRunId: delegated.childRunId,
          latestTerminalStatus: "completed",
          latestTerminalSummary: null,
          latestTerminalResultContextTransferId: null,
        });
        expect(delegated.resultContextTransferId).not.toBeNull();
        const originalTask = (yield* orchestrator.getThreadProjection(
          parentThreadId,
        )).subagents.find((task) => task.id === delegated.taskId)!;

        // Delegated children are subagent threads too, but T3 owns them, so
        // they keep taking follow-ups (provider-native children do not).
        const delegatedChild = yield* orchestrator.getThreadProjection(
          localChild(delegated.childThreadId),
        );
        expect(delegatedChild.thread.lineage.relationshipToParent).toBe("subagent");
        expect(isProviderNativeSubagentThread(delegatedChild.thread)).toBe(false);
        expect(
          delegatedChild.runs.find((run) => run.id === delegated.childRunId)?.delegatedTaskId,
        ).toBe(delegated.taskId);
        const followupStartSequence = yield* orchestrator.getThreadEventSequence(
          localChild(delegated.childThreadId),
        );
        const runningFollowupCall = yield* invoke("t3_thread_send", {
          threadId: localChild(delegated.childThreadId),
          message: cancellationPrompt,
          clientRequestId: "delegated-child-replay-running-1",
        });
        const runningFollowup = yield* decodeThreadSendResult(
          runningFollowupCall.structuredContent,
        ).pipe(Effect.orDie);
        yield* orchestrator
          .streamStoredEventsFrom({
            threadId: localChild(delegated.childThreadId),
            afterSequence: followupStartSequence,
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "provider-turn.updated" &&
                stored.event.payload.status === "running",
            ),
            Stream.runHead,
            Effect.flatMap(
              Option.match({
                onNone: () => Effect.die("Follow-up provider turn did not start."),
                onSome: () => Effect.void,
              }),
            ),
          );

        const queuedFollowupCall = yield* invoke("t3_thread_send", {
          threadId: localChild(delegated.childThreadId),
          message: queuedFollowupPrompt,
          mode: "queue",
          clientRequestId: "delegated-child-replay-queued-1",
        });
        const queuedFollowup = yield* decodeThreadSendResult(
          queuedFollowupCall.structuredContent,
        ).pipe(Effect.orDie);
        expect(queuedFollowup).toMatchObject({
          status: "queued",
          delivery: "queued",
        });

        const pendingProjection = yield* orchestrator.getThreadProjection(
          localChild(delegated.childThreadId),
        );
        const followupTasks = (yield* orchestrator.getThreadProjection(
          parentThreadId,
        )).subagents.filter(
          (task) => task.childThreadId === delegated.childThreadId && task.id !== delegated.taskId,
        );
        // Fork: requested turns belong to the same job, so no sibling task is minted.
        expect(followupTasks).toHaveLength(0);
        expect(
          pendingProjection.runs.find((run) => run.id === runningFollowup.runId)?.delegatedTaskId,
        ).toBe(delegated.taskId);
        expect(
          pendingProjection.runs.find((run) => run.id === queuedFollowup.runId)?.delegatedTaskId,
        ).toBe(delegated.taskId);
        expect(pendingProjection.runs.find((run) => run.id === delegated.childRunId)?.status).toBe(
          "completed",
        );
        expect(pendingProjection.runs.find((run) => run.id === runningFollowup.runId)?.status).toBe(
          "running",
        );
        expect(pendingProjection.runs.find((run) => run.id === queuedFollowup.runId)?.status).toBe(
          "queued",
        );
        expect(
          (yield* orchestrator.getThreadProjection(parentThreadId)).runs.some(
            (run) => run.status === "running",
          ),
        ).toBe(true);

        const beforeSelfRead = threadRecordReads.length;
        yield* invoke("t3_thread_read", { threadId: parentThreadId, limit: 1 });
        expect(
          threadRecordReads
            .slice(beforeSelfRead)
            .some(({ fields }) => fields.includes("subagents")),
        ).toBe(false);

        const beforeProgress = threadRecordReads.length;
        const progress = yield* invoke("t3_thread_read", {
          threadId: delegated.childThreadId,
          limit: 1,
        });
        const progressPage = yield* decodeThreadRead(progress.structuredContent);
        expect(progressPage.items.map((item) => item.runId)).toEqual([runningFollowup.runId]);
        expect(
          threadRecordReads
            .slice(beforeProgress)
            .some(({ fields }) => fields.includes("turnItems")),
        ).toBe(false);
        const recordReadCountBefore = threadRecordReads.length;
        const pendingStatusCall = yield* invoke("task_status", {
          taskId: delegated.taskId,
        });
        const pendingStatus = yield* decodeDelegateTaskResult(
          pendingStatusCall.structuredContent,
        ).pipe(Effect.orDie);
        expect(
          threadRecordReads
            .slice(recordReadCountBefore)
            .some(({ fields }) => fields.includes("turnItems")),
        ).toBe(false);
        expect(pendingStatus).toMatchObject({
          childRunId: delegated.childRunId,
          status: "completed",
          summary: delegatedResult,
          resultContextTransferId: delegated.resultContextTransferId,
          hasPendingChildRuns: true,
          latestTerminalRunId: delegated.childRunId,
          latestTerminalStatus: "completed",
          latestTerminalSummary: null,
          latestTerminalResultContextTransferId: null,
        });

        const finalSequence = yield* orchestrator.getThreadEventSequence(
          localChild(delegated.childThreadId),
        );
        const finalParentSequence = yield* orchestrator.getThreadEventSequence(parentThreadId);
        const interruptCall = yield* invoke("t3_thread_interrupt", {
          threadId: localChild(delegated.childThreadId),
          runId: runningFollowup.runId,
          reason: "Allow the queued replay follow-up to run.",
          clientRequestId: "interrupt-delegated-child-replay-1",
        });
        const interrupt = yield* decodeThreadInterruptResult(interruptCall.structuredContent).pipe(
          Effect.orDie,
        );
        expect(interrupt).toMatchObject({
          runId: runningFollowup.runId,
          status: "interrupt_requested",
        });
        yield* orchestrator
          .streamStoredEventsFrom({
            threadId: localChild(delegated.childThreadId),
            afterSequence: finalSequence,
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "run.updated" &&
                stored.event.payload.id === queuedFollowup.runId &&
                stored.event.payload.status === "completed",
            ),
            Stream.runHead,
            Effect.flatMap(
              Option.match({
                onNone: () => Effect.die("Queued follow-up did not complete."),
                onSome: () => Effect.void,
              }),
            ),
          );

        const finalProjection = yield* orchestrator.getThreadProjection(
          localChild(delegated.childThreadId),
        );
        expect(finalProjection.runs.find((run) => run.id === runningFollowup.runId)?.status).toBe(
          "interrupted",
        );
        expect(finalProjection.runs.find((run) => run.id === queuedFollowup.runId)?.status).toBe(
          "completed",
        );
        expect(
          finalProjection.turnItems.find(
            (item) => item.runId === runningFollowup.runId && item.type === "run_interrupt_result",
          ),
        ).toMatchObject({
          message: "Stopped by an agent: Allow the queued replay follow-up to run.",
        });
        yield* orchestrator
          .streamStoredEventsFrom({
            threadId: parentThreadId,
            afterSequence: finalParentSequence,
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "context-transfer.created" &&
                stored.event.payload.type === "subagent_result" &&
                stored.event.payload.sourceThreadId === delegated.childThreadId &&
                stored.event.payload.sourcePoint.runId === queuedFollowup.runId,
            ),
            Stream.runHead,
            Effect.flatMap(
              Option.match({
                onNone: () => Effect.die("Queued follow-up result did not reach the parent."),
                onSome: () => Effect.void,
              }),
            ),
          );
        const finishedParent = yield* orchestrator.getThreadProjection(parentThreadId);
        expect(
          finishedParent.contextTransfers.some(
            (transfer) =>
              transfer.type === "subagent_result" &&
              transfer.sourceThreadId === delegated.childThreadId &&
              transfer.sourcePoint.runId === runningFollowup.runId,
          ),
        ).toBe(true);
        const finishedTask = finishedParent.subagents.find((task) => task.id === delegated.taskId)!;
        const {
          completionDelivery: _firstDelivery,
          completionSource: _firstCompletionSource,
          updatedAt: _firstUpdatedAt,
          ...firstResult
        } = originalTask;
        const {
          completionDelivery: _delivery,
          completionSource: _completionSource,
          followUpResult,
          updatedAt: _updatedAt,
          ...stableResult
        } = finishedTask;
        expect(stableResult).toEqual(firstResult);
        expect(followUpResult).toBe(result);
        expect(finishedTask.completionSource).toEqual({
          runId: queuedFollowup.runId,
          purpose: finalProjection.runs.find((run) => run.id === queuedFollowup.runId)?.purpose,
        });
        expect(
          finishedParent.subagents.filter((task) => task.childThreadId === delegated.childThreadId),
        ).toHaveLength(1);
        // Fork: the task keeps its first result; follow-up results arrive as their own transfers.
        expect(finishedTask).toMatchObject({
          status: "completed",
          result: delegatedResult,
        });
        expect(
          finishedParent.contextTransfers.filter(
            (transfer) =>
              transfer.type === "subagent_result" &&
              transfer.sourceThreadId === delegated.childThreadId,
          ),
        ).toHaveLength(3);
        expect(finishedTask.completionDelivery?.state).toBe("claimed");
        const transferReads: Array<string> = [];
        const messageReads: Array<string> = [];
        const runReads: Array<string> = [];
        const projectionTableReads: Array<string> = [];
        const acknowledgementReads: Array<string> = [];
        const tracer = Tracer.make({
          span(options) {
            const span = new Tracer.NativeSpan(options);
            const end = span.end.bind(span);
            span.end = (endTime, exit) => {
              end(endTime, exit);
              const query = span.attributes.get("db.query.text");
              if (typeof query !== "string") return;
              let parent = Option.getOrUndefined(span.parent);
              while (parent?._tag === "Span") {
                if (
                  parent.name === "Orchestrator.dispatchDelegatedTaskCompletionDeliveryResolution"
                ) {
                  acknowledgementReads.push(query);
                  break;
                }
                parent = Option.getOrUndefined(parent.parent);
              }
              for (const [, table] of query.matchAll(/FROM orchestration_v2_projection_(\w+)/gi)) {
                projectionTableReads.push(table!);
              }
              if (/SELECT[\s\S]*FROM orchestration_v2_projection_context_transfers/i.test(query)) {
                transferReads.push(query);
              }
              if (/SELECT\s+payload_json\s+FROM orchestration_v2_projection_runs/i.test(query)) {
                runReads.push(query);
              }
              if (
                /SELECT\s+payload_json\s+FROM orchestration_v2_projection_messages/i.test(query)
              ) {
                messageReads.push(query);
              }
            };
            return span;
          },
        });
        const wait = yield* invoke(
          "t3_thread_wait",
          { threadId: delegated.childThreadId, runId: queuedFollowup.runId },
          { ...invocation, thread: undefined },
        ).pipe(Effect.withTracer(tracer));
        expect(wait.isError).not.toBe(true);
        const expectedWait = {
          threadId: delegated.childThreadId,
          runId: queuedFollowup.runId,
          status: "completed",
          timedOut: false,
        };
        expect(wait.structuredContent).toEqual(expectedWait);
        expect(messageReads).toEqual([]);
        expect(transferReads).toHaveLength(0);
        const settledWait = yield* invoke(
          "t3_thread_wait",
          {
            threadId: delegated.childThreadId,
            runId: queuedFollowup.runId,
            untilDelegatedWorkSettled: true,
          },
          { ...invocation, thread: undefined },
        ).pipe(Effect.withTracer(tracer));
        expect(settledWait.isError).not.toBe(true);
        expect(settledWait.structuredContent).toMatchObject({
          ...expectedWait,
          resultRun: { runId: queuedFollowup.runId, status: "completed" },
        });
        expect(messageReads.length).toBeGreaterThan(0);
        expect(messageReads.every((query) => query.includes("$.notification.source.kind"))).toBe(
          true,
        );
        const parentlessRead = yield* invoke(
          "t3_thread_read",
          {
            threadId: delegated.childThreadId,
            limit: 100,
            maxCharsPerItem: 50_000,
          },
          { ...invocation, thread: undefined },
        ).pipe(Effect.withTracer(tracer));
        expect(parentlessRead.isError).not.toBe(true);
        expect(transferReads).toHaveLength(0);
        const afterParentlessRead = yield* orchestrator.getThreadProjection(parentThreadId);
        expect(
          afterParentlessRead.subagents.find((task) => task.id === delegated.taskId)
            ?.completionDelivery?.state,
        ).toBe("claimed");

        const read = yield* invoke("t3_thread_read", {
          threadId: localChild(delegated.childThreadId),
          limit: 100,
        }).pipe(Effect.withTracer(tracer));
        expect(read.isError).not.toBe(true);
        expect(transferReads.length).toBeGreaterThan(0);
        const firstPage = yield* decodeThreadRead(read.structuredContent);
        const finalItem = firstPage.items.find((item) => item.text === result.slice(0, 500));
        expect(finalItem).toBeDefined();
        if (result.length > 500) {
          yield* invoke("t3_thread_read", {
            threadId: delegated.childThreadId,
            itemId: finalItem!.itemId,
            textOffset: result.length,
          });
        } else {
          const parentlessPage = yield* decodeThreadRead(parentlessRead.structuredContent);
          expect(firstPage.items.map((item) => [item.itemId, item.text])).toEqual(
            parentlessPage.items.map((item) => [item.itemId, item.text]),
          );
        }
        let text = finalItem!.text ?? "";
        let nextTextOffset = finalItem?.nextTextOffset ?? null;
        while (nextTextOffset !== null) {
          const beforeContinuation = yield* orchestrator.getThreadProjection(parentThreadId);
          expect(
            beforeContinuation.subagents.find((task) => task.id === delegated.taskId)
              ?.completionDelivery?.state,
          ).toBe("claimed");
          const continuation = yield* invoke("t3_thread_read", {
            threadId: delegated.childThreadId,
            itemId: finalItem!.itemId,
            textOffset: nextTextOffset,
            maxCharsPerItem: 50_000,
          }).pipe(Effect.withTracer(tracer));
          const nextPage = yield* decodeThreadRead(continuation.structuredContent);
          text += nextPage.items[0]?.text ?? "";
          nextTextOffset = nextPage.items[0]?.nextTextOffset ?? null;
        }
        expect(text).toBe(result);
        // The acknowledgement reads the task and its spawning run by id, and that run's cohort,
        // not the parent's history.
        expect(acknowledgementReads.length).toBeGreaterThan(0);
        expect(
          acknowledgementReads.filter(
            (query) =>
              /FROM orchestration_v2_projection_(nodes|run_attempts)\b/.test(query) ||
              (/FROM orchestration_v2_projection_runs\b/.test(query) &&
                !query.includes("AND run_id IN")) ||
              (/FROM orchestration_v2_projection_subagents\b/.test(query) &&
                !query.includes("AND subagent_id IN") &&
                !query.includes("AND run_id IN")),
          ),
        ).toEqual([]);
        const afterRead = yield* orchestrator.getThreadProjection(parentThreadId);
        expect(
          afterRead.subagents.find((task) => task.id === delegated.taskId)?.completionDelivery
            ?.state,
        ).toBe("acknowledged");

        const finalStatusCall = yield* invoke("task_status", {
          taskId: delegated.taskId,
        });
        const finalStatus = yield* decodeDelegateTaskResult(finalStatusCall.structuredContent).pipe(
          Effect.orDie,
        );
        expect(finalStatus).toMatchObject({
          childRunId: delegated.childRunId,
          status: "completed",
          summary: delegatedResult,
          resultContextTransferId: delegated.resultContextTransferId,
          hasPendingChildRuns: false,
          latestTerminalRunId: queuedFollowup.runId,
          latestTerminalStatus: "completed",
          latestTerminalSummary: result,
        });
        // Fork (pingdotgg/t3code#13490): the follow-up result reaches the parent as its own transfer.
        const followupTransfer = finishedParent.contextTransfers.find(
          (transfer) =>
            transfer.type === "subagent_result" &&
            transfer.sourcePoint.runId === queuedFollowup.runId,
        );
        expect(followupTransfer).toBeDefined();
        expect(finalStatus.latestTerminalResultContextTransferId).toBe(followupTransfer?.id);
        expect(finalStatus.latestTerminalResultContextTransferId).not.toBe(
          delegated.resultContextTransferId,
        );

        const messageReadsBeforeCapabilities = messageReads.length;
        const tableReadsBeforeCapabilities = projectionTableReads.length;
        const capabilities = yield* invoke("orchestrator_capabilities", {}).pipe(
          Effect.withTracer(tracer),
        );
        expect(capabilities.isError).not.toBe(true);
        expect(messageReads).toHaveLength(messageReadsBeforeCapabilities);
        // The caller check reads only the thread row, never its history.
        expect(new Set(projectionTableReads.slice(tableReadsBeforeCapabilities))).toEqual(
          new Set(["threads"]),
        );
        const runReadsBeforeStatus = runReads.length;
        const transferReadsBeforeStatus = transferReads.length;
        const threadRecordReadsBeforeStatus = threadRecordReads.length;
        const statusAgain = yield* invoke("task_status", { taskId: delegated.taskId }).pipe(
          Effect.withTracer(tracer),
        );
        expect(statusAgain.isError).not.toBe(true);
        // A task wait reads result transfers and runs from the child; the parent's stay unread.
        expect(runReads).toHaveLength(runReadsBeforeStatus + 1);
        expect(transferReads).toHaveLength(transferReadsBeforeStatus + 1);
        expect(
          threadRecordReads
            .slice(threadRecordReadsBeforeStatus)
            .filter(({ fields }) => fields.includes("runs") || fields.includes("contextTransfers"))
            .map(({ threadId }) => threadId),
        ).toEqual([delegated.childThreadId]);

        // The provider holds the follow-up's result unread, and someone stopped a later follow-up.
        const beforeStop = yield* orchestrator.getThreadProjection(parentThreadId);
        const childBeforeStop = yield* orchestrator.getThreadProjection(delegated.childThreadId!);
        const finishedRun = childBeforeStop.runs.find((run) => run.id === queuedFollowup.runId)!;
        const stoppedRunId = RunId.make("run:mcp-stopped-follow-up");
        const now = yield* DateTime.now;
        const unreadTask = beforeStop.subagents.find((task) => task.id === delegated.taskId)!;
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("event:mcp-stopped-follow-up:run"),
              type: "run.created",
              threadId: finishedRun.threadId,
              runId: stoppedRunId,
              occurredAt: now,
              payload: {
                ...finishedRun,
                id: stoppedRunId,
                ordinal: finishedRun.ordinal + 1,
                status: "interrupted",
              },
            },
            {
              id: EventId.make("event:mcp-stopped-follow-up:transfer"),
              type: "context-transfer.created",
              threadId: parentThreadId,
              occurredAt: now,
              payload: {
                ...followupTransfer!,
                id: ContextTransferId.make("transfer:mcp-stopped-follow-up"),
                sourcePoint: { threadId: finishedRun.threadId, runId: stoppedRunId },
              },
            },
            {
              id: EventId.make("event:mcp-stopped-follow-up:task"),
              type: "subagent.updated",
              threadId: parentThreadId,
              occurredAt: now,
              payload: {
                ...unreadTask,
                completionDelivery: { state: "delivered", observedByRunId: null },
              },
            },
          ],
        });
        const deliveryState = orchestrator
          .getThreadProjection(parentThreadId)
          .pipe(
            Effect.map(
              (projection) =>
                projection.subagents.find((task) => task.id === delegated.taskId)
                  ?.completionDelivery?.state,
            ),
          );
        const stoppedStatus = yield* decodeDelegateTaskResult(
          (yield* invoke("task_status", { taskId: delegated.taskId })).structuredContent,
        ).pipe(Effect.orDie);
        expect(stoppedStatus.latestTerminalRunId).toBe(stoppedRunId);
        expect(yield* deliveryState).toBe("delivered");
        // Another follow-up finishes while the page is read. Its result was not on that page.
        const sink = yield* EventSink.EventSinkV2;
        const recordTask = (label: string, task: typeof unreadTask) =>
          sink.write({
            events: [
              {
                id: EventId.make(`event:mcp-stopped-follow-up:${label}`),
                type: "subagent.updated",
                threadId: parentThreadId,
                occurredAt: now,
                payload: task,
              },
            ],
          });
        const deliveredTask = {
          ...unreadTask,
          completionDelivery: { state: "delivered" as const, observedByRunId: null },
        };
        beforeAcknowledgement = recordTask("newer", {
          ...unreadTask,
          completionSource: {
            ...unreadTask.completionSource!,
            runId: RunId.make("run:mcp-newer-follow-up"),
          },
          completionDelivery: { state: "claimed", observedByRunId: null },
        }).pipe(Effect.orDie);
        yield* invoke("t3_thread_read", {
          threadId: delegated.childThreadId,
          itemId: finalItem!.itemId,
          textOffset: result.length - 1,
        });
        expect(yield* deliveryState).toBe("claimed");
        // A wake can still hold this result while a newer one waits, so the read names it.
        yield* recordTask("waiting", {
          ...unreadTask,
          completionSource: {
            ...unreadTask.completionSource!,
            runId: RunId.make("run:mcp-newer-follow-up"),
          },
          completionDelivery: { state: "pending", observedByRunId: null },
        });
        acknowledgedRunIds.length = 0;
        yield* invoke("t3_thread_read", {
          threadId: delegated.childThreadId,
          itemId: finalItem!.itemId,
          textOffset: result.length - 1,
        });
        expect(acknowledgedRunIds).toEqual([queuedFollowup.runId]);
        expect(yield* deliveryState).toBe("pending");
        yield* recordTask("restored", deliveredTask);
        // Reading the finished result in the child's thread acknowledges it.
        let shown = "";
        let offset: number | null = 0;
        while (offset !== null) {
          expect(yield* deliveryState).toBe("delivered");
          const page: typeof firstPage = yield* decodeThreadRead(
            (yield* invoke("t3_thread_read", {
              threadId: delegated.childThreadId,
              itemId: finalItem!.itemId,
              textOffset: offset,
              maxCharsPerItem: 50_000,
            })).structuredContent,
          );
          shown += page.items[0]?.text ?? "";
          offset = page.items[0]?.nextTextOffset ?? null;
        }
        expect(shown).toBe(result);
        expect(yield* deliveryState).toBe("acknowledged");

        // Archiving detaches the provider session, so it must not land under the caller's own turn.
        const beforeSelfArchive = yield* orchestrator.getThreadProjection(parentThreadId);
        expect(beforeSelfArchive.runs.map((run) => run.status)).toContain("running");
        yield* invoke("t3_thread_organize", { action: "archive" });
        const afterSelfArchive = yield* orchestrator.getThreadProjection(parentThreadId);
        expect(afterSelfArchive.thread.archivedAt).toBeNull();
      }).pipe(Effect.provide(layerTest));
    }),
  );
});
