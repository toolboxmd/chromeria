import * as ServerConfig from "../config.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as HandoffImport from "../peer/handoff/HandoffImport.ts";
import * as ThreadHandoff from "../peer/handoff/ThreadHandoff.ts";
import * as ThreadImportService from "../orchestration-v2/ThreadImportService.ts";
import * as ThreadViewers from "../orchestration-v2/ThreadViewers.ts";
import * as PeerLinkRequests from "../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { executionPurposeOf } from "@t3tools/contracts/executionPurpose";
import { LEGACY_EXECUTION_PURPOSE, type PurposeIntent } from "@t3tools/contracts/executionPurpose";
import type {
  OrchestrationV2ServerCommand,
  OrchestrationV2ProviderCapabilities,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpDelegateTaskResult,
  OrchestratorMcpRunGroupCancelResult,
  OrchestratorMcpRunGroupResult,
} from "@t3tools/contracts/orchestratorMcp";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Clock from "effect/Clock";
import * as TestClock from "effect/testing/TestClock";
import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";

import { ClaudeProviderCapabilities } from "../orchestration-v2/Adapters/ClaudeAdapter.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import {
  DispatchModeLimit,
  type DispatchModeRefusal,
} from "../orchestration-v2/DispatchModeLimit.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import { runGroupWakeDetail } from "../orchestration-v2/RunGroups.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ThreadSearch from "../orchestration-v2/ThreadSearch.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ServerSettings from "../serverSettings.ts";
import { layerLoopbackServerTest } from "../testUtils/loopbackHttpServer.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as McpHttpServer from "./McpHttpServer.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import * as McpSessionRegistry from "./McpSessionRegistry.ts";

/** These tests never move a thread; upstream removed the shared handoff testkit. */
const layerHandoffUnused = Layer.merge(
  Layer.mock(ThreadHandoff.ThreadHandoff)({}),
  Layer.mock(HandoffImport.HandoffImport)({}),
);

const parentThreadId = ThreadId.make("thread:run-group-parent");
const projectId = ProjectId.make("project:run-group");
const codex = ProviderInstanceId.make("codex");
const claude = ProviderInstanceId.make("claudeAgent");
const codexModel = "gpt-5.4";
const claudeModel = "claude-sonnet-4-6";
const codexColor = { instanceId: codex, model: codexModel };
const claudeColor = { instanceId: claude, model: claudeModel };
/** A Color whose provider this environment does not have, so it cannot start. */
const ghostColor = { instanceId: ProviderInstanceId.make("ghost"), model: "ghost-1" };

const referenceA = {
  host: "github.com",
  repository: "example/repo",
  kind: "issue",
  number: 11,
} as const;
const referenceB = { ...referenceA, number: 12 } as const;
const parentIntent = { version: 1, intent: { type: "reference", reference: referenceA } } as const;

const decodeTask = Schema.decodeUnknownEffect(OrchestratorMcpDelegateTaskResult);
const decodeGroup = Schema.decodeUnknownEffect(OrchestratorMcpRunGroupResult);
const decodeGroupCancel = Schema.decodeUnknownEffect(OrchestratorMcpRunGroupCancelResult);

// A declared tool failure arrives as `isError` with its payload as JSON text.
const declaredFailure = (result: McpSchema.CallToolResult) => {
  const text = result.content[0];
  return result.isError === true && text?.type === "text" ? JSON.parse(text.text) : undefined;
};

/** How a turn ends: an answer, a provider failure, or nothing until it is interrupted. */
type TurnOutcome = "complete" | "fail" | "hang" | { readonly completeAfter: Effect.Effect<void> };

function provider(instanceId: ProviderInstanceId, driver: string, model: string): ServerProvider {
  return {
    instanceId,
    driver: ProviderDriverKind.make(driver),
    enabled: true,
    installed: true,
    version: "test",
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-10-19T00:00:00.000Z",
    models: [{ slug: model, name: model, isCustom: false, capabilities: null }],
    slashCommands: [],
    skills: [],
  };
}

function adapter(
  instanceId: ProviderInstanceId,
  driverName: string,
  capabilities: OrchestrationV2ProviderCapabilities,
  outcome: (
    turn: ProviderAdapter.ProviderAdapterTurnInput,
    instanceId: ProviderInstanceId,
  ) => Effect.Effect<TurnOutcome>,
  beforeOpen?: (
    input: ProviderAdapter.ProviderAdapterOpenSessionInput,
  ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterOpenSessionError>,
): ProviderAdapter.ProviderAdapter["Service"] {
  const driver = ProviderDriverKind.make(driverName);
  const unsupported = () =>
    Effect.fail(new ProviderAdapter.ProviderAdapterProtocolError({ driver, detail: "unused" }));
  return {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (sessionInput) =>
      Effect.gen(function* () {
        if (beforeOpen) yield* beforeOpen(sessionInput);
        // Buffered like the real adapters: the session's event pump can subscribe after a turn starts.
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const now = yield* DateTime.now;
        const providerSession: OrchestrationV2ProviderSession = {
          id: sessionInput.providerSessionId,
          driver,
          providerInstanceId: instanceId,
          status: "ready",
          cwd: sessionInput.runtimePolicy.cwd ?? process.cwd(),
          model: sessionInput.modelSelection.model,
          capabilities,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        };
        const publish = (batch: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
          Effect.forEach(batch, (event) => Queue.offer(events, event), { discard: true });
        const turns = new Map<ProviderTurnId, ProviderAdapter.ProviderAdapterTurnInput>();
        const providerTurn = (
          turn: ProviderAdapter.ProviderAdapterTurnInput,
          id: ProviderTurnId,
          status: "running" | "completed" | "failed" | "interrupted",
          at: DateTime.Utc,
        ): ProviderAdapter.ProviderAdapterEvent => ({
          type: "provider_turn.updated",
          driver,
          providerTurn: {
            model: "provider-reported",
            id,
            providerThreadId: turn.providerThread.id,
            nodeId: turn.rootNodeId,
            runAttemptId: turn.attemptId,
            nativeTurnRef: {
              driver,
              nativeId: `native-turn:${turn.threadId}:${turn.runOrdinal}`,
              strength: "strong",
            },
            ordinal: turn.providerTurnOrdinal,
            status,
            startedAt: at,
            completedAt: status === "running" ? null : at,
          },
        });
        const finish = (
          turn: ProviderAdapter.ProviderAdapterTurnInput,
          id: ProviderTurnId,
          ending: "complete" | "fail",
        ) =>
          Effect.gen(function* () {
            const at = yield* DateTime.now;
            const status = ending === "complete" ? "completed" : "failed";
            yield* publish([
              providerTurn(turn, id, status, at),
              {
                type: "turn_item.updated",
                driver,
                turnItem: {
                  id: TurnItemId.make(`turn-item:${turn.threadId}:${turn.runOrdinal}:assistant`),
                  threadId: turn.threadId,
                  runId: turn.runId,
                  nodeId: turn.rootNodeId,
                  providerThreadId: turn.providerThread.id,
                  providerTurnId: id,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: turn.runOrdinal * 100 + 1,
                  status: "completed",
                  title: null,
                  startedAt: at,
                  completedAt: at,
                  updatedAt: at,
                  type: "assistant_message",
                  messageId: MessageId.make(
                    `message:${turn.threadId}:${turn.runOrdinal}:assistant`,
                  ),
                  text: `${instanceId} ${ending === "complete" ? "answered" : "gave up"}.`,
                  streaming: false,
                },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: turn.providerThread.id,
                providerTurnId: id,
                runOrdinal: turn.runOrdinal,
                ...(ending === "complete"
                  ? { status: "completed" as const, failure: null }
                  : {
                      status: "failed" as const,
                      failureItemOrdinal: turn.runOrdinal * 100 + 2,
                      failure: makeProviderFailure({
                        message: "Simulated provider failure.",
                        code: "simulated_failure",
                        class: "provider_error",
                      }),
                    }),
                threadDisposition: "reusable",
              },
            ]);
          });
        return {
          instanceId,
          driver,
          providerSessionId: sessionInput.providerSessionId,
          providerSession,
          events: Stream.fromQueue(events),
          ensureThread: (threadInput) =>
            Effect.gen(function* () {
              const createdAt = yield* DateTime.now;
              const nativeId = `${driverName}:${threadInput.threadId}`;
              return {
                id: ProviderThreadId.make(`provider-thread:${nativeId}`),
                driver,
                providerInstanceId: instanceId,
                providerSessionId: sessionInput.providerSessionId,
                appThreadId: threadInput.threadId,
                ownerNodeId: null,
                nativeThreadRef: { driver, nativeId, strength: "strong" },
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
          startTurn: (turn) =>
            Effect.gen(function* () {
              const id = ProviderTurnId.make(
                `provider-turn:${instanceId}:${turn.threadId}:${turn.runOrdinal}`,
              );
              turns.set(id, turn);
              yield* publish([providerTurn(turn, id, "running", yield* DateTime.now)]);
              const ending = yield* outcome(turn, instanceId);
              if (ending === "hang") return;
              if (typeof ending === "object") {
                yield* ending.completeAfter.pipe(
                  Effect.andThen(finish(turn, id, "complete")),
                  Effect.forkDetach,
                );
                return;
              }
              yield* finish(turn, id, ending);
            }),
          steerTurn: () => Effect.void,
          interruptTurn: ({ providerThread, providerTurnId }) =>
            Effect.gen(function* () {
              const turn = turns.get(providerTurnId);
              const at = yield* DateTime.now;
              yield* publish([
                ...(turn === undefined
                  ? []
                  : [providerTurn(turn, providerTurnId, "interrupted", at)]),
                {
                  type: "turn.terminal",
                  driver,
                  providerThreadId: providerThread.id,
                  providerTurnId,
                  runOrdinal: turn?.runOrdinal ?? 1,
                  status: "interrupted",
                  failure: null,
                  threadDisposition: "reusable",
                },
              ]);
            }),
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: unsupported,
          rollbackThread: unsupported,
          forkThread: unsupported,
        };
      }),
  };
}

const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "run-group-test", version: "1.0.0" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "run-group-test", version: "1.0.0" },
  },
  getClient: Effect.die("unused"),
});

const unusedScheduledTasks = Layer.succeed(
  ScheduledTaskService.ScheduledTaskService,
  ScheduledTaskService.ScheduledTaskService.of({
    list: () => Effect.succeed({ tasks: [] }),
    find: () => Effect.die("unused"),
    findSettled: () => Effect.die("unused"),
    subscribeList: () => Stream.succeed({ tasks: [] }),
    upsert: () => Effect.die("unused"),
    setEnabled: () => Effect.die("unused"),
    delete: () => Effect.die("unused"),
    runNow: () => Effect.die("unused"),
    rotateWebhookToken: () => Effect.die("unused"),
    listWebhookDeliveries: () => Effect.die("unused"),
    getWebhookDelivery: () => Effect.die("unused"),
    triggerWebhook: () => Effect.die("unused"),
    deleteForThread: () => Effect.die("unused"),
    moveThreadTasks: () => Effect.die("unused"),
  }),
);

function waitForProjection(
  orchestrator: Orchestrator.OrchestratorV2Shape,
  threadId: ThreadId,
  predicate: (projection: OrchestrationV2ThreadProjection) => boolean,
) {
  return Effect.gen(function* () {
    const afterSequence = yield* orchestrator.getThreadEventSequence(threadId);
    const current = yield* orchestrator.getThreadProjection(threadId);
    if (predicate(current)) return current;
    const matched = yield* orchestrator.streamStoredEventsFrom({ threadId, afterSequence }).pipe(
      Stream.mapEffect(() => orchestrator.getThreadProjection(threadId)),
      Stream.filter(predicate),
      Stream.runHead,
    );
    return Option.getOrThrow(matched);
  });
}

const newerRunId = RunId.make("run:newer-follow-up");

/**
 * A parent thread with a live turn on Codex, the orchestrator MCP toolkit,
 * and child turns that end as `outcome` decides (the parent's own turn hangs).
 */
const withParent = <A, E>(
  settings: Parameters<typeof ServerSettings.layerTest>[0],
  outcome: (
    turn: ProviderAdapter.ProviderAdapterTurnInput,
    instanceId: ProviderInstanceId,
  ) => Effect.Effect<TurnOutcome>,
  body: (harness: {
    readonly orchestrator: Orchestrator.OrchestratorV2Shape;
    readonly threadManagement: ThreadManagementService.ThreadManagementServiceShape;
    readonly invoke: (
      name: string,
      args: Record<string, unknown>,
    ) => Effect.Effect<
      McpSchema.CallToolResult,
      McpSchema.InternalError | McpSchema.InvalidParams | McpSchema.McpErrorBase
    >;
    readonly invokeAs: (
      threadId: ThreadId,
      name: string,
      args: Record<string, unknown>,
    ) => Effect.Effect<
      McpSchema.CallToolResult,
      McpSchema.InternalError | McpSchema.InvalidParams | McpSchema.McpErrorBase
    >;
    readonly offers: Ref.Ref<
      ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
    >;
    readonly firstOffer: Effect.Effect<ProviderContinuationRequests.ProviderContinuationRequest>;
    /** The first wake offered to the parent itself. */
    readonly parentOffer: Effect.Effect<ProviderContinuationRequests.ProviderContinuationRequest>;
    readonly drain: Effect.Effect<number, EffectWorker.OrchestrationEffectWorkerError>;
    /** From here on, a newer result commits right before each acknowledgement does. */
    readonly finishBeforeAcknowledgement: () => void;
    /**
     * Calls a tool over HTTP, as an agent on this machine or as one on a linked machine that acts
     * in the parent's context. With `dropped`, the caller leaves before its answer is written.
     */
    readonly post: (
      reader: "same machine" | "linked machine",
      name: string,
      args: Record<string, unknown>,
      options?: { readonly dropped: boolean },
    ) => Effect.Effect<void>;
    /** The next acknowledgement that was dispatched. */
    readonly acknowledged: Effect.Effect<void>;
    /** Fails the parent's ended run, which holds its queued one. */
    readonly holdQueued: Effect.Effect<void>;
    /** The result each acknowledgement named, in order. */
    readonly acknowledgedRunIds: ReadonlyArray<RunId | undefined>;
    /** Turns a finished task into one that ran on a linked environment. */
    readonly linkTask: (taskId: NodeId) => Effect.Effect<void>;
  }) => Effect.Effect<A, E, Orchestrator.OrchestratorV2>,
  purposeIntent?: PurposeIntent,
  installationGateLayer?: typeof ProviderInstallationGate.layer,
  beforeOpen?: Parameters<typeof adapter>[4],
  customProviders?: {
    readonly providers: ReadonlyArray<ServerProvider>;
    readonly extraAdapters?: ReadonlyArray<{
      readonly instanceId: ProviderInstanceId;
      readonly driver: string;
      readonly capabilities: OrchestrationV2ProviderCapabilities;
    }>;
  },
  /** Ends the parent's own turn, and leaves queued effects to `drain`. */
  endParentTurn?: Effect.Effect<void>,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const cwd = yield* checkpointWorkspace("run-groups");
      const childOutcome = (
        turn: ProviderAdapter.ProviderAdapterTurnInput,
        instanceId: ProviderInstanceId,
      ) =>
        turn.threadId === parentThreadId
          ? Effect.succeed<TurnOutcome>(
              endParentTurn === undefined || turn.runOrdinal > 1
                ? "hang"
                : { completeAfter: endParentTurn },
            )
          : outcome(turn, instanceId);
      const layerRegistry = ProviderAdapterRegistry.layerFromAdapters([
        adapter(codex, "codex", CodexProviderCapabilities, childOutcome),
        adapter(claude, "claudeAgent", ClaudeProviderCapabilities, childOutcome, beforeOpen),
        ...(customProviders?.extraAdapters ?? []).map((entry) =>
          adapter(entry.instanceId, entry.driver, entry.capabilities, childOutcome),
        ),
      ]);
      let finishesBeforeAcknowledgement = false;
      const acknowledgedRunIds: Array<RunId | undefined> = [];
      const acknowledgements = yield* Queue.unbounded<void>();
      const offers = yield* Ref.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const firstOffer =
        yield* Deferred.make<ProviderContinuationRequests.ProviderContinuationRequest>();
      const parentOffer =
        yield* Deferred.make<ProviderContinuationRequests.ProviderContinuationRequest>();
      // Records each wake the parent would get instead of starting its turn.
      const layerOffers = Layer.succeed(ProviderContinuationRequests.ProviderContinuationRequests, {
        offer: (request) =>
          Ref.update(offers, (existing) => [...existing, request]).pipe(
            Effect.andThen(Deferred.succeed(firstOffer, request)),
            Effect.andThen(
              request.threadId === parentThreadId
                ? Deferred.succeed(parentOffer, request)
                : Effect.void,
            ),
            Effect.asVoid,
          ),
        take: Effect.never,
      });
      const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
        {
          name: "run-groups",
          runtimePolicyOverride: {
            cwd,
            approvalPolicy: "never",
            sandboxPolicy: {
              type: "readOnly",
              access: { type: "fullAccess" },
              networkAccess: false,
            },
          },
        },
        layerRegistry,
        {
          installationGateLayer,
          continuationRequests: layerOffers,
          runEffectWorker: endParentTurn === undefined,
        },
      );
      const layerSettings = ServerSettings.layerTest(settings);
      const layerOrchestration = Layer.merge(
        layerOrchestrator,
        Layer.effect(
          ThreadManagementService.ThreadManagementService,
          Effect.gen(function* () {
            const service = yield* ThreadManagementService.ThreadManagementService;
            const sink = yield* EventSink.EventSinkV2;
            return ThreadManagementService.ThreadManagementService.of({
              ...service,
              dispatch: (command) =>
                Effect.gen(function* () {
                  if (command.type === "delegated_task.completion-delivery.acknowledge")
                    acknowledgedRunIds.push(command.resultRunId);
                  if (
                    finishesBeforeAcknowledgement &&
                    command.type === "delegated_task.completion-delivery.acknowledge"
                  ) {
                    const { subagents } = yield* service
                      .getThreadRecords(command.parentThreadId, ["subagents"])
                      .pipe(Effect.orDie);
                    const task = subagents.find((row) => row.id === command.taskId)!;
                    yield* sink
                      .write({
                        events: [
                          {
                            id: EventId.make(`event:newer:${command.commandId}`),
                            type: "subagent.updated",
                            threadId: command.parentThreadId,
                            occurredAt: task.updatedAt,
                            payload: {
                              ...task,
                              completionSource: {
                                runId: newerRunId,
                                purpose: executionPurposeOf(task),
                              },
                              completionDelivery: { state: "claimed", observedByRunId: null },
                            },
                          },
                        ],
                      })
                      .pipe(Effect.orDie);
                  }
                  const dispatched = yield* service.dispatch(command);
                  if (command.type === "delegated_task.completion-delivery.acknowledge")
                    yield* Queue.offer(acknowledgements, undefined);
                  return dispatched;
                }),
            });
          }),
        ).pipe(
          Layer.provide(ThreadManagementService.layer),
          Layer.provide(layerOrchestrator),
          Layer.provide(layerSettings),
          Layer.provide(
            CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
          ),
        ),
      );
      const sameMachine: McpInvocationContext.McpThreadInvocationScope = {
        environmentId: EnvironmentId.make("environment:run-group"),
        requestNamespace: "mcp-provider-session-run-group",
        thread: {
          threadId: parentThreadId,
          providerSessionId: "mcp-provider-session-run-group",
          providerInstanceId: codex,
        },
        client: undefined,
        capabilities: new Set(["orchestration"]),
        issuedAt: 1,
      };
      // Holds an answer that is ready until its caller has gone.
      let held:
        | { readonly ready: Deferred.Deferred<void>; readonly gone: Deferred.Deferred<void> }
        | undefined;
      const layerHeldAnswer = HttpRouter.middleware(
        (app) =>
          Effect.gen(function* () {
            const request = yield* HttpServerRequest.HttpServerRequest;
            const response = yield* app;
            if (held !== undefined) {
              const { ready, gone } = held;
              const socket = NodeHttpServerRequest.toServerResponse(request);
              socket.once("close", () => Deferred.doneUnsafe(gone, Effect.void));
              yield* Deferred.succeed(ready, undefined);
              yield* Deferred.await(gone);
            }
            return response;
          }),
        { global: true },
      );
      const layerServed = HttpRouter.serve(
        McpHttpServer.layerMcpTransport(McpHttpServer.layerOrchestratorToolkit).pipe(
          Layer.provideMerge(layerHeldAnswer),
          Layer.provide(
            Layer.mock(McpSessionRegistry.McpSessionRegistry)({
              resolve: (token) =>
                Effect.succeed(token === "same machine" ? sameMachine : undefined),
              scopeForThread: () => Effect.undefined,
            }),
          ),
          Layer.provide(
            Layer.succeed(McpHttpServer.McpClientAuthenticator, {
              authenticate: () =>
                Effect.succeed({
                  ...sameMachine,
                  requestNamespace: "client:linked",
                  client: {
                    sessionId: "linked",
                    label: "Linked",
                    access: "full-access",
                    linked: true,
                  },
                }),
            }),
          ),
        ),
        { disableListenLog: true, disableLogger: true },
      );
      const layerTest = Layer.merge(
        McpHttpServer.layerOrchestratorToolkit,
        endParentTurn === undefined ? Layer.empty : layerServed,
      ).pipe(
        Layer.provideMerge(layerLoopbackServerTest),
        Layer.provide(
          ServerConfig.layerTest(process.cwd(), { prefix: "t3-run-groups-" }).pipe(
            Layer.provide(NodeServices.layer),
          ),
        ),
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(PeerLinks.PeerLinks)({}),
            Layer.mergeAll(
              Layer.mock(PeerLinkRequests.PeerLinkRequests)({}),
              layerHandoffUnused,
              Layer.mock(ThreadImportService.ThreadImportService)({}),
              ThreadViewers.layer,
            ),
          ),
        ),
        Layer.provide(SqlitePersistence.layerMemory),
        Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
        Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
        Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provideMerge(layerOrchestration),
        Layer.provide(layerRegistry),
        Layer.provide(
          ProviderRegistryMock.layer(
            customProviders?.providers ?? [
              provider(codex, "codex", codexModel),
              provider(claude, "claudeAgent", claudeModel),
            ],
          ),
        ),
        Layer.provide(layerSettings),
        Layer.provide(unusedScheduledTasks),
        Layer.provide(Layer.mock(ThreadSearch.ThreadSearch)({})),
        Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
        Layer.provide(
          Layer.mock(RemoteDelegation.RemoteDelegation)({ wakeTask: () => Effect.void }),
        ),
        Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
        Layer.provide(
          Layer.mock(ProjectService.ProjectService)({
            workspaceScanDirectory: Effect.succeed,
            getById: (id) =>
              Effect.succeed(
                id === projectId
                  ? Option.some({ id, defaultModelSelection: null } as never)
                  : Option.none(),
              ),
          }),
        ),
        Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
        Layer.provide(McpProviderSessions.layer),
      );
      return yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadManagement = yield* ThreadManagementService.ThreadManagementService;
        const eventSink = yield* EventSink.EventSinkV2;
        const server = yield* McpServer.McpServer;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        yield* orchestrator.dispatch({
          type: "thread.create",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("command:run-group:create"),
          threadId: parentThreadId,
          projectId,
          owner: "Pauli",
          ...(endParentTurn === undefined
            ? {}
            : {
                linkOrigin: {
                  sessionId: "linked",
                  label: "Linked",
                  access: "full-access" as const,
                },
              }),
          title: "Run group parent",
          modelSelection: { instanceId: codex, model: codexModel },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("command:run-group:start"),
          ...(purposeIntent === undefined ? {} : { purposeIntent }),
          threadId: parentThreadId,
          messageId: MessageId.make("message:run-group:start"),
          text: "Keep the parent turn active.",
          attachments: [],
          modelSelection: { instanceId: codex, model: codexModel },
          dispatchMode: { type: "start_immediately" },
        });
        if (endParentTurn !== undefined) yield* worker.drain();
        yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
          projection.providerTurns.some((turn) => turn.status === "running"),
        );
        const invokeAs = (threadId: ThreadId, name: string, args: Record<string, unknown>) =>
          server.callTool({ name, arguments: args }).pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, {
              ...sameMachine,
              thread: { ...sameMachine.thread, threadId },
            }),
            Effect.provideService(McpSchema.McpServerClient, client),
          );
        const invoke = (name: string, args: Record<string, unknown>) =>
          invokeAs(parentThreadId, name, args);
        const http = yield* HttpClient.HttpClient;
        const post = (
          reader: "same machine" | "linked machine",
          name: string,
          args: Record<string, unknown>,
          options?: { readonly dropped: boolean },
        ) =>
          Effect.gen(function* () {
            const answer = http
              .post("/mcp", {
                headers: {
                  accept: "application/json, text/event-stream",
                  authorization: `Bearer ${reader}`,
                  "mcp-method": "tools/call",
                  "mcp-name": name,
                  "mcp-protocol-version": "2026-07-28",
                },
                body: HttpBody.text(
                  JSON.stringify({
                    jsonrpc: "2.0",
                    id: 1,
                    method: "tools/call",
                    params: {
                      name,
                      arguments: args,
                      _meta: {
                        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                        "io.modelcontextprotocol/clientCapabilities": {},
                        "io.modelcontextprotocol/clientInfo": { name: "reader", version: "1" },
                      },
                    },
                  }),
                  "application/json",
                ),
              })
              .pipe(Effect.flatMap((response) => response.text));
            if (options?.dropped === true) {
              held = { ready: yield* Deferred.make<void>(), gone: yield* Deferred.make<void>() };
              const caller = yield* Effect.forkChild(answer);
              yield* Deferred.await(held.ready);
              yield* Fiber.interrupt(caller);
              yield* Deferred.await(held.gone);
              held = undefined;
              // A mark this read still made would commit before this command does.
              yield* orchestrator.dispatch({
                type: "thread.mark-unread",
                commandId: CommandId.make("command:run-group:after-drop"),
                threadId: parentThreadId,
              });
              return;
            }
            const text = yield* answer;
            expect(text).toContain("answered.");
          }).pipe(Effect.orDie);
        return yield* body({
          post,
          acknowledged: Queue.take(acknowledgements),
          acknowledgedRunIds,
          holdQueued: Effect.gen(function* () {
            const { runs } = yield* orchestrator.getThreadProjection(parentThreadId);
            const [ended] = runs;
            const queued = runs.find((run) => run.status === "queued")!;
            yield* eventSink.write({
              events: [
                { ...ended!, status: "failed" as const },
                { ...queued, queueHeld: true },
              ].map((run) => ({
                id: EventId.make(`event:held:${run.id}`),
                type: "run.updated" as const,
                threadId: parentThreadId,
                runId: run.id,
                occurredAt: queued.requestedAt,
                payload: run,
              })),
            });
          }).pipe(Effect.orDie),
          linkTask: (taskId) =>
            Effect.gen(function* () {
              const sink = yield* EventSink.EventSinkV2;
              const { subagents } = yield* orchestrator.getThreadProjection(parentThreadId);
              const task = subagents.find((row) => row.id === taskId)!;
              yield* sink.write({
                events: [
                  {
                    id: EventId.make(`event:linked:${taskId}`),
                    type: "subagent.updated",
                    threadId: parentThreadId,
                    occurredAt: task.updatedAt,
                    payload: {
                      ...task,
                      childThreadId: null,
                      remoteChild: {
                        environmentId: EnvironmentId.make("environment:linked"),
                        threadId: ThreadId.make("thread:linked-child"),
                        label: "Linked",
                        cursor: 1,
                      },
                    },
                  },
                ],
              });
            }).pipe(Effect.provideService(EventSink.EventSinkV2, eventSink), Effect.orDie),
          finishBeforeAcknowledgement: () => {
            finishesBeforeAcknowledgement = true;
          },
          orchestrator,
          threadManagement,
          invoke,
          invokeAs,
          offers,
          firstOffer: Deferred.await(firstOffer),
          parentOffer: Deferred.await(parentOffer),
          drain: worker.drain(),
        });
      }).pipe(Effect.provide(layerTest));
    }),
  );

const roastRun = (
  models: ReadonlyArray<{ instanceId: ProviderInstanceId; model: string }>,
  run: number,
) => ({ prismRoles: { roast: { models, run } } }) as Parameters<typeof ServerSettings.layerTest>[0];

const group = (result: McpSchema.CallToolResult) => {
  expect(result.isError).toBe(false);
  return decodeGroup(result.structuredContent).pipe(Effect.orDie);
};

const subagent = (projection: OrchestrationV2ThreadProjection, id: NodeId) =>
  projection.subagents.find((task) => task.id === id);

describe("Run groups", () => {
  it.live.each([
    {
      name: "reference override",
      intent: { version: 1, intent: { type: "reference", reference: referenceB } },
      scope: { type: "single", reference: referenceB },
      provenance: { type: "declared" },
    },
    {
      name: "exact parent inheritance",
      intent: { version: 1, intent: { type: "inherit" } },
      scope: { type: "single", reference: referenceA },
      provenance: { type: "parent_run", threadId: parentThreadId },
    },
    {
      name: "deliberate unscoped",
      intent: { version: 1, intent: { type: "unscoped" } },
      scope: { type: "unscoped", reason: "deliberate" },
      provenance: { type: "declared" },
    },
    {
      name: "selection",
      intent: { version: 1, intent: { type: "selection", expectedRevision: 2 } },
      scope: { type: "single", reference: referenceB },
      provenance: { type: "selection", revision: 2 },
    },
    {
      name: "omission inheriting the calling run",
      intent: undefined,
      scope: { type: "single", reference: referenceA },
      provenance: { type: "parent_run", threadId: parentThreadId },
    },
  ] as const)(
    "persists $name on every member and child run, as single delegation does",
    (testCase) =>
      withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, invoke, drain }) =>
          Effect.gen(function* () {
            const active = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
            expect(active.purpose).toEqual({
              version: 1,
              scope: { type: "single", reference: referenceA },
              provenance: { type: "declared" },
            });
            yield* orchestrator.dispatch({
              type: "thread.metadata.update",
              commandId: CommandId.make("command:run-group:select-b"),
              threadId: parentThreadId,
              purposeSelection: {
                expectedRevision: 1,
                scope: { type: "single", reference: referenceB },
              },
            });
            const args = {
              task: "Check purpose admission.",
              prismRole: "roast",
              clientRequestId: "purpose-group",
              ...(testCase.intent === undefined ? {} : { purposeIntent: testCase.intent }),
            };
            const started = yield* group(yield* invoke("delegate_task", args));
            expect(started.tasks).toHaveLength(2);
            const single = yield* decodeTask(
              (yield* invoke("delegate_task", {
                ...args,
                clientRequestId: "purpose-single",
                target: { providerInstanceId: codex, model: codexModel },
              })).structuredContent,
            ).pipe(Effect.orDie);
            yield* drain;
            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            const admitted = [];
            for (const task of [...started.tasks, single]) {
              const member = subagent(parent, task.taskId)!;
              const child = yield* waitForProjection(
                orchestrator,
                task.childThreadId!,
                (projection) => projection.runs[0]?.status === "running",
              );
              expect(member.purpose).toMatchObject({
                version: 1,
                scope: testCase.scope,
                provenance: testCase.provenance,
              });
              if (testCase.provenance.type === "parent_run")
                expect(member.purpose?.provenance).toEqual({
                  type: "parent_run",
                  threadId: parentThreadId,
                  runId: active.id,
                });
              expect(member.purposeIntent).toEqual(testCase.intent);
              expect(child.runs).toHaveLength(1);
              expect(child.runs[0]?.purpose).toEqual(member.purpose);
              expect(child.thread.purposeSelection?.scope).toEqual(testCase.scope);
              admitted.push({ taskId: task.taskId, run: child.runs[0], purpose: member.purpose });
              expect(task.warnings ?? []).toEqual([]);
            }
            // A changed chip must not re-resolve an already admitted selection or inheritance.
            yield* orchestrator.dispatch({
              type: "thread.metadata.update",
              commandId: CommandId.make("command:run-group:select-a"),
              threadId: parentThreadId,
              purposeSelection: {
                expectedRevision: 2,
                scope: { type: "single", reference: referenceA },
              },
            });
            const sequence = yield* orchestrator.getThreadEventSequence(parentThreadId);
            const retry = yield* group(yield* invoke("delegate_task", args));
            expect(retry.tasks.map((task) => task.taskId)).toEqual(
              started.tasks.map((task) => task.taskId),
            );
            yield* drain;
            expect(yield* orchestrator.getThreadEventSequence(parentThreadId)).toBe(sequence);
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents,
            ).toHaveLength(3);
            for (const record of admitted) {
              const child = yield* orchestrator.getThreadProjection(
                [...started.tasks, single].find((task) => task.taskId === record.taskId)!
                  .childThreadId!,
              );
              expect(child.runs).toEqual([record.run]);
            }
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]?.purpose,
            ).toEqual(active.purpose);
          }),
        parentIntent,
      ),
  );

  it.live("rejects changed purpose intent on group fast replay before effects", () =>
    withParent(
      roastRun([codexColor, claudeColor], 2),
      () => Effect.succeed<TurnOutcome>("hang"),
      ({ orchestrator, invoke, drain }) =>
        Effect.gen(function* () {
          const args = {
            task: "Check retry.",
            prismRole: "roast",
            clientRequestId: "purpose-retry",
            purposeIntent: parentIntent,
          };
          const started = yield* group(yield* invoke("delegate_task", args));
          yield* drain;
          const children = yield* Effect.forEach(started.tasks, (task) =>
            waitForProjection(
              orchestrator,
              task.childThreadId!,
              (projection) => projection.runs[0]?.status === "running",
            ),
          );
          const parent = yield* orchestrator.getThreadProjection(parentThreadId);
          const sequence = yield* orchestrator.getThreadEventSequence(parentThreadId);
          for (const purposeIntent of [
            undefined,
            { version: 1, intent: { type: "reference", reference: referenceB } },
            { version: 1, intent: { type: "inherit" } },
            { version: 1, intent: { type: "unscoped" } },
          ]) {
            // JSON transport omits an absent intent; it never sends undefined.
            const { purposeIntent: _replayed, ...withoutIntent } = args;
            const refused = yield* invoke(
              "delegate_task",
              purposeIntent === undefined ? withoutIntent : { ...withoutIntent, purposeIntent },
            );
            expect(declaredFailure(refused)).toMatchObject({ code: "orchestration_error" });
            expect(declaredFailure(refused).message).toContain("different purpose intent");
          }
          yield* drain;
          expect(yield* orchestrator.getThreadEventSequence(parentThreadId)).toBe(sequence);
          expect((yield* orchestrator.getThreadProjection(parentThreadId)).subagents).toEqual(
            parent.subagents,
          );
          for (const [index, task] of started.tasks.entries())
            expect((yield* orchestrator.getThreadProjection(task.childThreadId!)).runs).toEqual(
              children[index]!.runs,
            );
        }),
      parentIntent,
    ),
  );

  it.live(
    "the native group receipt rejects changed intent and replays the first admitted identity",
    () =>
      withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, drain }) =>
          Effect.gen(function* () {
            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            const active = parent.runs[0]!;
            const command: Extract<
              OrchestrationV2ServerCommand,
              { type: "delegated_task.group.request" }
            > = {
              type: "delegated_task.group.request",
              createdBy: "agent",
              creationSource: "mcp",
              commandId: CommandId.make("command:run-group:native-purpose"),
              parentThreadId,
              parentRunId: active.id,
              parentNodeId: active.rootNodeId!,
              groupId: NodeId.make("run-group:native-purpose"),
              task: "Check native receipt.",
              members: [
                { modelSelection: codexColor, runtimeMode: "full-access" },
                { modelSelection: claudeColor, runtimeMode: "full-access" },
              ],
              interactionMode: "default",
              completionWake: "always",
              purposeIntent: parentIntent,
            };
            const first = yield* orchestrator.dispatch(command);
            yield* drain;
            const admitted = yield* orchestrator.getThreadProjection(parentThreadId);
            expect(admitted.subagents).toHaveLength(2);
            expect(
              admitted.subagents.every(
                (task) =>
                  task.purpose?.scope.type === "single" &&
                  task.purpose.scope.reference.number === 11,
              ),
            ).toBe(true);
            const replay = yield* orchestrator.dispatch(command);
            // The replay reads the stored events back, so compare their identity, not decoded defaults.
            const identity = (events: typeof first.storedEvents) =>
              events.map((stored) => [stored.sequence, stored.event.id, stored.event.type]);
            expect(identity(replay.storedEvents)).toEqual(identity(first.storedEvents));
            const changed = {
              ...command,
              purposeIntent: { version: 1, intent: { type: "unscoped" } },
            } as const;
            const refused = yield* orchestrator.dispatch(changed).pipe(Effect.flip);
            expect(refused).toMatchObject({
              _tag: "OrchestratorDispatchError",
              cause: { _tag: "PurposeAdmissionError", reason: "intent_reused" },
            });
            yield* drain;
            expect((yield* orchestrator.getThreadProjection(parentThreadId)).subagents).toEqual(
              admitted.subagents,
            );
          }),
        parentIntent,
      ),
  );

  it.live.each([
    { name: "legacy", intent: undefined, launch: "inherit", expectedReason: "legacy_no_intent" },
    { name: "legacy", intent: undefined, launch: "omitted", expectedReason: "legacy_no_intent" },
    {
      name: "deliberate",
      intent: { version: 1, intent: { type: "unscoped" } },
      launch: "inherit",
      expectedReason: "deliberate",
    },
    {
      name: "deliberate",
      intent: { version: 1, intent: { type: "unscoped" } },
      launch: "omitted",
      expectedReason: "unknown_cause",
    },
  ] as const)(
    "records $expectedReason for non-worker and refuses worker from $name unscoped parent with $launch intent",
    ({ intent, launch, expectedReason }) =>
      withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, invoke }) =>
          Effect.gen(function* () {
            const active = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
            const args = {
              task: "Check unscoped inheritance.",
              ...(launch === "inherit"
                ? { purposeIntent: { version: 1, intent: { type: "inherit" } } }
                : {}),
            };
            const refusedWorker = yield* invoke("delegate_task", {
              ...args,
              target: { providerInstanceId: codex, model: codexModel },
            });
            expect(refusedWorker.isError).toBe(true);
            expect(JSON.stringify(refusedWorker.content)).toContain("purposeIntent");

            const started = yield* group(
              yield* invoke("delegate_task", { ...args, prismRole: "roast" }),
            );
            const single = yield* decodeTask(
              (yield* invoke("delegate_task", {
                ...args,
                prismRole: "roast",
                target: { providerInstanceId: codex, model: codexModel },
              })).structuredContent,
            ).pipe(Effect.orDie);
            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            for (const task of [...started.tasks, single]) {
              const member = subagent(parent, task.taskId)!;
              expect(member.purpose).toEqual({
                version: 1,
                scope: {
                  type: "unscoped",
                  reason: expectedReason,
                },
                provenance: { type: "parent_run", threadId: parentThreadId, runId: active.id },
              });
              expect(
                (yield* orchestrator.getThreadProjection(task.childThreadId!)).runs[0]?.purpose,
              ).toEqual(member.purpose);
              // An inherited legacy scope is still unaccountable, but no longer blames this caller.
              expect(task.warnings ?? []).toHaveLength(
                expectedReason === "legacy_no_intent" ? 1 : 0,
              );
              expect(task.warnings?.join(" ")).not.toContain("caller omitted");
            }
          }),
        intent,
      ),
  );

  it.live(
    "omission inherits only the authenticated caller's run, and only for delegated children",
    () =>
      withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, invoke, drain }) =>
          Effect.gen(function* () {
            const active = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
            const create = (threadId: ThreadId) =>
              orchestrator.dispatch({
                type: "thread.create",
                createdBy: "user",
                creationSource: "web",
                commandId: CommandId.make(`command:run-group:create:${threadId}`),
                threadId,
                projectId,
                title: "Another thread",
                modelSelection: { instanceId: codex, model: codexModel },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: null,
              });
            // Another thread's active run is deliberately unscoped; the caller's serves A.
            const other = ThreadId.make("thread:run-group:other-run");
            yield* create(other);
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:run-group:other-run"),
              purposeIntent: { version: 1, intent: { type: "unscoped" } },
              threadId: other,
              messageId: MessageId.make("message:run-group:other-run"),
              text: "Keep this turn active.",
              attachments: [],
              dispatchMode: { type: "start_immediately" },
            });
            const otherRun = (yield* waitForProjection(
              orchestrator,
              other,
              (projection) => projection.runs[0]?.rootNodeId != null,
            )).runs[0]!;
            const args = {
              task: "Inherit the calling run.",
              target: { providerInstanceId: codex, model: codexModel },
            };
            // The only caller-supplied context is refused for another thread.
            const forged = yield* invoke("delegate_task", { ...args, contextThreadId: other });
            expect(forged.isError).toBe(true);
            expect((yield* orchestrator.getThreadProjection(other)).subagents).toEqual([]);
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents,
            ).toHaveLength(0);
            const own = yield* decodeTask(
              (yield* invoke("delegate_task", args)).structuredContent,
            ).pipe(Effect.orDie);
            expect(own.purpose).toEqual({
              version: 1,
              scope: { type: "single", reference: referenceA },
              provenance: { type: "parent_run", threadId: parentThreadId, runId: active.id },
            });
            expect(otherRun.purpose?.scope).toEqual({ type: "unscoped", reason: "deliberate" });
            // An ordinary send to a thread that is not a delegated child stays legacy.
            const idle = ThreadId.make("thread:run-group:idle");
            yield* create(idle);
            const sent = yield* invoke("t3_thread_send", {
              threadId: idle,
              message: "Ordinary send.",
            });
            expect(sent.isError, JSON.stringify(sent.content)).toBe(false);
            yield* drain;
            expect((yield* orchestrator.getThreadProjection(idle)).runs[0]?.purpose).toEqual(
              LEGACY_EXECUTION_PURPOSE,
            );
          }),
        parentIntent,
      ),
  );

  it.live("rejects stale selection before admitting any group member or provider effect", () =>
    Effect.gen(function* () {
      const starts = yield* Ref.make(0);
      yield* withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Ref.update(starts, (n) => n + 1).pipe(Effect.as<TurnOutcome>("hang")),
        ({ orchestrator, invoke, drain }) =>
          Effect.gen(function* () {
            const sequence = yield* orchestrator.getThreadEventSequence(parentThreadId);
            const refused = yield* invoke("delegate_task", {
              task: "Reject stale selection.",
              prismRole: "roast",
              purposeIntent: { version: 1, intent: { type: "selection", expectedRevision: 0 } },
            });
            expect(declaredFailure(refused)).toMatchObject({ code: "orchestration_error" });
            yield* drain;
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents,
            ).toHaveLength(0);
            expect(yield* orchestrator.getThreadEventSequence(parentThreadId)).toBe(sequence);
            expect(yield* Ref.get(starts)).toBe(0);
          }),
        parentIntent,
      );
    }),
  );

  it.live(
    "a later member admission failure discards the earlier purpose-bearing child and effects",
    () =>
      Effect.gen(function* () {
        const starts = yield* Ref.make(0);
        yield* withParent(
          roastRun([codexColor, claudeColor], 2),
          () => Ref.update(starts, (n) => n + 1).pipe(Effect.as<TurnOutcome>("hang")),
          ({ orchestrator, drain }) =>
            Effect.gen(function* () {
              const active = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
              const sequence = yield* orchestrator.getThreadEventSequence(parentThreadId);
              const commandId = CommandId.make("command:run-group:late-admission-failure");
              const refused = yield* orchestrator
                .dispatch({
                  type: "delegated_task.group.request",
                  createdBy: "agent",
                  creationSource: "mcp",
                  commandId,
                  parentThreadId,
                  parentRunId: active.id,
                  parentNodeId: active.rootNodeId!,
                  groupId: NodeId.make("run-group:late-admission-failure"),
                  task: "Reject all members.",
                  members: [
                    { modelSelection: codexColor, runtimeMode: "full-access" },
                    { modelSelection: ghostColor, runtimeMode: "full-access" },
                  ],
                  interactionMode: "default",
                  completionWake: "always",
                  purposeIntent: parentIntent,
                })
                .pipe(Effect.flip);
              expect(refused).toMatchObject({
                _tag: "OrchestratorProviderAdapterError",
                providerInstanceId: ghostColor.instanceId,
              });
              yield* drain;
              expect(
                (yield* orchestrator.getThreadProjection(parentThreadId)).subagents,
              ).toHaveLength(0);
              expect(yield* orchestrator.getThreadEventSequence(parentThreadId)).toBe(sequence);
              const firstChild = ThreadId.make(
                `thread:delegated-task:${encodeURIComponent(commandId + ":member:0")}`,
              );
              expect(
                yield* orchestrator.getThreadProjection(firstChild).pipe(Effect.isFailure),
              ).toBe(true);
              expect(yield* Ref.get(starts)).toBe(0);
            }),
          parentIntent,
        );
      }),
  );

  it.live.each(["expiry", "Stop", "release", "open failure"] as const)(
    "a provider update wait ends on %s and releases the group once",
    (ending) =>
      Effect.scoped(
        Effect.gen(function* () {
          const clock = yield* TestClock.make();
          const gateLayer = ProviderInstallationGate.layer.pipe(
            Layer.provide(Layer.succeed(Clock.Clock, clock)),
          );
          const gate = yield* ProviderInstallationGate.ProviderInstallationGate.pipe(
            Effect.provide(gateLayer),
          );
          const release = yield* Deferred.make<void>();
          const update = yield* gate
            .update([claude], Deferred.await(release))
            .pipe(Effect.forkScoped({ startImmediately: true }));
          const launches: ProviderInstanceId[] = [];
          const selections: string[] = [];
          yield* withParent(
            roastRun([claudeColor, codexColor], 2),
            (_turn, instance) =>
              Effect.sync(() => {
                launches.push(instance);
                return "complete" as const;
              }),
            ({ orchestrator, invoke, parentOffer, offers, drain }) =>
              Effect.gen(function* () {
                const started = yield* group(
                  yield* invoke("delegate_task", {
                    task: "Report your result.",
                    prismRole: "roast",
                  }),
                );
                const held = started.tasks[0]!;
                yield* waitForProjection(orchestrator, held.childThreadId!, (projection) =>
                  projection.runs.some((run) => run.waitingForProviderUpdate !== undefined),
                );
                const status = yield* group(
                  yield* invoke("task_status", { taskId: started.groupId }),
                );
                expect(status.tasks[0]).toMatchObject({
                  status: "starting",
                  summary: "Waiting for provider update",
                });
                yield* waitForProjection(
                  orchestrator,
                  parentThreadId,
                  (projection) =>
                    subagent(projection, started.tasks[1]!.taskId)?.status === "completed",
                );
                if (ending === "expiry") yield* clock.adjust("3 minutes");
                if (ending === "Stop")
                  expect((yield* invoke("task_cancel", { taskId: held.taskId })).isError).toBe(
                    false,
                  );
                if (ending === "release" || ending === "open failure")
                  yield* Deferred.succeed(release, undefined);
                yield* parentOffer;
                yield* drain;
                const parent = yield* orchestrator.getThreadProjection(parentThreadId);
                const detail = runGroupWakeDetail(parent, started.groupId);
                expect(detail).toContain("codex answered.");
                const member = subagent(parent, held.taskId);
                if (ending === "expiry") {
                  expect(detail).toContain("Waiting for provider update");
                  expect(member?.status).toBe("failed");
                } else if (ending === "open failure") {
                  expect(member?.status).toBe("failed");
                  expect(selections).toEqual([claudeModel, claudeModel]);
                } else if (ending === "Stop") {
                  expect(["cancelled", "interrupted"]).toContain(member?.status);
                } else {
                  expect(member?.status).toBe("completed");
                  expect(detail).toContain("claudeAgent answered.");
                }
                expect(
                  (yield* Ref.get(offers)).filter((offer) => offer.threadId === parentThreadId),
                ).toHaveLength(1);
                yield* Deferred.succeed(release, undefined);
                yield* Fiber.join(update);
                yield* drain;
                expect(launches).toEqual(ending === "release" ? [codex, claude] : [codex]);
              }),
            undefined,
            Layer.succeed(ProviderInstallationGate.ProviderInstallationGate, gate),
            (input) =>
              Effect.suspend(() => {
                if (ending !== "open failure") return Effect.void;
                selections.push(input.modelSelection.model);
                return Effect.fail(
                  new ProviderAdapter.ProviderAdapterOpenSessionError({
                    driver: ProviderDriverKind.make("claudeAgent"),
                    providerSessionId: input.providerSessionId,
                    cause: "CLI unavailable",
                  }),
                );
              }),
          );
        }),
      ),
  );

  it.live("Run 2 Roast wakes the parent once with a failed and a cancelled member", () =>
    Effect.gen(function* () {
      const codexDone = yield* Deferred.make<void>();
      yield* withParent(
        roastRun([codexColor, claudeColor], 2),
        // Codex fails when released; Claude runs until cancelled.
        (_turn, instanceId) =>
          instanceId === codex
            ? Deferred.await(codexDone).pipe(Effect.as<TurnOutcome>("fail"))
            : Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, invoke, offers, firstOffer, drain }) =>
          Effect.gen(function* () {
            const started = yield* group(
              yield* invoke("delegate_task", {
                task: "Attack this plan.",
                prismRole: "roast",
                clientRequestId: "roast-1",
              }),
            );
            expect(started.status).toBe("running");
            expect(started.tasks.map((task) => task.providerInstanceId)).toEqual([codex, claude]);
            const [failing, cancelled] = started.tasks;

            yield* Deferred.succeed(codexDone, undefined);
            yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) => subagent(projection, failing!.taskId)?.status === "failed",
            );
            yield* drain;
            const held = yield* orchestrator.getThreadProjection(parentThreadId);
            // One member is done, but the group has not woken the parent.
            expect(subagent(held, failing!.taskId)?.completionDelivery).toBeUndefined();
            expect(held.runs[0]?.delegatedCompletion?.delivery ?? null).toBeNull();
            expect(yield* Ref.get(offers)).toHaveLength(0);

            const cancel = yield* invoke("task_cancel", { taskId: cancelled!.taskId });
            expect(cancel.isError).toBe(false);
            const woken = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                (projection.runs[0]?.delegatedCompletion?.delivery?.taskIds.length ?? 0) > 0,
            );
            yield* drain;
            const delivery = woken.runs[0]?.delegatedCompletion?.delivery;
            expect(new Set(delivery?.taskIds)).toEqual(
              new Set([failing!.taskId, cancelled!.taskId]),
            );
            expect((yield* firstOffer).delegatedCompletion?.messageId).toBe(delivery?.messageId);
            expect(
              new Set((yield* Ref.get(offers)).map((offer) => offer.delegatedCompletion?.messageId))
                .size,
            ).toBe(1);

            // The wake text lists each member's status and result.
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:run-group:wake"),
              threadId: parentThreadId,
              messageId: delivery!.messageId,
              text: "Delegated tasks reached terminal states.",
              attachments: [],
              modelSelection: { instanceId: codex, model: codexModel },
              dispatchMode: { type: "queue_after_active" },
              delegatedCompletion: {
                parentRunId: woken.runs[0]!.id,
                generation: delivery!.generation,
                taskIds: delivery!.taskIds,
              },
            });
            const wake = (yield* orchestrator.getThreadProjection(parentThreadId)).messages.find(
              (message) => message.id === delivery!.messageId,
            );
            const cancelledStatus = subagent(woken, cancelled!.taskId)?.status;
            expect(["cancelled", "interrupted"]).toContain(cancelledStatus);
            expect(wake?.text).toContain(`Run group ${started.groupId} finished.`);
            expect(wake?.text).toContain(`[${failing!.taskId} · ${codexModel}] failed`);
            expect(wake?.text).toContain(
              `[${cancelled!.taskId} · ${claudeModel}] ${cancelledStatus}`,
            );

            const status = yield* group(yield* invoke("task_status", { taskId: started.groupId }));
            expect(status.status).toBe("completed");
            expect(status.tasks.map((task) => task.taskId)).toEqual([
              failing!.taskId,
              cancelled!.taskId,
            ]);
            expect(status.tasks[0]?.status).toBe("failed");
          }),
      );
    }),
  );

  it.live("a retry with the same clientRequestId returns the committed group", () =>
    withParent(
      roastRun([codexColor, claudeColor], 2),
      () => Effect.succeed<TurnOutcome>("hang"),
      ({ orchestrator, invoke }) =>
        Effect.gen(function* () {
          const args = {
            task: "Attack this plan.",
            prismRole: "roast",
            clientRequestId: "roast-r",
            title: "\n  Roast the plan  \nwith every detail",
          };
          const first = yield* group(yield* invoke("delegate_task", args));
          const retry = yield* group(yield* invoke("delegate_task", args));
          expect(retry.groupId).toBe(first.groupId);
          expect(retry.tasks.map((task) => task.taskId)).toEqual(
            first.tasks.map((task) => task.taskId),
          );
          for (const task of first.tasks) {
            expect(
              (yield* orchestrator.getThreadProjection(task.childThreadId!)).thread.title,
            ).toBe("Roast the plan");
          }
          const parent = yield* orchestrator.getThreadProjection(parentThreadId);
          expect(parent.subagents.filter((task) => task.origin === "app_owned")).toHaveLength(2);
          expect(parent.subagents.map((task) => task.requestedModel)).toEqual([
            codexModel,
            claudeModel,
          ]);
          for (const task of parent.subagents) {
            expect(task).toMatchObject({
              prismRole: "roast",
              runGroupId: first.groupId,
              parentRunId: parent.runs[0]!.id,
            });
            expect(task.lane).toBeUndefined();
          }
        }),
    ),
  );

  it.live(
    "a Color that cannot start yields to the next, and fewer than N start a short group",
    () =>
      withParent(
        roastRun([ghostColor, codexColor, claudeColor], 3),
        () => Effect.succeed<TurnOutcome>("hang"),
        ({ invoke }) =>
          Effect.gen(function* () {
            const short = yield* group(
              yield* invoke("delegate_task", { task: "Attack this plan.", prismRole: "roast" }),
            );
            expect(short.tasks.map((task) => task.providerInstanceId)).toEqual([codex, claude]);
          }),
      ),
  );

  it.live("a Run group errors only when no Color can start", () =>
    withParent(
      roastRun([ghostColor], 2),
      () => Effect.succeed<TurnOutcome>("hang"),
      ({ orchestrator, invoke }) =>
        Effect.gen(function* () {
          const refused = yield* invoke("delegate_task", {
            task: "Attack this plan.",
            prismRole: "roast",
          });
          expect(declaredFailure(refused)).toMatchObject({ code: "provider_unavailable" });
          const parent = yield* orchestrator.getThreadProjection(parentThreadId);
          expect(parent.subagents).toHaveLength(0);
        }),
    ),
  );

  it.live("cancelling the group stops every member and gives up its wake", () =>
    withParent(
      roastRun([codexColor, claudeColor], 2),
      () => Effect.succeed<TurnOutcome>("hang"),
      ({ orchestrator, invoke, offers, drain }) =>
        Effect.gen(function* () {
          const started = yield* group(
            yield* invoke("delegate_task", { task: "Attack this plan.", prismRole: "roast" }),
          );
          // At once, while members' turns are still starting.
          const cancelled = yield* decodeGroupCancel(
            (yield* invoke("task_cancel", { taskId: started.groupId })).structuredContent,
          ).pipe(Effect.orDie);
          expect(cancelled.tasks.map((task) => task.taskId)).toEqual(
            started.tasks.map((task) => task.taskId),
          );
          const stopped = yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
            started.tasks.every((task) =>
              ["cancelled", "interrupted"].includes(
                subagent(projection, task.taskId)?.status ?? "",
              ),
            ),
          );
          yield* drain;
          for (const task of started.tasks)
            expect(subagent(stopped, task.taskId)?.completionDelivery?.state).toBe("disposed");
          expect(yield* Ref.get(offers)).toHaveLength(0);
        }),
    ),
  );

  it.live("a member that refuses the group cancel keeps its result's wake", () =>
    Effect.gen(function* () {
      const refusedDone = yield* Deferred.make<void>();
      yield* withParent(
        roastRun([codexColor, claudeColor], 2),
        (_turn, instanceId) =>
          instanceId === claude
            ? Deferred.await(refusedDone).pipe(Effect.as<TurnOutcome>("complete"))
            : Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, invoke, offers, firstOffer, drain }) =>
          Effect.gen(function* () {
            const started = yield* group(
              yield* invoke("delegate_task", { task: "Attack this plan.", prismRole: "roast" }),
            );
            const [stoppable, refusing] = started.tasks;
            // The parent drops below full access; only the stoppable member follows it,
            // so cancelling the refusing member would raise the parent's modes.
            for (const [threadId, index] of [
              [parentThreadId, 0],
              [stoppable!.childThreadId!, 1],
            ] as const) {
              yield* orchestrator.dispatch({
                type: "thread.runtime-mode.set",
                commandId: CommandId.make(`command:run-group:lower-mode:${index}`),
                threadId,
                runtimeMode: "approval-required",
              });
            }
            const cancelled = yield* invoke("task_cancel", { taskId: started.groupId });
            expect(cancelled.isError).toBe(true);
            yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                subagent(projection, stoppable!.taskId)?.completionDelivery?.state === "disposed",
            );
            yield* Deferred.succeed(refusedDone, undefined);
            const woken = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) => subagent(projection, refusing!.taskId)?.status === "completed",
            );
            yield* drain;
            expect(subagent(woken, refusing!.taskId)?.completionDelivery?.state).not.toBe(
              "disposed",
            );
            // The wake follows the finished delegate's session release, after the drain.
            yield* firstOffer;
            expect(
              new Set((yield* Ref.get(offers)).map((offer) => offer.delegatedCompletion?.messageId))
                .size,
            ).toBe(1);
          }),
      );
    }),
  );

  it.live("a refused member that the user later stops still wakes the parent", () =>
    withParent(
      roastRun([codexColor, claudeColor], 2),
      () => Effect.succeed<TurnOutcome>("hang"),
      ({ orchestrator, invoke, offers, firstOffer, drain }) =>
        Effect.gen(function* () {
          const started = yield* group(
            yield* invoke("delegate_task", { task: "Attack this plan.", prismRole: "roast" }),
          );
          const [stoppable, refusing] = started.tasks;
          for (const [threadId, index] of [
            [parentThreadId, 0],
            [stoppable!.childThreadId!, 1],
          ] as const) {
            yield* orchestrator.dispatch({
              type: "thread.runtime-mode.set",
              commandId: CommandId.make(`command:run-group:stop-later-mode:${index}`),
              threadId,
              runtimeMode: "approval-required",
            });
          }
          expect((yield* invoke("task_cancel", { taskId: started.groupId })).isError).toBe(true);
          yield* waitForProjection(
            orchestrator,
            parentThreadId,
            (projection) =>
              subagent(projection, stoppable!.taskId)?.completionDelivery?.state === "disposed",
          );
          // The user presses Stop on the refused member's own thread.
          yield* orchestrator.dispatch({
            type: "thread.stop",
            commandId: CommandId.make("command:run-group:user-stop"),
            threadId: refusing!.childThreadId!,
          });
          yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
            ["cancelled", "interrupted"].includes(
              subagent(projection, refusing!.taskId)?.status ?? "",
            ),
          );
          yield* drain;
          // The wake follows the finished delegate's session release, after the drain.
          yield* firstOffer;
          expect(
            new Set((yield* Ref.get(offers)).map((offer) => offer.delegatedCompletion?.messageId))
              .size,
          ).toBe(1);
        }),
    ),
  );

  it.live("a member already finished when the group is cancelled stays quiet", () =>
    withParent(
      roastRun([codexColor, claudeColor], 2),
      (_turn, instanceId) =>
        Effect.succeed<TurnOutcome>(instanceId === claude ? "complete" : "hang"),
      ({ orchestrator, invoke, offers, drain }) =>
        Effect.gen(function* () {
          const started = yield* group(
            yield* invoke("delegate_task", { task: "Attack this plan.", prismRole: "roast" }),
          );
          const [running, finished] = started.tasks;
          // The finished member is held for the group; the running one comes first in the loop.
          yield* waitForProjection(
            orchestrator,
            parentThreadId,
            (projection) => subagent(projection, finished!.taskId)?.status === "completed",
          );
          expect((yield* invoke("task_cancel", { taskId: started.groupId })).isError).toBe(false);
          const stopped = yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
            ["cancelled", "interrupted"].includes(
              subagent(projection, running!.taskId)?.status ?? "",
            ),
          );
          yield* drain;
          expect(subagent(stopped, finished!.taskId)?.completionDelivery?.state).toBe("disposed");
          expect(yield* Ref.get(offers)).toHaveLength(0);
        }),
    ),
  );

  it.live("a group wait cancelled after one Color ends leaves both results to the wake", () =>
    Effect.gen(function* () {
      const codexDone = yield* Deferred.make<void>();
      yield* withParent(
        roastRun([codexColor, claudeColor], 2),
        (_turn, instanceId) =>
          instanceId === codex
            ? Deferred.await(codexDone).pipe(Effect.as<TurnOutcome>("complete"))
            : Effect.succeed<TurnOutcome>("complete"),
        ({ orchestrator, invoke, drain }) =>
          Effect.gen(function* () {
            // The first member watch to finish is Color 1's; Color 0's runs until the cancel.
            const watched = yield* Deferred.make<void>();
            const tracer = Tracer.make({
              span(options) {
                const span = new Tracer.NativeSpan(options);
                const end = span.end.bind(span);
                span.end = (time, exit) => {
                  end(time, exit);
                  if (
                    options.name === "OrchestratorMcpService.waitForTask" &&
                    exit._tag === "Success"
                  )
                    Deferred.doneUnsafe(watched, Effect.void);
                };
                return span;
              },
            });
            const waiting = yield* invoke("delegate_task", {
              task: "Attack this plan.",
              prismRole: "roast",
              clientRequestId: "roast-cancelled-wait",
              mode: "wait",
              timeoutMs: 600_000,
            }).pipe(Effect.withTracer(tracer), Effect.forkChild);
            // Color 1 ends while the call still waits on Color 0; then the call is cancelled.
            const held = yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
              projection.subagents.some(
                (task) => task.providerInstanceId === claude && task.status === "completed",
              ),
            );
            yield* Deferred.await(watched);
            yield* Fiber.interrupt(waiting);
            yield* Deferred.succeed(codexDone, undefined);
            const members = held.subagents.filter((task) => task.runGroupId !== undefined);
            yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
              members.every((task) => subagent(projection, task.id)?.status === "completed"),
            );
            yield* drain;
            // No response carried either result, so the wake the group reserved carries both.
            for (const task of members)
              yield* orchestrator.dispatch({
                type: "delegated_task.wake-policy",
                commandId: CommandId.make(`command:run-group:cancelled-wait-wake:${task.id}`),
                parentThreadId,
                taskId: task.id,
                completionWake: "always",
              });
            const woken = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                (projection.runs[0]?.delegatedCompletion?.delivery?.taskIds.length ?? 0) > 0,
            );
            expect(new Set(woken.runs[0]?.delegatedCompletion?.delivery?.taskIds)).toEqual(
              new Set(members.map((task) => task.id)),
            );
            const text = runGroupWakeDetail(woken, members[0]!.runGroupId!);
            for (const task of members) expect(text).toContain(`[${task.id} · `);
          }),
      );
    }),
  );

  it.live("members ending after the group cancel is recorded never wake the parent", () =>
    Effect.gen(function* () {
      const membersDone = yield* Deferred.make<void>();
      yield* withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Deferred.await(membersDone).pipe(Effect.as<TurnOutcome>("complete")),
        ({ orchestrator, invoke, offers, drain }) =>
          Effect.gen(function* () {
            const started = yield* group(
              yield* invoke("delegate_task", { task: "Attack this plan.", prismRole: "roast" }),
            );
            // Recorded before any member is stopped or disposed, as task_cancel does.
            yield* orchestrator.dispatch({
              type: "delegated_task.group-cancel",
              commandId: CommandId.make("command:run-group:cancel-recorded"),
              parentThreadId,
              groupId: started.groupId,
            });
            yield* Deferred.succeed(membersDone, undefined);
            const ended = yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
              started.tasks.every(
                (task) => subagent(projection, task.taskId)?.status === "completed",
              ),
            );
            yield* drain;
            for (const task of started.tasks)
              expect(subagent(ended, task.taskId)?.completionDelivery?.state).toBe("disposed");
            expect(yield* Ref.get(offers)).toHaveLength(0);
          }),
      );
    }),
  );

  it.live("a refused member that already ended wakes the parent once the last member stops", () =>
    withParent(
      roastRun([codexColor, claudeColor], 2),
      (_turn, instanceId) =>
        Effect.succeed<TurnOutcome>(instanceId === claude ? "complete" : "hang"),
      ({ orchestrator, invoke, offers, firstOffer, drain }) =>
        Effect.gen(function* () {
          const started = yield* group(
            yield* invoke("delegate_task", { task: "Attack this plan.", prismRole: "roast" }),
          );
          const [running, refused] = started.tasks;
          yield* waitForProjection(
            orchestrator,
            parentThreadId,
            (projection) => subagent(projection, refused!.taskId)?.status === "completed",
          );
          // task_cancel's steps in this order: the mark, the refused member's
          // release while its sibling still runs, then the sibling's stop.
          const groupCancelId = CommandId.make("command:run-group:refused-ended");
          yield* orchestrator.dispatch({
            type: "delegated_task.group-cancel",
            commandId: groupCancelId,
            parentThreadId,
            groupId: started.groupId,
          });
          yield* orchestrator.dispatch({
            type: "delegated_task.group-cancel.release",
            commandId: CommandId.make("command:run-group:refused-ended-release"),
            parentThreadId,
            taskId: refused!.taskId,
            groupCancelId,
          });
          yield* drain;
          expect(yield* Ref.get(offers)).toHaveLength(0);
          yield* orchestrator.dispatch({
            type: "thread.stop",
            commandId: CommandId.make("command:run-group:refused-ended-stop"),
            threadId: running!.childThreadId!,
          });
          const woken = yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
            ["cancelled", "interrupted"].includes(
              subagent(projection, running!.taskId)?.status ?? "",
            ),
          );
          yield* drain;
          expect(subagent(woken, refused!.taskId)?.completionDelivery?.state).not.toBe("disposed");
          expect((yield* firstOffer).delegatedCompletion?.messageId).toBe(
            woken.runs[0]?.delegatedCompletion?.delivery?.messageId,
          );
          // Checkpoint capture may re-offer the same pending delivery; dispatching every offer
          // as the continuation service would still leaves one parent run carrying it.
          const delivery = woken.runs[0]!.delegatedCompletion!.delivery!;
          const offered = yield* Ref.get(offers);
          expect(new Set(offered.map((offer) => offer.delegatedCompletion?.messageId))).toEqual(
            new Set([delivery.messageId]),
          );
          for (const [index, offer] of offered.entries())
            yield* orchestrator
              .dispatch({
                type: "message.dispatch",
                createdBy: "agent",
                creationSource: "server",
                commandId: CommandId.make(`command:run-group:refused-ended-wake:${index}`),
                threadId: parentThreadId,
                messageId: delivery.messageId,
                text: "Delegated task reached a terminal state.",
                attachments: [],
                modelSelection: { instanceId: codex, model: codexModel },
                dispatchMode: { type: "queue_after_active" },
                delegatedCompletion: {
                  parentRunId: offer.delegatedCompletion!.parentRunId,
                  generation: offer.delegatedCompletion!.generation,
                  taskIds: delivery.taskIds,
                },
              })
              .pipe(Effect.exit);
          const delivered = yield* orchestrator.getThreadProjection(parentThreadId);
          // The wake joins the parent's live run or starts one; either way one run carries it.
          const wakeRuns = delivered.runs.filter(
            (run) =>
              run.userMessageId === delivery.messageId ||
              delivered.messages.some(
                (message) =>
                  message.id === delivery.messageId &&
                  message.runId === run.id &&
                  message.delegatedCompletion !== undefined,
              ),
          );
          expect(wakeRuns).toHaveLength(1);
          expect(
            delivered.messages.find((message) => message.id === delivery.messageId)
              ?.delegatedCompletion,
          ).toMatchObject({ generation: delivery.generation, taskIds: delivery.taskIds });
        }),
    ),
  );

  // The answer was read before the newer result existed, so only its wake may bring that one.
  it.live.each([
    { caller: "task_status", tool: "task_status", target: "task" },
    { caller: "task_status on a Run group", tool: "task_status", target: "group" },
    { caller: "task_status on a linked task", tool: "task_status", target: "linked" },
    { caller: "a waiting delegate_task", tool: "delegate_task", target: "task" },
    { caller: "a waiting Run group", tool: "delegate_task", target: "group" },
  ] as const)(
    "$caller does not mark a result that finishes before its acknowledgement commits",
    ({ tool, target }) =>
      withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Effect.succeed<TurnOutcome>("complete"),
        ({ orchestrator, invoke, drain, finishBeforeAcknowledgement, linkTask }) =>
          Effect.gen(function* () {
            const request = {
              task: "Review it.",
              ...(target === "group" ? { prismRole: "roast" } : { role: "review" }),
            };
            if (tool === "delegate_task") finishBeforeAcknowledgement();
            const answer = yield* invoke("delegate_task", {
              ...request,
              ...(tool === "delegate_task" ? { mode: "wait" } : {}),
            });
            const ids =
              target === "group"
                ? (yield* group(answer)).tasks.map((task) => task.taskId)
                : [(yield* decodeTask(answer.structuredContent).pipe(Effect.orDie)).taskId];
            if (tool === "task_status") {
              yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
                ids.every((id) => subagent(projection, id)?.completionSource !== undefined),
              );
              yield* drain;
              if (target === "linked") yield* linkTask(ids[0]!);
              finishBeforeAcknowledgement();
              const status = yield* invoke("task_status", {
                taskId: target === "group" ? (yield* group(answer)).groupId : ids[0]!,
              });
              expect(status.isError, JSON.stringify(status.content)).not.toBe(true);
            }
            const after = yield* orchestrator.getThreadProjection(parentThreadId);
            for (const id of ids) {
              expect(subagent(after, id)?.completionSource?.runId).toBe(newerRunId);
              expect(subagent(after, id)?.completionDelivery?.state).toBe("claimed");
            }
          }),
      ),
  );

  // The reader's own connection shows whether it got the answer, so no live turn is needed.
  it.live.each([
    { wake: "queued behind a checkpoint", reader: "same machine", read: "answered" },
    { wake: "queued behind a checkpoint", reader: "linked machine", read: "answered" },
    { wake: "on hold", reader: "linked machine", read: "answered" },
    { wake: "reserved", reader: "linked machine", read: "answered" },
    { wake: "on hold", reader: "linked machine", read: "before a newer result" },
    { wake: "on hold", reader: "same machine", read: "dropped" },
    { wake: "on hold", reader: "linked machine", read: "dropped" },
    { wake: "on hold", reader: "voice", read: "answered" },
  ] as const)(
    "an idle parent's wake $wake, with its result read from $reader, $read",
    ({ wake, reader, read }) =>
      Effect.gen(function* () {
        const parentDone = yield* Deferred.make<void>();
        yield* withParent(
          undefined,
          () => Effect.succeed<TurnOutcome>("complete"),
          ({ orchestrator, invoke, post, acknowledgedRunIds, drain, ...harness }) =>
            Effect.gen(function* () {
              const { taskId, childThreadId } = yield* decodeTask(
                (yield* invoke("delegate_task", { task: "Review it.", role: "review" }))
                  .structuredContent,
              ).pipe(Effect.orDie);
              yield* drain;
              const parent = orchestrator.getThreadProjection(parentThreadId);
              const finished = yield* waitForProjection(
                orchestrator,
                parentThreadId,
                (row) => subagent(row, taskId)?.completionDelivery?.state === "claimed",
              );
              const resultRunId = subagent(finished, taskId)?.completionSource?.runId;
              const { messageId, generation } = finished.runs[0]!.delegatedCompletion!.delivery!;
              yield* Deferred.succeed(parentDone, undefined);
              yield* waitForProjection(
                orchestrator,
                parentThreadId,
                (row) => row.runs[0]?.status === "completed",
              );
              const wakeRun = parent.pipe(
                Effect.map((row) => row.runs.find((run) => run.userMessageId === messageId)),
              );
              if (wake !== "reserved") {
                yield* orchestrator.dispatch({
                  type: "message.dispatch",
                  createdBy: "agent",
                  creationSource: "server",
                  commandId: CommandId.make("command:idle-read:wake"),
                  threadId: parentThreadId,
                  messageId,
                  text: "Delegated task reached a terminal state.",
                  attachments: [],
                  dispatchMode: { type: "queue_after_active" },
                  delegatedCompletion: {
                    parentRunId: finished.runs[0]!.id,
                    generation,
                    taskIds: [taskId],
                  },
                });
                expect((yield* wakeRun)?.status).toBe("queued");
              }
              if (wake === "on hold") yield* harness.holdQueued;
              if (wake !== "queued behind a checkpoint") yield* drain;
              if (wake === "on hold") expect((yield* wakeRun)?.queueHeld).toBe(true);
              const readChild = { threadId: childThreadId };

              if (read === "before a newer result") harness.finishBeforeAcknowledgement();
              if (reader === "voice") yield* invoke("t3_thread_read", readChild);
              else if (read === "dropped") {
                yield* post(reader, "t3_thread_read", readChild, { dropped: true });
                expect(subagent(yield* parent, taskId)?.completionDelivery?.state).toBe("claimed");
                // Asking again gets the answer, and only that read counts.
                yield* post(reader, "t3_thread_read", readChild);
              } else yield* post(reader, "t3_thread_read", readChild);

              yield* harness.acknowledged;
              const settled = yield* parent;
              const state = subagent(settled, taskId)?.completionDelivery?.state;
              if (reader === "voice" || read === "before a newer result") {
                expect(state).toBe("claimed");
                expect((yield* wakeRun)?.status).toBe("queued");
                return;
              }
              expect(state).toBe("acknowledged");
              expect(acknowledgedRunIds).toEqual([resultRunId]);
              expect(settled.runs[0]?.delegatedCompletion?.delivery).toBeNull();
              yield* drain;
              // Nothing is left to start, so the parent stays settled.
              expect((yield* parent).runs.slice(1).map((run) => run.status)).toEqual(
                wake === "reserved" ? [] : ["cancelled"],
              );
            }),
          undefined,
          undefined,
          undefined,
          undefined,
          Deferred.await(parentDone),
        );
      }),
  );

  it.live("a single task stopped by the user still wakes the parent", () =>
    withParent(
      roastRun([codexColor, claudeColor], 2),
      () => Effect.succeed<TurnOutcome>("hang"),
      ({ orchestrator, invoke, offers, firstOffer, drain }) =>
        Effect.gen(function* () {
          const task = yield* decodeTask(
            (yield* invoke("delegate_task", { task: "Review it.", role: "review" }))
              .structuredContent,
          ).pipe(Effect.orDie);
          yield* orchestrator.dispatch({
            type: "thread.stop",
            commandId: CommandId.make("command:run-group:single-user-stop"),
            threadId: task.childThreadId!,
          });
          yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
            ["cancelled", "interrupted"].includes(subagent(projection, task.taskId)?.status ?? ""),
          );
          yield* drain;
          // The wake follows the finished delegate's session release, after the drain.
          yield* firstOffer;
          expect(
            new Set((yield* Ref.get(offers)).map((offer) => offer.delegatedCompletion?.messageId))
              .size,
          ).toBe(1);
        }),
    ),
  );

  it.live("a member's nested work keeps the group open until it is terminal", () =>
    Effect.gen(function* () {
      const codexTurnDone = yield* Deferred.make<void>();
      const nestedDone = yield* Deferred.make<void>();
      const nestedPrompt = "Nested check.";
      yield* withParent(
        roastRun([codexColor, claudeColor], 2),
        (turn, instanceId) =>
          turn.message.text === nestedPrompt
            ? Deferred.await(nestedDone).pipe(Effect.as<TurnOutcome>("complete"))
            : instanceId === codex && !turn.message.text.startsWith("Delegated task")
              ? Deferred.await(codexTurnDone).pipe(Effect.as<TurnOutcome>("complete"))
              : Effect.succeed<TurnOutcome>("complete"),
        ({ orchestrator, invoke, offers, parentOffer, drain }) =>
          Effect.gen(function* () {
            const started = yield* group(
              yield* invoke("delegate_task", { task: "Attack this plan.", prismRole: "roast" }),
            );
            const [nesting, plain] = started.tasks;
            const nestingThread = nesting!.childThreadId!;
            const live = yield* waitForProjection(orchestrator, nestingThread, (projection) =>
              projection.providerTurns.some((turn) => turn.status === "running"),
            );
            const nestingRun = live.runs[0]!;
            // The Codex member delegates work of its own while its turn runs.
            yield* orchestrator.dispatch({
              type: "delegated_task.request",
              createdBy: "agent",
              creationSource: "mcp",
              commandId: CommandId.make("command:run-group:nested"),
              parentThreadId: nestingThread,
              parentRunId: nestingRun.id,
              parentNodeId: nestingRun.rootNodeId!,
              task: nestedPrompt,
              modelSelection: { instanceId: claude, model: claudeModel },
              runtimeMode: "full-access",
              interactionMode: "default",
              completionWake: "always",
            });
            yield* Deferred.succeed(codexTurnDone, undefined);
            yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) => subagent(projection, plain!.taskId)?.status === "completed",
            );
            yield* waitForProjection(orchestrator, nestingThread, (projection) =>
              projection.runs.some((run) => run.id === nestingRun.id && run.status === "completed"),
            );
            yield* drain;
            const waiting = yield* orchestrator.getThreadProjection(parentThreadId);
            expect(subagent(waiting, nesting!.taskId)?.status).toBe("running");
            expect(
              (yield* Ref.get(offers)).filter((offer) => offer.threadId === parentThreadId),
            ).toHaveLength(0);

            yield* Deferred.succeed(nestedDone, undefined);
            // The nested result wakes its member, which answers and only then finishes.
            const memberWake = yield* waitForProjection(
              orchestrator,
              nestingThread,
              (projection) =>
                (projection.runs[0]?.delegatedCompletion?.delivery?.taskIds.length ?? 0) > 0,
            );
            const nestedDelivery = memberWake.runs[0]!.delegatedCompletion!.delivery!;
            const stillHeld = yield* orchestrator.getThreadProjection(parentThreadId);
            expect(subagent(stillHeld, nesting!.taskId)?.status).toBe("running");
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:run-group:nested-wake"),
              threadId: nestingThread,
              messageId: nestedDelivery.messageId,
              text: "Delegated task reached a terminal state.",
              attachments: [],
              modelSelection: { instanceId: codex, model: codexModel },
              dispatchMode: { type: "queue_after_active" },
              delegatedCompletion: {
                parentRunId: nestingRun.id,
                generation: nestedDelivery.generation,
                taskIds: nestedDelivery.taskIds,
              },
            });
            const woken = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                (projection.runs[0]?.delegatedCompletion?.delivery?.taskIds.length ?? 0) === 2,
            );
            expect(subagent(woken, nesting!.taskId)?.status).toBe("completed");
            yield* drain;
            yield* parentOffer;
            // One offer woke the member for its nested result; one wakes the parent.
            expect(
              new Set(
                (yield* Ref.get(offers))
                  .filter((offer) => offer.threadId === parentThreadId)
                  .map((offer) => offer.delegatedCompletion?.messageId),
              ).size,
            ).toBe(1);
          }),
      );
    }),
  );

  it.live("Worker and Planner run one Color even when saved settings ask for more", () =>
    withParent(
      {
        prismRoles: {
          worker: { lanes: { medium: [codexColor, claudeColor] }, run: 2 },
          planner: { models: [codexColor, claudeColor], run: 2 },
        },
      } as Parameters<typeof ServerSettings.layerTest>[0],
      () => Effect.succeed<TurnOutcome>("hang"),
      ({ invoke }) =>
        Effect.gen(function* () {
          for (const prismRole of ["worker", "planner"]) {
            const result = yield* invoke("delegate_task", {
              task: "Do it.",
              prismRole,
              ...(prismRole === "worker" ? { purposeIntent: parentIntent } : {}),
            });
            expect(result.isError).toBe(false);
            const task = yield* decodeTask(result.structuredContent).pipe(Effect.orDie);
            expect(task.providerInstanceId).toBe(codex);
            expect(result.structuredContent).not.toHaveProperty("groupId");
          }
        }),
    ),
  );

  it.live("an explicit target runs one Color and Run 1 keeps the single-task result", () =>
    withParent(
      roastRun([codexColor, claudeColor], 2),
      () => Effect.succeed<TurnOutcome>("hang"),
      ({ invoke }) =>
        Effect.gen(function* () {
          const explicit = yield* invoke("delegate_task", {
            task: "Attack this plan.",
            prismRole: "roast",
            target: { providerInstanceId: claude, model: claudeModel },
          });
          expect(explicit.isError).toBe(false);
          expect(explicit.structuredContent).not.toHaveProperty("groupId");
          expect(
            (yield* decodeTask(explicit.structuredContent).pipe(Effect.orDie)).providerInstanceId,
          ).toBe(claude);
          // Run 1 keeps the single-task contract; optional remote/terminal observations
          // are absent on a newly launched local task.
          const single = yield* invoke("delegate_task", { task: "Review it.", role: "review" });
          expect(single.isError).toBe(false);
          const task = yield* decodeTask(single.structuredContent);
          expect(task).toMatchObject({
            providerInstanceId: codex,
            model: codexModel,
          });
          expect(task.childThreadId).not.toBeNull();
          expect(task.childThreadId).not.toBe(parentThreadId);
          expect(task.taskId).toBeDefined();
          expect(single.structuredContent).not.toHaveProperty("groupId");
          expect(single.structuredContent).not.toHaveProperty("remoteChild");
          expect(single.structuredContent).not.toHaveProperty("remoteObservation");
          expect(single.structuredContent).not.toHaveProperty("latestTerminalPurpose");
        }),
    ),
  );

  it.live("the Color read answers a linked environment's Run group as a project read", () =>
    withParent(
      roastRun([codexColor, claudeColor], 2),
      () => Effect.succeed<TurnOutcome>("hang"),
      ({ invoke }) =>
        Effect.gen(function* () {
          const missing = yield* invoke("orchestrator_capabilities", {
            prismColors: { projectId: "project:missing", role: "roast", count: 2 },
          });
          expect(declaredFailure(missing)).toMatchObject({
            code: "invalid_request",
            message: "The project was not found.",
          });
          const read = yield* invoke("orchestrator_capabilities", {
            prismColors: { projectId, role: "roast", count: 2 },
          });
          expect(read.structuredContent).toMatchObject({
            runGroupColors: 1,
            prismColors: {
              colors: [{ modelSelection: codexColor }, { modelSelection: claudeColor }],
            },
          });
        }),
    ),
  );

  it.live.each([{ target: { projectId: "project:elsewhere" }, message: "Omit target.projectId" }])(
    "a Run group to another destination is refused: $target",
    ({ target, message }) =>
      withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, invoke }) =>
          Effect.gen(function* () {
            const refused = yield* invoke("delegate_task", {
              task: "Attack this plan.",
              prismRole: "roast",
              target,
            });
            expect(declaredFailure(refused)).toMatchObject({ code: "invalid_request" });
            expect(declaredFailure(refused).message).toContain(message);
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents,
            ).toHaveLength(0);
            const accepted = yield* invoke("delegate_task", {
              task: "Attack this plan here.",
              prismRole: "roast",
              target: { projectId },
              clientRequestId: "same-project",
            });
            expect(accepted.isError).toBe(false);
            expect(accepted.structuredContent).toHaveProperty("groupId");
            const retried = yield* invoke("delegate_task", {
              task: "Attack this plan here.",
              prismRole: "roast",
              target: { projectId: "project:elsewhere" },
              clientRequestId: "same-project",
            });
            expect(declaredFailure(retried)).toMatchObject({ code: "invalid_request" });
            expect(declaredFailure(retried).message).toContain("Omit target.projectId");
          }),
      ),
  );

  it.live(
    "task_cancel stops a cancelled worker's running Run group members and task_status reflects them",
    () =>
      withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, invoke, invokeAs, drain }) =>
          Effect.gen(function* () {
            const workerCall = yield* invoke("delegate_task", {
              task: "Implement and review.",
              prismRole: "worker",
              purposeIntent: parentIntent,
            });
            expect(workerCall.isError).toBe(false);
            const workerTask = yield* decodeTask(workerCall.structuredContent).pipe(Effect.orDie);
            const workerThreadId = workerTask.childThreadId!;
            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            expect(parent.subagents[0]).toMatchObject({
              prismRole: "worker",
              lane: "medium",
              parentRunId: parent.runs[0]!.id,
              requestedModel: parent.subagents[0]!.model,
            });
            const worker = yield* waitForProjection(orchestrator, workerThreadId, (projection) =>
              projection.providerTurns.some((turn) => turn.status === "running"),
            );
            expect(worker.providerTurns[0]?.executedModel).toBe("provider-reported");

            const groupCall = yield* invokeAs(workerThreadId, "delegate_task", {
              task: "Review the change.",
              prismRole: "roast",
            });
            expect(groupCall.isError).toBe(false);
            const group = yield* decodeGroup(groupCall.structuredContent).pipe(Effect.orDie);
            expect(group.tasks).toHaveLength(2);
            const memberThreadIds = group.tasks.map((member) => member.childThreadId!);
            for (const memberThreadId of memberThreadIds) {
              yield* waitForProjection(orchestrator, memberThreadId, (projection) =>
                projection.providerTurns.some((turn) => turn.status === "running"),
              );
            }

            const runningStatusCall = yield* invoke("task_status", { taskId: workerTask.taskId });
            const runningStatus = yield* decodeTask(runningStatusCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(runningStatus.hasPendingChildRuns).toBe(true);

            const cancelCall = yield* invoke("task_cancel", {
              taskId: workerTask.taskId,
              reason: "No longer needed.",
            });
            expect(cancelCall.isError).toBe(false);
            for (const memberThreadId of memberThreadIds) {
              const member = yield* orchestrator.getThreadProjection(memberThreadId);
              expect(member.turnItems.some((item) => item.type === "run_interrupt_request")).toBe(
                true,
              );
            }
            yield* drain;

            yield* waitForProjection(
              orchestrator,
              workerThreadId,
              (projection) =>
                projection.runs.every((run) => run.status === "interrupted") &&
                projection.subagents.every((subagent) => subagent.status === "interrupted"),
            );
            for (const memberThreadId of memberThreadIds) {
              const member = yield* waitForProjection(orchestrator, memberThreadId, (projection) =>
                projection.runs.every((run) => run.status === "interrupted"),
              );
              expect(member.providerTurns.every((turn) => turn.status === "interrupted")).toBe(
                true,
              );
            }

            const stoppedStatusCall = yield* invoke("task_status", { taskId: workerTask.taskId });
            const stoppedStatus = yield* decodeTask(stoppedStatusCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(stoppedStatus.hasPendingChildRuns).toBe(false);
          }),
      ),
  );

  it.live(
    "a mode-limit refusal during task_cancel leaves the raised Run group member running and sets no cancel marker",
    () =>
      withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, threadManagement, invoke, invokeAs, drain }) =>
          Effect.gen(function* () {
            const workerCall = yield* invoke("delegate_task", {
              task: "Implement and review.",
              prismRole: "worker",
              purposeIntent: parentIntent,
            });
            expect(workerCall.isError).toBe(false);
            const workerTask = yield* decodeTask(workerCall.structuredContent).pipe(Effect.orDie);
            const workerThreadId = workerTask.childThreadId!;
            yield* waitForProjection(orchestrator, workerThreadId, (projection) =>
              projection.providerTurns.some((turn) => turn.status === "running"),
            );

            const groupCall = yield* invokeAs(workerThreadId, "delegate_task", {
              task: "Review the change.",
              prismRole: "roast",
            });
            expect(groupCall.isError).toBe(false);
            const group = yield* decodeGroup(groupCall.structuredContent).pipe(Effect.orDie);
            const [otherMemberId, raisedMemberId] = group.tasks.map(
              (member) => member.childThreadId!,
            );
            for (const memberThreadId of [raisedMemberId!, otherMemberId!]) {
              yield* waitForProjection(orchestrator, memberThreadId, (projection) =>
                projection.providerTurns.some((turn) => turn.status === "running"),
              );
            }

            // Only Codex supports a live mode change. Keep Claude at full access while
            // the parent, worker and member 0 run in approval-required mode.
            for (const threadId of [parentThreadId, workerThreadId, otherMemberId!]) {
              yield* orchestrator.dispatch({
                type: "thread.runtime-mode.set",
                commandId: CommandId.make(`command:cancel-refused:mode:${threadId}`),
                threadId,
                runtimeMode: "approval-required",
              });
            }
            yield* drain;

            const refused = yield* Ref.make<DispatchModeRefusal | undefined>(undefined);
            const commandId = CommandId.make("command:cancel-refused:stop");
            const cancelExit = yield* threadManagement
              .cancelDelegatedTask({
                parentThreadId,
                taskId: workerTask.taskId,
                command: {
                  type: "thread.stop",
                  commandId,
                  threadId: workerThreadId,
                  stopDelegatedTasks: false,
                  reason: "Cancelled.",
                },
                stopDescendants: (remoteDispatch) =>
                  threadManagement.stopDelegatedTasks({
                    threadId: workerThreadId,
                    commandId,
                    reason: "Cancelled.",
                    remoteDispatch,
                    beforeAncestorStop: true,
                  }),
              })
              .pipe(
                Effect.provideService(DispatchModeLimit, {
                  runtimeMode: "approval-required",
                  interactionMode: "default",
                  refused,
                }),
                Effect.exit,
              );
            expect(cancelExit._tag).toBe("Failure");
            expect(yield* Ref.get(refused)).toMatchObject({
              threadId: raisedMemberId,
              mode: "runtime",
              runtimeMode: "full-access",
            });

            yield* drain;
            const raised = yield* orchestrator.getThreadProjection(raisedMemberId!);
            expect(raised.runs.some((run) => run.status === "running")).toBe(true);
            expect(raised.turnItems.some((item) => item.type === "run_interrupt_request")).toBe(
              false,
            );
            expect(raised.thread.forkRetirement).toBeUndefined();

            const worker = yield* orchestrator.getThreadProjection(workerThreadId);
            expect(worker.runs.some((run) => run.status === "running")).toBe(true);
            expect(worker.thread.forkRetirement).toBeUndefined();

            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            const subagent = parent.subagents.find((entry) => entry.id === workerTask.taskId);
            expect(subagent?.status).toBe("running");
            expect(subagent?.cancelledRunId).toBeUndefined();
          }),
      ),
  );

  it.live(
    "repeating task_cancel with the same clientRequestId does not stop Run group members started after resume",
    () =>
      withParent(
        roastRun([codexColor, claudeColor], 2),
        () => Effect.succeed<TurnOutcome>("hang"),
        ({ orchestrator, invoke, invokeAs, drain }) =>
          Effect.gen(function* () {
            const workerCall = yield* invoke("delegate_task", {
              task: "Implement and review.",
              prismRole: "worker",
              purposeIntent: parentIntent,
            });
            expect(workerCall.isError).toBe(false);
            const workerTask = yield* decodeTask(workerCall.structuredContent).pipe(Effect.orDie);
            const workerThreadId = workerTask.childThreadId!;
            yield* waitForProjection(orchestrator, workerThreadId, (projection) =>
              projection.providerTurns.some((turn) => turn.status === "running"),
            );

            const firstGroupCall = yield* invokeAs(workerThreadId, "delegate_task", {
              task: "First review.",
              prismRole: "roast",
              clientRequestId: "review-group-1",
            });
            expect(firstGroupCall.isError).toBe(false);
            const firstGroup = yield* decodeGroup(firstGroupCall.structuredContent).pipe(
              Effect.orDie,
            );
            for (const member of firstGroup.tasks) {
              yield* waitForProjection(orchestrator, member.childThreadId!, (projection) =>
                projection.providerTurns.some((turn) => turn.status === "running"),
              );
            }

            const firstCancel = yield* invoke("task_cancel", {
              taskId: workerTask.taskId,
              clientRequestId: "cancel-once",
              reason: "Stop round 1.",
            });
            expect(firstCancel.isError).toBe(false);
            yield* drain;
            yield* waitForProjection(orchestrator, workerThreadId, (projection) =>
              projection.runs.every((run) => run.status === "interrupted"),
            );

            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("command:resume-after-cancel"),
              threadId: workerThreadId,
              messageId: MessageId.make("message:resume-after-cancel"),
              text: "Continue.",
              attachments: [],
              createdBy: "user",
              creationSource: "web",
              dispatchMode: { type: "start_immediately" },
            });
            yield* waitForProjection(orchestrator, workerThreadId, (projection) =>
              projection.providerTurns.some((turn) => turn.status === "running"),
            );

            const secondGroupCall = yield* invokeAs(workerThreadId, "delegate_task", {
              task: "Second review.",
              prismRole: "roast",
              clientRequestId: "review-group-2",
            });
            expect(secondGroupCall.isError).toBe(false);
            const secondGroup = yield* decodeGroup(secondGroupCall.structuredContent).pipe(
              Effect.orDie,
            );
            const secondMemberIds = secondGroup.tasks.map((member) => member.childThreadId!);
            for (const memberThreadId of secondMemberIds) {
              yield* waitForProjection(orchestrator, memberThreadId, (projection) =>
                projection.providerTurns.some((turn) => turn.status === "running"),
              );
            }

            const replayCancel = yield* invoke("task_cancel", {
              taskId: workerTask.taskId,
              clientRequestId: "cancel-once",
              reason: "Stop round 1.",
            });
            expect(replayCancel.isError).toBe(false);
            yield* drain;
            for (const memberThreadId of secondMemberIds) {
              const member = yield* orchestrator.getThreadProjection(memberThreadId);
              expect(member.runs.some((run) => run.status === "running")).toBe(true);
              expect(member.turnItems.some((item) => item.type === "run_interrupt_request")).toBe(
                false,
              );
            }

            const freshCancel = yield* invoke("task_cancel", {
              taskId: workerTask.taskId,
              clientRequestId: "cancel-twice",
              reason: "Stop round 2.",
            });
            expect(freshCancel.isError).toBe(false);
            yield* drain;
            for (const memberThreadId of secondMemberIds) {
              const member = yield* waitForProjection(orchestrator, memberThreadId, (projection) =>
                projection.runs.every((run) => run.status === "interrupted"),
              );
              expect(member.providerTurns.every((turn) => turn.status === "interrupted")).toBe(
                true,
              );
            }
          }),
      ),
  );

  it.effect(
    "checks each deduplicated Run group member against its own runtime-mode capabilities",
    () => {
      const claude2 = ProviderInstanceId.make("claude-2");
      const claude2Color = { instanceId: claude2, model: claudeModel };
      const exhaustedClaude = {
        ...provider(claude, "claudeAgent", claudeModel),
        usageLimits: {
          checkedAt: "2026-11-26T00:00:00Z",
          windows: [
            {
              id: "five_hour",
              kind: "session" as const,
              label: "Session",
              usedPercent: 100,
              resetsAt: "2099-12-01T00:00:00Z",
            },
          ],
        },
      };
      return withParent(
        {
          providerInstances: {
            [codex]: { driver: ProviderDriverKind.make("codex"), enabled: true, config: {} },
            [claude]: {
              driver: ProviderDriverKind.make("claudeAgent"),
              enabled: true,
              config: {},
            },
            [claude2]: {
              driver: ProviderDriverKind.make("claudeAgent"),
              enabled: true,
              config: {},
            },
          },
          prismInstanceFallbacks: { [claude]: [claude2] },
          prismRoles: {
            reviewer: {
              run: 2,
              models: [claudeColor, claude2Color, codexColor],
            },
          },
        },
        () => Effect.succeed("complete"),
        ({ invoke }) =>
          Effect.gen(function* () {
            // Slot 1 (claude) falls back to claude2, slot 2 (claude2) deduplicates, slot 3 (codex)
            // does not support auto-accept-edits and must be checked against codex's capabilities.
            const result = yield* invoke("delegate_task", {
              task: "Review runtime mode.",
              prismRole: "reviewer",
              runtimeMode: "auto-accept-edits",
              clientRequestId: "dedup-runtime-mode",
            });
            const error = declaredFailure(result);
            expect(error?.code).toBe("invalid_request");
            expect(error?.message).toContain(`Provider ${codex} does not offer runtime mode`);
          }),
        undefined,
        undefined,
        undefined,
        {
          providers: [
            {
              ...provider(codex, "codex", codexModel),
              supportedRuntimeModes: ["approval-required", "full-access"],
            },
            exhaustedClaude,
            {
              ...provider(claude2, "claudeAgent", claudeModel),
              supportedRuntimeModes: ["approval-required", "auto-accept-edits", "full-access"],
            },
          ],
          extraAdapters: [
            {
              instanceId: claude2,
              driver: "claudeAgent",
              capabilities: ClaudeProviderCapabilities,
            },
          ],
        },
      );
    },
  );
});
