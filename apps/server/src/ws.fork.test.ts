import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthProvidersManageScope,
  type AuthClientMetadataDeviceType,
  type AuthEnvironmentScope,
} from "@t3tools/contracts/auth";
import {
  AuthSessionId,
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ORCHESTRATION_V2_WS_METHODS } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { WS_METHODS, WsRpcGroup } from "@t3tools/contracts/rpc";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as RpcTest from "effect/rpc/RpcTest";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as RpcAuthorization from "./auth/RpcAuthorization.ts";
import * as SessionStore from "./auth/SessionStore.ts";
import * as CheckpointStore from "./checkpointing/CheckpointStore.ts";
import * as RuntimePolicy from "./orchestration-v2/RuntimePolicy.ts";
import * as GitWorkflowService from "./git/GitWorkflowService.ts";
import { CodexProviderCapabilities } from "./orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as BareLaunch from "./orchestration-v2/BareLaunch.ts";
import * as CommandReceiptStore from "./orchestration-v2/CommandReceiptStore.ts";
import * as EventSink from "./orchestration-v2/EventSink.ts";
import * as EventStore from "./orchestration-v2/EventStore.ts";
import * as ProjectionStore from "./orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadLaunchService from "./orchestration-v2/ThreadLaunchService.ts";
import * as SqlitePersistence from "./persistence/Sqlite.ts";
import * as ServerBrowser from "./preview/ServerBrowser.ts";
import * as ResetRedemptions from "./prism/ResetRedemptions.ts";
import * as ManagedProjectFolders from "./project/ManagedProjectFolders.ts";
import * as ProjectCloneTracker from "./project/ProjectCloneTracker.ts";
import * as ProjectService from "./project/ProjectService.ts";
import * as WorktreeSetupTracker from "./project/WorktreeSetupTracker.ts";
import * as ProviderInstanceRegistry from "./provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistryMock from "./provider/testUtils/providerRegistryMock.ts";
import * as ServerRuntimeStartup from "./serverRuntimeStartup.ts";
import * as AnalyticsService from "./telemetry/AnalyticsService.ts";
import * as TextGeneration from "./textGeneration/TextGeneration.ts";
import * as LayoutCommandApprovalWrites from "./workspace/LayoutCommandApprovalWrites.ts";
import { layerWsRpc } from "./ws.ts";
import * as ProviderReplayHarness from "../testkit/ProviderReplayHarness.ts";
import {
  layerDefaultServerBrowser,
  layerWsRpcConfigSources,
  layerWsRpcTestDefaults,
  makeAnalyticsService,
  makeGitWorkflowService,
  makeManagedProjectFolders,
  makeProjectService,
  makeProviderInstanceRegistry,
  makeSessionStore,
} from "../testkit/WsRpcTestLayers.ts";

const pickWsRpcs = <
  const Tags extends ReadonlyArray<keyof typeof RpcAuthorization.RPC_REQUIRED_SCOPES>,
>(
  tags: Tags,
) =>
  WsRpcGroup.omit(
    ...[...WsRpcGroup.requests.keys()].filter(
      (tag): tag is Exclude<keyof typeof RpcAuthorization.RPC_REQUIRED_SCOPES, Tags[number]> =>
        !(tags as ReadonlyArray<string>).includes(tag),
    ),
  );

const makeTestWsRpcLayer = (
  id: string,
  browser: ServerBrowser.ServerBrowser["Service"],
  scopes: ReadonlyArray<AuthEnvironmentScope>,
  deviceType: AuthClientMetadataDeviceType = "desktop",
) =>
  layerWsRpc(
    {
      sessionId: AuthSessionId.make(id),
      subject: id,
      method: deviceType === "bot" ? "bearer-access-token" : "browser-session-cookie",
      deviceType,
      scopes: [...scopes],
    },
    {},
    browser,
    () => Effect.void,
    { secretReferences: true },
  );

const layerConfigSources = LayoutCommandApprovalWrites.layer.pipe(
  Layer.provideMerge(layerWsRpcConfigSources),
);

const stores = Layer.mergeAll(
  EventStore.layer,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer)),
).pipe(Layer.provideMerge(SqlitePersistence.layerMemory));

const limitedProjectId = ProjectId.make("project:limited");

const resetCreditRpcs = pickWsRpcs([
  WS_METHODS.providerConsumeResetCredit,
  WS_METHODS.providerClearRedeemedReset,
]);

/** A failed run on `instanceId`, made through `driver`, whose root error is an unexpired usage limit. */
const seedUsageLimitFailure = Effect.fn("test.seedUsageLimitFailure")(function* (
  instanceId: ProviderInstanceId,
  driver: ProviderDriverKind,
) {
  const at = DateTime.makeUnsafe("2026-11-26T15:00:00Z");
  const threadId = ThreadId.make(`thread:limited:${instanceId}`);
  const runId = RunId.make(`run:limited:${instanceId}`);
  const providerThreadId = ProviderThreadId.make(`provider-thread:limited:${instanceId}`);
  const base = { threadId, occurredAt: at };
  yield* (yield* EventSink.EventSinkV2).write({
    events: [
      {
        ...base,
        id: EventId.make(`${runId}:thread`),
        type: "thread.created",
        payload: {
          id: threadId,
          projectId: limitedProjectId,
          title: "Limited",
          createdBy: "agent",
          creationSource: "mcp",
          providerInstanceId: instanceId,
          modelSelection: { instanceId, model: "default" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
          forkedFrom: null,
          createdAt: at,
          updatedAt: at,
          archivedAt: null,
          settledAt: null,
          settledOverride: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      },
      {
        ...base,
        id: EventId.make(`${runId}:provider-thread`),
        type: "provider-thread.updated",
        payload: {
          id: providerThreadId,
          driver,
          providerInstanceId: instanceId,
          providerSessionId: null,
          appThreadId: threadId,
          ownerNodeId: null,
          nativeThreadRef: null,
          nativeConversationHeadRef: null,
          status: "idle",
          firstRunOrdinal: 1,
          lastRunOrdinal: 1,
          handoffIds: [],
          forkedFrom: null,
          pendingBackgroundTasks: [],
          contextUsage: null,
          nativeMetadata: null,
          goal: null,
          createdAt: at,
          updatedAt: at,
        },
      },
      {
        ...base,
        id: EventId.make(`${runId}:run`),
        type: "run.created",
        payload: {
          id: runId,
          threadId,
          ordinal: 1,
          providerInstanceId: instanceId,
          modelSelection: { instanceId, model: "default" },
          providerThreadId,
          userMessageId: MessageId.make(`${runId}:prompt`),
          rootNodeId: null,
          activeAttemptId: null,
          status: "failed",
          requestedAt: at,
          startedAt: at,
          completedAt: at,
          checkpointId: null,
          contextHandoffId: null,
        },
      },
      {
        ...base,
        id: EventId.make(`${runId}:error`),
        type: "turn-item.updated",
        payload: {
          id: TurnItemId.make(`error:${runId}`),
          type: "error",
          threadId,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "failed",
          title: null,
          startedAt: at,
          completedAt: at,
          updatedAt: at,
          failure: {
            class: "usage_limit",
            message: "Claude API rate limit reached. Try again later.",
            code: "api_error_429",
            retryable: true,
            resetAt: "2026-11-28T19:00:00.000Z",
          },
        },
      },
    ],
  });
});

it.effect(
  "a reset-credit RPC voids the instance's blocking failures only when the provider confirms a reset",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const instances = {
        claudeAgent: ProviderDriverKind.make("claudeAgent"),
        codex: ProviderDriverKind.make("codex"),
      } as const;
      for (const [instanceId, driver] of Object.entries(instances))
        yield* seedUsageLimitFailure(ProviderInstanceId.make(instanceId), driver);
      const outcomes: Record<string, "reset" | "nothingToReset"> = {};
      const consumed: Array<string> = [];
      const instanceFor = (instanceId: string) =>
        ({
          instanceId: ProviderInstanceId.make(instanceId),
          driverKind: instances[instanceId as keyof typeof instances],
          enabled: true,
          snapshot: { getSnapshot: Effect.succeed({}), refreshUsage: () => Effect.void },
          consumeResetCredit: () =>
            Effect.sync(() => consumed.push(instanceId)).pipe(Effect.as(outcomes[instanceId]!)),
        }) as unknown as ProviderInstance;
      const services = Layer.mergeAll(
        layerWsRpcTestDefaults,
        Layer.succeed(
          ProviderInstanceRegistry.ProviderInstanceRegistry,
          makeProviderInstanceRegistry({
            getInstance: (instanceId) => Effect.succeed(instanceFor(instanceId)),
          }),
        ),
        Layer.mock(CheckpointStore.CheckpointStore)({}),
        Layer.mock(RuntimePolicy.RuntimePolicyV2)({}),
        ResetRedemptions.layer.pipe(Layer.provide(Layer.succeed(SqlClient.SqlClient, sql))),
      );
      const scopes = [AuthProvidersManageScope];
      const client = yield* RpcTest.makeClient(resetCreditRpcs).pipe(
        Effect.provide(
          makeTestWsRpcLayer("reset-credit-test", yield* ServerBrowser.ServerBrowser, scopes).pipe(
            Layer.provide(services),
            Layer.merge(RpcAuthorization.layer(scopes)),
          ),
        ),
      );
      const voided = () =>
        sql<{ turn_item_id: string; provider_instance_id: string; driver: string }>`
          SELECT turn_item_id, provider_instance_id, driver FROM fork_prism_reset_voided_failures
          ORDER BY provider_instance_id`;
      yield* TestClock.setTime(DateTime.toEpochMillis(DateTime.makeUnsafe("2026-11-26T16:00:00Z")));
      for (const instanceId of Object.keys(instances)) {
        outcomes[instanceId] = "nothingToReset";
        assert.deepEqual(
          yield* client[WS_METHODS.providerConsumeResetCredit]({
            instanceId: ProviderInstanceId.make(instanceId),
          }),
          { outcome: "nothingToReset" },
        );
      }
      assert.deepEqual(yield* voided(), []);
      // Told of a reset redeemed elsewhere: voids the same way and spends nothing here.
      consumed.length = 0;
      assert.deepEqual(
        yield* client[WS_METHODS.providerClearRedeemedReset]({
          instanceId: ProviderInstanceId.make("claudeAgent"),
        }),
        { voided: 1, usage: "headroom" },
      );
      assert.deepEqual(consumed, []);
      for (const instanceId of Object.keys(instances)) {
        outcomes[instanceId] = "reset";
        assert.deepEqual(
          yield* client[WS_METHODS.providerConsumeResetCredit]({
            instanceId: ProviderInstanceId.make(instanceId),
          }),
          { outcome: "reset" },
        );
      }
      assert.deepEqual(yield* voided(), [
        {
          turn_item_id: "error:run:limited:claudeAgent",
          provider_instance_id: "claudeAgent",
          driver: "claudeAgent",
        },
        { turn_item_id: "error:run:limited:codex", provider_instance_id: "codex", driver: "codex" },
      ]);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.fresh(layerConfigSources),
          layerDefaultServerBrowser,
          // Last, so the test reads the database the event sink writes.
          EventSink.layer.pipe(Layer.provideMerge(stores)),
        ),
      ),
    ),
);

const launchFixture = (deviceType: AuthClientMetadataDeviceType) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const database = Layer.succeed(SqlClient.SqlClient, sql);
    const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "default" };
    const replay = ProviderReplayHarness.layerWithRegistry(
      { name: "ws-launch-purpose" },
      ProviderAdapterRegistry.layerFromAdapters([
        {
          instanceId: modelSelection.instanceId,
          driver: ProviderDriverKind.make("codex"),
          getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
          planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
          openSession: () => Effect.die("Launch admission fixture cannot open a provider session"),
        } satisfies ProviderAdapter.ProviderAdapter["Service"],
      ]),
      { databaseLayer: database, runEffectWorker: false },
    );
    const projectId = ProjectId.make("project:ws-launch-purpose");
    const launchServices = Layer.mergeAll(
      replay,
      IdAllocator.layer,
      CommandReceiptStore.layer.pipe(Layer.provide(database)),
      WorktreeSetupTracker.layer,
      Layer.mock(BareLaunch.BareLaunch)({}),
      Layer.mock(CheckpointStore.CheckpointStore)({
        isGitRepository: () => Effect.succeed(false),
      }),
      Layer.succeed(
        GitWorkflowService.GitWorkflowService,
        makeGitWorkflowService({ currentBranch: () => Effect.succeed(null) }),
      ),
      Layer.mock(TextGeneration.TextGeneration)({}),
      ProviderRegistryMock.layer(),
      Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({ get: () => Effect.succeed(null) }),
      Layer.succeed(
        ManagedProjectFolders.ManagedProjectFolders,
        makeManagedProjectFolders({
          namedProjectsRoot: "/unused",
          folderForThread: () => Effect.succeedNone,
        }),
      ),
      Layer.succeed(
        ProjectService.ProjectService,
        makeProjectService({
          getById: () =>
            Effect.succeedSome({
              id: projectId,
              title: "Purpose fixture",
              workspaceRoot: "/workspace",
              defaultModelSelection: null,
              scripts: [],
              createdAt: "2026-11-25T00:00:00.000Z",
              updatedAt: "2026-11-25T00:00:00.000Z",
              deletedAt: null,
            }),
        }),
      ),
    );
    const services = Layer.mergeAll(
      layerWsRpcTestDefaults,
      launchServices,
      ThreadLaunchService.layer.pipe(
        Layer.provide(Layer.mergeAll(layerWsRpcTestDefaults, launchServices)),
      ),
      Layer.mock(ServerRuntimeStartup.ServerRuntimeStartup)({ enqueueCommand: (effect) => effect }),
      Layer.succeed(
        SessionStore.SessionStore,
        makeSessionStore({
          cookieName: "launch-purpose-test",
          legacyCookieName: undefined,
          getPerson: () => Effect.succeed(null),
        }),
      ),
      Layer.succeed(
        AnalyticsService.AnalyticsService,
        makeAnalyticsService({ record: () => Effect.succeed(false) }),
      ),
    );
    const scopes = [AuthOrchestrationOperateScope];
    const rpc = makeTestWsRpcLayer(
      "launch-purpose-test",
      yield* ServerBrowser.ServerBrowser,
      scopes,
      deviceType,
    ).pipe(Layer.provideMerge(services), Layer.merge(RpcAuthorization.layer(scopes)));
    return { rpc, projectId, modelSelection };
  });

it.effect.each(["desktop", "mobile", "bot"] as const)(
  "resumes a stopped thread's held queue only for a person (%s session)",
  (deviceType) =>
    Effect.gen(function* () {
      const { rpc, projectId, modelSelection } = yield* launchFixture(deviceType);
      yield* Effect.gen(function* () {
        const client = yield* RpcTest.makeClient(WsRpcGroup);
        const dispatch = client[ORCHESTRATION_V2_WS_METHODS.dispatchCommand];
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = ThreadId.make("thread:held-queue");
        yield* client[ORCHESTRATION_V2_WS_METHODS.launchThread]({
          commandId: CommandId.make("launch:held-queue"),
          threadId,
          projectId,
          title: "Held queue",
          modelSelection,
          runtimeMode: "approval-required",
          interactionMode: "default",
          workspaceStrategy: { type: "root" },
        });
        yield* dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("start:held-queue"),
          threadId,
          messageId: MessageId.make("message:first-prompt"),
          text: "First prompt",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
          dispatchMode: { type: "start_immediately" },
        });
        const queuedMessageId = MessageId.make("message:queued-follow-up");
        yield* dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("queue:follow-up"),
          threadId,
          messageId: queuedMessageId,
          text: "Queued follow-up",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
          dispatchMode: { type: "queue_after_active" },
        });
        const read = () => projections.getThreadProjection(threadId);
        const activeRun = (yield* read()).runs.find((run) => run.status === "starting");
        assert.isDefined(activeRun);
        yield* dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stop:held-queue"),
          threadId,
          runId: activeRun.id,
          holdQueue: true,
        });
        const readFollowUp = () =>
          read().pipe(
            Effect.map(({ runs }) => runs.find((run) => run.userMessageId === queuedMessageId)),
          );
        assert.include(yield* readFollowUp(), { status: "queued", queueHeld: true });

        const resumed = yield* dispatch({
          type: "queue.resume",
          commandId: CommandId.make("resume:held-queue"),
          threadId,
        }).pipe(Effect.result);
        const after = yield* readFollowUp();
        if (deviceType === "bot") {
          assert(resumed._tag === "Failure");
          assert.include(resumed.failure.message, "retired");
          assert.include(after, { status: "queued", queueHeld: true });
        } else {
          assert(resumed._tag === "Success", JSON.stringify(resumed));
          assert.include(after, { status: "starting", queueHeld: false });
        }
      }).pipe(Effect.provide(rpc));
    }).pipe(
      Effect.provide(Layer.mergeAll(Layer.fresh(layerConfigSources), layerDefaultServerBrowser)),
    ),
);

it.effect("launch RPC persists explicit purpose and keeps legacy launches unscoped", () =>
  Effect.gen(function* () {
    const { rpc, projectId, modelSelection } = yield* launchFixture("desktop");
    yield* Effect.gen(function* () {
      const client = yield* RpcTest.makeClient(WsRpcGroup);
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const reference = {
        host: "github.com",
        repository: "example/repo",
        kind: "issue",
        number: 377,
      } as const;
      for (const withPurpose of [false, true]) {
        const threadId = ThreadId.make(`thread:launch-purpose:${withPurpose}`);
        yield* client[ORCHESTRATION_V2_WS_METHODS.launchThread]({
          commandId: CommandId.make(`command:launch-purpose:${withPurpose}`),
          threadId,
          projectId,
          title: "Purpose fixture",
          modelSelection,
          runtimeMode: "approval-required",
          interactionMode: "default",
          workspaceStrategy: { type: "root" },
          initialMessage: { text: "First prompt", attachments: [] },
          ...(withPurpose
            ? { purposeIntent: { version: 1, intent: { type: "reference", reference } } }
            : {}),
        });
        const projection = yield* projections.getThreadProjection(threadId);
        assert.deepEqual(
          projection.runs.map((run) => run.purpose),
          [
            withPurpose
              ? {
                  version: 1,
                  scope: { type: "single", reference },
                  provenance: { type: "declared" },
                }
              : {
                  version: 1,
                  scope: { type: "unscoped", reason: "legacy_no_intent" },
                  provenance: { type: "legacy" },
                },
          ],
        );
      }
    }).pipe(Effect.provide(rpc));
  }).pipe(
    Effect.provide(Layer.mergeAll(Layer.fresh(layerConfigSources), layerDefaultServerBrowser)),
  ),
);

it.effect.each([
  ["bot", "web", "agent", "server"],
  ["desktop", "web", "user", "web"],
  ["mobile", "web", "user", "web"],
  ["mobile", "mobile", "user", "mobile"],
] as const)(
  "message.dispatch stamps the %s session sender for %s",
  ([deviceType, surface, actor, source]) =>
    Effect.gen(function* () {
      const { rpc, projectId, modelSelection } = yield* launchFixture(deviceType);
      yield* Effect.gen(function* () {
        const client = yield* RpcTest.makeClient(WsRpcGroup);
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = ThreadId.make("thread:sender");
        yield* client[ORCHESTRATION_V2_WS_METHODS.launchThread]({
          commandId: CommandId.make("command:sender"),
          threadId,
          projectId,
          title: "Sender",
          modelSelection,
          runtimeMode: "approval-required",
          interactionMode: "default",
          workspaceStrategy: { type: "root" },
          initialMessage: { text: "First prompt", attachments: [] },
        });
        const messageId = MessageId.make(`message:dispatch:${deviceType}`);
        yield* client[ORCHESTRATION_V2_WS_METHODS.dispatchCommand]({
          type: "message.dispatch",
          commandId: CommandId.make(`command:dispatch:${deviceType}`),
          threadId,
          messageId,
          text: "Follow up",
          linkedSender: {
            environmentId: EnvironmentId.make("elsewhere"),
            threadId,
            title: "Forged",
          },
          attachments: [],
          createdBy: "user",
          creationSource: surface,
          dispatchMode: { type: "queue_after_active" },
        });
        const message = (yield* projections.getThreadProjection(threadId)).messages.find(
          (item) => item.id === messageId,
        );
        assert.deepEqual([message?.createdBy, message?.creationSource], [actor, source]);
        assert.isUndefined(message?.linkedSender);
      }).pipe(Effect.provide(rpc));
    }).pipe(
      Effect.provide(Layer.mergeAll(Layer.fresh(layerConfigSources), layerDefaultServerBrowser)),
    ),
);
