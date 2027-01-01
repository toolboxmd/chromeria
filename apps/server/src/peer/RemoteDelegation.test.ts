import * as Tracer from "effect/Tracer";
import { layerNoTaskFolders } from "../../testkit/ProviderTurnStartFixtures.ts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { vi } from "vite-plus/test";
import * as DocumentText from "../provider/DocumentText.ts";
import * as ThreadImportService from "../orchestration-v2/ThreadImportService.ts";
import * as ThreadViewers from "../orchestration-v2/ThreadViewers.ts";
import * as LaunchNotices from "../mcp/LaunchNotices.ts";
import * as PeerLinkRequests from "./PeerLinkRequests.ts";
import { subagentResultForRun } from "@t3tools/provider-core/server/subagentProjection";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Schema from "effect/Schema";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  OrchestrationV2RemoteTaskLaunch,
  OrchestrationV2Command,
} from "@t3tools/contracts/orchestrationV2";
import {
  PeerTaskLifecycleRequest,
  type PeerTaskLifecycleResult,
} from "@t3tools/contracts/peerTask";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import * as ProjectCloneTracker from "../project/ProjectCloneTracker.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { layerLaunchCatalog } from "./PeerLinks.testkit.ts";
import { layerLoopbackServerTest } from "../testUtils/loopbackHttpServer.ts";
import * as Settings from "../serverSettings.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { RepositoryIdentity } from "@t3tools/contracts/environment";
import type { ExecutionPurpose } from "@t3tools/contracts/executionPurpose";
import type {
  OrchestrationV2Run,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpThreadSendResult,
  type OrchestratorMcpThreadReadInput,
} from "@t3tools/contracts/orchestratorMcp";
import type { Project } from "@t3tools/contracts/project";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Queue from "effect/Queue";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as HandoffTestkit from "./handoff/ThreadHandoff.testkit.ts";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as RequestReceipts from "../mcp/McpRequestReceipts.ts";
import * as SqlClient from "effect/sql/SqlClient";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";

import * as ServerConfig from "../config.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import { ClaudeProviderCapabilities } from "../orchestration-v2/Adapters/ClaudeAdapter.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import { restartCutView } from "@t3tools/shared/restartCut";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as SourceControlRepositoryService from "../sourceControl/SourceControlRepositoryService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import { git, layerRealGit, pushedCheckouts } from "./DelegatedWorktreeBase.testkit.ts";
import * as PeerForwarding from "./PeerForwarding.ts";
import * as PeerLinks from "./PeerLinks.ts";
import * as PeerMcpClient from "./PeerMcpClient.ts";
import { descriptorOf, layerLinkingEnvironment, linkTo, servePeer } from "./PeerLinks.testkit.ts";
import * as RemoteDelegation from "./RemoteDelegation.ts";

// The laptop's agent delegates a task to the box through a link. The box is
// its real /mcp behind real OAuth, with one thread the test finishes; the
// laptop is its real orchestrator and toolkits. The parent here wakes as it
// would for a local child.

const decodeRemoteTaskLaunch = Schema.decodeUnknownEffect(OrchestrationV2RemoteTaskLaunch);
const decodeCommand = Schema.decodeUnknownEffect(OrchestrationV2Command);

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box", { runScopedThreadWait: true });
/** The box on a version whose thread waits name the thread's latest answer, whoever sent it. */
const olderBox = descriptorOf("environment-box", "Box");
const boxProject = ProjectId.make("project:box");
const instanceId = ProviderInstanceId.make("codex");
const driver = ProviderDriverKind.make("codex");
const modelSelection = { instanceId, model: "gpt-5.4" };

type LaunchedWith = Pick<
  ThreadLaunch.ThreadLaunchInput,
  "modelSelection" | "runtimeMode" | "interactionMode" | "workspaceStrategy"
>;

interface TimelineEntry {
  readonly id: TurnItemId;
  readonly runId: RunId;
  readonly text: string;
  readonly type: "assistant_message" | "error";
}

interface StopRequest {
  readonly requestId: string;
  readonly typed: boolean;
  readonly modeLimit: string | undefined;
}

/** The thread the box launches for the task, which the test finishes. */
interface BoxThread {
  /** Replaces the timeline built from the reply refs below. */
  readonly timeline: Ref.Ref<ReadonlyArray<TimelineEntry> | null>;
  readonly pageSize: Ref.Ref<number>;
  /** Runs once, just before the next read of an older page. */
  readonly beforeNextPage: Ref.Ref<Effect.Effect<void>>;
  readonly successor: Ref.Ref<boolean>;
  readonly launched: Ref.Ref<ThreadId | null>;
  readonly launchIds: Ref.Ref<ReadonlyArray<ThreadId>>;
  readonly holdLaunch: Ref.Ref<boolean>;
  readonly launchAccepted: Deferred.Deferred<void>;
  readonly releaseLaunch: Deferred.Deferred<void>;
  /** The link session that launched it, as the box stamps it. */
  readonly linkOrigin: Ref.Ref<{ readonly sessionId: string; readonly label: string } | null>;
  /** The parent the launch names, so the thread there can link back to it. */
  readonly delegatedFrom: Ref.Ref<ThreadLaunch.ThreadLaunchInput["delegatedFrom"] | null>;
  /** The model and modes it was launched with. */
  readonly launchedWith: Ref.Ref<LaunchedWith | null>;
  /** The first message the thread there was launched with. */
  readonly message: Ref.Ref<string | null>;
  readonly status: Ref.Ref<OrchestrationV2Run["status"]>;
  readonly reply: Ref.Ref<string | null>;
  readonly error: Ref.Ref<string | null>;
  readonly laterError: Ref.Ref<string | null>;
  /** A later run's reply, after the task's own, as a follow-up message would leave. */
  readonly laterReply: Ref.Ref<string | null>;
  /** The model the provider there reported running the task's run. */
  readonly executedModel: Ref.Ref<string | null>;
  /** The run each wait asked for, in order. */
  readonly waitedFor: Ref.Ref<ReadonlyArray<RunId | undefined>>;
  readonly nested: Ref.Ref<boolean>;
  readonly nestedWaiting: Deferred.Deferred<void>;
  readonly nestedSettled: Deferred.Deferred<void>;
  /** Waiting there fails with this, as a thread deleted there does. */
  readonly gone: Ref.Ref<boolean>;
  readonly interrupted: Ref.Ref<number>;
  /** What each interrupt or stop there did, once per command id. */
  readonly stops: Ref.Ref<ReadonlyArray<"interrupt" | "thread.stop" | "delegated-tasks">>;
  /** The launch starts no run, as one recorded before its run was kept. */
  readonly runless: Ref.Ref<boolean>;
  /** Completed on the first interrupt there. */
  readonly interruptedOnce: Deferred.Deferred<void>;
  readonly finished: Deferred.Deferred<void>;
  /** While set, reading the thread there waits: completed once a read starts, released by `releaseRead`. */
  readonly holdRead: Ref.Ref<boolean>;
  readonly readStarted: Deferred.Deferred<void>;
  readonly releaseRead: Deferred.Deferred<void>;
  /** The box answers lifecycle requests that ask for typed outcomes with them. */
  readonly typedOutcomes: Ref.Ref<boolean>;
  readonly stopRequests: Ref.Ref<ReadonlyArray<StopRequest>>;
  /** The box refuses Stops, keeping the thread running. */
  readonly refuseStop: Ref.Ref<"runtime_mode" | "interaction_mode" | "policy" | null>;
  /** While set, a Stop request waits: completed once one arrives, released by `releaseStop`. */
  readonly holdStop: Ref.Ref<boolean>;
  readonly stopStarted: Deferred.Deferred<void>;
  readonly releaseStop: Deferred.Deferred<void>;
  /** The box performs the Stop but its reply never arrives. */
  readonly loseStopReply: Ref.Ref<boolean>;
  /** While set, the box holds its observation reply until `releaseObservation`. */
  readonly holdObservation: Ref.Ref<boolean>;
  readonly releaseObservation: Deferred.Deferred<void>;
  /** The next this many observations answer at once with a newer snapshot and no result. */
  readonly observationUpdates: Ref.Ref<number>;
  readonly observationUpdatesServed: Deferred.Deferred<void>;
}

const makeBoxThread = Effect.gen(function* () {
  return {
    timeline: yield* Ref.make<ReadonlyArray<TimelineEntry> | null>(null),
    pageSize: yield* Ref.make(1),
    beforeNextPage: yield* Ref.make<Effect.Effect<void>>(Effect.void),
    successor: yield* Ref.make(false),
    launched: yield* Ref.make<ThreadId | null>(null),
    launchIds: yield* Ref.make<ReadonlyArray<ThreadId>>([]),
    holdLaunch: yield* Ref.make(false),
    launchAccepted: yield* Deferred.make<void>(),
    releaseLaunch: yield* Deferred.make<void>(),
    linkOrigin: yield* Ref.make<{ readonly sessionId: string; readonly label: string } | null>(
      null,
    ),
    delegatedFrom: yield* Ref.make<ThreadLaunch.ThreadLaunchInput["delegatedFrom"] | null>(null),
    launchedWith: yield* Ref.make<LaunchedWith | null>(null),
    message: yield* Ref.make<string | null>(null),
    status: yield* Ref.make<OrchestrationV2Run["status"]>("running"),
    reply: yield* Ref.make<string | null>("Working…"),
    error: yield* Ref.make<string | null>(null),
    laterError: yield* Ref.make<string | null>(null),
    laterReply: yield* Ref.make<string | null>(null),
    executedModel: yield* Ref.make<string | null>(null),
    waitedFor: yield* Ref.make<ReadonlyArray<RunId | undefined>>([]),
    nested: yield* Ref.make(false),
    nestedWaiting: yield* Deferred.make<void>(),
    nestedSettled: yield* Deferred.make<void>(),
    gone: yield* Ref.make(false),
    interrupted: yield* Ref.make(0),
    stops: yield* Ref.make<ReadonlyArray<"interrupt" | "thread.stop" | "delegated-tasks">>([]),
    runless: yield* Ref.make(false),
    interruptedOnce: yield* Deferred.make<void>(),
    finished: yield* Deferred.make<void>(),
    holdRead: yield* Ref.make(false),
    readStarted: yield* Deferred.make<void>(),
    releaseRead: yield* Deferred.make<void>(),
    typedOutcomes: yield* Ref.make(true),
    stopRequests: yield* Ref.make<ReadonlyArray<StopRequest>>([]),
    refuseStop: yield* Ref.make<"runtime_mode" | "interaction_mode" | "policy" | null>(null),
    holdStop: yield* Ref.make(false),
    stopStarted: yield* Deferred.make<void>(),
    releaseStop: yield* Deferred.make<void>(),
    loseStopReply: yield* Ref.make(false),
    holdObservation: yield* Ref.make(false),
    releaseObservation: yield* Deferred.make<void>(),
    observationUpdates: yield* Ref.make(0),
    observationUpdatesServed: yield* Deferred.make<void>(),
  } satisfies BoxThread;
});

const boxRepository = {
  canonicalKey: "github.com/acme/app",
  locator: {
    source: "git-remote",
    remoteName: "origin",
    remoteUrl: "git@github.com:acme/app.git",
  },
} as const;

/** The box's projects: more than a page, with an archived clone first and this repository's last. */
const boxProjects: ReadonlyArray<Project> = [
  {
    id: ProjectId.make("project:box-archived"),
    title: "old app",
    workspaceRoot: "/srv/old-app",
    repositoryIdentity: boxRepository,
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-10-01T00:00:00.000Z",
    updatedAt: "2026-10-01T00:00:00.000Z",
    archivedAt: "2026-10-01T00:00:00.000Z",
    deletedAt: null,
  },
  ...Array.from({ length: 120 }, (_, index) => ({
    id: ProjectId.make(`project:box-other-${index}`),
    title: `other ${index}`,
    workspaceRoot: `/srv/other-${index}`,
    repositoryIdentity: null,
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-10-01T00:00:00.000Z",
    updatedAt: "2026-10-01T00:00:00.000Z",
    deletedAt: null,
  })),
  {
    id: boxProject,
    title: "app",
    workspaceRoot: "/srv/app",
    repositoryIdentity: boxRepository,
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-10-01T00:00:00.000Z",
    updatedAt: "2026-10-01T00:00:00.000Z",
    deletedAt: null,
  },
];

const serveBox = (
  thread: BoxThread,
  lifecycleSupported: boolean | Ref.Ref<boolean> = true,
  catalog?: Layer.Layer<
    ProviderRegistry.ProviderRegistry | ProviderAdapterRegistry.ProviderAdapterRegistryV2
  >,
  /** The box project's real Git checkout. */
  checkout?: string,
  reviewers?: ReadonlyArray<ModelSelection>,
) => {
  return servePeer(
    box,
    boxToolkitLayer(thread, undefined, lifecycleSupported, catalog, checkout, reviewers),
  ).pipe(
    Effect.tap((peer) =>
      peer.settings.updateSettings({
        prismRoles: {
          worker: {
            lanes: { medium: [modelSelection], hard: [{ instanceId, model: "box-prism" }] },
          },
          reviewer: { models: [modelSelection] },
          roast: { models: [{ instanceId, model: "box-prism" }] },
        },
      }),
    ),
  );
};

const boxRunId = RunId.make("run:box");
const boxLaterRunId = RunId.make("run:box-later");

const boxToolkitLayer = (
  thread: BoxThread,
  actual?: {
    readonly receipts: CommandReceiptStore.CommandReceiptStoreV2["Service"];
    readonly launches: ThreadLaunch.ThreadLaunchService["Service"];
    readonly threads: ThreadManagement.ThreadManagementService["Service"];
    readonly catalogLayer: Layer.Layer<
      ProviderRegistry.ProviderRegistry | ProviderAdapterRegistry.ProviderAdapterRegistryV2
    >;
  },
  lifecycleSupported: boolean | Ref.Ref<boolean> = true,
  catalog?: Layer.Layer<
    ProviderRegistry.ProviderRegistry | ProviderAdapterRegistry.ProviderAdapterRegistryV2
  >,
  checkout?: string,
  /** The box's reviewer Colors, for a Run group sent there. */
  reviewers: ReadonlyArray<ModelSelection> = [modelSelection],
) => {
  const runId = boxRunId;
  const interrupts = new Set<string>();
  const shellOf = (threadId: ThreadId) =>
    Effect.gen(function* () {
      if ((yield* Ref.get(thread.launched)) !== threadId) return null;
      const linkOrigin = yield* Ref.get(thread.linkOrigin);
      return {
        ...liveThreadShell(threadId, { runtimeMode: "full-access" }),
        projectId: boxProject,
        ...(linkOrigin === null ? {} : { linkOrigin }),
      };
    });
  const runOf = (status: OrchestrationV2Run["status"]) =>
    ({
      id: runId,
      threadId: ThreadId.make("thread:box"),
      ordinal: 1,
      status,
      modelSelection,
      activeAttemptId: "attempt:box",
      requestedAt: DateTime.makeUnsafe(0),
      startedAt: DateTime.makeUnsafe(0),
      completedAt: null,
    }) as unknown as OrchestrationV2Run;
  const projectionOf = (threadId: ThreadId) =>
    Effect.gen(function* () {
      const shell = yield* shellOf(threadId);
      const status = yield* Ref.get(thread.status);
      const runless = yield* Ref.get(thread.runless);
      const model = yield* Ref.get(thread.executedModel);
      return shell === null
        ? (null as never)
        : {
            ...idleThreadProjection(shell),
            runs: runless ? [] : [runOf(status)],
            providerTurns: (model === null
              ? []
              : [{ runAttemptId: "attempt:box", ordinal: 1, model }]) as never,
          };
    });
  // One record per command id, as its receipt replays a repeat.
  const recordStop = (commandId: string, kind: "interrupt" | "thread.stop" | "delegated-tasks") =>
    Effect.gen(function* () {
      if (interrupts.has(`${kind}:${commandId}`)) return;
      interrupts.add(`${kind}:${commandId}`);
      yield* Ref.update(thread.stops, (seen) => [...seen, kind]);
      if (kind !== "delegated-tasks") {
        yield* Ref.update(thread.interrupted, (count) => count + 1);
        yield* Deferred.succeed(thread.interruptedOnce, undefined);
      }
    });
  const layerBoxThreads = Layer.mock(ThreadManagement.ThreadManagementService)({
    readRestartCutView: (run, runs) => Effect.succeed(restartCutView(run, runs)),
    readRunRecovery: () => Effect.succeed({ state: "none" as const }),
    getThreadShell: shellOf,
    getProjectThreadRecords: (input) => projectionOf(input.threadId),
    getThreadRecords: (threadId) => projectionOf(threadId),
    getRunCount: (threadId) =>
      projectionOf(threadId).pipe(Effect.map((projection) => projection.runs.length)),
    waitForThread: (input) =>
      Effect.gen(function* () {
        yield* Ref.update(thread.waitedFor, (seen) => [...seen, input.runId]);
        // A thread with no run has nothing to wait for.
        if (yield* Ref.get(thread.runless)) {
          return { threadId: input.threadId, run: null, timedOut: false };
        }
        if (yield* Ref.get(thread.gone)) {
          return yield* new ThreadManagement.ThreadManagementThreadNotFoundError({
            projectId: boxProject,
            threadId: input.threadId,
          });
        }
        const done = yield* Deferred.await(thread.finished).pipe(
          Effect.timeoutOption(input.timeoutMs),
        );
        // Only a waiter that asks waits past the run for the thread's own task.
        if (
          Option.isSome(done) &&
          input.untilDelegatedWorkSettled === true &&
          (yield* Ref.get(thread.nested))
        ) {
          yield* Deferred.succeed(thread.nestedWaiting, undefined);
          const settled = yield* Deferred.await(thread.nestedSettled).pipe(
            Effect.timeoutOption(input.timeoutMs),
          );
          return {
            threadId: input.threadId,
            run: { id: runId, status: yield* Ref.get(thread.status) } as OrchestrationV2Run,
            timedOut: Option.isNone(settled),
            ...(Option.isSome(settled)
              ? { resultRun: { id: boxLaterRunId, status: "completed" } as OrchestrationV2Run }
              : {}),
          };
        }
        // Unpinned, a wait reports the latest run: a later one once there is one.
        const later =
          (yield* Ref.get(thread.successor)) ||
          (input.runId === undefined && (yield* Ref.get(thread.laterReply)) !== null);
        return {
          threadId: input.threadId,
          run: {
            id: later ? boxLaterRunId : runId,
            status: later ? "completed" : yield* Ref.get(thread.status),
          } as OrchestrationV2Run,
          timedOut: Option.isNone(done),
        };
      }),
    getTimelinePage: (threadId, options) =>
      Effect.gen(function* () {
        const { beforePosition } = options;
        if (beforePosition !== undefined && beforePosition < Number.MAX_SAFE_INTEGER) {
          yield* Ref.getAndSet(thread.beforeNextPage, Effect.void).pipe(Effect.flatten);
        }
        if (yield* Ref.get(thread.holdRead)) {
          yield* Deferred.succeed(thread.readStarted, undefined);
          yield* Deferred.await(thread.releaseRead);
        }
        const reply = yield* Ref.get(thread.reply);
        const later = yield* Ref.get(thread.laterReply);
        const error = yield* Ref.get(thread.error);
        const laterError = yield* Ref.get(thread.laterError);
        // One item per page, with errors available only in the activity view.
        const replies = (
          (yield* Ref.get(thread.timeline)) ?? [
            ...(reply === null
              ? []
              : [
                  {
                    id: TurnItemId.make("item:reply"),
                    runId,
                    text: reply,
                    type: "assistant_message",
                  },
                ]),
            ...(error === null
              ? []
              : [{ id: TurnItemId.make("item:error"), runId, text: error, type: "error" }]),
            ...(later === null
              ? []
              : [
                  {
                    id: TurnItemId.make("item:later-reply"),
                    runId: boxLaterRunId,
                    text: later,
                    type: "assistant_message",
                  },
                ]),
            ...(laterError === null
              ? []
              : [
                  {
                    id: TurnItemId.make("item:later-error"),
                    runId: boxLaterRunId,
                    text: laterError,
                    type: "error",
                  },
                ]),
          ]
        )
          // Position 0 is the task's prompt, which the follower reads past.
          .map((entry, index) => ({ ...entry, position: index + 1 }));
        const visible =
          options.itemId === undefined
            ? replies.filter(
                (entry) => options.view === "activity" || entry.type === "assistant_message",
              )
            : replies.filter((entry) => entry.id === options.itemId);
        const pageSize = yield* Ref.get(thread.pageSize);
        const matching =
          beforePosition === undefined
            ? visible
                .filter((entry) => entry.position > (options.afterPosition ?? -1))
                .slice(0, pageSize)
            : visible.filter((entry) => entry.position < beforePosition).slice(-pageSize);
        return {
          items: matching.map(({ id, runId: itemRunId, text, position, type }) => ({
            position,
            visibility: "local" as const,
            sourceThreadId: threadId,
            sourceItemId: id,
            item: {
              id,
              threadId,
              runId: itemRunId,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "completed" as const,
              title: null,
              startedAt: DateTime.makeUnsafe(0),
              completedAt: DateTime.makeUnsafe(0),
              updatedAt: DateTime.makeUnsafe(0),
              ...(type === "error"
                ? { type, failure: { message: text } }
                : {
                    type: "assistant_message" as const,
                    messageId: MessageId.make(`message:${id}`),
                    text,
                    streaming: false,
                  }),
            } as never,
          })),
          totalItems: replies.length + 1,
          hasMore:
            options.itemId === undefined &&
            matching.length > 0 &&
            visible.some((entry) => entry.position > matching.at(-1)!.position),
          hasEarlier:
            beforePosition !== undefined &&
            matching.length > 0 &&
            visible[0]!.position < matching[0]!.position,
        };
      }),
    interruptThread: (input) =>
      recordStop(input.commandId, "interrupt").pipe(
        Effect.as({ type: "interrupt_requested", run: runOf("running") } as never),
      ),
    dispatch: (command) =>
      command.type === "thread.stop"
        ? recordStop(command.commandId, "thread.stop").pipe(
            Effect.as({ sequence: 0, storedEvents: [] } as never),
          )
        : Effect.die(`The box does not expect ${command.type}`),
    stopDelegatedTasks: (input) => recordStop(input.commandId, "delegated-tasks"),
  });
  const layerBoxLaunches = Layer.mock(ThreadLaunch.ThreadLaunchService)({
    replayOrLaunch: (_input, launch) => launch,
    checkWorktreeBase: () => Effect.void,
    launch: (input) =>
      Ref.get(thread.runless).pipe(
        Effect.flatMap((runless) =>
          Ref.set(thread.launched, input.threadId!).pipe(
            Effect.andThen(Ref.set(thread.linkOrigin, input.linkOrigin ?? null)),
            Effect.andThen(Ref.set(thread.delegatedFrom, input.delegatedFrom ?? null)),
            Effect.andThen(Ref.set(thread.message, input.initialMessage?.text ?? null)),
            Effect.andThen(
              Ref.set(thread.launchedWith, {
                modelSelection: input.modelSelection,
                runtimeMode: input.runtimeMode,
                interactionMode: input.interactionMode,
                workspaceStrategy: input.workspaceStrategy,
              }),
            ),
            Effect.andThen(Ref.update(thread.launchIds, (ids) => [...ids, input.threadId!])),
            Effect.andThen(Deferred.succeed(thread.launchAccepted, undefined)),
            Effect.andThen(
              Ref.get(thread.holdLaunch).pipe(
                Effect.flatMap((held) =>
                  held ? Deferred.await(thread.releaseLaunch) : Effect.void,
                ),
              ),
            ),
            Effect.as({
              threadId: input.threadId,
              projection: {
                thread: {
                  id: input.threadId,
                  projectId: input.projectId,
                  title: input.title,
                  modelSelection: input.modelSelection,
                },
                runs:
                  input.initialMessage?.messageId && !runless
                    ? [
                        {
                          id: runId,
                          status: "running",
                          userMessageId: input.initialMessage.messageId,
                        },
                      ]
                    : [],
              },
              resumed: false,
            } as unknown as ThreadLaunch.ThreadLaunchResult),
          ),
        ),
      ),
  });
  const decodeLifecycle = Schema.decodeUnknownEffect(PeerTaskLifecycleRequest);
  const lifecycle = Layer.merge(
    HttpRouter.add(
      "GET",
      "/mcp/peer-control/tasks",
      Effect.gen(function* () {
        const supported =
          typeof lifecycleSupported === "boolean"
            ? lifecycleSupported
            : yield* Ref.get(lifecycleSupported);
        return supported
          ? HttpServerResponse.jsonUnsafe({
              version: 1,
              ...((yield* Ref.get(thread.typedOutcomes)) ? { lifecycleOutcomes: 1 } : {}),
            })
          : HttpServerResponse.empty({ status: 404 });
      }),
    ),
    HttpRouter.add(
      "POST",
      "/mcp/peer-control/tasks",
      Effect.gen(function* () {
        const supported =
          typeof lifecycleSupported === "boolean"
            ? lifecycleSupported
            : yield* Ref.get(lifecycleSupported);
        if (!supported) return HttpServerResponse.empty({ status: 404 });
        const request = yield* HttpServerRequest.HttpServerRequest;
        const input = yield* decodeLifecycle(yield* request.json);
        const { operation } = input;
        if (operation.type === "acknowledge")
          return HttpServerResponse.jsonUnsafe({
            type: "acknowledged",
            through: operation.through,
          });
        if (operation.type === "stop") {
          // An older box ignores the header and never answers with a typed outcome.
          const typed =
            (yield* Ref.get(thread.typedOutcomes)) &&
            request.headers["x-t3-lifecycle-outcomes"] === "1";
          yield* Ref.update(thread.stopRequests, (seen) => [
            ...seen,
            {
              requestId: operation.requestId,
              typed,
              modeLimit: request.headers[McpInvocationContext.MODE_LIMIT_HEADER],
            },
          ]);
          if (yield* Ref.get(thread.holdStop)) {
            yield* Deferred.succeed(thread.stopStarted, undefined);
            yield* Deferred.await(thread.releaseStop);
          }
          const refusal = yield* Ref.get(thread.refuseStop);
          if (refusal !== null)
            return typed
              ? HttpServerResponse.jsonUnsafe({ type: "stop_refused", reason: refusal })
              : HttpServerResponse.empty({ status: 403 });
          if (yield* Ref.get(thread.gone)) return HttpServerResponse.empty({ status: 403 });
          const commandId = CommandId.make(`fixture-stop:${operation.requestId}`);
          if (actual !== undefined) {
            yield* actual.threads.dispatch({
              type: "thread.stop",
              threadId: input.pair.childThreadId,
              commandId,
              ...(operation.reason === undefined ? {} : { reason: operation.reason }),
            });
            yield* actual.threads.stopDelegatedTasks({
              threadId: input.pair.childThreadId,
              commandId,
              reason: operation.reason,
            });
          }
          yield* recordStop(commandId, "thread.stop");
          yield* recordStop(commandId, "delegated-tasks");
          if (yield* Ref.get(thread.loseStopReply))
            return HttpServerResponse.empty({ status: 502 });
          return HttpServerResponse.jsonUnsafe({ type: "stop", commandId });
        }
        if (operation.type === "snapshot") {
          if (operation.wait && operation.after >= 1 && (yield* Ref.get(thread.interrupted)) === 0)
            yield* Deferred.await(thread.interruptedOnce);
          return HttpServerResponse.jsonUnsafe({
            type: "snapshot",
            snapshot: {
              sequence: 1,
              observedAt: "2026-10-17T00:00:00Z",
              title: "Fixture",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: (yield* Ref.get(thread.interrupted)) > 0,
              pendingQuestions: 0,
              requestCount: 0,
              requests: [],
            },
          });
        }
        if (operation.type !== "observe") return HttpServerResponse.empty({ status: 409 });
        yield* Ref.update(thread.waitedFor, (seen) => [...seen, boxRunId]);
        if (yield* Ref.get(thread.gone)) return HttpServerResponse.empty({ status: 403 });
        const updates = yield* Ref.get(thread.observationUpdates);
        if (updates > 0) {
          yield* Ref.set(thread.observationUpdates, updates - 1);
          if (updates === 1) yield* Deferred.succeed(thread.observationUpdatesServed, undefined);
          const sequence = (operation.afterSnapshot ?? 0) + 1;
          return HttpServerResponse.jsonUnsafe({
            type: "observation",
            observation: {
              cursor: operation.after,
              snapshot: {
                sequence,
                observedAt: "2026-10-17T00:00:00Z",
                title: "Fixture",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 0,
                requestCount: 0,
                requests: [],
              },
            },
          });
        }
        let result: PeerTaskLifecycleResult;
        if (actual !== undefined) {
          const before = yield* actual.threads.getThreadEventSequence(input.pair.childThreadId);
          let records = yield* actual.threads.getThreadRecords(input.pair.childThreadId, [
            "runs",
            "messages",
            "turnItems",
            "providerTurns",
          ]);
          let run = records.runs.toSorted((a, b) => a.ordinal - b.ordinal)[0];
          if (run && !["completed", "failed", "cancelled", "interrupted"].includes(run.status)) {
            yield* actual.threads
              .streamStoredEventsFrom({
                threadId: input.pair.childThreadId,
                afterSequence: before,
                eventType: "run.updated",
              })
              .pipe(
                Stream.filter(
                  (stored) =>
                    stored.event.type === "run.updated" &&
                    ["completed", "failed", "cancelled", "interrupted"].includes(
                      stored.event.payload.status,
                    ),
                ),
                Stream.runHead,
              );
            records = yield* actual.threads.getThreadRecords(input.pair.childThreadId, [
              "runs",
              "messages",
              "turnItems",
              "providerTurns",
            ]);
            run = records.runs.toSorted((a, b) => a.ordinal - b.ordinal)[0];
          }
          if (run === undefined) return HttpServerResponse.empty({ status: 403 });
          if (operation.after >= 1) return yield* Effect.never;
          if (yield* Ref.get(thread.holdRead)) {
            yield* Deferred.succeed(thread.readStarted, undefined);
            yield* Deferred.await(thread.releaseRead);
          }
          result = {
            type: "observation",
            observation: {
              cursor: 1,
              snapshot: {
                sequence: 1,
                observedAt: "2026-10-17T00:00:00Z",
                title: "Fixture",
                workState: "result_available",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 0,
                requestCount: 0,
                requests: [],
              },
              result: {
                environmentId: box.environmentId,
                threadId: input.pair.childThreadId,
                runId: run.id,
                eventId: EventId.make(`fixture-terminal:${run.id}`),
                sequence: 1,
                status:
                  run.status === "failed" ||
                  run.status === "cancelled" ||
                  run.status === "interrupted"
                    ? run.status
                    : "completed",
                text: subagentResultForRun(records, run).text,
                truncated: false,
              },
            },
          };
        } else {
          if (!(yield* Ref.get(thread.runless))) {
            if (operation.after < 1)
              yield* Deferred.await(thread.finished).pipe(
                Effect.raceFirst(Deferred.await(thread.interruptedOnce)),
              );
            else yield* Deferred.await(thread.interruptedOnce);
          }
          if (yield* Ref.get(thread.gone)) return HttpServerResponse.empty({ status: 403 });
          if (yield* Ref.get(thread.holdRead)) {
            yield* Deferred.succeed(thread.readStarted, undefined);
            yield* Deferred.await(thread.releaseRead);
          }
          if (yield* Ref.get(thread.holdObservation))
            yield* Deferred.await(thread.releaseObservation);
          const stopped = (yield* Ref.get(thread.interrupted)) > 0;
          if (stopped && operation.after >= 1 && operation.wait) return yield* Effect.never;
          const status = yield* Ref.get(thread.status);
          const cursor = operation.after >= 1 ? operation.after : 1;
          result = {
            type: "observation",
            observation: {
              cursor,
              snapshot: {
                sequence: cursor,
                observedAt: "2026-10-17T00:00:00Z",
                title: "Fixture",
                workState: "result_available",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: stopped,
                pendingQuestions: 0,
                requestCount: 0,
                requests: [],
              },
              ...(operation.after >= 1
                ? {}
                : {
                    result: {
                      environmentId: box.environmentId,
                      threadId: input.pair.childThreadId,
                      runId: (yield* Ref.get(thread.successor)) ? boxLaterRunId : boxRunId,
                      eventId: EventId.make("fixture-original-terminal"),
                      sequence: 1,
                      status: stopped
                        ? "interrupted"
                        : status === "failed" || status === "cancelled" || status === "interrupted"
                          ? status
                          : "completed",
                      text: (yield* Ref.get(thread.successor))
                        ? ((yield* Ref.get(thread.laterReply)) ?? "")
                        : ((yield* Ref.get(thread.reply)) ?? ""),
                      truncated: false,
                    },
                  }),
            },
          };
        }
        return HttpServerResponse.jsonUnsafe(result);
      }),
    ),
  );
  return Layer.mergeAll(
    lifecycle,
    McpHttpServer.layerOrchestratorToolkit.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(PeerLinks.PeerLinks)({}),
          Layer.mergeAll(
            Layer.mock(PeerLinkRequests.PeerLinkRequests)({}),
            Layer.mock(LaunchNotices.LaunchNotices)({}),
            HandoffTestkit.layerUnused,
            Layer.mock(ThreadImportService.ThreadImportService)({}),
            ThreadViewers.layer,
          ),
        ),
      ),
      Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
    ),
    McpHttpServer.layerProjectRegistration.pipe(
      Layer.provide(
        Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({ get: () => Effect.succeed(null) }),
      ),
      Layer.provide(
        Layer.merge(
          HandoffTestkit.layerUnused,
          Layer.mock(ThreadImportService.ThreadImportService)({}),
        ),
      ),
    ),
  ).pipe(
    Layer.provide(
      actual === undefined
        ? Layer.empty
        : Layer.succeed(CommandReceiptStore.CommandReceiptStoreV2, actual.receipts),
    ),
    Layer.provide(DocumentText.layer.pipe(Layer.provide(NodeServices.layer))),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(
      Settings.layerTest({
        prismRoles: {
          worker: {
            lanes: { medium: [modelSelection], hard: [{ instanceId, model: "box-prism" }] },
          },
          reviewer: { models: [...reviewers] },
          roast: { models: [{ instanceId, model: "box-prism" }] },
        },
      }),
    ),
    Layer.provide(
      actual === undefined
        ? layerBoxThreads
        : Layer.succeed(ThreadManagement.ThreadManagementService, actual.threads),
    ),
    Layer.provide(
      actual === undefined
        ? layerBoxLaunches
        : Layer.succeed(ThreadLaunch.ThreadLaunchService, {
            ...actual.launches,
            launch: (input) =>
              actual.launches.launch(input).pipe(
                Effect.tap((result) =>
                  Effect.gen(function* () {
                    yield* Ref.set(thread.launched, result.threadId);
                    yield* Ref.update(thread.launchIds, (ids) => [...ids, result.threadId]);
                    yield* Deferred.succeed(thread.launchAccepted, undefined);
                    if (yield* Ref.get(thread.holdLaunch))
                      yield* Deferred.await(thread.releaseLaunch);
                  }),
                ),
              ),
          }),
    ),
    Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
    Layer.provide(Layer.mock(LaunchNotices.LaunchNotices)({})),
    Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
    Layer.provide(
      Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({ namedProjectsRoot: "/p" }),
    ),
    Layer.provide(
      checkout === undefined ? Layer.mock(GitVcsDriver.GitVcsDriver)({}) : layerRealGit,
    ),
    Layer.provide(Layer.mock(SourceControlRepositoryService.SourceControlRepositoryService)({})),
    Layer.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-remote-delegation-box-" }).pipe(
        Layer.provide(NodeServices.layer),
      ),
    ),
    Layer.provide(actual?.catalogLayer ?? catalog ?? layerLaunchCatalog),

    Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
    Layer.provide(
      Layer.mock(ProjectService.ProjectService)({
        getById: () =>
          Effect.succeedSome({
            defaultModelSelection: modelSelection,
            ...(checkout === undefined ? {} : { title: "app", workspaceRoot: checkout }),
          } as never),
        // More than a page, so finding the project with this repository pages.
        listPage: ({ cursor, limit }) =>
          Effect.succeed({
            projects: boxProjects.slice(cursor, cursor + limit),
            nextCursor: cursor + limit < boxProjects.length ? cursor + limit : null,
          }),
      }),
    ),
    Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
    Layer.provide(Layer.mock(ThreadLaunch.ThreadLaunchService)({})),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
    Layer.provide(NodeServices.layer),
  );
};

const mcpClient = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "remote-delegation", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "remote-delegation", version: "1" },
  },
  getClient: Effect.die("unused"),
});

const adapter = {
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed"),
} as ProviderAdapter.ProviderAdapter["Service"];

/** A Claude instance on the box, under its own id. */
const boxClaude: ServerProvider = {
  instanceId: ProviderInstanceId.make("claude-box"),
  driver: ProviderDriverKind.make("claudeAgent"),
  enabled: true,
  installed: true,
  version: "test",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-09-13T00:00:00.000Z",
  models: [
    { slug: "claude-sonnet-4-6", name: "Claude Sonnet", isCustom: false, capabilities: null },
  ],
  slashCommands: [],
  skills: [],
};

/** The box's usual Codex catalog plus `boxClaude`. */
const layerBoxClaudeCatalog = Layer.unwrap(
  Effect.gen(function* () {
    const usual = yield* layerLaunchCatalog.pipe(Layer.build);
    const providers = Context.get(usual, ProviderRegistry.ProviderRegistry);
    const adapters = Context.get(usual, ProviderAdapterRegistry.ProviderAdapterRegistryV2);
    const claudeAdapter = {
      instanceId: boxClaude.instanceId,
      driver: boxClaude.driver,
      getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
      openSession: () => Effect.die("No provider process needed"),
    } as ProviderAdapter.ProviderAdapter["Service"];
    return Layer.mergeAll(
      Layer.mock(ProviderRegistry.ProviderRegistry)({
        getProviders: providers.getProviders.pipe(Effect.map((listed) => [...listed, boxClaude])),
      }),
      Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
        get: (id) =>
          id === boxClaude.instanceId ? Effect.succeed(claudeAdapter) : adapters.get(id),
        list: () => adapters.list().pipe(Effect.map((listed) => [...listed, boxClaude.instanceId])),
      }),
    );
  }),
);

/** Real destination receipts, launch and thread state; only provider execution is disabled. */
const makeRealBox = Effect.gen(function* () {
  const catalog = yield* layerLaunchCatalog.pipe(Layer.build);
  const providers = yield* Context.get(catalog, ProviderRegistry.ProviderRegistry).getProviders;
  const unavailable = yield* Ref.make<"catalog" | "headroom" | "base" | null>(null);
  const catalogLayer = Layer.mock(ProviderRegistry.ProviderRegistry)({
    getProviders: Ref.get(unavailable).pipe(
      Effect.map((reason) =>
        providers.map((provider) => ({
          ...provider,
          models: reason === "catalog" ? [] : provider.models,
          ...(reason === "headroom"
            ? {
                usageLimits: {
                  checkedAt: "2026-10-14T00:00:00Z",
                  windows: [
                    { id: "weekly", kind: "weekly" as const, label: "Weekly", usedPercent: 100 },
                  ],
                },
              }
            : {}),
        })),
      ),
    ),
  });
  const databaseLayer = SqlitePersistence.layerMemory;
  const runtime = ProviderReplayHarness.layerWithRegistry(
    { name: "remote-delegation-real-box" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { databaseLayer, runEffectWorker: false },
  );
  const dependencies = Layer.mergeAll(
    runtime,
    CommandReceiptStore.layer.pipe(Layer.provide(databaseLayer)),
    IdAllocator.layer,
    WorktreeSetupTracker.layer,
    Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({ get: () => Effect.succeed(null) }),
    Layer.mock(TerminalManager.TerminalManager)({ close: () => Effect.void }),
    Layer.mock(GitWorkflow.GitWorkflowService)({
      hasCommit: ({ refName }) =>
        Ref.get(unavailable).pipe(Effect.map((reason) => refName === "HEAD" || reason !== "base")),
      hasRefNamed: () => Effect.succeed(false),
      currentBranch: () => Effect.succeed(null),
      repositoryRoot: (cwd) => Effect.succeed(cwd),
      resolveWorktreeBaseRemote: () => Effect.succeed(null),
      listLocalBranchNames: () => Effect.succeed([]),
    }),
    Layer.mock(TextGeneration.TextGeneration)({}),
    Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({
      runForThread: () => Effect.succeed({ status: "no-script" as const }),
    }),
    Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
      namedProjectsRoot: "/p",
      folderForThread: () => Effect.succeedNone,
      isScratchProject: () => Effect.succeed(false),
    }),
    Layer.mock(ProjectService.ProjectService)({
      getById: () => Effect.succeedSome(boxProjects.at(-1)!),
    }),
    Settings.layerTest({
      providerInstances: { [instanceId]: { driver, enabled: true } },
    }),
    catalogLayer,
  );
  const services = yield* ThreadLaunch.layer.pipe(
    Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
    Layer.provide(layerNoTaskFolders),
    Layer.provide(
      Layer.mock(CheckpointStore.CheckpointStore)({ isGitRepository: () => Effect.succeed(true) }),
    ),
    Layer.provideMerge(dependencies),
    Layer.build,
  );
  return {
    receipts: Context.get(services, CommandReceiptStore.CommandReceiptStoreV2),
    launches: Context.get(services, ThreadLaunch.ThreadLaunchService),
    threads: Context.get(services, ThreadManagement.ThreadManagementService),
    sink: Context.get(services, EventSink.EventSinkV2),
    catalogLayer: Layer.merge(catalogLayer, ProviderAdapterRegistry.layerFromAdapters([adapter])),
    unavailable,
  };
});

/**
 * The laptop: a real orchestrator (in-memory SQLite) whose parent thread has
 * a live run, the real orchestrator toolkit, and RemoteDelegation. Built in
 * its own scope so a test can tear it down and build it again on the same
 * database, as a restart does.
 */
const makeLaptop = (
  database: Context.Context<SqlClient.SqlClient>,
  offers: SubscriptionRef.SubscriptionRef<
    ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
  >,
  /** The laptop's links from before a restart, which keep their sessions there. */
  kept?: Context.Context<Layer.Success<ReturnType<typeof layerLinkingEnvironment>>>,
  /** Wraps the threads only the remote follower reads, to see what it saw. */
  followerThreads: Layer.Layer<
    ThreadManagement.ThreadManagementService,
    never,
    ThreadManagement.ThreadManagementService
  > = Layer.empty as never,
  requestReceipts = false,
  /** The parent project's real Git checkout. */
  checkout?: string,
) =>
  Effect.gen(function* () {
    const workspaceRoot = checkout ?? "/home/me/app";
    const linking = kept ?? (yield* layerLinkingEnvironment(laptop).pipe(Layer.build));
    const layerDatabase = Layer.succeedContext(database);
    const layerOrchestrator = Layer.mergeAll(
      layerDatabase,
      CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase)),
      ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer), Layer.provide(layerDatabase)),
      ProviderReplayHarness.layerWithRegistry(
        { name: "remote-delegation-laptop" },
        ProviderAdapterRegistry.layerFromAdapters([adapter]),
        {
          databaseLayer: layerDatabase,
          runEffectWorker: false,
          continuationRequests: Layer.succeed(
            ProviderContinuationRequests.ProviderContinuationRequests,
            {
              offer: (request) => SubscriptionRef.update(offers, (seen) => [...seen, request]),
              take: Effect.never,
            },
          ),
        },
      ),
    );
    const layerThreads = ThreadManagement.layer.pipe(Layer.provideMerge(layerOrchestrator));
    const layerHere = McpHttpServer.layerOrchestratorToolkit.pipe(
      // No temporary folder: removing one slows this server's shutdown, which lets an
      // interrupted launch be sent again before its follower stops.
      Layer.provide(
        Layer.succeed(ServerConfig.ServerConfig, {
          attachmentsDir: "/unused-attachments",
        } as ServerConfig.ServerConfig["Service"]),
      ),
      Layer.provide(DocumentText.layer.pipe(Layer.provide(NodeServices.layer))),
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(PeerLinks.PeerLinks)({}),
          Layer.mergeAll(
            Layer.mock(PeerLinkRequests.PeerLinkRequests)({}),
            HandoffTestkit.layerUnused,
            Layer.mock(ThreadImportService.ThreadImportService)({}),
            ThreadViewers.layer,
          ),
        ),
      ),
      Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
      Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
      Layer.provideMerge(
        RemoteDelegation.layer.pipe(
          Layer.provide(followerThreads),
          Layer.provideMerge(
            PeerForwarding.layer.pipe(
              Layer.provide(
                requestReceipts ? Layer.mock(RequestReceipts.McpRequestReceipts)({}) : Layer.empty,
              ),
            ),
          ),
          Layer.provide(checkout === undefined ? Layer.empty : layerRealGit),
          Layer.provide(
            Layer.mock(ProjectService.ProjectService)({
              // A cold enrichment cache: the project itself reports no identity yet.
              getById: () =>
                Effect.succeedSome({
                  workspaceRoot,
                  repositoryIdentity: null,
                } as never),
            }),
          ),
          Layer.provide(
            Layer.mock(RepositoryIdentityResolver.RepositoryIdentityResolver)({
              resolve: (cwd) =>
                Effect.succeed(
                  cwd === workspaceRoot
                    ? ({ canonicalKey: "github.com/acme/app" } as RepositoryIdentity)
                    : null,
                ),
            }),
          ),
        ),
      ),
      // Stop reads the persisted parent on this laptop, including after a restart.
      Layer.provide(PeerMcpClient.layer.pipe(Layer.provide(FetchHttpClient.layer))),
      Layer.provide(Layer.succeedContext(linking)),
      Layer.provide(NodeCrypto.layer),
      Layer.provide(Settings.layerTest()),
      Layer.provideMerge(layerThreads),
      Layer.provide(layerLaunchCatalog),

      Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
      Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
      Layer.provide(Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({})),
      Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
      Layer.provide(Layer.mock(ThreadLaunch.ThreadLaunchService)({})),
      Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
      Layer.provide(Settings.layerTest()),
      Layer.fresh,
    );
    const here = yield* Layer.build(layerHere);
    const server = Context.get(here, McpServer.McpServer);
    return {
      links: Context.get(linking, PeerLinks.PeerLinks),
      orchestrator: Context.get(here, Orchestrator.OrchestratorV2),
      remote: Context.get(here, RemoteDelegation.RemoteDelegation),
      threads: Context.get(here, ThreadManagement.ThreadManagementService),
      projections: Context.get(here, ProjectionStore.ProjectionStoreV2),
      sink: Context.get(here, EventSink.EventSinkV2),
      call: (name: string, args: Record<string, unknown>, scope = parentScope) =>
        Effect.gen(function* () {
          const afterSend = yield* Ref.make(Effect.void);
          const result = yield* server.callTool({ name, arguments: args }).pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, {
              ...scope,
              afterResponseSent: (work) => Ref.set(afterSend, work),
            }),
            Effect.provideService(McpSchema.McpServerClient, mcpClient),
          );
          if (!result.isError) yield* Effect.flatten(Ref.get(afterSend));
          return result;
        }),
    };
  });

const parentThreadId = ThreadId.make("thread:laptop-parent");
const parentRunId = RunId.make("run:laptop-parent");
const parentRootNode = NodeId.make("node:laptop-parent:root");
const parentScope: McpInvocationContext.McpInvocationScope = {
  environmentId: laptop.environmentId,
  requestNamespace: "provider-session:laptop-parent",
  thread: {
    threadId: parentThreadId,
    providerSessionId: "provider-session:laptop-parent",
    providerInstanceId: instanceId,
  },
  client: undefined,
  // `issues` is local-only: a peer at S0 cannot decode it, so it must not leave this server.
  capabilities: new Set(["orchestration", "issues"]),
  issuedAt: 1,
};

const defaultParentPurpose: ExecutionPurpose = {
  version: 1,
  scope: {
    type: "single",
    reference: { host: "github.com", repository: "example/repo", kind: "issue", number: 1 },
  },
  provenance: { type: "declared" },
};

/** The laptop's parent thread, mid-turn when its agent delegates. */
const seedParent = (
  laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>,
  purpose: ExecutionPurpose | undefined = defaultParentPurpose,
  parentModelSelection: ModelSelection = modelSelection,
) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const providerThreadId = ProviderThreadId.make("provider-thread:laptop-parent");
    yield* laptopEnv.orchestrator.dispatch({
      type: "thread.create",
      createdBy: "user",
      creationSource: "web",
      commandId: CommandId.make("command:create:laptop-parent"),
      threadId: parentThreadId,
      projectId: ProjectId.make("project:laptop"),
      title: "Laptop parent",
      modelSelection: parentModelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
    });
    yield* laptopEnv.sink.write({
      commandId: CommandId.make("command:seed:laptop-parent"),
      events: [
        {
          id: EventId.make("event:seed-provider-thread:laptop-parent"),
          type: "provider-thread.updated",
          threadId: parentThreadId,
          driver,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: providerThreadId,
            driver,
            providerInstanceId: instanceId,
            providerSessionId: null,
            appThreadId: parentThreadId,
            ownerNodeId: parentRootNode,
            nativeThreadRef: { driver, nativeId: "native:laptop-parent", strength: "strong" },
            nativeConversationHeadRef: null,
            status: "active",
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make("event:seed-node:laptop-parent"),
          type: "node.updated",
          threadId: parentThreadId,
          runId: parentRunId,
          nodeId: parentRootNode,
          driver,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: parentRootNode,
            threadId: parentThreadId,
            runId: parentRunId,
            parentNodeId: null,
            rootNodeId: parentRootNode,
            kind: "root_turn",
            status: "running",
            countsForRun: true,
            providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt: now,
            completedAt: null,
          },
        },
        {
          id: EventId.make("event:seed-run:laptop-parent"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: parentRunId,
          nodeId: parentRootNode,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: parentRunId,
            threadId: parentThreadId,
            ordinal: 1,
            providerInstanceId: instanceId,
            modelSelection,
            providerThreadId,
            userMessageId: MessageId.make("message:seed-user:laptop-parent"),
            rootNodeId: parentRootNode,
            activeAttemptId: null,
            status: "running",
            requestedAt: now,
            startedAt: now,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
            ...(purpose === undefined ? {} : { purpose }),
          },
        },
      ],
    });
  });

const delegateToBox = (
  laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>,
  route: "target" | "environmentId" = "target",
) =>
  laptopEnv
    .call("delegate_task", {
      task: "Run the full suite on the box.",
      ...(route === "environmentId" ? { environmentId: box.environmentId } : {}),
      target: {
        ...(route === "target" ? { environmentId: box.environmentId } : {}),
        providerInstanceId: instanceId,
        model: "gpt-5.4",
      },
      lane: "hard",
      mode: "async",
      clientRequestId: "suite-on-box",
    })
    .pipe(
      Effect.map((result) => {
        expect(result.isError, JSON.stringify(result.content)).toBe(false);
        return result.structuredContent as {
          taskId: NodeId;
          status: string;
          childThreadId: null;
          remoteChild: { environmentId: string; threadId: ThreadId; label: string };
        };
      }),
    );

it.effect.each([false, true])(
  "delivered remote purpose survives a B chip and validates its origin launch (delayed attach=$0)",
  (delayedAttach) =>
    Effect.scoped(
      Effect.gen(function* () {
        const referenceA = {
          host: "github.com",
          repository: "example/repo",
          kind: "issue",
          number: 11,
        } as const;
        const scopeB = { type: "single", reference: { ...referenceA, number: 12 } } as const;
        const thread = yield* makeBoxThread;
        yield* Ref.set(thread.holdLaunch, delayedAttach);
        const actual = yield* makeRealBox;
        const b = yield* servePeer(box, boxToolkitLayer(thread, actual));
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const a = yield* makeLaptop(database, offers, linking);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a, {
          version: 1,
          scope: { type: "unscoped", reason: "deliberate" },
          provenance: { type: "declared" },
        });
        const launching = yield* a
          .call("delegate_task", {
            task: "Purpose fixture in an isolated peer.",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: instanceId,
              model: "gpt-5.4",
            },
            purposeIntent: { version: 1, intent: { type: "reference", reference: referenceA } },
            mode: "async",
            clientRequestId: "remote-purpose",
          })
          .pipe(Effect.forkScoped);
        yield* Deferred.await(thread.launchAccepted);
        if (delayedAttach) {
          const parent = yield* a.orchestrator.getThreadProjection(parentThreadId);
          const now = yield* DateTime.now;
          yield* a.sink.write({
            events: [
              {
                id: EventId.make("remote-purpose-parent-ended"),
                type: "run.updated",
                threadId: parentThreadId,
                occurredAt: now,
                payload: { ...parent.runs[0]!, status: "completed", completedAt: now },
              },
            ],
          });
          yield* Deferred.succeed(thread.releaseLaunch, undefined);
        }
        const launched = yield* Fiber.join(launching);
        expect(launched.isError, JSON.stringify(launched.content)).toBe(false);
        const childId = (yield* Ref.get(thread.launched))!;
        const child = yield* actual.threads.getThreadProjection(childId);
        const original = child.runs[0]!;
        expect(original.purpose?.scope).toEqual({ type: "single", reference: referenceA });
        const evidence = child.thread.delegatedFrom?.purposeLaunch;
        expect(evidence).toMatchObject({
          environmentId: laptop.environmentId,
          threadId: parentThreadId,
          runId: parentRunId,
        });
        expect(child.thread.lineage.parentThreadId).toBeNull();
        const now = yield* DateTime.now;
        yield* actual.sink.write({
          events: [
            {
              id: EventId.make("remote-purpose-child-stopped"),
              type: "run.updated",
              threadId: childId,
              occurredAt: now,
              payload: { ...original, status: "completed", completedAt: now },
            },
          ],
        });
        yield* actual.threads.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("remote-purpose-chip-b"),
          threadId: childId,
          purposeSelection: { expectedRevision: 1, scope: scopeB },
        });
        if (delayedAttach) {
          // A later live parent run acts through the same authorized origin. The
          // original ended run is retained solely as launch evidence.
          yield* a.orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("remote-purpose-parent-resume"),
            threadId: parentThreadId,
            messageId: MessageId.make("remote-purpose-parent-resume"),
            text: "Continue handling delegated work.",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            dispatchMode: { type: "start_immediately" },
            purposeIntent: { version: 1, intent: { type: "unscoped" } },
          });
        }
        const send = {
          environmentId: box.environmentId,
          threadId: childId,
          message: "Continue the original delegated job.",
          clientRequestId: "remote-purpose-continue",
        };
        const continued = yield* a.call("t3_thread_send", send);
        expect(continued.isError, JSON.stringify(continued.content)).toBe(false);
        const result = continued.structuredContent as { runId: RunId; purpose: unknown };
        expect(result.purpose).toMatchObject({
          scope: { type: "single", reference: referenceA },
          provenance: { type: "remote_launch" },
        });
        const retried = yield* a.call("t3_thread_send", send);
        expect(retried.isError).toBe(false);
        expect(retried.structuredContent).toMatchObject({ runId: result.runId });
        const before = yield* actual.threads.getThreadProjection(childId);
        expect(before.runs).toHaveLength(2);
        expect(before.thread.purposeSelection).toEqual({ revision: 2, scope: scopeB });
        expect(before.runs[1]?.purpose?.scope).toEqual({ type: "single", reference: referenceA });
        const explicit = yield* a.call("t3_thread_send", {
          ...send,
          clientRequestId: "remote-purpose-inherit",
          purposeIntent: { version: 1, intent: { type: "inherit" } },
        });
        expect(explicit.isError, JSON.stringify(explicit.content)).toBe(false);
        expect(explicit.structuredContent).toMatchObject({
          purpose: { scope: { type: "single", reference: referenceA } },
        });
        const beforeTamper = yield* actual.threads.getThreadProjection(childId);
        const peers = Context.get(linking, PeerMcpClient.PeerMcpClient);
        for (const [index, forged] of [
          { ...evidence!, environmentId: box.environmentId },
          { ...evidence!, launchId: "another-launch" },
          { ...evidence!, purpose: { ...evidence!.purpose, scope: scopeB } },
        ].entries()) {
          const error = yield* peers
            .call({
              environmentId: box.environmentId,
              tool: "t3_thread_send",
              success: OrchestratorMcpThreadSendResult,
              arguments: {
                threadId: childId,
                message: "Forged continuation",
                clientRequestId: `forged-${index}`,
                delegatedContinuation: forged,
              },
              limits: { runtimeMode: "full-access", interactionMode: "default" },
            })
            .pipe(Effect.flip);
          expect(error.code).toBe("invalid_request");
        }
        const forgedAtOrigin = yield* a.call("t3_thread_send", {
          ...send,
          clientRequestId: "forged-at-origin",
          delegatedContinuation: evidence,
        });
        expect(forgedAtOrigin.isError).toBe(true);
        const after = yield* actual.threads.getThreadProjection(childId);
        expect(after.runs).toEqual(beforeTamper.runs);
        expect(after.messages).toEqual(beforeTamper.messages);
        if (!delayedAttach) {
          const { purposeLaunch: _purposeLaunch, ...legacyOrigin } = after.thread.delegatedFrom!;
          yield* actual.sink.write({
            events: [
              {
                id: EventId.make("remote-purpose-legacy-launch"),
                type: "thread.metadata-updated",
                threadId: childId,
                occurredAt: now,
                payload: { ...after.thread, delegatedFrom: legacyOrigin },
              },
            ],
          });
          const missing = yield* a.call("t3_thread_send", {
            ...send,
            clientRequestId: "legacy-launch-has-no-purpose-proof",
          });
          expect(missing.isError).toBe(true);
          expect(JSON.stringify(missing.content)).toContain("remote purpose launch");
          expect((yield* actual.threads.getThreadProjection(childId)).runs).toEqual(after.runs);
        }
      }),
    ).pipe(Effect.provide(Layer.merge(layerLoopbackServerTest, NodeCrypto.layer))),
);

it.effect.each([
  { launchIntent: "omitted", parent: "unscoped" },
  { launchIntent: "inherit", parent: "unscoped" },
  { launchIntent: "omitted", parent: "task-scoped" },
] as const)(
  "a remote child of a $parent parent launched with $launchIntent intent starts and continues",
  ({ launchIntent, parent }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const actual = yield* makeRealBox;
        const b = yield* servePeer(box, boxToolkitLayer(thread, actual));
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const a = yield* makeLaptop(database, offers, linking);
        yield* linkTo(a.links, b, "full-access");
        const parentScope =
          parent === "unscoped"
            ? ({ type: "unscoped", reason: "deliberate" } as const)
            : ({
                type: "single",
                reference: {
                  host: "github.com",
                  repository: "example/repo",
                  kind: "issue",
                  number: 11,
                },
              } as const);
        yield* seedParent(a, { version: 1, scope: parentScope, provenance: { type: "declared" } });
        if (parent === "unscoped") {
          const refusedWorker = yield* a.call("delegate_task", {
            task: "Unscoped worker should be refused.",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: instanceId,
              model: "gpt-5.4",
            },
            ...(launchIntent === "inherit"
              ? { purposeIntent: { version: 1, intent: { type: "inherit" } } }
              : {}),
            mode: "async",
            clientRequestId: `remote-worker-refused-${launchIntent}`,
          });
          expect(refusedWorker.isError).toBe(true);
          expect(JSON.stringify(refusedWorker.content)).toContain("purposeIntent");
          expect(yield* Ref.get(thread.launched)).toBeNull();
        }
        const launched = yield* a.call("delegate_task", {
          task: "Unscoped purpose fixture in an isolated peer.",
          ...(parent === "unscoped" ? { prismRole: "researcher" } : {}),
          target: {
            environmentId: box.environmentId,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          ...(launchIntent === "inherit"
            ? { purposeIntent: { version: 1, intent: { type: "inherit" } } }
            : {}),
          mode: "async",
          clientRequestId: `remote-${parent}-${launchIntent}`,
        });
        expect(launched.isError, JSON.stringify(launched.content)).toBe(false);
        const childId = (yield* Ref.get(thread.launched))!;
        const child = yield* actual.threads.getThreadProjection(childId);
        const original = child.runs[0]!;
        const expectedScope =
          parent === "unscoped" && launchIntent === "omitted"
            ? ({ type: "unscoped", reason: "unknown_cause" } as const)
            : parentScope;
        expect(original.purpose?.scope).toEqual(expectedScope);
        expect(child.thread.delegatedFrom?.purposeLaunch?.purpose).toEqual({
          version: 1,
          scope: expectedScope,
          provenance: { type: "parent_run", threadId: parentThreadId, runId: parentRunId },
        });
        const now = yield* DateTime.now;
        yield* actual.sink.write({
          events: [
            {
              id: EventId.make(`remote-${parent}-${launchIntent}-stopped`),
              type: "run.updated",
              threadId: childId,
              occurredAt: now,
              payload: { ...original, status: "completed", completedAt: now },
            },
          ],
        });
        const continued = yield* a.call("t3_thread_send", {
          environmentId: box.environmentId,
          threadId: childId,
          message: "Continue the delegated job.",
          clientRequestId: `remote-${parent}-${launchIntent}-continue`,
        });
        expect(continued.isError, JSON.stringify(continued.content)).toBe(false);
        expect(
          (continued.structuredContent as { purpose: { scope: unknown } }).purpose.scope,
        ).toEqual(expectedScope);
        expect((yield* actual.threads.getThreadProjection(childId)).runs).toHaveLength(2);
      }),
    ).pipe(Effect.provide(Layer.merge(layerLoopbackServerTest, NodeCrypto.layer))),
);

// Fork: a remote follow-up continues the thread there and records no new task here.
it.effect("a follow-up sent there after the parent's own run ended continues that thread", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const actual = yield* makeRealBox;
      const b = yield* servePeer(box, boxToolkitLayer(thread, actual));
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      const a = yield* makeLaptop(database, offers, linking);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a, {
        version: 1,
        scope: { type: "unscoped", reason: "deliberate" },
        provenance: { type: "declared" },
      });
      // The task's result stays undelivered here, so its pending work keeps the parent's agent live.
      yield* Ref.set(thread.holdRead, true);
      const launched = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        prismRole: "researcher",
        target: {
          environmentId: box.environmentId,
          providerInstanceId: instanceId,
          model: "gpt-5.4",
        },
        purposeIntent: { version: 1, intent: { type: "inherit" } },
        mode: "async",
        clientRequestId: "remote-followup-after-parent-ended",
      });
      expect(launched.isError, JSON.stringify(launched.content)).toBe(false);
      const childId = (yield* Ref.get(thread.launched))!;
      const original = (yield* actual.threads.getThreadProjection(childId)).runs[0]!;
      const now = yield* DateTime.now;
      yield* actual.sink.write({
        events: [
          {
            id: EventId.make("remote-followup-after-parent-ended:child-done"),
            type: "run.updated",
            threadId: childId,
            occurredAt: now,
            payload: { ...original, status: "completed", completedAt: now },
          },
        ],
      });
      // The parent's own turn ends; nothing resumes it before the follow-up.
      const parent = yield* a.orchestrator.getThreadProjection(parentThreadId);
      yield* a.sink.write({
        events: [
          {
            id: EventId.make("remote-followup-after-parent-ended:parent-done"),
            type: "run.updated",
            threadId: parentThreadId,
            occurredAt: now,
            payload: { ...parent.runs[0]!, status: "completed", completedAt: now },
          },
        ],
      });
      const tasksBefore = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
      expect(tasksBefore).toHaveLength(1);

      const sent = yield* a.call("t3_thread_send", {
        environmentId: box.environmentId,
        threadId: childId,
        message: "Now run the slow suite too.",
        clientRequestId: "remote-followup-after-parent-ended:send",
      });
      expect(sent.isError, JSON.stringify(sent.content)).toBe(false);
      expect(sent.structuredContent).not.toHaveProperty("taskId");
      const there = yield* actual.threads.getThreadProjection(childId);
      expect(there.runs).toHaveLength(2);
      expect(there.messages.some((message) => message.text === "Now run the slow suite too.")).toBe(
        true,
      );
      const tasksAfter = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
      expect(tasksAfter.map((task) => task.id)).toEqual(tasksBefore.map((task) => task.id));
      yield* Deferred.succeed(thread.releaseRead, undefined);
    }),
  ).pipe(Effect.provide(Layer.merge(layerLoopbackServerTest, NodeCrypto.layer))),
);

/** Waits until the task here has the result its thread there ended with. */
const taskResult = (laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>, taskId: NodeId) =>
  laptopEnv.orchestrator
    .streamStoredEventsFrom({
      threadId: parentThreadId,
      afterSequence: 0,
      eventType: "subagent.updated",
    })
    .pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "subagent.updated" &&
          stored.event.payload.id === taskId &&
          stored.event.payload.result !== null,
      ),
      Stream.runHead,
      Effect.map((stored) =>
        Option.isSome(stored) && stored.value.event.type === "subagent.updated"
          ? stored.value.event.payload
          : undefined,
      ),
    );

const remoteState = (
  a: Effect.Success<ReturnType<typeof makeLaptop>>,
  taskId: NodeId,
  predicate: (task: OrchestrationV2Subagent) => boolean,
) =>
  a.orchestrator
    .streamStoredEventsFrom({
      threadId: parentThreadId,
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
      Effect.map((stored) =>
        stored.event.type === "subagent.updated" ? stored.event.payload : undefined,
      ),
    );

/**
 * The parent's wakes for `taskId`: distinct committed delivery message ids that still carry it,
 * whether a parent run's cohort holds the delivery or its wake message exists, leaving out a
 * queued wake withdrawn before it started.
 */
const committedWakes = (a: Effect.Success<ReturnType<typeof makeLaptop>>, taskId: NodeId) =>
  a.orchestrator.getThreadProjection(parentThreadId).pipe(
    Effect.map(
      (parent) =>
        new Set([
          ...parent.runs.flatMap((run) =>
            run.delegatedCompletion?.delivery?.taskIds.includes(taskId) === true
              ? [run.delegatedCompletion.delivery.messageId]
              : [],
          ),
          ...parent.messages
            .filter((message) => {
              if (message.delegatedCompletion?.taskIds.includes(taskId) !== true) return false;
              const run = parent.runs.find((candidate) => candidate.id === message.runId);
              return !(run?.status === "cancelled" && run.startedAt === null);
            })
            .map((message) => message.id),
        ]).size,
    ),
  );

// The parent's selection never travels: Prism there picks the task's model and options, so
// neither link carries the parent's agent mode, which only a full-access caller may pick.
it.effect.each([
  { access: "auto-accept-edits", keepsMode: false },
  { access: "full-access", keepsMode: false },
] as const)(
  "a task inheriting over a $access link carries the parent's agent mode: $keepsMode",
  ({ access, keepsMode }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, access);
        const effort = { id: "reasoningEffort", value: "high" };
        const mode = { id: "_t3/session-mode", value: "yolo" };
        yield* seedParent(a, undefined, { ...modelSelection, options: [effort, mode] });

        const result = yield* a.call("delegate_task", {
          task: "Run the suite on the box.",
          target: { environmentId: box.environmentId },
          mode: "async",
        });
        expect(result.isError, JSON.stringify(result.content)).toBe(false);
        const launched = (yield* Ref.get(thread.launchedWith))?.modelSelection.options ?? [];
        expect(launched.some((option) => option.id === mode.id)).toBe(keepsMode);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("options named without a model are refused, never dropped", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const options = [{ id: "serviceTier", value: "priority" }];
      const delegate = (clientRequestId: string, target: object = {}) =>
        a.call("delegate_task", {
          task: "Run the suite on the box.",
          target: { environmentId: box.environmentId, ...target },
          mode: "async",
          clientRequestId,
        });
      const tasks = a.threads
        .getThreadRecords(parentThreadId, ["subagents"])
        .pipe(Effect.map(({ subagents }) => subagents));

      for (const [name, refused] of [
        ["options", options],
        ["cleared", []],
      ] as const) {
        const result = yield* delegate(name, { options: refused });
        expect(result.isError, name).toBe(true);
        expect(JSON.stringify(result.content), name).toContain("Pass target.model");
      }
      const commandId = CommandId.make("command:options-group");
      const group = yield* a.remote
        .delegateGroup(
          parentScope as McpInvocationContext.McpThreadInvocationScope,
          {
            task: "Review the plan.",
            prismRole: "reviewer",
            target: { environmentId: box.environmentId, projectId: boxProject, options },
          },
          {
            commandId,
            groupId: NodeId.make(`run-group:${commandId}`),
            key: "options-group",
            role: "reviewer",
            run: 2,
          },
        )
        .pipe(Effect.flip);
      expect(group.message).toContain("omit target.options");
      expect(yield* tasks).toEqual([]);
      expect(yield* Ref.get(thread.launchIds)).toEqual([]);

      // Neither named: Prism there picks, and a retry replays even with options added.
      const accepted = yield* delegate("neither");
      expect(accepted.isError, JSON.stringify(accepted.content)).toBe(false);
      const replayed = yield* delegate("neither", { options });
      expect(replayed.isError, JSON.stringify(replayed.content)).toBe(false);
      expect(yield* tasks).toHaveLength(1);
      expect(yield* Ref.get(thread.launchIds)).toHaveLength(1);

      const named = yield* delegate("named", { model: "gpt-5.4", options });
      expect(named.isError, JSON.stringify(named.content)).toBe(false);
      expect((yield* Ref.get(thread.launchedWith))?.modelSelection.options).toEqual(options);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a task naming another driver there runs on it with the options saved there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread, true, layerBoxClaudeCatalog);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const saved = {
        instanceId: boxClaude.instanceId,
        model: "claude-sonnet-4-6",
        options: [{ id: "effort", value: "high" }],
      };
      // The box project sets its own default model, so the saved options come from the fallback.
      yield* b.settings.updateSettings({ fallbackModelSelection: saved });

      const result = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: {
          environmentId: box.environmentId,
          driverKind: "claudeAgent",
          model: "claude-sonnet-4-6",
        },
        mode: "async",
      });
      expect(result.isError, JSON.stringify(result.content)).toBe(false);
      expect((yield* Ref.get(thread.launchedWith))?.modelSelection).toEqual(saved);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a task naming an instance there with another driver is refused before launch", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread, true, layerBoxClaudeCatalog);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: {
          environmentId: box.environmentId,
          providerInstanceId: boxClaude.instanceId,
          driverKind: "codex",
          model: "gpt-5.4",
        },
        mode: "async",
      });
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result.content)).toContain(
        `Provider instance ${boxClaude.instanceId} there uses driver claudeAgent, not codex.`,
      );
      expect(yield* Ref.get(thread.launchedWith)).toBeNull();
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(0);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(["target", "environmentId"] as const)(
  "$0 delegation keeps the source parent's record and completion wake",
  (route) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);

        const conflict = yield* a.call("delegate_task", {
          task: "Conflicting destination",
          environmentId: box.environmentId,
          target: { environmentId: laptop.environmentId },
          mode: "async",
        });
        expect(conflict.isError).toBe(true);
        expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(
          0,
        );
        expect(yield* Ref.get(thread.launchIds)).toEqual([]);
        const delegated = yield* delegateToBox(a, route);
        expect(delegated).toMatchObject({
          status: "running",
          childThreadId: null,
          remoteChild: { environmentId: box.environmentId, label: "Box" },
        });
        const dispatch = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
        expect(dispatch.remoteChild?.launch?.capabilities).toEqual(["orchestration"]);
        expect(dispatch).toMatchObject({
          prismRole: "worker",
          lane: "hard",
          requestedLane: "hard",
          requestedModel: "gpt-5.4",
          parentRunId,
        });
        expect((yield* Ref.get(thread.launchedWith))?.modelSelection).toEqual(modelSelection);
        expect((yield* Ref.get(thread.launchedWith))?.workspaceStrategy).toEqual({ type: "root" });
        // The box launched it in the project with the same repository.
        expect(yield* Ref.get(thread.launched)).toBe(delegated.remoteChild.threadId);
        // ...naming the parent here, so the thread there links back to it.
        expect(yield* Ref.get(thread.delegatedFrom)).toEqual({
          environmentId: laptop.environmentId,
          threadId: parentThreadId,
          title: "Laptop parent",
          purposeLaunch: {
            environmentId: laptop.environmentId,
            threadId: parentThreadId,
            runId: parentRunId,
            launchId: expect.any(String),
            purpose: {
              version: 1,
              scope: defaultParentPurpose.scope,
              provenance: { type: "parent_run", threadId: parentThreadId, runId: parentRunId },
            },
          },
        });
        // A retry with the same key launches nothing new and records nothing new.
        const retried = yield* delegateToBox(a);
        expect(retried.taskId).toBe(delegated.taskId);
        expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(
          1,
        );

        // Its provider there has not started the turn yet.
        yield* Ref.set(thread.status, "starting");
        const starting = yield* a.call("task_status", { taskId: delegated.taskId });
        expect(starting.structuredContent).toMatchObject({
          status: "starting",
          workState: "working",
        });
        yield* Ref.set(thread.status, "running");

        const historyReads: Array<string> = [];
        const historyTracer = Tracer.make({
          span(options) {
            const span = new Tracer.NativeSpan(options);
            const end = span.end.bind(span);
            span.end = (endTime, exit) => {
              end(endTime, exit);
              const query = span.attributes.get("db.query.text");
              if (
                typeof query === "string" &&
                /\bSELECT\s+payload_json\s+FROM orchestration_v2_projection_(?:runs|context_transfers)\b/i.test(
                  query,
                )
              ) {
                historyReads.push(query);
              }
            };
            return span;
          },
        });
        const running = yield* a
          .call("task_status", { taskId: delegated.taskId })
          .pipe(Effect.withTracer(historyTracer));
        expect(running.structuredContent).toMatchObject({
          taskId: delegated.taskId,
          childThreadId: null,
          remoteChild: delegated.remoteChild,
          status: "running",
          workState: "working",
          summary: null,
          hasPendingQuestion: false,
          pendingApproval: null,
        });
        // A running task there needs its local row, not the parent's run or transfer history.
        expect(historyReads).toEqual([]);

        yield* Ref.set(thread.reply, "All 412 tests pass on the box.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        const task = yield* taskResult(a, delegated.taskId);
        expect(task).toMatchObject({
          status: "completed",
          result: "All 412 tests pass on the box.",
        });
        // The parent's live run claims the result, as for a child here.
        const parentRun = (yield* a.orchestrator.getThreadProjection(parentThreadId)).runs.find(
          (run) => run.id === parentRunId,
        );
        expect(parentRun?.delegatedCompletion?.delivery?.taskIds).toEqual([delegated.taskId]);
        // The wake is offered after the result commits, so the result can be seen first.
        const offered = yield* SubscriptionRef.changes(offers).pipe(
          Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
          Stream.runHead,
        );
        expect(Option.isSome(offered)).toBe(true);

        const messageReads: Array<string> = [];
        const tracer = Tracer.make({
          span(options) {
            const span = new Tracer.NativeSpan(options);
            const end = span.end.bind(span);
            span.end = (endTime, exit) => {
              end(endTime, exit);
              const query = span.attributes.get("db.query.text");
              if (
                typeof query === "string" &&
                /SELECT[\s\S]*FROM orchestration_v2_projection_messages/i.test(query)
              ) {
                messageReads.push(query);
              }
            };
            return span;
          },
        });
        const status = yield* a
          .call("task_status", { taskId: delegated.taskId })
          .pipe(Effect.withTracer(tracer));
        expect(status.structuredContent).toMatchObject({
          status: "completed",
          summary: "All 412 tests pass on the box.",
        });
        // Delivery validation and observer selection must read only the named messages.
        expect(messageReads.some((query) => /\bmessage_id\s+IN\b/i.test(query))).toBe(true);
        expect(
          messageReads.filter((query) => !/\bmessage_id\s*(?:IN\b|=)/i.test(query)),
          JSON.stringify(messageReads),
        ).toHaveLength(0);
        const acknowledged = yield* a.projections.getThreadRecords(parentThreadId, ["subagents"], {
          subagentIds: [delegated.taskId],
        });
        expect(acknowledged.subagents[0]?.completionDelivery).toEqual({
          state: "acknowledged",
          observedByRunId: parentRunId,
        });
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(["no active parent run"] as const)(
  "preserves remote observation guards with %s",
  (observer) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);

        yield* Ref.set(thread.reply, "Remote result remains available.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        yield* taskResult(a, delegated.taskId);
        yield* SubscriptionRef.changes(offers).pipe(
          Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
          Stream.runHead,
        );

        const parent = yield* a.projections.getThreadRecords(
          parentThreadId,
          ["runs", "subagents"],
          {
            subagentIds: [delegated.taskId],
          },
        );
        expect(parent.subagents[0]?.completionDelivery?.state).not.toBe("acknowledged");
        const parentRun = parent.runs.find((run) => run.id === parentRunId);
        if (parentRun === undefined) return yield* Effect.die("The parent run was not seeded.");
        const now = yield* DateTime.now;
        const otherInstanceId = ProviderInstanceId.make("codex-other");
        const observingRun: OrchestrationV2Run =
          observer === "no active parent run"
            ? { ...parentRun, status: "completed", completedAt: now }
            : {
                id: RunId.make("run:laptop-other-provider"),
                threadId: parentThreadId,
                ordinal: parentRun.ordinal + 1,
                providerInstanceId: otherInstanceId,
                modelSelection: { instanceId: otherInstanceId, model: "gpt-5.4" },
                providerThreadId: null,
                userMessageId: MessageId.make("message:laptop-other-provider"),
                rootNodeId: null,
                activeAttemptId: null,
                status: "preparing",
                requestedAt: now,
                startedAt: null,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              };
        yield* a.sink.write({
          commandId: CommandId.make("command:change-remote-result-observer"),
          events: [
            {
              id: EventId.make("event:change-remote-result-observer"),
              type: "run.updated",
              threadId: parentThreadId,
              runId: observingRun.id,
              providerInstanceId: observingRun.providerInstanceId,
              occurredAt: now,
              payload: observingRun,
            },
          ],
        });

        const status = yield* a.call("task_status", { taskId: delegated.taskId });
        if (observer === "no active parent run") {
          expect(status.isError).toBe(true);
          expect(status.content).toEqual([
            {
              type: "text",
              text: JSON.stringify({
                _tag: "OrchestratorMcpFailure",
                code: "parent_not_active",
                message: "The calling provider no longer owns an active thread run.",
              }),
            },
          ]);
          const unacknowledged = yield* a.projections.getThreadRecords(
            parentThreadId,
            ["subagents"],
            { subagentIds: [delegated.taskId] },
          );
          expect(unacknowledged.subagents[0]?.result).toBe("Remote result remains available.");
          expect(unacknowledged.subagents[0]?.completionDelivery?.state).not.toBe("acknowledged");
          return;
        }
        expect(status.isError, JSON.stringify(status.content)).not.toBe(true);
        expect(status.structuredContent).toMatchObject({
          status: "completed",
          summary: "Remote result remains available.",
        });
        const acknowledged = yield* a.projections.getThreadRecords(parentThreadId, ["subagents"], {
          subagentIds: [delegated.taskId],
        });
        expect(acknowledged.subagents[0]?.completionDelivery).toEqual({
          state: "acknowledged",
          observedByRunId: parentRunId,
        });
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(["target", "environmentId"] as const)(
  "$0 destination uses target Prism and refuses a broader mode than the link",
  (route) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        // The parent runs with full access; the link allows less.
        yield* linkTo(a.links, b, "auto-accept-edits");
        yield* seedParent(a);

        const result = yield* a.call("delegate_task", {
          task: "Run the suite on the box.",
          ...(route === "target"
            ? { target: { environmentId: box.environmentId } }
            : { environmentId: box.environmentId }),
          lane: "hard",
        });
        expect(result.isError, JSON.stringify(result.content)).toBe(false);
        // The destination kit picks a different model; the link caps the modes.
        expect(yield* Ref.get(thread.launchedWith)).toMatchObject({
          modelSelection: { instanceId, model: "box-prism" },
          runtimeMode: "auto-accept-edits",
          interactionMode: "default",
        });

        // Asking for more than the link allows is still refused there.
        const broader = yield* a.call("delegate_task", {
          task: "Run the suite on the box.",
          ...(route === "target"
            ? { target: { environmentId: box.environmentId } }
            : { environmentId: box.environmentId }),
          runtimeMode: "full-access",
          clientRequestId: "broader",
        });
        expect(broader.isError).toBe(true);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("follows an open task again after the laptop restarts", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      // The laptop before the restart delegates, then goes away.
      const delegated = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers, linking);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          return yield* delegateToBox(before);
        }),
      );
      // The task finishes on the box while the laptop is down.
      yield* Ref.set(thread.reply, "Finished while you were away.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);

      const after = yield* makeLaptop(database, offers, linking);
      // Restore the same authenticated link generation, never a replacement.
      yield* after.remote.start();
      const task = yield* taskResult(after, delegated.taskId);
      expect(task).toMatchObject({ status: "completed", result: "Finished while you were away." });
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a reopened parent follows its remote task again", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      const delegated = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers, linking);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          const delegated = yield* delegateToBox(before);
          yield* before.orchestrator.dispatch({
            type: "thread.archive",
            commandId: CommandId.make("command:archive:laptop-parent"),
            threadId: parentThreadId,
          });
          return delegated;
        }),
      );

      // The follower reads the parent's records right after its event sequence.
      const sawArchived = yield* Deferred.make<void>();
      const reads: Array<ReadonlyArray<NodeId> | undefined> = [];
      let checking = false;
      const followerThreads = Layer.effect(
        ThreadManagement.ThreadManagementService,
        Effect.gen(function* () {
          const threads = yield* ThreadManagement.ThreadManagementService;
          return ThreadManagement.ThreadManagementService.of({
            ...threads,
            getThreadEventSequence: (threadId) =>
              Effect.sync(() => {
                checking = true;
              }).pipe(Effect.andThen(threads.getThreadEventSequence(threadId))),
            getThreadRecords: ((threadId, include, filter) =>
              threads.getThreadRecords(threadId, include, filter).pipe(
                Effect.tap((records) => {
                  if (threadId === parentThreadId && include.some((field) => field === "subagents"))
                    reads.push(filter?.subagentIds);
                  const checked = checking;
                  checking = false;
                  return checked && records.thread.archivedAt !== null
                    ? Deferred.succeed(sawArchived, undefined)
                    : Effect.void;
                }),
              )) as typeof threads.getThreadRecords,
          });
        }),
      );
      const after = yield* makeLaptop(database, offers, linking, followerThreads);
      yield* after.remote.start();
      // Archived, the follower stops observing the box.
      yield* Deferred.await(sawArchived);
      // One recovery batch and one event-sequenced read. An attached child needs no launch replay.
      expect(reads).toEqual([[delegated.taskId], [delegated.taskId]]);
      yield* after.orchestrator.dispatch({
        type: "thread.unarchive",
        commandId: CommandId.make("command:unarchive:laptop-parent"),
        threadId: parentThreadId,
      });

      yield* Ref.set(thread.reply, "Finished after the parent reopened.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const task = yield* taskResult(after, delegated.taskId);
      expect(task).toMatchObject({
        status: "completed",
        result: "Finished after the parent reopened.",
      });
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "recovers an accepted launch after restart without its response or an active parent run",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        yield* Ref.set(thread.holdLaunch, true);
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const pending = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            yield* delegateToBox(before).pipe(Effect.forkScoped);
            yield* Deferred.await(thread.launchAccepted);
            const projection = yield* before.orchestrator.getThreadProjection(parentThreadId);
            // B accepted, but its response has not reached A. A must already own the task.
            expect(projection.subagents).toHaveLength(1);
            const task = projection.subagents[0]!;
            expect(task.remoteChild?.threadId).toBeUndefined();
            const run = projection.runs.find((candidate) => candidate.id === parentRunId)!;
            const now = yield* DateTime.now;
            yield* before.sink.write({
              commandId: CommandId.make("command:restart-during-launch"),
              events: [
                {
                  id: EventId.make("event:restart-during-launch"),
                  type: "run.updated",
                  threadId: parentThreadId,
                  runId: parentRunId,
                  nodeId: parentRootNode,
                  driver,
                  providerInstanceId: instanceId,
                  occurredAt: now,
                  payload: { ...run, status: "interrupted", completedAt: now },
                },
              ],
            });
            return task;
          }),
        );
        const acceptedThreadId = yield* Ref.get(thread.launched);
        yield* Ref.set(thread.holdLaunch, false);
        yield* Deferred.succeed(thread.releaseLaunch, undefined);
        yield* Ref.set(thread.reply, "Recovered the original launch.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);

        const after = yield* makeLaptop(database, offers, linking);
        yield* after.remote.start();
        const task = yield* taskResult(after, pending.id);
        expect(task).toMatchObject({
          id: pending.id,
          status: "completed",
          result: "Recovered the original launch.",
          remoteChild: { threadId: acceptedThreadId, runId: boxRunId },
        });
        expect(new Set(yield* Ref.get(thread.launchIds)).size).toBe(1);
        yield* SubscriptionRef.changes(offers).pipe(
          Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
          Stream.runHead,
        );
        expect(
          (yield* after.orchestrator.getThreadProjection(parentThreadId)).subagents,
        ).toHaveLength(1);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(
  (["catalog", "headroom"] as const).flatMap((unavailable) =>
    ([false, true] as const).map((cancel) => ({ unavailable, cancel })),
  ),
)(
  "replays real destination receipts after lost response with $unavailable unavailable (cancel=$cancel)",
  ({ unavailable, cancel }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        yield* Ref.set(thread.holdLaunch, true);
        const actual = yield* makeRealBox;
        const b = yield* servePeer(box, boxToolkitLayer(thread, actual));
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const pending = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            yield* before
              .call("delegate_task", {
                task: "Recover the accepted child.",
                target: { environmentId: box.environmentId },
                mode: "async",
                clientRequestId: "real-receipt-replay",
              })
              .pipe(Effect.forkScoped);
            yield* Deferred.await(thread.launchAccepted);
            const task = (yield* before.orchestrator.getThreadProjection(parentThreadId))
              .subagents[0]!;
            expect(task.remoteChild?.threadId).toBeUndefined();
            // Keep the accepted response unreachable while recording a pending cancellation.
            yield* Ref.set(b.descriptor, descriptorOf("environment-away", "Away"));
            if (cancel) yield* before.call("task_cancel", { taskId: task.id });
            return task;
          }),
        );
        const acceptedThreadId = (yield* Ref.get(thread.launched))!;
        yield* actual.threads
          .streamStoredEventsFrom({
            threadId: acceptedThreadId,
            afterSequence: 0,
            eventType: "run.updated",
          })
          .pipe(
            Stream.filter(
              (stored) => stored.commandId === CommandId.make(`${acceptedThreadId}:release`),
            ),
            Stream.runHead,
          );
        const accepted = yield* actual.threads.getThreadProjection(acceptedThreadId);
        const run = accepted.runs[0]!;
        if (!cancel) {
          const now = yield* DateTime.now;
          yield* actual.sink.write({
            events: [
              {
                id: EventId.make("real-box-completed"),
                type: "run.updated",
                threadId: acceptedThreadId,
                occurredAt: now,
                payload: { ...run, status: "completed", completedAt: now },
              },
              {
                id: EventId.make("real-box-reply"),
                type: "turn-item.updated",
                threadId: acceptedThreadId,
                occurredAt: now,
                payload: {
                  id: TurnItemId.make("real-box-reply"),
                  threadId: acceptedThreadId,
                  runId: run.id,
                  nodeId: null,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 1,
                  status: "completed",
                  title: null,
                  startedAt: now,
                  completedAt: now,
                  updatedAt: now,
                  type: "assistant_message",
                  messageId: MessageId.make("real-box-reply"),
                  text: "The original child finished.",
                  streaming: false,
                },
              },
            ],
          });
        }
        yield* Ref.set(actual.unavailable, unavailable);
        yield* Ref.set(b.descriptor, box);
        yield* Ref.set(thread.holdLaunch, false);
        yield* Deferred.succeed(thread.releaseLaunch, undefined);
        const after = yield* makeLaptop(database, offers, linking);
        yield* after.remote.start();
        if (cancel) {
          yield* recordedStop(after, pending.id);
          // The cancel's status is the destination's real end, observed after its Stop ran.
          expect(yield* taskResult(after, pending.id)).toMatchObject({ status: "interrupted" });
        } else {
          expect(yield* taskResult(after, pending.id)).toMatchObject({
            status: "completed",
            result: "The original child finished.",
          });
          yield* SubscriptionRef.changes(offers).pipe(
            Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
            Stream.runHead,
          );
        }
        const task = (yield* after.orchestrator.getThreadProjection(parentThreadId)).subagents.find(
          (entry) => entry.id === pending.id,
        );
        expect(task).toMatchObject({
          status: cancel ? "interrupted" : "completed",
          remoteChild: { threadId: acceptedThreadId, runId: run.id },
        });
        if (cancel) {
          expect(["acknowledged", "confirmed"]).toContain(task?.remoteChild?.stop?.state);
          expect(yield* committedWakes(after, pending.id)).toBe(0);
        }
        expect(yield* Ref.get(thread.launchIds)).toEqual([acceptedThreadId]);
        const persisted = yield* actual.threads.getThreadProjection(acceptedThreadId);
        expect(persisted.messages).toHaveLength(1);
        expect(persisted.runs).toHaveLength(1);
        expect(persisted.runs[0]?.status).toBe(cancel ? "interrupted" : "completed");
        // This outage really rejects new admission; only the receipt bypasses it.
        const fresh = yield* after.call("delegate_task", {
          task: "A new child must fail admission.",
          target: { environmentId: box.environmentId },
          mode: "async",
          clientRequestId: "new-unavailable-child",
        });
        expect(fresh.isError).toBe(true);
        expect(yield* Ref.get(thread.launchIds)).toEqual([acceptedThreadId]);
      }),
    ).pipe(Effect.provide(Layer.merge(layerLoopbackServerTest, NodeCrypto.layer))),
);

type PeerResponseFault =
  | "bare"
  | "init"
  | "cold-init"
  | "requests"
  | "internal"
  | "internal-before"
  | "http-401"
  | "http-403"
  | "http-400"
  | "accepted-404-protocol"
  | "accepted-404-http"
  | number
  | null;

const decodePeerRpcRequest = Schema.decodeUnknownEffect(
  Schema.Struct({
    id: Schema.optional(Schema.Unknown),
    method: Schema.String,
    params: Schema.optional(Schema.Struct({ name: Schema.optional(Schema.String) })),
  }),
);

const peerResponseFault = (
  fault: Ref.Ref<PeerResponseFault>,
  afterAccepted: Effect.Effect<void> = Effect.void,
) => {
  let renewing = false;
  return HttpRouter.middleware(
    (handle) =>
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const current = yield* Ref.get(fault);
        if (request.url === "/mcp/peer-control/requests")
          return HttpServerResponse.jsonUnsafe(
            current === "requests" ? { version: 999 } : { version: 1, attachments: false },
          );
        if (request.url !== "/mcp" || request.method !== "POST") return yield* handle;
        const input = yield* decodePeerRpcRequest(yield* request.json).pipe(Effect.orDie);
        if (
          current === "init" &&
          (input.params?.name === "orchestrator_capabilities" ||
            input.params?.name === "t3_thread_launch")
        ) {
          renewing = true;
          return HttpServerResponse.empty({ status: 404 });
        }
        if (
          input.method === "initialize" &&
          ((current === "init" && renewing) || current === "cold-init")
        )
          return HttpServerResponse.jsonUnsafe(
            { code: "invalid_request", message: "Session initialization refused." },
            { status: 400 },
          );
        const launch = input.method === "tools/call" && input.params?.name === "t3_thread_launch";
        if (launch && (current === "http-401" || current === "http-403" || current === "http-400"))
          return HttpServerResponse.jsonUnsafe(
            {
              code: current === "http-400" ? "invalid_request" : "capability_denied",
              message: "Launch HTTP refusal.",
            },
            { status: current === "http-401" ? 401 : current === "http-403" ? 403 : 400 },
          );
        if (launch && typeof current === "number")
          return HttpServerResponse.jsonUnsafe({
            jsonrpc: "2.0",
            id: input.id,
            error: { code: current, message: "Replay protocol refused." },
          });
        if (launch && current === "internal-before")
          return HttpServerResponse.jsonUnsafe({
            jsonrpc: "2.0",
            id: input.id,
            error: { code: -32603, message: "Launch response failed." },
          });
        const response = yield* handle;
        if (
          !(
            launch &&
            (current === "internal" ||
              current === "accepted-404-protocol" ||
              current === "accepted-404-http")
          ) &&
          !(input.params?.name === "orchestrator_capabilities" && current === "bare")
        )
          return response;
        // Consume the real MCP response so its launch transaction has committed.
        const text = yield* Effect.promise(() => HttpServerResponse.toWeb(response).text());
        if (launch) yield* afterAccepted;
        if (launch && (current === "accepted-404-protocol" || current === "accepted-404-http")) {
          yield* Ref.set(fault, current === "accepted-404-protocol" ? -32602 : "http-403");
          return HttpServerResponse.empty({ status: 404 });
        }
        if (launch)
          return HttpServerResponse.jsonUnsafe({
            jsonrpc: "2.0",
            id: input.id,
            error: { code: -32603, message: "Launch response failed." },
          });
        return HttpServerResponse.text(
          text
            .replaceAll('"bareLaunch":true', '"bareLaunch":false')
            .replaceAll('\\"bareLaunch\\":true', '\\"bareLaunch\\":false'),
          { status: response.status, headers: response.headers },
        );
      }),
    { global: true },
  );
};

it.effect.each(["bare", "init", "requests", "http-401", "http-403", "http-400"] as const)(
  "settles a first-attempt %s preflight refusal with its follower alive",
  (refusal) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const fault = yield* Ref.make<PeerResponseFault>(
          refusal === "init" ? "cold-init" : refusal,
        );
        const b = yield* servePeer(
          box,
          boxToolkitLayer(thread).pipe(Layer.provide(peerResponseFault(fault))),
        );
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers, undefined, undefined, refusal === "requests");
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const input = {
          task: "Do not start refused work.",
          ...(refusal.startsWith("http-") ? {} : { bare: { additions: [] } }),
          target: { environmentId: box.environmentId, projectId: boxProject },
          mode: "async",
          clientRequestId: "no-dispatch-refusal",
        };
        const response = yield* a.call("delegate_task", input);
        expect(response.isError).toBe(true);
        expect(response.content).toMatchObject([
          {
            text: expect.stringContaining(
              refusal === "bare"
                ? "nothing was forwarded"
                : refusal === "requests"
                  ? "request protocol is incompatible"
                  : refusal.startsWith("http-")
                    ? refusal === "http-401"
                      ? "no longer accepts this link"
                      : "Launch HTTP refusal"
                    : "Session initialization refused",
            ),
          },
        ]);
        const task = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
        expect(task.remoteChild?.stoppedThere).toBe(true);
        yield* Ref.set(fault, null);
        yield* TestClock.adjust("60 seconds");
        // Same-key recovery runs while the original ensured follower remains alive.
        yield* a.call("delegate_task", input);
        expect(yield* Ref.get(thread.launchIds)).toEqual([]);
        const after = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
        expect(after).toMatchObject({
          id: task.id,
          status: "failed",
          remoteChild: { stoppedThere: true },
        });
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(["accepted", "refused"] as const)(
  "orders overlapping launch attempts and settlement after the owner is %s",
  (outcome) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const actual = yield* makeRealBox;
        const fault = yield* Ref.make<PeerResponseFault>("internal");
        const lifecycleSupported = yield* Ref.make(true);
        const b = yield* servePeer(
          box,
          boxToolkitLayer(thread, actual, lifecycleSupported).pipe(
            Layer.provide(peerResponseFault(fault, Ref.set(lifecycleSupported, false))),
          ),
        );
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const ownerMarked = yield* Deferred.make<void>();
        const releaseOwner = yield* Deferred.make<void>();
        const queued = yield* Deferred.make<void>();
        const releaseReplay = yield* Deferred.make<void>();
        let watchedTaskId: NodeId | undefined;
        let markers = 0;
        let replayFiberId: number | undefined;
        let replayRead = false;
        // Observe a waiter without exposing the service's private lock or adding timing waits.
        const makeLock = KeyedLock.make;
        const spy = vi.spyOn(KeyedLock, "make").mockImplementation(<Key>() =>
          makeLock<Key>().pipe(
            Effect.map((lock): KeyedLock.KeyedLock<Key> => ({
              ...lock,
              withLock: (key, effect) =>
                Effect.suspend(() =>
                  key === watchedTaskId
                    ? Deferred.succeed(queued, undefined).pipe(
                        Effect.andThen(lock.withLock(key, effect)),
                      )
                    : lock.withLock(key, effect),
                ),
            })),
          ),
        );
        yield* Effect.gen(function* () {
          const pending = yield* Effect.scoped(
            Effect.gen(function* () {
              const overlappingThreads = Layer.effect(
                ThreadManagement.ThreadManagementService,
                Effect.gen(function* () {
                  const threads = yield* ThreadManagement.ThreadManagementService;
                  return ThreadManagement.ThreadManagementService.of({
                    ...threads,
                    getThreadRecords: ((threadId, include) =>
                      threads.getThreadRecords(threadId, include).pipe(
                        Effect.tap(() =>
                          Effect.gen(function* () {
                            if (replayFiberId !== (yield* Effect.fiberId)) return;
                            replayFiberId = undefined;
                            replayRead = true;
                            yield* Deferred.succeed(queued, undefined);
                            yield* Deferred.await(releaseReplay);
                          }),
                        ),
                      )) as typeof threads.getThreadRecords,
                    dispatch: (command) =>
                      Effect.gen(function* () {
                        const result = yield* threads.dispatch(command);
                        if (command.type === "delegated_task.remote.request" && result.replayed)
                          replayFiberId = yield* Effect.fiberId;
                        if (command.type === "delegated_task.remote.launch") {
                          watchedTaskId = command.taskId;
                          markers++;
                          expect(result.replayed).not.toBe(true);
                          yield* Deferred.succeed(ownerMarked, undefined);
                          yield* Deferred.await(releaseOwner);
                        }
                        if (
                          outcome === "refused" &&
                          command.type === "delegated_task.remote.complete" &&
                          command.stoppedThere === "stopped"
                        ) {
                          // Restore capability before any queued holder can proceed.
                          yield* Ref.set(lifecycleSupported, true);
                          yield* Ref.set(fault, null);
                        }
                        return result;
                      }),
                  });
                }),
              );
              const before = yield* makeLaptop(database, offers, linking, overlappingThreads);
              yield* linkTo(before.links, b, "full-access");
              yield* seedParent(before);
              const input = {
                task: "Keep overlapping attempts ordered.",
                target: { environmentId: box.environmentId },
                mode: "async",
                clientRequestId: "overlapping-receipt",
              };
              const owner = yield* before.call("delegate_task", input).pipe(Effect.forkChild);
              yield* Deferred.await(ownerMarked);
              const replay = yield* before.call("delegate_task", input).pipe(Effect.forkChild);
              yield* Deferred.await(queued);
              const overtookOwner = replayRead;
              let replayResponse: Effect.Success<ReturnType<typeof before.call>>;
              if (outcome === "accepted" && overtookOwner) {
                // Baseline schedule: B commits and loses its response before A fails preparation.
                yield* Deferred.succeed(releaseReplay, undefined);
                replayResponse = yield* Fiber.join(replay);
                yield* Deferred.succeed(releaseOwner, undefined);
                expect((yield* Fiber.join(owner)).isError).toBe(true);
              } else {
                // Under the lock only A can proceed; B queues until A has sent or settled.
                if (outcome === "refused") yield* Ref.set(lifecycleSupported, false);
                yield* Deferred.succeed(releaseOwner, undefined);
                expect((yield* Fiber.join(owner)).isError).toBe(true);
                yield* Deferred.succeed(releaseReplay, undefined);
                replayResponse = yield* Fiber.join(replay);
              }
              const task = (yield* before.orchestrator.getThreadProjection(parentThreadId))
                .subagents[0]!;
              expect(markers).toBe(1);
              if (outcome === "accepted") {
                expect(replayResponse.isError).toBe(true);
                expect(replayResponse.content).toMatchObject([
                  {
                    text: expect.stringContaining(
                      overtookOwner
                        ? "Launch response failed."
                        : "does not support delegated lifecycle v1",
                    ),
                  },
                ]);
                expect(yield* Ref.get(thread.launchIds)).toHaveLength(1);
                expect(task.remoteChild?.stoppedThere).not.toBe(true);
                expect(yield* before.projections.getOpenRemoteDelegatedTasks).toContainEqual({
                  parentThreadId,
                  taskId: task.id,
                });
              } else {
                expect(task).toMatchObject({
                  status: "failed",
                  remoteChild: { stoppedThere: true },
                });
                expect(yield* Ref.get(thread.launchIds)).toEqual([]);
              }
              expect(overtookOwner).toBe(false);
              return task;
            }),
          );
          yield* Ref.set(fault, null);
          yield* Ref.set(lifecycleSupported, true);
          const after = yield* makeLaptop(database, offers, linking);
          yield* after.remote.start();
          if (outcome === "accepted") {
            const acceptedThreadId = (yield* Ref.get(thread.launched))!;
            yield* remoteState(
              after,
              pending.id,
              (task) => task.remoteChild?.threadId === acceptedThreadId,
            );
            const recovered = (yield* after.orchestrator.getThreadProjection(parentThreadId))
              .subagents[0]!;
            expect(recovered.remoteChild?.threadId).toBe(acceptedThreadId);
            expect(recovered.remoteChild?.launch?.clientRequestId).toBe(
              `delegate:${parentThreadId}:overlapping-receipt`,
            );
            expect(recovered.remoteChild?.launch).toEqual(pending.remoteChild?.launch);
            expect(yield* Ref.get(thread.launchIds)).toEqual([acceptedThreadId]);
          } else {
            yield* after.call("delegate_task", {
              task: "Keep overlapping attempts ordered.",
              target: { environmentId: box.environmentId },
              mode: "async",
              clientRequestId: "overlapping-receipt",
            });
            expect(yield* Ref.get(thread.launchIds)).toEqual([]);
          }
        }).pipe(Effect.ensuring(Effect.sync(() => spy.mockRestore())));
      }),
    ).pipe(Effect.provide(Layer.merge(layerLoopbackServerTest, NodeCrypto.layer))),
);

it.effect.each([
  false,
  true,
  -32700,
  -32600,
  -32601,
  -32602,
  "renew-protocol",
  "renew-http",
] as const)(
  "recovers an accepted destination receipt after a JSON-RPC internal error (replay refusal=%s)",
  (refuseReplay) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const actual = yield* makeRealBox;
        const fault = yield* Ref.make<PeerResponseFault>(
          refuseReplay === "renew-protocol"
            ? "accepted-404-protocol"
            : refuseReplay === "renew-http"
              ? "accepted-404-http"
              : "internal",
        );
        const b = yield* servePeer(
          box,
          boxToolkitLayer(thread, actual).pipe(Layer.provide(peerResponseFault(fault))),
        );
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const pending = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            const result = yield* before.call("delegate_task", {
              task: "Recover the original receipt.",
              target: { environmentId: box.environmentId },
              mode: "async",
              clientRequestId: "internal-error-receipt",
            });
            expect(result.isError).toBe(true);
            const task = (yield* before.orchestrator.getThreadProjection(parentThreadId))
              .subagents[0]!;
            expect(task.remoteChild?.launchStarted).toBe(true);
            expect(yield* Ref.get(thread.launchIds)).toHaveLength(1);
            if (typeof refuseReplay !== "string") expect(task.result).toBeNull();
            expect(task.remoteChild?.stoppedThere).not.toBe(true);
            return task;
          }),
        );
        const acceptedThreadId = (yield* Ref.get(thread.launched))!;
        yield* Ref.set(
          fault,
          typeof refuseReplay === "number" ? refuseReplay : refuseReplay === true ? "init" : null,
        );
        const after = yield* makeLaptop(database, offers, linking);
        yield* after.remote.start();
        if (refuseReplay && typeof refuseReplay !== "string") {
          yield* after.call("delegate_task", {
            task: "Recover the original receipt.",
            target: { environmentId: box.environmentId },
            mode: "async",
            clientRequestId: "internal-error-receipt",
          });
          const refused = (yield* after.orchestrator.getThreadProjection(
            parentThreadId,
          )).subagents.find((entry) => entry.id === pending.id);
          expect(refused?.remoteChild?.stoppedThere).not.toBe(true);
          expect(yield* after.projections.getOpenRemoteDelegatedTasks).toContainEqual({
            parentThreadId,
            taskId: pending.id,
          });
          expect(refused?.remoteChild?.launchError).toContain(
            typeof refuseReplay === "number"
              ? `JSON-RPC ${refuseReplay}`
              : "Session initialization refused.",
          );
          yield* Ref.set(fault, null);
          yield* after.call("delegate_task", {
            task: "Recover the original receipt.",
            target: { environmentId: box.environmentId },
            mode: "async",
            clientRequestId: "internal-error-receipt",
          });
        }
        yield* after.orchestrator
          .streamStoredEventsFrom({
            threadId: parentThreadId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === pending.id &&
                stored.event.payload.remoteChild?.threadId === acceptedThreadId,
            ),
            Stream.runHead,
          );
        const task = (yield* after.orchestrator.getThreadProjection(parentThreadId)).subagents.find(
          (entry) => entry.id === pending.id,
        )!;
        expect(task.remoteChild?.threadId).toBe(acceptedThreadId);
        expect(task.remoteChild?.launch?.clientRequestId).toBe(
          pending.remoteChild?.launch?.clientRequestId,
        );
        expect(yield* Ref.get(thread.launchIds)).toEqual([acceptedThreadId]);
      }),
    ).pipe(Effect.provide(Layer.merge(layerLoopbackServerTest, NodeCrypto.layer))),
);

it.effect.each(
  (["catalog", "headroom", "base"] as const).flatMap((unavailable) =>
    (["delegate", "unsent recovery", "dispatched recovery"] as const).map((path) => ({
      unavailable,
      path,
    })),
  ),
)("terminalizes a real destination $unavailable refusal during $path", ({ unavailable, path }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const actual = yield* makeRealBox;
      yield* Ref.set(actual.unavailable, unavailable);
      const fault = yield* Ref.make<PeerResponseFault>(
        path === "dispatched recovery" ? "internal-before" : null,
      );
      const b = yield* servePeer(
        box,
        boxToolkitLayer(thread, actual).pipe(Layer.provide(peerResponseFault(fault))),
      );
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      const failed = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers, linking);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          let taskId: NodeId;
          if (path === "delegate") {
            const response = yield* before.call("delegate_task", {
              task: "The destination must refuse this child.",
              target: { environmentId: box.environmentId },
              mode: "async",
              ...(unavailable === "base"
                ? {
                    workspaceStrategy: {
                      type: "worktree",
                      baseRef: "missing-base",
                      startFromOrigin: false,
                    },
                  }
                : {}),
              clientRequestId: "refused-child",
            });
            expect(response.isError).toBe(true);
            // The box's worker Color is unadvertised in an empty catalog, so Prism finds no candidate.
            expect(response.content).toMatchObject([
              {
                type: "text",
                text: expect.stringMatching(
                  unavailable === "catalog"
                    ? /"code":"provider_unavailable".*not advertised/
                    : `"code":"${unavailable === "base" ? "invalid_request" : "provider_unavailable"}"`,
                ),
              },
            ]);
            taskId = (yield* before.orchestrator.getThreadProjection(parentThreadId)).subagents[0]!
              .id;
          } else if (path === "dispatched recovery") {
            yield* before.call("delegate_task", {
              task: "Reconcile the dispatched attempt.",
              target: { environmentId: box.environmentId },
              mode: "async",
              clientRequestId: "dispatched-refusal",
              ...(unavailable === "base"
                ? {
                    workspaceStrategy: {
                      type: "worktree",
                      baseRef: "missing-base",
                      startFromOrigin: false,
                    },
                  }
                : {}),
            });
            const pending = (yield* before.orchestrator.getThreadProjection(parentThreadId))
              .subagents[0]!;
            expect(pending.remoteChild?.launchStarted).toBe(true);
            taskId = pending.id;
            yield* Ref.set(fault, null);
            yield* before.remote.start();
            yield* taskResult(before, taskId);
          } else {
            taskId = yield* recordPending(
              before,
              undefined,
              unavailable === "base"
                ? { type: "worktree", baseRef: "missing-base", startFromOrigin: false }
                : undefined,
            );
            yield* before.remote.start();
            yield* taskResult(before, taskId);
          }
          const task = (yield* before.orchestrator.getThreadProjection(
            parentThreadId,
          )).subagents.find((entry) => entry.id === taskId)!;
          expect(task.status).toBe("failed");
          expect(task.remoteChild?.launchError).toBeTruthy();
          expect(task.result).toContain(
            unavailable === "catalog"
              ? "not advertised"
              : unavailable === "base"
                ? "No thread was created"
                : "No eligible",
          );
          expect(task.remoteChild?.threadId).toBeUndefined();
          expect(task.remoteChild?.stoppedThere).toBe(true);
          yield* before.orchestrator.dispatch({
            type: "delegated_task.remote.complete",
            commandId: CommandId.make("command:late-uncertain-launch-response"),
            parentThreadId,
            taskId,
            status: "failed",
            result: "An older attempt could not be confirmed.",
            launchError: "An older attempt could not be confirmed.",
          });
          const retained = (yield* before.orchestrator.getThreadProjection(
            parentThreadId,
          )).subagents.find((entry) => entry.id === taskId)!;
          expect(retained.remoteChild?.stoppedThere).toBe(true);
          expect(yield* before.projections.getOpenRemoteDelegatedTasks).toEqual([]);
          return task;
        }),
      );
      // Capacity returning and a source restart must never launch refused work.
      yield* Ref.set(actual.unavailable, null);
      const after = yield* makeLaptop(database, offers, linking);
      yield* after.remote.start();
      expect(yield* taskResult(after, failed.id)).toMatchObject({
        status: "failed",
        result: failed.result,
      });
      expect(yield* after.projections.getOpenRemoteDelegatedTasks).toEqual([]);
      expect(yield* Ref.get(thread.launchIds)).toEqual([]);
    }),
  ).pipe(Effect.provide(Layer.merge(layerLoopbackServerTest, NodeCrypto.layer))),
);

/** A committed source intent, before any launch marker or network request. */
const recordPending = (
  a: Effect.Success<ReturnType<typeof makeLaptop>>,
  bare?: ThreadLaunch.ThreadLaunchInput["bare"],
  workspaceStrategy: ThreadLaunch.ThreadLaunchInput["workspaceStrategy"] = {
    type: "root",
    branch: "remote-root",
  },
  lifecycleVersion?: 1,
) =>
  Effect.gen(function* () {
    const link = Option.getOrThrow(yield* a.links.get(box.environmentId));
    const recorded = yield* a.orchestrator.dispatch({
      type: "delegated_task.remote.request",
      commandId: CommandId.make("command:pending-launch"),
      parentThreadId,
      parentRunId,
      parentNodeId: parentRootNode,
      task: "Run the full suite on the box.",
      driver: ProviderDriverKind.make("remote"),
      remoteChild: {
        environmentId: box.environmentId,
        label: "Box",
        launch: {
          ...(bare === undefined ? {} : { bare }),
          ...(lifecycleVersion === undefined ? {} : { lifecycleVersion }),
          requestNamespace: parentScope.requestNamespace,
          clientRequestId: `delegate:${parentThreadId}:suite-on-box`,
          linkIdentity: link.launchIdentity,
          projectId: boxProject,
          title: "Remote suite",
          prismRole: "roast",
          workspaceStrategy,
          runtimeMode: "full-access",
          interactionMode: "default",
          delegatedFrom: {
            environmentId: laptop.environmentId,
            threadId: parentThreadId,
            title: "Laptop parent",
          },
        },
      },
      completionWake: "always",
    });
    const event = recorded.storedEvents.find((stored) => stored.event.type === "subagent.updated");
    if (event?.event.type !== "subagent.updated") return yield* Effect.die("No pending task event");
    return event.event.payload.id;
  });

/** A specific durable milestone, including attachment and an acknowledged stop. */
const recordedStop = (a: Effect.Success<ReturnType<typeof makeLaptop>>, taskId: NodeId) =>
  a.orchestrator
    .streamStoredEventsFrom({
      threadId: parentThreadId,
      afterSequence: 0,
      eventType: "subagent.updated",
    })
    .pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "subagent.updated" &&
          stored.event.payload.id === taskId &&
          (stored.event.payload.remoteChild?.stoppedThere === true ||
            ["acknowledged", "confirmed", "not_started"].includes(
              stored.event.payload.remoteChild?.stop?.state ?? "",
            ) ||
            stored.event.payload.remoteChild?.launchError !== undefined),
      ),
      Stream.runHead,
    );

it.effect.each([false, true])(
  "recovers a never-sent intent after restart (cancelled=%s)",
  (cancelled) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const taskId = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            const id = yield* recordPending(
              before,
              cancelled
                ? { additions: [{ type: "skill", name: "only-requested-body" }] }
                : undefined,
            );
            if (cancelled) {
              // Commit cancellation while the source is down, before a follower can send.
              yield* before.orchestrator.dispatch({
                type: "delegated_task.remote.complete",
                commandId: CommandId.make("command:cancel-before-send"),
                parentThreadId,
                taskId: id,
                status: "cancelled",
                result: "Cancelled before send.",
              });
            }
            return id;
          }),
        );
        yield* Ref.set(thread.reply, "Recovered the unsent intent.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        const after = yield* makeLaptop(database, offers, linking);
        yield* after.remote.start();
        if (cancelled) {
          yield* recordedStop(after, taskId);
          expect(yield* Ref.get(thread.launchIds)).toEqual([]);
          expect(yield* taskResult(after, taskId)).toMatchObject({
            status: "cancelled",
            result: "Cancelled before send.",
            remoteChild: {
              launch: { bare: { additions: [{ type: "skill", name: "only-requested-body" }] } },
            },
          });
        } else {
          expect(yield* taskResult(after, taskId)).toMatchObject({
            status: "completed",
            result: "Recovered the unsent intent.",
          });
          expect(yield* Ref.get(thread.launchIds)).toHaveLength(1);
          const task = yield* taskResult(after, taskId);
          expect(task?.remoteChild?.launch).toMatchObject({
            prismRole: "roast",
            workspaceStrategy: { type: "root", branch: "remote-root" },
          });
          expect(task?.remoteChild?.launch?.modelSelection).toBeUndefined();
          expect(task?.model).toBe("box-prism");
          expect(yield* Ref.get(thread.launchedWith)).toMatchObject({
            modelSelection: { instanceId, model: "box-prism" },
            workspaceStrategy: { type: "root", branch: "remote-root" },
          });
          yield* SubscriptionRef.changes(offers).pipe(
            Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
            Stream.runHead,
          );
        }
        // Imported remote intents retain their original single-result observation.
        expect(yield* after.projections.getOpenRemoteDelegatedTasks).toEqual([]);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.live.each(["pushed", "unpushed", "missing there"] as const)(
  "a worktree task there starts at the parent's exact pushed commit (%s)",
  (state) =>
    Effect.scoped(
      Effect.gen(function* () {
        const checkouts = yield* pushedCheckouts;
        if (state === "unpushed") git(checkouts.parent, "commit", "-q", "--allow-empty", "-m", "x");
        const head = git(checkouts.parent, "rev-parse", "HEAD");
        // A checkout there without commits whose only remote never had the parent's commit.
        const lonely = `${checkouts.box}-lonely`;
        if (state === "missing there") {
          git(checkouts.box, "init", "-q", "--bare", `${lonely}-origin.git`);
          git(checkouts.box, "init", "-q", lonely);
          git(lonely, "remote", "add", "origin", `${lonely}-origin.git`);
        }
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(
          thread,
          true,
          undefined,
          state === "missing there" ? lonely : checkouts.box,
        );
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(
          database,
          offers,
          undefined,
          undefined,
          false,
          checkouts.parent,
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const response = yield* a.call("delegate_task", {
          task: "Fix it in your own checkout there.",
          target: { environmentId: box.environmentId },
          isolation: "worktree",
          mode: "async",
          clientRequestId: "isolated-on-box",
        });
        if (state !== "pushed") {
          expect(response.isError).toBe(true);
          expect(JSON.stringify(response.content)).toContain(
            state === "unpushed"
              ? "git push -u"
              : // The parent names the remote its branch is on, which that checkout lacks.
                "Add the remote this branch is pushed to there: origin.",
          );
          expect(yield* Ref.get(thread.launchIds)).toEqual([]);
          return;
        }
        expect(response.isError, JSON.stringify(response.content)).toBe(false);
        expect((yield* Ref.get(thread.launchedWith))?.workspaceStrategy).toEqual({
          type: "worktree",
          baseRef: head,
          startFromOrigin: false,
        });
        // The box's clone predates that commit; it fetched it before accepting the launch.
        expect(git(checkouts.box, "rev-parse", "--verify", `${head}^{commit}`)).toBe(head);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(["lowered parent", "revoked link"] as const)(
  "refuses a pending launch after restart with a %s",
  (restriction) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const taskId = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            const id = yield* recordPending(before);
            if (restriction === "lowered parent") {
              yield* before.orchestrator.dispatch({
                type: "thread.runtime-mode.set",
                commandId: CommandId.make("command:lower-before-recovery"),
                threadId: parentThreadId,
                runtimeMode: "approval-required",
              });
            } else {
              const [session] = yield* b.linkedSessions;
              yield* b.auth.revokeSession(session!.sessionId);
            }
            return id;
          }),
        );
        const after = yield* makeLaptop(database, offers, linking);
        yield* after.remote.start();
        expect(yield* taskResult(after, taskId)).toMatchObject({ status: "failed" });
        expect(yield* Ref.get(thread.launchIds)).toEqual([]);
        expect(yield* after.projections.getOpenRemoteDelegatedTasks).toEqual([]);
        expect(yield* b.linkedSessions).toHaveLength(restriction === "revoked link" ? 0 : 1);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(
  [false, true].flatMap((cancel) =>
    (["lowered parent", "revoked link", "replaced link"] as const).map((restriction) => ({
      cancel,
      restriction,
    })),
  ),
)(
  "keeps acceptance uncertainty visible with $restriction (cancel=$cancel)",
  ({ cancel, restriction }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        yield* Ref.set(thread.holdLaunch, true);
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const taskId = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            yield* delegateToBox(before).pipe(Effect.forkScoped);
            yield* Deferred.await(thread.launchAccepted);
            const task = (yield* before.orchestrator.getThreadProjection(parentThreadId))
              .subagents[0]!;
            if (cancel) {
              expect((yield* before.call("task_cancel", { taskId: task.id })).isError).toBe(false);
            }
            if (restriction === "lowered parent") {
              yield* before.orchestrator.dispatch({
                type: "thread.runtime-mode.set",
                commandId: CommandId.make("command:lower-after-acceptance"),
                threadId: parentThreadId,
                runtimeMode: "approval-required",
              });
            } else if (restriction === "revoked link") {
              const [session] = yield* b.linkedSessions;
              yield* b.auth.revokeSession(session!.sessionId);
            }
            return task.id;
          }),
        );
        yield* Ref.set(thread.holdLaunch, false);
        yield* Deferred.succeed(thread.releaseLaunch, undefined);
        const after = yield* makeLaptop(database, offers, linking);
        if (restriction === "replaced link") {
          yield* linkTo(after.links, b, "full-access");
          yield* Ref.set(thread.status, "completed");
          yield* Deferred.succeed(thread.finished, undefined);
        }
        yield* after.remote.start();
        if (cancel)
          yield* after.orchestrator
            .streamStoredEventsFrom({
              threadId: parentThreadId,
              afterSequence: 0,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === taskId &&
                  stored.event.payload.remoteChild?.launchError !== undefined,
              ),
              Stream.runHead,
            );
        yield* taskResult(after, taskId);
        const task = (yield* after.orchestrator.getThreadProjection(parentThreadId)).subagents.find(
          (entry) => entry.id === taskId,
        );
        expect(new Set(yield* Ref.get(thread.launchIds)).size).toBe(1);
        // A cancel the destination never accepted claims no end there.
        expect(task).toMatchObject({ status: "failed" });
        expect(task?.remoteChild?.launchError).toContain(
          "If it was already accepted, work may still be running on Box.",
        );
        expect(task?.remoteChild?.stoppedThere).not.toBe(true);
        // Refusal prevents confirmation/Stop; it does not mean B's accepted work ended.
        expect(yield* Ref.get(thread.status)).toBe(
          restriction === "replaced link" ? "completed" : "running",
        );
        expect(yield* Ref.get(thread.interrupted)).toBe(0);
        if (!cancel) expect(yield* Ref.get(thread.launchIds)).toHaveLength(1);
        // Relinking ends the replaced session there, as unlinking does.
        expect(yield* b.linkedSessions).toHaveLength(restriction === "revoked link" ? 0 : 1);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(["cancel", "parent Stop"] as const)(
  "reconciles %s after acceptance without a launch response",
  (action) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        yield* Ref.set(thread.holdLaunch, true);
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const taskId = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            yield* delegateToBox(before).pipe(Effect.forkScoped);
            yield* Deferred.await(thread.launchAccepted);
            const task = (yield* before.orchestrator.getThreadProjection(parentThreadId))
              .subagents[0]!;
            // The accepted child is unreachable until after the source restarts.
            yield* Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere"));
            if (action === "cancel") {
              const result = yield* before.call("task_cancel", { taskId: task.id });
              expect(result.structuredContent).toMatchObject({ stopState: "pending" });
              // The launch may have been accepted there, so nothing here claims it ended.
              const pending = (yield* before.orchestrator.getThreadProjection(parentThreadId))
                .subagents[0]!;
              expect(pending).toMatchObject({ result: null, remoteChild: { cancelIntent: {} } });
            } else {
              yield* before.threads.stopDelegatedTasks({
                threadId: parentThreadId,
                commandId: CommandId.make("command:parent-stop-during-launch"),
              });
              expect(yield* taskResult(before, task.id)).toMatchObject({ status: "interrupted" });
            }
            return task.id;
          }),
        );
        const acceptedThreadId = yield* Ref.get(thread.launched);
        yield* Ref.set(b.descriptor, box);
        yield* Ref.set(thread.holdLaunch, false);
        yield* Deferred.succeed(thread.releaseLaunch, undefined);
        const after = yield* makeLaptop(database, offers, linking);
        yield* after.remote.start();
        yield* recordedStop(after, taskId);
        // The cancel ends the task when the destination does; the Stop's acceptance took its wake.
        if (action === "cancel") yield* taskResult(after, taskId);
        const task = (yield* after.orchestrator.getThreadProjection(parentThreadId)).subagents.find(
          (entry) => entry.id === taskId,
        );
        expect(task).toMatchObject({
          status: "interrupted",
          remoteChild: { threadId: acceptedThreadId, runId: boxRunId },
        });
        expect(["acknowledged", "confirmed"]).toContain(task?.remoteChild?.stop?.state);
        if (action === "cancel") {
          expect(task?.remoteChild?.cancelIntent).toBeUndefined();
          expect(task?.completionDelivery?.state).toBe("disposed");
          expect(yield* committedWakes(after, taskId)).toBe(0);
        }
        expect(new Set(yield* Ref.get(thread.launchIds)).size).toBe(1);
        expect((yield* Ref.get(thread.stopRequests))[0]?.modeLimit).toBe("full-access/default");
        expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
        expect(yield* after.projections.getOpenRemoteDelegatedTasks).toContainEqual({
          parentThreadId,
          taskId,
        });
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "cancel records and acknowledges each later Stop once while keeping its original result",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);

        const cancelled = yield* delegateToBox(a);
        const cancel = yield* a.call("task_cancel", {
          taskId: cancelled.taskId,
          reason: "Not needed",
        });
        // The cancel answers once the destination accepted its Stop, within the inline bound.
        expect(cancel.structuredContent).toEqual({
          taskId: cancelled.taskId,
          status: "cancel_requested",
          stopState: "acknowledged",
        });
        yield* recordedStop(a, cancelled.taskId);
        expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
        // The result is the destination's real end, not one made up here.
        expect(yield* taskResult(a, cancelled.taskId)).toMatchObject({ status: "interrupted" });

        // Cancelling again, once the result is in, still stops what came after it there.
        const again = yield* a.call("task_cancel", {
          taskId: cancelled.taskId,
          clientRequestId: "cancel-again",
        });
        expect(again.structuredContent).toMatchObject({
          taskId: cancelled.taskId,
          status: "cancel_requested",
        });
        yield* remoteState(
          a,
          cancelled.taskId,
          (task) =>
            task.remoteChild?.stop?.requestId.endsWith(":cancel-again") === true &&
            ["acknowledged", "confirmed"].includes(task.remoteChild.stop.state),
        );
        expect(yield* Ref.get(thread.interrupted)).toBe(2);
        // ...and a retry of that cancel stops nothing new.
        yield* a.call("task_cancel", { taskId: cancelled.taskId, clientRequestId: "cancel-again" });
        expect(yield* Ref.get(thread.interrupted)).toBe(2);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a task's result is its own run's whole last reply, not a later run's", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Review the diff.",
        role: "review",
        target: { environmentId: box.environmentId },
        clientRequestId: "review-on-box",
      });
      expect(result.isError, JSON.stringify(result.content)).toBe(false);
      const { taskId } = result.structuredContent as { taskId: NodeId };
      // The role reaches the thread there, as it does a child here.
      expect(yield* Ref.get(thread.message)).toContain("Review the diff.");

      // A reply longer than one read, then a later run's reply on the same thread.
      const long = "x".repeat(45_000);
      yield* Ref.set(thread.reply, long);
      yield* Ref.set(thread.laterReply, "Someone else asked a follow-up.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const task = yield* taskResult(a, taskId);
      expect(task?.status).toBe("completed");
      // The lifecycle result carries no executed model, so none is noted or reported.
      expect(task?.result).toBe(long);
      // Every wait was for the run the launch started.
      const waits = yield* Ref.get(thread.waitedFor);
      expect(waits.length).toBeGreaterThan(0);
      expect(waits.every((runId) => runId === boxRunId)).toBe(true);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("credential rotation replays the same remote task for the same parent and key", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const first = yield* delegateToBox(a);
      const later = yield* a.call(
        "delegate_task",
        {
          task: "Run the full suite on the box.",
          target: { environmentId: box.environmentId },
          clientRequestId: "suite-on-box",
        },
        { ...parentScope, requestNamespace: "provider-session:laptop-parent-2" },
      );
      expect(later.isError, JSON.stringify(later.content)).toBe(false);
      const second = later.structuredContent as {
        taskId: NodeId;
        remoteChild: { threadId: ThreadId };
      };
      expect(second.taskId).toBe(first.taskId);
      expect(second.remoteChild.threadId).toBe(first.remoteChild.threadId);
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(1);
      const changedPolicy = yield* a.call(
        "delegate_task",
        {
          task: "Run the full suite on the box.",
          target: { environmentId: box.environmentId },
          clientRequestId: "suite-on-box",
          tools: { allow: ["Read"] },
        },
        { ...parentScope, requestNamespace: "provider-session:laptop-parent-2" },
      );
      expect(changedPolicy.isError).toBe(true);
      expect(JSON.stringify(changedPolicy.content)).toContain("Launch tool allowlist changed.");
      expect(yield* Ref.get(thread.launchIds)).toEqual([first.remoteChild.threadId]);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "marks a lost destination stale and a forgotten link lost without manufacturing a run result",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);

        yield* Ref.set(thread.gone, true);
        const gone = yield* delegateToBox(a);
        const failed = yield* remoteState(
          a,
          gone.taskId,
          (task) => task.remoteChild?.availability === "stale",
        );
        expect(failed?.result).toBe(null);
        expect(failed?.remoteChild?.latestResult).toBeUndefined();

        // The link is forgotten here while the task runs there.
        yield* Ref.set(thread.gone, false);
        const forgotten = yield* a
          .call("delegate_task", {
            task: "Another one.",
            target: { environmentId: box.environmentId },
            clientRequestId: "forgotten",
          })
          .pipe(Effect.map((result) => result.structuredContent as { taskId: NodeId }));
        yield* a.links.unlink(box.environmentId);
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        // Nothing here can reach the task again, so it ends without claiming how it ended there.
        const unlinked = yield* taskResult(a, forgotten.taskId);
        expect(unlinked).toMatchObject({
          status: "failed",
          result: "The link to Box was removed. Whether its work finished there is unknown.",
          remoteChild: { availability: "lost" },
        });
        expect(unlinked?.remoteChild?.latestResult).toBeUndefined();
        expect(yield* a.projections.getOpenRemoteDelegatedTasks).not.toContainEqual({
          parentThreadId,
          taskId: forgotten.taskId,
        });
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("cancel with the link gone ends the task as lost, its end there unknown", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const delegated = yield* delegateToBox(a);
      yield* a.links.unlink(box.environmentId);
      const cancel = yield* a.call("task_cancel", { taskId: delegated.taskId });
      expect(cancel.structuredContent).toEqual({
        taskId: delegated.taskId,
        status: "cancel_requested",
        stopState: "unconfirmed",
      });
      const task = yield* taskResult(a, delegated.taskId);
      expect(task?.status).toBe("failed");
      expect(task?.result).toBe(
        "The link to Box was removed. Whether its work finished there is unknown.",
      );
      expect(task?.remoteChild).toMatchObject({
        availability: "lost",
        stop: { state: "unconfirmed" },
      });
      expect(task?.remoteChild?.stoppedThere).not.toBe(true);
      expect(yield* Ref.get(thread.interrupted)).toBe(0);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a stop the box refuses remains unconfirmed without a destination effect", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);

      // The external destination refuses the Stop. Source-mode policy is exercised
      // against real authenticated links in the peer workflow tests.
      yield* Ref.set(thread.gone, true);
      yield* a.orchestrator.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("command:lower:laptop-parent"),
        threadId: parentThreadId,
        runtimeMode: "approval-required",
      });
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-lowered"),
      });

      // A refusal is a durable unconfirmed obligation, never proof the process stopped.
      const settled = yield* a.orchestrator
        .streamStoredEventsFrom({
          threadId: parentThreadId,
          afterSequence: 0,
          eventType: "subagent.updated",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "subagent.updated" &&
              stored.event.payload.id === delegated.taskId &&
              stored.event.payload.remoteChild?.stop?.state === "unconfirmed",
          ),
          Stream.runHead,
        );
      expect(Option.isSome(settled)).toBe(true);
      expect((yield* Ref.get(thread.stopRequests))[0]?.modeLimit).toBe("approval-required/default");
      expect(yield* Ref.get(thread.stops)).toEqual([]);
      expect(yield* a.projections.getOpenRemoteDelegatedTasks).toContainEqual({
        parentThreadId,
        taskId: delegated.taskId,
      });
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("stopping the parent stops its task there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const delegated = yield* delegateToBox(a);
      // What the delegated-tasks.stop effect runs once the parent's Stop commits.
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent"),
        reason: "User stopped",
      });
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "interrupted",
        result: "Stopped with its parent: User stopped",
      });
      // The follower sees it ended here and stops it there.
      yield* Deferred.await(thread.interruptedOnce);
      expect(yield* Ref.get(thread.interrupted)).toBe(1);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("the parent's Stop queues stopping a task that runs only there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      yield* delegateToBox(a);
      yield* a.orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("command:thread-stop:remote-only"),
        threadId: parentThreadId,
        reason: "User stopped",
      });
      const sql = Context.get(database, SqlClient.SqlClient);
      const outbox = yield* sql<{ readonly effect_type: string }>`
        SELECT effect_type
        FROM orchestration_v2_effect_outbox
        WHERE thread_id = ${parentThreadId}
      `;
      expect(outbox.some((row) => row.effect_type === "delegated-tasks.stop")).toBe(true);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.live("a parent stopped while the box is unreachable still stops its task there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      // The box sleeps as soon as the task is there, so its follower backs off.
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere"));
      yield* Ref.set(thread.gone, true);
      yield* Deferred.succeed(thread.finished, undefined);
      yield* remoteState(a, delegated.taskId, (task) => task.remoteChild?.availability === "stale");
      // The parent is stopped meanwhile.
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-offline"),
      });
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({ status: "interrupted" });

      yield* remoteState(
        a,
        delegated.taskId,
        (task) => task.remoteChild?.stop?.state === "unconfirmed",
      );
      // Production's native retry resumes after the destination becomes reachable.
      yield* Ref.set(b.descriptor, box);
      yield* Ref.set(thread.gone, false);
      yield* Deferred.await(thread.interruptedOnce);
      expect(yield* Ref.get(thread.interrupted)).toBe(1);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a task cancelled while the box is unreachable is stopped there after a restart", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      // Its links outlive the restart, so the box knows it as the same link session.
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      // The laptop cancels while the box sleeps, then restarts before it wakes.
      const delegated = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers, linking);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          const task = yield* delegateToBox(before);
          yield* Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere"));
          const cancel = yield* before.call("task_cancel", { taskId: task.taskId });
          expect(cancel.isError).toBe(false);
          // Unreachable, the destination has not ended it, so the task here has no result.
          const open = (yield* before.orchestrator.getThreadProjection(parentThreadId))
            .subagents[0];
          expect(open).toMatchObject({ result: null, remoteChild: { cancelIntent: {} } });
          return task;
        }),
      );
      expect(yield* Ref.get(thread.interrupted)).toBe(0);

      yield* Ref.set(b.descriptor, box);
      const after = yield* makeLaptop(database, offers, linking);
      yield* after.remote.start();
      yield* Deferred.await(thread.interruptedOnce);
      yield* recordedStop(after, delegated.taskId);
      expect(yield* after.projections.getOpenRemoteDelegatedTasks).toContainEqual({
        parentThreadId,
        taskId: delegated.taskId,
      });
      expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
      // The result is the destination's end; the accepted cancel took its wake.
      expect(yield* taskResult(after, delegated.taskId)).toMatchObject({ status: "interrupted" });
      expect(yield* committedWakes(after, delegated.taskId)).toBe(0);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

/** Every `t3_thread_read` the laptop sends the box, as its arguments. */
const captureThreadReads = (
  nativeFetch: typeof globalThis.fetch,
  /** True drops the read; a message refuses it as an invalid call. */
  dropRead?: (input: OrchestratorMcpThreadReadInput) => boolean | string | undefined,
) => {
  const reads: Array<OrchestratorMcpThreadReadInput> = [];
  const fetch: typeof globalThis.fetch = (input, init) => {
    const body = init?.body instanceof Uint8Array ? new TextDecoder().decode(init.body) : null;
    if (body?.startsWith("{")) {
      const rpc: {
        id?: number | string;
        method?: string;
        params?: { name?: string; arguments?: OrchestratorMcpThreadReadInput };
      } = JSON.parse(body);
      if (
        rpc.method === "tools/call" &&
        rpc.params?.name === "t3_thread_read" &&
        rpc.params.arguments !== undefined
      ) {
        reads.push(rpc.params.arguments);
        const dropped = dropRead?.(rpc.params.arguments);
        if (typeof dropped === "string") {
          const error = { code: -32602, message: dropped };
          return Promise.resolve(Response.json({ jsonrpc: "2.0", id: rpc.id, error }));
        }
        if (dropped) {
          return Promise.resolve(new Response(null, { status: 503 }));
        }
      }
    }
    return nativeFetch(input, init);
  };
  return { reads, fetch };
};

/** An imported remote task, without lifecycle v1, so it is followed by reading its thread there. */
const importBoxTask = (
  a: Effect.Success<ReturnType<typeof makeLaptop>>,
  thread: BoxThread,
  commandId: string,
) =>
  Effect.gen(function* () {
    const importedThread = ThreadId.make("imported-box-thread");
    yield* Ref.set(thread.launched, importedThread);
    const recorded = yield* a.orchestrator.dispatch({
      type: "delegated_task.remote.request",
      commandId: CommandId.make(commandId),
      parentThreadId,
      parentRunId,
      parentNodeId: parentRootNode,
      task: "Imported remote work",
      driver: ProviderDriverKind.make("remote"),
      remoteChild: { environmentId: box.environmentId, threadId: importedThread, label: "Box" },
    });
    const created = recorded.storedEvents.find(
      (stored) => stored.event.type === "subagent.updated",
    );
    if (created?.event.type !== "subagent.updated")
      return yield* Effect.die("Expected an imported task");
    yield* a.remote.start();
    return created.event.payload.id;
  });

const historyOf =
  (text: string, errorAt?: (index: number) => boolean) =>
  (count: number, runId: RunId, prefix: string): Array<TimelineEntry> =>
    Array.from({ length: count }, (_, index) => ({
      id: TurnItemId.make(`${prefix}:${index}`),
      runId,
      text,
      type: errorAt?.(index) === true ? "error" : "assistant_message",
    }));

it.effect("a task whose thread there has no run ends with its last reply", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      // As a task recorded before its run was kept, whose thread there is idle.
      yield* Ref.set(thread.runless, true);
      yield* Ref.set(thread.reply, "Done before it was followed.");

      const taskId = yield* importBoxTask(a, thread, "legacy-runless-import");
      expect(yield* taskResult(a, taskId)).toMatchObject({
        status: "completed",
        result: "Done before it was followed.",
      });
      expect((yield* taskResult(a, taskId))?.remoteChild?.latestResult).toBeUndefined();
      // Imported provenance stays unknown; no real run identity is invented.
      expect(yield* Ref.get(thread.waitedFor)).toEqual([undefined]);
      const cancelled = yield* a.call("task_cancel", {
        taskId,
        clientRequestId: "legacy-unconfirmed",
      });
      expect(cancelled.structuredContent).toMatchObject({
        taskId,
        status: "completed",
        stopState: "unconfirmed",
      });
      expect(yield* Ref.get(thread.stops)).toEqual([]);
      expect((yield* taskResult(a, taskId))?.result).toBe("Done before it was followed.");
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(["tail-error", "middle-error", "reply-fallback"] as const)(
  "an imported task reads its failed run through full activity pages (%s)",
  (scenario) =>
    Effect.gen(function* () {
      const { reads, fetch } = captureThreadReads(yield* FetchHttpClient.Fetch);
      return yield* Effect.scoped(
        Effect.gen(function* () {
          const thread = yield* makeBoxThread;
          const b = yield* serveBox(thread);
          const offers = yield* SubscriptionRef.make<
            ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
          >([]);
          const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
          const a = yield* makeLaptop(database, offers);
          yield* linkTo(a.links, b, "full-access");
          yield* seedParent(a);
          const result = `Provider details: ${"detail ".repeat(8_000)}end.`;
          const middle = scenario !== "tail-error";
          const ownType = scenario === "reply-fallback" ? "assistant_message" : "error";
          const history = historyOf("discarded history ".repeat(120));
          const timeline: Array<TimelineEntry> = [
            ...history(middle ? 150 : 300, boxRunId, "before"),
            { id: TurnItemId.make("selected"), runId: boxRunId, text: result, type: ownType },
            ...(middle ? history(200, boxLaterRunId, "later") : []),
            {
              id: TurnItemId.make("other-error"),
              runId: boxLaterRunId,
              text: "Wrong run",
              type: "error",
            },
          ];
          yield* Ref.set(thread.timeline, timeline);
          yield* Ref.set(thread.pageSize, 100);
          yield* Ref.set(thread.status, "failed");
          yield* Deferred.succeed(thread.finished, undefined);
          const taskId = yield* importBoxTask(a, thread, `import:failed:${scenario}`);
          expect(yield* taskResult(a, taskId)).toMatchObject({ status: "failed", result });
          expect(yield* Ref.get(thread.waitedFor)).toEqual([undefined]);

          const pages = reads.filter((read) => read.itemId === undefined && read.limit === 100);
          expect(pages[0]).toMatchObject({ view: "activity", maxCharsPerItem: 20_000 });
          // Only the newest page carries whole texts; a result further back is read on its own.
          for (const read of pages.slice(1)) expect(read.maxCharsPerItem).toBe(1);
          const cursors = pages.map((read) => read.beforePosition ?? -1);
          expect(cursors[0]).toBe(Number.MAX_SAFE_INTEGER);
          expect(cursors).toEqual([...new Set(cursors)].sort((left, right) => right - left));
          if (scenario === "tail-error") expect(pages).toHaveLength(1);
          const refills = reads.filter((read) => read.itemId !== undefined);
          expect(refills[0]).toMatchObject({ itemId: "selected", textOffset: middle ? 1 : 20_000 });
          expect(refills).toHaveLength(middle ? 3 : 2);
        }),
      ).pipe(
        Effect.provide(layerLoopbackServerTest),
        Effect.provideService(FetchHttpClient.Fetch, fetch),
      );
    }),
);

const refusals = {
  "older-peer":
    "Invalid parameters for tool 't3_thread_read': Unknown argument \"beforePosition\". Accepted arguments: threadId, afterPosition.",
  "oldest-peer":
    "Invalid parameters for tool 't3_thread_read': Expected no excess property\n  at [\"beforePosition\"]",
};

it.effect.each([
  "terminal",
  "long",
  "later-run",
  "late-item",
  "growing",
  "shrinking",
  "no-run",
  "interrupted",
  "older-peer",
  "oldest-peer",
] as const)("an imported task reads its reply from the newest page back (%s)", (scenario) =>
  Effect.gen(function* () {
    const refusal =
      scenario === "older-peer" || scenario === "oldest-peer" ? refusals[scenario] : undefined;
    const { reads, fetch } = captureThreadReads(yield* FetchHttpClient.Fetch, (input) =>
      input.beforePosition === undefined ? undefined : refusal,
    );
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const result =
          scenario === "long"
            ? `Complete ${"detail ".repeat(12_000)}end.`
            : "Authoritative result.";
        const history = historyOf("History");
        const last = ["terminal", "long", "no-run", "interrupted"].includes(scenario);
        const timeline: Array<TimelineEntry> = [
          ...history(150, boxRunId, "before"),
          {
            id: TurnItemId.make("selected"),
            runId: scenario === "no-run" ? boxLaterRunId : boxRunId,
            text: result,
            type: "assistant_message",
          },
          // One full page, so the reply is the first item of the next.
          ...(last ? [] : history(scenario === "late-item" ? 10 : 200, boxLaterRunId, "later")),
          // With no run to name, the result is the thread's last reply from any run.
          ...(scenario === "no-run"
            ? [
                {
                  id: TurnItemId.make("latest"),
                  runId: boxRunId,
                  text: "Latest reply.",
                  type: "assistant_message" as const,
                },
              ]
            : []),
        ];
        yield* Ref.set(thread.timeline, timeline);
        yield* Ref.set(thread.pageSize, scenario === "late-item" ? 10 : 100);
        const changed =
          scenario === "growing"
            ? [...timeline, ...history(101, boxLaterRunId, "growth")]
            : scenario === "shrinking"
              ? timeline.slice(0, 151)
              : scenario === "late-item"
                ? [...history(1, boxRunId, "late"), ...timeline]
                : undefined;
        if (changed !== undefined) {
          yield* Ref.set(thread.beforeNextPage, Ref.set(thread.timeline, changed));
        }
        // A thread there with no run is read for its latest reply, whatever run gave it.
        if (scenario === "no-run") yield* Ref.set(thread.runless, true);
        const status = scenario === "interrupted" ? scenario : "completed";
        const modelNote = scenario === "terminal" || scenario === "long";
        if (modelNote) yield* Ref.set(thread.executedModel, "gpt-5.4-mini");
        yield* Ref.set(thread.status, status);
        yield* Deferred.succeed(thread.finished, undefined);
        const taskId = yield* importBoxTask(a, thread, `import:tail:${scenario}`);
        expect(yield* taskResult(a, taskId)).toMatchObject({
          status,
          result: modelNote
            ? `Requested model gpt-5.4; the provider reported running gpt-5.4-mini.\n\n${result}`
            : scenario === "no-run"
              ? "Latest reply."
              : result,
        });

        const pages = reads.filter((read) => read.itemId === undefined && read.limit === 100);
        const cursors = pages.map((read) => read.beforePosition);
        expect(cursors[0]).toBe(Number.MAX_SAFE_INTEGER);
        if (last) expect(pages).toHaveLength(1);
        if (refusal !== undefined) {
          // Asked once, then scanned from the start with the cursor every peer accepts.
          expect(cursors.slice(1).every((cursor) => cursor === undefined)).toBe(true);
          expect(pages.at(1)?.afterPosition).toBe(0);
        }
        // Positions that moved between two pages start the read over.
        const restarts = cursors.filter((cursor) => cursor === Number.MAX_SAFE_INTEGER).length;
        expect(restarts).toBe(scenario === "late-item" || scenario === "shrinking" ? 2 : 1);
        const refills = reads.filter((read) => read.itemId !== undefined);
        if (scenario === "long")
          expect(refills.map((read) => read.textOffset)).toEqual([20_000, 40_000, 60_000, 80_000]);
      }),
    ).pipe(
      Effect.provide(layerLoopbackServerTest),
      Effect.provideService(FetchHttpClient.Fetch, fetch),
    );
  }),
);

it.effect("the remote follower reports the recovery successor reply returned by wait", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(thread.reply, "First run failed.");
      yield* Ref.set(thread.laterReply, "Recovery succeeded.");
      yield* Ref.set(thread.successor, true);
      yield* Deferred.succeed(thread.finished, undefined);
      const task = yield* taskResult(a, delegated.taskId);
      expect(task?.remoteChild?.runId).toBe(boxRunId);
      expect(task?.result).toBe("Recovery succeeded.");
      expect(task?.status).toBe("completed");
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("refuses an old destination before recording or launching delegated work", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread, false);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const receipt = yield* a.call("delegate_task", {
        task: "Unsupported lifecycle",
        target: { environmentId: box.environmentId, projectId: boxProject },
        mode: "async",
        clientRequestId: "unsupported381",
      });
      expect(receipt.isError).toBe(true);
      expect(JSON.stringify(receipt.content)).toContain("does not support delegated lifecycle v1");
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(0);
      expect(yield* Ref.get(thread.launchIds)).toEqual([]);
      expect(yield* Ref.get(thread.stops)).toEqual([]);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "discards an in-flight original reply after its link is replaced and ends the task as lost",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const task = yield* delegateToBox(a);
        yield* Ref.set(thread.holdRead, true);
        yield* Ref.set(thread.status, "completed");
        yield* Ref.set(thread.reply, "Old-generation reply");
        yield* Deferred.succeed(thread.finished, undefined);
        yield* Deferred.await(thread.readStarted);
        yield* a.links.unlink(box.environmentId);
        yield* linkTo(a.links, b, "full-access");
        yield* Deferred.succeed(thread.releaseRead, undefined);
        // The relinked generation cannot reach the old pair, so the task ends here as lost.
        const lost = yield* taskResult(a, task.taskId);
        expect(lost).toMatchObject({
          status: "failed",
          result: "The link to Box was replaced. Whether its work finished there is unknown.",
          remoteChild: { availability: "lost" },
        });
        expect(lost?.remoteChild?.latestResult).toBeUndefined();
        expect(lost?.remoteChild?.stoppedThere).not.toBe(true);
        expect(yield* Ref.get(thread.stops)).toEqual([]);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each([false, true])(
  "imports persisted #380 launch provenance without a lifecycle marker, then negotiates only a deliberate Stop (support=%s)",
  (supported) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const support = yield* Ref.make(true);
        const b = yield* serveBox(thread, support);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const exported = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            const receipt = yield* delegateToBox(before);
            const task = (yield* before.orchestrator.getThreadProjection(
              parentThreadId,
            )).subagents.find((task) => task.id === receipt.taskId)!;
            expect(task.remoteChild?.launch?.lifecycleVersion).toBe(1);
            return task;
          }),
        );
        const sql = Context.get(database, SqlClient.SqlClient);
        // Serialize the isolated record through the remote launch's persisted shape. All real
        // accepted task/thread/run/namespace/grant identities remain unchanged.
        for (const table of [
          "orchestration_v2_projection_subagents",
          "orchestration_v2_projection_turn_items",
          "orchestration_events",
        ]) {
          yield* sql.unsafe(
            `UPDATE ${table} SET payload_json=json_remove(payload_json,'$.remoteChild.launch.lifecycleVersion','$.remoteChild.cursor','$.remoteChild.snapshot','$.remoteChild.latestResult','$.remoteChild.originalResult','$.remoteChild.availability','$.remoteChild.stop') WHERE json_type(payload_json,'$.remoteChild')='object'`,
          );
        }
        yield* Ref.set(support, supported);
        yield* Ref.set(thread.reply, "Imported original result.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        const after = yield* makeLaptop(database, offers, linking);
        yield* after.remote.start();
        const imported = yield* taskResult(after, exported.id);
        expect(imported?.result).toBe("Imported original result.");
        expect(imported?.remoteChild?.launch).toEqual({
          ...exported.remoteChild!.launch!,
          lifecycleVersion: undefined,
        });
        expect(imported?.remoteChild?.threadId).toBe(exported.remoteChild?.threadId);
        expect(imported?.remoteChild?.runId).toBe(exported.remoteChild?.runId);
        expect(imported?.remoteChild?.latestResult).toBeUndefined();
        expect(imported?.remoteChild?.availability).toBeUndefined();
        // A same-key retry reuses the original admission even if the destination is old.
        const retry = yield* delegateToBox(after);
        expect(retry.taskId).toBe(exported.id);
        expect(new Set(yield* Ref.get(thread.launchIds)).size).toBe(1);
        const cancel = yield* after.call("task_cancel", {
          taskId: exported.id,
          clientRequestId: "imported-stop381",
        });
        expect(cancel.isError).not.toBe(true);
        yield* after.orchestrator
          .streamStoredEventsFrom({
            threadId: parentThreadId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id === exported.id &&
                stored.event.payload.remoteChild?.stop?.state ===
                  (supported ? "acknowledged" : "unconfirmed"),
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        const final = (yield* after.orchestrator.getThreadProjection(
          parentThreadId,
        )).subagents.find((task) => task.id === exported.id)!;
        expect(final.result).toBe(exported.result ?? "Imported original result.");
        expect(final.remoteChild?.launch?.lifecycleVersion).toBeUndefined();
        expect(yield* Ref.get(thread.interrupted)).toBe(supported ? 1 : 0);
        // A remote launch's terminal observation may have recorded stoppedThere. It is
        // retained history and never promotes this new Stop to process confirmation.
        expect(final.remoteChild?.stoppedThere).toBe(imported?.remoteChild?.stoppedThere);
        expect(final.remoteChild?.stop?.state).not.toBe("confirmed");
        const malformed = yield* decodeRemoteTaskLaunch({
          ...final.remoteChild!.launch,
          lifecycleVersion: 2,
        }).pipe(Effect.result);
        expect(malformed._tag).toBe("Failure");
        const forged = yield* decodeCommand({
          type: "delegated_task.remote.request",
          remoteChild: { launch: { lifecycleVersion: 1 } },
        }).pipe(Effect.result);
        expect(forged._tag).toBe("Failure");
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

// A box without `runScopedThreadWait` names the thread's latest answer, here a follow-up's run,
// so a task sharing the thread with that follow-up keeps its own run's answer.
it.effect.each([
  {
    box: "a current",
    peer: box,
    result: "The review found two issues; both are fixed.",
    executedModel: null,
  },
  {
    box: "an older",
    peer: olderBox,
    result:
      "Requested model gpt-5.4; the provider reported running gpt-5.4-mini.\n\nStarted a review; I will answer when it reports.",
    executedModel: "gpt-5.4-mini",
  },
])(
  "a task whose thread there waits on its own task ends with $box box's answer",
  ({ peer, result, executedModel }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const legacyThread = ThreadId.make("legacy-nested-thread");
        yield* Ref.set(thread.launched, legacyThread);
        const recorded = yield* a.orchestrator.dispatch({
          type: "delegated_task.remote.request",
          commandId: CommandId.make("legacy-nested-import"),
          parentThreadId,
          parentRunId,
          parentNodeId: parentRootNode,
          task: "Imported nested remote work",
          driver: ProviderDriverKind.make("remote"),
          remoteChild: {
            environmentId: box.environmentId,
            threadId: legacyThread,
            runId: boxRunId,
            label: "Box",
          },
        });
        const created = recorded.storedEvents.find(
          (stored) => stored.event.type === "subagent.updated",
        );
        if (created?.event.type !== "subagent.updated")
          return yield* Effect.die("Expected legacy task");
        const delegated = { taskId: created.event.payload.id };
        // A follow-up shares the thread there.
        yield* a.orchestrator.dispatch({
          type: "delegated_task.remote.request",
          commandId: CommandId.make("legacy-nested-follow-up"),
          parentThreadId,
          parentRunId,
          parentNodeId: parentRootNode,
          task: "Imported follow-up",
          driver: ProviderDriverKind.make("remote"),
          remoteChild: {
            environmentId: box.environmentId,
            threadId: legacyThread,
            runId: boxLaterRunId,
            label: "Box",
          },
        });
        yield* Ref.set(b.descriptor, peer);
        yield* a.remote.start();

        // The task's run there ends after delegating a review of its own.
        yield* Ref.set(thread.executedModel, "gpt-5.4-mini");
        yield* Ref.set(thread.nested, true);
        yield* Ref.set(thread.reply, "Started a review; I will answer when it reports.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        const first = yield* Effect.raceFirst(
          Deferred.await(thread.nestedWaiting).pipe(Effect.as("waiting there" as const)),
          taskResult(a, delegated.taskId).pipe(Effect.as("completed here" as const)),
        );
        expect(first).toBe("waiting there");

        // The review reports and wakes the thread there, whose next run answers.
        yield* Ref.set(thread.laterReply, "The review found two issues; both are fixed.");
        yield* Deferred.succeed(thread.nestedSettled, undefined);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "completed",
          result,
        });
        const status = yield* a.call("task_status", { taskId: delegated.taskId });
        expect(status.structuredContent).toMatchObject({
          status: "completed",
          executedModel,
        });
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each([
  "successor",
  "error",
  "no-reply",
  "long-error",
  "foreign-error",
  "recoverable-error",
  "quiet-marker",
] as const)("review-r2 legacy result preserves %s", (kind) =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const legacyThread = ThreadId.make("review-r2-legacy");
      yield* Ref.set(thread.launched, legacyThread);
      const recorded = yield* a.orchestrator.dispatch({
        type: "delegated_task.remote.request",
        commandId: CommandId.make("review-r2-import"),
        parentThreadId,
        parentRunId,
        parentNodeId: parentRootNode,
        task: "Imported legacy work",
        driver: ProviderDriverKind.make("remote"),
        remoteChild: {
          environmentId: box.environmentId,
          threadId: legacyThread,
          runId: boxRunId,
          label: "Box",
        },
      });
      const created = recorded.storedEvents.find(
        (stored) => stored.event.type === "subagent.updated",
      );
      if (created?.event.type !== "subagent.updated")
        return yield* Effect.die("Expected imported legacy task");
      const taskId = created.event.payload.id;
      const providerError = "Provider failed: authentication expired on the destination.";
      const longError = `Provider failed: ${"detail ".repeat(10_000)}end of error.`;
      let expected = providerError;
      const completed =
        kind === "successor" || kind === "recoverable-error" || kind === "quiet-marker";
      yield* Ref.set(thread.status, completed ? "completed" : "failed");
      yield* Ref.set(thread.reply, "First run failed.");
      if (kind === "successor") {
        yield* Ref.set(thread.laterReply, "Recovery succeeded.");
        yield* Ref.set(thread.successor, true);
        expected = "Recovery succeeded.";
      } else if (kind === "quiet-marker") {
        // A peer that predates no-reply normalization still stores the marker.
        yield* Ref.set(thread.reply, "[[no-reply]]");
        expected = "(The thread in the linked environment ended without a reply.)";
      } else if (kind === "recoverable-error") {
        expected = "Completed after a recoverable tool error.";
        yield* Ref.set(thread.reply, expected);
        yield* Ref.set(thread.error, "A recoverable tool error.");
      } else {
        yield* Ref.set(thread.error, kind === "long-error" ? longError : providerError);
        if (kind !== "error") yield* Ref.set(thread.reply, null);
        if (kind === "long-error" || kind === "foreign-error") {
          yield* Ref.set(thread.laterReply, "Another run's reply.");
          yield* Ref.set(thread.laterError, "Another run's provider error.");
          expected = longError;
        }
        if (kind === "foreign-error") {
          yield* Ref.set(thread.error, null);
          expected = "(The thread in the linked environment ended without a reply.)";
        }
      }
      yield* a.remote.start();
      yield* Deferred.succeed(thread.finished, undefined);
      const task = yield* taskResult(a, taskId);
      expect(task).toMatchObject({ status: completed ? "completed" : "failed", result: expected });
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a follower that keeps hitting defects fails the task and wakes the parent", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const attempts = yield* Ref.make(0);
      // The defect carries internal detail that the task's result must not.
      const followerThreads = Layer.effect(
        ThreadManagement.ThreadManagementService,
        Effect.gen(function* () {
          const threads = yield* ThreadManagement.ThreadManagementService;
          return ThreadManagement.ThreadManagementService.of({
            ...threads,
            getThreadEventSequence: () =>
              Ref.update(attempts, (count) => count + 1).pipe(
                Effect.andThen(
                  Effect.die(new Error("A follow attempt hit a bug: defect-detail-4f1c9e")),
                ),
              ),
          });
        }),
      );
      const a = yield* makeLaptop(database, offers, undefined, followerThreads).pipe(
        Effect.provideService(RemoteDelegation.FollowRetrySchedule, Schedule.forever),
      );
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const delegated = yield* delegateToBox(a);
      const task = yield* taskResult(a, delegated.taskId);
      expect(yield* Ref.get(attempts)).toBe(3);
      expect(task?.status).toBe("failed");
      expect(task?.result).toContain(delegated.remoteChild.threadId);
      expect(task?.result).not.toContain("defect-detail-4f1c9e");
      const offered = yield* SubscriptionRef.changes(offers).pipe(
        Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
        Stream.runHead,
      );
      expect(Option.isSome(offered)).toBe(true);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

/** A modern task attached to a thread there, with no follower here: only commands move it. */
const seedAttachedTask = (a: Effect.Success<ReturnType<typeof makeLaptop>>) =>
  Effect.gen(function* () {
    const taskId = yield* recordPending(a, undefined, undefined, 1);
    const task = yield* readTask(a, taskId);
    const now = yield* DateTime.now;
    yield* a.sink.write({
      events: [
        {
          id: EventId.make("event:seed-attached-task"),
          type: "subagent.updated",
          threadId: parentThreadId,
          occurredAt: now,
          payload: {
            ...task,
            remoteChild: {
              ...task.remoteChild!,
              threadId: ThreadId.make("thread:box-seeded"),
              launchStarted: true,
            },
          },
        },
      ],
    });
    return taskId;
  });

const readTask = (a: Effect.Success<ReturnType<typeof makeLaptop>>, taskId: NodeId) =>
  a.orchestrator
    .getThreadProjection(parentThreadId)
    .pipe(Effect.map((parent) => parent.subagents.find((task) => task.id === taskId)!));

/** The observe owner's one command, as the follower, a cancel or a parent Stop sends it. */
const observeTask = (
  a: Effect.Success<ReturnType<typeof makeLaptop>>,
  taskId: NodeId,
  label: string,
  update: Omit<
    Extract<
      import("@t3tools/contracts/orchestrationV2").OrchestrationV2InternalCommand,
      { readonly type: "delegated_task.remote.observe" }
    >,
    "type" | "commandId" | "parentThreadId" | "taskId"
  >,
) =>
  a.orchestrator.dispatch({
    type: "delegated_task.remote.observe",
    commandId: CommandId.make(`command:observe:${label}`),
    parentThreadId,
    taskId,
    ...update,
  });

const laptopHarness = Effect.gen(function* () {
  const thread = yield* makeBoxThread;
  const b = yield* serveBox(thread);
  const offers = yield* SubscriptionRef.make<
    ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
  >([]);
  const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
  const a = yield* makeLaptop(database, offers);
  yield* linkTo(a.links, b, "full-access");
  yield* seedParent(a);
  return { thread, b, a };
});

const finishThere = (thread: BoxThread, reply: string) =>
  Effect.gen(function* () {
    yield* Ref.set(thread.reply, reply);
    yield* Ref.set(thread.status, "completed");
    yield* Deferred.succeed(thread.finished, undefined);
  });

it.effect(
  "a cancel recorded before its launch settles as never started, with nothing sent there",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { thread, a } = yield* laptopHarness;
        const taskId = yield* recordPending(a, undefined, undefined, 1);
        const cancel = yield* a.call("task_cancel", { taskId, reason: "Not needed" });
        expect(cancel.structuredContent).toEqual({
          taskId,
          status: "cancel_requested",
          stopState: "not_started",
        });
        const task = yield* readTask(a, taskId);
        expect(task).toMatchObject({
          status: "cancelled",
          result: "Cancelled: Not needed",
          completionDelivery: { state: "disposed" },
          remoteChild: { stop: { state: "not_started" }, stoppedThere: true },
        });
        expect(task.remoteChild?.cancelIntent).toBeUndefined();
        // The launch can no longer be marked, so it is never sent.
        yield* a.orchestrator.dispatch({
          type: "delegated_task.remote.launch",
          commandId: CommandId.make("command:launch-after-cancel"),
          parentThreadId,
          taskId,
        });
        expect((yield* readTask(a, taskId)).remoteChild?.launchStarted).not.toBe(true);
        yield* a.remote.start();
        expect(yield* Ref.get(thread.launchIds)).toEqual([]);
        expect(yield* committedWakes(a, taskId)).toBe(0);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "a Stop the box refuses fails the cancel with the local mode error and keeps the wake",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { thread, a } = yield* laptopHarness;
        const { taskId } = yield* delegateToBox(a);
        yield* Ref.set(thread.refuseStop, "runtime_mode");
        const cancel = yield* a.call("task_cancel", { taskId, reason: "Stop it" });
        expect(cancel.isError).toBe(true);
        expect(JSON.stringify(cancel.content)).toContain("runtime_mode_escalation_denied");
        // The task still runs there, and says so.
        const status = yield* a.call("task_status", { taskId });
        expect(status.structuredContent).toMatchObject({
          status: "running",
          remoteObservation: { stop: { state: "refused", refusal: "runtime_mode" } },
        });
        const refused = yield* readTask(a, taskId);
        expect(refused).toMatchObject({ result: null });
        expect(refused.remoteChild?.cancelIntent).toBeUndefined();
        expect(refused.completionDelivery).toBeUndefined();
        expect(yield* Ref.get(thread.stopRequests)).toEqual([
          {
            requestId: refused.remoteChild!.stop!.requestId,
            typed: true,
            modeLimit: "full-access/default",
          },
        ]);
        // Its real result still wakes the parent, once.
        yield* finishThere(thread, "Done there anyway.");
        expect(yield* taskResult(a, taskId)).toMatchObject({
          status: "completed",
          result: "Done there anyway.",
        });
        expect(yield* committedWakes(a, taskId)).toBe(1);
        expect(yield* Ref.get(thread.interrupted)).toBe(0);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a refusal after the cancel answered leaves the task running with one Stop sent", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { thread, a } = yield* laptopHarness;
      const { taskId } = yield* delegateToBox(a);
      yield* Ref.set(thread.holdStop, true);
      const cancelling = yield* a.call("task_cancel", { taskId }).pipe(Effect.forkScoped);
      yield* Deferred.await(thread.stopStarted);
      // The cancel answers after its short wait; the attempt continues without it.
      yield* TestClock.adjust("5 seconds");
      expect((yield* Fiber.join(cancelling)).structuredContent).toEqual({
        taskId,
        status: "cancel_requested",
        stopState: "pending",
      });
      yield* Ref.set(thread.refuseStop, "interaction_mode");
      yield* Deferred.succeed(thread.releaseStop, undefined);
      const refused = yield* remoteState(
        a,
        taskId,
        (task) => task.remoteChild?.stop?.state === "refused",
      );
      expect(refused).toMatchObject({
        result: null,
        remoteChild: { stop: { refusal: "interaction_mode" } },
      });
      expect(refused?.remoteChild?.cancelIntent).toBeUndefined();
      // The cancel's wait and the follower shared one attempt.
      expect(yield* Ref.get(thread.stopRequests)).toHaveLength(1);
      yield* finishThere(thread, "Finished after all.");
      expect(yield* taskResult(a, taskId)).toMatchObject({ status: "completed" });
      expect(yield* committedWakes(a, taskId)).toBe(1);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "a cancel accepted with its reply lost, then replaced by a refused one, wakes the parent once",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { thread, a } = yield* laptopHarness;
        const { taskId } = yield* delegateToBox(a);
        yield* Ref.set(thread.holdObservation, true);
        yield* Ref.set(thread.loseStopReply, true);
        const first = yield* a.call("task_cancel", { taskId, clientRequestId: "c1" });
        expect(first.structuredContent).toMatchObject({ stopState: "unconfirmed" });
        expect(yield* Ref.get(thread.interrupted)).toBe(1);
        yield* Ref.set(thread.loseStopReply, false);
        yield* Ref.set(thread.refuseStop, "policy");
        const second = yield* a.call("task_cancel", { taskId, clientRequestId: "c2" });
        expect(second.isError).toBe(true);
        expect(JSON.stringify(second.content)).toContain("capability_denied");
        const requests = yield* Ref.get(thread.stopRequests);
        const replaced = requests.findIndex((request) => request.requestId.endsWith(":c2"));
        expect(replaced).toBeGreaterThan(0);
        // A cannot tell that B accepted C1, and resending it could stop later work.
        expect(
          requests.slice(replaced + 1).filter((request) => request.requestId.endsWith(":c1")),
        ).toEqual([]);
        yield* Deferred.succeed(thread.releaseObservation, undefined);
        expect(yield* taskResult(a, taskId)).toMatchObject({ status: "interrupted" });
        expect(yield* committedWakes(a, taskId)).toBe(1);
        expect(
          (yield* Ref.get(thread.stopRequests))
            .slice(replaced + 1)
            .filter((request) => request.requestId.endsWith(":c1")),
        ).toEqual([]);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("an older box's refusal stays unconfirmed and its real result still lands", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { thread, a } = yield* laptopHarness;
      yield* Ref.set(thread.typedOutcomes, false);
      const { taskId } = yield* delegateToBox(a);
      yield* Ref.set(thread.refuseStop, "runtime_mode");
      const cancel = yield* a.call("task_cancel", { taskId });
      expect(cancel.structuredContent).toMatchObject({ stopState: "unconfirmed" });
      // It never advertised typed outcomes, so none were asked for.
      expect((yield* Ref.get(thread.stopRequests)).every((request) => !request.typed)).toBe(true);
      yield* finishThere(thread, "Old box finished.");
      const task = yield* taskResult(a, taskId);
      expect(task).toMatchObject({ status: "completed", result: "Old box finished." });
      expect(task?.remoteChild?.stop?.state).toBe("unconfirmed");
      expect(yield* committedWakes(a, taskId)).toBe(1);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

const snapshotAt = (
  sequence: number,
  stopExecution?: { readonly commandId: CommandId; readonly state: "failed" | "settled" },
) => ({
  cursor: 0,
  snapshot: {
    sequence,
    observedAt: "2026-11-16T00:00:00.000Z",
    title: "Fixture",
    workState: "working" as const,
    pendingChildren: 0,
    queuedRuns: 0,
    recoveryWaiting: false,
    incomplete: false,
    executionSettled: false,
    ...(stopExecution === undefined ? {} : { stopExecution }),
    pendingQuestions: 0,
    requestCount: 0,
    requests: [],
  },
});

it.effect(
  "the observe owner moves a Stop only forward and disposes the cancel's wake on acceptance",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { a } = yield* laptopHarness;
        const taskId = yield* seedAttachedTask(a);
        const stop = (state: string, extra: object = {}) =>
          ({ requestId: "c1", reason: "why", state, ...extra }) as Parameters<
            typeof observeTask
          >[3]["stop"];
        yield* observeTask(a, taskId, "c1", { stop: stop("pending"), cancel: true });
        expect(yield* readTask(a, taskId)).toMatchObject({
          result: null,
          remoteChild: {
            stop: { state: "pending" },
            cancelIntent: { requestId: "c1", reason: "why" },
          },
        });
        expect((yield* readTask(a, taskId)).completionDelivery).toBeUndefined();
        // Settlement is never claimed before acceptance.
        yield* observeTask(a, taskId, "c1-confirmed-early", { stop: stop("confirmed") });
        expect((yield* readTask(a, taskId)).remoteChild?.stop?.state).toBe("pending");
        const d1 = CommandId.make("peer-task-stop:d1");
        yield* observeTask(a, taskId, "c1-accepted", {
          stop: stop("acknowledged", { destinationCommandId: d1 }),
        });
        const accepted = yield* readTask(a, taskId);
        expect(accepted).toMatchObject({
          result: null,
          completionDelivery: { state: "disposed" },
          remoteChild: { stop: { state: "acknowledged" } },
        });
        expect(accepted.remoteChild?.cancelIntent).toBeUndefined();
        // A late failed attempt's reply cannot take the acceptance back.
        yield* observeTask(a, taskId, "c1-stale", { stop: stop("unconfirmed") });
        expect((yield* readTask(a, taskId)).remoteChild?.stop?.state).toBe("acknowledged");
        // Only its failed execution there makes it uncertain again, and it stays settled for c1.
        yield* observeTask(a, taskId, "c1-failed-execution", {
          observation: snapshotAt(1, { commandId: d1, state: "failed" }),
        });
        yield* observeTask(a, taskId, "c1-unconfirmed", {
          stop: stop("unconfirmed", { destinationCommandId: d1 }),
        });
        yield* observeTask(a, taskId, "c1-reaccepted", {
          stop: stop("acknowledged", { destinationCommandId: d1 }),
        });
        expect((yield* readTask(a, taskId)).remoteChild?.stop?.state).toBe("unconfirmed");
        // A same-key replay records nothing; a changed reason is refused.
        yield* observeTask(a, taskId, "c1-replay", { stop: stop("pending"), cancel: true });
        expect((yield* readTask(a, taskId)).remoteChild).toMatchObject({
          stop: { requestId: "c1", state: "unconfirmed" },
        });
        expect((yield* readTask(a, taskId)).remoteChild?.cancelIntent).toBeUndefined();
        const changed = yield* observeTask(a, taskId, "c1-changed", {
          stop: { requestId: "c1", reason: "another", state: "pending" },
          cancel: true,
        }).pipe(Effect.result);
        expect(changed._tag).toBe("Failure");
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a refused Stop clears its cancel, keeps the wake and is final", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { a } = yield* laptopHarness;
      const taskId = yield* seedAttachedTask(a);
      yield* observeTask(a, taskId, "c1", {
        stop: { requestId: "c1", state: "pending" },
        cancel: true,
      });
      yield* observeTask(a, taskId, "c1-refused", {
        stop: { requestId: "c1", state: "refused", refusal: "policy" },
      });
      yield* observeTask(a, taskId, "c1-late-acceptance", {
        stop: { requestId: "c1", state: "acknowledged" },
      });
      const refused = yield* readTask(a, taskId);
      expect(refused).toMatchObject({
        result: null,
        remoteChild: { stop: { state: "refused", refusal: "policy" } },
      });
      expect(refused.remoteChild?.cancelIntent).toBeUndefined();
      expect(refused.completionDelivery).toBeUndefined();
      // The same key replays without a new Stop.
      yield* observeTask(a, taskId, "c1-replay", {
        stop: { requestId: "c1", state: "pending" },
        cancel: true,
      });
      expect((yield* readTask(a, taskId)).remoteChild?.stop?.state).toBe("refused");
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(
  (["parent Stop", "owed Stop"] as const).flatMap((producer) =>
    (["accepted", "refused"] as const).map((outcome) => ({ producer, outcome })),
  ),
)(
  "a $producer that replaces a cancel's Stop resolves the cancel when $outcome",
  ({ producer, outcome }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { a } = yield* laptopHarness;
        const taskId = yield* seedAttachedTask(a);
        if (producer === "owed Stop")
          yield* a.orchestrator.dispatch({
            type: "delegated_task.remote.complete",
            commandId: CommandId.make("command:seeded-result"),
            parentThreadId,
            taskId,
            status: "completed",
            result: "Done there.",
          });
        const before = (yield* readTask(a, taskId)).completionDelivery;
        yield* observeTask(a, taskId, "c1", {
          stop: { requestId: "c1", state: "pending" },
          cancel: true,
        });
        if (producer === "parent Stop")
          yield* observeTask(a, taskId, "p2", {
            stop: { requestId: "p2", state: "pending" },
            stopResult: { status: "interrupted", result: "Stopped with its parent." },
          });
        else
          yield* a.orchestrator.dispatch({
            type: "delegated_task.remote.stop",
            commandId: CommandId.make("command:owed-stop"),
            parentThreadId,
            taskId,
          });
        const replaced = yield* readTask(a, taskId);
        const current = replaced.remoteChild!.stop!.requestId;
        expect(current).not.toBe("c1");
        expect(replaced.remoteChild?.cancelIntent?.requestId).toBe("c1");
        yield* observeTask(a, taskId, "replacement-outcome", {
          stop:
            outcome === "accepted"
              ? { requestId: current, state: "acknowledged" }
              : { requestId: current, state: "refused", refusal: "runtime_mode" },
        });
        const resolved = yield* readTask(a, taskId);
        expect(resolved.remoteChild?.cancelIntent).toBeUndefined();
        if (producer === "parent Stop") {
          // The parent Stop disposed the wake when it was recorded, as it always has.
          expect(resolved).toMatchObject({
            status: "interrupted",
            completionDelivery: { state: "disposed" },
          });
        } else if (outcome === "accepted") {
          expect(resolved.completionDelivery?.state).toBe("disposed");
        } else {
          expect(before).toBeDefined();
          expect(resolved.completionDelivery).toEqual(before);
        }
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a recorded cancel without its Stop never displaces an unresolved owed Stop", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { a } = yield* laptopHarness;
      const taskId = yield* seedAttachedTask(a);
      yield* a.orchestrator.dispatch({
        type: "delegated_task.remote.complete",
        commandId: CommandId.make("command:seeded-result"),
        parentThreadId,
        taskId,
        status: "completed",
        result: "Done there.",
      });
      yield* a.orchestrator.dispatch({
        type: "delegated_task.remote.stop",
        commandId: CommandId.make("command:owed-stop"),
        parentThreadId,
        taskId,
      });
      // A cancel recorded on its own, as a group cancel's command records each member's.
      const seedIntent = (requestId: string, label: string) =>
        Effect.gen(function* () {
          const task = yield* readTask(a, taskId);
          yield* a.sink.write({
            events: [
              {
                id: EventId.make(`event:seed-intent:${label}`),
                type: "subagent.updated",
                threadId: parentThreadId,
                occurredAt: yield* DateTime.now,
                payload: {
                  ...task,
                  remoteChild: {
                    ...task.remoteChild!,
                    cancelIntent: { requestId, reason: "group" },
                  },
                },
              },
            ],
          });
        });
      yield* seedIntent("i2", "first");
      const owed = (yield* readTask(a, taskId)).remoteChild!.stop!;
      yield* observeTask(a, taskId, "i2", {
        stop: { requestId: "i2", reason: "group", state: "pending" },
        cancel: true,
      });
      expect((yield* readTask(a, taskId)).remoteChild?.stop).toEqual(owed);
      const changed = yield* observeTask(a, taskId, "i2-changed", {
        stop: { requestId: "i2", reason: "other", state: "pending" },
        cancel: true,
      }).pipe(Effect.result);
      expect(changed._tag).toBe("Failure");
      // The owed Stop's acceptance applies the cancel instead.
      yield* observeTask(a, taskId, "owed-accepted", {
        stop: { ...owed, state: "acknowledged" },
      });
      const applied = yield* readTask(a, taskId);
      expect(applied.remoteChild?.cancelIntent).toBeUndefined();
      expect(applied.completionDelivery?.state).toBe("disposed");
      // With no unresolved Stop, an entry still records nothing; recovery records the Stop.
      yield* seedIntent("i3", "second");
      const settled = (yield* readTask(a, taskId)).remoteChild!.stop;
      yield* observeTask(a, taskId, "i3-entry", {
        stop: { requestId: "i3", reason: "group", state: "pending" },
        cancel: true,
      });
      expect((yield* readTask(a, taskId)).remoteChild?.stop).toEqual(settled);
      yield* observeTask(a, taskId, "i3", {
        stop: { requestId: "i3", reason: "group", state: "pending" },
        cancel: true,
        recovery: true,
      });
      expect((yield* readTask(a, taskId)).remoteChild).toMatchObject({
        stop: { requestId: "i3", state: "pending" },
        cancelIntent: { requestId: "i3", reason: "group" },
      });
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "a result before the Stop's acceptance is withdrawn by it after a restart, as a local cancel's",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        // An older box that denies the Stop leaves it unconfirmed, and the result lands first.
        yield* Ref.set(thread.typedOutcomes, false);
        yield* Ref.set(thread.refuseStop, "runtime_mode");
        const taskId = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            const { taskId } = yield* delegateToBox(before);
            const cancel = yield* before.call("task_cancel", { taskId });
            expect(cancel.structuredContent).toMatchObject({ stopState: "unconfirmed" });
            yield* finishThere(thread, "Finished before the Stop was accepted.");
            expect(yield* taskResult(before, taskId)).toMatchObject({ status: "completed" });
            expect(yield* committedWakes(before, taskId)).toBe(1);
            return taskId;
          }),
        );
        // The box accepts once the laptop is back; acceptance takes the wake not yet consumed.
        yield* Ref.set(thread.refuseStop, null);
        const after = yield* makeLaptop(database, offers, linking);
        yield* after.remote.start();
        const accepted = yield* remoteState(
          after,
          taskId,
          (task) => task.remoteChild?.stop?.state === "acknowledged",
        );
        expect(accepted).toMatchObject({
          status: "completed",
          result: "Finished before the Stop was accepted.",
          completionDelivery: { state: "disposed" },
        });
        expect(accepted?.remoteChild?.cancelIntent).toBeUndefined();
        expect(yield* committedWakes(after, taskId)).toBe(0);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect.each(["link removed", "destination offline"] as const)(
  "a task lost before its result was committed still ends after a restart (%s)",
  (after_) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const taskId = yield* Effect.scoped(
          Effect.gen(function* () {
            const before = yield* makeLaptop(database, offers, linking);
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            return (yield* delegateToBox(before)).taskId;
          }),
        );
        // The laptop stopped after recording the loss and before recording the task's end; the
        // cause need not be visible again, as for a thread deleted there and then out of reach.
        const after = yield* makeLaptop(database, offers, linking);
        if (after_ === "link removed") yield* after.links.unlink(box.environmentId);
        else yield* Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere"));
        yield* observeTask(after, taskId, "lost-before-result", { availability: "lost" });
        expect(yield* readTask(after, taskId)).toMatchObject({
          result: null,
          remoteChild: { availability: "lost" },
        });
        yield* after.remote.start();
        expect(yield* taskResult(after, taskId)).toMatchObject({
          status: "failed",
          result:
            "Box can no longer be reached for this task. Whether its work finished there is unknown.",
        });
        expect(yield* committedWakes(after, taskId)).toBe(1);
        expect(yield* after.projections.getOpenRemoteDelegatedTasks).not.toContainEqual({
          parentThreadId,
          taskId,
        });
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a result that arrives while the Stop is unanswered wakes the parent at once", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { thread, a } = yield* laptopHarness;
      const { taskId } = yield* delegateToBox(a);
      yield* Ref.set(thread.holdStop, true);
      const cancelling = yield* a.call("task_cancel", { taskId }).pipe(Effect.forkScoped);
      yield* Deferred.await(thread.stopStarted);
      yield* TestClock.adjust("5 seconds");
      yield* Fiber.join(cancelling);
      // The Stop is still in flight there; the result is observed and owed regardless.
      yield* finishThere(thread, "Finished while the Stop was in flight.");
      expect(yield* taskResult(a, taskId)).toMatchObject({
        status: "completed",
        result: "Finished while the Stop was in flight.",
        remoteChild: { stop: { state: "pending" } },
      });
      expect(yield* committedWakes(a, taskId)).toBe(1);
      // Acceptance then withdraws the wake the parent has not consumed, as a local cancel would.
      yield* Deferred.succeed(thread.releaseStop, undefined);
      const accepted = yield* remoteState(
        a,
        taskId,
        (task) => task.remoteChild?.stop?.state === "acknowledged",
      );
      expect(accepted?.completionDelivery?.state).toBe("disposed");
      expect(yield* committedWakes(a, taskId)).toBe(0);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "a Stop that keeps failing is retried on the follower's backoff, not on each observation",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { thread, a } = yield* laptopHarness;
        // An older box denies the Stop without a typed outcome, so each attempt fails.
        yield* Ref.set(thread.typedOutcomes, false);
        yield* Ref.set(thread.refuseStop, "runtime_mode");
        const { taskId } = yield* delegateToBox(a);
        const cancel = yield* a.call("task_cancel", { taskId });
        expect(cancel.structuredContent).toMatchObject({ stopState: "unconfirmed" });
        const sent = (yield* Ref.get(thread.stopRequests)).length;
        // Observations keep arriving at once; none of them sends the Stop again.
        yield* Ref.set(thread.observationUpdates, 6);
        yield* Deferred.await(thread.observationUpdatesServed);
        yield* remoteState(a, taskId, (task) => (task.remoteChild?.snapshot?.sequence ?? 0) >= 6);
        expect((yield* Ref.get(thread.stopRequests)).length).toBeLessThanOrEqual(sent + 1);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "a failing Stop's retries pause while its parent is archived and resume after reopening",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        // Each Stop retry offers its fiber and waits until the test lets it run.
        const retrying = yield* Queue.unbounded<Fiber.Fiber<unknown, unknown>>();
        const proceed = yield* Queue.unbounded<void>();
        const a = yield* makeLaptop(database, offers).pipe(
          Effect.provideService(
            RemoteDelegation.FollowRetrySchedule,
            Schedule.forever.pipe(
              Schedule.tap(() =>
                Effect.gen(function* () {
                  yield* Queue.offer(retrying, yield* Effect.fiber);
                  yield* Queue.take(proceed);
                }),
              ),
            ),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* Ref.set(thread.typedOutcomes, false);
        yield* Ref.set(thread.refuseStop, "runtime_mode");
        const { taskId } = yield* delegateToBox(a);
        yield* a.call("task_cancel", { taskId });
        yield* remoteState(a, taskId, (task) => task.remoteChild?.stop?.state === "unconfirmed");
        // The cancel's own attempt and the follower's were both refused; the follower's retry waits.
        const retry = yield* Queue.take(retrying);
        expect(yield* Ref.get(thread.stopRequests)).toHaveLength(2);
        yield* a.orchestrator.dispatch({
          type: "thread.archive",
          commandId: CommandId.make("command:archive:laptop-parent"),
          threadId: parentThreadId,
        });
        // Archived, the retry sends nothing and ends instead of retrying again.
        yield* Queue.offer(proceed, undefined);
        const ended = yield* Fiber.await(retry).pipe(
          Effect.as(true),
          Effect.raceFirst(Queue.take(retrying).pipe(Effect.as(false))),
        );
        expect(ended).toBe(true);
        expect(yield* Ref.get(thread.stopRequests)).toHaveLength(2);
        yield* a.orchestrator.dispatch({
          type: "thread.unarchive",
          commandId: CommandId.make("command:unarchive:laptop-parent"),
          threadId: parentThreadId,
        });
        // Reopened, its follower's next look sends the Stop it still owes, refused again.
        yield* finishThere(thread, "Finished while archived.");
        yield* Queue.take(retrying);
        expect(yield* Ref.get(thread.stopRequests)).toHaveLength(3);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

/** The box's Codex instance offers every mode; its Claude instance only asks first. */
const layerBoxModesCatalog = Layer.unwrap(
  Effect.gen(function* () {
    const usual = yield* layerBoxClaudeCatalog.pipe(Layer.build);
    const providers = Context.get(usual, ProviderRegistry.ProviderRegistry);
    return Layer.merge(
      Layer.mock(ProviderRegistry.ProviderRegistry)({
        getProviders: providers.getProviders.pipe(
          Effect.map((listed) =>
            listed.map((provider) =>
              provider.instanceId === boxClaude.instanceId
                ? { ...provider, supportedRuntimeModes: ["approval-required" as const] }
                : provider,
            ),
          ),
        ),
      }),
      Layer.succeedContext(Context.pick(ProviderAdapterRegistry.ProviderAdapterRegistryV2)(usual)),
    );
  }),
);

it.effect(
  "a remote Run group resolves each member's mode from its Color there, as a local group does",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, true, layerBoxModesCatalog, undefined, [
          modelSelection,
          { instanceId: boxClaude.instanceId, model: "claude-sonnet-4-6" },
        ]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        const scope = {
          type: "single",
          reference: { host: "github.com", repository: "example/repo", kind: "issue", number: 11 },
        } as const;
        yield* seedParent(a, { version: 1, scope, provenance: { type: "declared" } });
        const group = (key: string, runtimeMode?: "full-access") => {
          const commandId = CommandId.make(`command:modes:${key}`);
          return a.remote.delegateGroup(
            parentScope as McpInvocationContext.McpThreadInvocationScope,
            {
              task: "Review the plan.",
              prismRole: "reviewer",
              target: { environmentId: box.environmentId, projectId: boxProject },
              ...(runtimeMode === undefined ? {} : { runtimeMode }),
            },
            {
              commandId,
              groupId: NodeId.make(`run-group:${commandId}`),
              key,
              role: "reviewer",
              run: 2,
            },
          );
        };
        // Inherited: the Codex member keeps the parent's mode, the Claude one steps down.
        const members = yield* group("inherited");
        const recorded = (yield* a.threads.getThreadRecords(parentThreadId, ["subagents"]))
          .subagents;
        expect(
          members.map((id) => {
            const launch = recorded.find((task) => task.id === id)!.remoteChild!.launch!;
            return [launch.modelSelection?.instanceId, launch.runtimeMode];
          }),
        ).toEqual([
          [instanceId, "full-access"],
          [boxClaude.instanceId, "approval-required"],
        ]);
        // Without an intent, every member carries the calling run's purpose there.
        for (const id of members) {
          const task = recorded.find((candidate) => candidate.id === id)!;
          expect(task.purpose).toEqual({
            version: 1,
            scope,
            provenance: { type: "parent_run", threadId: parentThreadId, runId: parentRunId },
          });
          expect(task.remoteChild?.launch?.delegatedFrom.purposeLaunch?.purpose).toEqual(
            task.purpose,
          );
        }
        // Explicit: a mode one Color does not offer refuses the whole group before anything is kept.
        const launchesBefore = (yield* Ref.get(thread.launchIds)).length;
        const refused = yield* group("explicit", "full-access").pipe(Effect.flip);
        expect(refused).toMatchObject({ code: "invalid_request" });
        expect(refused.message).toContain("does not offer runtime mode full-access");
        expect(
          (yield* a.threads.getThreadRecords(parentThreadId, ["subagents"])).subagents,
        ).toHaveLength(2);
        expect(yield* Ref.get(thread.launchIds)).toHaveLength(launchesBefore);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("an explicit mode above the link's access refuses a remote Run group before commit", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread, true, layerBoxModesCatalog, undefined, [
        modelSelection,
        { instanceId: boxClaude.instanceId, model: "claude-sonnet-4-6" },
      ]);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "auto");
      yield* seedParent(a);
      const group = (key: string, runtimeMode?: "full-access") => {
        const commandId = CommandId.make(`command:link-modes:${key}`);
        return a.remote.delegateGroup(
          parentScope as McpInvocationContext.McpThreadInvocationScope,
          {
            task: "Review the plan.",
            prismRole: "reviewer",
            target: { environmentId: box.environmentId, projectId: boxProject },
            ...(runtimeMode === undefined ? {} : { runtimeMode }),
          },
          {
            commandId,
            groupId: NodeId.make(`run-group:${commandId}`),
            key,
            role: "reviewer",
            run: 2,
          },
        );
      };
      const refused = yield* group("explicit", "full-access").pipe(Effect.flip);
      expect(refused).toMatchObject({ code: "runtime_mode_escalation_denied" });
      expect((yield* a.threads.getThreadRecords(parentThreadId, ["subagents"])).subagents).toEqual(
        [],
      );
      expect(yield* Ref.get(thread.launchIds)).toEqual([]);
      // Inherited, every member stays within the link's access.
      const members = yield* group("inherited");
      const recorded = (yield* a.threads.getThreadRecords(parentThreadId, ["subagents"])).subagents;
      expect(
        members.map(
          (id) => recorded.find((task) => task.id === id)!.remoteChild!.launch!.runtimeMode,
        ),
      ).toEqual(["auto", "approval-required"]);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect(
  "cancelling the last running member of a Run group still wakes the parent for the others",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { a } = yield* laptopHarness;
        const link = Option.getOrThrow(yield* a.links.get(box.environmentId));
        const commandId = CommandId.make("command:cancelled-last-group");
        const groupId = NodeId.make(`run-group:${commandId}`);
        const members = [0, 1].map((index) => ({
          modelSelection,
          remoteChild: {
            environmentId: box.environmentId,
            label: link.label,
            title: "Concurrent",
            launch: {
              lifecycleVersion: 1 as const,
              requestNamespace: `thread:${laptop.environmentId}:${parentThreadId}`,
              clientRequestId: `delegate-group:${parentThreadId}:concurrent:${index}`,
              linkIdentity: link.launchIdentity,
              capabilities: ["orchestration" as const],
              projectId: boxProject,
              title: "Concurrent",
              modelSelection,
              prismRole: "reviewer" as const,
              runtimeMode: "full-access" as const,
              interactionMode: "default" as const,
              delegatedFrom: {
                environmentId: laptop.environmentId,
                threadId: parentThreadId,
                title: "Laptop parent",
              },
            },
          },
        }));
        yield* a.orchestrator.dispatch({
          type: "delegated_task.remote.group.request",
          commandId,
          parentThreadId,
          parentRunId,
          parentNodeId: parentRootNode,
          groupId,
          task: "Review the plan.",
          driver: ProviderDriverKind.make("remote"),
          members: [members[0]!, members[1]!],
          completionWake: "always",
        });
        const read = a.threads
          .getThreadRecords(parentThreadId, ["subagents"])
          .pipe(
            Effect.map(({ subagents }) => subagents.filter((task) => task.runGroupId === groupId)),
          );
        const [finished, cancelled] = yield* read;
        yield* a.orchestrator.dispatch({
          type: "delegated_task.remote.complete",
          commandId: CommandId.make("command:cancelled-last-group:finished"),
          parentThreadId,
          taskId: finished!.id,
          status: "completed",
          result: "The plan holds.",
        });
        expect((yield* read).map((task) => task.completionDelivery)).toEqual([
          undefined,
          undefined,
        ]);
        yield* a.orchestrator.dispatch({
          type: "delegated_task.remote.complete",
          commandId: CommandId.make("command:cancelled-last-group:cancelled"),
          parentThreadId,
          taskId: cancelled!.id,
          status: "cancelled",
          result: "Cancelled.",
          stoppedThere: "stopped",
        });
        const [first, second] = yield* read;
        expect(["pending", "claimed"]).toContain(first!.completionDelivery?.state);
        expect(second!.completionDelivery).toEqual(first!.completionDelivery);
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

it.effect("a group cancel enters every remote member at once", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { thread, a } = yield* laptopHarness;
      const link = Option.getOrThrow(yield* a.links.get(box.environmentId));
      const commandId = CommandId.make("command:concurrent-group");
      const groupId = NodeId.make(`run-group:${commandId}`);
      const members = [0, 1].map((index) => ({
        modelSelection,
        remoteChild: {
          environmentId: box.environmentId,
          label: link.label,
          title: "Concurrent",
          launch: {
            lifecycleVersion: 1 as const,
            requestNamespace: `thread:${laptop.environmentId}:${parentThreadId}`,
            clientRequestId: `delegate-group:${parentThreadId}:concurrent:${index}`,
            linkIdentity: link.launchIdentity,
            capabilities: ["orchestration" as const],
            projectId: boxProject,
            title: "Concurrent",
            modelSelection,
            prismRole: "reviewer" as const,
            runtimeMode: "full-access" as const,
            interactionMode: "default" as const,
            delegatedFrom: {
              environmentId: laptop.environmentId,
              threadId: parentThreadId,
              title: "Laptop parent",
            },
          },
        },
      }));
      yield* a.orchestrator.dispatch({
        type: "delegated_task.remote.group.request",
        commandId,
        parentThreadId,
        parentRunId,
        parentNodeId: parentRootNode,
        groupId,
        task: "Review the plan.",
        driver: ProviderDriverKind.make("remote"),
        members: [members[0]!, members[1]!],
        completionWake: "always",
      });
      const recorded = (yield* a.threads.getThreadRecords(parentThreadId, [
        "subagents",
      ])).subagents.filter((task) => task.runGroupId === groupId);
      const [launched, unsent] = recorded;
      // One member runs on the box; the other was never sent.
      yield* a.remote.ensureFollowing(parentThreadId, [launched!.id]);
      yield* Deferred.await(thread.launchAccepted);
      yield* remoteState(a, launched!.id, (task) => task.remoteChild?.threadId !== undefined);
      // The launched member's Stop hangs on the box; the clock never moves past its inline wait.
      yield* Ref.set(thread.holdStop, true);
      const cancelling = yield* a
        .call("task_cancel", { taskId: groupId, clientRequestId: "concurrent" })
        .pipe(Effect.forkScoped);
      yield* Deferred.await(thread.stopStarted);
      // The unsent member's entry ran beside the held one and settled it.
      yield* remoteState(a, unsent!.id, (task) => task.status === "cancelled");
      expect(yield* readTask(a, unsent!.id)).toMatchObject({
        groupCancel: { commandId: expect.any(String) },
        remoteChild: { stop: { state: "not_started" } },
      });
      yield* Deferred.succeed(thread.releaseStop, undefined);
      const answered = yield* Fiber.join(cancelling);
      expect(answered.isError, JSON.stringify(answered.content)).toBe(false);
      expect(yield* Ref.get(thread.launchIds)).toHaveLength(1);
    }),
  ).pipe(Effect.provide(layerLoopbackServerTest)),
);
