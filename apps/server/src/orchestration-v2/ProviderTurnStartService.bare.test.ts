import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodePath from "@effect/platform-node/NodePath";
import { layerNoTaskFolders } from "../../testkit/ProviderTurnStartFixtures.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it, vi } from "@effect/vitest";
import {
  CheckpointScopeId,
  ContextHandoffId,
  ContextTransferId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as BareLaunch from "./BareLaunch.ts";
import * as ContextHandoff from "./ContextHandoffService.ts";
import * as EventSink from "./EventSink.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderSessions from "./ProviderSessionManager.ts";
import * as BackgroundCompactionService from "./BackgroundCompactionService.ts";
import * as ProviderTurnStart from "./ProviderTurnStartService.ts";
import * as RunExecution from "./RunExecutionService.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import { ThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import * as ProviderAuth from "../provider/ProviderAuthService.ts";
import * as ContextmdServing from "../contextmd/ContextmdServing.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import { consultationFraming } from "../consultation/consultationFraming.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { layerDelegateLaunchesTest } from "../../testkit/DelegateLaunchesFixtures.ts";

const layerIdAllocator = IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom));

/** External native-runtime and store ports, with the real turn-start owner and projector. */
function harness(
  options: {
    accepted?: boolean;
    rolledBack?: boolean;
    earlierDelivered?: boolean;
    resumeFailure?: boolean;
    missed?: "user" | "mixed";
    fork?: "before-carrier" | "after-carrier";
    driver?: "codex" | "grok";
    bare?: boolean;
    sourceBusy?: boolean;
    steeringSender?: ThreadId;
    /** The thread is a consultation, and this agent or the user sent its messages. */
    consultedBy?: ThreadId | "user";
    sentText?: string;
    /** A provider that cannot truncate, after its newest accepted prompt was rewound. */
    rewind?: { readonly keepsPrompt: boolean; readonly prewarmed: boolean };
  } = {},
) {
  const now = DateTime.makeUnsafe("2026-10-14T00:00:00Z");
  const driver = ProviderDriverKind.make(options.driver ?? "codex");
  const instanceId = ProviderInstanceId.make("bare-history");
  const threadId = ThreadId.make("thread:bare-history");
  const runId = RunId.make("run:bare-history:current");
  const previousId = RunId.make("run:bare-history:previous");
  const attemptId = RunAttemptId.make("attempt:bare-history:current");
  const previousAttempt = RunAttemptId.make("attempt:bare-history:previous");
  const nodeId = NodeId.make("node:bare-history");
  const providerThreadId = ProviderThreadId.make("provider-thread:bare-history");
  const sessionId = ProviderSessionId.make("session:bare-history");
  const selection = { instanceId, model: "test" };
  const bare =
    options.bare === false
      ? undefined
      : {
          additions: [
            {
              type: "skill" as const,
              path: "/named/SKILL.md",
              sha256: "a".repeat(64),
              byteCount: 10,
            },
          ],
        };
  const nativeRef = { driver, nativeId: "bare-native", strength: "strong" as const };
  const freshNativeRef = { ...nativeRef, nativeId: "bare-native-fresh" };
  const providerThread = {
    id: providerThreadId,
    driver,
    providerInstanceId: instanceId,
    providerSessionId: sessionId,
    appThreadId: threadId,
    ownerNodeId: null,
    nativeThreadRef: options.accepted || options.resumeFailure ? nativeRef : null,
    nativeConversationHeadRef: null,
    status: "not_loaded" as const,
    firstRunOrdinal: null,
    lastRunOrdinal: null,
    handoffIds: [],
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
  };
  const run = {
    id: runId,
    threadId,
    ordinal: 2,
    providerInstanceId: instanceId,
    modelSelection: selection,
    providerThreadId,
    userMessageId: MessageId.make("message:bare-history:current"),
    rootNodeId: nodeId,
    activeAttemptId: attemptId,
    status: "starting" as const,
    requestedAt: now,
    startedAt: null,
    completedAt: null,
    checkpointId: null,
    contextHandoffId: null,
  };
  const previousRun = {
    ...run,
    id: previousId,
    ordinal: 1,
    activeAttemptId: previousAttempt,
    status: options.rolledBack
      ? ("rolled_back" as const)
      : options.missed
        ? ("failed" as const)
        : ("completed" as const),
  };
  const attempt = {
    id: attemptId,
    runId,
    rootNodeId: nodeId,
    attemptOrdinal: 1,
    providerInstanceId: instanceId,
    providerThreadId,
    providerTurnId: null,
    reason:
      options.steeringSender === undefined ? ("initial" as const) : ("steering_restart" as const),
    ...(options.steeringSender === undefined
      ? {}
      : {
          requestedBy: {
            createdBy: "agent" as const,
            creationSource: "mcp" as const,
            senderThreadId: options.steeringSender,
          },
        }),
    status: "pending" as const,
    startedAt: null,
    completedAt: null,
  };
  const previousTurn = {
    id: ProviderTurnId.make("turn:bare-history:previous"),
    providerThreadId,
    nodeId: options.earlierDelivered ? NodeId.make("node:earlier") : nodeId,
    runAttemptId: options.earlierDelivered
      ? RunAttemptId.make("attempt:bare-history:earlier")
      : previousAttempt,
    nativeTurnRef: { driver, nativeId: "previous-turn", strength: "strong" as const },
    ordinal: 1,
    status: "completed" as const,
    startedAt: now,
    completedAt: now,
  };
  const author: Pick<
    OrchestrationV2ConversationMessage,
    "createdBy" | "creationSource" | "senderThreadId" | "context"
  > =
    options.consultedBy === undefined || options.consultedBy === "user"
      ? { createdBy: "user", creationSource: "web" }
      : {
          createdBy: "agent",
          creationSource: "mcp",
          senderThreadId: options.consultedBy,
          context: { version: 1, records: [], consultation: true },
        };
  const userItem = {
    id: TurnItemId.make("item:bare-history:missed"),
    threadId,
    runId: previousId,
    nodeId,
    providerThreadId,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 1,
    status: "completed" as const,
    title: null,
    startedAt: now,
    completedAt: now,
    updatedAt: now,
    type: "user_message" as const,
    messageId: MessageId.make("message:missed"),
    inputIntent: "turn_start" as const,
    text: "Missed task exactly\n  keep spaces",
    attachments: [],
    ...author,
  };
  let projection: OrchestrationV2ThreadProjection = {
    thread: {
      id: threadId,
      projectId: ProjectId.make("project:bare-history"),
      title: "Bare history",
      providerInstanceId: instanceId,
      modelSelection: selection,
      ...(bare === undefined ? {} : { bare }),
      coOwners: [],
      createdBy: "user",
      creationSource: "web",
      runtimeMode: "approval-required",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: providerThreadId,
      lineage:
        options.consultedBy === undefined
          ? { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId }
          : {
              parentThreadId: ThreadId.make("thread:bare-history:source"),
              relationshipToParent: "fork",
              rootThreadId: ThreadId.make("thread:bare-history:source"),
              sideChat: true,
              consultation: { openerThreadId: ThreadId.make("thread:opener") },
            },
      forkedFrom: null,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
      createdAt: now,
      updatedAt: now,
    },
    runs: [...(options.accepted || options.missed ? [previousRun] : []), run],
    attempts: [
      ...(options.accepted || options.missed
        ? [
            {
              ...attempt,
              id: previousAttempt,
              runId: previousId,
              attemptOrdinal: options.earlierDelivered ? 2 : 1,
              status: options.earlierDelivered ? ("failed" as const) : ("completed" as const),
              nativeThreadId: nativeRef.nativeId,
            },
          ]
        : []),
      ...(options.earlierDelivered
        ? [
            {
              ...attempt,
              id: RunAttemptId.make("attempt:bare-history:earlier"),
              runId: previousId,
              rootNodeId: NodeId.make("node:earlier"),
              nativeThreadId: nativeRef.nativeId,
              status: "completed" as const,
            },
          ]
        : []),
      attempt,
    ],
    nodes: [
      {
        id: nodeId,
        threadId,
        runId,
        rootNodeId: nodeId,
        parentNodeId: null,
        kind: "root_turn",
        status: "pending",
        countsForRun: true,
        providerThreadId,
        providerTurnId: null,
        nativeItemRef: null,
        runtimeRequestId: null,
        checkpointScopeId: CheckpointScopeId.make("scope:bare-history"),
        startedAt: null,
        completedAt: null,
      },
    ],
    providerThreads: [providerThread],
    providerTurns: options.accepted ? [previousTurn] : [],
    messages: [
      {
        id: run.userMessageId,
        threadId,
        runId,
        nodeId,
        role: "user",
        text: options.sentText ?? "Run the task.",
        attachments: [],
        streaming: false,
        ...author,
        createdAt: now,
        updatedAt: now,
      },
    ],
    checkpointScopes: [
      {
        id: CheckpointScopeId.make("scope:bare-history"),
        threadId,
        runId,
        nodeId,
        parentScopeId: null,
        providerThreadId,
        kind: "root_run",
        ordinalWithinParent: 0,
        advancesAppRunCount: true,
        cwd: "/workspace",
        createdAt: now,
      },
    ],
    turnItems: options.missed
      ? [
          ...(options.earlierDelivered
            ? [
                {
                  ...userItem,
                  id: TurnItemId.make("item:earlier"),
                  nodeId: NodeId.make("node:earlier"),
                  text: "Already delivered",
                },
              ]
            : []),
          userItem,
          ...(options.missed === "mixed"
            ? [
                {
                  ...userItem,
                  id: TurnItemId.make("item:assistant:missed"),
                  type: "assistant_message" as const,
                  streaming: false,
                  text: "Not user input",
                },
              ]
            : []),
        ]
      : [],
    providerSessions: [],
    contextHandoffs: [],
    contextTransfers: [],
    visibleTurnItems: [],
    runtimeRequests: [],
    subagents: [],
    plans: [],
    checkpoints: [],
    updatedAt: now,
  };
  const initialNodes = projection.nodes;
  const sourceThreadId = ThreadId.make("thread:bare-history:source");
  const source: OrchestrationV2ThreadProjection = {
    ...projection,
    providerThreads: [
      {
        ...providerThread,
        appThreadId: sourceThreadId,
        nativeThreadRef: { ...nativeRef, nativeId: "source-native" },
      },
    ],
    runs: [
      previousRun,
      ...(options.sourceBusy
        ? [
            {
              ...previousRun,
              id: RunId.make("source-busy"),
              ordinal: previousRun.ordinal + 1,
              status: "running" as const,
            },
          ]
        : []),
    ],
    attempts: [
      { ...attempt, id: previousAttempt, runId: previousId, nativeThreadId: "source-native" },
    ],
    providerTurns: options.fork === "after-carrier" ? [previousTurn] : [],
  };
  if (options.fork !== undefined) {
    projection = {
      ...projection,
      contextTransfers: [
        {
          id: ContextTransferId.make("transfer:bare-history"),
          type: "fork",
          sourceThreadId,
          targetThreadId: threadId,
          sourcePoint: { threadId: sourceThreadId, runId: previousId },
          basePoint: null,
          sourceProviderInstanceId: instanceId,
          targetProviderInstanceId: instanceId,
          targetRunId: runId,
          status: "pending",
          resolution: null,
          createdBy: "user",
          error: null,
          createdAt: now,
          updatedAt: now,
          consumedAt: null,
        },
      ],
    };
  }
  if (options.rewind !== undefined) {
    const { keepsPrompt, prewarmed } = options.rewind;
    const rewoundRun = {
      ...previousRun,
      id: RunId.make("run:bare-history:rewound"),
      ordinal: 2,
      activeAttemptId: RunAttemptId.make("attempt:bare-history:rewound"),
      status: "rolled_back" as const,
    };
    projection = {
      ...projection,
      providerThreads: [{ ...providerThread, nativeThreadRef: prewarmed ? freshNativeRef : null }],
      runs: [
        { ...previousRun, status: keepsPrompt ? "completed" : "rolled_back" },
        rewoundRun,
        { ...run, ordinal: 3 },
      ],
      attempts: [
        ...projection.attempts,
        {
          ...attempt,
          id: rewoundRun.activeAttemptId,
          runId: rewoundRun.id,
          status: "completed",
          nativeThreadId: nativeRef.nativeId,
        },
      ],
      providerTurns: [
        previousTurn,
        {
          ...previousTurn,
          id: ProviderTurnId.make("turn:bare-history:rewound"),
          runAttemptId: rewoundRun.activeAttemptId,
          ordinal: 2,
        },
      ],
    };
  }
  const delivered: ProviderAdapter.ProviderAdapterTurnInput[] = [];
  const rootRunFailures: RunExecution.RunExecutionStartError[] = [];
  const contextmd = {
    stageSessionInstructions: vi.fn(() =>
      Effect.succeed({
        reservation: "contextmd-reservation",
        text: "UNNAMED_CONTEXTMD_NATIVE_POINTER",
      }),
    ),
    recordInstallations: vi.fn(() => Effect.void),
    nativeSessionRegistered: vi.fn(() => Effect.void),
    attachSessionInstructions: vi.fn(() => Effect.void),
    recordNativeFork: vi.fn(() => Effect.void),
    releaseSessionInstructions: vi.fn(() => Effect.void),
  };
  const additions = vi.fn(() => Effect.succeed("NAMED_BODY"));
  // A failed resume asks for a fresh native session, which a provider must not answer with the old one.
  const ensure = vi.fn(() =>
    Effect.succeed({
      ...providerThread,
      nativeThreadRef: options.resumeFailure || options.rewind ? freshNativeRef : nativeRef,
    }),
  );
  const resume = vi.fn(() =>
    options.resumeFailure
      ? Effect.fail(
          new ProviderAdapter.ProviderAdapterEnsureThreadError({
            driver,
            threadId,
            cause: "native session missing",
          }),
        )
      : Effect.succeed({
          ...providerThread,
          nativeThreadRef: options.rewind ? freshNativeRef : nativeRef,
        }),
  );
  const session: ProviderAdapter.ProviderAdapterSessionRuntime = {
    instanceId,
    driver,
    providerSessionId: sessionId,
    providerSession: {
      id: sessionId,
      driver,
      providerInstanceId: instanceId,
      status: "ready",
      cwd: "/workspace",
      model: null,
      capabilities: options.sourceBusy
        ? {
            ...CodexProviderCapabilities,
            threads: { ...CodexProviderCapabilities.threads, canForkWhileSourceRunning: false },
          }
        : options.rewind
          ? {
              ...CodexProviderCapabilities,
              checkpointing: {
                ...CodexProviderCapabilities.checkpointing,
                providerCanRollbackConversation: false,
              },
            }
          : CodexProviderCapabilities,
      createdAt: now,
      updatedAt: now,
      lastError: null,
    },
    events: Stream.never,
    createdSessions: () => [
      {
        nativeSessionId: nativeRef.nativeId,
        text: "UNNAMED_CONTEXTMD_NATIVE_POINTER",
        site: "open",
      },
    ],
    ensureThread: ensure,
    resumeThread: resume,
    startTurn: (turn) =>
      Effect.sync(() => {
        delivered.push(turn);
      }),
    steerTurn: () => Effect.die("unexpected steering"),
    interruptTurn: () => Effect.die("unexpected interrupt"),
    respondToRuntimeRequest: () => Effect.die("unexpected approval"),
    readThreadSnapshot: () => Effect.die("unexpected snapshot"),
    rollbackThread: () => Effect.die("unexpected rollback"),
    forkThread: () => Effect.succeed({ ...providerThread, nativeThreadRef: nativeRef }),
  };
  const open = vi.fn<ProviderSessions.ProviderSessionManagerV2["Service"]["open"]>(() =>
    Effect.succeed(session),
  );
  const layer = ProviderTurnStart.layer.pipe(
    Layer.provide(layerDelegateLaunchesTest),
    Layer.provide(BackgroundCompactionService.layer),
    Layer.provide(NodePath.layer),
    Layer.provide(
      Layer.mergeAll(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-bare-turn-start-" }).pipe(
          Layer.provide(NodeServices.layer),
        ),
        ServerSettings.layerTest(),
        layerIdAllocator,
        FileSystem.layerNoop({}),
        Layer.mock(BareLaunch.BareLaunch)({ deliveryText: additions }),
        layerNoTaskFolders,
        Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({}),
        Layer.mock(ThreadWorktreeRestore)({
          markSetupPending: () => Effect.void,
          pendingSetup: () => Effect.undefined,
          setupDone: () => Effect.void,
          runSetupOnce: (_worktreePath, setup) => setup,
        }),
        Layer.mock(ContextmdServing.ContextmdServing)(contextmd),
        Layer.mock(ContextHandoff.ContextHandoffServiceV2)({
          prepareProviderHandoff: ({ items: _items, runs: _runs, ...handoff }) =>
            Effect.succeed({
              ...handoff,
              id: ContextHandoffId.make("handoff:bare-history:summary"),
              status: "ready",
              summaryMessageId: null,
              summaryText: "SUMMARY_SUBSTITUTE",
              createdByProviderInstanceId: null,
              updatedAt: handoff.createdAt,
            }),
        }),
        Layer.mock(TurnItemPositionStore.TurnItemPositionStoreV2)({
          allocate: () => Effect.succeed(0),
        }),
        Layer.mock(GitWorkflow.GitWorkflowService)({}),
        Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone }),
        Layer.mock(ProjectStore.ProjectStoreV2)({ get: () => Effect.succeedNone }),
        Layer.mock(ProviderAuth.ProviderAuthService)({
          tryHandlePromptCommand: () => Effect.succeed(false),
        }),
        Layer.mock(RuntimePolicy.RuntimePolicyV2)({
          resolve: () =>
            Effect.succeed({
              ...(bare === undefined ? {} : { bare }),
              runtimeMode: "approval-required",
              interactionMode: "default",
              cwd: "/workspace",
            }),
        }),
        Layer.mock(ProviderSessions.ProviderSessionManagerV2)({
          open,
          holdForTurnStart: (_input, effect) => effect,
          forgetLoadedProviderThread: () => Effect.void,
        }),
        Layer.mock(EventSink.EventSinkV2)({
          writeIfRunCurrent: ({ events }) =>
            Effect.sync(() => {
              for (const event of events)
                projection = ProjectionStore.applyToProjection(projection, event);
              return { committed: true, storedEvents: [] };
            }),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getTurnStartContext: () =>
            Effect.succeed({
              ...projection,
              omittedCompletedRuns: false,
              hasConversation: true,
              routableSubagents: [],
            }),
          getInheritedBackgroundTurnItems: () => Effect.succeed([]),
          getProviderWakeUpIds: () => Effect.succeed(new Set()),
          getRun: (_threadId, id) =>
            Effect.succeed(projection.runs.find((candidate) => candidate.id === id)),
          getProviderSwitchHistory: () => Effect.succeed([userItem]),
          getTurnStartHistory: () => Effect.succeed(projection.turnItems),
          getThreadRecords: (requestedThreadId) =>
            Effect.succeed(requestedThreadId === threadId ? projection : source),
        }),
        Layer.mock(RunExecution.RunExecutionServiceV2)({
          startRootRun: (input) =>
            input.session
              .startTurn({
                appThread: input.appThread,
                threadId,
                runId,
                runOrdinal: input.run.ordinal,
                attemptId,
                rootNodeId: input.rootNode.id,
                providerThread: input.providerThread,
                message: input.message,
                modelSelection: input.modelSelection,
                runtimePolicy: input.runtimePolicy,
                providerTurnOrdinal: input.providerTurnOrdinal,
              })
              .pipe(
                Effect.mapError(
                  (cause) =>
                    new RunExecution.RunExecutionStartError({
                      commandId: input.commandId,
                      runId,
                      cause,
                    }),
                ),
                Effect.tapError((error) => Effect.sync(() => void rootRunFailures.push(error))),
              ),
          forkBaseline: () => Effect.succeed(Effect.void),
        }),
      ),
    ),
  );
  const start = Effect.gen(function* () {
    yield* (yield* ProviderTurnStart.ProviderTurnStartServiceV2).start({ threadId, runId });
  }).pipe(Effect.provide(layer));
  /** Keeps the failed send in history and starts the next one after it. */
  const sendAgain = Effect.suspend(() => {
    const failedId = RunId.make("run:bare-history:failed-send");
    const failedAttempt = RunAttemptId.make("attempt:bare-history:failed-send");
    const failed = projection.runs.at(-1)!;
    projection = {
      ...projection,
      runs: [
        ...projection.runs.slice(0, -1),
        { ...failed, id: failedId, activeAttemptId: failedAttempt },
        { ...run, ordinal: failed.ordinal + 1 },
      ],
      attempts: [
        ...projection.attempts.map((source) =>
          source.id === attemptId ? { ...source, id: failedAttempt, runId: failedId } : source,
        ),
        attempt,
      ],
      nodes: initialNodes,
      turnItems: [],
    };
    return start;
  });
  return {
    delivered,
    rootRunFailures,
    additions,
    ensure,
    resume,
    open,
    contextmd,
    projection: () => projection,
    start,
    sendAgain,
  };
}

it.effect.each([true, false])(
  "urgent restart preserves the selected bare contract, bare=%s",
  (bare) =>
    Effect.gen(function* () {
      const h = harness({ bare, steeringSender: ThreadId.make("sender:urgent-bare-control") });
      yield* h.start;
      expect(h.delivered).toHaveLength(1);
      const text = h.delivered[0]!.message.text;
      if (bare) {
        expect(text).toBe("NAMED_BODY\n\nRun the task.");
        for (const effect of Object.values(h.contextmd)) expect(effect).not.toHaveBeenCalled();
      } else {
        expect(text).toContain(
          "the agent in T3 thread sender:urgent-bare-control interrupted your previous turn",
        );
        expect(text).toContain("were interrupted, not refused");
        expect(text.endsWith("\n\nRun the task.")).toBe(true);
        expect(h.additions).not.toHaveBeenCalled();
      }
      expect(h.projection().messages[0]?.text).toBe("Run the task.");
    }),
);

it.effect.each([
  { accepted: false, rolledBack: false, text: "NAMED_BODY\n\nRun the task." },
  { accepted: true, rolledBack: false, text: "Run the task." },
  { accepted: true, rolledBack: true, text: "NAMED_BODY\n\nRun the task." },
])(
  "bare additions follow the surviving native carrier, accepted=$accepted rolledBack=$rolledBack",
  (scenario) =>
    Effect.gen(function* () {
      const h = harness(scenario);
      yield* h.start;
      expect(h.delivered.map((turn) => turn.message.text)).toEqual([scenario.text]);
      expect(h.delivered[0]?.runtimePolicy.runtimeMode).toBe("approval-required");
      expect(h.projection().messages[0]?.text).toBe("Run the task.");
      expect(h.additions).toHaveBeenCalledTimes(scenario.accepted && !scenario.rolledBack ? 0 : 1);
    }),
);

it.effect(
  "bare recovery without accepted history creates a new native session and composes additions at final delivery",
  () =>
    Effect.gen(function* () {
      const h = harness({ resumeFailure: true });
      yield* h.start;
      expect(h.resume).toHaveBeenCalledOnce();
      expect(h.ensure).toHaveBeenCalledOnce();
      expect(h.delivered.map((turn) => turn.message.text)).toEqual(["NAMED_BODY\n\nRun the task."]);
      expect(h.projection().contextHandoffs).toEqual([]);
    }),
);

it.effect("bare recovery with accepted history refuses a summary substitute", () =>
  Effect.gen(function* () {
    const h = harness({ accepted: true, resumeFailure: true });
    yield* h.start;
    expect(h.projection().runs.at(-1)?.status).toBe("failed");
    expect(h.projection().turnItems.at(-1)).toMatchObject({
      type: "error",
      failure: { message: expect.stringContaining("will not substitute a summary") },
    });
    expect(h.ensure).not.toHaveBeenCalled();
    expect(h.delivered).toEqual([]);
  }),
);

it.effect.each([false, true])(
  "bare rewind that keeps a prompt refuses a summary on every send, prewarmed=%s",
  (prewarmed) =>
    Effect.gen(function* () {
      const h = harness({
        accepted: true,
        driver: "grok",
        rewind: { keepsPrompt: true, prewarmed },
      });
      for (const send of [h.start, h.sendAgain]) {
        yield* send;
        expect(h.projection().runs.at(-1)?.status).toBe("failed");
        expect(h.projection().turnItems).toMatchObject([
          {
            type: "error",
            failure: { message: expect.stringContaining("will not substitute a summary") },
          },
        ]);
      }
      expect(h.projection().contextHandoffs).toEqual([]);
      expect(h.projection().contextTransfers).toEqual([]);
      expect(h.delivered).toEqual([]);
    }),
);

it.effect.each([false, true])(
  "bare rewind to the start sends only the new prompt, prewarmed=%s",
  (prewarmed) =>
    Effect.gen(function* () {
      const h = harness({
        accepted: true,
        driver: "grok",
        rewind: { keepsPrompt: false, prewarmed },
      });
      yield* h.start;
      expect(h.delivered.map((turn) => turn.message.text)).toEqual(["NAMED_BODY\n\nRun the task."]);
      expect(h.projection().contextHandoffs).toEqual([]);
    }),
);

it.effect("bare retry resends only missed user text in order and keeps whitespace", () =>
  Effect.gen(function* () {
    const h = harness({ missed: "user" });
    yield* h.start;
    expect(h.delivered.map((turn) => turn.message.text)).toEqual([
      "NAMED_BODY\n\nMissed task exactly\n  keep spaces\n\nRun the task.",
    ]);
  }),
);

it.effect("bare retry of a two-attempt run excludes the earlier delivered attempt", () =>
  Effect.gen(function* () {
    const h = harness({ missed: "user", accepted: true, earlierDelivered: true });
    yield* h.start;
    expect(h.delivered.map((turn) => turn.message.text)).toEqual([
      "Missed task exactly\n  keep spaces\n\nRun the task.",
    ]);
    expect(h.additions).not.toHaveBeenCalled();
  }),
);

it.effect("bare retry refuses mixed missed history before adapter delivery", () =>
  Effect.gen(function* () {
    const h = harness({ missed: "mixed" });
    // Run execution owns failures after the running write, so start itself succeeds.
    yield* h.start;
    expect(h.rootRunFailures).toMatchObject([
      { cause: { cause: { reason: expect.stringContaining("missed history is not user text") } } },
    ]);
    expect(h.delivered).toEqual([]);
  }),
);

it.effect.each(["before-carrier", "after-carrier"] as const)(
  "native fork %s inherits the correct bare carrier boundary",
  (fork) =>
    Effect.gen(function* () {
      const h = harness({ fork });
      yield* h.start;
      expect(h.delivered.map((turn) => turn.message.text)).toEqual([
        fork === "after-carrier" ? "Run the task." : "NAMED_BODY\n\nRun the task.",
      ]);
      for (const effect of Object.values(h.contextmd)) expect(effect).not.toHaveBeenCalled();
    }),
);

const OPENER = ThreadId.make("thread:opener");
const ROUTE = "/health returned 503. Is this expected?";
it.effect.each([
  { round: "first", options: { fork: "after-carrier" as const }, missed: [] },
  { round: "later", options: { accepted: true }, missed: [] },
  {
    round: "retried",
    options: { missed: "user" as const, accepted: true, earlierDelivered: true },
    missed: ["Missed task exactly\n  keep spaces"],
  },
  {
    round: "first (route)",
    options: { fork: "after-carrier" as const, sentText: ROUTE },
    missed: [],
  },
  { round: "later (route)", options: { accepted: true, sentText: ROUTE }, missed: [] },
])(
  "a bare consultation frames each message its opener sends, $round round",
  ({ options, missed }: { options: Parameters<typeof harness>[0]; missed: string[] }) =>
    Effect.gen(function* () {
      const sent = [...missed, options?.sentText ?? "Run the task."];
      const asked = harness({ ...options, consultedBy: OPENER });
      yield* asked.start;
      expect(asked.delivered.map((turn) => turn.message.text)).toEqual([
        sent.map((text) => `${consultationFraming(OPENER)}\n\n${text}`).join("\n\n"),
      ]);
      const user = harness({ ...options, consultedBy: "user" });
      yield* user.start;
      expect(user.delivered.map((turn) => turn.message.text)).toEqual([sent.join("\n\n")]);
    }),
);

it.effect.each([false, true])(
  "bare Grok bypasses ContextMD lifecycle with named skill body, recovery=%s",
  (resumeFailure) =>
    Effect.gen(function* () {
      const h = harness({ driver: "grok", resumeFailure });
      yield* h.start;
      expect(h.open).toHaveBeenCalledOnce();
      expect(h.open.mock.calls[0]?.[0]).not.toHaveProperty("newSessionInstructions");
      expect(h.delivered.map((turn) => turn.message.text)).toEqual(["NAMED_BODY\n\nRun the task."]);
      for (const effect of Object.values(h.contextmd)) expect(effect).not.toHaveBeenCalled();
    }),
);

it.effect("normal Grok retains native instructions and lifecycle accounting", () =>
  Effect.gen(function* () {
    const h = harness({ driver: "grok", bare: false });
    yield* h.start;
    expect(h.open.mock.calls[0]?.[0].newSessionInstructions).toBe(
      "UNNAMED_CONTEXTMD_NATIVE_POINTER",
    );
    expect(h.delivered.map((turn) => turn.message.text)).toEqual(["Run the task."]);
    expect(h.contextmd.stageSessionInstructions).toHaveBeenCalledOnce();
    expect(h.contextmd.recordInstallations).toHaveBeenCalledOnce();
    expect(h.contextmd.attachSessionInstructions).toHaveBeenCalledOnce();
    expect(h.contextmd.releaseSessionInstructions).toHaveBeenCalledWith("contextmd-reservation");
    expect(h.additions).not.toHaveBeenCalled();
  }),
);

it.effect("normal native forks retain ContextMD accounting", () =>
  Effect.gen(function* () {
    const h = harness({ bare: false, fork: "after-carrier" });
    yield* h.start;
    expect(h.contextmd.recordNativeFork).toHaveBeenCalledOnce();
    expect(h.contextmd.recordNativeFork).toHaveBeenCalledWith(
      expect.objectContaining({
        source: expect.objectContaining({
          nativeThreadRef: expect.objectContaining({ nativeId: "source-native" }),
        }),
        target: expect.objectContaining({
          nativeThreadRef: expect.objectContaining({ nativeId: "bare-native" }),
        }),
      }),
    );
    expect(h.delivered.map((turn) => turn.message.text)).toEqual(["Run the task."]);
  }),
);

it.effect(
  "bare native fork refuses a source that becomes busy before delivery when the provider cannot fork a running source",
  () =>
    Effect.gen(function* () {
      const h = harness({ fork: "after-carrier", sourceBusy: true });
      yield* h.start;
      expect(h.projection().runs.at(-1)?.status).toBe("failed");
      expect(h.projection().turnItems.at(-1)).toMatchObject({
        type: "error",
        failure: { message: expect.stringContaining("will not substitute") },
      });
      expect(h.ensure).not.toHaveBeenCalled();
      expect(h.delivered).toEqual([]);
      for (const effect of Object.values(h.contextmd)) expect(effect).not.toHaveBeenCalled();
    }),
);
