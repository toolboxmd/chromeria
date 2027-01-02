import { assert, describe, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import type { ClientActivityLease } from "@t3tools/contracts/background";
import {
  ContextTransferId,
  AuthSessionId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  RpcClientId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import {
  mergeRemoteSnapshotFirstObservedAt,
  type PeerTaskSnapshot,
} from "@t3tools/contracts/peerTask";
import type { Project } from "@t3tools/contracts/project";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RelayAgentActivityState } from "@t3tools/contracts/relay";
import { isExpiredAgentActivityState } from "@t3tools/shared/agentAwareness";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as Tracer from "effect/Tracer";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as EnvironmentKeys from "../cloud/environmentKeys.ts";
import {
  AGENT_ACTIVITY_PENDING_REMOVALS_SECRET,
  PUBLISH_AGENT_ACTIVITY_SECRET,
  RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
  RELAY_ISSUER_SECRET,
  RELAY_URL_SECRET,
} from "../cloud/config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadForkService from "../orchestration-v2/ThreadForkService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as AgentAwarenessRelay from "./AgentAwarenessRelay.ts";
import mainOracle from "./agentAwarenessMainOracle.59b2d2480e5.json" with { type: "json" };

const THREAD_ID = ThreadId.make("relay-thread");
const SECOND_THREAD_ID = ThreadId.make("relay-thread-2");
const PROJECT_ID = ProjectId.make("relay-project");
const NOW = "2026-09-04T12:00:00.000Z";

function shell(overrides: Partial<OrchestrationV2ThreadShell> = {}): OrchestrationV2ThreadShell {
  return {
    id: THREAD_ID,
    projectId: PROJECT_ID,
    title: "Thread",
    providerInstanceId: ProviderInstanceId.make("codex"),
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test-model" },
    runtimeMode: "full-access",
    interactionMode: "default",
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    createdBy: "user",
    creationSource: "web",
    activeRunId: null,
    latestVisibleMessage: null,
    hasActionableProposedPlan: false,
    itemCount: 0,
    visibleItemCount: 0,
    lastVisitedAt: null,
    deletedAt: null,
    branch: null,
    linkedPullRequest: null,
    status: "running",
    activityRunStatus: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    latestRunId: null,
    latestRunRequestedAt: null,
    latestRunStartedAt: null,
    latestRunCompletedAt: null,
    latestUserMessageAt: null,
    createdAt: DateTime.makeUnsafe(NOW),
    updatedAt: DateTime.makeUnsafe(NOW),
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    snoozedUntil: null,
    snoozedAt: null,
    pinnedAt: null,
    ...overrides,
  };
}

const CHILD_THREAD_ID = ThreadId.make("relay-child-thread");

function waitingChild(
  overrides: Partial<OrchestrationV2ThreadShell> = {},
): OrchestrationV2ThreadShell {
  return shell({
    id: CHILD_THREAD_ID,
    title: "Child",
    lineage: {
      rootThreadId: THREAD_ID,
      parentThreadId: THREAD_ID,
      relationshipToParent: "subagent",
    },
    createdBy: "agent",
    creationSource: "mcp",
    activityRunStatus: "running",
    pendingRuntimeRequest: {
      id: RuntimeRequestId.make("child-request"),
      kind: "command",
      createdAt: DateTime.makeUnsafe(NOW),
    },
    ...overrides,
  });
}

const PublishPayload = Schema.Struct({
  state: Schema.NullOr(RelayAgentActivityState),
  proof: Schema.String,
});
const decodePublishPayload = Schema.decodeUnknownSync(Schema.fromJsonString(PublishPayload));

describe("startup agent activity", () => {
  it("publishes active work and only terminal runs completed after startup", () => {
    const startedAt = DateTime.toEpochMillis(DateTime.makeUnsafe(NOW));
    const oldCompleted = ThreadId.make("old-completed");
    const newCompleted = ThreadId.make("new-completed");
    const oldFailed = ThreadId.make("old-failed");
    const newFailed = ThreadId.make("new-failed");
    const ids = AgentAwarenessRelay.resolveAgentAwarenessRelayActiveThreadIds({
      environmentId: EnvironmentId.make("relay-env"),
      startedAt,
      projects: [{ id: PROJECT_ID, title: "Project" }],
      threads: [
        shell(),
        shell({
          id: oldCompleted,
          status: "completed",
          latestRunCompletedAt: DateTime.makeUnsafe("2026-09-04T11:59:00.000Z"),
        }),
        shell({
          id: newCompleted,
          status: "completed",
          latestRunCompletedAt: DateTime.makeUnsafe("2026-09-04T12:00:01.000Z"),
        }),
        shell({
          id: oldFailed,
          status: "failed",
          latestRunCompletedAt: DateTime.makeUnsafe("2026-09-04T11:59:00.000Z"),
        }),
        shell({
          id: newFailed,
          status: "failed",
          latestRunCompletedAt: DateTime.makeUnsafe("2026-09-04T12:00:01.000Z"),
        }),
        shell({ id: ThreadId.make("idle"), status: "idle" }),
        shell({ id: ThreadId.make("missing-project"), projectId: ProjectId.make("missing") }),
      ],
    });
    assert.deepStrictEqual(ids, [THREAD_ID, newCompleted, newFailed]);
  });
});

const makeTestRelay = Effect.fnUntraced(function* (
  options: {
    readonly respond?: (attempt: number) => Response | Promise<Response>;
    readonly linked?: boolean;
    readonly onSign?: (payload: Readonly<Record<string, unknown>>) => Effect.Effect<void>;
    readonly onProjectRead?: () => void;
    readonly clock?: Clock.Clock;
    readonly readShell?: (threadId: ThreadId) => Effect.Effect<OrchestrationV2ThreadShell | null>;
    readonly getAgentAwarenessSnapshot?: ProjectionStore.ProjectionStoreV2["Service"]["getAgentAwarenessSnapshot"];
    readonly domainEvents?: Stream.Stream<OrchestrationV2DomainEvent>;
    readonly catchUpThreads?: ReadonlyArray<OrchestrationV2ThreadShell>;
    readonly sharedSecrets?: ServerSecretStore.ServerSecretStore["Service"];
    readonly leases?: Ref.Ref<ReadonlyArray<ClientActivityLease>>;
    readonly holdPhoneAlerts?: boolean;
  } = {},
) {
  const layerPlatform = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
  const configContext = yield* Layer.build(
    ServerConfig.layerTest(process.cwd(), {
      prefix: "t3code-agent-awareness-relay-test-",
    }).pipe(Layer.provide(NodeServices.layer)),
  );
  const layerConfig = Layer.succeedContext(configContext);
  const layerSecretStore = ServerSecretStore.layer.pipe(
    Layer.provide(layerConfig),
    Layer.provide(layerPlatform),
  );
  const baseSecrets =
    options.sharedSecrets ??
    (yield* ServerSecretStore.ServerSecretStore.pipe(Effect.provide(layerSecretStore)));
  if (options.sharedSecrets === undefined && options.linked !== false) {
    yield* baseSecrets.set(PUBLISH_AGENT_ACTIVITY_SECRET, new TextEncoder().encode("true"));
    yield* baseSecrets.set(
      RELAY_URL_SECRET,
      new TextEncoder().encode("https://relay.example.test"),
    );
    yield* baseSecrets.set(
      RELAY_ISSUER_SECRET,
      new TextEncoder().encode("https://relay.example.test"),
    );
    yield* baseSecrets.set(
      RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
      new TextEncoder().encode("credential-1"),
    );
  }
  const secretReads: string[] = [];
  const secrets = ServerSecretStore.ServerSecretStore.of({
    ...baseSecrets,
    get: (name) =>
      Effect.sync(() => {
        secretReads.push(name);
      }).pipe(Effect.andThen(baseSecrets.get(name))),
  });
  const currentShell = yield* Ref.make<OrchestrationV2ThreadShell | null>(shell());
  const shellReads: ThreadId[] = [];
  const catchUp = { activitySnapshotReads: 0 };
  const threads: AgentAwarenessRelay.AgentAwarenessSource["threads"] = {
    getAgentAwarenessSnapshot: (threadId, snapshotOptions) =>
      options.getAgentAwarenessSnapshot !== undefined
        ? options.getAgentAwarenessSnapshot(threadId, snapshotOptions).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                if (threadId === undefined) catchUp.activitySnapshotReads += 1;
                else shellReads.push(threadId);
              }),
            ),
            Effect.mapError(
              (cause) =>
                new Orchestrator.OrchestratorProjectionError({
                  threadId: threadId ?? ThreadId.make("thread:shell"),
                  cause,
                }),
            ),
          )
        : threadId === undefined
          ? Effect.sync(() => {
              catchUp.activitySnapshotReads += 1;
              const catchUpThreads = options.catchUpThreads ?? [];
              return {
                threads:
                  snapshotOptions?.rootThreadId === undefined
                    ? catchUpThreads
                    : catchUpThreads.filter(
                        (thread) =>
                          thread.lineage.rootThreadId === snapshotOptions.rootThreadId &&
                          (thread.lineage.relationshipToParent === "subagent" ||
                            thread.lineage.sideChat === true),
                      ),
              };
            })
          : Effect.sync(() => shellReads.push(threadId)).pipe(
              Effect.andThen(options.readShell?.(threadId) ?? Ref.get(currentShell)),
              Effect.map((thread) => ({ threads: thread === null ? [] : [thread] })),
            ),
    streamReactorEvents: () => options.domainEvents ?? Stream.empty,
  };
  const publications: Array<{
    readonly url: string;
    readonly authorization: string | null;
    readonly state: RelayAgentActivityState | null;
    readonly proof: string;
  }> = [];
  const fetch: typeof globalThis.fetch = Object.assign(
    (
      input: Parameters<typeof globalThis.fetch>[0],
      init?: Parameters<typeof globalThis.fetch>[1],
    ) => {
      const body = init?.body;
      if (typeof body !== "string" && !(body instanceof Uint8Array)) {
        return Promise.reject(new Error("Expected a serialized activity publish payload"));
      }
      const payload = decodePublishPayload(
        typeof body === "string" ? body : new TextDecoder().decode(body),
      );
      publications.push({
        url: String(input),
        authorization: new Headers(init?.headers).get("authorization"),
        state: payload.state,
        proof: payload.proof,
      });
      try {
        return Promise.resolve(
          options.respond?.(publications.length) ?? Response.json({ ok: true, deliveries: [] }),
        );
      } catch (error) {
        return Promise.reject(error);
      }
    },
    { preconnect: () => {} },
  );
  const currentProject = yield* Ref.make<Project>({
    id: PROJECT_ID,
    title: "Project",
    workspaceRoot: "/workspace",
    defaultModelSelection: null,
    scripts: [],
    createdAt: NOW,
    updatedAt: NOW,
    deletedAt: null,
  });
  const signingKeyLayer =
    options.onSign === undefined
      ? EnvironmentKeys.layer
      : Layer.effect(
          EnvironmentKeys.EnvironmentSigningKey,
          Effect.gen(function* () {
            const inner = yield* EnvironmentKeys.EnvironmentSigningKey;
            const onSign = options.onSign!;
            return EnvironmentKeys.EnvironmentSigningKey.of({
              publicKey: inner.publicKey,
              sign: (input) => onSign(input.payload).pipe(Effect.andThen(inner.sign(input))),
            });
          }),
        ).pipe(Layer.provide(EnvironmentKeys.layer));
  const projects: AgentAwarenessRelay.AgentAwarenessSource["projects"] = {
    snapshot: Ref.get(currentProject).pipe(
      Effect.map((project) => ({ projects: [project], updatedAt: NOW })),
    ),
    getById: () =>
      Ref.get(currentProject).pipe(
        Effect.tap(() => Effect.sync(() => options.onProjectRead?.())),
        Effect.asSome,
      ),
  };
  const layerSecrets = Layer.succeed(ServerSecretStore.ServerSecretStore, secrets);
  // Fork: a fixed environment id keeps Android alert ids stable across restarts and matches mainOracle.
  const layerIdentity = Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
    getEnvironmentId: Effect.succeed(EnvironmentId.make("relay-environment")),
  });
  const relayBase = AgentAwarenessRelay.makeWithSource({
    threads,
    projects,
    clientLeases: options.leases === undefined ? Effect.succeed([]) : Ref.get(options.leases),
    holdPhoneAlerts: Effect.succeed(options.holdPhoneAlerts ?? true),
  }).pipe(
    Effect.provide(
      Layer.mergeAll(signingKeyLayer, layerIdentity, FetchHttpClient.layer).pipe(
        Layer.provideMerge(layerSecrets),
        Layer.provide(layerConfig),
        Layer.provide(layerPlatform),
      ),
    ),
    Effect.provideService(FetchHttpClient.Fetch, fetch),
    Effect.provide(layerPlatform),
  );
  const relay = yield* options.clock !== undefined
    ? Effect.provideService(relayBase, Clock.Clock, options.clock)
    : relayBase;
  return {
    relay,
    secrets,
    secretReads,
    currentShell,
    currentProject,
    shellReads,
    publications,
    catchUp,
  };
});

describe("AgentAwarenessRelay", () => {
  it.effect.each(["command", "user_input"] as const)(
    "publishes a second top-level %s wait that replaces the first",
    (kind) =>
      Effect.gen(function* () {
        const { relay, currentShell, publications } = yield* makeTestRelay();
        const waitOn = (id: string, at: string) => {
          const time = DateTime.makeUnsafe(at);
          return Ref.set(
            currentShell,
            shell({
              updatedAt: time,
              pendingRuntimeRequest: { id: RuntimeRequestId.make(id), kind, createdAt: time },
            }),
          );
        };
        yield* waitOn("request-a", NOW);
        yield* relay.publishThread(THREAD_ID);
        yield* relay.publishThread(THREAD_ID);
        assert.equal(publications.length, 1);

        yield* waitOn("request-b", "2026-09-04T12:01:00.000Z");
        yield* relay.publishThread(THREAD_ID);
        assert.equal(publications.length, 2);
        assert.equal(publications[1]?.state?.updatedAt, "2026-09-04T12:01:00.000Z");
      }),
  );

  it.effect("publishes the parent as needing approval while its subagent waits", () =>
    Effect.gen(function* () {
      const shells = yield* Ref.make(
        new Map<ThreadId, OrchestrationV2ThreadShell>([
          [THREAD_ID, shell({ status: "running" })],
          [CHILD_THREAD_ID, waitingChild({ pendingRuntimeRequest: null })],
        ]),
      );
      const setShell = (next: OrchestrationV2ThreadShell) =>
        Ref.update(shells, (current) => new Map(current).set(next.id, next));
      const { relay, publications } = yield* makeTestRelay({
        readShell: (threadId) =>
          Ref.get(shells).pipe(Effect.map((current) => current.get(threadId) ?? null)),
      });
      yield* relay.publishThread(THREAD_ID);
      yield* setShell(shell({ status: "completed" }));
      yield* setShell(waitingChild());
      yield* relay.publishThread(CHILD_THREAD_ID);
      assert.equal(publications.length, 2);
      assert.isTrue(publications[1]?.url.includes(`/threads/${THREAD_ID}/`) ?? false);
      assert.equal(publications[1]?.state?.phase, "waiting_for_approval");

      // A rename keeps the same request's alert time, so the phone doesn't re-alert.
      yield* setShell(
        shell({
          status: "completed",
          title: "Renamed thread",
          updatedAt: DateTime.makeUnsafe("2026-09-04T12:01:00.000Z"),
        }),
      );
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 3);
      assert.equal(publications[2]?.state?.threadTitle, "Renamed thread");
      assert.equal(publications[2]?.state?.updatedAt, publications[1]?.state?.updatedAt);

      // A temporary parent input request must not erase the saved child alert timestamp when
      // returning to the still-pending child approval.
      yield* setShell(
        shell({
          status: "running",
          title: "Renamed thread",
          pendingRuntimeRequest: {
            id: RuntimeRequestId.make("parent-temp-input"),
            kind: "user_input",
            createdAt: DateTime.makeUnsafe("2026-09-04T12:02:00.000Z"),
            blocking: true,
            userOnly: false,
          },
          updatedAt: DateTime.makeUnsafe("2026-09-04T12:02:00.000Z"),
        }),
      );
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 4);
      assert.equal(publications[3]?.state?.phase, "waiting_for_input");
      assert.equal(publications[3]?.state?.updatedAt, "2026-09-04T12:02:00.000Z");

      yield* setShell(
        shell({
          status: "completed",
          title: "Renamed thread",
          pendingRuntimeRequest: null,
          updatedAt: DateTime.makeUnsafe("2026-09-04T12:03:00.000Z"),
        }),
      );
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 5);
      assert.equal(publications[4]?.state?.phase, "waiting_for_approval");
      assert.equal(publications[4]?.state?.updatedAt, publications[1]?.state?.updatedAt);

      // A second child's approval temporarily takes over the parent's alert.
      const later = DateTime.makeUnsafe("2026-09-04T12:04:00.000Z");
      const sibling = waitingChild({
        id: SECOND_THREAD_ID,
        updatedAt: later,
        pendingRuntimeRequest: {
          id: RuntimeRequestId.make("sibling-request"),
          kind: "command",
          createdAt: later,
        },
      });
      yield* setShell(sibling);
      yield* relay.publishThread(SECOND_THREAD_ID);
      assert.equal(publications[5]?.state?.updatedAt, DateTime.formatIso(later));
      yield* setShell({ ...sibling, activityRunStatus: null, pendingRuntimeRequest: null });
      yield* relay.publishThread(SECOND_THREAD_ID);
      assert.equal(publications[6]?.state?.phase, "waiting_for_approval");
      assert.equal(publications[6]?.state?.updatedAt, publications[1]?.state?.updatedAt);

      yield* setShell(waitingChild({ pendingRuntimeRequest: null }));
      yield* relay.publishThread(CHILD_THREAD_ID);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.equal(publications.length, 8);
      assert.equal(publications[7]?.state?.phase, "completed");
    }),
  );

  it.effect("an approval follows its thread to a captain", () =>
    Effect.gen(function* () {
      const captainId = ThreadId.make("relay-captain");
      const approval = { status: "completed" as const };
      const own = { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null };
      const under = {
        rootThreadId: captainId,
        parentThreadId: captainId,
        relationshipToParent: "subagent" as const,
      };
      const shells = yield* Ref.make(
        new Map<ThreadId, OrchestrationV2ThreadShell>([
          [THREAD_ID, shell(approval)],
          [CHILD_THREAD_ID, waitingChild()],
          [
            captainId,
            shell({
              ...approval,
              id: captainId,
              lineage: { ...own, rootThreadId: captainId },
              captain: { promotedAt: NOW },
            }),
          ],
        ]),
      );
      const setShell = (next: OrchestrationV2ThreadShell) =>
        Ref.update(shells, (current) => new Map(current).set(next.id, next));
      const { relay, publications } = yield* makeTestRelay({
        readShell: (threadId) =>
          Ref.get(shells).pipe(Effect.map((current) => current.get(threadId) ?? null)),
      });
      const last = (id: ThreadId) =>
        publications.findLast(({ url }) => url.includes(`/threads/${id}/`))?.state?.phase ?? null;
      yield* relay.publishThread(CHILD_THREAD_ID);
      yield* relay.drain;
      assert.equal(last(THREAD_ID), "waiting_for_approval");
      const child = waitingChild();
      yield* setShell(shell({ ...approval, lineage: under }));
      yield* setShell({ ...child, lineage: { ...child.lineage, rootThreadId: captainId } });
      yield* relay.publishThread(THREAD_ID);
      yield* relay.publishThread(CHILD_THREAD_ID);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.equal(last(captainId), "waiting_for_approval");
    }),
  );

  it.effect("alerts once while a finished subagent waits on the user to act", () =>
    Effect.gen(function* () {
      const login = { taskId: "login", kind: "command" as const, awaited: true as const };
      const shells = yield* Ref.make(
        new Map<ThreadId, OrchestrationV2ThreadShell>([
          [
            THREAD_ID,
            shell({
              status: "completed",
              pendingBackgroundTasks: [
                { taskId: "child", kind: "subagent", childThreadId: CHILD_THREAD_ID },
              ],
            }),
          ],
          [CHILD_THREAD_ID, waitingChild({ activityRunStatus: null, pendingRuntimeRequest: null })],
        ]),
      );
      const setChild = (overrides: Partial<OrchestrationV2ThreadShell>) =>
        Ref.update(shells, (current) =>
          new Map(current).set(
            CHILD_THREAD_ID,
            waitingChild({ activityRunStatus: null, pendingRuntimeRequest: null, ...overrides }),
          ),
        );
      const { relay, publications } = yield* makeTestRelay({
        readShell: (threadId) =>
          Ref.get(shells).pipe(Effect.map((current) => current.get(threadId) ?? null)),
      });
      yield* relay.publishThread(THREAD_ID);
      yield* setChild({ pendingBackgroundTasks: [{ ...login, needsUserAction: true }] });
      yield* relay.publishThread(CHILD_THREAD_ID);
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "waiting_for_input"],
      );

      // Roster churn on the same wait does not alert again.
      yield* setChild({
        pendingBackgroundTasks: [
          { ...login, needsUserAction: true },
          { taskId: "dev", kind: "command" },
        ],
        updatedAt: DateTime.makeUnsafe("2026-09-04T12:01:00.000Z"),
      });
      yield* relay.publishThread(CHILD_THREAD_ID);
      assert.equal(publications.length, 2);

      // A newer mark behind the first one in the roster is a new wait and alerts again.
      yield* setChild({
        pendingBackgroundTasks: [
          { ...login, needsUserAction: true, needsUserActionAt: "2026-09-04T12:00:10.000Z" },
          {
            taskId: "dev",
            kind: "command",
            awaited: true,
            needsUserAction: true,
            needsUserActionAt: "2026-09-04T12:00:20.000Z",
          },
        ],
        updatedAt: DateTime.makeUnsafe("2026-09-04T12:02:00.000Z"),
      });
      yield* relay.publishThread(CHILD_THREAD_ID);
      assert.equal(publications.length, 3);
      assert.equal(publications[2]?.state?.phase, "waiting_for_input");
      assert.equal(publications[2]?.state?.updatedAt, "2026-09-04T12:02:00.000Z");

      yield* setChild({ pendingBackgroundTasks: [] });
      yield* relay.publishThread(CHILD_THREAD_ID);
      assert.equal(publications.length, 4);
      assert.equal(publications[3]?.state?.phase, "running");
    }),
  );

  it.effect("publishes the parent as needing input when its subagent raises a secret card", () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe(NOW);
      const child = waitingChild({
        pendingRuntimeRequest: {
          id: RuntimeRequestId.make("child-secret-card"),
          kind: "user_input",
          createdAt: now,
          blocking: true,
          userOnly: true,
        },
      });
      const parent = shell({ status: "completed" });
      const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const pulls = yield* Queue.unbounded<void>();
      const { relay, publications } = yield* makeTestRelay({
        readShell: (threadId) => Effect.succeed(threadId === child.id ? child : parent),
        domainEvents: Stream.fromEffectRepeat(
          Queue.offer(pulls, undefined).pipe(Effect.andThen(Queue.take(events))),
        ),
      });
      yield* relay.start();
      yield* Queue.take(pulls);
      const runId = RunId.make("run:child-secret-card");
      // Recording a secret card emits only this event for the child.
      yield* Queue.offer(events, {
        id: EventId.make("event:child-secret-card"),
        type: "turn-item.updated",
        threadId: CHILD_THREAD_ID,
        runId,
        occurredAt: now,
        payload: {
          id: TurnItemId.make("child-secret-card"),
          threadId: CHILD_THREAD_ID,
          runId,
          nodeId: NodeId.make("node:child-secret-card"),
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "waiting",
          title: "SMS code",
          startedAt: now,
          completedAt: null,
          updatedAt: now,
          type: "secret_request",
          label: "SMS code",
          reason: "The agent needs the code.",
          secretStatus: "pending",
        },
      });
      yield* Queue.take(pulls);
      yield* relay.drain;
      assert.equal(publications.length, 1);
      assert.isTrue(publications[0]?.url.includes(`/threads/${THREAD_ID}/`) ?? false);
      assert.equal(publications[0]?.state?.phase, "waiting_for_input");
    }),
  );

  it.effect("asks the user what a captain left open once its turn is over", () =>
    Effect.gen(function* () {
      const captain = (overrides: Partial<OrchestrationV2ThreadShell>) =>
        shell({ captain: { promotedAt: NOW }, ...overrides });
      const child = waitingChild({
        pendingRuntimeRequest: {
          id: RuntimeRequestId.make("child-question"),
          kind: "user_input",
          createdAt: DateTime.makeUnsafe(NOW),
          blocking: true,
        },
      });
      const parent = yield* Ref.make(captain({ activityRunStatus: "running" }));
      const { relay, publications } = yield* makeTestRelay({
        readShell: (threadId) => (threadId === child.id ? Effect.succeed(child) : Ref.get(parent)),
      });
      yield* relay.publishThread(THREAD_ID);
      yield* relay.publishThread(CHILD_THREAD_ID);
      assert.deepEqual(
        publications.map(({ state }) => state?.phase),
        ["running"],
      );

      yield* Ref.set(
        parent,
        captain({
          status: "completed",
          latestRunCompletedAt: DateTime.makeUnsafe("2026-09-04T12:01:00.000Z"),
          latestRunQuiet: true,
        }),
      );
      yield* relay.publishThread(THREAD_ID);
      assert.isTrue(publications.at(-1)?.url.includes(`/threads/${THREAD_ID}/`) ?? false);
      assert.equal(publications.at(-1)?.state?.phase, "waiting_for_input");

      // The captain's next turn does not take the question back, or its end would ring again.
      yield* Ref.set(parent, captain({ activityRunStatus: "running" }));
      yield* relay.publishThread(THREAD_ID);
      assert.lengthOf(publications, 2);
    }),
  );

  it.effect("reads a tool completion only when it can end background work", () =>
    Effect.gen(function* () {
      const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const pulls = yield* Queue.unbounded<void>();
      const { relay, shellReads, currentShell, publications } = yield* makeTestRelay({
        domainEvents: Stream.fromEffectRepeat(
          Queue.offer(pulls, undefined).pipe(Effect.andThen(Queue.take(events))),
        ),
      });
      yield* relay.start();
      yield* Queue.take(pulls);
      const send = (event: OrchestrationV2DomainEvent) =>
        Queue.offer(events, event).pipe(
          Effect.andThen(Queue.take(pulls)),
          Effect.andThen(relay.drain),
        );
      const now = yield* DateTime.now;
      const runId = RunId.make("run:foreground");
      const base = { threadId: THREAD_ID, occurredAt: now };
      const tool = {
        ...base,
        id: EventId.make("event:command"),
        type: "turn-item.updated",
        payload: {
          id: TurnItemId.make("command"),
          type: "command_execution",
          threadId: THREAD_ID,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          title: null,
          input: "pwd",
          status: "completed",
          startedAt: now,
          completedAt: now,
          updatedAt: now,
        },
      } satisfies OrchestrationV2DomainEvent;
      const run = {
        ...base,
        id: EventId.make("event:running"),
        type: "run.updated",
        payload: {
          id: runId,
          threadId: THREAD_ID,
          ordinal: 1,
          providerInstanceId: ProviderInstanceId.make("codex"),
          modelSelection: shell().modelSelection,
          providerThreadId: null,
          userMessageId: MessageId.make("message:run"),
          rootNodeId: null,
          activeAttemptId: null,
          status: "running",
          requestedAt: now,
          startedAt: now,
          completedAt: null,
          checkpointId: null,
          contextHandoffId: null,
        },
      } satisfies OrchestrationV2DomainEvent;
      yield* send(tool);
      assert.lengthOf(shellReads, 1);
      yield* send(run);
      yield* send(tool);
      assert.lengthOf(shellReads, 2);
      yield* send({ ...run, payload: { ...run.payload, status: "completed", completedAt: now } });
      yield* Ref.set(currentShell, shell({ status: "completed" }));
      yield* send(tool);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.equal(publications.at(-1)?.state?.phase, "completed");
    }),
  );

  it.effect("coalesces queued updates and reruns a thread dirtied during publishing", () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const rerunStarted = yield* Deferred.make<void>();
      const releaseRerun = yield* Deferred.make<void>();
      const processed: Array<{ threadId: ThreadId; revision: number }> = [];
      let revision = 1;
      const worker = yield* AgentAwarenessRelay.makeAgentAwarenessPublishWorker((threadId) =>
        Effect.gen(function* () {
          const currentRevision = revision;
          const index = processed.length;
          processed.push({ threadId, revision: currentRevision });
          if (index === 0) {
            yield* Deferred.succeed(started, undefined);
            yield* Deferred.await(release);
          } else if (threadId === THREAD_ID) {
            yield* Deferred.succeed(rerunStarted, undefined);
            yield* Deferred.await(releaseRerun);
          }
        }),
      );
      yield* worker.enqueue(THREAD_ID);
      yield* Deferred.await(started);
      revision = 2;
      for (let i = 0; i < 100; i++) {
        yield* worker.enqueue(SECOND_THREAD_ID);
        yield* worker.enqueue(THREAD_ID);
      }
      const drained = yield* Deferred.make<void>();
      const draining = yield* worker.drain.pipe(
        Effect.andThen(Deferred.succeed(drained, undefined)),
        Effect.forkChild,
      );
      yield* Deferred.succeed(release, undefined);
      yield* Deferred.await(rerunStarted);
      assert.isFalse(yield* Deferred.isDone(drained));
      yield* Deferred.succeed(releaseRerun, undefined);
      yield* Fiber.join(draining);
      assert.deepEqual(processed, [
        { threadId: THREAD_ID, revision: 1 },
        { threadId: SECOND_THREAD_ID, revision: 2 },
        { threadId: THREAD_ID, revision: 2 },
      ]);
    }),
  );

  it.effect("deduplicates state and republishes title changes", () =>
    Effect.gen(function* () {
      const { relay, currentShell, publications } = yield* makeTestRelay();
      yield* relay.publishThread(THREAD_ID);
      yield* Ref.set(
        currentShell,
        shell({ updatedAt: DateTime.makeUnsafe("2026-09-04T13:00:00Z") }),
      );
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 1);
      yield* Ref.set(currentShell, shell({ title: "Renamed thread" }));
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 2);
      assert.equal(publications[1]?.state?.threadTitle, "Renamed thread");
    }),
  );

  it.effect(
    "re-publishes a long running thread every few minutes so its card never goes stale",
    () =>
      Effect.gen(function* () {
        const { relay, publications } = yield* makeTestRelay({
          respond: (attempt) =>
            attempt === 3
              ? new Response("unavailable", { status: 503 })
              : Response.json({ ok: true, deliveries: [] }),
        });
        yield* relay.start();
        yield* relay.publishThread(THREAD_ID);
        assert.equal(publications.length, 1);

        yield* TestClock.adjust("3 minutes");
        yield* relay.drain;
        assert.equal(publications.length, 1);

        yield* TestClock.adjust("1 minute");
        yield* relay.drain;
        assert.equal(publications.length, 2);
        assert.equal(publications[1]?.state?.phase, "running");
        assert.notEqual(publications[1]?.state?.updatedAt, publications[0]?.state?.updatedAt);

        // A heartbeat the relay rejects is retried, not left for the next sweep.
        yield* TestClock.adjust("4 minutes");
        yield* relay.drain;
        assert.equal(publications.length, 3);
        yield* TestClock.adjust("1 second");
        yield* relay.drain;
        assert.equal(publications.length, 4);
        assert.equal(publications[3]?.state?.phase, "running");
      }),
  );

  it.effect(
    "re-reads a waiting thread without repeating its alert, so renames still reach it",
    () =>
      Effect.gen(function* () {
        const { relay, currentShell, currentProject, publications } = yield* makeTestRelay();
        yield* relay.start();
        yield* Ref.set(
          currentShell,
          shell({
            pendingRuntimeRequest: {
              id: RuntimeRequestId.make("parent-request"),
              kind: "command",
              createdAt: DateTime.makeUnsafe(NOW),
            },
          }),
        );
        yield* relay.publishThread(THREAD_ID);
        assert.equal(publications[0]?.state?.phase, "waiting_for_approval");
        const before = publications.length;
        // A model pick moves the thread's time without changing the wait.
        yield* Ref.update(currentShell, (thread) =>
          thread === null
            ? null
            : {
                ...thread,
                modelSelection: { ...thread.modelSelection, model: "new-model" },
                updatedAt: DateTime.makeUnsafe("2026-09-04T12:00:00.013Z"),
              },
        );
        yield* TestClock.adjust("12 minutes");
        yield* relay.drain;
        assert.equal(publications.length, before);

        // A project rename emits no thread event; the sweep picks it up with the wait's own time.
        yield* Ref.update(currentProject, (project) => ({ ...project, title: "Renamed project" }));
        yield* TestClock.adjust("4 minutes");
        yield* relay.drain;
        assert.equal(publications.length, before + 1);
        assert.equal(publications[before]?.state?.projectTitle, "Renamed project");
        assert.equal(publications[before]?.state?.updatedAt, publications[0]?.state?.updatedAt);
      }),
  );

  it.effect("publishes a tombstone when a completed thread is settled through a domain event", () =>
    Effect.gen(function* () {
      const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const pulls = yield* Queue.unbounded<void>();
      const { relay, currentShell, publications } = yield* makeTestRelay({
        domainEvents: Stream.fromEffectRepeat(
          Queue.offer(pulls, undefined).pipe(Effect.andThen(Queue.take(events))),
        ),
      });
      yield* relay.start();
      yield* Queue.take(pulls);
      yield* relay.publishThread(THREAD_ID);
      const terminal = shell({ status: "completed" });
      yield* Ref.set(currentShell, terminal);
      yield* relay.publishThread(THREAD_ID);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.equal(publications[1]?.state?.phase, "completed");

      const now = yield* DateTime.now;
      const settled = {
        ...terminal,
        settledOverride: "settled" as const,
        settledAt: now,
        lastVisitedAt: null,
      };
      yield* Ref.set(currentShell, settled);
      yield* Queue.offer(events, {
        id: EventId.make("event:settled"),
        type: "thread.settled",
        threadId: THREAD_ID,
        occurredAt: now,
        payload: settled,
      });
      yield* Queue.take(pulls);
      yield* relay.drain;
      assert.equal(publications.length, 2);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.equal(publications.length, 3);
      assert.equal(publications[2]?.state, null);
    }),
  );

  it.effect("holds a completion through a continuation gap, then publishes it once", () =>
    Effect.gen(function* () {
      const { relay, currentShell, publications } = yield* makeTestRelay();
      yield* relay.publishThread(THREAD_ID);
      yield* Ref.set(currentShell, shell({ status: "completed" }));
      yield* relay.publishThread(THREAD_ID);
      yield* Ref.set(currentShell, shell());
      yield* relay.publishThread(THREAD_ID);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running"],
      );

      yield* Ref.set(currentShell, shell({ status: "completed" }));
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 1);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "completed"],
      );
    }),
  );

  it.effect("publishes a side chat's result but not its running state", () =>
    Effect.gen(function* () {
      const { relay, currentShell, publications } = yield* makeTestRelay();
      const sideChat = (overrides: Partial<OrchestrationV2ThreadShell> = {}) =>
        shell({
          lineage: {
            rootThreadId: SECOND_THREAD_ID,
            parentThreadId: SECOND_THREAD_ID,
            relationshipToParent: "fork",
            sideChat: true,
          },
          ...overrides,
        });
      const latestRunCompletedAt = DateTime.makeUnsafe(NOW);
      const publish = Effect.fnUntraced(function* (next: OrchestrationV2ThreadShell) {
        yield* Ref.set(currentShell, next);
        yield* relay.publishThread(THREAD_ID);
        yield* TestClock.adjust("5 seconds");
        yield* relay.drain;
      });
      const completed = sideChat({ status: "completed", latestRunCompletedAt });
      const resumed = sideChat({ activeRunId: RunId.make("next-run") });
      const resumeDuringHold = Effect.gen(function* () {
        yield* Ref.set(currentShell, completed);
        yield* relay.publishThread(THREAD_ID);
        yield* publish(resumed);
      });
      yield* publish(sideChat());
      // The relay never saw a result that is still held, so its next run has nothing to clear.
      yield* resumeDuringHold;
      assert.equal(publications.length, 0);
      yield* publish(completed);
      // Its next run clears the result at once, so even a quick one alerts again.
      yield* Ref.set(currentShell, resumed);
      yield* relay.publishThread(THREAD_ID);
      yield* resumeDuringHold;
      yield* publish(sideChat({ status: "failed", latestRunCompletedAt }));
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase ?? null),
        ["completed", null, "failed"],
      );
    }),
  );

  it.effect.each([
    { child: "a consultation's approval", consultation: true, kind: "command" as const },
    { child: "a consultation's question", consultation: true, kind: "user_input" as const },
    { child: "a subagent's approval", consultation: false, kind: "command" as const },
  ])("alerts $child through its parent, and no result of the child", ({ consultation, kind }) =>
    Effect.gen(function* () {
      const parent = shell({
        status: "completed",
        latestRunId: RunId.make("parent-run"),
        latestRunCompletedAt: DateTime.makeUnsafe("2026-09-04T12:00:01.000Z"),
      });
      const shells = yield* Ref.make(new Map([[THREAD_ID, parent]]));
      const { relay, publications } = yield* makeTestRelay({
        readShell: (threadId) =>
          Ref.get(shells).pipe(Effect.map((current) => current.get(threadId) ?? null)),
      });
      const publish = Effect.fnUntraced(function* (next: OrchestrationV2ThreadShell) {
        yield* Ref.update(shells, (current) => new Map(current).set(next.id, next));
        yield* relay.publishThread(next.id);
        yield* TestClock.adjust("5 seconds");
        yield* relay.drain;
      });
      const child = (overrides: Partial<OrchestrationV2ThreadShell>) =>
        waitingChild({
          ...(consultation
            ? {
                lineage: {
                  rootThreadId: THREAD_ID,
                  parentThreadId: THREAD_ID,
                  relationshipToParent: "fork",
                  sideChat: true,
                  consultation: { openerThreadId: SECOND_THREAD_ID },
                },
              }
            : {}),
          latestRunId: RunId.make("child-run"),
          ...overrides,
        });
      const request = {
        id: RuntimeRequestId.make("child-request"),
        kind,
        createdAt: DateTime.makeUnsafe(NOW),
      };
      yield* publish(parent);
      yield* publish(child({ pendingRuntimeRequest: request }));
      yield* publish(child({ pendingRuntimeRequest: request }));
      yield* publish(child({ pendingRuntimeRequest: null }));
      yield* publish(
        child({
          pendingRuntimeRequest: null,
          activityRunStatus: null,
          status: "completed",
          latestRunCompletedAt: DateTime.makeUnsafe("2026-09-04T12:00:30.000Z"),
        }),
      );
      // Clearing a request shows the parent's own state again, the same for both kinds of child.
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase ?? null),
        [
          "completed",
          kind === "user_input" ? "waiting_for_input" : "waiting_for_approval",
          "completed",
        ],
      );
      assert.isTrue(
        publications.every((publication) => publication.url.includes(`/threads/${THREAD_ID}/`)),
      );
    }),
  );

  it.effect("still publishes a completion when the thread settles during the hold", () =>
    Effect.gen(function* () {
      const { relay, currentShell, publications } = yield* makeTestRelay();
      yield* relay.publishThread(THREAD_ID);
      const completed = shell({ status: "completed" });
      yield* Ref.set(currentShell, completed);
      yield* relay.publishThread(THREAD_ID);
      yield* Ref.set(currentShell, {
        ...completed,
        settledOverride: "settled",
        settledAt: yield* DateTime.now,
        lastVisitedAt: null,
      });
      yield* relay.publishThread(THREAD_ID);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase ?? null),
        ["running", "completed"],
      );

      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase ?? null),
        ["running", "completed", null],
      );
    }),
  );

  it.effect("retries a failed completion even after the thread settles", () =>
    Effect.gen(function* () {
      const { relay, currentShell, publications } = yield* makeTestRelay({
        respond: (attempt) =>
          attempt === 2
            ? new Response("unavailable", { status: 503 })
            : Response.json({ ok: true, deliveries: [] }),
      });
      yield* relay.publishThread(THREAD_ID);
      const completed = shell({ status: "completed" });
      yield* Ref.set(currentShell, completed);
      yield* relay.publishThread(THREAD_ID);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      yield* Ref.set(currentShell, {
        ...completed,
        settledOverride: "settled",
        settledAt: yield* DateTime.now,
        lastVisitedAt: null,
      });
      yield* TestClock.adjust("1 second");
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase ?? null),
        ["running", "completed", "completed"],
      );

      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.equal(publications.at(-1)?.state ?? null, null);
    }),
  );

  it.effect("stops publishing after the relay rejects the link until it is relinked", () =>
    Effect.gen(function* () {
      let rejectLink = true;
      const { relay, secrets, publications } = yield* makeTestRelay({
        respond: () =>
          rejectLink
            ? Response.json(
                {
                  _tag: "RelayAuthInvalidError",
                  code: "auth_invalid",
                  reason: "not_authorized",
                  traceId: "trace",
                },
                { status: 401 },
              )
            : Response.json({ ok: true, deliveries: [] }),
      });
      yield* relay.publishThread(THREAD_ID);
      yield* TestClock.adjust("10 minutes");
      yield* relay.publishThread(THREAD_ID);
      yield* relay.drain;
      assert.equal(publications.length, 1);

      rejectLink = false;
      yield* secrets.set(
        RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
        new TextEncoder().encode("credential-2"),
      );
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 2);
    }),
  );

  it.effect.each(["completed", "failed"] as const)(
    "alerts once per %s run when the thread's model changes",
    (status) =>
      Effect.gen(function* () {
        const { relay, currentShell, publications } = yield* makeTestRelay();
        const publish = Effect.fnUntraced(function* (thread: OrchestrationV2ThreadShell) {
          yield* Ref.set(currentShell, thread);
          yield* relay.publishThread(THREAD_ID);
          yield* TestClock.adjust("5 seconds");
          yield* relay.drain;
        });
        yield* relay.publishThread(THREAD_ID);
        const finished = shell({ status, latestRunId: RunId.make("first") });
        yield* publish(finished);
        const switched = {
          ...finished,
          modelSelection: { ...finished.modelSelection, model: "new-model" },
        };
        yield* publish(switched);
        const results = () => publications.filter((p) => p.state?.phase === status);
        assert.equal(results().length, 1);

        // The next run can finish before the relay observes its running phase.
        yield* publish({ ...switched, latestRunId: RunId.make("second") });
        assert.equal(results().length, 2);
        assert.equal(results()[1]?.state?.modelTitle, "new-model");
      }),
  );

  it.effect("pauses all publishing for the relay's retry-after, then publishes once", () =>
    Effect.gen(function* () {
      let rateLimited = false;
      const { relay, currentShell, publications } = yield* makeTestRelay({
        respond: () =>
          rateLimited
            ? Response.json(
                {
                  _tag: "RelayAgentActivityPublishRateLimitedError",
                  code: "agent_activity_publish_rate_limited",
                  retryAfterSeconds: 60,
                  traceId: "trace",
                },
                { status: 429 },
              )
            : Response.json({ ok: true, deliveries: [] }),
      });
      const completed = (id: string, at: DateTime.Utc) =>
        shell({
          status: "completed",
          latestRunId: RunId.make(id),
          latestRunCompletedAt: at,
          updatedAt: at,
        });
      const first = DateTime.makeUnsafe(NOW);
      yield* Ref.set(currentShell, completed("first", first));
      yield* relay.publishThread(THREAD_ID);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.equal(publications[0]?.state?.phase, "completed");

      rateLimited = true;
      yield* Ref.set(currentShell, shell({ latestRunId: RunId.make("next") }));
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 2);

      // The relay never saw the next run start. Its completion still needs to reach the relay.
      rateLimited = false;
      yield* TestClock.adjust("30 seconds");
      const next = DateTime.add(first, { seconds: 35 });
      yield* Ref.set(currentShell, completed("next", next));
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 2);

      yield* TestClock.adjust("30 seconds");
      yield* relay.drain;
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.equal(publications.length, 3);
      assert.include(publications[2]?.state, {
        phase: "completed",
        updatedAt: DateTime.formatIso(next),
      });
    }),
  );
});

it.effect("sends a deleted thread's failed removal after a restart", () =>
  Effect.gen(function* () {
    let relayReachable = true;
    const respond = () =>
      relayReachable
        ? Response.json({ ok: true, deliveries: [] })
        : new Response("unavailable", { status: 503 });
    const sharedConfigContext = yield* Layer.build(
      ServerConfig.layerTest(process.cwd(), {
        prefix: "t3code-agent-awareness-restart-test-",
      }).pipe(Layer.provide(NodeServices.layer)),
    );
    const sharedSecrets = yield* ServerSecretStore.ServerSecretStore.pipe(
      Effect.provide(
        ServerSecretStore.layer.pipe(
          Layer.provide(Layer.succeedContext(sharedConfigContext)),
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    );
    yield* sharedSecrets.set(PUBLISH_AGENT_ACTIVITY_SECRET, new TextEncoder().encode("true"));
    yield* sharedSecrets.set(
      RELAY_URL_SECRET,
      new TextEncoder().encode("https://relay.example.test"),
    );
    yield* sharedSecrets.set(
      RELAY_ISSUER_SECRET,
      new TextEncoder().encode("https://relay.example.test"),
    );
    yield* sharedSecrets.set(
      RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
      new TextEncoder().encode("credential-1"),
    );
    // The first server's scope closes like a process exit, dropping its timers.
    yield* Effect.scoped(
      Effect.gen(function* () {
        const before = yield* makeTestRelay({ respond, sharedSecrets });
        yield* before.relay.publishThread(THREAD_ID);
        relayReachable = false;
        yield* Ref.set(before.currentShell, null);
        yield* before.relay.publishThread(THREAD_ID);
        yield* TestClock.adjust("5 seconds");
        yield* before.relay.drain;
        assert.deepEqual(
          before.publications.map((publication) => publication.state?.phase ?? null),
          ["running", null],
        );
      }),
    );

    relayReachable = true;
    const after = yield* makeTestRelay({ respond, sharedSecrets });
    yield* Ref.set(after.currentShell, null);
    yield* after.relay.start();
    yield* TestClock.adjust("1 second");
    yield* after.relay.drain;
    yield* TestClock.adjust("5 seconds");
    yield* after.relay.drain;
    assert.deepEqual(
      after.publications.map((publication) => publication.state),
      [null],
    );

    const again = yield* makeTestRelay({ respond, sharedSecrets });
    yield* Ref.set(again.currentShell, null);
    yield* again.relay.start();
    yield* TestClock.adjust("6 seconds");
    yield* again.relay.drain;
    assert.equal(again.publications.length, 0);
  }),
);

it.effect.each([
  { removal: "rate limited", status: 429 },
  { removal: "failed", status: 503 },
  { removal: "unconfirmed", status: null },
] as const)("does not send an unlinked link's $removal removal to the next link", ({ status }) =>
  Effect.gen(function* () {
    let relayAccepts = true;
    const { relay, secrets, currentShell, publications } = yield* makeTestRelay({
      respond: () =>
        relayAccepts
          ? Response.json({ ok: true, deliveries: [] })
          : status === 429
            ? Response.json(
                {
                  _tag: "RelayAgentActivityPublishRateLimitedError",
                  code: "agent_activity_publish_rate_limited",
                  retryAfterSeconds: 60,
                  traceId: "trace",
                },
                { status },
              )
            : new Response("unavailable", { status: 503 }),
    });
    yield* relay.publishThread(THREAD_ID);
    relayAccepts = false;
    yield* Ref.set(currentShell, null);
    yield* relay.publishThread(THREAD_ID);
    if (status !== null) {
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
    }
    assert.deepEqual(
      publications.map((publication) => publication.state?.phase ?? null),
      status === null ? ["running"] : ["running", null],
    );

    yield* secrets.remove(RELAY_ENVIRONMENT_CREDENTIAL_SECRET);
    yield* relay.forgetLink;
    assert.isTrue(Option.isNone(yield* secrets.get(AGENT_ACTIVITY_PENDING_REMOVALS_SECRET)));
    yield* secrets.set(
      RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
      new TextEncoder().encode("credential-2"),
    );
    relayAccepts = true;
    yield* relay.start();
    // Past the catch-up, the rate limit, every retry delay and the confirmation that follows.
    for (const step of ["1 second", "60 seconds", "5 seconds"] as const) {
      yield* TestClock.adjust(step);
      yield* relay.drain;
    }
    assert.equal(publications.length, status === null ? 1 : 2);
    assert.isTrue(Option.isNone(yield* secrets.get(AGENT_ACTIVITY_PENDING_REMOVALS_SECRET)));
  }),
);

it.effect.each([429, 503] as const)(
  "forgets the link without waiting for a publish the relay answers later with %i",
  (status) =>
    Effect.gen(function* () {
      let answer = (_response: Response) => {};
      let reached = () => {};
      const held = new Promise<void>((resolve) => {
        reached = resolve;
      });
      const { relay, secrets, currentShell, publications } = yield* makeTestRelay({
        respond: (attempt) => {
          if (attempt !== 2) return Response.json({ ok: true, deliveries: [] });
          reached();
          return new Promise<Response>((resolve) => {
            answer = resolve;
          });
        },
      });
      yield* relay.publishThread(THREAD_ID);
      yield* Ref.set(currentShell, null);
      yield* relay.publishThread(THREAD_ID);
      yield* TestClock.adjust("5 seconds");
      yield* Effect.promise(() => held);

      yield* secrets.remove(RELAY_ENVIRONMENT_CREDENTIAL_SECRET);
      yield* relay.forgetLink;
      yield* secrets.set(
        RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
        new TextEncoder().encode("credential-2"),
      );
      answer(
        status === 429
          ? Response.json(
              {
                _tag: "RelayAgentActivityPublishRateLimitedError",
                code: "agent_activity_publish_rate_limited",
                retryAfterSeconds: 60,
                traceId: "trace",
              },
              { status },
            )
          : new Response("unavailable", { status }),
      );
      yield* relay.drain;
      yield* relay.start();
      for (const step of ["1 second", "60 seconds", "5 seconds"] as const) {
        yield* TestClock.adjust(step);
        yield* relay.drain;
      }
      assert.equal(publications.length, 2);
      assert.isTrue(Option.isNone(yield* secrets.get(AGENT_ACTIVITY_PENDING_REMOVALS_SECRET)));
    }),
);

const makeSharedSecrets = Effect.fnUntraced(function* () {
  const config = yield* Layer.build(
    ServerConfig.layerTest(process.cwd(), { prefix: "t3code-phone-alert-hold-test-" }).pipe(
      Layer.provide(NodeServices.layer),
    ),
  );
  const secrets = yield* ServerSecretStore.ServerSecretStore.pipe(
    Effect.provide(
      ServerSecretStore.layer.pipe(
        Layer.provide(Layer.succeedContext(config)),
        Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
  );
  for (const [name, value] of [
    [PUBLISH_AGENT_ACTIVITY_SECRET, "true"],
    [RELAY_URL_SECRET, "https://relay.example.test"],
    [RELAY_ISSUER_SECRET, "https://relay.example.test"],
    [RELAY_ENVIRONMENT_CREDENTIAL_SECRET, "credential-1"],
  ] as const) {
    yield* secrets.set(name, new TextEncoder().encode(value));
  }
  return secrets;
});

describe("phone alert hold", () => {
  const computer = (at: DateTime.Utc): ClientActivityLease => ({
    sessionId: AuthSessionId.make("session"),
    rpcClientId: RpcClientId.make(1),
    clientId: "client",
    clientKind: "web",
    visible: true,
    focused: false,
    recentlyInteracted: true,
    scopes: [],
    updatedAt: at,
    expiresAt: DateTime.add(at, { minutes: 2 }),
  });

  const finished = (
    runId: string,
    at: DateTime.Utc,
    overrides: Partial<OrchestrationV2ThreadShell> = {},
  ) =>
    shell({
      status: "completed",
      latestRunId: RunId.make(runId),
      latestRunCompletedAt: at,
      updatedAt: at,
      ...overrides,
    });

  const inBackground: Partial<OrchestrationV2ThreadShell> = {
    pendingBackgroundTasks: [{ taskId: "build", kind: "background_task" }],
  };

  /** A relay with someone at a computer, and a thread whose card shows Working. */
  const atDesk = Effect.fnUntraced(function* (
    options: {
      readonly lease?: Partial<ClientActivityLease>;
      readonly holdPhoneAlerts?: boolean;
      readonly sharedSecrets?: ServerSecretStore.ServerSecretStore["Service"];
    } = {},
  ) {
    yield* TestClock.adjust("1 hour");
    const leases = yield* Ref.make<ReadonlyArray<ClientActivityLease>>([
      { ...computer(yield* DateTime.now), ...options.lease },
    ]);
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const pulls = yield* Queue.unbounded<void>();
    const fixture = yield* makeTestRelay({
      ...(options.sharedSecrets ? { sharedSecrets: options.sharedSecrets } : {}),
      holdPhoneAlerts: options.holdPhoneAlerts ?? true,
      leases,
      domainEvents: Stream.fromEffectRepeat(
        Queue.offer(pulls, undefined).pipe(Effect.andThen(Queue.take(events))),
      ),
    });
    const { relay, currentShell, publications } = fixture;
    yield* relay.start();
    yield* Queue.take(pulls);
    yield* Ref.set(currentShell, shell({ latestRunId: RunId.make("run-1") }));
    yield* relay.publishThread(THREAD_ID);
    yield* TestClock.adjust("1 second");
    return {
      ...fixture,
      leases,
      send: (event: OrchestrationV2DomainEvent) =>
        Queue.offer(events, event).pipe(
          Effect.andThen(Queue.take(pulls)),
          Effect.andThen(relay.drain),
        ),
      show: (next: OrchestrationV2ThreadShell) =>
        Ref.set(currentShell, next).pipe(Effect.andThen(relay.publishThread(THREAD_ID))),
      pass: (duration: Parameters<typeof TestClock.adjust>[0]) =>
        TestClock.adjust(duration).pipe(Effect.andThen(relay.drain)),
      phases: () => publications.map((publication) => publication.state?.phase ?? null),
    };
  });

  const visit = (at: DateTime.Utc) =>
    ({
      id: EventId.make("event:visit"),
      type: "thread.visit-recorded",
      threadId: THREAD_ID,
      occurredAt: at,
      payload: { lastVisitedAt: at },
    }) satisfies OrchestrationV2DomainEvent;

  const userMessage = (creationSource: "mobile" | "web", at: DateTime.Utc) =>
    ({
      id: EventId.make(`event:${creationSource}-message`),
      type: "turn-item.updated",
      threadId: THREAD_ID,
      runId: RunId.make("run-1"),
      occurredAt: at,
      payload: {
        id: TurnItemId.make(`${creationSource}-message`),
        threadId: THREAD_ID,
        runId: RunId.make("run-1"),
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed",
        title: null,
        startedAt: at,
        completedAt: at,
        updatedAt: at,
        type: "user_message",
        messageId: MessageId.make(`${creationSource}-message`),
        inputIntent: "turn_start",
        text: "Go",
        attachments: [],
        createdBy: "user",
        creationSource,
      },
    }) satisfies OrchestrationV2DomainEvent;

  it.effect("alerts two minutes after an unread result, stamped when it goes out", () =>
    Effect.gen(function* () {
      const { show, pass, phases, publications } = yield* atDesk();
      const completedAt = yield* DateTime.now;
      yield* show(finished("run-1", completedAt));
      yield* pass("119 seconds");
      assert.deepEqual(phases(), ["running"]);
      yield* pass("1 second");
      assert.deepEqual(phases(), ["running", "completed"]);
      assert.equal(
        publications[1]?.state?.updatedAt,
        DateTime.formatIso(DateTime.add(completedAt, { minutes: 2 })),
      );
      yield* pass("10 minutes");
      assert.deepEqual(phases(), ["running", "completed"]);
    }),
  );

  it.effect("drops the alert once the thread is read, and for every later update to it", () =>
    Effect.gen(function* () {
      const { show, pass, phases, send, currentShell } = yield* atDesk();
      const completedAt = yield* DateTime.now;
      yield* show(finished("run-1", completedAt));
      yield* pass("30 seconds");
      yield* Ref.set(currentShell, finished("run-1", completedAt, { lastVisitedAt: completedAt }));
      yield* send(visit(completedAt));
      assert.deepEqual(phases(), ["running", null]);

      // A rename after marking it unread is not a new result.
      yield* show(finished("run-1", completedAt, { title: "Renamed" }));
      yield* pass("10 minutes");
      assert.deepEqual(phases(), ["running", null]);
    }),
  );

  it.effect("drops the alert for a thread already read when the turn is confirmed", () =>
    Effect.gen(function* () {
      const { show, pass, phases } = yield* atDesk();
      const completedAt = yield* DateTime.now;
      // Clients hold back the visit for an update right after the turn.
      yield* pass("6 seconds");
      yield* show(
        finished("run-1", completedAt, {
          lastVisitedAt: completedAt,
          updatedAt: yield* DateTime.now,
        }),
      );
      yield* pass("5 seconds");
      assert.deepEqual(phases(), ["running", null]);
    }),
  );

  it.effect("ignores a glance from before background work delivered the result", () =>
    Effect.gen(function* () {
      const { show, pass, phases } = yield* atDesk();
      const runEndedAt = yield* DateTime.now;
      const glanced = { lastVisitedAt: DateTime.add(runEndedAt, { seconds: 1 }) };
      yield* show(finished("run-1", runEndedAt, { ...glanced, ...inBackground }));
      yield* pass("2 seconds");
      yield* show(finished("run-1", runEndedAt, { ...glanced, updatedAt: yield* DateTime.now }));
      yield* pass("119 seconds");
      assert.deepEqual(phases(), ["running"]);
      yield* pass("1 second");
      assert.deepEqual(phases(), ["running", "completed"]);
    }),
  );

  it.effect.each([
    { case: "the switch is off", options: { holdPhoneAlerts: false } },
    { case: "only a phone is in use", options: { lease: { clientKind: "mobile" } } },
    { case: "the computer has had no input", options: { lease: { recentlyInteracted: false } } },
  ] as const)("alerts at once when $case", ({ options }) =>
    Effect.gen(function* () {
      const { show, pass, phases } = yield* atDesk(options);
      const completedAt = yield* DateTime.now;
      yield* show(finished("run-1", completedAt, { lastVisitedAt: completedAt }));
      yield* pass("5 seconds");
      assert.deepEqual(phases(), ["running", "completed"]);
    }),
  );

  it.effect("alerts at once for failures and waits", () =>
    Effect.gen(function* () {
      const { show, phases } = yield* atDesk();
      const at = yield* DateTime.now;
      yield* show(
        shell({
          latestRunId: RunId.make("run-1"),
          pendingRuntimeRequest: {
            id: RuntimeRequestId.make("approval"),
            kind: "command",
            createdAt: at,
          },
        }),
      );
      yield* show(finished("run-1", at, { status: "failed" }));
      assert.deepEqual(phases(), ["running", "waiting_for_approval", "failed"]);
    }),
  );

  it.effect("treats a message from a phone as leaving the computer until it is used again", () =>
    Effect.gen(function* () {
      const { show, pass, phases, send, leases } = yield* atDesk();
      const messageAt = yield* DateTime.now;
      yield* send(userMessage("mobile", messageAt));
      // The report's two-minute window still covers input from before the message.
      yield* pass("75 seconds");
      yield* Ref.set(leases, [computer(yield* DateTime.now)]);
      yield* show(finished("run-1", yield* DateTime.now));
      yield* pass("5 seconds");
      assert.deepEqual(phases(), ["running", "completed"]);

      yield* pass("75 seconds");
      yield* Ref.set(leases, [computer(yield* DateTime.now)]);
      yield* show(finished("run-2", yield* DateTime.now));
      yield* pass("5 seconds");
      assert.deepEqual(phases(), ["running", "completed"]);
      yield* pass("115 seconds");
      assert.deepEqual(phases(), ["running", "completed", "completed"]);
    }),
  );

  it.effect("still alerts for a held result when the next turn says nothing", () =>
    Effect.gen(function* () {
      const { show, pass, phases, publications } = yield* atDesk();
      const completedAt = yield* DateTime.now;
      yield* show(finished("run-1", completedAt));
      yield* pass("30 seconds");
      yield* show(shell({ latestRunId: RunId.make("run-2"), title: "Checking" }));
      yield* pass("10 seconds");
      const quietAt = yield* DateTime.now;
      const quiet = finished("run-2", quietAt, { latestRunQuiet: true });
      yield* show(quiet);
      // The server settles the thread as soon as a quiet check ends.
      yield* show({ ...quiet, settledOverride: "settled" });
      yield* pass("79 seconds");
      assert.deepEqual(phases(), ["running", "running"]);
      yield* pass("1 second");
      assert.deepEqual(phases(), ["running", "running", "completed"]);
      assert.equal(
        publications[2]?.state?.updatedAt,
        DateTime.formatIso(DateTime.add(completedAt, { minutes: 2 })),
      );
      yield* pass("5 seconds");
      assert.deepEqual(phases(), ["running", "running", "completed", null]);
    }),
  );

  it.effect("does not wait again for back-to-back turns nobody reads", () =>
    Effect.gen(function* () {
      const { show, pass, phases } = yield* atDesk();
      yield* show(finished("run-1", yield* DateTime.now));
      yield* pass("90 seconds");
      yield* show(shell({ latestRunId: RunId.make("run-2"), title: "Next" }));
      yield* pass("10 seconds");
      yield* show(finished("run-2", yield* DateTime.now));
      yield* pass("19 seconds");
      assert.deepEqual(phases(), ["running", "running"]);
      yield* pass("1 second");
      assert.deepEqual(phases(), ["running", "running", "completed"]);
    }),
  );

  it.effect("still alerts when an unread thread settles during the hold", () =>
    Effect.gen(function* () {
      const { show, pass, phases } = yield* atDesk();
      const completedAt = yield* DateTime.now;
      yield* show(finished("run-1", completedAt));
      yield* pass("30 seconds");
      yield* show(finished("run-1", completedAt, { settledOverride: "settled" }));
      yield* pass("90 seconds");
      assert.deepEqual(phases(), ["running", "completed"]);
      yield* pass("5 seconds");
      assert.deepEqual(phases(), ["running", "completed", null]);
    }),
  );

  it.effect("a linked task's question alerts at once while its parent's result is held", () =>
    Effect.gen(function* () {
      const { show, pass, phases } = yield* atDesk();
      const completedAt = yield* DateTime.now;
      const held = finished("run-1", completedAt);
      yield* show(held);
      yield* pass("30 seconds");
      assert.deepEqual(phases(), ["running"]);
      const asking = {
        ...held,
        remotePendingRequests: [
          { requestId: "linked-question", updatedAt: yield* DateTime.now, waitsForInput: true },
        ],
      };
      yield* show(asking);
      assert.deepEqual(phases(), ["running", "waiting_for_input"]);
      // Answered, the result waits out the rest of its two minutes.
      yield* show(held);
      yield* pass("60 seconds");
      assert.deepEqual(phases(), ["running", "waiting_for_input"]);
      yield* pass("30 seconds");
      assert.deepEqual(phases(), ["running", "waiting_for_input", "completed"]);
    }),
  );

  it.effect("alerts for a background result of a run that ended before a restart", () =>
    Effect.gen(function* () {
      const runEndedAt = yield* DateTime.now;
      yield* TestClock.adjust("1 minute");
      const { relay, currentShell, publications } = yield* makeTestRelay();
      // The user read the run's own answer, then its background work outlived the restart.
      const ended = finished("run-1", runEndedAt, {
        lastVisitedAt: DateTime.add(runEndedAt, { seconds: 10 }),
      });
      yield* Ref.set(currentShell, { ...ended, ...inBackground });
      yield* relay.publishThread(THREAD_ID);
      yield* TestClock.adjust("1 minute");
      yield* Ref.set(currentShell, { ...ended, updatedAt: yield* DateTime.now });
      yield* relay.publishThread(THREAD_ID);
      yield* TestClock.adjust("5 seconds");
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase ?? null),
        ["running", "completed"],
      );
    }),
  );

  it.effect.each([
    { outcome: "sends an unread", read: false, backgroundMinutes: 0 },
    { outcome: "drops a read", read: true, backgroundMinutes: 0 },
    { outcome: "sends an unread background", read: false, backgroundMinutes: 10 },
  ])("$outcome held result after a restart", ({ read, backgroundMinutes }) =>
    Effect.gen(function* () {
      const sharedSecrets = yield* makeSharedSecrets();
      let resultAt = yield* DateTime.now;
      // A background result lands long after its run ended and was glanced at.
      const result = (lastVisitedAt: DateTime.Utc | null) => {
        const runEndedAt = DateTime.subtract(resultAt, { minutes: backgroundMinutes });
        return finished("run-1", runEndedAt, {
          updatedAt: resultAt,
          lastVisitedAt: lastVisitedAt ?? (backgroundMinutes > 0 ? runEndedAt : null),
        });
      };
      yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* atDesk({ sharedSecrets });
          resultAt = yield* DateTime.now;
          if (backgroundMinutes > 0) yield* before.show({ ...result(null), ...inBackground });
          yield* before.show(result(null));
          yield* before.pass("60 seconds");
          assert.deepEqual(before.phases(), ["running"]);
        }),
      );

      yield* TestClock.adjust("90 seconds");
      const after = yield* makeTestRelay({ sharedSecrets });
      yield* Ref.set(after.currentShell, result(read ? resultAt : null));
      yield* after.relay.start();
      for (const step of ["1 second", "5 seconds", "5 minutes"] as const) {
        yield* TestClock.adjust(step);
        yield* after.relay.drain;
      }
      assert.deepEqual(
        after.publications.map((publication) => publication.state?.updatedAt ?? null),
        [read ? null : DateTime.formatIso(DateTime.add(resultAt, { seconds: 156 }))],
      );
      assert.isTrue(
        Option.contains(
          Option.map(yield* sharedSecrets.get(AGENT_ACTIVITY_PENDING_REMOVALS_SECRET), (bytes) =>
            new TextDecoder().decode(bytes),
          ),
          "[]",
        ),
      );
    }),
  );

  it.effect("asks a linked task's question before a held result, also after a restart", () =>
    Effect.gen(function* () {
      const sharedSecrets = yield* makeSharedSecrets();
      let held = finished("run-1", yield* DateTime.now);
      yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* atDesk({ sharedSecrets });
          held = finished("run-1", yield* DateTime.now);
          yield* before.show(held);
          yield* before.pass("30 seconds");
          assert.deepEqual(before.phases(), ["running"]);
        }),
      );

      // Still at the computer, where a fresh result would wait.
      const after = yield* makeTestRelay({
        sharedSecrets,
        holdPhoneAlerts: true,
        leases: yield* Ref.make<ReadonlyArray<ClientActivityLease>>([
          computer(yield* DateTime.now),
        ]),
      });
      const asking = {
        ...held,
        remotePendingRequests: [
          { requestId: "linked-question", updatedAt: yield* DateTime.now, waitsForInput: true },
        ],
      };
      yield* Ref.set(after.currentShell, asking);
      const pass = Effect.forEach(
        ["1 second", "5 seconds", "10 seconds"] as const,
        (step) => TestClock.adjust(step).pipe(Effect.andThen(after.relay.drain)),
        { discard: true },
      );
      const phases = () => after.publications.map((publication) => publication.state?.phase);
      yield* after.relay.start();
      yield* pass;
      assert.deepEqual(phases(), ["waiting_for_input"]);
      // Answered: the result the old process never sent still goes out.
      yield* Ref.set(after.currentShell, held);
      yield* after.relay.publishThread(THREAD_ID);
      yield* pass;
      assert.deepEqual(phases(), ["waiting_for_input", "completed"]);
    }),
  );
});

const runTerminalRestartCase = (phase: "completed" | "failed") =>
  Effect.gen(function* () {
    let relayReachable = true;
    const respond = () =>
      relayReachable
        ? Response.json({ ok: true, deliveries: [] })
        : new Response("unavailable", { status: 503 });
    const sharedConfigContext = yield* Layer.build(
      ServerConfig.layerTest(process.cwd(), {
        prefix: `t3code-agent-awareness-${phase}-restart-test-`,
      }).pipe(Layer.provide(NodeServices.layer)),
    );
    const sharedSecrets = yield* ServerSecretStore.ServerSecretStore.pipe(
      Effect.provide(
        ServerSecretStore.layer.pipe(
          Layer.provide(Layer.succeedContext(sharedConfigContext)),
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    );
    yield* sharedSecrets.set(PUBLISH_AGENT_ACTIVITY_SECRET, new TextEncoder().encode("true"));
    yield* sharedSecrets.set(
      RELAY_URL_SECRET,
      new TextEncoder().encode("https://relay.example.test"),
    );
    yield* sharedSecrets.set(
      RELAY_ISSUER_SECRET,
      new TextEncoder().encode("https://relay.example.test"),
    );
    yield* sharedSecrets.set(
      RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
      new TextEncoder().encode("credential-1"),
    );
    const completedAt = yield* DateTime.now;
    const terminalShell = shell({
      status: phase,
      latestRunId: RunId.make("run-1"),
      latestRunCompletedAt: completedAt,
      updatedAt: completedAt,
    });
    yield* Effect.scoped(
      Effect.gen(function* () {
        const before = yield* makeTestRelay({ respond, sharedSecrets });
        yield* before.relay.publishThread(THREAD_ID);
        relayReachable = false;
        yield* Ref.set(before.currentShell, terminalShell);
        yield* before.relay.publishThread(THREAD_ID);
        yield* TestClock.adjust("5 seconds");
        yield* before.relay.drain;
        assert.equal(before.publications[0]?.state?.phase, "running");
        assert.equal(before.publications.at(-1)?.state?.phase, phase);
      }),
    );

    // Ensure the restarted relay initializes with startedAt > completedAt so startup
    // cannot rely on terminalWorkSinceStart and must reconcile from persisted state.
    yield* TestClock.adjust("1 second");
    relayReachable = true;
    const after = yield* makeTestRelay({ respond, sharedSecrets });
    yield* Ref.set(after.currentShell, terminalShell);
    yield* after.relay.start();
    yield* TestClock.adjust("1 second");
    yield* after.relay.drain;
    yield* TestClock.adjust("5 seconds");
    yield* after.relay.drain;
    assert.deepEqual(
      after.publications.map((publication) => publication.state?.phase ?? null),
      [phase],
    );

    const again = yield* makeTestRelay({ respond, sharedSecrets });
    yield* Ref.set(again.currentShell, terminalShell);
    yield* again.relay.start();
    yield* TestClock.adjust("6 seconds");
    yield* again.relay.drain;
    assert.equal(again.publications.length, 0);
  });

it.effect("sends an unconfirmed completed update after a restart", () =>
  runTerminalRestartCase("completed"),
);

it.effect("sends an unconfirmed failed update after a restart", () =>
  runTerminalRestartCase("failed"),
);

it.effect("catches up after startup without polling after success", () =>
  Effect.gen(function* () {
    const { relay, secrets, secretReads, catchUp, publications } = yield* makeTestRelay({
      catchUpThreads: [shell()],
    });
    yield* relay.start();
    yield* TestClock.adjust("1 second");
    yield* relay.drain;
    assert.equal(catchUp.activitySnapshotReads, 1);
    assert.equal(publications.length, 1);
    assert.include(publications[0]?.state, {
      threadId: THREAD_ID,
      projectTitle: "Project",
      threadTitle: "Thread",
      phase: "running",
    });

    yield* secrets.set(PUBLISH_AGENT_ACTIVITY_SECRET, new TextEncoder().encode("false"));
    yield* relay.requestCatchUp();
    yield* TestClock.adjust("1 second");
    yield* relay.drain;
    assert.equal(catchUp.activitySnapshotReads, 1);

    yield* secrets.set(PUBLISH_AGENT_ACTIVITY_SECRET, new TextEncoder().encode("true"));
    yield* relay.requestCatchUp();
    yield* TestClock.adjust("1 second");
    yield* relay.drain;
    assert.equal(catchUp.activitySnapshotReads, 2);

    const readsBeforeIdle = secretReads.length;
    // Stay under the heartbeat interval: a running thread is re-published every few minutes.
    yield* TestClock.adjust("3 minutes");
    assert.equal(catchUp.activitySnapshotReads, 2);
    assert.equal(secretReads.length, readsBeforeIdle);

    yield* secrets.set(
      RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
      new TextEncoder().encode("credential-2"),
    );
    yield* relay.requestCatchUp();
    yield* TestClock.adjust("1 second");
    yield* relay.drain;
    assert.equal(catchUp.activitySnapshotReads, 3);
    assert.equal(publications.length, 2);
    assert.equal(publications[1]?.state?.threadId, THREAD_ID);
  }),
);

it.effect(
  "publishes a remote-only approval once across revisions, stale links, lost/unsupported exclusion, renames, and restart catch-up",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const beforeStartup = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
      const startupAt = DateTime.makeUnsafe(NOW);
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
      const t2 = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
      const t3 = DateTime.makeUnsafe("2026-09-04T12:03:00.000Z");
      const t4 = DateTime.makeUnsafe("2026-09-04T12:04:00.000Z");
      const t5 = DateTime.makeUnsafe("2026-09-04T12:05:00.000Z");
      const t6 = DateTime.makeUnsafe("2026-09-04T12:06:00.000Z");
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const runId = RunId.make("run:remote-parent");
      const taskId = NodeId.make("subagent:remote-child");
      const remoteEnvId = EnvironmentId.make("env:remote-peer");
      const remoteThreadId = ThreadId.make("thread:remote-peer-child");

      yield* TestClock.setTime(DateTime.toEpochMillis(startupAt));

      const baseParentThread = {
        createdBy: "user" as const,
        creationSource: "web" as const,
        id: THREAD_ID,
        projectId: PROJECT_ID,
        title: "Remote parent",
        providerInstanceId,
        modelSelection,
        runtimeMode: "full-access" as const,
        interactionMode: "default" as const,
        branch: null,
        worktreePath: null,
        activeProviderThreadId: null,
        lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
        forkedFrom: null,
        createdAt: beforeStartup,
        updatedAt: beforeStartup,
        archivedAt: null,
        settledOverride: null,
        settledAt: null,
        lastVisitedAt: null,
        deletedAt: null,
      };
      yield* store.apply({
        id: EventId.make("event:remote-parent:thread"),
        type: "thread.created",
        threadId: THREAD_ID,
        occurredAt: beforeStartup,
        payload: baseParentThread,
      });
      yield* store.apply({
        id: EventId.make("event:remote-parent:run"),
        type: "run.created",
        threadId: THREAD_ID,
        runId,
        driver,
        providerInstanceId,
        occurredAt: beforeStartup,
        payload: {
          id: runId,
          threadId: THREAD_ID,
          ordinal: 1,
          providerInstanceId,
          modelSelection,
          providerThreadId: null,
          userMessageId: MessageId.make("message:remote-parent"),
          rootNodeId: null,
          activeAttemptId: null,
          status: "completed",
          requestedAt: beforeStartup,
          startedAt: beforeStartup,
          completedAt: beforeStartup,
          checkpointId: null,
          contextHandoffId: null,
        },
      });

      let previousSnapshot: PeerTaskSnapshot | undefined = undefined;
      const applyRemoteObservation = (input: {
        readonly eventId: string;
        readonly at: DateTime.Utc;
        readonly observedAt?: DateTime.Utc;
        readonly availability: "current" | "stale" | "lost" | "unsupported";
        readonly sequence: number;
        readonly requests: ReadonlyArray<{
          readonly requestId: string;
          readonly revision: number;
          readonly kind: string;
        }>;
      }) => {
        const nextSnapshot = mergeRemoteSnapshotFirstObservedAt(
          previousSnapshot,
          {
            sequence: input.sequence,
            observedAt: DateTime.formatIso(input.observedAt ?? input.at),
            title: "Remote worker",
            workState: "working",
            pendingChildren: 0,
            queuedRuns: 0,
            recoveryWaiting: false,
            incomplete: false,
            executionSettled: false,
            pendingQuestions: 0,
            requestCount: input.requests.length,
            requests: input.requests.map((request) => ({
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              requestId: RuntimeRequestId.make(request.requestId),
              revision: request.revision,
              kind: request.kind,
              responseType: "live",
            })),
          },
          DateTime.formatIso(input.observedAt ?? input.at),
        );
        previousSnapshot = nextSnapshot;
        return store.apply({
          id: EventId.make(input.eventId),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId,
          nodeId: taskId,
          driver,
          providerInstanceId,
          occurredAt: input.at,
          payload: {
            id: taskId,
            threadId: THREAD_ID,
            runId,
            parentNodeId: NodeId.make("node:remote-parent"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Run remote task",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            status: "completed",
            result: "Initial result",
            startedAt: beforeStartup,
            completedAt: beforeStartup,
            updatedAt: input.at,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: input.availability,
              snapshot: nextSnapshot,
            },
          },
        });
      };

      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
      });

      // 1. Remote-only approval on an already-completed parent must reach the phone once.
      yield* applyRemoteObservation({
        eventId: "event:remote-child:req-1",
        at: t1,
        availability: "current",
        sequence: 1,
        requests: [{ requestId: "remote-req-1", revision: 1, kind: "command" }],
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 1);
      assert.equal(publications[0]?.state?.phase, "waiting_for_approval");
      assert.equal(publications[0]?.state?.updatedAt, DateTime.formatIso(t1));

      // 2. Revision update of the same request (with the producer's fresh t2 observedAt)
      // preserves firstObservedAt (t1) and does not republish.
      yield* applyRemoteObservation({
        eventId: "event:remote-child:req-1-rev-2",
        at: t2,
        observedAt: t2,
        availability: "current",
        sequence: 2,
        requests: [{ requestId: "remote-req-1", revision: 2, kind: "command" }],
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 1);

      // 3. Transient stale link keeps the pending request without clearing or moving updatedAt.
      yield* applyRemoteObservation({
        eventId: "event:remote-child:req-1-stale",
        at: t3,
        observedAt: t2,
        availability: "stale",
        sequence: 2,
        requests: [{ requestId: "remote-req-1", revision: 2, kind: "command" }],
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 1);

      // 4. Recovery back to current with a fresh t4 observedAt keeps firstObservedAt (t1)
      // and does not republish or drift across restart.
      yield* applyRemoteObservation({
        eventId: "event:remote-child:req-1-recovered",
        at: t4,
        observedAt: t4,
        availability: "current",
        sequence: 3,
        requests: [{ requestId: "remote-req-1", revision: 2, kind: "command" }],
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 1);

      // 5. Restart catch-up after revision (t2) and stale recovery (t4) publishes the exact
      // same state once (phase and t1 updatedAt unchanged).
      const restarted = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
      });
      yield* restarted.relay.start();
      yield* TestClock.adjust("1 second");
      yield* restarted.relay.drain;
      assert.equal(restarted.publications.length, 1);
      assert.deepEqual(restarted.publications[0]?.state, publications[0]?.state);

      // 6. A cosmetic parent rename keeps the original remote wait updatedAt.
      yield* store.apply({
        id: EventId.make("event:remote-parent:rename"),
        type: "thread.metadata-updated",
        threadId: THREAD_ID,
        occurredAt: t5,
        payload: {
          ...baseParentThread,
          title: "Renamed remote parent",
          updatedAt: t5,
        },
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 2);
      assert.equal(publications[1]?.state?.threadTitle, "Renamed remote parent");
      assert.equal(publications[1]?.state?.updatedAt, DateTime.formatIso(t1));

      // A publish that timed out may still have reached the relay, so the end of the wait is sent.
      const sent = yield* Deferred.make<void>();
      const unconfirmed = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        respond: (attempt) => {
          Deferred.doneUnsafe(sent, Effect.void);
          return attempt === 1
            ? new Promise<Response>(() => {})
            : Response.json({ ok: true, deliveries: [] });
        },
      });
      const timingOut = yield* unconfirmed.relay
        .publishThread(THREAD_ID)
        .pipe(Effect.ignoreCause, Effect.forkScoped);
      yield* Deferred.await(sent);
      yield* TestClock.adjust("10 seconds");
      yield* Fiber.join(timingOut);
      assert.equal(unconfirmed.publications.at(-1)?.state?.phase, "waiting_for_approval");

      // 7. Marking the remote link lost or unsupported excludes it from waiting awareness.
      yield* applyRemoteObservation({
        eventId: "event:remote-child:req-1-lost",
        at: t6,
        availability: "lost",
        sequence: 4,
        requests: [{ requestId: "remote-req-1", revision: 2, kind: "command" }],
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 3);
      assert.equal(publications[2]?.state?.phase, "running");
      yield* unconfirmed.relay.publishThread(THREAD_ID);
      assert.equal(unconfirmed.publications.at(-1)?.state?.phase, "running");

      yield* applyRemoteObservation({
        eventId: "event:remote-child:req-1-unsupported",
        at: t6,
        availability: "unsupported",
        sequence: 5,
        requests: [{ requestId: "remote-req-1", revision: 2, kind: "command" }],
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 3);
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provide(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

it.effect(
  "forwards side-chat and subagent remote waits to the parent, preserves them across parent local waits and restarts, and avoids transient running dips",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const beforeStartup = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
      const startupAt = DateTime.makeUnsafe(NOW);
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
      const t2 = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
      const t3 = DateTime.makeUnsafe("2026-09-04T12:03:00.000Z");
      const t4 = DateTime.makeUnsafe("2026-09-04T12:04:00.000Z");
      const t5 = DateTime.makeUnsafe("2026-09-04T12:05:00.000Z");
      const t6 = DateTime.makeUnsafe("2026-09-04T12:06:00.000Z");
      const t7 = DateTime.makeUnsafe("2026-09-04T12:07:00.000Z");
      const t8 = DateTime.makeUnsafe("2026-09-04T12:08:00.000Z");
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const parentRunId = RunId.make("run:concurrent-parent");
      const taskA = NodeId.make("subagent:concurrent-a");
      const taskB = NodeId.make("subagent:concurrent-b");
      const envA = EnvironmentId.make("env:peer-a");
      const envB = EnvironmentId.make("env:peer-b");
      const remoteThreadA = ThreadId.make("thread:peer-a-child");
      const remoteThreadB = ThreadId.make("thread:peer-b-child");

      yield* TestClock.setTime(DateTime.toEpochMillis(startupAt));

      const createThread = (
        id: ThreadId,
        lineage: {
          readonly rootThreadId: ThreadId;
          readonly parentThreadId: ThreadId | null;
          readonly relationshipToParent: "subagent" | null;
          readonly sideChat?: true;
        },
        runId: RunId,
        runStatus: "running" | "completed" = "completed",
      ) =>
        Effect.gen(function* () {
          yield* store.apply({
            id: EventId.make(`event:concurrent:thread:${id}`),
            type: "thread.created",
            threadId: id,
            occurredAt: beforeStartup,
            payload: {
              createdBy: "user",
              creationSource: "web",
              id,
              projectId: PROJECT_ID,
              title: id,
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage,
              forkedFrom: null,
              createdAt: beforeStartup,
              updatedAt: beforeStartup,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:concurrent:run:${id}`),
            type: "run.created",
            threadId: id,
            runId,
            driver,
            providerInstanceId,
            occurredAt: beforeStartup,
            payload: {
              id: runId,
              threadId: id,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`message:concurrent:${id}`),
              rootNodeId: null,
              activeAttemptId: null,
              status: runStatus,
              requestedAt: beforeStartup,
              startedAt: beforeStartup,
              completedAt: runStatus === "completed" ? beforeStartup : null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
        });

      const applyTask = (input: {
        readonly eventId: string;
        readonly ownerThreadId: ThreadId;
        readonly ownerRunId: RunId;
        readonly taskId: NodeId;
        readonly remoteEnvId: EnvironmentId;
        readonly remoteThreadId: ThreadId;
        readonly at: DateTime.Utc;
        readonly observedAt?: DateTime.Utc;
        readonly availability: "current" | "stale";
        readonly sequence: number;
        readonly requests: ReadonlyArray<{
          readonly requestId: string;
          readonly revision: number;
          readonly kind: "command" | "user_input";
        }>;
      }) =>
        store.apply({
          id: EventId.make(input.eventId),
          type: "subagent.updated",
          threadId: input.ownerThreadId,
          runId: input.ownerRunId,
          nodeId: input.taskId,
          driver,
          providerInstanceId,
          occurredAt: input.at,
          payload: {
            id: input.taskId,
            threadId: input.ownerThreadId,
            runId: input.ownerRunId,
            parentNodeId: NodeId.make(`node:${input.ownerThreadId}`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Run remote task",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "completed",
            result: "Initial result",
            startedAt: beforeStartup,
            completedAt: beforeStartup,
            updatedAt: input.at,
            remoteChild: {
              environmentId: input.remoteEnvId,
              threadId: input.remoteThreadId,
              label: "Remote peer",
              availability: input.availability,
              snapshot: {
                sequence: input.sequence,
                observedAt: DateTime.formatIso(input.observedAt ?? input.at),
                title: "Remote worker",
                workState: "result_available",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: input.requests.filter((r) => r.kind === "user_input").length,
                requestCount: input.requests.length,
                requests: input.requests.map((request) => ({
                  environmentId: input.remoteEnvId,
                  threadId: input.remoteThreadId,
                  requestId: RuntimeRequestId.make(request.requestId),
                  revision: request.revision,
                  kind: request.kind,
                  responseType: "live",
                })),
              },
            },
          },
        });

      // Running parent + side chat + local subagent.
      yield* createThread(
        THREAD_ID,
        { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
        parentRunId,
        "running",
      );
      const sideChatId = ThreadId.make("relay-side-chat");
      const sideChatRunId = RunId.make("run:side-chat");
      yield* createThread(
        sideChatId,
        {
          rootThreadId: THREAD_ID,
          parentThreadId: THREAD_ID,
          relationshipToParent: null,
          sideChat: true,
        },
        sideChatRunId,
      );
      const localSubagentId = ThreadId.make("relay-local-subagent");
      const localSubagentRunId = RunId.make("run:local-subagent");
      yield* createThread(
        localSubagentId,
        {
          rootThreadId: THREAD_ID,
          parentThreadId: THREAD_ID,
          relationshipToParent: "subagent",
        },
        localSubagentRunId,
      );

      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
      });

      // 1. Side-chat-owned remote approval reaches the parent once; a second concurrent remote
      // approval on an already-waiting thread stays quiet under per-thread phase behavior.
      yield* applyTask({
        eventId: "event:concurrent:side-chat-remote",
        ownerThreadId: sideChatId,
        ownerRunId: sideChatRunId,
        taskId: taskA,
        remoteEnvId: envA,
        remoteThreadId: remoteThreadA,
        at: t1,
        availability: "current",
        sequence: 1,
        requests: [{ requestId: "req-side-chat", revision: 1, kind: "command" }],
      });
      yield* relay.publishThread(sideChatId);
      assert.equal(publications.length, 1);
      assert.equal(publications[0]?.state?.threadId, THREAD_ID);
      assert.equal(publications[0]?.state?.phase, "waiting_for_approval");
      assert.equal(publications[0]?.state?.updatedAt, DateTime.formatIso(t1));

      yield* applyTask({
        eventId: "event:concurrent:b-asks",
        ownerThreadId: THREAD_ID,
        ownerRunId: parentRunId,
        taskId: taskB,
        remoteEnvId: envB,
        remoteThreadId: remoteThreadB,
        at: t2,
        availability: "current",
        sequence: 1,
        requests: [{ requestId: "req-b", revision: 1, kind: "command" }],
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 1);

      // Resolving the parent's own remote approval keeps the parent waiting while the side chat
      // still holds its approval, leaving only the side-chat remote wait active before restart.
      yield* applyTask({
        eventId: "event:concurrent:b-resolved",
        ownerThreadId: THREAD_ID,
        ownerRunId: parentRunId,
        taskId: taskB,
        remoteEnvId: envB,
        remoteThreadId: remoteThreadB,
        at: t2,
        availability: "current",
        sequence: 2,
        requests: [],
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 1);

      // 2. A parent rename event arriving during startup BEFORE the 1-second catch-up timer
      // must seed waiting children first so the parent never publishes ["running", "waiting_for_approval"].
      const startupEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const restartedBeforeCatchUp = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        domainEvents: Stream.fromQueue(startupEvents),
      });
      yield* restartedBeforeCatchUp.relay.start();
      const renameEvent: OrchestrationV2DomainEvent = {
        id: EventId.make("event:concurrent:startup-parent-rename"),
        type: "thread.metadata-updated",
        threadId: THREAD_ID,
        occurredAt: t2,
        payload: {
          createdBy: "user",
          creationSource: "web",
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Renamed during startup",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: beforeStartup,
          updatedAt: t2,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      };
      yield* store.apply(renameEvent);
      yield* Queue.offer(startupEvents, renameEvent);
      yield* Effect.yieldNow;
      yield* restartedBeforeCatchUp.relay.drain;
      yield* TestClock.adjust("1 second");
      yield* restartedBeforeCatchUp.relay.drain;
      assert.deepEqual(
        restartedBeforeCatchUp.publications.map((publication) => publication.state?.phase),
        ["waiting_for_approval"],
      );
      assert.equal(
        restartedBeforeCatchUp.publications[0]?.state?.threadTitle,
        "Renamed during startup",
      );
      assert.equal(
        restartedBeforeCatchUp.publications[0]?.state?.updatedAt,
        DateTime.formatIso(t1),
      );

      // If startup child discovery fails on that early parent event, do not publish running;
      // wait for the retry once discovery succeeds.
      let failedFirstUnscopedRead = false;
      const discoveryFailureEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const restartedWithDiscoveryFailure = yield* makeTestRelay({
        getAgentAwarenessSnapshot: (threadId, snapshotOptions) =>
          Effect.suspend(() => {
            if (threadId === undefined && !failedFirstUnscopedRead) {
              failedFirstUnscopedRead = true;
              return Effect.fail(
                new ProjectionStore.ProjectionStoreReadError({
                  threadId: ThreadId.make("thread:shell"),
                  cause: "transient awareness snapshot failure",
                }),
              );
            }
            return store.getAgentAwarenessSnapshot(threadId, snapshotOptions);
          }),
        domainEvents: Stream.fromQueue(discoveryFailureEvents),
      });
      yield* restartedWithDiscoveryFailure.relay.start();
      yield* Queue.offer(discoveryFailureEvents, renameEvent);
      yield* Effect.yieldNow;
      yield* restartedWithDiscoveryFailure.relay.drain;
      assert.equal(failedFirstUnscopedRead, true);
      assert.deepEqual(restartedWithDiscoveryFailure.publications, []);
      yield* TestClock.adjust("1 second");
      yield* restartedWithDiscoveryFailure.relay.drain;
      assert.deepEqual(
        restartedWithDiscoveryFailure.publications.map((publication) => publication.state?.phase),
        ["waiting_for_approval"],
      );
      assert.equal(
        restartedWithDiscoveryFailure.publications[0]?.state?.threadTitle,
        "Renamed during startup",
      );
      assert.equal(
        restartedWithDiscoveryFailure.publications[0]?.state?.updatedAt,
        DateTime.formatIso(t1),
      );

      // Also verify standard startup catch-up (without early parent events) publishes once with
      // the exact same phase and updatedAt and no transient running dip.
      const restarted = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
      });
      yield* restarted.relay.start();
      yield* TestClock.adjust("1 second");
      yield* restarted.relay.drain;
      assert.equal(restarted.publications.length, 1);
      assert.equal(restarted.publications[0]?.state?.phase, "waiting_for_approval");
      assert.equal(restarted.publications[0]?.state?.updatedAt, DateTime.formatIso(t1));

      // 3. Resolving the side-chat approval returns to running; a local-subagent remote question
      // while the parent holds a local approval stays tracked and surfaces when the local approval resolves.
      yield* applyTask({
        eventId: "event:concurrent:side-chat-resolved",
        ownerThreadId: sideChatId,
        ownerRunId: sideChatRunId,
        taskId: taskA,
        remoteEnvId: envA,
        remoteThreadId: remoteThreadA,
        at: t3,
        availability: "current",
        sequence: 2,
        requests: [],
      });
      yield* relay.publishThread(sideChatId);
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 2);
      assert.equal(publications[1]?.state?.phase, "running");

      const localRequestId = RuntimeRequestId.make("req:parent-local-approval");
      const localRequestNodeId = NodeId.make("node:parent-local-approval");
      yield* store.apply({
        id: EventId.make("event:concurrent:parent-local-approval"),
        type: "runtime-request.updated",
        threadId: THREAD_ID,
        runId: parentRunId,
        nodeId: localRequestNodeId,
        driver,
        providerInstanceId,
        occurredAt: t4,
        payload: {
          id: localRequestId,
          nodeId: localRequestNodeId,
          providerTurnId: null,
          nativeRequestRef: null,
          kind: "command",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: t4,
          resolvedAt: null,
        },
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 3);
      assert.equal(publications[2]?.state?.phase, "waiting_for_approval");

      yield* applyTask({
        eventId: "event:concurrent:local-subagent-remote-question",
        ownerThreadId: localSubagentId,
        ownerRunId: localSubagentRunId,
        taskId: NodeId.make("subagent:local-subagent-remote"),
        remoteEnvId: envB,
        remoteThreadId: ThreadId.make("thread:local-subagent-remote-peer"),
        at: t5,
        availability: "current",
        sequence: 1,
        requests: [{ requestId: "req-sub-remote", revision: 1, kind: "user_input" }],
      });
      yield* relay.publishThread(localSubagentId);
      // Parent stays waiting_for_approval while its own approval is pending.
      assert.equal(publications.length, 3);

      // Once the parent's local approval resolves, the tracked child remote question surfaces immediately.
      yield* store.apply({
        id: EventId.make("event:concurrent:parent-local-approval-resolved"),
        type: "runtime-request.updated",
        threadId: THREAD_ID,
        runId: parentRunId,
        nodeId: localRequestNodeId,
        driver,
        providerInstanceId,
        occurredAt: t6,
        payload: {
          id: localRequestId,
          nodeId: localRequestNodeId,
          providerTurnId: null,
          nativeRequestRef: null,
          kind: "command",
          status: "resolved",
          responseCapability: { type: "message" },
          createdAt: t4,
          resolvedAt: t6,
        },
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 4);
      assert.equal(publications[3]?.state?.threadId, THREAD_ID);
      assert.equal(publications[3]?.state?.phase, "waiting_for_input");
      assert.equal(publications[3]?.state?.updatedAt, DateTime.formatIso(t5));

      // Resolving the remote question returns to running; a subsequent remote approval alerts again.
      yield* applyTask({
        eventId: "event:concurrent:local-subagent-remote-question-resolved",
        ownerThreadId: localSubagentId,
        ownerRunId: localSubagentRunId,
        taskId: NodeId.make("subagent:local-subagent-remote"),
        remoteEnvId: envB,
        remoteThreadId: ThreadId.make("thread:local-subagent-remote-peer"),
        at: t7,
        availability: "current",
        sequence: 2,
        requests: [],
      });
      yield* relay.publishThread(localSubagentId);
      assert.equal(publications.length, 5);
      assert.equal(publications[4]?.state?.phase, "running");

      yield* applyTask({
        eventId: "event:concurrent:next-remote-approval",
        ownerThreadId: THREAD_ID,
        ownerRunId: parentRunId,
        taskId: taskB,
        remoteEnvId: envB,
        remoteThreadId: remoteThreadB,
        at: t8,
        availability: "current",
        sequence: 3,
        requests: [{ requestId: "req-next", revision: 3, kind: "command" }],
      });
      yield* relay.publishThread(THREAD_ID);
      assert.equal(publications.length, 6);
      assert.equal(publications[5]?.state?.phase, "waiting_for_approval");
      assert.equal(publications[5]?.state?.updatedAt, DateTime.formatIso(t8));
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provide(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

it.effect(
  "publishes a healthy parent's local approval on cold start when an unrelated side chat's persisted payload is unreadable",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");

      const createThread = (
        threadId: ThreadId,
        lineage: OrchestrationV2ThreadShell["lineage"],
        runId: RunId,
        title: string,
        runStatus: "running" | "completed" = "running",
      ) =>
        Effect.gen(function* () {
          yield* store.apply({
            id: EventId.make(`event:cold-start-corrupt:create:${threadId}`),
            type: "thread.created",
            threadId,
            occurredAt: t0,
            payload: {
              createdBy: "user",
              creationSource: "web",
              id: threadId,
              projectId: PROJECT_ID,
              title,
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage,
              forkedFrom: null,
              createdAt: t0,
              updatedAt: t0,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:cold-start-corrupt:run:${threadId}`),
            type: "run.created",
            threadId,
            runId,
            driver,
            providerInstanceId,
            occurredAt: t0,
            payload: {
              id: runId,
              threadId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:${threadId}`),
              rootNodeId: null,
              activeAttemptId: null,
              status: runStatus,
              requestedAt: t0,
              startedAt: t0,
              completedAt: runStatus === "completed" ? t0 : null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
        });

      const approvalRunId = RunId.make("run:cold-start-corrupt:approval");
      const otherParentId = SECOND_THREAD_ID;
      const otherParentRunId = RunId.make("run:cold-start-corrupt:other-parent");
      const corruptSideChatId = ThreadId.make("relay-corrupt-side-chat");
      const corruptSideChatRunId = RunId.make("run:cold-start-corrupt:side-chat");

      yield* createThread(
        THREAD_ID,
        { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
        approvalRunId,
        "Healthy approval parent",
      );
      yield* store.apply({
        id: EventId.make("event:cold-start-corrupt:local-approval"),
        type: "runtime-request.updated",
        threadId: THREAD_ID,
        runId: approvalRunId,
        nodeId: NodeId.make("node:cold-start-corrupt:local-approval"),
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: RuntimeRequestId.make("req:cold-start-corrupt:local-approval"),
          nodeId: NodeId.make("node:cold-start-corrupt:local-approval"),
          providerTurnId: null,
          nativeRequestRef: null,
          kind: "command",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: t1,
          resolvedAt: null,
        },
      });

      yield* createThread(
        otherParentId,
        { rootThreadId: otherParentId, parentThreadId: null, relationshipToParent: null },
        otherParentRunId,
        "Other parent",
      );
      yield* createThread(
        corruptSideChatId,
        {
          rootThreadId: otherParentId,
          parentThreadId: otherParentId,
          relationshipToParent: null,
          sideChat: true,
        },
        corruptSideChatRunId,
        "Corrupt side chat",
        "completed",
      );
      yield* store.apply({
        id: EventId.make("event:cold-start-corrupt:side-chat-remote"),
        type: "subagent.updated",
        threadId: corruptSideChatId,
        runId: corruptSideChatRunId,
        nodeId: NodeId.make("subagent:cold-start-corrupt:side-chat"),
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: NodeId.make("subagent:cold-start-corrupt:side-chat"),
          threadId: corruptSideChatId,
          runId: corruptSideChatRunId,
          parentNodeId: NodeId.make("node:cold-start-corrupt:side-chat"),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task",
          title: "Remote worker",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t1,
          remoteChild: {
            environmentId: EnvironmentId.make("env:corrupt-side-chat"),
            threadId: ThreadId.make("thread:remote-corrupt-side-chat"),
            label: "Remote peer",
            availability: "current",
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(t1),
              title: "Remote worker",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 1,
              requests: [
                {
                  environmentId: EnvironmentId.make("env:corrupt-side-chat"),
                  threadId: ThreadId.make("thread:remote-corrupt-side-chat"),
                  requestId: RuntimeRequestId.make("req:corrupt-side-chat"),
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                  firstObservedAt: DateTime.formatIso(t1),
                },
              ],
            },
          },
        },
      });

      // Remove title from the side chat row so decoding that row fails while healthy rows succeed.
      yield* sql`
        UPDATE orchestration_v2_projection_threads
        SET payload_json = json_remove(payload_json, '$.title')
        WHERE thread_id = ${corruptSideChatId}
      `;

      // Cold start with no fresh domain events: healthy parents publish on catch-up.
      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
      });
      yield* relay.start();
      yield* TestClock.adjust("1 second");
      yield* relay.drain;
      assert.deepEqual(
        publications
          .map((publication) => ({
            threadId: publication.state?.threadId,
            phase: publication.state?.phase,
          }))
          .toSorted((a, b) => (a.threadId ?? "").localeCompare(b.threadId ?? "")),
        [
          { threadId: THREAD_ID, phase: "waiting_for_approval" },
          { threadId: otherParentId, phase: "running" },
        ],
      );
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

it.effect(
  "treats a corrupt sibling subagent as a local veto matching main and never publishes running when family discovery fails",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
      const t2 = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
      const t3 = DateTime.makeUnsafe("2026-09-04T12:03:00.000Z");

      const createThread = (
        threadId: ThreadId,
        lineage: OrchestrationV2ThreadShell["lineage"],
        runId: RunId,
        title: string,
        runStatus: "running" | "completed" = "running",
      ) =>
        Effect.gen(function* () {
          yield* store.apply({
            id: EventId.make(`event:family-isolation:create:${threadId}`),
            type: "thread.created",
            threadId,
            occurredAt: t0,
            payload: {
              createdBy: lineage.relationshipToParent === "subagent" ? "agent" : "user",
              creationSource: lineage.relationshipToParent === "subagent" ? "mcp" : "web",
              id: threadId,
              projectId: PROJECT_ID,
              title,
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage,
              forkedFrom: null,
              createdAt: t0,
              updatedAt: t0,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:family-isolation:run:${threadId}`),
            type: "run.created",
            threadId,
            runId,
            driver,
            providerInstanceId,
            occurredAt: t0,
            payload: {
              id: runId,
              threadId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:${threadId}`),
              rootNodeId: null,
              activeAttemptId: null,
              status: runStatus,
              requestedAt: t0,
              startedAt: t0,
              completedAt: runStatus === "completed" ? t0 : null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
        });

      const parentRunId = RunId.make("run:family-isolation:parent");
      const sideChatId = ThreadId.make("relay-family-side-chat");
      const sideChatRunId = RunId.make("run:family-isolation:side-chat");
      const corruptSubagentId = ThreadId.make("relay-family-corrupt-subagent");
      const corruptSubagentRunId = RunId.make("run:family-isolation:corrupt-subagent");
      const localWaitParentId = SECOND_THREAD_ID;
      const localWaitRunId = RunId.make("run:family-isolation:local-wait");

      yield* createThread(
        THREAD_ID,
        { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
        parentRunId,
        "Parent thread",
      );
      yield* createThread(
        sideChatId,
        {
          rootThreadId: THREAD_ID,
          parentThreadId: THREAD_ID,
          relationshipToParent: null,
          sideChat: true,
        },
        sideChatRunId,
        "Side chat",
        "completed",
      );
      yield* createThread(
        corruptSubagentId,
        { rootThreadId: THREAD_ID, parentThreadId: THREAD_ID, relationshipToParent: "subagent" },
        corruptSubagentRunId,
        "Corrupt live subagent",
      );
      yield* createThread(
        localWaitParentId,
        { rootThreadId: localWaitParentId, parentThreadId: null, relationshipToParent: null },
        localWaitRunId,
        "Local wait parent",
      );

      yield* store.apply({
        id: EventId.make("event:family-isolation:side-chat-remote"),
        type: "subagent.updated",
        threadId: sideChatId,
        runId: sideChatRunId,
        nodeId: NodeId.make("subagent:family-isolation:side-chat"),
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: NodeId.make("subagent:family-isolation:side-chat"),
          threadId: sideChatId,
          runId: sideChatRunId,
          parentNodeId: NodeId.make("node:family-isolation:side-chat"),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote work",
          title: "Remote worker",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t1,
          remoteChild: {
            environmentId: EnvironmentId.make("env:family-isolation"),
            threadId: ThreadId.make("thread:remote-family-isolation"),
            label: "Remote peer",
            availability: "current",
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(t1),
              title: "Remote worker",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 1,
              requests: [
                {
                  environmentId: EnvironmentId.make("env:family-isolation"),
                  threadId: ThreadId.make("thread:remote-family-isolation"),
                  requestId: RuntimeRequestId.make("req:family-isolation"),
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                  firstObservedAt: DateTime.formatIso(t1),
                },
              ],
            },
          },
        },
      });

      yield* store.apply({
        id: EventId.make("event:family-isolation:local-approval"),
        type: "runtime-request.updated",
        threadId: localWaitParentId,
        runId: localWaitRunId,
        nodeId: NodeId.make("node:family-isolation:local-approval"),
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: RuntimeRequestId.make("req:family-isolation:local-approval"),
          nodeId: NodeId.make("node:family-isolation:local-approval"),
          providerTurnId: null,
          nativeRequestRef: null,
          kind: "command",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: t1,
          resolvedAt: null,
        },
      });

      // Corrupt a different live subagent in the same family as the healthy side chat.
      yield* sql`
        UPDATE orchestration_v2_projection_threads
        SET payload_json = json_remove(payload_json, '$.title')
        WHERE thread_id = ${corruptSubagentId}
      `;

      // 1. Restart with an early parent rename, then a side-chat title change: the corrupt
      // sibling subagent is reported as present-and-unreadable by discovery (never dropped),
      // which vetoes the remote layer so the parent publishes main's output (running@t2) once
      // without double transitions or remote takeover.
      const discovery = yield* store.getAgentAwarenessSnapshot(undefined, {
        rootThreadId: THREAD_ID,
      });
      assert.deepEqual(
        discovery.threads.map((thread) => thread.id),
        [sideChatId],
      );
      assert.deepEqual(
        discovery.unreadableThreads?.map((entry) => ({
          threadId: entry.threadId,
          ownerThreadId: entry.ownerThreadId,
        })),
        [{ threadId: corruptSubagentId, ownerThreadId: THREAD_ID }],
      );
      const events1 = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const restarted = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        domainEvents: Stream.fromQueue(events1),
      });
      yield* restarted.relay.start();

      const parentRename: OrchestrationV2DomainEvent = {
        id: EventId.make("event:family-isolation:parent-rename"),
        type: "thread.metadata-updated",
        threadId: THREAD_ID,
        occurredAt: t2,
        payload: {
          createdBy: "user",
          creationSource: "web",
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Renamed parent",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: t0,
          updatedAt: t2,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      };
      yield* store.apply(parentRename);
      yield* Queue.offer(events1, parentRename);
      yield* Effect.yieldNow;
      yield* restarted.relay.drain;
      yield* TestClock.adjust("1 second");
      yield* restarted.relay.drain;
      yield* TestClock.adjust("10 seconds");
      yield* restarted.relay.drain;

      const sideChatRename: OrchestrationV2DomainEvent = {
        id: EventId.make("event:family-isolation:side-chat-rename"),
        type: "thread.metadata-updated",
        threadId: sideChatId,
        occurredAt: t3,
        payload: {
          createdBy: "user",
          creationSource: "web",
          id: sideChatId,
          projectId: PROJECT_ID,
          title: "Renamed side chat",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: THREAD_ID,
            parentThreadId: THREAD_ID,
            relationshipToParent: null,
            sideChat: true,
          },
          forkedFrom: null,
          createdAt: t0,
          updatedAt: t3,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      };
      yield* store.apply(sideChatRename);
      yield* Queue.offer(events1, sideChatRename);
      yield* Effect.yieldNow;
      yield* restarted.relay.drain;

      const parentPublications = restarted.publications.filter(
        (publication) => publication.state?.threadId === THREAD_ID,
      );
      assert.deepEqual(
        parentPublications.map((publication) => publication.state?.phase),
        ["running"],
      );
      assert.equal(parentPublications[0]?.state?.updatedAt, DateTime.formatIso(t2));

      // 2. When family discovery itself cannot complete, leave the relay's state untouched
      // (never publish running as a fallback), while a parent with its own local wait still
      // publishes immediately.
      const events2 = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const failingDiscovery = yield* makeTestRelay({
        getAgentAwarenessSnapshot: (threadId, snapshotOptions) =>
          threadId === undefined
            ? Effect.fail(
                new ProjectionStore.ProjectionStoreReadError({
                  threadId: ThreadId.make("thread:shell"),
                  cause: "persistent discovery failure",
                }),
              )
            : store.getAgentAwarenessSnapshot(threadId, snapshotOptions),
        domainEvents: Stream.fromQueue(events2),
      });
      yield* failingDiscovery.relay.start();
      yield* Queue.offer(events2, parentRename);
      yield* Effect.yieldNow;
      yield* failingDiscovery.relay.drain;
      yield* TestClock.adjust("1 second");
      yield* failingDiscovery.relay.drain;
      yield* TestClock.adjust("2 seconds");
      yield* failingDiscovery.relay.drain;
      yield* TestClock.adjust("1 minute");
      yield* failingDiscovery.relay.drain;
      assert.deepEqual(failingDiscovery.publications, []);

      yield* failingDiscovery.relay.publishThread(localWaitParentId);
      assert.deepEqual(
        failingDiscovery.publications.map((publication) => ({
          threadId: publication.state?.threadId,
          phase: publication.state?.phase,
        })),
        [{ threadId: localWaitParentId, phase: "waiting_for_approval" }],
      );
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

it.effect(
  "ignores malformed remote request array elements in SQL on cold start without blocking healthy parents",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");

      const createThread = (
        threadId: ThreadId,
        lineage: OrchestrationV2ThreadShell["lineage"],
        runId: RunId,
        title: string,
        runStatus: "running" | "completed" = "running",
      ) =>
        Effect.gen(function* () {
          yield* store.apply({
            id: EventId.make(`event:malformed-requests:create:${threadId}`),
            type: "thread.created",
            threadId,
            occurredAt: t0,
            payload: {
              createdBy: "user",
              creationSource: "web",
              id: threadId,
              projectId: PROJECT_ID,
              title,
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage,
              forkedFrom: null,
              createdAt: t0,
              updatedAt: t0,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:malformed-requests:run:${threadId}`),
            type: "run.created",
            threadId,
            runId,
            driver,
            providerInstanceId,
            occurredAt: t0,
            payload: {
              id: runId,
              threadId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:${threadId}`),
              rootNodeId: null,
              activeAttemptId: null,
              status: runStatus,
              requestedAt: t0,
              startedAt: t0,
              completedAt: runStatus === "completed" ? t0 : null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
        });

      const approvalRunId = RunId.make("run:malformed-requests:approval");
      const otherParentId = SECOND_THREAD_ID;
      const otherParentRunId = RunId.make("run:malformed-requests:other");
      const brokenSideChatId = ThreadId.make("relay-broken-requests-side-chat");
      const brokenSideChatRunId = RunId.make("run:malformed-requests:side-chat");
      const brokenTaskId = NodeId.make("subagent:malformed-requests:side-chat");

      yield* createThread(
        THREAD_ID,
        { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
        approvalRunId,
        "Healthy approval parent",
      );
      yield* store.apply({
        id: EventId.make("event:malformed-requests:local-approval"),
        type: "runtime-request.updated",
        threadId: THREAD_ID,
        runId: approvalRunId,
        nodeId: NodeId.make("node:malformed-requests:local-approval"),
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: RuntimeRequestId.make("req:malformed-requests:local-approval"),
          nodeId: NodeId.make("node:malformed-requests:local-approval"),
          providerTurnId: null,
          nativeRequestRef: null,
          kind: "command",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: t1,
          resolvedAt: null,
        },
      });

      yield* createThread(
        otherParentId,
        { rootThreadId: otherParentId, parentThreadId: null, relationshipToParent: null },
        otherParentRunId,
        "Other parent",
      );
      yield* createThread(
        brokenSideChatId,
        {
          rootThreadId: otherParentId,
          parentThreadId: otherParentId,
          relationshipToParent: null,
          sideChat: true,
        },
        brokenSideChatRunId,
        "Broken requests side chat",
        "completed",
      );
      yield* store.apply({
        id: EventId.make("event:malformed-requests:side-chat-remote"),
        type: "subagent.updated",
        threadId: brokenSideChatId,
        runId: brokenSideChatRunId,
        nodeId: brokenTaskId,
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: brokenTaskId,
          threadId: brokenSideChatId,
          runId: brokenSideChatRunId,
          parentNodeId: NodeId.make("node:malformed-requests:side-chat"),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task",
          title: "Remote worker",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t1,
          remoteChild: {
            environmentId: EnvironmentId.make("env:malformed-requests"),
            threadId: ThreadId.make("thread:remote-malformed-requests"),
            label: "Remote peer",
            availability: "current",
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(t1),
              title: "Remote worker",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 1,
              requests: [
                {
                  environmentId: EnvironmentId.make("env:malformed-requests"),
                  threadId: ThreadId.make("thread:remote-malformed-requests"),
                  requestId: RuntimeRequestId.make("req:malformed-requests"),
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                  firstObservedAt: DateTime.formatIso(t1),
                },
              ],
            },
          },
        },
      });

      // Replace snapshot.requests with a non-object JSON element ["broken"].
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(payload_json, '$.remoteChild.snapshot.requests', json('["broken"]'))
        WHERE subagent_id = ${brokenTaskId}
      `;

      // Targeted read of the side chat treats the malformed element as absent instead of failing.
      const targetedSideChat = yield* store.getAgentAwarenessSnapshot(brokenSideChatId);
      assert.equal(targetedSideChat.threads[0]?.remotePendingRequest, null);
      assert.deepEqual(targetedSideChat.threads[0]?.remotePendingRequests, []);

      // Cold start with no fresh domain events: healthy parents publish on catch-up.
      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
      });
      yield* relay.start();
      yield* TestClock.adjust("1 second");
      yield* relay.drain;
      assert.deepEqual(
        publications
          .map((publication) => ({
            threadId: publication.state?.threadId,
            phase: publication.state?.phase,
          }))
          .toSorted((a, b) => (a.threadId ?? "").localeCompare(b.threadId ?? "")),
        [
          { threadId: THREAD_ID, phase: "waiting_for_approval" },
          { threadId: otherParentId, phase: "running" },
        ],
      );
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

it.effect(
  "drops an unreadable tracked side chat on resolution without blocking the parent's running or local question updates",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
      const t2 = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
      const t3 = DateTime.makeUnsafe("2026-09-04T12:03:00.000Z");

      const createThread = (
        threadId: ThreadId,
        lineage: OrchestrationV2ThreadShell["lineage"],
        runId: RunId,
        title: string,
        runStatus: "running" | "completed" = "running",
      ) =>
        Effect.gen(function* () {
          yield* store.apply({
            id: EventId.make(`event:unreadable-tracked:create:${threadId}`),
            type: "thread.created",
            threadId,
            occurredAt: t0,
            payload: {
              createdBy: "user",
              creationSource: "web",
              id: threadId,
              projectId: PROJECT_ID,
              title,
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage,
              forkedFrom: null,
              createdAt: t0,
              updatedAt: t0,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:unreadable-tracked:run:${threadId}`),
            type: "run.created",
            threadId,
            runId,
            driver,
            providerInstanceId,
            occurredAt: t0,
            payload: {
              id: runId,
              threadId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:${threadId}`),
              rootNodeId: null,
              activeAttemptId: null,
              status: runStatus,
              requestedAt: t0,
              startedAt: t0,
              completedAt: runStatus === "completed" ? t0 : null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
        });

      const parentRunId = RunId.make("run:unreadable-tracked:parent");
      const sideChatId = ThreadId.make("relay-unreadable-tracked-side-chat");
      const sideChatRunId = RunId.make("run:unreadable-tracked:side-chat");
      const taskId = NodeId.make("subagent:unreadable-tracked:side-chat");
      const remoteEnvId = EnvironmentId.make("env:unreadable-tracked");
      const remoteThreadId = ThreadId.make("thread:remote-unreadable-tracked");

      yield* createThread(
        THREAD_ID,
        { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
        parentRunId,
        "Parent thread",
      );
      yield* createThread(
        sideChatId,
        {
          rootThreadId: THREAD_ID,
          parentThreadId: THREAD_ID,
          relationshipToParent: null,
          sideChat: true,
        },
        sideChatRunId,
        "Side chat",
        "completed",
      );

      const makeRemoteSubagentEvent = (
        id: string,
        sequence: number,
        at: DateTime.Utc,
        pending: boolean,
      ): OrchestrationV2DomainEvent => ({
        id: EventId.make(id),
        type: "subagent.updated",
        threadId: sideChatId,
        runId: sideChatRunId,
        nodeId: taskId,
        driver,
        providerInstanceId,
        occurredAt: at,
        payload: {
          id: taskId,
          threadId: sideChatId,
          runId: sideChatRunId,
          parentNodeId: NodeId.make("node:unreadable-tracked:side-chat"),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote work",
          title: "Remote worker",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done",
          startedAt: t0,
          completedAt: t0,
          updatedAt: at,
          remoteChild: {
            environmentId: remoteEnvId,
            threadId: remoteThreadId,
            label: "Remote peer",
            availability: "current",
            snapshot: {
              sequence,
              observedAt: DateTime.formatIso(at),
              title: "Remote worker",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: pending ? 1 : 0,
              requests: pending
                ? [
                    {
                      environmentId: remoteEnvId,
                      threadId: remoteThreadId,
                      requestId: RuntimeRequestId.make("req:unreadable-tracked"),
                      revision: 1,
                      kind: "command",
                      responseType: "live",
                      firstObservedAt: DateTime.formatIso(t1),
                    },
                  ]
                : [],
            },
          },
        },
      });

      const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        domainEvents: Stream.fromQueue(domainEvents),
      });
      yield* relay.start();

      // 1. Parent publishes waiting_for_approval for the side chat's remote request.
      const pendingEvent = makeRemoteSubagentEvent("event:unreadable-tracked:pending", 1, t1, true);
      yield* store.apply(pendingEvent);
      yield* Queue.offer(domainEvents, pendingEvent);
      yield* Effect.yieldNow;
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => ({
          threadId: publication.state?.threadId,
          phase: publication.state?.phase,
        })),
        [{ threadId: THREAD_ID, phase: "waiting_for_approval" }],
      );

      // 2. The side chat row becomes unreadable, then a real subagent.updated with requests: [] arrives.
      yield* sql`
        UPDATE orchestration_v2_projection_threads
        SET payload_json = json_remove(payload_json, '$.title')
        WHERE thread_id = ${sideChatId}
      `;
      const resolvedEvent = makeRemoteSubagentEvent(
        "event:unreadable-tracked:resolved",
        2,
        t2,
        false,
      );
      yield* store.apply(resolvedEvent);
      yield* Queue.offer(domainEvents, resolvedEvent);
      yield* Effect.yieldNow;
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => ({
          threadId: publication.state?.threadId,
          phase: publication.state?.phase,
        })),
        [
          { threadId: THREAD_ID, phase: "waiting_for_approval" },
          { threadId: THREAD_ID, phase: "running" },
        ],
      );

      // 3. The parent's next local question publishes immediately.
      const localQuestionEvent: OrchestrationV2DomainEvent = {
        id: EventId.make("event:unreadable-tracked:local-question"),
        type: "runtime-request.updated",
        threadId: THREAD_ID,
        runId: parentRunId,
        nodeId: NodeId.make("node:unreadable-tracked:local-question"),
        driver,
        providerInstanceId,
        occurredAt: t3,
        payload: {
          id: RuntimeRequestId.make("req:unreadable-tracked:local-question"),
          nodeId: NodeId.make("node:unreadable-tracked:local-question"),
          providerTurnId: null,
          nativeRequestRef: null,
          kind: "user_input",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: t3,
          resolvedAt: null,
        },
      };
      yield* store.apply(localQuestionEvent);
      yield* Queue.offer(domainEvents, localQuestionEvent);
      yield* Effect.yieldNow;
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => ({
          threadId: publication.state?.threadId,
          phase: publication.state?.phase,
        })),
        [
          { threadId: THREAD_ID, phase: "waiting_for_approval" },
          { threadId: THREAD_ID, phase: "running" },
          { threadId: THREAD_ID, phase: "waiting_for_input" },
        ],
      );
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

describe("isolates corrupt projection rows on a completed remote-only side chat during cold start", () => {
  it.effect.each([
    "thread",
    "run",
    "subagent",
    "provider thread",
    "turn item",
    "malformed pendingBackgroundTasks element",
  ] as const)("publishes healthy parents on cold start when %s row is corrupt", (corruptTable) =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
      // Put the clock past the 15-minute completedAfter window so the completed side chat is
      // outside baseline catch-up and is only reached through remote-only discovery.
      yield* TestClock.setTime(DateTime.toEpochMillis(t1) + 20 * 60_000);

      const createThread = (
        threadId: ThreadId,
        lineage: OrchestrationV2ThreadShell["lineage"],
        runId: RunId,
        title: string,
        runStatus: "running" | "completed" = "running",
      ) =>
        Effect.gen(function* () {
          yield* store.apply({
            id: EventId.make(`event:corrupt-side-chat:${corruptTable}:create:${threadId}`),
            type: "thread.created",
            threadId,
            occurredAt: t0,
            payload: {
              createdBy: "user",
              creationSource: "web",
              id: threadId,
              projectId: PROJECT_ID,
              title,
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage,
              forkedFrom: null,
              createdAt: t0,
              updatedAt: t0,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:corrupt-side-chat:${corruptTable}:run:${threadId}`),
            type: "run.created",
            threadId,
            runId,
            driver,
            providerInstanceId,
            occurredAt: t0,
            payload: {
              id: runId,
              threadId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:${threadId}`),
              rootNodeId: null,
              activeAttemptId: null,
              status: runStatus,
              requestedAt: t0,
              startedAt: t0,
              completedAt: runStatus === "completed" ? t0 : null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
        });

      const approvalRunId = RunId.make(`run:corrupt-side-chat:${corruptTable}:approval`);
      const otherParentId = SECOND_THREAD_ID;
      const otherParentRunId = RunId.make(`run:corrupt-side-chat:${corruptTable}:other`);
      const corruptSideChatId = ThreadId.make(`relay-corrupt-side-chat-${corruptTable}`);
      const corruptSideChatRunId = RunId.make(`run:corrupt-side-chat:${corruptTable}:side-chat`);

      yield* createThread(
        THREAD_ID,
        { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
        approvalRunId,
        "Healthy approval parent",
      );
      yield* store.apply({
        id: EventId.make(`event:corrupt-side-chat:${corruptTable}:local-approval`),
        type: "runtime-request.updated",
        threadId: THREAD_ID,
        runId: approvalRunId,
        nodeId: NodeId.make(`node:corrupt-side-chat:${corruptTable}:local-approval`),
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: RuntimeRequestId.make(`req:corrupt-side-chat:${corruptTable}:local-approval`),
          nodeId: NodeId.make(`node:corrupt-side-chat:${corruptTable}:local-approval`),
          providerTurnId: null,
          nativeRequestRef: null,
          kind: "command",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: t1,
          resolvedAt: null,
        },
      });

      yield* createThread(
        otherParentId,
        { rootThreadId: otherParentId, parentThreadId: null, relationshipToParent: null },
        otherParentRunId,
        "Healthy running parent",
      );
      yield* createThread(
        corruptSideChatId,
        {
          rootThreadId: otherParentId,
          parentThreadId: otherParentId,
          relationshipToParent: null,
          sideChat: true,
        },
        corruptSideChatRunId,
        "Side chat",
        "completed",
      );
      yield* store.apply({
        id: EventId.make(`event:corrupt-side-chat:${corruptTable}:side-chat-remote`),
        type: "subagent.updated",
        threadId: corruptSideChatId,
        runId: corruptSideChatRunId,
        nodeId: NodeId.make(`subagent:corrupt-side-chat:${corruptTable}:side-chat`),
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: NodeId.make(`subagent:corrupt-side-chat:${corruptTable}:side-chat`),
          threadId: corruptSideChatId,
          runId: corruptSideChatRunId,
          parentNodeId: NodeId.make(`node:corrupt-side-chat:${corruptTable}:side-chat`),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task",
          title: "Remote worker",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t1,
          remoteChild: {
            environmentId: EnvironmentId.make(`env:corrupt-side-chat:${corruptTable}`),
            threadId: ThreadId.make(`thread:remote-corrupt-side-chat:${corruptTable}`),
            label: "Remote peer",
            availability: "current",
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(t1),
              title: "Remote worker",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 1,
              requests: [
                {
                  environmentId: EnvironmentId.make(`env:corrupt-side-chat:${corruptTable}`),
                  threadId: ThreadId.make(`thread:remote-corrupt-side-chat:${corruptTable}`),
                  requestId: RuntimeRequestId.make(`req:corrupt-side-chat:${corruptTable}`),
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                  firstObservedAt: DateTime.formatIso(t1),
                },
              ],
            },
          },
        },
      });

      switch (corruptTable) {
        case "thread":
          yield* sql`
              UPDATE orchestration_v2_projection_threads
              SET payload_json = '{broken'
              WHERE thread_id = ${corruptSideChatId}
            `;
          break;
        case "run":
          yield* sql`
              UPDATE orchestration_v2_projection_runs
              SET payload_json = '{broken'
              WHERE run_id = ${corruptSideChatRunId}
            `;
          break;
        case "subagent": {
          const extraSubagentId = NodeId.make(`subagent:corrupt-side-chat:${corruptTable}:extra`);
          yield* store.apply({
            id: EventId.make(`event:corrupt-side-chat:${corruptTable}:extra-subagent`),
            type: "subagent.updated",
            threadId: corruptSideChatId,
            runId: corruptSideChatRunId,
            nodeId: extraSubagentId,
            driver,
            providerInstanceId,
            occurredAt: t1,
            payload: {
              id: extraSubagentId,
              threadId: corruptSideChatId,
              runId: corruptSideChatRunId,
              parentNodeId: NodeId.make(`node:corrupt-side-chat:${corruptTable}:extra`),
              origin: "app_owned",
              createdBy: "agent",
              driver,
              providerInstanceId,
              providerThreadId: null,
              childThreadId: null,
              nativeTaskRef: null,
              prompt: "Extra task",
              title: "Extra worker",
              model: null,
              completionWake: "always",
              completionDelivery: { state: "pending", observedByRunId: null },
              status: "completed",
              result: "Working",
              startedAt: t0,
              completedAt: t0,
              updatedAt: t1,
              remoteChild: {
                environmentId: EnvironmentId.make(`env:corrupt-side-chat:${corruptTable}:extra`),
                threadId: ThreadId.make(`thread:remote-corrupt-side-chat:${corruptTable}:extra`),
                label: "Remote peer 2",
                availability: "current",
                snapshot: {
                  sequence: 1,
                  observedAt: DateTime.formatIso(t1),
                  title: "Extra worker",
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
            },
          });
          yield* sql`
              UPDATE orchestration_v2_projection_subagents
              SET payload_json = '{broken'
              WHERE subagent_id = ${extraSubagentId}
            `;
          break;
        }
        case "provider thread": {
          const providerThreadId = ProviderThreadId.make(
            `provider-thread:corrupt-side-chat:${corruptTable}`,
          );
          yield* store.apply({
            id: EventId.make(`event:corrupt-side-chat:${corruptTable}:provider-thread`),
            type: "provider-thread.updated",
            threadId: corruptSideChatId,
            occurredAt: t0,
            payload: {
              id: providerThreadId,
              appThreadId: corruptSideChatId,
              driver,
              providerInstanceId,
              providerSessionId: null,
              ownerNodeId: null,
              nativeThreadRef: null,
              nativeConversationHeadRef: null,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              status: "active",
              firstRunOrdinal: 1,
              createdAt: t0,
              updatedAt: t0,
            },
          });
          yield* sql`
              UPDATE orchestration_v2_projection_provider_threads
              SET payload_json = '{broken'
              WHERE provider_thread_id = ${providerThreadId}
            `;
          break;
        }
        case "turn item": {
          const itemId = TurnItemId.make(`item:corrupt-side-chat:${corruptTable}`);
          yield* store.apply({
            id: EventId.make(`event:corrupt-side-chat:${corruptTable}:turn-item`),
            type: "turn-item.updated",
            threadId: corruptSideChatId,
            runId: corruptSideChatRunId,
            driver,
            occurredAt: t0,
            payload: {
              id: itemId,
              threadId: corruptSideChatId,
              runId: corruptSideChatRunId,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "running",
              title: "Pending command",
              startedAt: t0,
              completedAt: null,
              updatedAt: t0,
              type: "command_execution",
              input: "echo test",
            },
          });
          yield* sql`
              UPDATE orchestration_v2_projection_turn_items
              SET payload_json = '{broken'
              WHERE turn_item_id = ${itemId}
            `;
          break;
        }
        case "malformed pendingBackgroundTasks element": {
          const providerThreadId = ProviderThreadId.make(
            `provider-thread:corrupt-side-chat:${corruptTable}`,
          );
          yield* store.apply({
            id: EventId.make(`event:corrupt-side-chat:${corruptTable}:provider-thread`),
            type: "provider-thread.updated",
            threadId: corruptSideChatId,
            occurredAt: t0,
            payload: {
              id: providerThreadId,
              appThreadId: corruptSideChatId,
              driver,
              providerInstanceId,
              providerSessionId: null,
              ownerNodeId: null,
              nativeThreadRef: null,
              nativeConversationHeadRef: null,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              status: "active",
              firstRunOrdinal: 1,
              createdAt: t0,
              updatedAt: t0,
            },
          });
          yield* sql`
              UPDATE orchestration_v2_projection_provider_threads
              SET payload_json = json_set(payload_json, '$.pendingBackgroundTasks', json('["broken"]'))
              WHERE provider_thread_id = ${providerThreadId}
            `;
          break;
        }
      }

      // The targeted read of the corrupt side chat itself fails, except that a thread with an
      // unreadable run row is still read, without that run.
      const targeted = yield* Effect.exit(store.getAgentAwarenessSnapshot(corruptSideChatId));
      assert.equal(Exit.isFailure(targeted), corruptTable !== "run");

      // Cold start with no fresh domain events: both healthy parents publish cleanly on catch-up.
      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
      });
      yield* relay.start();
      yield* TestClock.adjust("1 second");
      yield* relay.drain;
      assert.deepEqual(
        publications
          .map((publication) => ({
            threadId: publication.state?.threadId,
            phase: publication.state?.phase,
          }))
          .toSorted((a, b) => (a.threadId ?? "").localeCompare(b.threadId ?? "")),
        [
          { threadId: THREAD_ID, phase: "waiting_for_approval" },
          {
            threadId: otherParentId,
            // Its side chat's approval still counts when only a run row there is unreadable.
            phase: corruptTable === "run" ? "waiting_for_approval" : "running",
          },
        ],
      );
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
  );
});

describe("publishes a local subagent approval before catch-up when a sibling has a malformed JSON array element", () => {
  it.effect.each(["pendingBackgroundTasks", "pullRequests"] as const)(
    "publishes parent waiting_for_approval once and keeps root discovery working with malformed %s",
    (malformedArray) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
        const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(t1) + 20 * 60_000);

        const createThread = (
          threadId: ThreadId,
          lineage: OrchestrationV2ThreadShell["lineage"],
          runId: RunId,
          title: string,
          runStatus: "running" | "completed" = "running",
        ) =>
          Effect.gen(function* () {
            yield* store.apply({
              id: EventId.make(`event:sibling-malformed:${malformedArray}:create:${threadId}`),
              type: "thread.created",
              threadId,
              occurredAt: t0,
              payload: {
                createdBy: lineage.relationshipToParent === "subagent" ? "agent" : "user",
                creationSource: lineage.relationshipToParent === "subagent" ? "mcp" : "web",
                id: threadId,
                projectId: PROJECT_ID,
                title,
                providerInstanceId,
                modelSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: null,
                activeProviderThreadId: null,
                lineage,
                forkedFrom: null,
                createdAt: t0,
                updatedAt: t0,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                lastVisitedAt: null,
                deletedAt: null,
              },
            });
            yield* store.apply({
              id: EventId.make(`event:sibling-malformed:${malformedArray}:run:${threadId}`),
              type: "run.created",
              threadId,
              runId,
              driver,
              providerInstanceId,
              occurredAt: t0,
              payload: {
                id: runId,
                threadId,
                ordinal: 1,
                providerInstanceId,
                modelSelection,
                providerThreadId: null,
                userMessageId: MessageId.make(`msg:${threadId}`),
                rootNodeId: null,
                activeAttemptId: null,
                status: runStatus,
                requestedAt: t0,
                startedAt: t0,
                completedAt: runStatus === "completed" ? t0 : null,
                checkpointId: null,
                contextHandoffId: null,
              },
            });
          });

        const parentRunId = RunId.make(`run:sibling-malformed:${malformedArray}:parent`);
        const healthySubagentId = ThreadId.make(`relay-healthy-subagent-${malformedArray}`);
        const healthySubagentRunId = RunId.make(`run:sibling-malformed:${malformedArray}:subagent`);
        const corruptSiblingId = ThreadId.make(`relay-corrupt-sibling-${malformedArray}`);
        const corruptSiblingRunId = RunId.make(`run:sibling-malformed:${malformedArray}:sibling`);

        yield* createThread(
          THREAD_ID,
          { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          parentRunId,
          "Parent thread",
        );
        yield* createThread(
          healthySubagentId,
          { rootThreadId: THREAD_ID, parentThreadId: THREAD_ID, relationshipToParent: "subagent" },
          healthySubagentRunId,
          "Healthy subagent",
        );

        if (malformedArray === "pendingBackgroundTasks") {
          yield* createThread(
            corruptSiblingId,
            {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: null,
              sideChat: true,
            },
            corruptSiblingRunId,
            "Sibling side chat",
            "completed",
          );
          const providerThreadId = ProviderThreadId.make(
            `provider-thread:sibling-malformed:${malformedArray}`,
          );
          yield* store.apply({
            id: EventId.make(`event:sibling-malformed:${malformedArray}:provider-thread`),
            type: "provider-thread.updated",
            threadId: corruptSiblingId,
            occurredAt: t0,
            payload: {
              id: providerThreadId,
              appThreadId: corruptSiblingId,
              driver,
              providerInstanceId,
              providerSessionId: null,
              ownerNodeId: null,
              nativeThreadRef: null,
              nativeConversationHeadRef: null,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              status: "active",
              firstRunOrdinal: 1,
              createdAt: t0,
              updatedAt: t0,
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_provider_threads
            SET payload_json = json_set(payload_json, '$.pendingBackgroundTasks', json('["broken"]'))
            WHERE provider_thread_id = ${providerThreadId}
          `;
        } else {
          yield* createThread(
            corruptSiblingId,
            {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: "subagent",
            },
            corruptSiblingRunId,
            "Completed sibling subagent",
            "completed",
          );
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(payload_json, '$.pullRequests', json('["broken"]'))
            WHERE thread_id = ${corruptSiblingId}
          `;
        }

        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const { relay, publications } = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* relay.start();

        // Local subagent requests approval before the 1-second startup catch-up fires.
        const subagentApproval: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:sibling-malformed:${malformedArray}:approval`),
          type: "runtime-request.updated",
          threadId: healthySubagentId,
          runId: healthySubagentRunId,
          nodeId: NodeId.make(`node:sibling-malformed:${malformedArray}:approval`),
          driver,
          providerInstanceId,
          occurredAt: t1,
          payload: {
            id: RuntimeRequestId.make(`req:sibling-malformed:${malformedArray}:approval`),
            nodeId: NodeId.make(`node:sibling-malformed:${malformedArray}:approval`),
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: t1,
            resolvedAt: null,
          },
        };
        yield* store.apply(subagentApproval);
        yield* Queue.offer(domainEvents, subagentApproval);
        yield* Effect.yieldNow;
        yield* relay.drain;

        assert.deepEqual(
          publications.map((publication) => ({
            threadId: publication.state?.threadId,
            phase: publication.state?.phase,
          })),
          [{ threadId: THREAD_ID, phase: "waiting_for_approval" }],
        );

        // Root discovery itself also isolates the malformed sibling and returns the healthy child.
        const rootDiscovery = yield* store.getAgentAwarenessSnapshot(undefined, {
          rootThreadId: THREAD_ID,
        });
        assert.deepEqual(
          rootDiscovery.threads.map((thread) => thread.id),
          [healthySubagentId],
        );

        // Startup catch-up completes cleanly without duplicating or dropping the parent approval.
        yield* TestClock.adjust("1 second");
        yield* relay.drain;
        assert.deepEqual(
          publications.map((publication) => ({
            threadId: publication.state?.threadId,
            phase: publication.state?.phase,
          })),
          [{ threadId: THREAD_ID, phase: "waiting_for_approval" }],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );
});

it.effect(
  "drops remote requests with missing ids or unknown kinds so they never create a phantom wait that suppresses a real local approval",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
      const t2 = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
      const parentRunId = RunId.make("run:invalid-remote-request:parent");
      const taskId = NodeId.make("subagent:invalid-remote-request:task");

      yield* store.apply({
        id: EventId.make("event:invalid-remote-request:create"),
        type: "thread.created",
        threadId: THREAD_ID,
        occurredAt: t0,
        payload: {
          createdBy: "user",
          creationSource: "web",
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: t0,
          updatedAt: t0,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      });
      yield* store.apply({
        id: EventId.make("event:invalid-remote-request:run"),
        type: "run.created",
        threadId: THREAD_ID,
        runId: parentRunId,
        driver,
        providerInstanceId,
        occurredAt: t0,
        payload: {
          id: parentRunId,
          threadId: THREAD_ID,
          ordinal: 1,
          providerInstanceId,
          modelSelection,
          providerThreadId: null,
          userMessageId: MessageId.make("msg:invalid-remote-request"),
          rootNodeId: null,
          activeAttemptId: null,
          status: "running",
          requestedAt: t0,
          startedAt: t0,
          completedAt: null,
          checkpointId: null,
          contextHandoffId: null,
        },
      });
      yield* store.apply({
        id: EventId.make("event:invalid-remote-request:subagent"),
        type: "subagent.updated",
        threadId: THREAD_ID,
        runId: parentRunId,
        nodeId: taskId,
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: taskId,
          threadId: THREAD_ID,
          runId: parentRunId,
          parentNodeId: NodeId.make("node:invalid-remote-request:task"),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task",
          title: "Remote worker",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t1,
          remoteChild: {
            environmentId: EnvironmentId.make("env:invalid-remote-request"),
            threadId: ThreadId.make("thread:remote-invalid-remote-request"),
            label: "Remote peer",
            availability: "current",
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(t1),
              title: "Remote worker",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 1,
              requests: [
                {
                  environmentId: EnvironmentId.make("env:invalid-remote-request"),
                  threadId: ThreadId.make("thread:remote-invalid-remote-request"),
                  requestId: RuntimeRequestId.make("req:placeholder"),
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                  firstObservedAt: DateTime.formatIso(t1),
                },
              ],
            },
          },
        },
      });

      // Replace snapshot.requests with two invalid entries: missing/null ids and an unknown kind.
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(
          payload_json,
          '$.remoteChild.snapshot.requests',
          json('[
            {"environmentId":null,"threadId":null,"requestId":null,"revision":1,"kind":"command","responseType":"live"},
            {"environmentId":"env:invalid-remote-request","threadId":"thread:remote-invalid-remote-request","requestId":"req:unknown","revision":1,"kind":"unknown_kind","responseType":"live"}
          ]')
        )
        WHERE subagent_id = ${taskId}
      `;

      const targeted = yield* store.getAgentAwarenessSnapshot(THREAD_ID);
      assert.equal(targeted.threads[0]?.remotePendingRequest, null);
      assert.deepEqual(targeted.threads[0]?.remotePendingRequests, []);

      const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        domainEvents: Stream.fromQueue(domainEvents),
      });
      yield* relay.start();
      yield* TestClock.adjust("1 second");
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running"],
      );

      // A genuine local approval still transitions the parent to waiting_for_approval.
      const localApproval: OrchestrationV2DomainEvent = {
        id: EventId.make("event:invalid-remote-request:local-approval"),
        type: "runtime-request.updated",
        threadId: THREAD_ID,
        runId: parentRunId,
        nodeId: NodeId.make("node:invalid-remote-request:local-approval"),
        driver,
        providerInstanceId,
        occurredAt: t2,
        payload: {
          id: RuntimeRequestId.make("req:invalid-remote-request:local-approval"),
          nodeId: NodeId.make("node:invalid-remote-request:local-approval"),
          providerTurnId: null,
          nativeRequestRef: null,
          kind: "command",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: t2,
          resolvedAt: null,
        },
      };
      yield* store.apply(localApproval);
      yield* Queue.offer(domainEvents, localApproval);
      yield* Effect.yieldNow;
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "waiting_for_approval"],
      );
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

it.effect(
  "isolates a sibling remote task with numeric observedAt and null requestId so a valid remote approval never drops or re-alerts",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
      const t2 = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
      const t3 = DateTime.makeUnsafe("2026-09-04T12:03:00.000Z");
      const parentRunId = RunId.make("run:per-entry-remote:parent");
      const taskAId = NodeId.make("subagent:per-entry-remote:a");
      const taskBId = NodeId.make("subagent:per-entry-remote:b");

      yield* store.apply({
        id: EventId.make("event:per-entry-remote:create"),
        type: "thread.created",
        threadId: THREAD_ID,
        occurredAt: t0,
        payload: {
          createdBy: "user",
          creationSource: "web",
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: t0,
          updatedAt: t0,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      });
      yield* store.apply({
        id: EventId.make("event:per-entry-remote:run"),
        type: "run.created",
        threadId: THREAD_ID,
        runId: parentRunId,
        driver,
        providerInstanceId,
        occurredAt: t0,
        payload: {
          id: parentRunId,
          threadId: THREAD_ID,
          ordinal: 1,
          providerInstanceId,
          modelSelection,
          providerThreadId: null,
          userMessageId: MessageId.make("msg:per-entry-remote"),
          rootNodeId: null,
          activeAttemptId: null,
          status: "running",
          requestedAt: t0,
          startedAt: t0,
          completedAt: null,
          checkpointId: null,
          contextHandoffId: null,
        },
      });

      const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        domainEvents: Stream.fromQueue(domainEvents),
      });
      yield* relay.start();
      yield* TestClock.adjust("1 second");
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running"],
      );

      // 1. Task A raises a valid live command approval.
      const taskAEvent: OrchestrationV2DomainEvent = {
        id: EventId.make("event:per-entry-remote:task-a"),
        type: "subagent.updated",
        threadId: THREAD_ID,
        runId: parentRunId,
        nodeId: taskAId,
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: taskAId,
          threadId: THREAD_ID,
          runId: parentRunId,
          parentNodeId: NodeId.make("node:per-entry-remote:a"),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task A",
          title: "Remote worker A",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done A",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t1,
          remoteChild: {
            environmentId: EnvironmentId.make("env:per-entry-remote:a"),
            threadId: ThreadId.make("thread:remote-per-entry:a"),
            label: "Remote peer A",
            availability: "current",
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(t1),
              title: "Remote worker A",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 1,
              requests: [
                {
                  environmentId: EnvironmentId.make("env:per-entry-remote:a"),
                  threadId: ThreadId.make("thread:remote-per-entry:a"),
                  requestId: RuntimeRequestId.make("req:per-entry-remote:a"),
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                  firstObservedAt: DateTime.formatIso(t1),
                },
              ],
            },
          },
        },
      };
      yield* store.apply(taskAEvent);
      yield* Queue.offer(domainEvents, taskAEvent);
      yield* Effect.yieldNow;
      yield* relay.drain;
      assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "waiting_for_approval"],
      );

      // 2. While A stays pending, task B arrives with numeric observedAt (17) and null requestId.
      const taskBAppearEvent: OrchestrationV2DomainEvent = {
        id: EventId.make("event:per-entry-remote:task-b-appear"),
        type: "subagent.updated",
        threadId: THREAD_ID,
        runId: parentRunId,
        nodeId: taskBId,
        driver,
        providerInstanceId,
        occurredAt: t2,
        payload: {
          id: taskBId,
          threadId: THREAD_ID,
          runId: parentRunId,
          parentNodeId: NodeId.make("node:per-entry-remote:b"),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task B",
          title: "Remote worker B",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done B",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t2,
          remoteChild: {
            environmentId: EnvironmentId.make("env:per-entry-remote:b"),
            threadId: ThreadId.make("thread:remote-per-entry:b"),
            label: "Remote peer B",
            availability: "current",
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(t2),
              title: "Remote worker B",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 1,
              requests: [
                {
                  environmentId: EnvironmentId.make("env:per-entry-remote:b"),
                  threadId: ThreadId.make("thread:remote-per-entry:b"),
                  requestId: RuntimeRequestId.make("req:placeholder-b"),
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                },
              ],
            },
          },
        },
      };
      yield* store.apply(taskBAppearEvent);
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(
          payload_json,
          '$.remoteChild.snapshot.observedAt', 17,
          '$.remoteChild.snapshot.requests', json('[{"environmentId":"env:per-entry-remote:b","threadId":"thread:remote-per-entry:b","requestId":null,"revision":1,"kind":"command","responseType":"live"}]')
        )
        WHERE subagent_id = ${taskBId}
      `;
      yield* Queue.offer(domainEvents, taskBAppearEvent);
      yield* Effect.yieldNow;
      yield* relay.drain;

      assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "waiting_for_approval"],
      );

      // 3. Task B clears: A's wait was never dropped, so no second running->waiting transition occurs.
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(
          payload_json,
          '$.remoteChild.snapshot.sequence', 2,
          '$.remoteChild.snapshot.observedAt', ${DateTime.formatIso(t3)},
          '$.remoteChild.snapshot.requestCount', 0,
          '$.remoteChild.snapshot.requests', json('[]')
        )
        WHERE subagent_id = ${taskBId}
      `;
      const taskBClearEvent: OrchestrationV2DomainEvent = {
        ...taskBAppearEvent,
        id: EventId.make("event:per-entry-remote:task-b-clear"),
        occurredAt: t3,
        payload: {
          ...taskBAppearEvent.payload,
          updatedAt: t3,
          remoteChild: {
            ...taskBAppearEvent.payload.remoteChild!,
            snapshot: {
              ...taskBAppearEvent.payload.remoteChild!.snapshot!,
              sequence: 2,
              observedAt: DateTime.formatIso(t3),
              requestCount: 0,
              requests: [],
            },
          },
        },
      };
      yield* store.apply(taskBClearEvent);
      yield* Queue.offer(domainEvents, taskBClearEvent);
      yield* Effect.yieldNow;
      yield* relay.drain;

      assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "waiting_for_approval"],
      );
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

it.effect(
  "keeps a well-formed live remote approval without re-alerting when snapshot observedAt or optional request metadata turns invalid and recovers",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
      const parentRunId = RunId.make("run:metadata-fallback:parent");
      const taskId = NodeId.make("subagent:metadata-fallback:task");

      yield* store.apply({
        id: EventId.make("event:metadata-fallback:create"),
        type: "thread.created",
        threadId: THREAD_ID,
        occurredAt: t0,
        payload: {
          createdBy: "user",
          creationSource: "web",
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: t0,
          updatedAt: t0,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      });
      yield* store.apply({
        id: EventId.make("event:metadata-fallback:run"),
        type: "run.created",
        threadId: THREAD_ID,
        runId: parentRunId,
        driver,
        providerInstanceId,
        occurredAt: t0,
        payload: {
          id: parentRunId,
          threadId: THREAD_ID,
          ordinal: 1,
          providerInstanceId,
          modelSelection,
          providerThreadId: null,
          userMessageId: MessageId.make("msg:metadata-fallback"),
          rootNodeId: null,
          activeAttemptId: null,
          status: "running",
          requestedAt: t0,
          startedAt: t0,
          completedAt: null,
          checkpointId: null,
          contextHandoffId: null,
        },
      });

      const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        domainEvents: Stream.fromQueue(domainEvents),
      });
      yield* relay.start();
      yield* TestClock.adjust("1 second");
      yield* relay.drain;
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running"],
      );

      // 1. Valid live command with parent-stamped firstObservedAt and valid ISO snapshot observedAt.
      const taskEvent: OrchestrationV2DomainEvent = {
        id: EventId.make("event:metadata-fallback:task-1"),
        type: "subagent.updated",
        threadId: THREAD_ID,
        runId: parentRunId,
        nodeId: taskId,
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: taskId,
          threadId: THREAD_ID,
          runId: parentRunId,
          parentNodeId: NodeId.make("node:metadata-fallback:task"),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task",
          title: "Remote worker",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t1,
          remoteChild: {
            environmentId: EnvironmentId.make("env:metadata-fallback"),
            threadId: ThreadId.make("thread:remote-metadata-fallback"),
            label: "Remote peer",
            availability: "current",
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(t1),
              title: "Remote worker",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 1,
              requests: [
                {
                  environmentId: EnvironmentId.make("env:metadata-fallback"),
                  threadId: ThreadId.make("thread:remote-metadata-fallback"),
                  requestId: RuntimeRequestId.make("req:metadata-fallback"),
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                  firstObservedAt: DateTime.formatIso(t1),
                },
              ],
            },
          },
        },
      };
      yield* store.apply(taskEvent);
      yield* Queue.offer(domainEvents, taskEvent);
      yield* Effect.yieldNow;
      yield* relay.drain;
      assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "waiting_for_approval"],
      );

      // 2. Snapshot observedAt becomes 17 (numeric): parent-stamped firstObservedAt (t1) keeps approval.
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(payload_json, '$.remoteChild.snapshot.observedAt', 17)
        WHERE subagent_id = ${taskId}
      `;
      yield* Queue.offer(domainEvents, {
        ...taskEvent,
        id: EventId.make("event:metadata-fallback:task-2"),
      });
      yield* Effect.yieldNow;
      yield* relay.drain;
      assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "waiting_for_approval"],
      );

      // 3. Snapshot observedAt returns to the same ISO: still approval, no second running->waiting transition.
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(payload_json, '$.remoteChild.snapshot.observedAt', ${DateTime.formatIso(t1)})
        WHERE subagent_id = ${taskId}
      `;
      yield* Queue.offer(domainEvents, {
        ...taskEvent,
        id: EventId.make("event:metadata-fallback:task-3"),
      });
      yield* Effect.yieldNow;
      yield* relay.drain;
      assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "waiting_for_approval"],
      );

      // 4. Malformed optional request metadata (firstObservedAt, detail, route, revision) falls back to valid snapshot.observedAt without dropping approval.
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(
          payload_json,
          '$.remoteChild.snapshot.observedAt', ${DateTime.formatIso(t1)},
          '$.remoteChild.snapshot.requests', json('[{"environmentId":"env:metadata-fallback","threadId":"thread:remote-metadata-fallback","requestId":"req:metadata-fallback","revision":null,"kind":"command","responseType":"live","detail":123,"route":"broken","firstObservedAt":17}]')
        )
        WHERE subagent_id = ${taskId}
      `;
      yield* Queue.offer(domainEvents, {
        ...taskEvent,
        id: EventId.make("event:metadata-fallback:task-4"),
      });
      yield* Effect.yieldNow;
      yield* relay.drain;
      assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
      assert.deepEqual(
        publications.map((publication) => publication.state?.phase),
        ["running", "waiting_for_approval"],
      );
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

describe("does not invent timestamps for undated pre-upgrade remote requests", () => {
  const androidAlertId = (state: RelayAgentActivityState | null | undefined) =>
    state == null
      ? null
      : JSON.stringify([state.environmentId, state.threadId, state.phase, state.updatedAt]);

  it.effect(
    "skips alerting an undated pre-upgrade row while keeping thread shell visible, then stamps once on merge with stable Android alert id across restarts",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
        const tMerge = DateTime.makeUnsafe("2026-09-04T12:04:00.000Z");
        const tLater = DateTime.makeUnsafe("2026-09-04T12:07:00.000Z");
        const parentRunId = RunId.make("run:undated-pre-upgrade:parent");
        const taskId = NodeId.make("subagent:undated-pre-upgrade:task");
        const remoteEnvId = EnvironmentId.make("env:undated-pre-upgrade");
        const remoteThreadId = ThreadId.make("thread:remote-undated-pre-upgrade");
        const remoteRequestId = RuntimeRequestId.make("req:undated-pre-upgrade");
        yield* TestClock.setTime(DateTime.toEpochMillis(tMerge) + 20 * 60_000);

        yield* store.apply({
          id: EventId.make("event:undated-pre-upgrade:create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: t0,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: t0,
            updatedAt: t0,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:undated-pre-upgrade:run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: t0,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:undated-pre-upgrade"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: t0,
            startedAt: t0,
            completedAt: t0,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        const initialSnapshot: PeerTaskSnapshot = {
          sequence: 1,
          observedAt: "not-a-date",
          title: "Remote worker",
          workState: "result_available",
          pendingChildren: 0,
          queuedRuns: 0,
          recoveryWaiting: false,
          incomplete: false,
          executionSettled: false,
          pendingQuestions: 0,
          requestCount: 1,
          requests: [
            {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              requestId: remoteRequestId,
              revision: 1,
              kind: "command",
              responseType: "live",
            },
          ],
        };
        const baseTaskPayload = {
          id: taskId,
          threadId: THREAD_ID,
          runId: parentRunId,
          parentNodeId: NodeId.make("node:undated-pre-upgrade:task"),
          origin: "app_owned" as const,
          createdBy: "agent" as const,
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task",
          title: "Remote worker",
          model: null,
          completionWake: "always" as const,
          completionDelivery: { state: "delivered" as const, observedByRunId: null },
          status: "completed" as const,
          result: "Done",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t0,
        };
        yield* store.apply({
          id: EventId.make("event:undated-pre-upgrade:task-1"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: taskId,
          driver,
          providerInstanceId,
          occurredAt: t0,
          payload: {
            ...baseTaskPayload,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: initialSnapshot,
            },
          },
        });

        // Pre-upgrade row with no firstObservedAt and snapshot.observedAt='not-a-date':
        // thread shell still shows approval like main, while relay skips alerting (no invented 11:59).
        assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
        const beforeMergeRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* beforeMergeRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* beforeMergeRun.relay.drain;
        assert.deepEqual(beforeMergeRun.publications, []);

        // Next revision at 12:04 merges against the undated previous snapshot and stamps 12:04 on the parent clock.
        const mergedAt1204 = mergeRemoteSnapshotFirstObservedAt(
          initialSnapshot,
          {
            ...initialSnapshot,
            sequence: 2,
            observedAt: "not-a-date",
            requests: [{ ...initialSnapshot.requests[0]!, revision: 2 }],
          },
          DateTime.formatIso(tMerge),
        );
        yield* store.apply({
          id: EventId.make("event:undated-pre-upgrade:task-2"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: taskId,
          driver,
          providerInstanceId,
          occurredAt: tMerge,
          payload: {
            ...baseTaskPayload,
            updatedAt: tMerge,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: mergedAt1204,
            },
          },
        });
        const firstAlertRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* firstAlertRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* firstAlertRun.relay.drain;
        const firstAlert = firstAlertRun.publications[0]?.state;
        assert.equal(firstAlert?.phase, "waiting_for_approval");
        assert.equal(firstAlert?.updatedAt, DateTime.formatIso(tMerge));

        // Subsequent revision at 12:07 keeps the parent-stamped 12:04, so restart produces the same Android alert id.
        const mergedAt1207 = mergeRemoteSnapshotFirstObservedAt(
          mergedAt1204,
          {
            ...initialSnapshot,
            sequence: 3,
            observedAt: DateTime.formatIso(tLater),
            requests: [{ ...initialSnapshot.requests[0]!, revision: 3 }],
          },
          DateTime.formatIso(tLater),
        );
        yield* store.apply({
          id: EventId.make("event:undated-pre-upgrade:task-3"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: taskId,
          driver,
          providerInstanceId,
          occurredAt: tLater,
          payload: {
            ...baseTaskPayload,
            updatedAt: tLater,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: mergedAt1207,
            },
          },
        });
        const restartedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartedRun.relay.drain;
        const restartedAlert = restartedRun.publications[0]?.state;
        assert.equal(restartedAlert?.phase, "waiting_for_approval");
        assert.equal(restartedAlert?.updatedAt, DateTime.formatIso(tMerge));
        assert.equal(androidAlertId(restartedAlert), androidAlertId(firstAlert));
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "never publishes an expired task.started_at wait when an undated pre-upgrade task started days earlier, then alerts live on merge and stays stable across restart",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const taskStartedAug31 = DateTime.makeUnsafe("2026-08-31T12:00:00.000Z");
        const observedSept4 = DateTime.makeUnsafe("2026-09-04T12:04:00.000Z");
        const nowMs = DateTime.toEpochMillis(observedSept4) + 5 * 60_000;
        const parentRunId = RunId.make("run:old-task-start:parent");
        const taskId = NodeId.make("subagent:old-task-start:task");
        const remoteEnvId = EnvironmentId.make("env:old-task-start");
        const remoteThreadId = ThreadId.make("thread:remote-old-task-start");
        const remoteRequestId = RuntimeRequestId.make("req:old-task-start");
        yield* TestClock.setTime(nowMs);

        yield* store.apply({
          id: EventId.make("event:old-task-start:create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: taskStartedAug31,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: taskStartedAug31,
            updatedAt: taskStartedAug31,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:old-task-start:run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: taskStartedAug31,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:old-task-start"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: taskStartedAug31,
            startedAt: taskStartedAug31,
            completedAt: taskStartedAug31,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        const undatedSnapshot: PeerTaskSnapshot = {
          sequence: 1,
          observedAt: "not-a-date",
          title: "Remote worker",
          workState: "result_available",
          pendingChildren: 0,
          queuedRuns: 0,
          recoveryWaiting: false,
          incomplete: false,
          executionSettled: false,
          pendingQuestions: 0,
          requestCount: 1,
          requests: [
            {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              requestId: remoteRequestId,
              revision: 1,
              kind: "command",
              responseType: "live",
            },
          ],
        };
        const baseTaskPayload = {
          id: taskId,
          threadId: THREAD_ID,
          runId: parentRunId,
          parentNodeId: NodeId.make("node:old-task-start:task"),
          origin: "app_owned" as const,
          createdBy: "agent" as const,
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task",
          title: "Remote worker",
          model: null,
          completionWake: "always" as const,
          completionDelivery: { state: "delivered" as const, observedByRunId: null },
          status: "completed" as const,
          result: "Done",
          startedAt: taskStartedAug31,
          completedAt: taskStartedAug31,
          updatedAt: observedSept4,
        };
        yield* store.apply({
          id: EventId.make("event:old-task-start:task-1"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: taskId,
          driver,
          providerInstanceId,
          occurredAt: observedSept4,
          payload: {
            ...baseTaskPayload,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: undatedSnapshot,
            },
          },
        });

        // Thread shell still surfaces the approval, while relay does NOT emit an expired Aug 31 publication.
        assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
        const beforeMergeRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* beforeMergeRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* beforeMergeRun.relay.drain;
        assert.deepEqual(beforeMergeRun.publications, []);

        // Next merge on Sept 4 stamps firstObservedAt from the parent clock (Sept 4), so the alert is live (not expired under 24h TTL).
        const mergedSept4 = mergeRemoteSnapshotFirstObservedAt(
          undatedSnapshot,
          { ...undatedSnapshot, sequence: 2, observedAt: "not-a-date" },
          DateTime.formatIso(observedSept4),
        );
        yield* store.apply({
          id: EventId.make("event:old-task-start:task-2"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: taskId,
          driver,
          providerInstanceId,
          occurredAt: observedSept4,
          payload: {
            ...baseTaskPayload,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: mergedSept4,
            },
          },
        });
        const afterMergeRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* afterMergeRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* afterMergeRun.relay.drain;
        const firstAlert = afterMergeRun.publications[0]?.state;
        assert.equal(firstAlert?.phase, "waiting_for_approval");
        assert.equal(firstAlert?.updatedAt, DateTime.formatIso(observedSept4));
        assert.isTrue(Date.parse(firstAlert!.updatedAt) + 24 * 60 * 60 * 1_000 > nowMs);

        // Restart reproduces the exact same non-expired alert id.
        const restartedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartedRun.relay.drain;
        const restartedAlert = restartedRun.publications[0]?.state;
        assert.equal(restartedAlert?.phase, "waiting_for_approval");
        assert.equal(androidAlertId(restartedAlert), androidAlertId(firstAlert));
        assert.isTrue(Date.parse(restartedAlert!.updatedAt) + 24 * 60 * 60 * 1_000 > nowMs);
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );
});

it.effect(
  "rejects non-ISO firstObservedAt '0' so waiting_for_approval keeps a valid timestamp and does not expire as 2000-01-01",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const driver = ProviderDriverKind.make("codex");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
      const t0 = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
      const t1 = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
      const parentRunId = RunId.make("run:zero-first-observed:parent");
      const taskId = NodeId.make("subagent:zero-first-observed:task");
      const nowMs = DateTime.toEpochMillis(t1) + 20 * 60_000;
      yield* TestClock.setTime(nowMs);

      yield* store.apply({
        id: EventId.make("event:zero-first-observed:create"),
        type: "thread.created",
        threadId: THREAD_ID,
        occurredAt: t0,
        payload: {
          createdBy: "user",
          creationSource: "web",
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: t0,
          updatedAt: t0,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      });
      yield* store.apply({
        id: EventId.make("event:zero-first-observed:run"),
        type: "run.created",
        threadId: THREAD_ID,
        runId: parentRunId,
        driver,
        providerInstanceId,
        occurredAt: t0,
        payload: {
          id: parentRunId,
          threadId: THREAD_ID,
          ordinal: 1,
          providerInstanceId,
          modelSelection,
          providerThreadId: null,
          userMessageId: MessageId.make("msg:zero-first-observed"),
          rootNodeId: null,
          activeAttemptId: null,
          status: "completed",
          requestedAt: t0,
          startedAt: t0,
          completedAt: t0,
          checkpointId: null,
          contextHandoffId: null,
        },
      });
      yield* store.apply({
        id: EventId.make("event:zero-first-observed:task"),
        type: "subagent.updated",
        threadId: THREAD_ID,
        runId: parentRunId,
        nodeId: taskId,
        driver,
        providerInstanceId,
        occurredAt: t1,
        payload: {
          id: taskId,
          threadId: THREAD_ID,
          runId: parentRunId,
          parentNodeId: NodeId.make("node:zero-first-observed:task"),
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote task",
          title: "Remote worker",
          model: null,
          completionWake: "always",
          completionDelivery: { state: "delivered", observedByRunId: null },
          status: "completed",
          result: "Done",
          startedAt: t0,
          completedAt: t0,
          updatedAt: t1,
          remoteChild: {
            environmentId: EnvironmentId.make("env:zero-first-observed"),
            threadId: ThreadId.make("thread:remote-zero-first-observed"),
            label: "Remote peer",
            availability: "current",
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(t1),
              title: "Remote worker",
              workState: "result_available",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 1,
              requests: [
                {
                  environmentId: EnvironmentId.make("env:zero-first-observed"),
                  threadId: ThreadId.make("thread:remote-zero-first-observed"),
                  requestId: RuntimeRequestId.make("req:zero-first-observed"),
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                },
              ],
            },
          },
        },
      });
      yield* sql`
        UPDATE orchestration_v2_projection_subagents
        SET payload_json = json_set(
          payload_json,
          '$.remoteChild.snapshot.requests[0].firstObservedAt', '0'
        )
        WHERE subagent_id = ${taskId}
      `;

      const { relay, publications } = yield* makeTestRelay({
        getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
      });
      yield* relay.start();
      yield* TestClock.adjust("1 second");
      yield* relay.drain;
      const published = publications[0]?.state;
      assert.equal(published?.phase, "waiting_for_approval");
      assert.equal(published?.updatedAt, DateTime.formatIso(t1));
      // Must not be expired under WAITING_AGENT_ACTIVITY_ROW_TTL_MS (24h).
      const publishedMs = Date.parse(published!.updatedAt);
      assert.isTrue(publishedMs + 24 * 60 * 60 * 1_000 > nowMs);
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

describe("filters expired remote waits before selection so they never hide a live wait or publish expired alerts", () => {
  it.effect.each(["parent-stamped", "legacy-snapshot-observedAt"] as const)(
    "keeps a live Sept 4 remote question ahead of an expired Aug 31 remote approval across live events and restart (%s)",
    (stampSource) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const expiredAug31 = DateTime.makeUnsafe("2026-08-31T12:00:00.000Z");
        const liveSept4 = DateTime.makeUnsafe("2026-09-04T12:04:00.000Z");
        const nowMs = DateTime.toEpochMillis(liveSept4) + 5 * 60_000;
        const parentRunId = RunId.make(`run:expired-remote-filter:${stampSource}:parent`);
        const questionTaskId = NodeId.make(
          `subagent:expired-remote-filter:${stampSource}:question`,
        );
        const approvalTaskId = NodeId.make(
          `subagent:expired-remote-filter:${stampSource}:approval`,
        );
        const remoteEnvId = EnvironmentId.make(`env:expired-remote-filter:${stampSource}`);
        yield* TestClock.setTime(nowMs);

        yield* store.apply({
          id: EventId.make(`event:expired-remote-filter:${stampSource}:create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: expiredAug31,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: expiredAug31,
            updatedAt: liveSept4,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:expired-remote-filter:${stampSource}:run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: expiredAug31,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:expired-remote-filter:${stampSource}`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: expiredAug31,
            startedAt: expiredAug31,
            completedAt: expiredAug31,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        // 1. Live remote question stamped Sept 4 12:04.
        const questionTaskPayload = {
          id: questionTaskId,
          threadId: THREAD_ID,
          runId: parentRunId,
          parentNodeId: NodeId.make(`node:expired-remote-filter:${stampSource}:question`),
          origin: "app_owned" as const,
          createdBy: "agent" as const,
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote question task",
          title: "Remote question worker",
          model: null,
          completionWake: "always" as const,
          completionDelivery: { state: "delivered" as const, observedByRunId: null },
          status: "completed" as const,
          result: "Done",
          startedAt: liveSept4,
          completedAt: liveSept4,
          updatedAt: liveSept4,
          remoteChild: {
            environmentId: remoteEnvId,
            threadId: ThreadId.make(`thread:remote-question:${stampSource}`),
            label: "Remote peer",
            availability: "current" as const,
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(liveSept4),
              title: "Remote question worker",
              workState: "result_available" as const,
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 1,
              requestCount: 1,
              requests: [
                {
                  environmentId: remoteEnvId,
                  threadId: ThreadId.make(`thread:remote-question:${stampSource}`),
                  requestId: RuntimeRequestId.make(`req:live-question:${stampSource}`),
                  revision: 1,
                  kind: "user_input",
                  responseType: "live" as const,
                  firstObservedAt: DateTime.formatIso(liveSept4),
                },
              ],
            },
          },
        };
        yield* store.apply({
          id: EventId.make(`event:expired-remote-filter:${stampSource}:question`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: questionTaskId,
          driver,
          providerInstanceId,
          occurredAt: liveSept4,
          payload: questionTaskPayload,
        });

        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(liveSept4) }],
        );

        // 2. Add an expired Aug 31 remote approval (either parent-stamped or legacy snapshot.observedAt).
        const expiredApprovalEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:expired-remote-filter:${stampSource}:approval`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: approvalTaskId,
          driver,
          providerInstanceId,
          occurredAt: liveSept4,
          payload: {
            id: approvalTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make(`node:expired-remote-filter:${stampSource}:approval`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Expired remote approval task",
            title: "Expired remote approval worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "completed",
            result: "Done",
            startedAt: expiredAug31,
            completedAt: expiredAug31,
            updatedAt: liveSept4,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: ThreadId.make(`thread:remote-approval:${stampSource}`),
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(
                  stampSource === "legacy-snapshot-observedAt" ? expiredAug31 : liveSept4,
                ),
                title: "Expired remote approval worker",
                workState: "result_available",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: ThreadId.make(`thread:remote-approval:${stampSource}`),
                    requestId: RuntimeRequestId.make(`req:expired-approval:${stampSource}`),
                    revision: 1,
                    kind: "command",
                    responseType: "live",
                    ...(stampSource === "parent-stamped"
                      ? { firstObservedAt: DateTime.formatIso(expiredAug31) }
                      : {}),
                  },
                ],
              },
            },
          },
        };
        yield* store.apply(expiredApprovalEvent);
        yield* Queue.offer(domainEvents, expiredApprovalEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;

        // Thread shell stays untouched (still shows approval), while relay keeps the live Sept 4 question.
        assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(liveSept4) }],
        );

        // 3. Restart keeps the live Sept 4 question and never selects the expired Aug 31 approval.
        const restartedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartedRun.relay.drain;
        assert.deepEqual(
          restartedRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(liveSept4) }],
        );

        // 4. Clearing the live question leaves only the expired approval: never published on restart, shell stays approval.
        yield* store.apply({
          id: EventId.make(`event:expired-remote-filter:${stampSource}:question-cleared`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: questionTaskId,
          driver,
          providerInstanceId,
          occurredAt: liveSept4,
          payload: {
            ...questionTaskPayload,
            remoteChild: {
              ...questionTaskPayload.remoteChild,
              snapshot: {
                ...questionTaskPayload.remoteChild.snapshot,
                sequence: 2,
                pendingQuestions: 0,
                requestCount: 0,
                requests: [],
              },
            },
          },
        });
        assert.equal((yield* store.getThreadShell(THREAD_ID))?.remotePendingRequest, "approval");
        const expiredOnlyRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* expiredOnlyRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* expiredOnlyRun.relay.drain;
        assert.deepEqual(expiredOnlyRun.publications, []);
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["parent-stamped", "legacy-snapshot-observedAt"] as const)(
    "publishes a same-phase replacement remote wait on heartbeat when the published wait expires, keeps the replacement time on rename and restart, and clears when none remain (%s)",
    (stampSource) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const aTime = DateTime.makeUnsafe("2026-09-03T12:10:00.000Z");
        const bTime = DateTime.makeUnsafe("2026-09-04T12:04:00.000Z");
        const startClock = DateTime.makeUnsafe("2026-09-04T12:09:00.000Z");
        const parentRunId = RunId.make(`run:same-phase-expiry:${stampSource}:parent`);
        const taskAId = NodeId.make(`subagent:same-phase-expiry:${stampSource}:a`);
        const taskBId = NodeId.make(`subagent:same-phase-expiry:${stampSource}:b`);
        const remoteEnvId = EnvironmentId.make(`env:same-phase-expiry:${stampSource}`);
        yield* TestClock.setTime(DateTime.toEpochMillis(startClock));

        yield* store.apply({
          id: EventId.make(`event:same-phase-expiry:${stampSource}:create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: aTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: aTime,
            updatedAt: bTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:same-phase-expiry:${stampSource}:run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: aTime,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:same-phase-expiry:${stampSource}`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: aTime,
            startedAt: aTime,
            completedAt: aTime,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        const applyRemoteQuestionTask = (input: {
          readonly taskId: NodeId;
          readonly suffix: string;
          readonly stamp: DateTime.Utc;
        }) =>
          store.apply({
            id: EventId.make(`event:same-phase-expiry:${stampSource}:${input.suffix}`),
            type: "subagent.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: input.taskId,
            driver,
            providerInstanceId,
            occurredAt: input.stamp,
            payload: {
              id: input.taskId,
              threadId: THREAD_ID,
              runId: parentRunId,
              parentNodeId: NodeId.make(`node:same-phase-expiry:${stampSource}:${input.suffix}`),
              origin: "app_owned",
              createdBy: "agent",
              driver,
              providerInstanceId,
              providerThreadId: null,
              childThreadId: null,
              nativeTaskRef: null,
              prompt: `Remote question ${input.suffix}`,
              title: `Remote worker ${input.suffix}`,
              model: null,
              completionWake: "always",
              completionDelivery: { state: "delivered", observedByRunId: null },
              status: "completed",
              result: "Done",
              startedAt: input.stamp,
              completedAt: input.stamp,
              updatedAt: input.stamp,
              remoteChild: {
                environmentId: remoteEnvId,
                threadId: ThreadId.make(`thread:remote-${input.suffix}:${stampSource}`),
                label: "Remote peer",
                availability: "current",
                snapshot: {
                  sequence: 1,
                  observedAt: DateTime.formatIso(
                    stampSource === "legacy-snapshot-observedAt" ? input.stamp : bTime,
                  ),
                  title: `Remote worker ${input.suffix}`,
                  workState: "result_available",
                  pendingChildren: 0,
                  queuedRuns: 0,
                  recoveryWaiting: false,
                  incomplete: false,
                  executionSettled: false,
                  pendingQuestions: 1,
                  requestCount: 1,
                  requests: [
                    {
                      environmentId: remoteEnvId,
                      threadId: ThreadId.make(`thread:remote-${input.suffix}:${stampSource}`),
                      requestId: RuntimeRequestId.make(`req:${input.suffix}:${stampSource}`),
                      revision: 1,
                      kind: "user_input",
                      responseType: "live",
                      ...(stampSource === "parent-stamped"
                        ? { firstObservedAt: DateTime.formatIso(input.stamp) }
                        : {}),
                    },
                  ],
                },
              },
            },
          });

        // Two remote user_input requests: A at Sept 3 12:10Z and B at Sept 4 12:04Z.
        yield* applyRemoteQuestionTask({ taskId: taskAId, suffix: "a", stamp: aTime });
        yield* applyRemoteQuestionTask({ taskId: taskBId, suffix: "b", stamp: bTime });

        // 1. At Sept 4 12:09Z, both A and B are live; oldest (A) is published.
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            projectTitle: p.state?.projectTitle,
          })),
          [
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(aTime),
              projectTitle: "Project",
            },
          ],
        );

        // 2. At Sept 4 12:13Z (4-minute heartbeat sweep), A has expired (>24h old);
        // B must be published once with B's time even though it is in the same phase.
        yield* TestClock.adjust("4 minutes");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            projectTitle: p.state?.projectTitle,
          })),
          [
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(aTime),
              projectTitle: "Project",
            },
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(bTime),
              projectTitle: "Project",
            },
          ],
        );

        // 3. Another heartbeat while B is unchanged must not repeat.
        yield* TestClock.adjust("4 minutes");
        yield* liveRun.relay.drain;
        assert.equal(liveRun.publications.length, 2);

        // 4. Project rename republishes with B's live time, never A's expired time.
        yield* Ref.update(liveRun.currentProject, (project) => ({
          ...project,
          title: "Renamed project",
        }));
        yield* TestClock.adjust("4 minutes");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            projectTitle: p.state?.projectTitle,
          })),
          [
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(aTime),
              projectTitle: "Project",
            },
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(bTime),
              projectTitle: "Project",
            },
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(bTime),
              projectTitle: "Renamed project",
            },
          ],
        );

        // 5. Restart at the same clock emits B's time (matching the live renamed state).
        const restartedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* Ref.update(restartedRun.currentProject, (project) => ({
          ...project,
          title: "Renamed project",
        }));
        yield* restartedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartedRun.relay.drain;
        assert.deepEqual(
          restartedRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            projectTitle: p.state?.projectTitle,
          })),
          [
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(bTime),
              projectTitle: "Renamed project",
            },
          ],
        );

        // 6. Once B also expires past 24h TTL and nothing live remains, heartbeat publishes the transition out of waiting.
        yield* TestClock.setTime(DateTime.toEpochMillis(bTime) + 24 * 60 * 60 * 1_000 + 60_000);
        yield* TestClock.adjust("4 minutes");
        yield* liveRun.relay.drain;
        // Confirmation hold (5s) for completed/tombstone transition out of waiting.
        yield* TestClock.adjust("5 seconds");
        yield* liveRun.relay.drain;
        const finalPublication = liveRun.publications[liveRun.publications.length - 1];
        assert.equal(liveRun.publications.length, 4);
        assert.notEqual(finalPublication?.state?.phase, "waiting_for_input");
        assert.notEqual(finalPublication?.state?.phase, "waiting_for_approval");
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["parent-stamped", "legacy-snapshot-observedAt"] as const)(
    "publishes a parent-local user_input immediately after an expired remote user_input without swallowing it on local event, sweep, rename, or restart (%s)",
    (stampSource) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const remoteTime = DateTime.makeUnsafe("2026-09-03T12:10:00.000Z");
        const startClock = DateTime.makeUnsafe("2026-09-04T12:09:00.000Z");
        const localInputTime = DateTime.makeUnsafe("2026-09-04T12:11:01.000Z");
        const parentRunId = RunId.make(`run:local-after-expired-remote:${stampSource}:parent`);
        const taskId = NodeId.make(`subagent:local-after-expired-remote:${stampSource}:task`);
        const localRequestNodeId = NodeId.make(
          `node:local-after-expired-remote:${stampSource}:local-req`,
        );
        const localRequestId = RuntimeRequestId.make(
          `req:local-after-expired-remote:${stampSource}:local`,
        );
        const remoteEnvId = EnvironmentId.make(`env:local-after-expired-remote:${stampSource}`);
        yield* TestClock.setTime(DateTime.toEpochMillis(startClock));

        yield* store.apply({
          id: EventId.make(`event:local-after-expired-remote:${stampSource}:create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: remoteTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: remoteTime,
            updatedAt: remoteTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:local-after-expired-remote:${stampSource}:run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: remoteTime,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:local-after-expired-remote:${stampSource}`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: remoteTime,
            startedAt: remoteTime,
            completedAt: remoteTime,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:local-after-expired-remote:${stampSource}:remote-task`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: taskId,
          driver,
          providerInstanceId,
          occurredAt: remoteTime,
          payload: {
            id: taskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make(`node:local-after-expired-remote:${stampSource}:task`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "completed",
            result: "Done",
            startedAt: remoteTime,
            completedAt: remoteTime,
            updatedAt: remoteTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: ThreadId.make(`thread:remote-local-after-expired:${stampSource}`),
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(
                  stampSource === "legacy-snapshot-observedAt" ? remoteTime : startClock,
                ),
                title: "Remote worker",
                workState: "result_available",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: ThreadId.make(`thread:remote-local-after-expired:${stampSource}`),
                    requestId: RuntimeRequestId.make(`req:remote-expiring:${stampSource}`),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    ...(stampSource === "parent-stamped"
                      ? { firstObservedAt: DateTime.formatIso(remoteTime) }
                      : {}),
                  },
                ],
              },
            },
          },
        });

        // 1. At Sept 4 12:09Z, the remote input dated Sept 3 12:10Z is still live and published.
        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            projectTitle: p.state?.projectTitle,
          })),
          [
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(remoteTime),
              projectTitle: "Project",
            },
          ],
        );

        // 2. Advance to Sept 4 12:11:01Z (remote wait expired at 12:10Z, before the 4-minute sweep at 12:13:01Z).
        // Parent opens its own local user_input via a persisted runtime-request.updated event.
        yield* TestClock.adjust("2 minutes");
        const localInputEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:local-after-expired-remote:${stampSource}:local-req`),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: localRequestNodeId,
          driver,
          providerInstanceId,
          occurredAt: localInputTime,
          payload: {
            id: localRequestId,
            nodeId: localRequestNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: localInputTime,
            resolvedAt: null,
          },
        };
        yield* store.apply(localInputEvent);
        yield* Queue.offer(domainEvents, localInputEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            projectTitle: p.state?.projectTitle,
          })),
          [
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(remoteTime),
              projectTitle: "Project",
            },
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(localInputTime),
              projectTitle: "Project",
            },
          ],
        );

        // 3. The following heartbeat sweep at 12:13:01Z does not repeat the already-published local wait.
        yield* TestClock.adjust("2 minutes");
        yield* liveRun.relay.drain;
        assert.equal(liveRun.publications.length, 2);

        // 4. A project rename republishes with the local wait's 12:11:01Z time, never the expired Sept 3 time.
        yield* Ref.update(liveRun.currentProject, (project) => ({
          ...project,
          title: "Renamed project",
        }));
        yield* TestClock.adjust("4 minutes");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            projectTitle: p.state?.projectTitle,
          })),
          [
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(remoteTime),
              projectTitle: "Project",
            },
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(localInputTime),
              projectTitle: "Project",
            },
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(localInputTime),
              projectTitle: "Renamed project",
            },
          ],
        );

        // 5. Restart produces the exact same local waiting_for_input at 12:11:01Z.
        const restartedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* Ref.update(restartedRun.currentProject, (project) => ({
          ...project,
          title: "Renamed project",
        }));
        yield* restartedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartedRun.relay.drain;
        assert.deepEqual(
          restartedRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            projectTitle: p.state?.projectTitle,
          })),
          [
            {
              phase: "waiting_for_input",
              updatedAt: DateTime.formatIso(localInputTime),
              projectTitle: "Renamed project",
            },
          ],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "matches main on local-only flows: keeps parent user_input timestamp across child event and restart without re-alerting",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const parentTime = DateTime.makeUnsafe("2026-09-04T11:00:00.000Z");
        const childTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const restartTime = DateTime.makeUnsafe("2026-09-04T12:05:00.000Z");
        const parentRunId = RunId.make("run:local-restart:parent");
        const childThreadId = ThreadId.make("thread:local-restart:child");
        const childRunId = RunId.make("run:local-restart:child");
        const parentReqNodeId = NodeId.make("node:local-restart:parent-req");
        const parentReqId = RuntimeRequestId.make("req:local-restart:parent");
        const childReqNodeId = NodeId.make("node:local-restart:child-req");
        const childReqId = RuntimeRequestId.make("req:local-restart:child");
        yield* TestClock.setTime(DateTime.toEpochMillis(parentTime));

        yield* store.apply({
          id: EventId.make("event:local-restart:parent-create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: parentTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: parentTime,
            updatedAt: parentTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:local-restart:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: parentTime,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:local-restart:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: parentTime,
            startedAt: parentTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:local-restart:parent-req"),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: parentReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: parentTime,
          payload: {
            id: parentReqId,
            nodeId: parentReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: parentTime,
            resolvedAt: null,
          },
        });

        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(parentTime) }],
        );

        // At 12:00Z, a local child opens a command approval and emits its child event.
        yield* TestClock.setTime(DateTime.toEpochMillis(childTime));
        yield* store.apply({
          id: EventId.make("event:local-restart:child-create"),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: childTime,
          payload: {
            createdBy: "agent",
            creationSource: "web",
            id: childThreadId,
            projectId: PROJECT_ID,
            title: "Child subagent",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: childTime,
            updatedAt: childTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:local-restart:child-run"),
          type: "run.created",
          threadId: childThreadId,
          runId: childRunId,
          driver,
          providerInstanceId,
          occurredAt: childTime,
          payload: {
            id: childRunId,
            threadId: childThreadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:local-restart:child"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: childTime,
            startedAt: childTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        const childReqEvent: OrchestrationV2DomainEvent = {
          id: EventId.make("event:local-restart:child-req"),
          type: "runtime-request.updated",
          threadId: childThreadId,
          runId: childRunId,
          nodeId: childReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: childTime,
          payload: {
            id: childReqId,
            nodeId: childReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: childTime,
            resolvedAt: null,
          },
        };
        yield* store.apply(childReqEvent);
        yield* Queue.offer(domainEvents, childReqEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(parentTime) }],
        );

        // Restart at 12:05Z: real catch-up keeps 11:00Z (no second Android alert id at 12:00Z).
        yield* TestClock.setTime(DateTime.toEpochMillis(restartTime));
        const restartRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartRun.relay.drain;

        assert.deepEqual(
          restartRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(parentTime) }],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "matches main startup catch-up order for a running parent with a waiting local child when the parent row comes first",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const parentTime = DateTime.makeUnsafe("2026-09-04T11:00:00.000Z");
        const childTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const parentRunId = RunId.make("run:local-startup-order:parent");
        const childThreadId = ThreadId.make("thread:local-startup-order:child");
        const childRunId = RunId.make("run:local-startup-order:child");
        const childReqNodeId = NodeId.make("node:local-startup-order:child-req");
        const childReqId = RuntimeRequestId.make("req:local-startup-order:child");
        yield* TestClock.setTime(DateTime.toEpochMillis(childTime));

        yield* store.apply({
          id: EventId.make("event:local-startup-order:parent-create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: parentTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: parentTime,
            updatedAt: parentTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:local-startup-order:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: parentTime,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:local-startup-order:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: parentTime,
            startedAt: parentTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:local-startup-order:child-create"),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: childTime,
          payload: {
            createdBy: "agent",
            creationSource: "web",
            id: childThreadId,
            projectId: PROJECT_ID,
            title: "Child subagent",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: childTime,
            updatedAt: childTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:local-startup-order:child-run"),
          type: "run.created",
          threadId: childThreadId,
          runId: childRunId,
          driver,
          providerInstanceId,
          occurredAt: childTime,
          payload: {
            id: childRunId,
            threadId: childThreadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:local-startup-order:child"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: childTime,
            startedAt: childTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:local-startup-order:child-req"),
          type: "runtime-request.updated",
          threadId: childThreadId,
          runId: childRunId,
          nodeId: childReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: childTime,
          payload: {
            id: childReqId,
            nodeId: childReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: childTime,
            resolvedAt: null,
          },
        });

        const snapshot = yield* store.getAgentAwarenessSnapshot(undefined, {
          completedAfter: DateTime.formatIso(childTime),
        });
        assert.deepEqual(
          snapshot.threads.map((thread) => thread.id),
          [THREAD_ID, childThreadId],
        );

        const startupRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* startupRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* startupRun.relay.drain;

        assert.deepEqual(
          startupRun.publications.map((p) => p.state?.phase),
          ["running", "waiting_for_approval"],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["parent-stamped", "legacy-snapshot-observedAt"] as const)(
    "publishes a live remote user_input when an older local child approval has expired past the waiting TTL even after the child is renamed (%s)",
    (stampSource) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const localChildTime = DateTime.makeUnsafe("2026-09-03T12:10:00.000Z");
        const startClock = DateTime.makeUnsafe("2026-09-04T12:09:00.000Z");
        const liveRemoteTime = DateTime.makeUnsafe("2026-09-04T12:11:01.000Z");
        const parentRunId = RunId.make(`run:expired-local-child:${stampSource}:parent`);
        const childThreadId = ThreadId.make(`thread:expired-local-child:${stampSource}:child`);
        const childRunId = RunId.make(`run:expired-local-child:${stampSource}:child`);
        const childReqNodeId = NodeId.make(`node:expired-local-child:${stampSource}:child-req`);
        const childReqId = RuntimeRequestId.make(`req:expired-local-child:${stampSource}:child`);
        const remoteTaskId = NodeId.make(`subagent:expired-local-child:${stampSource}:remote`);
        const remoteEnvId = EnvironmentId.make(`env:expired-local-child:${stampSource}`);
        yield* TestClock.setTime(DateTime.toEpochMillis(startClock));

        yield* store.apply({
          id: EventId.make(`event:expired-local-child:${stampSource}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: localChildTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: localChildTime,
            updatedAt: localChildTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:expired-local-child:${stampSource}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: localChildTime,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:expired-local-child:${stampSource}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: localChildTime,
            startedAt: localChildTime,
            completedAt: localChildTime,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        const childThreadPayload = {
          createdBy: "agent" as const,
          creationSource: "web" as const,
          id: childThreadId,
          projectId: PROJECT_ID,
          title: "Local child subagent",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: THREAD_ID,
            parentThreadId: THREAD_ID,
            relationshipToParent: "subagent" as const,
          },
          forkedFrom: null,
          createdAt: localChildTime,
          updatedAt: localChildTime,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        yield* store.apply({
          id: EventId.make(`event:expired-local-child:${stampSource}:child-create`),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: localChildTime,
          payload: childThreadPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:expired-local-child:${stampSource}:child-run`),
          type: "run.created",
          threadId: childThreadId,
          runId: childRunId,
          driver,
          providerInstanceId,
          occurredAt: localChildTime,
          payload: {
            id: childRunId,
            threadId: childThreadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:expired-local-child:${stampSource}:child`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: localChildTime,
            startedAt: localChildTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:expired-local-child:${stampSource}:child-req`),
          type: "runtime-request.updated",
          threadId: childThreadId,
          runId: childRunId,
          nodeId: childReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: localChildTime,
          payload: {
            id: childReqId,
            nodeId: childReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: localChildTime,
            resolvedAt: null,
          },
        });

        // 1. Just before the local child approval's 24h expiry (Sept 4 12:09Z), it is published.
        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_approval", updatedAt: DateTime.formatIso(localChildTime) }],
        );

        // 2. A minute after the local child approval expires (Sept 4 12:11:01Z), rename the
        // still-pending local child right before the live remote user_input arrives. The rename
        // bumps child.updatedAt, but main's published alert time is still Sept 3 12:10Z (expired),
        // so the live remote question must publish immediately.
        yield* TestClock.adjust("2 minutes");
        const childRenameEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:expired-local-child:${stampSource}:child-rename`),
          type: "thread.metadata-updated",
          threadId: childThreadId,
          occurredAt: liveRemoteTime,
          payload: {
            ...childThreadPayload,
            title: "Renamed local child",
            updatedAt: liveRemoteTime,
          },
        };
        yield* store.apply(childRenameEvent);
        yield* Queue.offer(domainEvents, childRenameEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.equal(liveRun.publications.length, 1);

        const remoteQuestionEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:expired-local-child:${stampSource}:remote-question`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: liveRemoteTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make(`node:expired-local-child:${stampSource}:remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Live remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "completed",
            result: "Done",
            startedAt: liveRemoteTime,
            completedAt: liveRemoteTime,
            updatedAt: liveRemoteTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: ThreadId.make(`thread:remote-over-expired-local:${stampSource}`),
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(liveRemoteTime),
                title: "Remote worker",
                workState: "result_available",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: ThreadId.make(`thread:remote-over-expired-local:${stampSource}`),
                    requestId: RuntimeRequestId.make(`req:live-remote:${stampSource}`),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    ...(stampSource === "parent-stamped"
                      ? { firstObservedAt: DateTime.formatIso(liveRemoteTime) }
                      : {}),
                  },
                ],
              },
            },
          },
        };
        yield* store.apply(remoteQuestionEvent);
        yield* Queue.offer(domainEvents, remoteQuestionEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [
            { phase: "waiting_for_approval", updatedAt: DateTime.formatIso(localChildTime) },
            { phase: "waiting_for_input", updatedAt: DateTime.formatIso(liveRemoteTime) },
          ],
        );

        // 3. The following heartbeat sweep neither repeats the remote wait nor reverts to the
        // renamed expired local child.
        yield* TestClock.adjust("4 minutes");
        yield* liveRun.relay.drain;
        assert.equal(liveRun.publications.length, 2);

        // 4. Restart after both the child rename and subagent.updated still selects the live
        // remote question over the expired local child approval.
        const restartedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartedRun.relay.drain;
        assert.deepEqual(
          restartedRun.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(liveRemoteTime) }],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["parent-local", "local-child"] as const)(
    "returns to main's shadow output (preserving original time without a fresh Android id) when a remote wait is answered after an expired %s wait",
    (localSource) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const preRemoteTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const remoteAnsweredTime = DateTime.makeUnsafe("2026-09-04T12:10:00.000Z");
        const parentRunId = RunId.make(`run:fallback-answered:${localSource}:parent`);
        const childThreadId = ThreadId.make(`thread:fallback-answered:${localSource}:child`);
        const childRunId = RunId.make(`run:fallback-answered:${localSource}:child`);
        const reqNodeId = NodeId.make(`node:fallback-answered:${localSource}:req`);
        const reqId = RuntimeRequestId.make(`req:fallback-answered:${localSource}:req`);
        const remoteTaskId = NodeId.make(`subagent:fallback-answered:${localSource}:remote`);
        const remoteEnvId = EnvironmentId.make(`env:fallback-answered:${localSource}`);
        const remoteThreadId = ThreadId.make(`thread:remote-fallback-answered:${localSource}`);
        yield* TestClock.setTime(DateTime.toEpochMillis(preRemoteTime));

        yield* store.apply({
          id: EventId.make(`event:fallback-answered:${localSource}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:fallback-answered:${localSource}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:fallback-answered:${localSource}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status: localSource === "parent-local" ? "waiting" : "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        if (localSource === "parent-local") {
          yield* store.apply({
            id: EventId.make(`event:fallback-answered:${localSource}:req`),
            type: "runtime-request.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: reqNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: reqId,
              nodeId: reqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: sept2Time,
              resolvedAt: null,
            },
          });
        } else {
          yield* store.apply({
            id: EventId.make(`event:fallback-answered:${localSource}:child-create`),
            type: "thread.created",
            threadId: childThreadId,
            occurredAt: sept2Time,
            payload: {
              createdBy: "agent",
              creationSource: "web",
              id: childThreadId,
              projectId: PROJECT_ID,
              title: "Local child subagent",
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage: {
                rootThreadId: THREAD_ID,
                parentThreadId: THREAD_ID,
                relationshipToParent: "subagent",
              },
              forkedFrom: null,
              createdAt: sept2Time,
              updatedAt: sept2Time,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:fallback-answered:${localSource}:child-run`),
            type: "run.created",
            threadId: childThreadId,
            runId: childRunId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: childRunId,
              threadId: childThreadId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:fallback-answered:${localSource}:child`),
              rootNodeId: null,
              activeAttemptId: null,
              status: "waiting",
              requestedAt: sept2Time,
              startedAt: sept2Time,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:fallback-answered:${localSource}:req`),
            type: "runtime-request.updated",
            threadId: childThreadId,
            runId: childRunId,
            nodeId: reqNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: reqId,
              nodeId: reqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: sept2Time,
              resolvedAt: null,
            },
          });
        }

        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        const countAfterStartup = liveRun.publications.length;
        // Before any remote wait exists, local-only startup matches main exactly (even if expired).
        assert.deepEqual(
          liveRun.publications.at(-1)?.state && {
            phase: liveRun.publications.at(-1)!.state!.phase,
            updatedAt: liveRun.publications.at(-1)!.state!.updatedAt,
          },
          { phase: "waiting_for_approval", updatedAt: DateTime.formatIso(sept2Time) },
        );

        // 1. Remote wait goes live on Sept 4 12:00Z (subagent.updated bumps parent.updatedAt).
        yield* TestClock.setTime(DateTime.toEpochMillis(remoteLiveTime));
        yield* liveRun.relay.drain;
        const countBeforeRemoteOpen = liveRun.publications.length;
        const remoteOpenEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:fallback-answered:${localSource}:remote-open`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make(`node:fallback-answered:${localSource}:remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make(`req:fallback-answered:${localSource}:remote`),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        };
        yield* store.apply(remoteOpenEvent);
        yield* Queue.offer(domainEvents, remoteOpenEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.slice(countBeforeRemoteOpen).map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(remoteLiveTime) }],
        );

        // Restart while the remote question is open: startup catch-up must publish the live
        // remote question, never waiting_for_approval at 12:00Z.
        const restartWhileOpen = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartWhileOpen.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartWhileOpen.relay.drain;
        assert.deepEqual(
          restartWhileOpen.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(remoteLiveTime) }],
        );

        // 2. Remote wait is answered at Sept 4 12:10Z (bumps parent.updatedAt again):
        // no live remote wait remains, so the relay returns to main's shadow output with its
        // original Sept 2 timestamp (never creating a fresh 12:10Z Android alert id).
        yield* TestClock.setTime(DateTime.toEpochMillis(remoteAnsweredTime));
        yield* liveRun.relay.drain;
        const remoteAnsweredEvent: OrchestrationV2DomainEvent = {
          ...remoteOpenEvent,
          id: EventId.make(`event:fallback-answered:${localSource}:remote-answered`),
          occurredAt: remoteAnsweredTime,
          payload: {
            ...remoteOpenEvent.payload,
            updatedAt: remoteAnsweredTime,
            remoteChild: {
              ...remoteOpenEvent.payload.remoteChild!,
              snapshot: {
                ...remoteOpenEvent.payload.remoteChild!.snapshot!,
                sequence: 2,
                observedAt: DateTime.formatIso(remoteAnsweredTime),
                pendingQuestions: 0,
                requestCount: 0,
                requests: [],
              },
            },
          },
        };
        yield* store.apply(remoteAnsweredEvent);
        yield* Queue.offer(domainEvents, remoteAnsweredEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.slice(countBeforeRemoteOpen).map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [
            { phase: "waiting_for_input", updatedAt: DateTime.formatIso(remoteLiveTime) },
            { phase: "waiting_for_approval", updatedAt: DateTime.formatIso(sept2Time) },
          ],
        );

        // Restart after the remote wait is answered matches main's fresh catch-up exactly.
        const restartAfterAnswer = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartAfterAnswer.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartAfterAnswer.relay.drain;
        assert.deepEqual(
          restartAfterAnswer.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          localSource === "parent-local"
            ? [{ phase: "waiting_for_approval", updatedAt: DateTime.formatIso(remoteAnsweredTime) }]
            : [
                { phase: "running", updatedAt: DateTime.formatIso(remoteAnsweredTime) },
                {
                  phase: "waiting_for_approval",
                  updatedAt: DateTime.formatIso(remoteAnsweredTime),
                },
              ],
        );

        // 3. Subsequent heartbeat sweep stays quiet on main's waiting shadow.
        const countAfterAnswer = liveRun.publications.length;
        yield* TestClock.adjust("4 minutes");
        yield* liveRun.relay.drain;
        assert.isAbove(countAfterStartup, 0);
        assert.equal(liveRun.publications.length, countAfterAnswer);
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["parent-local", "local-child"] as const)(
    "returns to main's shadow output (preserving original time) when an unanswered remote wait expires past 24h after an expired %s wait",
    (localSource) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const preRemoteTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const pastRemoteTtlTime = DateTime.makeUnsafe("2026-09-05T12:04:00.000Z");
        const parentRunId = RunId.make(`run:fallback-expired:${localSource}:parent`);
        const childThreadId = ThreadId.make(`thread:fallback-expired:${localSource}:child`);
        const childRunId = RunId.make(`run:fallback-expired:${localSource}:child`);
        const reqNodeId = NodeId.make(`node:fallback-expired:${localSource}:req`);
        const reqId = RuntimeRequestId.make(`req:fallback-expired:${localSource}:req`);
        const remoteTaskId = NodeId.make(`subagent:fallback-expired:${localSource}:remote`);
        const remoteEnvId = EnvironmentId.make(`env:fallback-expired:${localSource}`);
        const remoteThreadId = ThreadId.make(`thread:remote-fallback-expired:${localSource}`);
        yield* TestClock.setTime(DateTime.toEpochMillis(preRemoteTime));

        yield* store.apply({
          id: EventId.make(`event:fallback-expired:${localSource}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:fallback-expired:${localSource}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:fallback-expired:${localSource}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status: localSource === "parent-local" ? "waiting" : "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        if (localSource === "parent-local") {
          yield* store.apply({
            id: EventId.make(`event:fallback-expired:${localSource}:req`),
            type: "runtime-request.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: reqNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: reqId,
              nodeId: reqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: sept2Time,
              resolvedAt: null,
            },
          });
        } else {
          yield* store.apply({
            id: EventId.make(`event:fallback-expired:${localSource}:child-create`),
            type: "thread.created",
            threadId: childThreadId,
            occurredAt: sept2Time,
            payload: {
              createdBy: "agent",
              creationSource: "web",
              id: childThreadId,
              projectId: PROJECT_ID,
              title: "Local child subagent",
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage: {
                rootThreadId: THREAD_ID,
                parentThreadId: THREAD_ID,
                relationshipToParent: "subagent",
              },
              forkedFrom: null,
              createdAt: sept2Time,
              updatedAt: sept2Time,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:fallback-expired:${localSource}:child-run`),
            type: "run.created",
            threadId: childThreadId,
            runId: childRunId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: childRunId,
              threadId: childThreadId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:fallback-expired:${localSource}:child`),
              rootNodeId: null,
              activeAttemptId: null,
              status: "waiting",
              requestedAt: sept2Time,
              startedAt: sept2Time,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:fallback-expired:${localSource}:req`),
            type: "runtime-request.updated",
            threadId: childThreadId,
            runId: childRunId,
            nodeId: reqNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: reqId,
              nodeId: reqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: sept2Time,
              resolvedAt: null,
            },
          });
        }

        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        // Before any remote wait exists, local-only startup matches main exactly (even if expired).
        assert.deepEqual(
          liveRun.publications.at(-1)?.state && {
            phase: liveRun.publications.at(-1)!.state!.phase,
            updatedAt: liveRun.publications.at(-1)!.state!.updatedAt,
          },
          { phase: "waiting_for_approval", updatedAt: DateTime.formatIso(sept2Time) },
        );

        // 1. Remote wait goes live on Sept 4 12:00Z (subagent.updated bumps parent.updatedAt).
        yield* TestClock.setTime(DateTime.toEpochMillis(remoteLiveTime));
        yield* liveRun.relay.drain;
        const countBeforeRemoteOpen = liveRun.publications.length;
        const remoteOpenEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:fallback-expired:${localSource}:remote-open`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make(`node:fallback-expired:${localSource}:remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make(`req:fallback-expired:${localSource}:remote`),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        };
        yield* store.apply(remoteOpenEvent);
        yield* Queue.offer(domainEvents, remoteOpenEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.slice(countBeforeRemoteOpen).map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(remoteLiveTime) }],
        );

        // Restart while the remote question is open: startup catch-up must publish the live
        // remote question, never waiting_for_approval at 12:00Z.
        const restartWhileOpen = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartWhileOpen.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartWhileOpen.relay.drain;
        assert.deepEqual(
          restartWhileOpen.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_input", updatedAt: DateTime.formatIso(remoteLiveTime) }],
        );

        // 2. Remote wait goes unanswered past 24h; on the heartbeat sweep past Sept 5 12:00Z,
        // no live remote wait remains, so the relay returns to main's shadow output at Sept 2.
        yield* TestClock.setTime(DateTime.toEpochMillis(pastRemoteTtlTime));
        yield* liveRun.relay.drain;
        const postRemotePubs = liveRun.publications.slice(countBeforeRemoteOpen + 1);
        assert.deepEqual(
          postRemotePubs.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          [{ phase: "waiting_for_approval", updatedAt: DateTime.formatIso(sept2Time) }],
        );

        // Restart after the remote wait's 24h TTL has expired matches main's fresh catch-up.
        const restartAfterTtl = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartAfterTtl.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartAfterTtl.relay.drain;
        assert.deepEqual(
          restartAfterTtl.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
          })),
          localSource === "parent-local"
            ? [{ phase: "waiting_for_approval", updatedAt: DateTime.formatIso(remoteLiveTime) }]
            : [
                { phase: "running", updatedAt: DateTime.formatIso(remoteLiveTime) },
                { phase: "waiting_for_approval", updatedAt: DateTime.formatIso(remoteLiveTime) },
              ],
        );

        // 3. Another heartbeat sweep stays quiet on main's waiting shadow.
        const countAfterExpiry = liveRun.publications.length;
        yield* TestClock.adjust("4 minutes");
        yield* liveRun.relay.drain;
        assert.equal(liveRun.publications.length, countAfterExpiry);
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "does not leak a direct remote question on startup catch-up when a live local child approval exists",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const parentStartTime = DateTime.makeUnsafe("2026-09-04T11:45:00.000Z");
        const localChildTime = DateTime.makeUnsafe("2026-09-04T11:50:00.000Z");
        const remoteQuestionTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const restartTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        const parentRunId = RunId.make("run:startup-live-local-vs-remote:parent");
        const childThreadId = ThreadId.make("thread:startup-live-local-vs-remote:child");
        const childRunId = RunId.make("run:startup-live-local-vs-remote:child");
        const childReqNodeId = NodeId.make("node:startup-live-local-vs-remote:child-req");
        const childReqId = RuntimeRequestId.make("req:startup-live-local-vs-remote:child");
        const remoteTaskId = NodeId.make("subagent:startup-live-local-vs-remote:remote");
        const remoteEnvId = EnvironmentId.make("env:startup-live-local-vs-remote");
        const remoteThreadId = ThreadId.make("thread:remote-startup-live-local-vs-remote");
        yield* TestClock.setTime(DateTime.toEpochMillis(restartTime));

        yield* store.apply({
          id: EventId.make("event:startup-live-local-vs-remote:parent-create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: parentStartTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: parentStartTime,
            updatedAt: parentStartTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:startup-live-local-vs-remote:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: parentStartTime,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:startup-live-local-vs-remote:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: parentStartTime,
            startedAt: parentStartTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:startup-live-local-vs-remote:child-create"),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: localChildTime,
          payload: {
            createdBy: "agent",
            creationSource: "web",
            id: childThreadId,
            projectId: PROJECT_ID,
            title: "Local child subagent",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: localChildTime,
            updatedAt: localChildTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:startup-live-local-vs-remote:child-run"),
          type: "run.created",
          threadId: childThreadId,
          runId: childRunId,
          driver,
          providerInstanceId,
          occurredAt: localChildTime,
          payload: {
            id: childRunId,
            threadId: childThreadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:startup-live-local-vs-remote:child"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: localChildTime,
            startedAt: localChildTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:startup-live-local-vs-remote:child-req"),
          type: "runtime-request.updated",
          threadId: childThreadId,
          runId: childRunId,
          nodeId: childReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: localChildTime,
          payload: {
            id: childReqId,
            nodeId: childReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: localChildTime,
            resolvedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:startup-live-local-vs-remote:remote-question"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteQuestionTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make("node:startup-live-local-vs-remote:remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Direct remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteQuestionTime,
            completedAt: null,
            updatedAt: remoteQuestionTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteQuestionTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make("req:startup-live-local-vs-remote:remote"),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteQuestionTime),
                  },
                ],
              },
            },
          },
        });

        const snapshot = yield* store.getAgentAwarenessSnapshot(undefined, {
          completedAfter: DateTime.formatIso(restartTime),
        });
        assert.deepEqual(
          snapshot.threads.map((thread) => thread.id),
          [THREAD_ID, childThreadId],
        );

        // Cold startup catch-up must match main (running -> waiting_for_approval) and never
        // emit the remote waiting_for_input before the local child's catch-up runs.
        const firstRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* firstRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* firstRun.relay.drain;
        assert.deepEqual(
          firstRun.publications.map((p) => p.state?.phase),
          ["running", "waiting_for_approval"],
        );

        // A second restart against the same store produces the exact same sequence.
        const restartRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartRun.relay.drain;
        assert.deepEqual(
          restartRun.publications.map((p) => p.state?.phase),
          ["running", "waiting_for_approval"],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "matches main's shadow output across parent rename after a remote wait is answered over an expired local child wait, before and after restart",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const preRemoteTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const remoteAnsweredTime = DateTime.makeUnsafe("2026-09-04T12:10:00.000Z");
        const parentRenameTime = DateTime.makeUnsafe("2026-09-04T12:12:00.000Z");
        const parentRunId = RunId.make("run:rename-after-fallback:parent");
        const childThreadId = ThreadId.make("thread:rename-after-fallback:child");
        const childRunId = RunId.make("run:rename-after-fallback:child");
        const childReqNodeId = NodeId.make("node:rename-after-fallback:child-req");
        const childReqId = RuntimeRequestId.make("req:rename-after-fallback:child");
        const remoteTaskId = NodeId.make("subagent:rename-after-fallback:remote");
        const remoteEnvId = EnvironmentId.make("env:rename-after-fallback");
        const remoteThreadId = ThreadId.make("thread:remote-rename-after-fallback");
        yield* TestClock.setTime(DateTime.toEpochMillis(preRemoteTime));

        const parentThreadPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        yield* store.apply({
          id: EventId.make("event:rename-after-fallback:parent-create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: parentThreadPayload,
        });
        yield* store.apply({
          id: EventId.make("event:rename-after-fallback:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:rename-after-fallback:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:rename-after-fallback:child-create"),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: sept2Time,
          payload: {
            createdBy: "agent",
            creationSource: "web",
            id: childThreadId,
            projectId: PROJECT_ID,
            title: "Local child subagent",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:rename-after-fallback:child-run"),
          type: "run.created",
          threadId: childThreadId,
          runId: childRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: childRunId,
            threadId: childThreadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:rename-after-fallback:child"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:rename-after-fallback:child-req"),
          type: "runtime-request.updated",
          threadId: childThreadId,
          runId: childRunId,
          nodeId: childReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: childReqId,
            nodeId: childReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: sept2Time,
            resolvedAt: null,
          },
        });

        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;

        // 1. Remote wait opens at 12:00Z, then is answered at 12:10Z -> fallback to running.
        yield* TestClock.setTime(DateTime.toEpochMillis(remoteLiveTime));
        yield* liveRun.relay.drain;
        const countBeforeRemote = liveRun.publications.length;
        const remoteOpenEvent: OrchestrationV2DomainEvent = {
          id: EventId.make("event:rename-after-fallback:remote-open"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make("node:rename-after-fallback:remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make("req:rename-after-fallback:remote"),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        };
        yield* store.apply(remoteOpenEvent);
        yield* Queue.offer(domainEvents, remoteOpenEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;

        yield* TestClock.setTime(DateTime.toEpochMillis(remoteAnsweredTime));
        yield* liveRun.relay.drain;
        const remoteAnsweredEvent: OrchestrationV2DomainEvent = {
          ...remoteOpenEvent,
          id: EventId.make("event:rename-after-fallback:remote-answered"),
          occurredAt: remoteAnsweredTime,
          payload: {
            ...remoteOpenEvent.payload,
            updatedAt: remoteAnsweredTime,
            remoteChild: {
              ...remoteOpenEvent.payload.remoteChild!,
              snapshot: {
                ...remoteOpenEvent.payload.remoteChild!.snapshot!,
                sequence: 2,
                observedAt: DateTime.formatIso(remoteAnsweredTime),
                pendingQuestions: 0,
                requestCount: 0,
                requests: [],
              },
            },
          },
        };
        yield* store.apply(remoteAnsweredEvent);
        yield* Queue.offer(domainEvents, remoteAnsweredEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;

        // 2. Renaming the parent at 12:12Z matches main's childAlertByThread behavior (keeps
        // original Sept 2 wait timestamp with the new threadTitle, never bumping to 12:12Z).
        yield* TestClock.setTime(DateTime.toEpochMillis(parentRenameTime));
        yield* liveRun.relay.drain;
        const countBeforeRename = liveRun.publications.length;
        const parentRenameEvent: OrchestrationV2DomainEvent = {
          id: EventId.make("event:rename-after-fallback:parent-rename"),
          type: "thread.metadata-updated",
          threadId: THREAD_ID,
          occurredAt: parentRenameTime,
          payload: {
            ...parentThreadPayload,
            title: "Renamed parent",
            updatedAt: parentRenameTime,
          },
        };
        yield* store.apply(parentRenameEvent);
        yield* Queue.offer(domainEvents, parentRenameEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.slice(countBeforeRemote, countBeforeRemote + 2).map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_input",
              threadTitle: "Parent thread",
              updatedAt: DateTime.formatIso(remoteLiveTime),
            },
            {
              phase: "waiting_for_approval",
              threadTitle: "Parent thread",
              updatedAt: DateTime.formatIso(sept2Time),
            },
          ],
        );
        assert.deepEqual(
          liveRun.publications.slice(countBeforeRename).map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_approval",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(sept2Time),
            },
          ],
        );

        // 3. Restart after the parent rename matches main's fresh catch-up identically.
        const restartedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartedRun.relay.drain;
        assert.deepEqual(
          restartedRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "running",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(parentRenameTime),
            },
            {
              phase: "waiting_for_approval",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(parentRenameTime),
            },
          ],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "keeps a live remote approval ahead of an expired parent pendingRuntimeRequest when the parent is renamed, before and after restart",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const parentRenameTime = DateTime.makeUnsafe("2026-09-04T12:05:00.000Z");
        const parentRunId = RunId.make("run:rename-expired-parent:parent");
        const parentReqNodeId = NodeId.make("node:rename-expired-parent:req");
        const parentReqId = RuntimeRequestId.make("req:rename-expired-parent:req");
        const remoteTaskId = NodeId.make("subagent:rename-expired-parent:remote");
        const remoteEnvId = EnvironmentId.make("env:rename-expired-parent");
        const remoteThreadId = ThreadId.make("thread:remote-rename-expired-parent");
        yield* TestClock.setTime(DateTime.toEpochMillis(remoteLiveTime));

        const parentThreadPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        yield* store.apply({
          id: EventId.make("event:rename-expired-parent:parent-create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: parentThreadPayload,
        });
        yield* store.apply({
          id: EventId.make("event:rename-expired-parent:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:rename-expired-parent:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:rename-expired-parent:parent-req"),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: parentReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentReqId,
            nodeId: parentReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: sept2Time,
            resolvedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:rename-expired-parent:remote-approval"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make("node:rename-expired-parent:remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Live remote approval",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make("req:rename-expired-parent:remote"),
                    revision: 1,
                    kind: "command",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });

        // 1. Startup publishes the live remote approval at 12:00Z over the expired parent input.
        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_approval",
              threadTitle: "Parent thread",
              updatedAt: DateTime.formatIso(remoteLiveTime),
            },
          ],
        );

        // 2. Renaming the parent at 12:05Z must keep the live remote approval with its original
        // 12:00Z timestamp and never treat the expired Sept 2 parent wait as live.
        yield* TestClock.setTime(DateTime.toEpochMillis(parentRenameTime));
        yield* liveRun.relay.drain;
        const parentRenameEvent: OrchestrationV2DomainEvent = {
          id: EventId.make("event:rename-expired-parent:parent-rename"),
          type: "thread.metadata-updated",
          threadId: THREAD_ID,
          occurredAt: parentRenameTime,
          payload: {
            ...parentThreadPayload,
            title: "Renamed parent",
            updatedAt: parentRenameTime,
          },
        };
        yield* store.apply(parentRenameEvent);
        yield* Queue.offer(domainEvents, parentRenameEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_approval",
              threadTitle: "Parent thread",
              updatedAt: DateTime.formatIso(remoteLiveTime),
            },
            {
              phase: "waiting_for_approval",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(remoteLiveTime),
            },
          ],
        );

        // 3. Restart after the parent rename produces the exact same live remote approval.
        const restartedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartedRun.relay.drain;
        assert.deepEqual(
          restartedRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_approval",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(remoteLiveTime),
            },
          ],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each([false, true] as const)(
    "publishes main's waiting output for an expired parent user_input with a live local child approval across catch-up, rename, restart, and remote answer/expiry (withRemote=%s)",
    (withRemote) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const catchUpTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
        const answerTime = DateTime.makeUnsafe("2026-09-04T12:03:00.000Z");
        const localChildTime = DateTime.makeUnsafe("2026-09-04T12:15:00.000Z");
        const remoteSecondTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const afterRemoteTtlTime = DateTime.makeUnsafe("2026-09-05T12:04:00.000Z");
        const tag = withRemote ? "with-remote" : "no-remote";
        const parentRunId = RunId.make(`run:expired-parent-live-child:${tag}:parent`);
        const childThreadId = ThreadId.make(`thread:expired-parent-live-child:${tag}:child`);
        const childRunId = RunId.make(`run:expired-parent-live-child:${tag}:child`);
        const parentReqNodeId = NodeId.make(`node:expired-parent-live-child:${tag}:parent-req`);
        const parentReqId = RuntimeRequestId.make(`req:expired-parent-live-child:${tag}:parent`);
        const childReqNodeId = NodeId.make(`node:expired-parent-live-child:${tag}:child-req`);
        const childReqId = RuntimeRequestId.make(`req:expired-parent-live-child:${tag}:child`);
        const remoteTaskId = NodeId.make(`subagent:expired-parent-live-child:${tag}:remote`);
        const remoteEnvId = EnvironmentId.make(`env:expired-parent-live-child:${tag}`);
        const remoteThreadId = ThreadId.make(`thread:remote-expired-parent-live-child:${tag}`);
        const initialChildTime = DateTime.makeUnsafe("2026-09-04T11:50:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(catchUpTime));

        const parentThreadPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        yield* store.apply({
          id: EventId.make(`event:expired-parent-live-child:${tag}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: parentThreadPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:expired-parent-live-child:${tag}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:expired-parent-live-child:${tag}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:expired-parent-live-child:${tag}:parent-req`),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: parentReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentReqId,
            nodeId: parentReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: sept2Time,
            resolvedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:expired-parent-live-child:${tag}:child-create`),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: initialChildTime,
          payload: {
            createdBy: "agent",
            creationSource: "web",
            id: childThreadId,
            projectId: PROJECT_ID,
            title: "Live local child",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: initialChildTime,
            updatedAt: initialChildTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:expired-parent-live-child:${tag}:child-run`),
          type: "run.created",
          threadId: childThreadId,
          runId: childRunId,
          driver,
          providerInstanceId,
          occurredAt: initialChildTime,
          payload: {
            id: childRunId,
            threadId: childThreadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:expired-parent-live-child:${tag}:child`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: initialChildTime,
            startedAt: initialChildTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:expired-parent-live-child:${tag}:child-req`),
          type: "runtime-request.updated",
          threadId: childThreadId,
          runId: childRunId,
          nodeId: childReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: initialChildTime,
          payload: {
            id: childReqId,
            nodeId: childReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: initialChildTime,
            resolvedAt: null,
          },
        });

        const baseRemoteOpenPayload = {
          id: remoteTaskId,
          threadId: THREAD_ID,
          runId: parentRunId,
          parentNodeId: NodeId.make(`node:expired-parent-live-child:${tag}:remote`),
          origin: "app_owned" as const,
          createdBy: "agent" as const,
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Remote question",
          title: "Remote worker",
          model: null,
          completionWake: "always" as const,
          completionDelivery: { state: "delivered" as const, observedByRunId: null },
          status: "running" as const,
          result: null,
          startedAt: remoteLiveTime,
          completedAt: null,
          updatedAt: remoteLiveTime,
          remoteChild: {
            environmentId: remoteEnvId,
            threadId: remoteThreadId,
            label: "Remote peer",
            availability: "current" as const,
            snapshot: {
              sequence: 1,
              observedAt: DateTime.formatIso(remoteLiveTime),
              title: "Remote worker",
              workState: "working" as const,
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 1,
              requestCount: 1,
              requests: [
                {
                  environmentId: remoteEnvId,
                  threadId: remoteThreadId,
                  requestId: RuntimeRequestId.make(`req:expired-parent-live-child:${tag}:remote`),
                  revision: 1,
                  kind: "user_input" as const,
                  responseType: "live" as const,
                  firstObservedAt: DateTime.formatIso(remoteLiveTime),
                },
              ],
            },
          },
        };
        if (withRemote) {
          yield* store.apply({
            id: EventId.make(`event:expired-parent-live-child:${tag}:remote-open`),
            type: "subagent.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: remoteTaskId,
            driver,
            providerInstanceId,
            occurredAt: remoteLiveTime,
            payload: baseRemoteOpenPayload,
          });
        }

        // 1. Real 12:01Z catch-up publishes main's waiting_for_input (never running).
        const expectedInitialTime = withRemote ? remoteLiveTime : sept2Time;
        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_input",
              threadTitle: "Parent thread",
              updatedAt: DateTime.formatIso(expectedInitialTime),
            },
          ],
        );

        // 2. 12:02Z parent rename publishes main's waiting_for_input with the wait's own time.
        yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
        yield* liveRun.relay.drain;
        const renameEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:expired-parent-live-child:${tag}:parent-rename`),
          type: "thread.metadata-updated",
          threadId: THREAD_ID,
          occurredAt: renameTime,
          payload: {
            ...parentThreadPayload,
            title: "Renamed parent",
            updatedAt: renameTime,
          },
        };
        yield* store.apply(renameEvent);
        yield* Queue.offer(domainEvents, renameEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_input",
              threadTitle: "Parent thread",
              updatedAt: DateTime.formatIso(expectedInitialTime),
            },
            {
              phase: "waiting_for_input",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(expectedInitialTime),
            },
          ],
        );

        // 3. Restart matches main's waiting_for_input (never running).
        const restartAfterRename = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartAfterRename.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartAfterRename.relay.drain;
        assert.deepEqual(
          restartAfterRename.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_input",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(renameTime),
            },
          ],
        );

        if (withRemote) {
          // 4. Remote question is answered at 12:03Z while the local child approval is still live:
          // main's local state stays live, so no fallback to running happens (live or after restart).
          yield* TestClock.setTime(DateTime.toEpochMillis(answerTime));
          yield* liveRun.relay.drain;
          const answerEvent: OrchestrationV2DomainEvent = {
            id: EventId.make(`event:expired-parent-live-child:${tag}:remote-answer`),
            type: "subagent.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: remoteTaskId,
            driver,
            providerInstanceId,
            occurredAt: answerTime,
            payload: {
              ...baseRemoteOpenPayload,
              updatedAt: answerTime,
              remoteChild: {
                ...baseRemoteOpenPayload.remoteChild,
                snapshot: {
                  ...baseRemoteOpenPayload.remoteChild.snapshot,
                  sequence: 2,
                  observedAt: DateTime.formatIso(answerTime),
                  pendingQuestions: 0,
                  requestCount: 0,
                  requests: [],
                },
              },
            },
          };
          yield* store.apply(answerEvent);
          yield* Queue.offer(domainEvents, answerEvent);
          yield* Effect.yieldNow;
          yield* liveRun.relay.drain;
          assert.isTrue(liveRun.publications.every((p) => p.state?.phase === "waiting_for_input"));

          const restartAfterAnswer = yield* makeTestRelay({
            getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          });
          yield* restartAfterAnswer.relay.start();
          yield* TestClock.adjust("1 second");
          yield* restartAfterAnswer.relay.drain;
          assert.deepEqual(
            restartAfterAnswer.publications.map((p) => p.state?.phase),
            ["waiting_for_input"],
          );

          // 5. A second remote question observed at 12:00Z later expires past 24h while a newer
          // local child approval (12:15Z) is still live at Sept 5 12:04Z: main's local state stays
          // live across heartbeat expiry and restart.
          const childReq2Event: OrchestrationV2DomainEvent = {
            id: EventId.make(`event:expired-parent-live-child:${tag}:child-req-2`),
            type: "runtime-request.updated",
            threadId: childThreadId,
            runId: childRunId,
            nodeId: childReqNodeId,
            driver,
            providerInstanceId,
            occurredAt: localChildTime,
            payload: {
              id: RuntimeRequestId.make(`req:expired-parent-live-child:${tag}:child-2`),
              nodeId: childReqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: localChildTime,
              resolvedAt: null,
            },
          };
          yield* store.apply(childReq2Event);
          yield* Queue.offer(domainEvents, childReq2Event);
          yield* Effect.yieldNow;
          yield* liveRun.relay.drain;

          const remoteReopenEvent: OrchestrationV2DomainEvent = {
            id: EventId.make(`event:expired-parent-live-child:${tag}:remote-reopen`),
            type: "subagent.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: remoteTaskId,
            driver,
            providerInstanceId,
            occurredAt: localChildTime,
            payload: {
              ...baseRemoteOpenPayload,
              updatedAt: localChildTime,
              remoteChild: {
                ...baseRemoteOpenPayload.remoteChild,
                snapshot: {
                  ...baseRemoteOpenPayload.remoteChild.snapshot,
                  sequence: 3,
                  observedAt: DateTime.formatIso(remoteSecondTime),
                  pendingQuestions: 1,
                  requestCount: 1,
                  requests: [
                    {
                      environmentId: remoteEnvId,
                      threadId: remoteThreadId,
                      requestId: RuntimeRequestId.make(
                        `req:expired-parent-live-child:${tag}:remote-2`,
                      ),
                      revision: 1,
                      kind: "user_input",
                      responseType: "live",
                      firstObservedAt: DateTime.formatIso(remoteSecondTime),
                    },
                  ],
                },
              },
            },
          };
          yield* store.apply(remoteReopenEvent);
          yield* Queue.offer(domainEvents, remoteReopenEvent);
          yield* Effect.yieldNow;
          yield* liveRun.relay.drain;

          yield* TestClock.setTime(DateTime.toEpochMillis(afterRemoteTtlTime));
          yield* liveRun.relay.drain;
          assert.isTrue(liveRun.publications.every((p) => p.state?.phase === "waiting_for_input"));

          const restartAfterRemoteExpiry = yield* makeTestRelay({
            getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          });
          yield* restartAfterRemoteExpiry.relay.start();
          yield* TestClock.adjust("1 second");
          yield* restartAfterRemoteExpiry.relay.drain;
          assert.deepEqual(
            restartAfterRemoteExpiry.publications.map((p) => p.state?.phase),
            ["waiting_for_input"],
          );
        }
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "matches main across a 24-trace local-only differential matrix (live, expired, and undated parent/child waits) through catch-up, rename, and restart",
    () =>
      Effect.gen(function* () {
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const liveTime = DateTime.makeUnsafe("2026-09-04T11:50:00.000Z");
        const catchUpTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
        const parentModes = [
          "none",
          "live-approval",
          "expired-approval",
          "expired-input",
          "undated-background",
          "undated-secret",
        ] as const;
        const childModes = [
          "none",
          "live-approval",
          "expired-approval",
          "undated-background",
        ] as const;

        let traceIndex = 0;
        for (const parentMode of parentModes) {
          for (const childMode of childModes) {
            traceIndex += 1;
            const traceId = `t${traceIndex}`;
            yield* Effect.gen(function* () {
              const store = yield* ProjectionStore.ProjectionStoreV2;
              const sql = yield* SqlClient.SqlClient;
              const parentRunId = RunId.make(`run:diff:${traceId}:parent`);
              const childThreadId = ThreadId.make(`thread:diff:${traceId}:child`);
              const childRunId = RunId.make(`run:diff:${traceId}:child`);
              const parentTime = parentMode === "live-approval" ? liveTime : sept2Time;
              const childTime = childMode === "live-approval" ? liveTime : sept2Time;
              yield* TestClock.setTime(DateTime.toEpochMillis(catchUpTime));

              const parentPtId =
                parentMode === "undated-background"
                  ? ProviderThreadId.make(`pt:diff:${traceId}:parent`)
                  : null;
              const parentPayload = {
                createdBy: "user" as const,
                creationSource: "web" as const,
                id: THREAD_ID,
                projectId: PROJECT_ID,
                title: "Parent thread",
                providerInstanceId,
                modelSelection,
                runtimeMode: "full-access" as const,
                interactionMode: "default" as const,
                branch: null,
                worktreePath: null,
                activeProviderThreadId: parentPtId,
                lineage: {
                  rootThreadId: THREAD_ID,
                  parentThreadId: null,
                  relationshipToParent: null,
                },
                forkedFrom: null,
                createdAt: parentTime,
                updatedAt: parentTime,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                lastVisitedAt: null,
                deletedAt: null,
              };
              yield* store.apply({
                id: EventId.make(`event:diff:${traceId}:parent-create`),
                type: "thread.created",
                threadId: THREAD_ID,
                occurredAt: parentTime,
                payload: parentPayload,
              });
              yield* store.apply({
                id: EventId.make(`event:diff:${traceId}:parent-run`),
                type: "run.created",
                threadId: THREAD_ID,
                runId: parentRunId,
                driver,
                providerInstanceId,
                occurredAt: parentTime,
                payload: {
                  id: parentRunId,
                  threadId: THREAD_ID,
                  ordinal: 1,
                  providerInstanceId,
                  modelSelection,
                  providerThreadId: null,
                  userMessageId: MessageId.make(`msg:diff:${traceId}:parent`),
                  rootNodeId: null,
                  activeAttemptId: null,
                  status: parentMode === "none" ? "running" : "waiting",
                  requestedAt: parentTime,
                  startedAt: parentTime,
                  completedAt: null,
                  checkpointId: null,
                  contextHandoffId: null,
                },
              });
              if (
                parentMode === "live-approval" ||
                parentMode === "expired-approval" ||
                parentMode === "expired-input"
              ) {
                const reqNodeId = NodeId.make(`node:diff:${traceId}:parent-req`);
                yield* store.apply({
                  id: EventId.make(`event:diff:${traceId}:parent-req`),
                  type: "runtime-request.updated",
                  threadId: THREAD_ID,
                  runId: parentRunId,
                  nodeId: reqNodeId,
                  driver,
                  providerInstanceId,
                  occurredAt: parentTime,
                  payload: {
                    id: RuntimeRequestId.make(`req:diff:${traceId}:parent`),
                    nodeId: reqNodeId,
                    providerTurnId: null,
                    nativeRequestRef: null,
                    kind: parentMode === "expired-input" ? "user_input" : "command",
                    status: "pending",
                    responseCapability: { type: "message" },
                    createdAt: parentTime,
                    resolvedAt: null,
                  },
                });
              } else if (parentMode === "undated-background" && parentPtId !== null) {
                yield* store.apply({
                  id: EventId.make(`event:diff:${traceId}:parent-pt`),
                  type: "provider-thread.updated",
                  threadId: THREAD_ID,
                  occurredAt: sept2Time,
                  payload: {
                    id: parentPtId,
                    appThreadId: THREAD_ID,
                    driver,
                    providerInstanceId,
                    providerSessionId: null,
                    ownerNodeId: null,
                    nativeThreadRef: null,
                    nativeConversationHeadRef: null,
                    lastRunOrdinal: 1,
                    handoffIds: [],
                    forkedFrom: null,
                    status: "active",
                    firstRunOrdinal: 1,
                    createdAt: sept2Time,
                    updatedAt: sept2Time,
                  },
                });
                yield* sql`
                  UPDATE orchestration_v2_projection_provider_threads
                  SET payload_json = json_set(
                    payload_json,
                    '$.pendingBackgroundTasks',
                    json('[{"taskId":"bg-parent","kind":"command","summary":"Legacy wait","needsUserAction":true}]')
                  )
                  WHERE provider_thread_id = ${parentPtId}
                `;
              } else if (parentMode === "undated-secret") {
                const itemId = TurnItemId.make(`item:diff:${traceId}:secret`);
                const secretNodeId = NodeId.make(`node:diff:${traceId}:secret`);
                yield* store.apply({
                  id: EventId.make(`event:diff:${traceId}:parent-secret`),
                  type: "turn-item.updated",
                  threadId: THREAD_ID,
                  runId: parentRunId,
                  nodeId: secretNodeId,
                  driver,
                  providerInstanceId,
                  occurredAt: sept2Time,
                  payload: {
                    id: itemId,
                    threadId: THREAD_ID,
                    runId: parentRunId,
                    nodeId: secretNodeId,
                    providerThreadId: null,
                    providerTurnId: null,
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: 1,
                    status: "waiting",
                    title: "API key",
                    startedAt: null,
                    completedAt: null,
                    updatedAt: sept2Time,
                    type: "secret_request",
                    label: "API key",
                    reason: "Need token",
                    secretStatus: "pending",
                  },
                });
              }

              if (childMode !== "none") {
                const childPtId =
                  childMode === "undated-background"
                    ? ProviderThreadId.make(`pt:diff:${traceId}:child`)
                    : null;
                yield* store.apply({
                  id: EventId.make(`event:diff:${traceId}:child-create`),
                  type: "thread.created",
                  threadId: childThreadId,
                  occurredAt: childTime,
                  payload: {
                    createdBy: "agent",
                    creationSource: "web",
                    id: childThreadId,
                    projectId: PROJECT_ID,
                    title: "Child thread",
                    providerInstanceId,
                    modelSelection,
                    runtimeMode: "full-access",
                    interactionMode: "default",
                    branch: null,
                    worktreePath: null,
                    activeProviderThreadId: childPtId,
                    lineage: {
                      rootThreadId: THREAD_ID,
                      parentThreadId: THREAD_ID,
                      relationshipToParent: "subagent",
                    },
                    forkedFrom: null,
                    createdAt: childTime,
                    updatedAt: childTime,
                    archivedAt: null,
                    settledOverride: null,
                    settledAt: null,
                    lastVisitedAt: null,
                    deletedAt: null,
                  },
                });
                yield* store.apply({
                  id: EventId.make(`event:diff:${traceId}:child-run`),
                  type: "run.created",
                  threadId: childThreadId,
                  runId: childRunId,
                  driver,
                  providerInstanceId,
                  occurredAt: childTime,
                  payload: {
                    id: childRunId,
                    threadId: childThreadId,
                    ordinal: 1,
                    providerInstanceId,
                    modelSelection,
                    providerThreadId: null,
                    userMessageId: MessageId.make(`msg:diff:${traceId}:child`),
                    rootNodeId: null,
                    activeAttemptId: null,
                    status: "waiting",
                    requestedAt: childTime,
                    startedAt: childTime,
                    completedAt: null,
                    checkpointId: null,
                    contextHandoffId: null,
                  },
                });
                if (childMode === "live-approval" || childMode === "expired-approval") {
                  const childReqNodeId = NodeId.make(`node:diff:${traceId}:child-req`);
                  yield* store.apply({
                    id: EventId.make(`event:diff:${traceId}:child-req`),
                    type: "runtime-request.updated",
                    threadId: childThreadId,
                    runId: childRunId,
                    nodeId: childReqNodeId,
                    driver,
                    providerInstanceId,
                    occurredAt: childTime,
                    payload: {
                      id: RuntimeRequestId.make(`req:diff:${traceId}:child`),
                      nodeId: childReqNodeId,
                      providerTurnId: null,
                      nativeRequestRef: null,
                      kind: "command",
                      status: "pending",
                      responseCapability: { type: "message" },
                      createdAt: childTime,
                      resolvedAt: null,
                    },
                  });
                } else if (childPtId !== null) {
                  yield* store.apply({
                    id: EventId.make(`event:diff:${traceId}:child-pt`),
                    type: "provider-thread.updated",
                    threadId: childThreadId,
                    occurredAt: sept2Time,
                    payload: {
                      id: childPtId,
                      appThreadId: childThreadId,
                      driver,
                      providerInstanceId,
                      providerSessionId: null,
                      ownerNodeId: null,
                      nativeThreadRef: null,
                      nativeConversationHeadRef: null,
                      lastRunOrdinal: 1,
                      handoffIds: [],
                      forkedFrom: null,
                      status: "active",
                      firstRunOrdinal: 1,
                      createdAt: sept2Time,
                      updatedAt: sept2Time,
                    },
                  });
                  yield* sql`
                    UPDATE orchestration_v2_projection_provider_threads
                    SET payload_json = json_set(
                      payload_json,
                      '$.pendingBackgroundTasks',
                      json('[{"taskId":"bg-child","kind":"command","summary":"Legacy child wait","needsUserAction":true}]')
                    )
                    WHERE provider_thread_id = ${childPtId}
                  `;
                }
              }

              const stripProof = (p: {
                readonly url: string;
                readonly authorization: string | null;
                readonly state: RelayAgentActivityState | null;
              }) => ({
                url: p.url,
                authorization: p.authorization,
                state: p.state,
              });
              const androidIdTuple = (p: {
                readonly state: {
                  readonly threadId?: string;
                  readonly phase?: string;
                  readonly updatedAt?: string;
                } | null;
              }) => [p.state?.threadId ?? null, p.state?.phase ?? null, p.state?.updatedAt ?? null];
              const traceKey = `${parentMode}/${childMode}` as keyof typeof mainOracle.matrix;
              const expectedMain = mainOracle.matrix[traceKey];
              // A rename keeps the time an open wait was first sent with, unlike the frozen baseline.
              const [beforeRename, afterRename, ...rest] = expectedMain.live;
              const expectedLive =
                afterRename?.state?.phase.startsWith("waiting_for_") &&
                afterRename.state.phase === beforeRename?.state?.phase
                  ? [
                      beforeRename,
                      {
                        ...afterRename,
                        state: { ...afterRename.state, updatedAt: beforeRename.state.updatedAt },
                      },
                      ...rest,
                    ]
                  : expectedMain.live;

              const fullDomainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
              const fullLiveRun = yield* makeTestRelay({
                getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
                domainEvents: Stream.fromQueue(fullDomainEvents),
              });
              yield* fullLiveRun.relay.start();
              yield* TestClock.adjust("1 second");
              yield* fullLiveRun.relay.drain;

              // Parent rename at 12:02Z must produce identical full streams and Android id tuples
              // to the frozen oracle recorded from real origin/main (59b2d2480e5).
              yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
              yield* fullLiveRun.relay.drain;
              const renameEvent: OrchestrationV2DomainEvent = {
                id: EventId.make(`event:diff:${traceId}:parent-rename`),
                type: "thread.metadata-updated",
                threadId: THREAD_ID,
                occurredAt: renameTime,
                payload: {
                  ...parentPayload,
                  title: "Renamed parent",
                  updatedAt: renameTime,
                },
              };
              yield* store.apply(renameEvent);
              yield* Queue.offer(fullDomainEvents, renameEvent);
              yield* Effect.yieldNow;
              yield* fullLiveRun.relay.drain;
              assert.deepEqual<unknown>(
                fullLiveRun.publications.map(stripProof),
                expectedLive,
                `full publication stream vs main 59b2d2480e5 for ${traceKey}`,
              );
              assert.deepEqual(
                fullLiveRun.publications.map(androidIdTuple),
                expectedLive.map(androidIdTuple),
                `Android id tuples vs main 59b2d2480e5 for ${traceKey}`,
              );

              // Restart on the same SQLite rows must match real main 59b2d2480e5 identically.
              const fullRestartRun = yield* makeTestRelay({
                getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
              });
              yield* fullRestartRun.relay.start();
              yield* TestClock.adjust("1 second");
              yield* fullRestartRun.relay.drain;
              assert.deepEqual<unknown>(
                fullRestartRun.publications.map(stripProof),
                expectedMain.restart,
                `restart publication stream vs main 59b2d2480e5 for ${traceKey}`,
              );
              assert.deepEqual(
                fullRestartRun.publications.map(androidIdTuple),
                expectedMain.restart.map(androidIdTuple),
                `restart Android id tuples vs main 59b2d2480e5 for ${traceKey}`,
              );
            }).pipe(
              Effect.provide(
                ProjectionStore.layer.pipe(
                  Layer.provide(NodeCrypto.layerDigest),
                  Layer.provideMerge(SqlitePersistence.layerMemory),
                ),
              ),
            );
          }
        }
        assert.equal(traceIndex, 24);
      }),
  );

  it.effect.each([
    "parent-legacy-task",
    "child-legacy-task-renamed",
    "parent-undated-secret",
  ] as const)(
    "treats undated local waits (%s) as live so a live remote approval does not take over before or after restart",
    (mode) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
        const parentRunId = RunId.make(`run:undated-local:${mode}:parent`);
        const childThreadId = ThreadId.make(`thread:undated-local:${mode}:child`);
        const childRunId = RunId.make(`run:undated-local:${mode}:child`);
        const remoteTaskId = NodeId.make(`subagent:undated-local:${mode}:remote`);
        const remoteEnvId = EnvironmentId.make(`env:undated-local:${mode}`);
        const remoteThreadId = ThreadId.make(`thread:remote-undated-local:${mode}`);
        yield* TestClock.setTime(DateTime.toEpochMillis(remoteLiveTime));

        const parentPtId =
          mode === "parent-legacy-task" ? ProviderThreadId.make(`pt:undated-local:${mode}`) : null;
        const childPtId =
          mode === "child-legacy-task-renamed"
            ? ProviderThreadId.make(`pt:undated-local:${mode}`)
            : null;
        yield* store.apply({
          id: EventId.make(`event:undated-local:${mode}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: parentPtId,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:undated-local:${mode}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:undated-local:${mode}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status: mode === "child-legacy-task-renamed" ? "running" : "waiting",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        const childPayload = {
          createdBy: "agent" as const,
          creationSource: "web" as const,
          id: childThreadId,
          projectId: PROJECT_ID,
          title: "Child thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: childPtId,
          lineage: {
            rootThreadId: THREAD_ID,
            parentThreadId: THREAD_ID,
            relationshipToParent: "subagent" as const,
          },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        if (mode === "parent-legacy-task" && parentPtId !== null) {
          yield* store.apply({
            id: EventId.make(`event:undated-local:${mode}:pt`),
            type: "provider-thread.updated",
            threadId: THREAD_ID,
            occurredAt: sept2Time,
            payload: {
              id: parentPtId,
              appThreadId: THREAD_ID,
              driver,
              providerInstanceId,
              providerSessionId: null,
              ownerNodeId: null,
              nativeThreadRef: null,
              nativeConversationHeadRef: null,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              status: "active",
              firstRunOrdinal: 1,
              createdAt: sept2Time,
              updatedAt: sept2Time,
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_provider_threads
            SET payload_json = json_set(
              payload_json,
              '$.pendingBackgroundTasks',
              json('[{"taskId":"bg-legacy-parent","kind":"command","summary":"Legacy wait","needsUserAction":true}]')
            )
            WHERE provider_thread_id = ${parentPtId}
          `;
        } else if (mode === "child-legacy-task-renamed" && childPtId !== null) {
          yield* store.apply({
            id: EventId.make(`event:undated-local:${mode}:child-create`),
            type: "thread.created",
            threadId: childThreadId,
            occurredAt: sept2Time,
            payload: childPayload,
          });
          yield* store.apply({
            id: EventId.make(`event:undated-local:${mode}:child-run`),
            type: "run.created",
            threadId: childThreadId,
            runId: childRunId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: childRunId,
              threadId: childThreadId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:undated-local:${mode}:child`),
              rootNodeId: null,
              activeAttemptId: null,
              status: "waiting",
              requestedAt: sept2Time,
              startedAt: sept2Time,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:undated-local:${mode}:pt`),
            type: "provider-thread.updated",
            threadId: childThreadId,
            occurredAt: sept2Time,
            payload: {
              id: childPtId,
              appThreadId: childThreadId,
              driver,
              providerInstanceId,
              providerSessionId: null,
              ownerNodeId: null,
              nativeThreadRef: null,
              nativeConversationHeadRef: null,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              status: "active",
              firstRunOrdinal: 1,
              createdAt: sept2Time,
              updatedAt: sept2Time,
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_provider_threads
            SET payload_json = json_set(
              payload_json,
              '$.pendingBackgroundTasks',
              json('[{"taskId":"bg-legacy-child","kind":"command","summary":"Legacy child wait","needsUserAction":true}]')
            )
            WHERE provider_thread_id = ${childPtId}
          `;
        } else {
          const itemId = TurnItemId.make(`item:undated-local:${mode}:secret`);
          const secretNodeId = NodeId.make(`node:undated-local:${mode}:secret`);
          yield* store.apply({
            id: EventId.make(`event:undated-local:${mode}:secret`),
            type: "turn-item.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: secretNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: itemId,
              threadId: THREAD_ID,
              runId: parentRunId,
              nodeId: secretNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "waiting",
              title: "API key",
              startedAt: null,
              completedAt: null,
              updatedAt: sept2Time,
              type: "secret_request",
              label: "API key",
              reason: "Need token",
              secretStatus: "pending",
            },
          });
        }

        // Attach a live remote approval on the parent: because the local wait is undated (and thus
        // live), main's waiting_for_input must win and the remote approval must never take over.
        yield* store.apply({
          id: EventId.make(`event:undated-local:${mode}:remote-approval`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make(`node:undated-local:${mode}:remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Live remote approval",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make(`req:undated-local:${mode}:remote`),
                    revision: 1,
                    kind: "command",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });

        // Reset parent updatedAt back to Sept 2 so even if thread.updatedAt looks expired, the
        // undated local wait is still treated as live rather than falling back to thread.updatedAt.
        yield* sql`
          UPDATE orchestration_v2_projection_threads
          SET updated_at = ${DateTime.formatIso(sept2Time)},
              payload_json = json_set(payload_json, '$.updatedAt', ${DateTime.formatIso(sept2Time)})
          WHERE thread_id = ${THREAD_ID}
        `;

        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        assert.isFalse(liveRun.publications.some((p) => p.state?.phase === "waiting_for_approval"));
        assert.equal(liveRun.publications.at(-1)?.state?.phase, "waiting_for_input");

        if (mode === "child-legacy-task-renamed") {
          yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
          yield* liveRun.relay.drain;
          const childRenameEvent: OrchestrationV2DomainEvent = {
            id: EventId.make(`event:undated-local:${mode}:child-rename`),
            type: "thread.metadata-updated",
            threadId: childThreadId,
            occurredAt: renameTime,
            payload: {
              ...childPayload,
              title: "Renamed child",
              updatedAt: renameTime,
            },
          };
          yield* store.apply(childRenameEvent);
          yield* Queue.offer(domainEvents, childRenameEvent);
          yield* Effect.yieldNow;
          yield* liveRun.relay.drain;
          assert.isFalse(
            liveRun.publications.some((p) => p.state?.phase === "waiting_for_approval"),
          );
          assert.equal(liveRun.publications.at(-1)?.state?.phase, "waiting_for_input");
        }

        const restartedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartedRun.relay.drain;
        assert.isFalse(
          restartedRun.publications.some((p) => p.state?.phase === "waiting_for_approval"),
        );
        assert.equal(restartedRun.publications.at(-1)?.state?.phase, "waiting_for_input");
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each([
    "expired-parent-link-plus-live-child",
    "two-local-children-renamed-expired-plus-live",
    "expired-parent-link-plus-live-parent-bg-task",
  ] as const)(
    "matches main when any local wait is live alongside an expired local wait (%s), before and after restart",
    (scenario) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const liveTime = DateTime.makeUnsafe("2026-09-04T11:50:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const nowTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        const parentRunId = RunId.make(`run:any-live-local:${scenario}:parent`);
        yield* TestClock.setTime(DateTime.toEpochMillis(nowTime));

        const parentPtId =
          scenario === "expired-parent-link-plus-live-parent-bg-task"
            ? ProviderThreadId.make(`pt:any-live-local:${scenario}`)
            : null;
        yield* store.apply({
          id: EventId.make(`event:any-live-local:${scenario}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: parentPtId,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:any-live-local:${scenario}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:any-live-local:${scenario}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status:
              scenario === "two-local-children-renamed-expired-plus-live" ? "running" : "completed",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt:
              scenario === "two-local-children-renamed-expired-plus-live" ? null : sept2Time,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        if (
          scenario === "expired-parent-link-plus-live-child" ||
          scenario === "expired-parent-link-plus-live-parent-bg-task"
        ) {
          const linkNodeId = NodeId.make(`node:any-live-local:${scenario}:link`);
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:link`),
            type: "turn-item.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: linkNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: TurnItemId.make(`item:any-live-local:${scenario}:link`),
              threadId: THREAD_ID,
              runId: parentRunId,
              nodeId: linkNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "waiting",
              title: "Connect account",
              startedAt: sept2Time,
              completedAt: null,
              updatedAt: sept2Time,
              type: "link_request",
              url: "https://example.com/auth",
              label: "Connect account",
              reason: "Sign in",
              linkStatus: "pending",
            },
          });
        }

        if (scenario === "expired-parent-link-plus-live-child") {
          const childId = ThreadId.make(`thread:any-live-local:${scenario}:child`);
          const childRunId = RunId.make(`run:any-live-local:${scenario}:child`);
          const childReqNodeId = NodeId.make(`node:any-live-local:${scenario}:child-req`);
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-create`),
            type: "thread.created",
            threadId: childId,
            occurredAt: liveTime,
            payload: {
              createdBy: "agent",
              creationSource: "web",
              id: childId,
              projectId: PROJECT_ID,
              title: "Live subagent",
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage: {
                rootThreadId: THREAD_ID,
                parentThreadId: THREAD_ID,
                relationshipToParent: "subagent",
              },
              forkedFrom: null,
              createdAt: liveTime,
              updatedAt: liveTime,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-run`),
            type: "run.created",
            threadId: childId,
            runId: childRunId,
            driver,
            providerInstanceId,
            occurredAt: liveTime,
            payload: {
              id: childRunId,
              threadId: childId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:any-live-local:${scenario}:child`),
              rootNodeId: null,
              activeAttemptId: null,
              status: "waiting",
              requestedAt: liveTime,
              startedAt: liveTime,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-req`),
            type: "runtime-request.updated",
            threadId: childId,
            runId: childRunId,
            nodeId: childReqNodeId,
            driver,
            providerInstanceId,
            occurredAt: liveTime,
            payload: {
              id: RuntimeRequestId.make(`req:any-live-local:${scenario}:child`),
              nodeId: childReqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: liveTime,
              resolvedAt: null,
            },
          });
        } else if (scenario === "two-local-children-renamed-expired-plus-live") {
          const childAId = ThreadId.make(`thread:any-live-local:${scenario}:child-a`);
          const childARunId = RunId.make(`run:any-live-local:${scenario}:child-a`);
          const childAReqNodeId = NodeId.make(`node:any-live-local:${scenario}:child-a-req`);
          const childAPayload = {
            createdBy: "agent" as const,
            creationSource: "web" as const,
            id: childAId,
            projectId: PROJECT_ID,
            title: "Expired child A",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access" as const,
            interactionMode: "default" as const,
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: "subagent" as const,
            },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          };
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-a-create`),
            type: "thread.created",
            threadId: childAId,
            occurredAt: sept2Time,
            payload: childAPayload,
          });
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-a-run`),
            type: "run.created",
            threadId: childAId,
            runId: childARunId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: childARunId,
              threadId: childAId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:any-live-local:${scenario}:child-a`),
              rootNodeId: null,
              activeAttemptId: null,
              status: "waiting",
              requestedAt: sept2Time,
              startedAt: sept2Time,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-a-req`),
            type: "runtime-request.updated",
            threadId: childAId,
            runId: childARunId,
            nodeId: childAReqNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: RuntimeRequestId.make(`req:any-live-local:${scenario}:child-a`),
              nodeId: childAReqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: sept2Time,
              resolvedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-a-rename`),
            type: "thread.metadata-updated",
            threadId: childAId,
            occurredAt: renameTime,
            payload: {
              ...childAPayload,
              title: "Renamed expired child A",
              updatedAt: renameTime,
            },
          });

          const childBId = ThreadId.make(`thread:any-live-local:${scenario}:child-b`);
          const childBRunId = RunId.make(`run:any-live-local:${scenario}:child-b`);
          const childBReqNodeId = NodeId.make(`node:any-live-local:${scenario}:child-b-req`);
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-b-create`),
            type: "thread.created",
            threadId: childBId,
            occurredAt: liveTime,
            payload: {
              createdBy: "agent",
              creationSource: "web",
              id: childBId,
              projectId: PROJECT_ID,
              title: "Live child B",
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage: {
                rootThreadId: THREAD_ID,
                parentThreadId: THREAD_ID,
                relationshipToParent: "subagent",
              },
              forkedFrom: null,
              createdAt: liveTime,
              updatedAt: liveTime,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-b-run`),
            type: "run.created",
            threadId: childBId,
            runId: childBRunId,
            driver,
            providerInstanceId,
            occurredAt: liveTime,
            payload: {
              id: childBRunId,
              threadId: childBId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:any-live-local:${scenario}:child-b`),
              rootNodeId: null,
              activeAttemptId: null,
              status: "waiting",
              requestedAt: liveTime,
              startedAt: liveTime,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:child-b-req`),
            type: "runtime-request.updated",
            threadId: childBId,
            runId: childBRunId,
            nodeId: childBReqNodeId,
            driver,
            providerInstanceId,
            occurredAt: liveTime,
            payload: {
              id: RuntimeRequestId.make(`req:any-live-local:${scenario}:child-b`),
              nodeId: childBReqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: liveTime,
              resolvedAt: null,
            },
          });
        } else if (parentPtId !== null) {
          yield* store.apply({
            id: EventId.make(`event:any-live-local:${scenario}:pt`),
            type: "provider-thread.updated",
            threadId: THREAD_ID,
            occurredAt: liveTime,
            payload: {
              id: parentPtId,
              appThreadId: THREAD_ID,
              driver,
              providerInstanceId,
              providerSessionId: null,
              ownerNodeId: null,
              nativeThreadRef: null,
              nativeConversationHeadRef: null,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              status: "active",
              firstRunOrdinal: 1,
              createdAt: sept2Time,
              updatedAt: liveTime,
            },
          });
          const liveBgJson = JSON.stringify([
            {
              taskId: "bg-live",
              kind: "command",
              summary: "Live background wait",
              needsUserAction: true,
              needsUserActionAt: DateTime.formatIso(liveTime),
            },
          ]);
          yield* sql`
            UPDATE orchestration_v2_projection_provider_threads
            SET payload_json = json_set(payload_json, '$.pendingBackgroundTasks', json(${liveBgJson}))
            WHERE provider_thread_id = ${parentPtId}
          `;
        }

        const expectedPhases: Array<RelayAgentActivityState["phase"]> =
          scenario === "two-local-children-renamed-expired-plus-live"
            ? ["running", "waiting_for_approval"]
            : ["waiting_for_input"];

        const firstRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* firstRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* firstRun.relay.drain;
        assert.deepEqual(
          firstRun.publications.map((p) => p.state?.phase),
          expectedPhases,
        );

        const restartRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartRun.relay.drain;
        assert.deepEqual(
          restartRun.publications.map((p) => p.state?.phase),
          expectedPhases,
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "remote child with zero requests does not switch the remote layer on over an expired parent input across catch-up, rename, and restart",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteStartedTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const catchUpTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
        const parentRunId = RunId.make("run:r22-b1:parent");
        const parentReqNodeId = NodeId.make("node:r22-b1:parent-req");
        const parentReqId = RuntimeRequestId.make("req:r22-b1:parent");
        const remoteTaskId = NodeId.make("subagent:r22-b1:remote");
        const remoteEnvId = EnvironmentId.make("env:r22-b1");
        const remoteThreadId = ThreadId.make("thread:remote-r22-b1");
        yield* TestClock.setTime(DateTime.toEpochMillis(catchUpTime));

        const parentPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        yield* store.apply({
          id: EventId.make("event:r22-b1:parent-create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: parentPayload,
        });
        yield* store.apply({
          id: EventId.make("event:r22-b1:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r22-b1:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r22-b1:parent-req"),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: parentReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentReqId,
            nodeId: parentReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: sept2Time,
            resolvedAt: null,
          },
        });
        // Remote child with zero requests (requestCount=0, requests=[]).
        yield* store.apply({
          id: EventId.make("event:r22-b1:remote-empty"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteStartedTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make("node:r22-b1:remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Working remotely without requests",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteStartedTime,
            completedAt: null,
            updatedAt: remoteStartedTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteStartedTime),
                title: "Remote worker",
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
          },
        });

        const fullEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const fullRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(fullEvents),
        });
        yield* fullRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* fullRun.relay.drain;

        // Rename parent at 12:02Z: must publish waiting_for_input at the wait's own time, matching main (never running).
        yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
        yield* fullRun.relay.drain;
        const renameEvent: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r22-b1:parent-rename"),
          type: "thread.metadata-updated",
          threadId: THREAD_ID,
          occurredAt: renameTime,
          payload: {
            ...parentPayload,
            title: "Renamed parent",
            updatedAt: renameTime,
          },
        };
        yield* store.apply(renameEvent);
        yield* Queue.offer(fullEvents, renameEvent);
        yield* Effect.yieldNow;
        yield* fullRun.relay.drain;

        assert.deepEqual(
          fullRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_input",
              threadTitle: "Parent thread",
              updatedAt: DateTime.formatIso(remoteStartedTime),
            },
            {
              phase: "waiting_for_input",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(remoteStartedTime),
            },
          ],
        );

        const restartRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartRun.relay.drain;
        assert.deepEqual(
          restartRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_input",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(renameTime),
            },
          ],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["answered", "expired-past-24h"] as const)(
    "running relay and fresh relay agree on main's output after a side-chat remote question over an expired parent input is %s following a parent rename",
    (resolution) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteOpenTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
        const resolvedTime =
          resolution === "answered"
            ? DateTime.makeUnsafe("2026-09-04T12:07:00.000Z")
            : DateTime.makeUnsafe("2026-09-05T12:07:00.000Z");
        const parentRunId = RunId.make(`run:r22-b2:${resolution}:parent`);
        const parentReqNodeId = NodeId.make(`node:r22-b2:${resolution}:parent-req`);
        const parentReqId = RuntimeRequestId.make(`req:r22-b2:${resolution}:parent`);
        const sideChatId = ThreadId.make(`thread:r22-b2:${resolution}:side-chat`);
        const sideChatRunId = RunId.make(`run:r22-b2:${resolution}:side-chat`);
        const remoteTaskId = NodeId.make(`subagent:r22-b2:${resolution}:remote`);
        const remoteEnvId = EnvironmentId.make(`env:r22-b2:${resolution}`);
        const remoteThreadId = ThreadId.make(`thread:remote-r22-b2:${resolution}`);
        yield* TestClock.setTime(DateTime.toEpochMillis(remoteOpenTime));

        const parentPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        yield* store.apply({
          id: EventId.make(`event:r22-b2:${resolution}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: parentPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:r22-b2:${resolution}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r22-b2:${resolution}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r22-b2:${resolution}:parent-req`),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: parentReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentReqId,
            nodeId: parentReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: sept2Time,
            resolvedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r22-b2:${resolution}:side-chat-create`),
          type: "thread.created",
          threadId: sideChatId,
          occurredAt: remoteOpenTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: sideChatId,
            projectId: PROJECT_ID,
            title: "Side chat",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: null,
              sideChat: true,
            },
            forkedFrom: null,
            createdAt: remoteOpenTime,
            updatedAt: remoteOpenTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r22-b2:${resolution}:side-chat-run`),
          type: "run.created",
          threadId: sideChatId,
          runId: sideChatRunId,
          driver,
          providerInstanceId,
          occurredAt: remoteOpenTime,
          payload: {
            id: sideChatRunId,
            threadId: sideChatId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r22-b2:${resolution}:side-chat`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: remoteOpenTime,
            startedAt: remoteOpenTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        const remoteOpenEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:r22-b2:${resolution}:remote-open`),
          type: "subagent.updated",
          threadId: sideChatId,
          runId: sideChatRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteOpenTime,
          payload: {
            id: remoteTaskId,
            threadId: sideChatId,
            runId: sideChatRunId,
            parentNodeId: NodeId.make(`node:r22-b2:${resolution}:remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Side-chat remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteOpenTime,
            completedAt: null,
            updatedAt: remoteOpenTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteOpenTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make(`req:r22-b2:${resolution}:remote`),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteOpenTime),
                  },
                ],
              },
            },
          },
        };
        yield* store.apply(remoteOpenEvent);

        const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const liveRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(domainEvents),
        });
        yield* liveRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* liveRun.relay.drain;
        assert.deepEqual(
          liveRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_input",
              threadTitle: "Parent thread",
              updatedAt: DateTime.formatIso(remoteOpenTime),
            },
          ],
        );

        // Rename parent at 12:02Z while the side-chat remote question is live.
        yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
        yield* liveRun.relay.drain;
        const renameEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:r22-b2:${resolution}:parent-rename`),
          type: "thread.metadata-updated",
          threadId: THREAD_ID,
          occurredAt: renameTime,
          payload: {
            ...parentPayload,
            title: "Renamed parent",
            updatedAt: renameTime,
          },
        };
        yield* store.apply(renameEvent);
        yield* Queue.offer(domainEvents, renameEvent);
        yield* Effect.yieldNow;
        yield* liveRun.relay.drain;

        // Resolve (answer or expire past 24h) the side-chat remote question.
        yield* TestClock.setTime(DateTime.toEpochMillis(resolvedTime));
        yield* liveRun.relay.drain;
        if (resolution === "answered") {
          const remoteAnsweredEvent: OrchestrationV2DomainEvent = {
            ...remoteOpenEvent,
            id: EventId.make(`event:r22-b2:${resolution}:remote-answered`),
            occurredAt: resolvedTime,
            payload: {
              ...remoteOpenEvent.payload,
              updatedAt: resolvedTime,
              remoteChild: {
                ...remoteOpenEvent.payload.remoteChild!,
                snapshot: {
                  ...remoteOpenEvent.payload.remoteChild!.snapshot!,
                  sequence: 2,
                  observedAt: DateTime.formatIso(resolvedTime),
                  pendingQuestions: 0,
                  requestCount: 0,
                  requests: [],
                },
              },
            },
          };
          yield* store.apply(remoteAnsweredEvent);
          yield* Queue.offer(domainEvents, remoteAnsweredEvent);
          yield* Effect.yieldNow;
          yield* liveRun.relay.drain;
        }

        const runningFinal = liveRun.publications.at(-1)?.state;
        assert.deepEqual(
          {
            phase: runningFinal?.phase,
            threadTitle: runningFinal?.threadTitle,
            updatedAt: runningFinal?.updatedAt,
          },
          {
            phase: "waiting_for_input",
            threadTitle: "Renamed parent",
            // A rename keeps the time this wait was first sent with.
            updatedAt: DateTime.formatIso(sept2Time),
          },
        );

        // Fresh relay on the same SQLite rows emits the same wait, timed from the renamed thread.
        const freshRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* freshRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* freshRun.relay.drain;
        assert.deepEqual(
          freshRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
            updatedAt: p.state?.updatedAt,
          })),
          [
            {
              phase: "waiting_for_input",
              threadTitle: "Renamed parent",
              updatedAt: DateTime.formatIso(renameTime),
            },
          ],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["secret-card", "separate-user-input"] as const)(
    "checks every local wait on the thread (not only the selected pendingRuntimeRequest) so a live %s behind an expired command approval keeps main ahead of a live remote question across rename, remote resolution, and restart",
    (secondLocalWait) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const liveLocalTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const remoteOpenTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
        const remoteAnsweredTime = DateTime.makeUnsafe("2026-09-04T12:03:00.000Z");
        const parentRunId = RunId.make(`run:r22-b3:${secondLocalWait}:parent`);
        const expiredCmdNodeId = NodeId.make(`node:r22-b3:${secondLocalWait}:expired-cmd`);
        const expiredCmdReqId = RuntimeRequestId.make(`req:r22-b3:${secondLocalWait}:expired-cmd`);
        const remoteTaskId = NodeId.make(`subagent:r22-b3:${secondLocalWait}:remote`);
        const remoteEnvId = EnvironmentId.make(`env:r22-b3:${secondLocalWait}`);
        const remoteThreadId = ThreadId.make(`thread:remote-r22-b3:${secondLocalWait}`);
        yield* TestClock.setTime(DateTime.toEpochMillis(remoteOpenTime));

        const parentPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        yield* store.apply({
          id: EventId.make(`event:r22-b3:${secondLocalWait}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: parentPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:r22-b3:${secondLocalWait}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r22-b3:${secondLocalWait}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        // Expired command approval is ordered ahead of user_input and secret cards by selectShellThreadRows.
        yield* store.apply({
          id: EventId.make(`event:r22-b3:${secondLocalWait}:expired-cmd`),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: expiredCmdNodeId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: expiredCmdReqId,
            nodeId: expiredCmdNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: sept2Time,
            resolvedAt: null,
          },
        });
        if (secondLocalWait === "secret-card") {
          const secretItemId = TurnItemId.make(`item:r22-b3:${secondLocalWait}:secret`);
          const secretNodeId = NodeId.make(`node:r22-b3:${secondLocalWait}:secret`);
          yield* store.apply({
            id: EventId.make(`event:r22-b3:${secondLocalWait}:secret-card`),
            type: "turn-item.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: secretNodeId,
            driver,
            providerInstanceId,
            occurredAt: liveLocalTime,
            payload: {
              id: secretItemId,
              threadId: THREAD_ID,
              runId: parentRunId,
              nodeId: secretNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              type: "secret_request",
              status: "waiting",
              title: "Secret needed",
              label: "Secret needed",
              reason: "Provide API token",
              secretStatus: "pending",
              startedAt: liveLocalTime,
              completedAt: null,
              updatedAt: liveLocalTime,
            },
          });
        } else {
          const liveInputNodeId = NodeId.make(`node:r22-b3:${secondLocalWait}:live-input`);
          const liveInputReqId = RuntimeRequestId.make(`req:r22-b3:${secondLocalWait}:live-input`);
          yield* store.apply({
            id: EventId.make(`event:r22-b3:${secondLocalWait}:live-input`),
            type: "runtime-request.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: liveInputNodeId,
            driver,
            providerInstanceId,
            occurredAt: liveLocalTime,
            payload: {
              id: liveInputReqId,
              nodeId: liveInputNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "user_input",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: liveLocalTime,
              resolvedAt: null,
            },
          });
        }
        const remoteOpenEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:r22-b3:${secondLocalWait}:remote-open`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteOpenTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make(`node:r22-b3:${secondLocalWait}:remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Live remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteOpenTime,
            completedAt: null,
            updatedAt: remoteOpenTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteOpenTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make(`req:r22-b3:${secondLocalWait}:remote`),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteOpenTime),
                  },
                ],
              },
            },
          },
        };
        yield* store.apply(remoteOpenEvent);

        const fullEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const fullRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromQueue(fullEvents),
        });
        yield* fullRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* fullRun.relay.drain;
        assert.deepEqual(
          fullRun.publications.map((p) => p.state?.phase),
          ["waiting_for_approval"],
        );

        // Rename parent and answer the remote question: must stay on main's waiting_for_approval,
        // never picking the remote question and never emitting running.
        yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
        yield* fullRun.relay.drain;
        const renameEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:r22-b3:${secondLocalWait}:parent-rename`),
          type: "thread.metadata-updated",
          threadId: THREAD_ID,
          occurredAt: renameTime,
          payload: {
            ...parentPayload,
            title: "Renamed parent",
            updatedAt: renameTime,
          },
        };
        yield* store.apply(renameEvent);
        yield* Queue.offer(fullEvents, renameEvent);
        yield* Effect.yieldNow;
        yield* fullRun.relay.drain;

        yield* TestClock.setTime(DateTime.toEpochMillis(remoteAnsweredTime));
        yield* fullRun.relay.drain;
        const remoteAnsweredEvent: OrchestrationV2DomainEvent = {
          ...remoteOpenEvent,
          id: EventId.make(`event:r22-b3:${secondLocalWait}:remote-answered`),
          occurredAt: remoteAnsweredTime,
          payload: {
            ...remoteOpenEvent.payload,
            updatedAt: remoteAnsweredTime,
            remoteChild: {
              ...remoteOpenEvent.payload.remoteChild!,
              snapshot: {
                ...remoteOpenEvent.payload.remoteChild!.snapshot!,
                sequence: 2,
                observedAt: DateTime.formatIso(remoteAnsweredTime),
                pendingQuestions: 0,
                requestCount: 0,
                requests: [],
              },
            },
          },
        };
        yield* store.apply(remoteAnsweredEvent);
        yield* Queue.offer(fullEvents, remoteAnsweredEvent);
        yield* Effect.yieldNow;
        yield* fullRun.relay.drain;

        assert.deepEqual(
          fullRun.publications.map((p) => ({
            phase: p.state?.phase,
            threadTitle: p.state?.threadTitle,
          })),
          [
            { phase: "waiting_for_approval", threadTitle: "Parent thread" },
            { phase: "waiting_for_approval", threadTitle: "Renamed parent" },
          ],
        );

        const restartRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* restartRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* restartRun.relay.drain;
        assert.deepEqual(
          restartRun.publications.map((p) => p.state?.phase),
          ["waiting_for_approval"],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "rechecks remote expiry after reading side-chat children and right before signing so a remote wait expiring during the read is never sent signed expired",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        // Remote wait created Sept 3 12:01:01Z expires at Sept 4 12:01:01Z (24h TTL).
        const remoteCreatedTime = DateTime.makeUnsafe("2026-09-03T12:01:01.000Z");
        const beforeExpiryTime = DateTime.makeUnsafe("2026-09-04T12:00:59.000Z");
        const afterExpiryTime = DateTime.makeUnsafe("2026-09-04T12:01:02.000Z");
        const parentRunId = RunId.make("run:r22-b4:parent");
        const sideChatId = ThreadId.make("thread:r22-b4:side-chat");
        const sideChatRunId = RunId.make("run:r22-b4:side-chat");
        const remoteTaskId = NodeId.make("subagent:r22-b4:remote");
        const remoteEnvId = EnvironmentId.make("env:r22-b4");
        const remoteThreadId = ThreadId.make("thread:remote-r22-b4");
        yield* TestClock.setTime(DateTime.toEpochMillis(beforeExpiryTime));

        yield* store.apply({
          id: EventId.make("event:r22-b4:parent-create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: remoteCreatedTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: remoteCreatedTime,
            updatedAt: remoteCreatedTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r22-b4:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: remoteCreatedTime,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r22-b4:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: remoteCreatedTime,
            startedAt: remoteCreatedTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r22-b4:side-chat-create"),
          type: "thread.created",
          threadId: sideChatId,
          occurredAt: remoteCreatedTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: sideChatId,
            projectId: PROJECT_ID,
            title: "Side chat",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: null,
              sideChat: true,
            },
            forkedFrom: null,
            createdAt: remoteCreatedTime,
            updatedAt: remoteCreatedTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r22-b4:side-chat-run"),
          type: "run.created",
          threadId: sideChatId,
          runId: sideChatRunId,
          driver,
          providerInstanceId,
          occurredAt: remoteCreatedTime,
          payload: {
            id: sideChatRunId,
            threadId: sideChatId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r22-b4:side-chat"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: remoteCreatedTime,
            startedAt: remoteCreatedTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r22-b4:remote-open"),
          type: "subagent.updated",
          threadId: sideChatId,
          runId: sideChatRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteCreatedTime,
          payload: {
            id: remoteTaskId,
            threadId: sideChatId,
            runId: sideChatRunId,
            parentNodeId: NodeId.make("node:r22-b4:remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Expiring side-chat remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteCreatedTime,
            completedAt: null,
            updatedAt: remoteCreatedTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteCreatedTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make("req:r22-b4:remote"),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteCreatedTime),
                  },
                ],
              },
            },
          },
        });

        // Simulate the clock crossing 12:01:01Z -> 12:01:02Z while reading the side-chat child.
        let advancedOnChildRead = false;
        const run = yield* makeTestRelay({
          getAgentAwarenessSnapshot: (id, snapshotOptions) =>
            Effect.gen(function* () {
              const snapshot = yield* store.getAgentAwarenessSnapshot(id, snapshotOptions);
              if (id === sideChatId && !advancedOnChildRead) {
                advancedOnChildRead = true;
                yield* TestClock.setTime(DateTime.toEpochMillis(afterExpiryTime));
              }
              return snapshot;
            }),
        });
        yield* run.relay.start();
        yield* TestClock.adjust("1 second");
        yield* run.relay.drain;

        assert.isTrue(advancedOnChildRead);
        assert.deepEqual(
          run.publications.map((p) => p.state?.phase),
          ["running"],
        );
        for (const pub of run.publications) {
          if (pub.state === null) continue;
          const payloadB64 = pub.proof.split(".")[1]!;
          const proofPayload = JSON.parse(
            Buffer.from(payloadB64, "base64url").toString("utf8"),
          ) as {
            readonly iat: number;
          };
          if (
            pub.state.phase === "waiting_for_input" ||
            pub.state.phase === "waiting_for_approval"
          ) {
            assert.isFalse(
              isExpiredAgentActivityState(pub.state, proofPayload.iat * 1_000),
              `Expected no remote wait signed already expired (iat=${proofPayload.iat}, updatedAt=${pub.state.updatedAt})`,
            );
          }
        }
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["main-running", "second-live-remote"] as const)(
    "rechecks remote expiry after async signing before transport when a delayed signer crosses the deadline (%s)",
    (fallbackMode) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        // Expiring remote wait created Sept 3 12:01:01Z expires at Sept 4 12:01:01Z (24h TTL).
        const expiringRemoteTime = DateTime.makeUnsafe("2026-09-03T12:01:01.000Z");
        // Second remote wait is still live well past Sept 4 12:01:02Z.
        const liveSecondRemoteTime = DateTime.makeUnsafe("2026-09-04T11:30:00.000Z");
        const beforeExpiryTime = DateTime.makeUnsafe("2026-09-04T12:00:59.000Z");
        const afterExpiryTime = DateTime.makeUnsafe("2026-09-04T12:01:02.000Z");
        const parentRunId = RunId.make(`run:r23-sign:${fallbackMode}:parent`);
        const remoteTaskId1 = NodeId.make(`subagent:r23-sign:${fallbackMode}:remote-1`);
        const remoteTaskId2 = NodeId.make(`subagent:r23-sign:${fallbackMode}:remote-2`);
        const remoteEnvId = EnvironmentId.make(`env:r23-sign:${fallbackMode}`);
        const remoteThreadId1 = ThreadId.make(`thread:remote-r23-sign:${fallbackMode}:1`);
        const remoteThreadId2 = ThreadId.make(`thread:remote-r23-sign:${fallbackMode}:2`);
        yield* TestClock.setTime(DateTime.toEpochMillis(beforeExpiryTime));

        yield* store.apply({
          id: EventId.make(`event:r23-sign:${fallbackMode}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: expiringRemoteTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: expiringRemoteTime,
            updatedAt: expiringRemoteTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r23-sign:${fallbackMode}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: expiringRemoteTime,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r23-sign:${fallbackMode}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: expiringRemoteTime,
            startedAt: expiringRemoteTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r23-sign:${fallbackMode}:remote-1`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId1,
          driver,
          providerInstanceId,
          occurredAt: expiringRemoteTime,
          payload: {
            id: remoteTaskId1,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make(`node:r23-sign:${fallbackMode}:remote-1`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Expiring remote wait",
            title: "Remote worker 1",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: expiringRemoteTime,
            completedAt: null,
            updatedAt: expiringRemoteTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId1,
              label: "Remote peer 1",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(expiringRemoteTime),
                title: "Remote worker 1",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId1,
                    requestId: RuntimeRequestId.make(`req:r23-sign:${fallbackMode}:remote-1`),
                    revision: 1,
                    kind: fallbackMode === "second-live-remote" ? "command" : "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(expiringRemoteTime),
                  },
                ],
              },
            },
          },
        });
        if (fallbackMode === "second-live-remote") {
          yield* store.apply({
            id: EventId.make(`event:r23-sign:${fallbackMode}:remote-2`),
            type: "subagent.updated",
            threadId: THREAD_ID,
            runId: parentRunId,
            nodeId: remoteTaskId2,
            driver,
            providerInstanceId,
            occurredAt: liveSecondRemoteTime,
            payload: {
              id: remoteTaskId2,
              threadId: THREAD_ID,
              runId: parentRunId,
              parentNodeId: NodeId.make(`node:r23-sign:${fallbackMode}:remote-2`),
              origin: "app_owned",
              createdBy: "agent",
              driver,
              providerInstanceId,
              providerThreadId: null,
              childThreadId: null,
              nativeTaskRef: null,
              prompt: "Live second remote question",
              title: "Remote worker 2",
              model: null,
              completionWake: "always",
              completionDelivery: { state: "delivered", observedByRunId: null },
              status: "running",
              result: null,
              startedAt: liveSecondRemoteTime,
              completedAt: null,
              updatedAt: liveSecondRemoteTime,
              remoteChild: {
                environmentId: remoteEnvId,
                threadId: remoteThreadId2,
                label: "Remote peer 2",
                availability: "current",
                snapshot: {
                  sequence: 1,
                  observedAt: DateTime.formatIso(liveSecondRemoteTime),
                  title: "Remote worker 2",
                  workState: "working",
                  pendingChildren: 0,
                  queuedRuns: 0,
                  recoveryWaiting: false,
                  incomplete: false,
                  executionSettled: false,
                  pendingQuestions: 1,
                  requestCount: 1,
                  requests: [
                    {
                      environmentId: remoteEnvId,
                      threadId: remoteThreadId2,
                      requestId: RuntimeRequestId.make(`req:r23-sign:${fallbackMode}:remote-2`),
                      revision: 1,
                      kind: "user_input",
                      responseType: "live",
                      firstObservedAt: DateTime.formatIso(liveSecondRemoteTime),
                    },
                  ],
                },
              },
            },
          });
        }

        // Delay inside the async signer so the clock crosses 12:01:01Z -> 12:01:02Z during sign().
        let delayedOnce = false;
        const run = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          onSign: (payload) =>
            Effect.gen(function* () {
              const state = payload.state as RelayAgentActivityState | null;
              if (
                !delayedOnce &&
                state !== null &&
                state.updatedAt === DateTime.formatIso(expiringRemoteTime)
              ) {
                delayedOnce = true;
                yield* TestClock.setTime(DateTime.toEpochMillis(afterExpiryTime));
              }
            }),
        });
        yield* run.relay.start();
        yield* TestClock.adjust("1 second");
        yield* run.relay.drain;

        assert.isTrue(delayedOnce);
        if (fallbackMode === "main-running") {
          assert.deepEqual(
            run.publications.map((p) => p.state?.phase),
            ["running"],
          );
        } else {
          assert.deepEqual(
            run.publications.map((p) => ({
              phase: p.state?.phase,
              updatedAt: p.state?.updatedAt,
            })),
            [
              {
                phase: "waiting_for_input",
                updatedAt: DateTime.formatIso(liveSecondRemoteTime),
              },
            ],
          );
        }
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "isolates a malformed unselected user_input (missing responseCapability) so main's catch-up batch still publishes waiting_for_approval and conservatively treats it as live over remote waits",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const catchUpTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const parentRunId = RunId.make("run:r23-malformed:parent");
        const cmdNodeId = NodeId.make("node:r23-malformed:cmd");
        const cmdReqId = RuntimeRequestId.make("req:r23-malformed:cmd");
        const badInputNodeId = NodeId.make("node:r23-malformed:bad-input");
        const badInputReqId = RuntimeRequestId.make("req:r23-malformed:bad-input");
        yield* TestClock.setTime(DateTime.toEpochMillis(catchUpTime));

        yield* store.apply({
          id: EventId.make("event:r23-malformed:parent-create"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r23-malformed:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r23-malformed:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r23-malformed:cmd-req"),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: cmdNodeId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: cmdReqId,
            nodeId: cmdNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: sept2Time,
            resolvedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r23-malformed:bad-input-req"),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: badInputNodeId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: badInputReqId,
            nodeId: badInputNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: sept2Time,
            resolvedAt: null,
          },
        });
        yield* sql`
          UPDATE orchestration_v2_projection_runtime_requests
          SET payload_json = json_remove(payload_json, '$.responseCapability')
          WHERE runtime_request_id = ${badInputReqId}
        `;

        // 1. Local-only startup catch-up must match real main 59b2d2480e5 identically.
        const fullRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* fullRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* fullRun.relay.drain;
        assert.deepEqual<unknown>(
          fullRun.publications.map((p) => ({
            url: p.url,
            authorization: p.authorization,
            state: p.state,
          })),
          mainOracle.malformedSecondary,
        );

        // 2. Adding a live remote question while the command approval is expired: the malformed
        // unselected user_input counts conservatively as live, so main's output still wins.
        const remoteTaskId = NodeId.make("subagent:r23-malformed:remote");
        const remoteEnvId = EnvironmentId.make("env:r23-malformed");
        const remoteThreadId = ThreadId.make("thread:remote-r23-malformed");
        yield* store.apply({
          id: EventId.make("event:r23-malformed:remote-open"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: catchUpTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make("node:r23-malformed:remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Live remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: catchUpTime,
            completedAt: null,
            updatedAt: catchUpTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(catchUpTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make("req:r23-malformed:remote"),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(catchUpTime),
                  },
                ],
              },
            },
          },
        });
        const mixedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* mixedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* mixedRun.relay.drain;
        assert.deepEqual(
          mixedRun.publications.map((p) => p.state?.phase),
          ["waiting_for_approval"],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["before-boundary", "across-boundary", "after-boundary"] as const)(
    "never skips local child reads across a parent command 24h TTL boundary with a live remote question and an undated local child task (%s)",
    (clockMode) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const baseClock = yield* Clock.Clock;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        // Parent command approval created Sept 3 12:01:01Z reaches its 24h limit at Sept 4 12:01:01Z.
        const parentCreatedTime = DateTime.makeUnsafe("2026-09-03T12:01:01.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const beforeBoundaryMs = DateTime.toEpochMillis(
          DateTime.makeUnsafe("2026-09-04T12:01:00.000Z"),
        );
        const afterBoundaryMs = DateTime.toEpochMillis(
          DateTime.makeUnsafe("2026-09-04T12:01:02.000Z"),
        );
        const startTimeMs = clockMode === "after-boundary" ? afterBoundaryMs : beforeBoundaryMs;
        const parentRunId = RunId.make(`run:r23-boundary:${clockMode}:parent`);
        const parentReqNodeId = NodeId.make(`node:r23-boundary:${clockMode}:parent-req`);
        const parentReqId = RuntimeRequestId.make(`req:r23-boundary:${clockMode}:parent`);
        const childThreadId = ThreadId.make(`thread:r23-boundary:${clockMode}:child`);
        const childRunId = RunId.make(`run:r23-boundary:${clockMode}:child`);
        const childPtId = ProviderThreadId.make(`pt:r23-boundary:${clockMode}:child`);
        const remoteTaskId = NodeId.make(`subagent:r23-boundary:${clockMode}:remote`);
        const remoteEnvId = EnvironmentId.make(`env:r23-boundary:${clockMode}`);
        const remoteThreadId = ThreadId.make(`thread:remote-r23-boundary:${clockMode}`);
        yield* TestClock.setTime(startTimeMs);

        yield* store.apply({
          id: EventId.make(`event:r23-boundary:${clockMode}:parent-create`),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: parentCreatedTime,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: parentCreatedTime,
            updatedAt: parentCreatedTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r23-boundary:${clockMode}:parent-run`),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: parentCreatedTime,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r23-boundary:${clockMode}:parent`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: parentCreatedTime,
            startedAt: parentCreatedTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r23-boundary:${clockMode}:parent-req`),
          type: "runtime-request.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: parentReqNodeId,
          driver,
          providerInstanceId,
          occurredAt: parentCreatedTime,
          payload: {
            id: parentReqId,
            nodeId: parentReqNodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: { type: "message" },
            createdAt: parentCreatedTime,
            resolvedAt: null,
          },
        });
        // Direct live remote question on the parent.
        yield* store.apply({
          id: EventId.make(`event:r23-boundary:${clockMode}:remote-open`),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make(`node:r23-boundary:${clockMode}:remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Direct live remote question",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make(`req:r23-boundary:${clockMode}:remote`),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });
        // Local subagent with an undated needsUserAction background task (always live).
        yield* store.apply({
          id: EventId.make(`event:r23-boundary:${clockMode}:child-create`),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: parentCreatedTime,
          payload: {
            createdBy: "agent",
            creationSource: "web",
            id: childThreadId,
            projectId: PROJECT_ID,
            title: "Local subagent",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: childPtId,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: parentCreatedTime,
            updatedAt: parentCreatedTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r23-boundary:${clockMode}:child-run`),
          type: "run.created",
          threadId: childThreadId,
          runId: childRunId,
          driver,
          providerInstanceId,
          occurredAt: parentCreatedTime,
          payload: {
            id: childRunId,
            threadId: childThreadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r23-boundary:${clockMode}:child`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "waiting",
            requestedAt: parentCreatedTime,
            startedAt: parentCreatedTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r23-boundary:${clockMode}:child-pt`),
          type: "provider-thread.updated",
          threadId: childThreadId,
          occurredAt: parentCreatedTime,
          payload: {
            id: childPtId,
            appThreadId: childThreadId,
            driver,
            providerInstanceId,
            providerSessionId: null,
            ownerNodeId: null,
            nativeThreadRef: null,
            nativeConversationHeadRef: null,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            status: "active",
            firstRunOrdinal: 1,
            createdAt: parentCreatedTime,
            updatedAt: parentCreatedTime,
          },
        });
        yield* sql`
          UPDATE orchestration_v2_projection_provider_threads
          SET payload_json = json_set(
            payload_json,
            '$.pendingBackgroundTasks',
            json('[{"taskId":"bg-child-undated","kind":"command","summary":"Undated child wait","needsUserAction":true}]')
          )
          WHERE provider_thread_id = ${childPtId}
        `;

        // Controlled clock: in across-boundary mode, after project lookup completes (right before
        // Layer 2 evaluation), the first clock sample returns 12:01:00Z (1s before parent's 24h
        // limit) and every subsequent sample returns 12:01:02Z (1s after parent's 24h limit).
        let projectReadSeen = false;
        let postProjectSamples = 0;
        const currentControlledMs = () => {
          if (clockMode === "across-boundary" && projectReadSeen) {
            postProjectSamples += 1;
            return postProjectSamples === 1 ? beforeBoundaryMs : afterBoundaryMs;
          }
          return startTimeMs;
        };
        const controlledClock: Clock.Clock = {
          ...baseClock,
          currentTimeMillisUnsafe: currentControlledMs,
          currentTimeMillis: Effect.sync(currentControlledMs),
          currentTimeNanosUnsafe: () => BigInt(currentControlledMs()) * 1_000_000n,
          currentTimeNanos: Effect.sync(() => BigInt(currentControlledMs()) * 1_000_000n),
        };

        const run = yield* makeTestRelay({
          clock: controlledClock,
          onProjectRead: () => {
            projectReadSeen = true;
          },
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* run.relay.publishThread(THREAD_ID);

        assert.isTrue(projectReadSeen);
        assert.deepEqual(
          run.publications.map((p) => p.state?.phase),
          ["waiting_for_approval"],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(
    (["runtime-request", "secret_request", "link_request", "background"] as const).flatMap(
      (source) =>
        (["parent", "child"] as const).flatMap((owner) =>
          (
            [
              { rawTimestamp: "0", expectLocalWins: true },
              { rawTimestamp: "2026-02-31T12:00:00Z", expectLocalWins: true },
              { rawTimestamp: "1969-12-31T23:59:59Z", expectLocalWins: true },
              { rawTimestamp: "2026-09-02T12:00:00Z", expectLocalWins: false },
            ] as const
          ).map(({ rawTimestamp, expectLocalWins }) => ({
            label: `${owner} ${source} '${rawTimestamp}'`,
            owner,
            source,
            rawTimestamp,
            expectLocalWins,
          })),
        ),
    ),
  )(
    "applies strict ISO validation to all local durable time sources ($label)",
    ({ owner, source, rawTimestamp, expectLocalWins }) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const nowTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(nowTime));

        const parentRunId = RunId.make("run:r24:parent");
        const parentPtId = ProviderThreadId.make("pt:r24:parent");
        const childThreadId = ThreadId.make("thread:r24:child");
        const childRunId = RunId.make("run:r24:child");
        const childPtId = ProviderThreadId.make("pt:r24:child");

        yield* store.apply({
          id: EventId.make("event:r24:parent-created"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: THREAD_ID,
            projectId: PROJECT_ID,
            title: "Parent thread",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId:
              owner === "parent" && source === "background" ? parentPtId : null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: null,
              relationshipToParent: null,
            },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r24:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r24:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: owner === "parent" && source === "background" ? "waiting" : "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        // For parent runtime-request we test user_input.createdAt (local waiting_for_input vs remote
        // approval); for child runtime-request we test command.createdAt (subagents surface command
        // approvals, not non-userOnly user_input, so local waiting_for_approval vs remote question).
        const localIsApproval = owner === "child" && source === "runtime-request";
        const remoteKind = localIsApproval ? "user_input" : "command";
        const expectedLocalPhase = localIsApproval ? "waiting_for_approval" : "waiting_for_input";
        const remotePhase = localIsApproval ? "waiting_for_input" : "waiting_for_approval";
        const remoteTaskId = NodeId.make("subagent:r24:remote");
        const remoteEnvId = EnvironmentId.make("env:r24-remote");
        const remoteThreadId = ThreadId.make("thread:r24-remote");

        yield* store.apply({
          id: EventId.make("event:r24:remote-open"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make("node:r24:remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Direct live remote wait",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: remoteKind === "user_input" ? 1 : 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make("req:r24-remote"),
                    revision: 1,
                    kind: remoteKind,
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });

        const targetThreadId = owner === "parent" ? THREAD_ID : childThreadId;
        const targetRunId = owner === "parent" ? parentRunId : childRunId;
        const targetPtId = owner === "parent" ? parentPtId : childPtId;

        if (owner === "child") {
          yield* store.apply({
            id: EventId.make("event:r24:child-created"),
            type: "thread.created",
            threadId: childThreadId,
            occurredAt: sept2Time,
            payload: {
              createdBy: "user",
              creationSource: "web",
              id: childThreadId,
              projectId: PROJECT_ID,
              title: "Local child",
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: source === "background" ? childPtId : null,
              lineage: {
                rootThreadId: THREAD_ID,
                parentThreadId: THREAD_ID,
                relationshipToParent: "subagent",
              },
              forkedFrom: null,
              createdAt: sept2Time,
              updatedAt: sept2Time,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
          yield* store.apply({
            id: EventId.make("event:r24:child-run"),
            type: "run.created",
            threadId: childThreadId,
            runId: childRunId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: childRunId,
              threadId: childThreadId,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make("msg:r24:child"),
              rootNodeId: null,
              activeAttemptId: null,
              status: source === "background" ? "waiting" : "running",
              requestedAt: sept2Time,
              startedAt: sept2Time,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
        }

        if (source === "background") {
          // Real provider-thread.updated event path (no manual SQL corruption): verify both
          // early publish on the running relay and a fresh catch-up on the persisted SQLite rows.
          const bgEvent: OrchestrationV2DomainEvent = {
            id: EventId.make("event:r24:pt"),
            type: "provider-thread.updated",
            threadId: targetThreadId,
            runId: targetRunId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: targetPtId,
              appThreadId: targetThreadId,
              providerSessionId: null,
              driver,
              providerInstanceId,
              ownerNodeId: null,
              nativeThreadRef: null,
              nativeConversationHeadRef: null,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              status: "active",
              firstRunOrdinal: 1,
              createdAt: sept2Time,
              updatedAt: sept2Time,
              pendingBackgroundTasks: [
                {
                  taskId: `bg-${owner}`,
                  kind: "command",
                  description: "Needs user action",
                  needsUserAction: true,
                  needsUserActionAt: rawTimestamp,
                },
              ],
            },
          };
          const liveEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
          const livePulls = yield* Queue.unbounded<void>();
          const liveRun = yield* makeTestRelay({
            getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
            domainEvents: Stream.fromEffectRepeat(
              Queue.offer(livePulls, undefined).pipe(Effect.andThen(Queue.take(liveEvents))),
            ),
          });
          yield* liveRun.relay.start();
          yield* Queue.take(livePulls);
          yield* TestClock.adjust("1 second");
          yield* liveRun.relay.drain;
          liveRun.publications.length = 0;

          yield* store.apply(bgEvent);
          yield* Queue.offer(liveEvents, bgEvent);
          yield* Queue.take(livePulls);
          yield* liveRun.relay.drain;

          const livePhases = liveRun.publications.map((p) => p.state?.phase);
          if (expectLocalWins) {
            assert.isFalse(
              livePhases.includes(remotePhase),
              `early publish (${owner} background '${rawTimestamp}') leaked remote ${remotePhase}: ${JSON.stringify(livePhases)}`,
            );
            assert.strictEqual(livePhases.at(-1), expectedLocalPhase);
          } else {
            assert.isFalse(
              livePhases.includes(expectedLocalPhase),
              `early publish (${owner} background expired control) unexpectedly published local ${expectedLocalPhase}: ${JSON.stringify(livePhases)}`,
            );
          }
        } else if (source === "runtime-request") {
          const reqId = RuntimeRequestId.make(`req:r24:${owner}`);
          const reqNodeId = NodeId.make(`node:r24:req:${owner}`);
          yield* store.apply({
            id: EventId.make("event:r24:req"),
            type: "runtime-request.updated",
            threadId: targetThreadId,
            runId: targetRunId,
            nodeId: reqNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: reqId,
              nodeId: reqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: localIsApproval ? "command" : "user_input",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: sept2Time,
              resolvedAt: null,
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_runtime_requests
            SET payload_json = json_set(payload_json, '$.createdAt', ${rawTimestamp})
            WHERE runtime_request_id = ${reqId}
          `;
        } else if (source === "secret_request") {
          const itemId = TurnItemId.make(`item:r24:secret:${owner}`);
          const itemNodeId = NodeId.make(`node:r24:secret:${owner}`);
          yield* store.apply({
            id: EventId.make("event:r24:secret"),
            type: "turn-item.updated",
            threadId: targetThreadId,
            runId: targetRunId,
            nodeId: itemNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: itemId,
              threadId: targetThreadId,
              runId: targetRunId,
              nodeId: itemNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "waiting",
              title: "API key",
              startedAt: sept2Time,
              completedAt: null,
              updatedAt: sept2Time,
              type: "secret_request",
              label: "API key",
              reason: "Need token",
              secretStatus: "pending",
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET payload_json = json_set(payload_json, '$.startedAt', ${rawTimestamp})
            WHERE turn_item_id = ${itemId}
          `;
        } else {
          const itemId = TurnItemId.make(`item:r24:link:${owner}`);
          const itemNodeId = NodeId.make(`node:r24:link:${owner}`);
          yield* store.apply({
            id: EventId.make("event:r24:link"),
            type: "turn-item.updated",
            threadId: targetThreadId,
            runId: targetRunId,
            nodeId: itemNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: itemId,
              threadId: targetThreadId,
              runId: targetRunId,
              nodeId: itemNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "waiting",
              title: "Connect account",
              startedAt: sept2Time,
              completedAt: null,
              updatedAt: sept2Time,
              type: "link_request",
              url: "https://example.com/auth",
              label: "Connect account",
              reason: "Sign in",
              linkStatus: "pending",
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET payload_json = json_set(payload_json, '$.startedAt', ${rawTimestamp})
            WHERE turn_item_id = ${itemId}
          `;
        }

        // Fresh startup catch-up on real SQLite rows.
        const freshRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* freshRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* freshRun.relay.drain;

        const phases = freshRun.publications.map((p) => p.state?.phase);
        if (expectLocalWins) {
          assert.isFalse(
            phases.includes(remotePhase),
            `expected local ${owner} ${source} wait ('${rawTimestamp}') to beat remote ${remotePhase}, got ${JSON.stringify(phases)}`,
          );
          assert.strictEqual(phases.at(-1), expectedLocalPhase);
        } else {
          assert.deepEqual(phases, [remotePhase]);
        }
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(
    (["command", "secret_request", "link_request"] as const).flatMap((waitKind) =>
      (
        [
          { label: "leap-second", rawTimestamp: "2026-09-02T23:59:60Z" },
          { label: "padded-whitespace", rawTimestamp: " 2026-09-02T12:00:00Z " },
          { label: "trailing-newline", rawTimestamp: "2026-09-02T12:00:00Z\n" },
        ] as const
      ).map(({ label, rawTimestamp }) => ({
        caseLabel: `${waitKind} (${label})`,
        waitKind,
        rawTimestamp,
      })),
    ),
  )(
    "treats an unreadable local child row as a veto so real catch-up and parent rename match main ($caseLabel)",
    ({ waitKind, rawTimestamp }) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const catchUpTime = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(catchUpTime));

        const parentRunId = RunId.make("run:r25:parent");
        const childThreadId = ThreadId.make("thread:r25:child");
        const childRunId = RunId.make("run:r25:child");
        const remoteTaskId = NodeId.make("subagent:r25:remote");
        const remoteEnvId = EnvironmentId.make("env:r25-remote");
        const remoteThreadId = ThreadId.make("thread:r25-remote");

        const parentPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: THREAD_ID,
          projectId: PROJECT_ID,
          title: "Parent thread",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: THREAD_ID,
            parentThreadId: null,
            relationshipToParent: null,
          },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        yield* store.apply({
          id: EventId.make("event:r25:parent-created"),
          type: "thread.created",
          threadId: THREAD_ID,
          occurredAt: sept2Time,
          payload: parentPayload,
        });
        yield* store.apply({
          id: EventId.make("event:r25:parent-run"),
          type: "run.created",
          threadId: THREAD_ID,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: THREAD_ID,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r25:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        // Valid live remote wait on the parent at 11:55Z.
        yield* store.apply({
          id: EventId.make("event:r25:remote-open"),
          type: "subagent.updated",
          threadId: THREAD_ID,
          runId: parentRunId,
          nodeId: remoteTaskId,
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: remoteTaskId,
            threadId: THREAD_ID,
            runId: parentRunId,
            parentNodeId: NodeId.make("node:r25:remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Direct live remote wait",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: remoteEnvId,
              threadId: remoteThreadId,
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 1,
                requestCount: 1,
                requests: [
                  {
                    environmentId: remoteEnvId,
                    threadId: remoteThreadId,
                    requestId: RuntimeRequestId.make("req:r25-remote"),
                    revision: 1,
                    kind: "user_input",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });

        // Local subagent child with a selected pending wait whose raw timestamp main's decoder rejects.
        yield* store.apply({
          id: EventId.make("event:r25:child-created"),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: sept2Time,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: childThreadId,
            projectId: PROJECT_ID,
            title: "Local child",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: THREAD_ID,
              parentThreadId: THREAD_ID,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r25:child-run"),
          type: "run.created",
          threadId: childThreadId,
          runId: childRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: childRunId,
            threadId: childThreadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r25:child"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        if (waitKind === "command") {
          const reqId = RuntimeRequestId.make("req:r25:child-cmd");
          const reqNodeId = NodeId.make("node:r25:child-cmd");
          yield* store.apply({
            id: EventId.make("event:r25:child-cmd"),
            type: "runtime-request.updated",
            threadId: childThreadId,
            runId: childRunId,
            nodeId: reqNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: reqId,
              nodeId: reqNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: sept2Time,
              resolvedAt: null,
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_runtime_requests
            SET payload_json = json_set(payload_json, '$.createdAt', ${rawTimestamp})
            WHERE runtime_request_id = ${reqId}
          `;
        } else if (waitKind === "secret_request") {
          const itemId = TurnItemId.make("item:r25:child-secret");
          const itemNodeId = NodeId.make("node:r25:child-secret");
          yield* store.apply({
            id: EventId.make("event:r25:child-secret"),
            type: "turn-item.updated",
            threadId: childThreadId,
            runId: childRunId,
            nodeId: itemNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: itemId,
              threadId: childThreadId,
              runId: childRunId,
              nodeId: itemNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "waiting",
              title: "API key",
              startedAt: sept2Time,
              completedAt: null,
              updatedAt: sept2Time,
              type: "secret_request",
              label: "API key",
              reason: "Need token",
              secretStatus: "pending",
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET payload_json = json_set(payload_json, '$.startedAt', ${rawTimestamp})
            WHERE turn_item_id = ${itemId}
          `;
        } else {
          const itemId = TurnItemId.make("item:r25:child-link");
          const itemNodeId = NodeId.make("node:r25:child-link");
          yield* store.apply({
            id: EventId.make("event:r25:child-link"),
            type: "turn-item.updated",
            threadId: childThreadId,
            runId: childRunId,
            nodeId: itemNodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: itemId,
              threadId: childThreadId,
              runId: childRunId,
              nodeId: itemNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "waiting",
              title: "Connect account",
              startedAt: sept2Time,
              completedAt: null,
              updatedAt: sept2Time,
              type: "link_request",
              url: "https://example.com/auth",
              label: "Connect account",
              reason: "Sign in",
              linkStatus: "pending",
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET payload_json = json_set(payload_json, '$.startedAt', ${rawTimestamp})
            WHERE turn_item_id = ${itemId}
          `;
        }

        // Real catch-up + parent rename at 12:00Z must match main: [] on catch-up, then
        // running@12:00Z on parent rename (never the remote wait at 11:55Z).
        const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const pulls = yield* Queue.unbounded<void>();
        const run = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromEffectRepeat(
            Queue.offer(pulls, undefined).pipe(Effect.andThen(Queue.take(events))),
          ),
        });
        yield* run.relay.start();
        yield* Queue.take(pulls);
        yield* TestClock.adjust("1 second");
        yield* run.relay.drain;
        assert.deepEqual(run.publications, []);

        yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
        const renameEvent: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r25:parent-rename"),
          type: "thread.metadata-updated",
          threadId: THREAD_ID,
          occurredAt: renameTime,
          payload: {
            ...parentPayload,
            title: "Renamed parent",
            updatedAt: renameTime,
          },
        };
        yield* store.apply(renameEvent);
        yield* Queue.offer(events, renameEvent);
        yield* Queue.take(pulls);
        yield* run.relay.drain;

        assert.deepEqual(
          run.publications.map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            threadTitle: p.state?.threadTitle,
          })),
          [
            {
              phase: "running",
              updatedAt: DateTime.formatIso(renameTime),
              threadTitle: "Renamed parent",
            },
          ],
        );

        // Discovery must report the child as present and unreadable with its owner, never drop it.
        const discovery = yield* store.getAgentAwarenessSnapshot(undefined, {
          rootThreadId: THREAD_ID,
        });
        assert.deepEqual(
          discovery.unreadableThreads?.map((entry) => ({
            threadId: entry.threadId,
            parentThreadId: entry.parentThreadId,
            ownerThreadId: entry.ownerThreadId,
          })),
          [{ threadId: childThreadId, parentThreadId: THREAD_ID, ownerThreadId: THREAD_ID }],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "applies unreadable-row veto only to its parentThreadId owner, never to sibling forks sharing a root",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const catchUpTime = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
        const rename1Time = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const rename2Time = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(catchUpTime));

        const rootId = THREAD_ID;
        const rootRunId = RunId.make("run:r27:root");
        const forkAId = ThreadId.make("thread:r27:fork-a");
        const forkARunId = RunId.make("run:r27:fork-a");
        const forkBId = ThreadId.make("thread:r27:fork-b");
        const forkBRunId = RunId.make("run:r27:fork-b");
        const secretItemBId = TurnItemId.make("item:r27:fork-b-secret");
        const secretNodeBId = NodeId.make("node:r27:fork-b-secret");

        const makeListedPayload = (
          id: ThreadId,
          title: string,
          parentThreadId: ThreadId | null,
        ) => ({
          createdBy: "user" as const,
          creationSource: "web" as const,
          id,
          projectId: PROJECT_ID,
          title,
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: rootId,
            parentThreadId,
            relationshipToParent: parentThreadId === null ? null : ("fork" as const),
          },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        });

        const forkAPayload = makeListedPayload(forkAId, "Fork A", rootId);
        yield* store.apply({
          id: EventId.make("event:r27:root-created"),
          type: "thread.created",
          threadId: rootId,
          occurredAt: sept2Time,
          payload: makeListedPayload(rootId, "Root thread", null),
        });
        yield* store.apply({
          id: EventId.make("event:r27:root-run"),
          type: "run.created",
          threadId: rootId,
          runId: rootRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: rootRunId,
            threadId: rootId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r27:root"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: sept2Time,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r27:fork-a-created"),
          type: "thread.created",
          threadId: forkAId,
          occurredAt: sept2Time,
          payload: forkAPayload,
        });
        yield* store.apply({
          id: EventId.make("event:r27:fork-a-run"),
          type: "run.created",
          threadId: forkAId,
          runId: forkARunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: forkARunId,
            threadId: forkAId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r27:fork-a"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        // Fork A has only a live remote command approval at 11:55Z.
        yield* store.apply({
          id: EventId.make("event:r27:fork-a-remote"),
          type: "subagent.updated",
          threadId: forkAId,
          runId: forkARunId,
          nodeId: NodeId.make("subagent:r27:fork-a-remote"),
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: NodeId.make("subagent:r27:fork-a-remote"),
            threadId: forkAId,
            runId: forkARunId,
            parentNodeId: NodeId.make("node:r27:fork-a-remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Fork A remote approval",
            title: "Remote worker A",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: EnvironmentId.make("env:r27-a"),
              threadId: ThreadId.make("thread:r27-remote-a"),
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker A",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: EnvironmentId.make("env:r27-a"),
                    threadId: ThreadId.make("thread:r27-remote-a"),
                    requestId: RuntimeRequestId.make("req:r27-a"),
                    revision: 1,
                    kind: "command",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });

        // Sibling listed fork B (also parentThreadId = root) with a waiting secret card.
        yield* store.apply({
          id: EventId.make("event:r27:fork-b-created"),
          type: "thread.created",
          threadId: forkBId,
          occurredAt: sept2Time,
          payload: makeListedPayload(forkBId, "Fork B", rootId),
        });
        yield* store.apply({
          id: EventId.make("event:r27:fork-b-run"),
          type: "run.created",
          threadId: forkBId,
          runId: forkBRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: forkBRunId,
            threadId: forkBId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r27:fork-b"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r27:fork-b-secret"),
          type: "turn-item.updated",
          threadId: forkBId,
          runId: forkBRunId,
          nodeId: secretNodeBId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: secretItemBId,
            threadId: forkBId,
            runId: forkBRunId,
            nodeId: secretNodeBId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "waiting",
            title: "API key",
            startedAt: sept2Time,
            completedAt: null,
            updatedAt: sept2Time,
            type: "secret_request",
            label: "API key",
            reason: "Need token",
            secretStatus: "pending",
          },
        });

        // 1. Corrupt B's secret card startedAt to a leap second. Cold catch-up + rename of A must
        // keep A's live remote waiting_for_approval@11:55Z (never suppressed by sibling B).
        yield* sql`
          UPDATE orchestration_v2_projection_turn_items
          SET payload_json = json_set(payload_json, '$.startedAt', '2026-09-02T23:59:60Z')
          WHERE turn_item_id = ${secretItemBId}
        `;

        const coldEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const coldPulls = yield* Queue.unbounded<void>();
        const coldRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromEffectRepeat(
            Queue.offer(coldPulls, undefined).pipe(Effect.andThen(Queue.take(coldEvents))),
          ),
        });
        yield* coldRun.relay.start();
        yield* Queue.take(coldPulls);
        yield* TestClock.adjust("1 second");
        yield* coldRun.relay.drain;
        // On real main, catch-up fails on B's leap-second secret card -> [] before the rename.
        assert.deepEqual(coldRun.publications, []);

        yield* TestClock.setTime(DateTime.toEpochMillis(rename1Time));
        const renameA1: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r27:fork-a-rename-1"),
          type: "thread.metadata-updated",
          threadId: forkAId,
          occurredAt: rename1Time,
          payload: { ...forkAPayload, title: "Fork A renamed", updatedAt: rename1Time },
        };
        yield* store.apply(renameA1);
        yield* Queue.offer(coldEvents, renameA1);
        yield* Queue.take(coldPulls);
        yield* coldRun.relay.drain;
        assert.deepEqual(
          coldRun.publications
            .filter((p) => p.state?.threadId === forkAId)
            .map((p) => ({
              phase: p.state?.phase,
              updatedAt: p.state?.updatedAt,
              threadTitle: p.state?.threadTitle,
            })),
          [
            {
              phase: "waiting_for_approval",
              updatedAt: DateTime.formatIso(remoteLiveTime),
              threadTitle: "Fork A renamed",
            },
          ],
        );

        // 2. Corrupt-then-repair of B on a running relay must never flip A back and forth.
        yield* sql`
          UPDATE orchestration_v2_projection_turn_items
          SET payload_json = json_set(payload_json, '$.startedAt', ${DateTime.formatIso(sept2Time)})
          WHERE turn_item_id = ${secretItemBId}
        `;
        yield* TestClock.setTime(DateTime.toEpochMillis(catchUpTime));
        const runningEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const runningPulls = yield* Queue.unbounded<void>();
        const runningRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromEffectRepeat(
            Queue.offer(runningPulls, undefined).pipe(Effect.andThen(Queue.take(runningEvents))),
          ),
        });
        yield* runningRun.relay.start();
        yield* Queue.take(runningPulls);
        yield* TestClock.adjust("1 second");
        yield* runningRun.relay.drain;
        assert.deepEqual(
          runningRun.publications
            .filter((p) => p.state?.threadId === forkAId)
            .map((p) => ({ phase: p.state?.phase, updatedAt: p.state?.updatedAt })),
          [{ phase: "waiting_for_approval", updatedAt: DateTime.formatIso(remoteLiveTime) }],
        );

        // Corrupt B, rename A -> A stays waiting_for_approval@11:55Z.
        yield* sql`
          UPDATE orchestration_v2_projection_turn_items
          SET payload_json = json_set(payload_json, '$.startedAt', '2026-09-02T23:59:60Z')
          WHERE turn_item_id = ${secretItemBId}
        `;
        yield* TestClock.setTime(DateTime.toEpochMillis(rename1Time));
        const renameA2: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r27:fork-a-rename-2"),
          type: "thread.metadata-updated",
          threadId: forkAId,
          occurredAt: rename1Time,
          payload: { ...forkAPayload, title: "Fork A while B corrupt", updatedAt: rename1Time },
        };
        yield* store.apply(renameA2);
        yield* Queue.offer(runningEvents, renameA2);
        yield* Queue.take(runningPulls);
        yield* runningRun.relay.drain;

        // Repair B, rename A again -> A stays waiting_for_approval@11:55Z (never flipped to running).
        yield* sql`
          UPDATE orchestration_v2_projection_turn_items
          SET payload_json = json_set(payload_json, '$.startedAt', ${DateTime.formatIso(sept2Time)})
          WHERE turn_item_id = ${secretItemBId}
        `;
        yield* TestClock.setTime(DateTime.toEpochMillis(rename2Time));
        const renameA3: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r27:fork-a-rename-3"),
          type: "thread.metadata-updated",
          threadId: forkAId,
          occurredAt: rename2Time,
          payload: { ...forkAPayload, title: "Fork A after B repaired", updatedAt: rename2Time },
        };
        yield* store.apply(renameA3);
        yield* Queue.offer(runningEvents, renameA3);
        yield* Queue.take(runningPulls);
        yield* runningRun.relay.drain;

        assert.deepEqual(
          runningRun.publications
            .filter((p) => p.state?.threadId === forkAId)
            .map((p) => ({
              phase: p.state?.phase,
              updatedAt: p.state?.updatedAt,
              threadTitle: p.state?.threadTitle,
            })),
          [
            {
              phase: "waiting_for_approval",
              updatedAt: DateTime.formatIso(remoteLiveTime),
              threadTitle: "Fork A renamed",
            },
            {
              phase: "waiting_for_approval",
              updatedAt: DateTime.formatIso(remoteLiveTime),
              threadTitle: "Fork A while B corrupt",
            },
            {
              phase: "waiting_for_approval",
              updatedAt: DateTime.formatIso(remoteLiveTime),
              threadTitle: "Fork A after B repaired",
            },
          ],
        );

        // 3. Control: when the unreadable secret card really is A's child subagent, A IS vetoed
        // to main's running@12:01Z, while sibling B's own remote wait is unaffected.
        const childAId = ThreadId.make("thread:r27:child-of-a");
        const childARunId = RunId.make("run:r27:child-of-a");
        const secretItemAId = TurnItemId.make("item:r27:child-a-secret");
        const secretNodeAId = NodeId.make("node:r27:child-a-secret");
        yield* store.apply({
          id: EventId.make("event:r27:child-a-created"),
          type: "thread.created",
          threadId: childAId,
          occurredAt: sept2Time,
          payload: {
            createdBy: "agent",
            creationSource: "mcp",
            id: childAId,
            projectId: PROJECT_ID,
            title: "Child of A",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: rootId,
              parentThreadId: forkAId,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r27:child-a-run"),
          type: "run.created",
          threadId: childAId,
          runId: childARunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: childARunId,
            threadId: childAId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r27:child-a"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r27:child-a-secret"),
          type: "turn-item.updated",
          threadId: childAId,
          runId: childARunId,
          nodeId: secretNodeAId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: secretItemAId,
            threadId: childAId,
            runId: childARunId,
            nodeId: secretNodeAId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "waiting",
            title: "Child secret",
            startedAt: sept2Time,
            completedAt: null,
            updatedAt: sept2Time,
            type: "secret_request",
            label: "Child secret",
            reason: "Need child token",
            secretStatus: "pending",
          },
        });
        yield* sql`
          UPDATE orchestration_v2_projection_turn_items
          SET payload_json = json_set(payload_json, '$.startedAt', '2026-09-02T23:59:60Z')
          WHERE turn_item_id = ${secretItemAId}
        `;

        const controlEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const controlPulls = yield* Queue.unbounded<void>();
        const controlRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromEffectRepeat(
            Queue.offer(controlPulls, undefined).pipe(Effect.andThen(Queue.take(controlEvents))),
          ),
        });
        yield* controlRun.relay.start();
        yield* Queue.take(controlPulls);
        yield* TestClock.adjust("1 second");
        yield* controlRun.relay.drain;
        assert.deepEqual(controlRun.publications, []);

        const renameA4: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r27:fork-a-rename-4"),
          type: "thread.metadata-updated",
          threadId: forkAId,
          occurredAt: rename2Time,
          payload: { ...forkAPayload, title: "Fork A with corrupt child", updatedAt: rename2Time },
        };
        yield* store.apply(renameA4);
        yield* Queue.offer(controlEvents, renameA4);
        yield* Queue.take(controlPulls);
        yield* controlRun.relay.drain;
        assert.deepEqual(
          controlRun.publications
            .filter((p) => p.state?.threadId === forkAId)
            .map((p) => ({
              phase: p.state?.phase,
              updatedAt: p.state?.updatedAt,
              threadTitle: p.state?.threadTitle,
            })),
          [
            {
              phase: "running",
              updatedAt: DateTime.formatIso(rename2Time),
              threadTitle: "Fork A with corrupt child",
            },
          ],
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["archived-intermediary", "corrupt-intermediary"] as const)(
    "walks owner chain through archived and unreadable intermediaries without schema-decoding intermediates (%s)",
    (scenario) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "test-model" };
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const localLiveTime = DateTime.makeUnsafe("2026-09-04T11:58:00.000Z");
        const catchUpTime = DateTime.makeUnsafe("2026-09-04T11:59:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(catchUpTime));

        const threadAId = THREAD_ID;
        const threadARunId = RunId.make(`run:r28:${scenario}:a`);
        const sideChatPId = ThreadId.make(`thread:r28:${scenario}:p`);
        const sideChatPRunId = RunId.make(`run:r28:${scenario}:p`);
        const subagentCId = ThreadId.make(`thread:r28:${scenario}:c`);
        const subagentCRunId = RunId.make(`run:r28:${scenario}:c`);
        const secretItemCId = TurnItemId.make(`item:r28:${scenario}:c-secret`);
        const secretNodeCId = NodeId.make(`node:r28:${scenario}:c-secret`);
        const cmdReqCId = RuntimeRequestId.make(`req:r28:${scenario}:c-cmd`);
        const cmdNodeCId = NodeId.make(`node:r28:${scenario}:c-cmd`);

        const threadAPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: threadAId,
          projectId: PROJECT_ID,
          title: "Thread A",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: threadAId,
            parentThreadId: null,
            relationshipToParent: null,
          },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        yield* store.apply({
          id: EventId.make(`event:r28:${scenario}:a-created`),
          type: "thread.created",
          threadId: threadAId,
          occurredAt: sept2Time,
          payload: threadAPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:r28:${scenario}:a-run`),
          type: "run.created",
          threadId: threadAId,
          runId: threadARunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: threadARunId,
            threadId: threadAId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r28:${scenario}:a`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        // Thread A has a live remote wait at 11:55Z: opposite phase from C's repaired wait so
        // remote takeover vs main's rolled-up local wait is unmistakable.
        const remoteKind = scenario === "archived-intermediary" ? "command" : "user_input";
        yield* store.apply({
          id: EventId.make(`event:r28:${scenario}:a-remote`),
          type: "subagent.updated",
          threadId: threadAId,
          runId: threadARunId,
          nodeId: NodeId.make(`subagent:r28:${scenario}:a-remote`),
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: NodeId.make(`subagent:r28:${scenario}:a-remote`),
            threadId: threadAId,
            runId: threadARunId,
            parentNodeId: NodeId.make(`node:r28:${scenario}:a-remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Thread A remote wait",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: EnvironmentId.make(`env:r28:${scenario}`),
              threadId: ThreadId.make(`thread:r28:${scenario}:remote`),
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: remoteKind === "user_input" ? 1 : 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: EnvironmentId.make(`env:r28:${scenario}`),
                    threadId: ThreadId.make(`thread:r28:${scenario}:remote`),
                    requestId: RuntimeRequestId.make(`req:r28:${scenario}:remote`),
                    revision: 1,
                    kind: remoteKind,
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });

        // Side chat P under A: archived in scenario 1; active & completed with leap-second
        // createdAt in scenario 2.
        yield* store.apply({
          id: EventId.make(`event:r28:${scenario}:p-created`),
          type: "thread.created",
          threadId: sideChatPId,
          occurredAt: sept2Time,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: sideChatPId,
            projectId: PROJECT_ID,
            title: "Side chat P",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: threadAId,
              parentThreadId: threadAId,
              relationshipToParent: null,
              sideChat: true,
            },
            forkedFrom: null,
            createdAt: sept2Time,
            updatedAt: sept2Time,
            archivedAt: scenario === "archived-intermediary" ? sept2Time : null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r28:${scenario}:p-run`),
          type: "run.created",
          threadId: sideChatPId,
          runId: sideChatPRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: sideChatPRunId,
            threadId: sideChatPId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r28:${scenario}:p`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: sept2Time,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        // Active subagent C under side chat P.
        yield* store.apply({
          id: EventId.make(`event:r28:${scenario}:c-created`),
          type: "thread.created",
          threadId: subagentCId,
          occurredAt: localLiveTime,
          payload: {
            createdBy: "agent",
            creationSource: "mcp",
            id: subagentCId,
            projectId: PROJECT_ID,
            title: "Subagent C",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: threadAId,
              parentThreadId: sideChatPId,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: localLiveTime,
            updatedAt: localLiveTime,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r28:${scenario}:c-run`),
          type: "run.created",
          threadId: subagentCId,
          runId: subagentCRunId,
          driver,
          providerInstanceId,
          occurredAt: localLiveTime,
          payload: {
            id: subagentCRunId,
            threadId: subagentCId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r28:${scenario}:c`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: localLiveTime,
            startedAt: localLiveTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        if (scenario === "archived-intermediary") {
          yield* store.apply({
            id: EventId.make(`event:r28:${scenario}:c-secret`),
            type: "turn-item.updated",
            threadId: subagentCId,
            runId: subagentCRunId,
            nodeId: secretNodeCId,
            driver,
            providerInstanceId,
            occurredAt: localLiveTime,
            payload: {
              id: secretItemCId,
              threadId: subagentCId,
              runId: subagentCRunId,
              nodeId: secretNodeCId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "waiting",
              title: "Subagent secret",
              startedAt: localLiveTime,
              completedAt: null,
              updatedAt: localLiveTime,
              type: "secret_request",
              label: "Subagent secret",
              reason: "Need token",
              secretStatus: "pending",
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET payload_json = json_set(payload_json, '$.startedAt', '2026-09-02T23:59:60Z')
            WHERE turn_item_id = ${secretItemCId}
          `;
        } else {
          yield* store.apply({
            id: EventId.make(`event:r28:${scenario}:c-cmd`),
            type: "runtime-request.updated",
            threadId: subagentCId,
            runId: subagentCRunId,
            nodeId: cmdNodeCId,
            driver,
            providerInstanceId,
            occurredAt: localLiveTime,
            payload: {
              id: cmdReqCId,
              nodeId: cmdNodeCId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: localLiveTime,
              resolvedAt: null,
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(payload_json, '$.createdAt', '2026-09-02T23:59:60Z')
            WHERE thread_id = ${sideChatPId}
          `;
        }

        // 1. Broken state: A's rename at 12:01Z must publish main's running@12:01Z (never A's
        // remote wait at 11:55Z), because C rolls up to A through P.
        const brokenEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const brokenPulls = yield* Queue.unbounded<void>();
        const brokenRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromEffectRepeat(
            Queue.offer(brokenPulls, undefined).pipe(Effect.andThen(Queue.take(brokenEvents))),
          ),
        });
        yield* brokenRun.relay.start();
        yield* Queue.take(brokenPulls);
        yield* TestClock.adjust("1 second");
        yield* brokenRun.relay.drain;

        yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
        const renameA: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:r28:${scenario}:a-rename`),
          type: "thread.metadata-updated",
          threadId: threadAId,
          occurredAt: renameTime,
          payload: { ...threadAPayload, title: "Thread A renamed", updatedAt: renameTime },
        };
        yield* store.apply(renameA);
        yield* Queue.offer(brokenEvents, renameA);
        yield* Queue.take(brokenPulls);
        yield* brokenRun.relay.drain;

        const brokenFinal = brokenRun.publications
          .filter((p) => p.state?.threadId === threadAId)
          .at(-1);
        assert.deepEqual(
          {
            phase: brokenFinal?.state?.phase,
            updatedAt: brokenFinal?.state?.updatedAt,
            threadTitle: brokenFinal?.state?.threadTitle,
          },
          {
            phase: "running",
            updatedAt: DateTime.formatIso(renameTime),
            threadTitle: "Thread A renamed",
          },
        );
        assert.isFalse(
          brokenRun.publications.some(
            (p) =>
              p.state?.phase === "waiting_for_approval" || p.state?.phase === "waiting_for_input",
          ),
          `expected no remote wait publication on ${scenario}, got ${JSON.stringify(
            brokenRun.publications.map((p) => ({
              phase: p.state?.phase,
              updatedAt: p.state?.updatedAt,
            })),
          )}`,
        );

        // 2. Repaired control: fix the leap-second timestamp -> main reaches C through P (even
        // while P remains archived in scenario 1) and publishes C's local wait, not A's remote wait.
        if (scenario === "archived-intermediary") {
          yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET payload_json = json_set(payload_json, '$.startedAt', ${DateTime.formatIso(localLiveTime)})
            WHERE turn_item_id = ${secretItemCId}
          `;
        } else {
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(payload_json, '$.createdAt', ${DateTime.formatIso(sept2Time)})
            WHERE thread_id = ${sideChatPId}
          `;
        }
        const repairedRun = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* repairedRun.relay.start();
        yield* TestClock.adjust("1 second");
        yield* repairedRun.relay.drain;

        const expectedLocalPhase =
          scenario === "archived-intermediary" ? "waiting_for_input" : "waiting_for_approval";
        const remotePhase =
          scenario === "archived-intermediary" ? "waiting_for_approval" : "waiting_for_input";
        const repairedPhases = repairedRun.publications
          .filter((p) => p.state?.threadId === threadAId)
          .map((p) => p.state?.phase);
        assert.isFalse(
          repairedPhases.includes(remotePhase),
          `repaired ${scenario} leaked remote ${remotePhase}: ${JSON.stringify(repairedPhases)}`,
        );
        assert.strictEqual(repairedPhases.at(-1), expectedLocalPhase);
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each([
    "archived-unreadable-padded",
    "archived-readable-padded",
    "corrupt-intermediary-padded",
  ] as const)(
    "decodes lineage link fields with ThreadId schema trimming and stops on invalid link fields (%s)",
    (scenario) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const localLiveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(localLiveTime));

        const threadAId = THREAD_ID;
        const sideChatPId = ThreadId.make(`thread-r29-${scenario}-p`);
        const subagentCId = ThreadId.make(`thread-r29-${scenario}-c`);
        const runAId = RunId.make(`run:r29:${scenario}:a`);
        const runPId = RunId.make(`run:r29:${scenario}:p`);
        const runCId = RunId.make(`run:r29:${scenario}:c`);
        const nodeAId = NodeId.make(`node:r29:${scenario}:a`);
        const nodeCId = NodeId.make(`node:r29:${scenario}:c`);
        const secretItemCId = TurnItemId.make(`item:r29:${scenario}:c-secret`);
        const cmdReqCId = RuntimeRequestId.make(`req:r29:${scenario}:c-cmd`);
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "gpt-5.4" };

        const threadAPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: threadAId,
          projectId: PROJECT_ID,
          title: "Thread A",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: threadAId,
            parentThreadId: null,
            relationshipToParent: null,
          },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        const sideChatPPayload = {
          ...threadAPayload,
          id: sideChatPId,
          title: "Side chat P",
          lineage: {
            parentThreadId: threadAId,
            relationshipToParent: null,
            rootThreadId: threadAId,
            sideChat: true,
          },
        };
        const subagentCPayload = {
          ...threadAPayload,
          id: subagentCId,
          title: "Subagent C",
          lineage: {
            parentThreadId: sideChatPId,
            relationshipToParent: "subagent" as const,
            rootThreadId: threadAId,
          },
        };

        yield* store.apply({
          id: EventId.make(`event:r29:${scenario}:a-created`),
          type: "thread.created",
          threadId: threadAId,
          occurredAt: sept2Time,
          payload: threadAPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:r29:${scenario}:a-run`),
          type: "run.created",
          threadId: threadAId,
          runId: runAId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: runAId,
            threadId: threadAId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r29:${scenario}:a`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        const remoteKind =
          scenario === "corrupt-intermediary-padded"
            ? ("user_input" as const)
            : ("command" as const);
        yield* store.apply({
          id: EventId.make(`event:r29:${scenario}:a-remote`),
          type: "subagent.updated",
          threadId: threadAId,
          runId: runAId,
          nodeId: NodeId.make(`subagent:r29:${scenario}:a-remote`),
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: NodeId.make(`subagent:r29:${scenario}:a-remote`),
            threadId: threadAId,
            runId: runAId,
            parentNodeId: NodeId.make(`node:r29:${scenario}:a-remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Thread A remote wait",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: EnvironmentId.make(`env:r29:${scenario}`),
              threadId: ThreadId.make(`thread:r29:${scenario}:remote`),
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: remoteKind === "user_input" ? 1 : 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: EnvironmentId.make(`env:r29:${scenario}`),
                    threadId: ThreadId.make(`thread:r29:${scenario}:remote`),
                    requestId: RuntimeRequestId.make(`req:r29:${scenario}:remote`),
                    revision: 1,
                    kind: remoteKind,
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });

        yield* store.apply({
          id: EventId.make(`event:r29:${scenario}:p-created`),
          type: "thread.created",
          threadId: sideChatPId,
          occurredAt: sept2Time,
          payload: sideChatPPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:r29:${scenario}:p-run`),
          type: "run.created",
          threadId: sideChatPId,
          runId: runPId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: runPId,
            threadId: sideChatPId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r29:${scenario}:p`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: sept2Time,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        if (scenario !== "corrupt-intermediary-padded") {
          yield* store.apply({
            id: EventId.make(`event:r29:${scenario}:p-archived`),
            type: "thread.metadata-updated",
            threadId: sideChatPId,
            occurredAt: sept2Time,
            payload: { ...sideChatPPayload, archivedAt: sept2Time, updatedAt: sept2Time },
          });
        }

        yield* store.apply({
          id: EventId.make(`event:r29:${scenario}:c-created`),
          type: "thread.created",
          threadId: subagentCId,
          occurredAt: sept2Time,
          payload: subagentCPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:r29:${scenario}:c-run`),
          type: "run.created",
          threadId: subagentCId,
          runId: runCId,
          driver,
          providerInstanceId,
          occurredAt: localLiveTime,
          payload: {
            id: runCId,
            threadId: subagentCId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r29:${scenario}:c`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: localLiveTime,
            startedAt: localLiveTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        if (scenario === "corrupt-intermediary-padded") {
          yield* store.apply({
            id: EventId.make(`event:r29:${scenario}:c-cmd`),
            type: "runtime-request.updated",
            threadId: subagentCId,
            runId: runCId,
            nodeId: nodeCId,
            driver,
            providerInstanceId,
            occurredAt: localLiveTime,
            payload: {
              id: cmdReqCId,
              nodeId: nodeCId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: localLiveTime,
              resolvedAt: null,
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(
              payload_json,
              '$.lineage.parentThreadId',
              ${` ${threadAId} `},
              '$.createdAt',
              '2026-09-02T23:59:60Z'
            )
            WHERE thread_id = ${sideChatPId}
          `;
        } else {
          yield* store.apply({
            id: EventId.make(`event:r29:${scenario}:c-secret`),
            type: "turn-item.updated",
            threadId: subagentCId,
            runId: runCId,
            nodeId: nodeAId,
            driver,
            providerInstanceId,
            occurredAt: localLiveTime,
            payload: {
              id: secretItemCId,
              threadId: subagentCId,
              runId: runCId,
              nodeId: nodeAId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "waiting",
              title: "Subagent secret",
              startedAt: localLiveTime,
              completedAt: null,
              updatedAt: localLiveTime,
              type: "secret_request",
              label: "Subagent secret",
              reason: "Need token",
              secretStatus: "pending",
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(
              payload_json,
              '$.lineage.parentThreadId',
              ${` ${threadAId} `}
            )
            WHERE thread_id = ${sideChatPId}
          `;
          if (scenario === "archived-unreadable-padded") {
            yield* sql`
              UPDATE orchestration_v2_projection_turn_items
              SET payload_json = json_set(payload_json, '$.startedAt', '2026-09-02T23:59:60Z')
              WHERE turn_item_id = ${secretItemCId}
            `;
          }
        }

        // 1. Running relay: cold start + rename A at 12:01Z must match main (never publish A's
        // remote wait).
        const runningEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const runningPulls = yield* Queue.unbounded<void>();
        const runningRelay = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromEffectRepeat(
            Queue.offer(runningPulls, undefined).pipe(Effect.andThen(Queue.take(runningEvents))),
          ),
        });
        yield* runningRelay.relay.start();
        yield* Queue.take(runningPulls);
        yield* TestClock.adjust("1 second");
        yield* runningRelay.relay.drain;

        const remotePhase =
          scenario === "corrupt-intermediary-padded" ? "waiting_for_input" : "waiting_for_approval";
        const initialPhases = runningRelay.publications
          .filter((p) => p.state?.threadId === threadAId)
          .map((p) => p.state?.phase);
        assert.isFalse(
          initialPhases.includes(remotePhase),
          `initial running relay on ${scenario} leaked remote ${remotePhase}: ${JSON.stringify(initialPhases)}`,
        );
        if (scenario === "archived-readable-padded") {
          assert.deepEqual(initialPhases, ["running", "waiting_for_input"]);
        }

        yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
        const renameA: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:r29:${scenario}:a-rename`),
          type: "thread.metadata-updated",
          threadId: threadAId,
          occurredAt: renameTime,
          payload: { ...threadAPayload, title: "Thread A renamed", updatedAt: renameTime },
        };
        yield* store.apply(renameA);
        yield* Queue.offer(runningEvents, renameA);
        yield* Queue.take(runningPulls);
        yield* runningRelay.relay.drain;

        const runningPhases = runningRelay.publications
          .filter((p) => p.state?.threadId === threadAId)
          .map((p) => p.state?.phase);
        assert.isFalse(
          runningPhases.includes(remotePhase),
          `running relay after rename on ${scenario} leaked remote ${remotePhase}: ${JSON.stringify(runningPhases)}`,
        );
        const runningFinal = runningRelay.publications
          .filter((p) => p.state?.threadId === threadAId)
          .at(-1);
        if (scenario === "archived-readable-padded") {
          assert.strictEqual(runningFinal?.state?.phase, "waiting_for_input");
          assert.strictEqual(runningFinal?.state?.threadTitle, "Thread A renamed");
        } else {
          assert.deepEqual(
            {
              phase: runningFinal?.state?.phase,
              updatedAt: runningFinal?.state?.updatedAt,
              threadTitle: runningFinal?.state?.threadTitle,
            },
            {
              phase: "running",
              updatedAt: DateTime.formatIso(renameTime),
              threadTitle: "Thread A renamed",
            },
          );
        }

        // 2. Fresh relay (restart): must emit the exact same main sequence without leaking the
        // remote wait.
        const freshRelay = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* freshRelay.relay.start();
        yield* TestClock.adjust("1 second");
        yield* freshRelay.relay.drain;

        const freshPhases = freshRelay.publications
          .filter((p) => p.state?.threadId === threadAId)
          .map((p) => p.state?.phase);
        assert.isFalse(
          freshPhases.includes(remotePhase),
          `fresh relay on ${scenario} leaked remote ${remotePhase}: ${JSON.stringify(freshPhases)}`,
        );
        if (scenario === "archived-readable-padded") {
          assert.deepEqual(freshPhases, ["running", "waiting_for_input"]);
        } else if (scenario === "archived-unreadable-padded") {
          // On main, C's corrupt secret card aborts the catch-up batch so startup publishes nothing;
          // a subsequent thread publish on A still resolves C through archived padded P and emits
          // main's running@12:01Z without leaking A's remote wait.
          assert.deepEqual(freshPhases, []);
          yield* freshRelay.relay.publishThread(threadAId);
          const freshFinal = freshRelay.publications
            .filter((p) => p.state?.threadId === threadAId)
            .at(-1);
          assert.deepEqual(
            {
              phase: freshFinal?.state?.phase,
              updatedAt: freshFinal?.state?.updatedAt,
              threadTitle: freshFinal?.state?.threadTitle,
            },
            {
              phase: "running",
              updatedAt: DateTime.formatIso(renameTime),
              threadTitle: "Thread A renamed",
            },
          );
        } else {
          const freshFinal = freshRelay.publications
            .filter((p) => p.state?.threadId === threadAId)
            .at(-1);
          assert.deepEqual(
            {
              phase: freshFinal?.state?.phase,
              updatedAt: freshFinal?.state?.updatedAt,
              threadTitle: freshFinal?.state?.threadTitle,
            },
            {
              phase: "running",
              updatedAt: DateTime.formatIso(renameTime),
              threadTitle: "Thread A renamed",
            },
          );
        }

        // 3. Invalid blank link field stops at the last thread reached (P), never walks to A.
        yield* sql`
          UPDATE orchestration_v2_projection_threads
          SET payload_json = json_set(payload_json, '$.lineage.parentThreadId', '   ')
          WHERE thread_id = ${sideChatPId}
        `;
        const invalidLinkDiscovery = yield* store.getAgentAwarenessSnapshot(undefined, {
          rootThreadId: threadAId,
        });
        if (scenario === "archived-unreadable-padded") {
          const unreadableC = invalidLinkDiscovery.unreadableThreads?.find(
            (entry) => entry.threadId === subagentCId,
          );
          assert.strictEqual(unreadableC?.ownerThreadId, sideChatPId);
        } else {
          const readableC = invalidLinkDiscovery.threads.find((entry) => entry.id === subagentCId);
          assert.strictEqual(readableC?.ownerThreadId, sideChatPId);
        }
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "resolves awareness owners linearly on a 400-hop direct child publication and root discovery",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const t0 = DateTime.makeUnsafe("2026-09-04T11:00:00.000Z");
        const now = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(now));

        const depth = 400;
        const rootId = THREAD_ID;
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "gpt-5.4" };

        const baseThread = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          projectId: PROJECT_ID,
          providerInstanceId,
          modelSelection,
          interactionMode: "default" as const,
          runtimeMode: "full-access" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          forkedFrom: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          archivedAt: null,
          deletedAt: null,
          createdAt: t0,
          updatedAt: t0,
        };

        yield* sql.withTransaction(
          Effect.gen(function* () {
            yield* store.apply({
              id: EventId.make("event:r29-400:root-created"),
              type: "thread.created",
              threadId: rootId,
              occurredAt: t0,
              payload: {
                ...baseThread,
                id: rootId,
                title: "Deep Root",
                lineage: {
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: rootId,
                },
              },
            });
            yield* store.apply({
              id: EventId.make("event:r29-400:root-run"),
              type: "run.created",
              threadId: rootId,
              runId: RunId.make("run:r29-400:root"),
              driver,
              providerInstanceId,
              occurredAt: t0,
              payload: {
                id: RunId.make("run:r29-400:root"),
                threadId: rootId,
                ordinal: 1,
                providerInstanceId,
                modelSelection,
                providerThreadId: null,
                userMessageId: MessageId.make("msg:r29-400:root"),
                rootNodeId: null,
                activeAttemptId: null,
                status: "running",
                requestedAt: t0,
                startedAt: t0,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              },
            });

            let parentId = rootId;
            for (let hop = 1; hop <= depth; hop += 1) {
              const hopId = ThreadId.make(`thread-r29-400-hop-${hop}`);
              const hopRunId = RunId.make(`run:r29-400:hop-${hop}`);
              const isLeaf = hop === depth;
              yield* store.apply({
                id: EventId.make(`event:r29-400:hop-${hop}-created`),
                type: "thread.created",
                threadId: hopId,
                occurredAt: t0,
                payload: {
                  ...baseThread,
                  id: hopId,
                  title: `Hop ${hop}`,
                  lineage: {
                    parentThreadId: parentId,
                    relationshipToParent: "subagent" as const,
                    rootThreadId: rootId,
                  },
                },
              });
              yield* store.apply({
                id: EventId.make(`event:r29-400:hop-${hop}-run`),
                type: "run.created",
                threadId: hopId,
                runId: hopRunId,
                driver,
                providerInstanceId,
                occurredAt: isLeaf ? now : t0,
                payload: {
                  id: hopRunId,
                  threadId: hopId,
                  ordinal: 1,
                  providerInstanceId,
                  modelSelection,
                  providerThreadId: null,
                  userMessageId: MessageId.make(`msg:r29-400:hop-${hop}`),
                  rootNodeId: null,
                  activeAttemptId: null,
                  status: isLeaf ? "running" : "completed",
                  requestedAt: isLeaf ? now : t0,
                  startedAt: isLeaf ? now : t0,
                  completedAt: isLeaf ? null : t0,
                  checkpointId: null,
                  contextHandoffId: null,
                },
              });
              parentId = hopId;
            }

            const leafId = ThreadId.make(`thread-r29-400-hop-${depth}`);
            const leafRunId = RunId.make(`run:r29-400:hop-${depth}`);
            const leafNodeId = NodeId.make("node:r29-400:leaf");
            yield* store.apply({
              id: EventId.make("event:r29-400:leaf-cmd"),
              type: "runtime-request.updated",
              threadId: leafId,
              runId: leafRunId,
              nodeId: leafNodeId,
              driver,
              providerInstanceId,
              occurredAt: now,
              payload: {
                id: RuntimeRequestId.make("req:r29-400:leaf-cmd"),
                nodeId: leafNodeId,
                providerTurnId: null,
                nativeRequestRef: null,
                kind: "command",
                status: "pending",
                responseCapability: { type: "message" },
                createdAt: now,
                resolvedAt: null,
              },
            });
          }),
        );

        const statements: Array<string> = [];
        const tracer = Tracer.make({
          span(options) {
            const span = new Tracer.NativeSpan(options);
            const end = span.end.bind(span);
            span.end = (endTime, exit) => {
              end(endTime, exit);
              const query = span.attributes.get("db.query.text");
              if (typeof query === "string") {
                statements.push(query);
              }
            };
            return span;
          },
        });

        const leafId = ThreadId.make(`thread-r29-400-hop-${depth}`);
        const harness = yield* makeTestRelay({
          getAgentAwarenessSnapshot: (id, snapshotOptions) =>
            store.getAgentAwarenessSnapshot(id, snapshotOptions).pipe(Effect.withTracer(tracer)),
        });
        yield* harness.relay.publishThread(leafId);

        assert.strictEqual(harness.publications.at(-1)?.state?.threadId, rootId);
        assert.strictEqual(harness.publications.at(-1)?.state?.phase, "waiting_for_approval");
        const ownerSelects = statements.filter((query) => query.includes("lineage_json")).length;
        // Main runs ~1,612 statements for a 400-hop direct child publication; head must stay
        // linear (within a small factor of main, never ~84k quadratic owner SELECTs).
        assert.isAtMost(
          ownerSelects,
          depth,
          `expected at most ${depth} owner SELECTs for 400-hop publishThread, got ${ownerSelects}`,
        );
        assert.isBelow(
          statements.length,
          4_000,
          `expected linear SQL count for 400-hop publishThread, got ${statements.length}`,
        );

        // Also verify batch discovery memoizes owners across many active hops in one snapshot.
        yield* sql`
          UPDATE orchestration_v2_projection_runs
          SET status = 'running', completed_at = NULL
          WHERE thread_id LIKE 'thread-r29-400-hop-%'
        `;
        const discoveryStatements: Array<string> = [];
        const discoveryTracer = Tracer.make({
          span(options) {
            const span = new Tracer.NativeSpan(options);
            const end = span.end.bind(span);
            span.end = (endTime, exit) => {
              end(endTime, exit);
              const query = span.attributes.get("db.query.text");
              if (typeof query === "string") {
                discoveryStatements.push(query);
              }
            };
            return span;
          },
        });
        const discovery = yield* store
          .getAgentAwarenessSnapshot(undefined, { rootThreadId: rootId })
          .pipe(Effect.withTracer(discoveryTracer));
        assert.strictEqual(discovery.threads.length, depth);
        assert.isTrue(discovery.threads.every((thread) => thread.ownerThreadId === rootId));
        const discoveryOwnerSelects = discoveryStatements.filter((query) =>
          query.includes("lineage_json"),
        ).length;
        assert.isAtMost(
          discoveryOwnerSelects,
          1,
          `expected at most 1 owner SELECT when all 400 hops are already loaded, got ${discoveryOwnerSelects}`,
        );
        assert.isBelow(
          discoveryStatements.length,
          3_000,
          `expected linear SQL count for 400-hop root discovery, got ${discoveryStatements.length}`,
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect.each(["readable-child-repaired-link", "unreadable-child-repaired-link"] as const)(
    "overwrites stale child owners when a broken intermediate link is repaired so running and fresh relays agree (%s)",
    (scenario) =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const localLiveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        const secondRenameTime = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(localLiveTime));

        const threadAId = THREAD_ID;
        const sideChatPId = ThreadId.make(`thread-r30-${scenario}-p`);
        const subagentCId = ThreadId.make(`thread-r30-${scenario}-c`);
        const runAId = RunId.make(`run:r30:${scenario}:a`);
        const runPId = RunId.make(`run:r30:${scenario}:p`);
        const runCId = RunId.make(`run:r30:${scenario}:c`);
        const nodeCId = NodeId.make(`node:r30:${scenario}:c`);
        const secretItemCId = TurnItemId.make(`item:r30:${scenario}:c-secret`);
        const cmdReqCId = RuntimeRequestId.make(`req:r30:${scenario}:c-cmd`);
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "gpt-5.4" };

        const threadAPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: threadAId,
          projectId: PROJECT_ID,
          title: "Thread A",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: threadAId,
            parentThreadId: null,
            relationshipToParent: null,
          },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        const sideChatPPayload = {
          ...threadAPayload,
          id: sideChatPId,
          title: "Side chat P",
          lineage: {
            parentThreadId: threadAId,
            relationshipToParent: null,
            rootThreadId: threadAId,
            sideChat: true,
          },
        };
        const subagentCPayload = {
          ...threadAPayload,
          id: subagentCId,
          title: "Subagent C",
          lineage: {
            parentThreadId: sideChatPId,
            relationshipToParent: "subagent" as const,
            rootThreadId: threadAId,
          },
        };

        yield* store.apply({
          id: EventId.make(`event:r30:${scenario}:a-created`),
          type: "thread.created",
          threadId: threadAId,
          occurredAt: sept2Time,
          payload: threadAPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:r30:${scenario}:a-run`),
          type: "run.created",
          threadId: threadAId,
          runId: runAId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: runAId,
            threadId: threadAId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r30:${scenario}:a`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make(`event:r30:${scenario}:a-remote`),
          type: "subagent.updated",
          threadId: threadAId,
          runId: runAId,
          nodeId: NodeId.make(`subagent:r30:${scenario}:a-remote`),
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: NodeId.make(`subagent:r30:${scenario}:a-remote`),
            threadId: threadAId,
            runId: runAId,
            parentNodeId: NodeId.make(`node:r30:${scenario}:a-remote`),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Thread A remote wait",
            title: "Remote worker",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: EnvironmentId.make(`env:r30:${scenario}`),
              threadId: ThreadId.make(`thread:r30:${scenario}:remote`),
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: EnvironmentId.make(`env:r30:${scenario}`),
                    threadId: ThreadId.make(`thread:r30:${scenario}:remote`),
                    requestId: RuntimeRequestId.make(`req:r30:${scenario}:remote`),
                    revision: 1,
                    kind: "command",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });

        yield* store.apply({
          id: EventId.make(`event:r30:${scenario}:p-created`),
          type: "thread.created",
          threadId: sideChatPId,
          occurredAt: sept2Time,
          payload: sideChatPPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:r30:${scenario}:p-run`),
          type: "run.created",
          threadId: sideChatPId,
          runId: runPId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: runPId,
            threadId: sideChatPId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r30:${scenario}:p`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: sept2Time,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        if (scenario === "unreadable-child-repaired-link") {
          yield* store.apply({
            id: EventId.make(`event:r30:${scenario}:p-archived`),
            type: "thread.metadata-updated",
            threadId: sideChatPId,
            occurredAt: sept2Time,
            payload: { ...sideChatPPayload, archivedAt: sept2Time, updatedAt: sept2Time },
          });
        }

        yield* store.apply({
          id: EventId.make(`event:r30:${scenario}:c-created`),
          type: "thread.created",
          threadId: subagentCId,
          occurredAt: sept2Time,
          payload: subagentCPayload,
        });
        yield* store.apply({
          id: EventId.make(`event:r30:${scenario}:c-run`),
          type: "run.created",
          threadId: subagentCId,
          runId: runCId,
          driver,
          providerInstanceId,
          occurredAt: localLiveTime,
          payload: {
            id: runCId,
            threadId: subagentCId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:r30:${scenario}:c`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: localLiveTime,
            startedAt: localLiveTime,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        if (scenario === "readable-child-repaired-link") {
          yield* store.apply({
            id: EventId.make(`event:r30:${scenario}:c-cmd`),
            type: "runtime-request.updated",
            threadId: subagentCId,
            runId: runCId,
            nodeId: nodeCId,
            driver,
            providerInstanceId,
            occurredAt: localLiveTime,
            payload: {
              id: cmdReqCId,
              nodeId: nodeCId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: localLiveTime,
              resolvedAt: null,
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(
              payload_json,
              '$.lineage.parentThreadId',
              '   ',
              '$.createdAt',
              '2026-09-02T23:59:60Z'
            )
            WHERE thread_id = ${sideChatPId}
          `;
        } else {
          yield* store.apply({
            id: EventId.make(`event:r30:${scenario}:c-secret`),
            type: "turn-item.updated",
            threadId: subagentCId,
            runId: runCId,
            nodeId: nodeCId,
            driver,
            providerInstanceId,
            occurredAt: localLiveTime,
            payload: {
              id: secretItemCId,
              threadId: subagentCId,
              runId: runCId,
              nodeId: nodeCId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "waiting",
              title: "Subagent secret",
              startedAt: localLiveTime,
              completedAt: null,
              updatedAt: localLiveTime,
              type: "secret_request",
              label: "Subagent secret",
              reason: "Need token",
              secretStatus: "pending",
            },
          });
          yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET payload_json = json_set(payload_json, '$.startedAt', '2026-09-02T23:59:60Z')
            WHERE turn_item_id = ${secretItemCId}
          `;
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(payload_json, '$.lineage.parentThreadId', '   ')
            WHERE thread_id = ${sideChatPId}
          `;
        }

        // 1. Publish A while P's link is blank: owner walk stops at P, so A publishes its remote
        // waiting_for_approval@11:55Z (without firing any background C retry timer).
        const runningRelay = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* runningRelay.relay.publishThread(threadAId);

        assert.strictEqual(
          runningRelay.publications.filter((p) => p.state?.threadId === threadAId).at(-1)?.state
            ?.phase,
          "waiting_for_approval",
        );

        // 2. Repair P's parentThreadId to A and rename A at 12:01Z: running relay must overwrite
        // stale owner P with A and match a fresh relay (running@12:01Z).
        yield* sql`
          UPDATE orchestration_v2_projection_threads
          SET payload_json = json_set(payload_json, '$.lineage.parentThreadId', ${threadAId})
          WHERE thread_id = ${sideChatPId}
        `;
        yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
        const renameA: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:r30:${scenario}:a-rename`),
          type: "thread.metadata-updated",
          threadId: threadAId,
          occurredAt: renameTime,
          payload: { ...threadAPayload, title: "Thread A renamed", updatedAt: renameTime },
        };
        yield* store.apply(renameA);
        yield* runningRelay.relay.publishThread(threadAId);

        const runningAfterRepair = runningRelay.publications
          .filter((p) => p.state?.threadId === threadAId)
          .at(-1);
        const freshAfterRepair = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* freshAfterRepair.relay.publishThread(threadAId);
        const freshAfterRepairState = freshAfterRepair.publications
          .filter((p) => p.state?.threadId === threadAId)
          .at(-1);

        const pickSummary = (state: RelayAgentActivityState | null | undefined) => ({
          phase: state?.phase,
          updatedAt: state?.updatedAt,
          threadTitle: state?.threadTitle,
        });
        assert.deepEqual(pickSummary(freshAfterRepairState?.state), {
          phase: "running",
          updatedAt: DateTime.formatIso(renameTime),
          threadTitle: "Thread A renamed",
        });
        assert.deepEqual(
          pickSummary(runningAfterRepair?.state),
          pickSummary(freshAfterRepairState?.state),
        );

        // 3. Reverse direction: break the link (P's parentThreadId for readable child; C's own
        // parentThreadId so ownerThreadId === C for unreadable child) and rename A at 12:02Z.
        // Running relay must overwrite/evict stale owner A and agree with a fresh relay.
        if (scenario === "readable-child-repaired-link") {
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(payload_json, '$.lineage.parentThreadId', '   ')
            WHERE thread_id = ${sideChatPId}
          `;
        } else {
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(payload_json, '$.lineage.parentThreadId', '   ')
            WHERE thread_id = ${subagentCId}
          `;
        }
        yield* TestClock.setTime(DateTime.toEpochMillis(secondRenameTime));
        const secondRenameA: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:r30:${scenario}:a-rename-2`),
          type: "thread.metadata-updated",
          threadId: threadAId,
          occurredAt: secondRenameTime,
          payload: { ...threadAPayload, title: "Thread A renamed 2", updatedAt: secondRenameTime },
        };
        yield* store.apply(secondRenameA);
        yield* runningRelay.relay.publishThread(threadAId);

        const runningAfterBreak = runningRelay.publications
          .filter((p) => p.state?.threadId === threadAId)
          .at(-1);
        const freshAfterBreak = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
        });
        yield* freshAfterBreak.relay.publishThread(threadAId);
        const freshAfterBreakState = freshAfterBreak.publications
          .filter((p) => p.state?.threadId === threadAId)
          .at(-1);

        assert.deepEqual(pickSummary(freshAfterBreakState?.state), {
          phase: "waiting_for_approval",
          updatedAt: DateTime.formatIso(remoteLiveTime),
          threadTitle: "Thread A renamed 2",
        });
        assert.deepEqual(
          pickSummary(runningAfterBreak?.state),
          pickSummary(freshAfterBreakState?.state),
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );

  it.effect(
    "converges after startup catch-up with at most one extra attention transition when a V1-imported stale-root side chat parent renames within the first second",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const forkService = yield* ThreadForkService.ThreadForkServiceV2;
        const sept2Time = DateTime.makeUnsafe("2026-09-02T12:00:00.000Z");
        const remoteLiveTime = DateTime.makeUnsafe("2026-09-04T11:55:00.000Z");
        const startTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const renameTime = DateTime.makeUnsafe("2026-09-04T12:01:00.000Z");
        const postCatchUpRenameTime = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(startTime));

        const threadAId = THREAD_ID;
        const threadPId = ThreadId.make(`sub.${threadAId}.parent`);
        const sideChatCId = ThreadId.make("thread-r31-sidechat-c");
        const runAId = RunId.make("run:r31:a");
        const runPId = RunId.make("run:r31:p");
        const runCId = RunId.make("run:r31:c");
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "gpt-5.4" };

        const threadAPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: threadAId,
          projectId: PROJECT_ID,
          title: "Thread A",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: threadAId,
            parentThreadId: null,
            relationshipToParent: null,
          },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        const threadPPayload = {
          ...threadAPayload,
          id: threadPId,
          title: "Imported V1 thread P",
          historyOrigin: "v1_import" as const,
          lineage: {
            rootThreadId: threadPId,
            parentThreadId: null,
            relationshipToParent: null,
          },
        };

        yield* store.apply({
          id: EventId.make("event:r31:a-created"),
          type: "thread.created",
          threadId: threadAId,
          occurredAt: sept2Time,
          payload: threadAPayload,
        });
        yield* store.apply({
          id: EventId.make("event:r31:a-run"),
          type: "run.created",
          threadId: threadAId,
          runId: runAId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: runAId,
            threadId: threadAId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r31:a"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r31:p-created"),
          type: "thread.created",
          threadId: threadPId,
          occurredAt: sept2Time,
          payload: threadPPayload,
        });
        yield* store.apply({
          id: EventId.make("event:r31:p-run"),
          type: "run.created",
          threadId: threadPId,
          runId: runPId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: runPId,
            threadId: threadPId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r31:p"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: sept2Time,
            checkpointId: null,
            contextHandoffId: null,
          },
        });

        // 1. Real writer: ThreadForkServiceV2.plan({ sideChat: true }) creates side chat C under
        // V1-imported thread P, storing C.lineage.rootThreadId = P.
        const forkPlan = yield* forkService.plan({
          sourceProjection: { thread: threadPPayload },
          sourceRun: null,
          sourceProviderThread: undefined,
          canonicalSourcePoint: { threadId: threadPId },
          transferId: ContextTransferId.make("transfer:r31:c"),
          targetThreadId: sideChatCId,
          title: "Side chat C",
          sideChat: true,
          createdBy: "user",
          creationSource: "web",
          createdAt: sept2Time,
        });
        assert.strictEqual(forkPlan.targetThread.lineage.rootThreadId, threadPId);
        yield* store.apply({
          id: EventId.make("event:r31:c-created"),
          type: "thread.created",
          threadId: sideChatCId,
          occurredAt: sept2Time,
          payload: forkPlan.targetThread,
        });

        yield* store.apply({
          id: EventId.make("event:r31:p-repaired"),
          type: "thread.metadata-updated",
          threadId: threadPId,
          occurredAt: sept2Time,
          payload: {
            ...threadPPayload,
            lineage: {
              parentThreadId: threadAId,
              rootThreadId: threadAId,
              relationshipToParent: "subagent",
            },
          },
        });

        // 3. C has a live remote command approval at 11:55Z.
        yield* store.apply({
          id: EventId.make("event:r31:c-run"),
          type: "run.created",
          threadId: sideChatCId,
          runId: runCId,
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: runCId,
            threadId: sideChatCId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r31:c"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: remoteLiveTime,
            startedAt: remoteLiveTime,
            completedAt: remoteLiveTime,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* store.apply({
          id: EventId.make("event:r31:c-remote"),
          type: "subagent.updated",
          threadId: sideChatCId,
          runId: runCId,
          nodeId: NodeId.make("subagent:r31:c-remote"),
          driver,
          providerInstanceId,
          occurredAt: remoteLiveTime,
          payload: {
            id: NodeId.make("subagent:r31:c-remote"),
            threadId: sideChatCId,
            runId: runCId,
            parentNodeId: NodeId.make("node:r31:c-remote"),
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Side chat C remote wait",
            title: "Remote worker on C",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "delivered", observedByRunId: null },
            status: "running",
            result: null,
            startedAt: remoteLiveTime,
            completedAt: null,
            updatedAt: remoteLiveTime,
            remoteChild: {
              environmentId: EnvironmentId.make("env:r31"),
              threadId: ThreadId.make("thread:r31:remote"),
              label: "Remote peer",
              availability: "current",
              snapshot: {
                sequence: 1,
                observedAt: DateTime.formatIso(remoteLiveTime),
                title: "Remote worker on C",
                workState: "working",
                pendingChildren: 0,
                queuedRuns: 0,
                recoveryWaiting: false,
                incomplete: false,
                executionSettled: false,
                pendingQuestions: 0,
                requestCount: 1,
                requests: [
                  {
                    environmentId: EnvironmentId.make("env:r31"),
                    threadId: ThreadId.make("thread:r31:remote"),
                    requestId: RuntimeRequestId.make("req:r31:remote"),
                    revision: 1,
                    kind: "command",
                    responseType: "live",
                    firstObservedAt: DateTime.formatIso(remoteLiveTime),
                  },
                ],
              },
            },
          },
        });

        // 4. Running relay: catches up at 12:00Z, then receives A's 12:01Z rename with zero
        // running dip and zero second approval transition.
        const runningEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const runningPulls = yield* Queue.unbounded<void>();
        const runningRelay = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromEffectRepeat(
            Queue.offer(runningPulls, undefined).pipe(Effect.andThen(Queue.take(runningEvents))),
          ),
        });
        yield* runningRelay.relay.start();
        yield* Queue.take(runningPulls);
        yield* TestClock.adjust("1 second");
        yield* runningRelay.relay.drain;

        yield* TestClock.setTime(DateTime.toEpochMillis(renameTime));
        const renameA: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r31:a-rename"),
          type: "thread.metadata-updated",
          threadId: threadAId,
          occurredAt: renameTime,
          payload: { ...threadAPayload, title: "Thread A renamed", updatedAt: renameTime },
        };
        yield* store.apply(renameA);
        yield* Queue.offer(runningEvents, renameA);
        yield* Queue.take(runningPulls);
        yield* runningRelay.relay.drain;

        const runningPhases = runningRelay.publications
          .filter((p) => p.state?.threadId === threadAId)
          .map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            threadTitle: p.state?.threadTitle,
          }));
        assert.deepEqual(runningPhases, [
          {
            phase: "waiting_for_approval",
            updatedAt: DateTime.formatIso(remoteLiveTime),
            threadTitle: "Thread A",
          },
          {
            phase: "waiting_for_approval",
            updatedAt: DateTime.formatIso(remoteLiveTime),
            threadTitle: "Thread A renamed",
          },
        ]);

        // 5. Restarted relay: accepted known limitation for a V1-imported stale-root side chat
        // renamed within the first second before startup catch-up: emits at most one extra
        // attention transition (running -> waiting_for_approval), then converges on the same
        // waiting_for_approval@11:55Z after catch-up without further transitions on later renames.
        const restartedEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const restartedPulls = yield* Queue.unbounded<void>();
        const restartedRelay = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromEffectRepeat(
            Queue.offer(restartedPulls, undefined).pipe(
              Effect.andThen(Queue.take(restartedEvents)),
            ),
          ),
        });
        yield* restartedRelay.relay.start();
        yield* Queue.take(restartedPulls);
        yield* Queue.offer(restartedEvents, renameA);
        yield* Queue.take(restartedPulls);
        yield* restartedRelay.relay.drain;

        yield* TestClock.adjust("1 second");
        yield* restartedRelay.relay.drain;

        const restartedPhases = restartedRelay.publications
          .filter((p) => p.state?.threadId === threadAId)
          .map((p) => ({
            phase: p.state?.phase,
            updatedAt: p.state?.updatedAt,
            threadTitle: p.state?.threadTitle,
          }));
        const approvalTransitions = restartedPhases.filter(
          (p) => p.phase === "waiting_for_approval",
        );
        assert.isAtMost(restartedPhases.length, 2);
        assert.strictEqual(approvalTransitions.length, 1);
        assert.deepEqual(restartedPhases.at(-1), runningPhases.at(-1));

        // After catch-up, further renames stay converged on waiting_for_approval@11:55Z.
        const renameA2: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r31:a-rename-2"),
          type: "thread.metadata-updated",
          threadId: threadAId,
          occurredAt: postCatchUpRenameTime,
          payload: {
            ...threadAPayload,
            title: "Thread A renamed again",
            updatedAt: postCatchUpRenameTime,
          },
        };
        yield* store.apply(renameA2);
        yield* Queue.offer(restartedEvents, renameA2);
        yield* Queue.take(restartedPulls);
        yield* restartedRelay.relay.drain;
        assert.deepEqual(
          restartedRelay.publications.filter((p) => p.state?.threadId === threadAId).at(-1)
            ?.state && {
            phase: restartedRelay.publications
              .filter((p) => p.state?.threadId === threadAId)
              .at(-1)!.state!.phase,
            updatedAt: restartedRelay.publications
              .filter((p) => p.state?.threadId === threadAId)
              .at(-1)!.state!.updatedAt,
            threadTitle: restartedRelay.publications
              .filter((p) => p.state?.threadId === threadAId)
              .at(-1)!.state!.threadTitle,
          },
          {
            phase: "waiting_for_approval",
            updatedAt: DateTime.formatIso(remoteLiveTime),
            threadTitle: "Thread A renamed again",
          },
        );
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            ThreadForkService.layer,
            ProjectionStore.layer.pipe(
              Layer.provide(NodeCrypto.layerDigest),
              Layer.provideMerge(SqlitePersistence.layerMemory),
            ),
          ),
        ),
      ),
  );

  it.effect(
    "matches main when a waiting child is renamed and resolved before catch-up while a sibling local child stays pending",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sept2Time = DateTime.makeUnsafe("2026-09-02T11:00:00.000Z");
        const startTime = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
        const childARenameTime = DateTime.makeUnsafe("2026-09-04T12:00:00.500Z");
        const childAResolveTime = DateTime.makeUnsafe("2026-09-04T12:00:00.570Z");
        yield* TestClock.setTime(DateTime.toEpochMillis(startTime));

        const parentId = THREAD_ID;
        const childAId = ThreadId.make("thread-r34-child-a");
        const childBId = ThreadId.make("thread-r34-child-b");
        const parentRunId = RunId.make("run:r34:parent");
        const childARunId = RunId.make("run:r34:child-a");
        const childBRunId = RunId.make("run:r34:child-b");
        const childANodeId = NodeId.make("node:r34:child-a");
        const childBNodeId = NodeId.make("node:r34:child-b");
        const driver = ProviderDriverKind.make("codex");
        const providerInstanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "gpt-5.4" };

        const parentPayload = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: parentId,
          projectId: PROJECT_ID,
          title: "Running parent",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: parentId,
            parentThreadId: null,
            relationshipToParent: null,
          },
          forkedFrom: null,
          createdAt: sept2Time,
          updatedAt: sept2Time,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        const childAPayload = {
          ...parentPayload,
          id: childAId,
          title: "Child A",
          lineage: {
            rootThreadId: parentId,
            parentThreadId: parentId,
            relationshipToParent: "subagent" as const,
          },
        };
        const childBPayload = {
          ...parentPayload,
          id: childBId,
          title: "Child B",
          lineage: {
            rootThreadId: parentId,
            parentThreadId: parentId,
            relationshipToParent: "subagent" as const,
          },
        };

        yield* store.apply({
          id: EventId.make("event:r34:parent-created"),
          type: "thread.created",
          threadId: parentId,
          occurredAt: sept2Time,
          payload: parentPayload,
        });
        yield* store.apply({
          id: EventId.make("event:r34:parent-run"),
          type: "run.created",
          threadId: parentId,
          runId: parentRunId,
          driver,
          providerInstanceId,
          occurredAt: sept2Time,
          payload: {
            id: parentRunId,
            threadId: parentId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("msg:r34:parent"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: sept2Time,
            startedAt: sept2Time,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        for (const [id, payload, runId, nodeId, reqId] of [
          [
            childAId,
            childAPayload,
            childARunId,
            childANodeId,
            RuntimeRequestId.make("req:r34:child-a"),
          ],
          [
            childBId,
            childBPayload,
            childBRunId,
            childBNodeId,
            RuntimeRequestId.make("req:r34:child-b"),
          ],
        ] as const) {
          yield* store.apply({
            id: EventId.make(`event:r34:${id}:created`),
            type: "thread.created",
            threadId: id,
            occurredAt: sept2Time,
            payload,
          });
          yield* store.apply({
            id: EventId.make(`event:r34:${id}:run`),
            type: "run.created",
            threadId: id,
            runId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: runId,
              threadId: id,
              ordinal: 1,
              providerInstanceId,
              modelSelection,
              providerThreadId: null,
              userMessageId: MessageId.make(`msg:r34:${id}`),
              rootNodeId: null,
              activeAttemptId: null,
              status: "waiting",
              requestedAt: sept2Time,
              startedAt: sept2Time,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          });
          yield* store.apply({
            id: EventId.make(`event:r34:${id}:approval`),
            type: "runtime-request.updated",
            threadId: id,
            runId,
            nodeId,
            driver,
            providerInstanceId,
            occurredAt: sept2Time,
            payload: {
              id: reqId,
              nodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: sept2Time,
              resolvedAt: null,
            },
          });
        }

        const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const pulls = yield* Queue.unbounded<void>();
        const run = yield* makeTestRelay({
          getAgentAwarenessSnapshot: store.getAgentAwarenessSnapshot,
          domainEvents: Stream.fromEffectRepeat(
            Queue.offer(pulls, undefined).pipe(Effect.andThen(Queue.take(events))),
          ),
        });
        yield* run.relay.start();
        yield* Queue.take(pulls);

        // Child A is renamed at .500Z, then resolved 70 ms later at .570Z before catch-up while
        // Child B stays pending. Without a startup hold, intermediate states match main: .500Z
        // publishes live waiting_for_approval@12:00:00.500Z immediately.
        yield* TestClock.adjust("500 millis");
        const renameChildA: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r34:child-a-rename"),
          type: "thread.metadata-updated",
          threadId: childAId,
          occurredAt: childARenameTime,
          payload: { ...childAPayload, title: "Child A renamed", updatedAt: childARenameTime },
        };
        yield* store.apply(renameChildA);
        yield* Queue.offer(events, renameChildA);
        yield* Queue.take(pulls);
        yield* run.relay.drain;

        yield* TestClock.adjust("70 millis");
        const resolveChildA: OrchestrationV2DomainEvent = {
          id: EventId.make("event:r34:child-a-resolve"),
          type: "runtime-request.updated",
          threadId: childAId,
          runId: childARunId,
          nodeId: childANodeId,
          driver,
          providerInstanceId,
          occurredAt: childAResolveTime,
          payload: {
            id: RuntimeRequestId.make("req:r34:child-a"),
            nodeId: childANodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "resolved",
            responseCapability: { type: "message" },
            createdAt: sept2Time,
            resolvedAt: childAResolveTime,
          },
        };
        yield* store.apply(resolveChildA);
        yield* Queue.offer(events, resolveChildA);
        yield* Queue.take(pulls);
        yield* run.relay.drain;

        yield* TestClock.adjust("1 second");
        yield* run.relay.drain;

        assert.deepEqual(
          run.publications[0]?.state && {
            threadId: run.publications[0].state.threadId,
            phase: run.publications[0].state.phase,
            updatedAt: run.publications[0].state.updatedAt,
          },
          {
            threadId: parentId,
            phase: "waiting_for_approval",
            updatedAt: DateTime.formatIso(childARenameTime),
          },
        );
      }).pipe(
        Effect.provide(
          ProjectionStore.layer.pipe(
            Layer.provide(NodeCrypto.layerDigest),
            Layer.provideMerge(SqlitePersistence.layerMemory),
          ),
        ),
      ),
  );
});
