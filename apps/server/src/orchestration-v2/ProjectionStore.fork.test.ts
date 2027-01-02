import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  RuntimeRequestId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ConversationMessage,
  OrchestrationV2PendingBackgroundTask,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ATTACHMENT_ONLY_BOOTSTRAP_PROMPT } from "@t3tools/shared/composerContextReferences";

import { pendingDelegatedChildTasks } from "../childThreads/delegatedFollowups.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const layerTest = Layer.mergeAll(
  ProjectionStore.layer.pipe(
    Layer.provide(NodeCrypto.layerDigest),
    Layer.provideMerge(SqlitePersistence.layerMemory),
  ),
  SqlitePersistence.layerMemory,
);
const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
} satisfies ModelSelection;
const driver = ProviderDriverKind.make("codex");
const providerInstanceId = modelSelection.instanceId;

const addRolledBackRecoveryCandidate = Effect.fn("addRolledBackRecoveryCandidate")(function* (
  suffix: string,
) {
  const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
  const now = yield* DateTime.now;
  const threadId = ThreadId.make(`thread:${suffix}:rolled-back`);
  const runId = RunId.make(`run:${suffix}:rolled-back`);
  const rootNodeId = NodeId.make(`node:${suffix}:rolled-back`);
  const run = {
    id: runId,
    threadId,
    ordinal: 1,
    providerInstanceId,
    modelSelection,
    providerThreadId: null,
    userMessageId: MessageId.make(`message:${suffix}:rolled-back`),
    rootNodeId,
    activeAttemptId: null,
    status: "running" as const,
    requestedAt: now,
    startedAt: now,
    completedAt: null,
    checkpointId: null,
    contextHandoffId: null,
  };

  yield* projectionStore.apply({
    id: EventId.make(`event:${suffix}:thread-created`),
    type: "thread.created",
    threadId,
    occurredAt: now,
    payload: {
      createdBy: "user",
      creationSource: "web",
      id: threadId,
      projectId: ProjectId.make(`project:${suffix}`),
      title: "Rolled-back recovery candidate",
      providerInstanceId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: threadId,
      },
      forkedFrom: null,
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    },
  });
  yield* projectionStore.apply({
    id: EventId.make(`event:${suffix}:run-created`),
    type: "run.created",
    threadId,
    runId,
    nodeId: rootNodeId,
    driver,
    providerInstanceId,
    occurredAt: now,
    payload: run,
  });
  yield* projectionStore.apply({
    id: EventId.make(`event:${suffix}:item-running`),
    type: "turn-item.updated",
    threadId,
    runId,
    nodeId: rootNodeId,
    driver,
    occurredAt: now,
    payload: {
      id: TurnItemId.make(`item:${suffix}:rolled-back`),
      threadId,
      runId,
      nodeId: rootNodeId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "running",
      title: "abandoned command",
      startedAt: now,
      completedAt: null,
      updatedAt: now,
      type: "command_execution",
      input: "sleep 60",
    },
  });
  yield* projectionStore.apply({
    id: EventId.make(`event:${suffix}:run-rolled-back`),
    type: "run.updated",
    threadId,
    runId,
    nodeId: rootNodeId,
    driver,
    occurredAt: now,
    payload: { ...run, status: "rolled_back", completedAt: now },
  });

  return threadId;
});

it.effect.each([layerTest, ProjectionStore.layerMemory])(
  "restart recovery selects starting continuations and live provider sessions",
  (layer) =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = yield* addRolledBackRecoveryCandidate("restart-recovery");
      assert.deepEqual(yield* store.getRecoveryThreadIds("restart-continuations"), []);
      const projection = yield* store.getThreadProjection(threadId);
      const previous = projection.runs[0]!;
      const now = yield* DateTime.now;
      const continuation = {
        ...previous,
        id: RunId.make("run:restart-recovery:continuation"),
        ordinal: 2,
        status: "starting" as const,
        restartContinuationOfRunId: previous.id,
      };
      const update = (status: "starting" | "completed") =>
        store.apply({
          id: EventId.make(`event:restart-recovery:${status}`),
          type: "run.updated",
          threadId,
          occurredAt: now,
          payload: { ...continuation, status },
        });
      yield* update("starting");
      assert.deepEqual(yield* store.getRecoveryThreadIds("restart-continuations"), [threadId]);
      yield* update("completed");
      assert.deepEqual(yield* store.getRecoveryThreadIds("restart-continuations"), []);
      const session = {
        id: ProviderSessionId.make("session:restart-recovery"),
        driver,
        providerInstanceId,
        status: "ready" as const,
        cwd: "/workspace",
        model: modelSelection.model,
        capabilities: CodexProviderCapabilities,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      };
      yield* store.apply({
        id: EventId.make("event:restart-recovery:session"),
        type: "provider-session.attached",
        threadId,
        occurredAt: now,
        payload: session,
      });
      assert.deepEqual(yield* store.getRecoveryThreadIds("restart-continuations"), [threadId]);
      for (const status of ["stopped", "error"] as const) {
        yield* store.apply({
          id: EventId.make(`event:restart-recovery:session-${status}`),
          type: "provider-session.updated",
          threadId,
          occurredAt: now,
          payload: { ...session, status },
        });
        assert.deepEqual(yield* store.getRecoveryThreadIds("restart-continuations"), []);
      }
    }).pipe(Effect.provide(layer)),
);

it.effect.each([layerTest, ProjectionStore.layerMemory])(
  "lists a root family's live subagents and side chats with their parents",
  (layer) =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const id = (name: string) => ThreadId.make(`thread:nested:${name}`);
      const payloadOf = (input: {
        readonly name: string;
        readonly parent?: string;
        readonly root?: string;
        readonly relationship?: "fork" | "subagent";
        readonly sideChat?: boolean;
        readonly archived?: boolean;
      }) =>
        ({
          createdBy: "user",
          creationSource: input.parent === undefined ? "web" : "mcp",
          id: id(input.name),
          projectId: ProjectId.make("project:nested"),
          title: input.name,
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: {
            parentThreadId: input.parent === undefined ? null : id(input.parent),
            relationshipToParent:
              input.parent === undefined ? null : (input.relationship ?? "subagent"),
            rootThreadId: id(input.root ?? input.name),
            ...(input.sideChat === true ? { sideChat: true } : {}),
          },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: input.archived === true ? now : null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        }) as const;
      const createThread = (input: Parameters<typeof payloadOf>[0]) =>
        store.apply({
          id: EventId.make(`event:nested:${input.name}`),
          type: "thread.created",
          threadId: id(input.name),
          occurredAt: now,
          payload: payloadOf(input),
        });
      yield* createThread({ name: "root" });
      yield* createThread({ name: "child", parent: "root", root: "root" });
      yield* createThread({ name: "grandchild", parent: "child", root: "root", archived: true });
      yield* createThread({
        name: "side",
        parent: "root",
        root: "root",
        relationship: "fork",
        sideChat: true,
      });
      yield* createThread({ name: "fork", parent: "root", root: "root", relationship: "fork" });
      yield* createThread({ name: "gone", parent: "root", root: "root" });
      yield* createThread({ name: "other", parent: "elsewhere", root: "elsewhere" });
      yield* store.apply({
        id: EventId.make("event:nested:gone-deleted"),
        type: "thread.deleted",
        threadId: id("gone"),
        occurredAt: now,
        payload: { ...payloadOf({ name: "gone", parent: "root", root: "root" }), deletedAt: now },
      });

      const expected = [
        {
          threadId: id("child"),
          parentThreadId: id("root"),
          projectId: ProjectId.make("project:nested"),
          sideChat: false,
        },
        {
          threadId: id("grandchild"),
          parentThreadId: id("child"),
          projectId: ProjectId.make("project:nested"),
          sideChat: false,
        },
        {
          threadId: id("side"),
          parentThreadId: id("root"),
          projectId: ProjectId.make("project:nested"),
          sideChat: true,
        },
      ];
      // Any member names its whole root family.
      assert.deepEqual(yield* store.listLiveNestedThreads(id("root")), expected);
      assert.deepEqual(yield* store.listLiveNestedThreads(id("grandchild")), expected);
      assert.deepEqual(yield* store.listLiveNestedThreads(id("missing")), []);
    }).pipe(Effect.provide(layer)),
);

// Fork cases that run on the shared SQLite layer.
it.layer(layerTest)("ProjectionStoreV2 fork", (it) => {
  it.effect(
    "remote369: sparse shells count initial remote work once and retain later qualified follow-ups",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const memory = yield* ProjectionStore.ProjectionStoreV2.pipe(
          Effect.provide(ProjectionStore.layerMemory),
        );
        const at = DateTime.makeUnsafe("2026-10-18T10:38:00.000Z");
        const parent = ThreadId.make("thread:remote369-wait-parent");
        const localChild = ThreadId.make("thread:remote369-local-child");
        const parentRunId = RunId.make("run:remote369-wait-root36");
        const rootNodeId = NodeId.make("node:remote369-wait-root36");
        const apply = (event: OrchestrationV2DomainEvent) =>
          Effect.forEach([store, memory], (owner) => owner.apply(event), { discard: true });
        const createThread = (threadId: ThreadId, localTaskId?: NodeId) =>
          apply({
            id: EventId.make(`event:${threadId}:created`),
            type: "thread.created",
            threadId,
            occurredAt: at,
            payload: {
              createdBy: "user",
              creationSource: "web",
              id: threadId,
              projectId: ProjectId.make("project:remote369-wait"),
              title: "Waiting identity",
              providerInstanceId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage: {
                parentThreadId: localTaskId ? parent : null,
                relationshipToParent: localTaskId ? "subagent" : null,
                rootThreadId: parent,
              },
              forkedFrom: localTaskId ? { type: "node", nodeId: localTaskId } : null,
              createdAt: at,
              updatedAt: at,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          });
        yield* createThread(parent);
        // Historical shape: the launch belongs to an earlier completed root, and
        // a later completed root is the one the shell presents. No provider roster.
        const run = (ordinal: number) => ({
          id: ordinal === 36 ? parentRunId : RunId.make("run:remote369-wait-root35"),
          threadId: parent,
          ordinal,
          providerInstanceId,
          modelSelection,
          providerThreadId: null,
          userMessageId: MessageId.make(`message:remote369-wait:${ordinal}`),
          rootNodeId,
          activeAttemptId: null,
          status: "completed" as const,
          requestedAt: at,
          startedAt: at,
          completedAt: at,
          checkpointId: null,
          contextHandoffId: null,
        });
        for (const ordinal of [35, 36])
          yield* apply({
            id: EventId.make(`event:remote369-wait:root:${ordinal}`),
            type: "run.created",
            threadId: parent,
            runId: run(ordinal).id,
            driver,
            providerInstanceId,
            occurredAt: at,
            payload: run(ordinal),
          });
        const task = (suffix: string, environment: string, child: string) => ({
          id: NodeId.make(`node:delegated-task:remote369:${suffix}`),
          threadId: parent,
          runId: run(35).id,
          parentNodeId: rootNodeId,
          origin: "app_owned" as const,
          createdBy: "agent" as const,
          driver,
          providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          remoteChild: {
            environmentId: EnvironmentId.make(environment),
            threadId: ThreadId.make(child),
            label: "Same machine label",
            availability: "current" as const,
            snapshot: {
              sequence: 384,
              observedAt: DateTime.formatIso(at),
              title: "Same task title",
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
                  environmentId: EnvironmentId.make(environment),
                  threadId: ThreadId.make(child),
                  requestId: RuntimeRequestId.make(`request:${suffix}`),
                  revision: 382,
                  kind: "user_input",
                  responseType: "message",
                },
              ],
            },
          },
          prompt: "Same task title",
          title: "Same task title",
          model: null,
          status: "running" as const,
          result: null,
          startedAt: at,
          completedAt: null,
          updatedAt: at,
        });
        const first = task("initial", "environment:B", "remote-child");
        const item = (value: typeof first) => ({
          id: TurnItemId.make(`turn-item:delegated-task:remote369:${value.id}`),
          threadId: parent,
          runId: value.runId,
          nodeId: value.id,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 35000004,
          status: "running" as const,
          title: value.title,
          startedAt: at,
          completedAt: null,
          updatedAt: at,
          type: "subagent" as const,
          subagentId: value.id,
          origin: value.origin,
          driver,
          providerInstanceId,
          childThreadId: value.childThreadId,
          remoteChild: value.remoteChild,
          prompt: value.prompt,
          result: null,
        });
        const seed = (value: typeof first) =>
          Effect.gen(function* () {
            yield* apply({
              id: EventId.make(`event:${value.id}:entity`),
              type: "subagent.updated",
              threadId: parent,
              occurredAt: at,
              payload: value,
            });
            yield* apply({
              id: EventId.make(`event:${value.id}:item`),
              type: "turn-item.updated",
              threadId: parent,
              occurredAt: at,
              payload: item(value),
            });
          });
        const pending = (value: typeof first, followup = false) => ({
          // Upstream f9785f114f: task_status ids name the node; the turn item rides along.
          taskId: value.id,
          // A task read from its turn item names the run that started it.
          ...(followup || item(value).runId === null ? {} : { runId: item(value).runId! }),
          ...(followup ? {} : { nativeItemId: item(value).id }),
          kind: "subagent" as const,
          childThreadId: value.remoteChild.threadId,
          childEnvironmentId: value.remoteChild.environmentId,
          description: value.title,
        });
        const check = (expected: ReadonlyArray<OrchestrationV2PendingBackgroundTask>) =>
          Effect.gen(function* () {
            const sorted = (
              rows: ReadonlyArray<OrchestrationV2PendingBackgroundTask> | undefined,
            ) => [...(rows ?? [])].sort((a, b) => a.taskId.localeCompare(b.taskId));
            for (const owner of [memory, store]) {
              const one = yield* owner.getThreadShell(parent);
              const listed = (yield* owner.getShellSnapshot()).threads.find(
                (row) => row.id === parent,
              );
              const full = yield* owner.getThreadProjection(parent);
              const children = new Map<ThreadId, OrchestrationV2ThreadProjection>();
              for (const child of full.subagents)
                if (child.childThreadId !== null)
                  children.set(
                    child.childThreadId,
                    yield* owner.getThreadProjection(child.childThreadId),
                  );
              const reconstructed = ProjectionStore.threadShellFromProjection(
                full,
                pendingDelegatedChildTasks(full, children),
              );
              assert.deepEqual(
                sorted(reconstructed.pendingBackgroundTasks),
                sorted(expected),
                "full projection roster",
              );
              assert.deepEqual(
                sorted(one?.pendingBackgroundTasks),
                sorted(expected),
                owner === store ? "native sparse SQL roster" : "memory roster",
              );
              assert.deepEqual(
                sorted(listed?.pendingBackgroundTasks),
                sorted(expected),
                "listed shell roster",
              );
            }
          });
        yield* seed(first);
        yield* check([pending(first)]);
        // Equal titles remain distinct, including equal thread IDs qualified by
        // different environments. No title or unqualified-address deduplication.
        const second = task("other-environment", "environment:C", "remote-child");
        const third = task("other-child", "environment:B", "other-remote-child");
        yield* seed(second);
        yield* seed(third);
        yield* check([pending(first), pending(second), pending(third)]);
        // A completed original item no longer supplies initial work. A real
        // continuing observation with an original result must supply follow-up work.
        yield* apply({
          id: EventId.make("event:remote369:first-result-item"),
          type: "turn-item.updated",
          threadId: parent,
          occurredAt: at,
          payload: {
            ...item(first),
            status: "completed",
            result: "Original accepted result",
            completedAt: at,
          },
        });
        yield* apply({
          id: EventId.make("event:remote369:first-result-entity"),
          type: "subagent.updated",
          threadId: parent,
          occurredAt: at,
          payload: {
            ...first,
            status: "completed",
            result: "Original accepted result",
            completedAt: at,
          },
        });
        yield* check([pending(first, true), pending(second), pending(third)]);
        const localId = NodeId.make("node:delegated-task:remote369:local");
        yield* createThread(localChild, localId);
        const localTask = {
          ...first,
          id: localId,
          childThreadId: localChild,
          remoteChild: undefined,
        };
        const localItem = {
          ...item(first),
          id: TurnItemId.make("turn-item:delegated-task:remote369:local"),
          subagentId: localId,
          childThreadId: localChild,
          remoteChild: undefined,
        };
        yield* apply({
          id: EventId.make("event:remote369:local-entity"),
          type: "subagent.updated",
          threadId: parent,
          occurredAt: at,
          payload: localTask,
        });
        yield* apply({
          id: EventId.make("event:remote369:local-item"),
          type: "turn-item.updated",
          threadId: parent,
          occurredAt: at,
          payload: localItem,
        });
        const localPending = {
          taskId: localId,
          kind: "subagent" as const,
          childThreadId: localChild,
          description: first.title,
        };
        yield* check([
          pending(first, true),
          pending(second),
          pending(third),
          { ...localPending, runId: localItem.runId, nativeItemId: localItem.id },
        ]);
        const childRunId = RunId.make("run:remote369:local-followup");
        yield* apply({
          id: EventId.make("event:remote369:local-followup-run"),
          type: "run.created",
          threadId: localChild,
          occurredAt: at,
          payload: {
            ...run(36),
            id: childRunId,
            threadId: localChild,
            ordinal: 2,
            status: "running",
            completedAt: null,
            delegatedTaskId: localId,
          },
        });
        yield* apply({
          id: EventId.make("event:remote369:local-original-item"),
          type: "turn-item.updated",
          threadId: parent,
          occurredAt: at,
          payload: {
            ...localItem,
            status: "completed",
            result: "Local original result",
            completedAt: at,
          },
        });
        yield* apply({
          id: EventId.make("event:remote369:local-original-entity"),
          type: "subagent.updated",
          threadId: parent,
          occurredAt: at,
          payload: {
            ...localTask,
            status: "completed",
            result: "Local original result",
            completedAt: at,
          },
        });
        yield* check([pending(first, true), pending(second), pending(third), localPending]);
        // A parent interrupt disposes the completion by stop without stopping the
        // remote child, which keeps working; only a non-stop disposal drops it.
        const firstWithResult = {
          ...first,
          status: "completed" as const,
          result: "Original accepted result",
          completedAt: at,
        };
        yield* apply({
          id: EventId.make("event:remote369:first-disposed-by-stop"),
          type: "subagent.updated",
          threadId: parent,
          occurredAt: at,
          payload: {
            ...firstWithResult,
            completionDelivery: { state: "disposed", observedByRunId: null, disposedBy: "stop" },
          },
        });
        yield* check([pending(first, true), pending(second), pending(third), localPending]);
        yield* apply({
          id: EventId.make("event:remote369:first-disposed"),
          type: "subagent.updated",
          threadId: parent,
          occurredAt: at,
          payload: {
            ...firstWithResult,
            completionDelivery: { state: "disposed", observedByRunId: null },
          },
        });
        yield* check([pending(second), pending(third), localPending]);
        for (const owner of [memory, store]) {
          const edges = yield* owner.getThreadRecords(parent, ["subagents"], {
            delegationEdgesOnly: true,
          });
          assert.deepEqual(
            edges.subagents.map((task) => task.id).toSorted(),
            [second.id, third.id, localId].toSorted(),
          );
          const native = yield* owner.getThreadRecords(parent, ["subagents", "runs"], {
            subagentChildThreadIds: [localChild],
            runStatuses: ["queued"],
          });
          assert.deepEqual(
            native.subagents.map((task) => task.id),
            [localId],
          );
          assert.deepEqual(native.runs, []);
          const remote = yield* owner.getThreadRecords(parent, ["subagents"], {
            subagentIds: [second.id],
          });
          assert.deepEqual(
            remote.subagents.map((task) => task.id),
            [second.id],
          );
        }
      }),
  );

  // Fork: a remote child is listed, so its shell quotes its messages as the projection does.
  it.effect.each([false, true])(
    "quotes the newest finished user or assistant message in the shell (delegated: %s)",
    (delegated) =>
      Effect.gen(function* () {
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const start = yield* DateTime.now;
        const key = delegated ? "preview-delegated" : "preview";
        const threadId = ThreadId.make(`thread:projection-shell-preview:${key}`);
        yield* projectionStore.apply({
          id: EventId.make(`event:projection-shell-preview:${key}:thread`),
          type: "thread.created",
          threadId,
          occurredAt: start,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: threadId,
            projectId: ProjectId.make("project:projection-shell-preview"),
            title: "Preview",
            providerInstanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
            forkedFrom: null,
            ...(delegated
              ? {
                  delegatedFrom: {
                    environmentId: EnvironmentId.make("environment:preview-parent"),
                    threadId: ThreadId.make("thread:preview-parent"),
                    title: "Parent",
                  },
                }
              : {}),
            createdAt: start,
            updatedAt: start,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        let step = 0;
        const message = (
          messageKey: string,
          fields: Pick<
            OrchestrationV2ConversationMessage,
            "role" | "createdBy" | "text" | "streaming"
          > & { readonly at: number; readonly updatedAt?: number; readonly runId?: RunId },
        ) => {
          const at = DateTime.add(start, { seconds: fields.at });
          const updatedAt = DateTime.add(start, { seconds: fields.updatedAt ?? fields.at });
          step += 1;
          return projectionStore.apply({
            id: EventId.make(`event:projection-shell-preview:${key}:${step}`),
            type: "message.updated",
            threadId,
            occurredAt: updatedAt,
            payload: {
              createdBy: fields.createdBy,
              creationSource: fields.createdBy === "user" ? "web" : "server",
              id: MessageId.make(`message:projection-shell-preview:${key}:${messageKey}`),
              threadId,
              runId: fields.runId ?? null,
              nodeId: null,
              role: fields.role,
              text: fields.text,
              attachments: [],
              streaming: fields.streaming,
              createdAt: at,
              updatedAt,
            },
          });
        };
        const previews = Effect.gen(function* () {
          const sqlShell = (yield* projectionStore.getShellSnapshot()).threads.find(
            (thread) => thread.id === threadId,
          );
          const singleShellWithPreview = yield* projectionStore.getThreadShell(threadId, {
            includeLatestVisibleMessage: true,
          });
          const singleShellDefault = yield* projectionStore.getThreadShell(threadId);
          assert.isNull(singleShellDefault?.latestVisibleMessage ?? null);
          assert.deepStrictEqual(
            singleShellWithPreview?.latestVisibleMessage ?? null,
            sqlShell?.latestVisibleMessage ?? null,
          );
          const memoryShell = ProjectionStore.threadShellFromProjection(
            yield* projectionStore.getThreadProjection(threadId),
          );
          return [sqlShell?.latestVisibleMessage, memoryShell.latestVisibleMessage].map((preview) =>
            preview == null ? null : { role: preview.role, text: preview.text },
          );
        });

        assert.deepStrictEqual(yield* previews, [null, null]);
        yield* message("question", {
          role: "user",
          createdBy: "user",
          text: "Can you **check** the [release notes](https://example.com/notes)?",
          streaming: false,
          at: 1,
        });
        const question = { role: "user" as const, text: "Can you check the release notes?" };
        assert.deepStrictEqual(yield* previews, [question, question]);

        // A streaming reply leaves the shell alone, so tokens do not resend every row.
        const answerText = `## Done\n\nI checked the notes. ${"The build is green. ".repeat(5)}`;
        yield* message("answer", {
          role: "assistant",
          createdBy: "agent",
          text: answerText.slice(0, 20),
          streaming: true,
          at: 2,
        });
        assert.deepStrictEqual(yield* previews, [question, question]);
        yield* message("answer", {
          role: "assistant",
          createdBy: "agent",
          text: answerText,
          streaming: false,
          at: 2,
        });
        const answer = {
          role: "assistant" as const,
          text: "Done I checked the notes. The build is green. The build is gree…",
        };
        assert.deepStrictEqual(yield* previews, [answer, answer]);

        // Wakes, attachment placeholders and a follow-up removed before it started are not conversation.
        const removedRunId = RunId.make(`run:projection-shell-preview:${key}:removed`);
        yield* projectionStore.apply({
          id: EventId.make(`event:projection-shell-preview:${key}:removed-run`),
          type: "run.created",
          threadId,
          runId: removedRunId,
          nodeId: NodeId.make(`node:projection-shell-preview:${key}:removed`),
          driver,
          occurredAt: start,
          payload: {
            id: removedRunId,
            threadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`message:projection-shell-preview:${key}:removed`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "cancelled",
            requestedAt: start,
            startedAt: null,
            completedAt: start,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* message("removed", {
          role: "user",
          createdBy: "user",
          text: "Never mind",
          streaming: false,
          at: 5,
          runId: removedRunId,
        });
        // A keep-warm ping and its one-word reply are not conversation.
        const pingRunId = RunId.make(`run:projection-shell-preview:${key}:ping`);
        const pingMessageId = MessageId.make(`keep-warm:${threadId}:0:0`);
        yield* projectionStore.apply({
          id: EventId.make(`event:projection-shell-preview:${key}:ping-run`),
          type: "run.created",
          threadId,
          runId: pingRunId,
          nodeId: NodeId.make(`node:projection-shell-preview:${key}:ping`),
          driver,
          occurredAt: start,
          payload: {
            id: pingRunId,
            threadId,
            ordinal: 2,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: pingMessageId,
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: start,
            startedAt: start,
            completedAt: start,
            checkpointId: null,
            contextHandoffId: null,
          },
        });
        yield* message("ping-reply", {
          role: "assistant",
          createdBy: "agent",
          text: "OK",
          streaming: false,
          at: 6,
          runId: pingRunId,
        });
        // The newest message is the one written last, not the one touched last.
        yield* message("touched", {
          role: "assistant",
          createdBy: "agent",
          text: "An earlier reply, finished late",
          streaming: false,
          at: 1.5,
          updatedAt: 9,
        });
        yield* message("wake", {
          role: "user",
          createdBy: "agent",
          text: "A child thread finished.",
          streaming: false,
          at: 3,
        });
        yield* message("attachment", {
          role: "user",
          createdBy: "user",
          text: ATTACHMENT_ONLY_BOOTSTRAP_PROMPT,
          streaming: false,
          at: 4,
        });
        assert.deepStrictEqual(yield* previews, [answer, answer]);
      }),
  );
});
