import { sha256 } from "@noble/hashes/sha2";
import * as Hex from "effect/encoding/Hex";
import { layerFixtureHostServices } from "./PeerAuthority.workflow.fixture.ts";
import { PeerDispatchAuthority } from "./peerEffectAuthority.ts";
import { assertNotLinked } from "../mcp/linkOrigin.ts";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Ref from "effect/Ref";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import { requestDigest, requestInputDigest } from "../mcp/McpRequestReceipts.ts";
import * as Schema from "effect/Schema";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it, vi } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  RunId,
  ThreadId,
  uniformPeerGrant,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as PeerAuthority from "./PeerAuthority.ts";
import { descriptorOf, linkTo } from "./PeerLinks.testkit.ts";
import * as Environment from "../environment/ServerEnvironment.ts";
import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import { ProjectToolkit } from "../mcp/toolkits/project/tools.ts";
import { OrchestratorToolkit } from "../mcp/toolkits/orchestrator/tools.ts";
import {
  activate,
  activeProvider,
  attachedChild,
  awaitAutomationPrepared,
  awaitNotice,
  caller,
  decodeCreatedThreads,
  decodeLaunchReceipt,
  decodeScheduledTaskCreation,
  decodeScheduledTaskList,
  decodeTaskReceipt,
  delegate,
  instanceId,
  json,
  makeNode,
  nativeCall,
  restoreAuthority,
  seedParent,
  selection,
  sendNotice,
} from "./PeerAuthority.workflow.fixture.ts";

const decodeIssuedUpload = Schema.decodeUnknownEffect(
  Schema.Struct({ attachmentId: Schema.String, relativeUrl: Schema.String }),
);

it.live(
  "a real delegated child returns a deduplicated queued notice with a parent-local task identity",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("workflow-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("workflow-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parentId = ThreadId.make("workflow-parent");
        yield* seedParent(a, parentId);
        const aScope = caller(a, parentId);
        const { taskId } = yield* a.remote.delegate(aScope, {
          task: "Return evidence",
          target: {
            environmentId: descriptorOf("workflow-b", "B").environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          mode: "async",
          clientRequestId: "return-workflow",
        });
        const attached = yield* a.orchestrator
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
                stored.event.payload.remoteChild?.threadId !== undefined,
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        if (
          attached.event.type !== "subagent.updated" ||
          attached.event.payload.remoteChild?.threadId === undefined
        )
          return yield* Effect.die("Missing remote child");
        const childId = attached.event.payload.remoteChild.threadId;
        yield* activate(b, childId);
        const sent = yield* sendNotice(
          b,
          childId,
          aScope.environmentId,
          parentId,
          "Evidence from B",
          "explicit-notice",
        );
        expect(["queued", "pending"]).toContain(sent.delivery);
        yield* awaitNotice(a, parentId, "Evidence from B");
        yield* sendNotice(
          b,
          childId,
          aScope.environmentId,
          parentId,
          "Evidence from B",
          "explicit-notice",
        );
        const records = yield* a.threads.getThreadRecords(parentId, [
          "messages",
          "runs",
          "subagents",
        ]);
        const notices = records.messages.filter(
          (message) => message.notification?.detail === "Evidence from B",
        );
        expect(notices).toHaveLength(1);
        expect(notices[0]?.notification?.source).toEqual({
          kind: "delegated_task",
          taskIds: [taskId],
        });
        expect(notices[0]?.senderThreadId).toBeUndefined();
        expect(records.subagents.find((task) => task.id === taskId)?.childThreadId).toBeNull();
        expect(records.runs.find((run) => run.userMessageId === notices[0]?.id)?.status).toBe(
          "queued",
        );
        expect(yield* b.links.list).toEqual([]);
        for (const mode of ["steer", "restart"]) {
          const refused = yield* nativeCall(b, childId, "t3_thread_send", {
            environmentId: a.environmentId,
            threadId: parentId,
            message: "Do not interrupt",
            mode,
          });
          expect(refused.isError).toBe(true);
          expect(json(refused.content)).toContain("only queue a notice");
        }
        const active = (yield* a.threads.getThreadShell(parentId))?.activeRunId;
        if (active == null) return yield* Effect.die("Missing parent run");
        yield* a.threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stop-parent-run"),
          threadId: parentId,
          runId: active,
          holdQueue: true,
        });
        yield* nativeCall(b, childId, "t3_thread_send", {
          environmentId: a.environmentId,
          threadId: parentId,
          message: "Notice to stopped parent",
          mode: "auto",
          clientRequestId: "stopped-notice",
        });
        yield* Deferred.await(a.noticeFailure);
        const stopped = yield* a.threads.getThreadRecords(parentId, ["messages", "runs"]);
        expect(
          stopped.messages.some((message) => message.text === "Notice to stopped parent"),
        ).toBe(false);
        expect((yield* a.threads.getThreadShell(parentId))?.activeRunId).toBeNull();
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("delegates A to B to C and returns notices using each parent's own task identity", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* makeNode(descriptorOf("onward-c", "C", { peerAuthority: 1 }));
      const b = yield* makeNode(descriptorOf("onward-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("onward-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      yield* linkTo(b.links, c, "auto");
      const parentId = ThreadId.make("onward-parent");
      yield* seedParent(a, parentId);
      yield* a.forwarding.call(
        caller(a, parentId),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      const grant = (yield* b.authority.grants)[0];
      if (!grant) return yield* Effect.die("Missing B consent");
      yield* b.authority.setGrant({ ...grant, onward: true });
      const first = yield* delegate(a, b, parentId, "a-b");
      yield* activate(b, first.childId);
      const second = yield* delegate(b, c, first.childId, "b-c");
      yield* activate(c, second.childId);
      yield* sendNotice(
        c,
        second.childId,
        b.environmentId,
        first.childId,
        "C evidence",
        "c-result",
      );
      yield* awaitNotice(b, first.childId, "C evidence");
      yield* sendNotice(
        b,
        first.childId,
        a.environmentId,
        parentId,
        "B evidence including C",
        "b-result",
      );
      yield* awaitNotice(a, parentId, "B evidence including C");
      const aMessages = (yield* a.threads.getThreadRecords(parentId, ["messages"])).messages;
      const bMessages = (yield* b.threads.getThreadRecords(first.childId, ["messages"])).messages;
      expect(
        aMessages.find((message) => message.notification?.detail === "B evidence including C")
          ?.notification?.source,
      ).toEqual({ kind: "delegated_task", taskIds: [first.taskId] });
      expect(
        bMessages.find((message) => message.notification?.detail === "C evidence")?.notification
          ?.source,
      ).toEqual({ kind: "delegated_task", taskIds: [second.taskId] });
      const unrelated = yield* c.forwarding
        .call(
          caller(c, second.childId),
          OrchestratorToolkit.tools.t3_thread_send,
          a.environmentId,
          { threadId: parentId, message: "Cannot skip my parent", clientRequestId: "forbidden" },
        )
        .pipe(Effect.flip);
      expect(unrelated.code).toBe("capability_denied");
      expect(aMessages.some((message) => message.text.includes("Cannot skip my parent"))).toBe(
        false,
      );
      // A later new job on A is ancestry, not a repeated hop in this operation's route.
      yield* linkTo(b.links, a, "full-access");
      const back = yield* delegate(b, a, first.childId, "later-b-a-job");
      expect((yield* a.threads.getThreadShell(back.childId))?.projectId).toBe(a.project.id);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("persists an offline return and resumes it from stored links without a new tool call", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("resume-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("resume-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parentId = ThreadId.make("resume-parent");
      yield* seedParent(a, parentId);
      const task = yield* delegate(a, b, parentId, "resume-job");
      yield* activate(b, task.childId);
      yield* a.stopConnections;
      const pending = yield* sendNotice(
        b,
        task.childId,
        a.environmentId,
        parentId,
        "Queued while A is offline",
        "offline-notice",
      );
      expect(pending.delivery).toBe("pending");
      expect(
        (yield* a.threads.getThreadRecords(parentId, ["messages"])).messages.some(
          (message) => message.notification?.detail === "Queued while A is offline",
        ),
      ).toBe(false);
      const reconnected = yield* a.reconnect();
      yield* reconnected.peers.start;
      yield* a.orchestrator
        .streamStoredEventsFrom({
          threadId: parentId,
          afterSequence: 0,
          eventType: "message.updated",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "message.updated" &&
              stored.event.payload.notification?.detail === "Queued while A is offline",
          ),
          Stream.runHead,
          Effect.flatMap(Effect.fromOption),
        );
      const acknowledged = yield* sendNotice(
        b,
        task.childId,
        a.environmentId,
        parentId,
        "Queued while A is offline",
        "offline-notice",
      );
      expect(acknowledged.delivery).toBe("queued");
      expect(acknowledged.messageId).toBe(pending.messageId);
      expect(
        (yield* a.threads.getThreadRecords(parentId, ["messages"])).messages.filter(
          (message) => message.notification?.detail === "Queued while A is offline",
        ),
      ).toHaveLength(1);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "revalidates committed provider effects at claim and denies revoked authority before execution",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("effect-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("effect-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("effect-parent");
        yield* seedParent(a, parent);
        const executed = yield* Ref.make<ReadonlyArray<EffectOutbox.OrchestrationEffectV2>>([]);
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
          Effect.provide(
            EffectWorker.layerWithOptions({ maxAttempts: 1 }).pipe(
              Layer.provide(
                Layer.succeed(EffectWorker.OrchestrationEffectExecutorV2, {
                  execute: (effect) => Ref.update(executed, (effects) => [...effects, effect]),
                }),
              ),
              Layer.provide(Layer.succeed(PeerAuthority.PeerAuthority, b.authority)),
              Layer.provide(Layer.succeedContext(b.runtime)),
            ),
          ),
        );
        const allowed = yield* delegate(a, b, parent, "allowed-effect");
        yield* awaitAutomationPrepared(b, allowed.childId);
        yield* worker.drain();
        expect(
          (yield* Ref.get(executed)).some(
            (effect) =>
              effect.threadId === allowed.childId && effect.request.type === "provider-turn.start",
          ),
        ).toBe(true);
        yield* Ref.set(executed, []);
        const revoked = yield* delegate(a, b, parent, "revoked-effect");
        yield* awaitAutomationPrepared(b, revoked.childId);
        const checked = yield* b.authority.checkThread(revoked.childId);
        expect(checked?.ceiling.runtimeMode).toBe("full-access");
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const mapping = yield* sql<{
          effect_id: string;
        }>`SELECT p.effect_id FROM peer_effect_authority p JOIN orchestration_v2_effect_outbox e ON e.effect_id = p.effect_id WHERE e.thread_id = ${revoked.childId} AND e.effect_type = 'provider-turn.start'`;
        expect(mapping).toHaveLength(1);
        yield* a.links.unlink(b.environmentId);
        yield* worker.drain();
        expect(
          (yield* Ref.get(executed)).some(
            (effect) =>
              effect.threadId === revoked.childId && effect.request.type === "provider-turn.start",
          ),
        ).toBe(false);
        const effect = yield* Context.get(b.runtime, EffectOutbox.EffectOutboxV2).get(
          mapping[0]?.effect_id ?? "missing-effect",
        );
        expect(Option.isSome(effect) && effect.value.status).toBe("failed");
        // Unlinking also ends the link's session at the peer, so either refusal may land first.
        expect(Option.isSome(effect) && effect.value.lastError).toMatch(
          /no longer authorized|expired or was revoked/,
        );
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "retains frozen ceilings through a reopened disk database and rotated credentials and rejects a replacement generation",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("frozen-b", "B", { peerAuthority: 1 }), "disk");
        const a = yield* makeNode(descriptorOf("frozen-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("frozen-parent");
        yield* seedParent(a, parent);
        const task = yield* delegate(a, b, parent, "frozen-job");
        const original = yield* b.authority.forThread(task.childId);
        const grant = (yield* b.authority.grants)[0];
        if (!grant || !original) return yield* Effect.die("Missing persisted authority");
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "environment-resources",
          onward: true,
          preview: true,
          device: true,
        });
        // Import the first candidate's control schema, including real pair receipts.
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const receipts =
          yield* sql`SELECT rowid AS cursor, id, session_id, frame_json, answer_json FROM peer_control_frames ORDER BY rowid`;
        expect(receipts.length).toBeGreaterThan(0);
        yield* sql.withTransaction(
          Effect.gen(function* () {
            yield* sql`ALTER TABLE peer_control_frames RENAME TO peer_control_frames_fixture`;
            yield* sql`CREATE TABLE peer_control_frames (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, frame_json TEXT NOT NULL, answer_json TEXT)`;
            yield* sql`INSERT INTO peer_control_frames (rowid, id, session_id, frame_json, answer_json) SELECT rowid, id, session_id, frame_json, answer_json FROM peer_control_frames_fixture`;
            yield* sql`DROP TABLE peer_control_frames_fixture`;
          }),
        );
        const restored = yield* restoreAuthority(b);
        expect(yield* restored.forThread(task.childId)).toEqual(original);
        expect(
          yield* sql`SELECT rowid AS cursor, id, session_id, frame_json, answer_json FROM peer_control_frames ORDER BY rowid`,
        ).toEqual(receipts);
        // The existing stream already observed the old cursor. It must see new work.
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const registry = yield* McpSessionRegistry.__testing.make().pipe(
          Effect.provideService(PeerAuthority.PeerAuthority, restored),
          Effect.provide(Layer.succeedContext(b.serverContext)),
          Effect.provideService(Environment.ServerEnvironment, {
            getEnvironmentId: Effect.succeed(b.environmentId),
            getDescriptor: Ref.get(b.descriptor),
          }),
        );
        for (let i = 0; i < 2; i++) {
          const credential = yield* registry.issue({
            threadId: task.childId,
            providerInstanceId: instanceId,
            browserToolsAvailable: true,
            capabilities: new Set(["orchestration", "preview", "device"]),
          });
          expect([...(credential.config.capabilities ?? [])]).toEqual(["orchestration"]);
          yield* registry.revokeAll;
        }
        yield* linkTo(a.links, b, "full-access");
        const denied = yield* restored.checkThread(task.childId).pipe(Effect.flip);
        expect(denied.code).toBe("capability_denied");
        const replay = yield* a.remote
          .delegate(caller(a, parent), {
            task: "Return evidence",
            target: {
              environmentId: b.environmentId,
              projectId: b.project.id,
              providerInstanceId: instanceId,
              model: "gpt-5.4",
            },
            mode: "async",
            clientRequestId: "frozen-job",
          })
          .pipe(Effect.flip);
        expect(replay.code).toBe("capability_denied");
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "migrates pre-protocol linked work to a persisted created-work ceiling without new capabilities",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("legacy-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("legacy-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("legacy-source");
        yield* seedParent(a, parent);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0];
        if (!grant) return yield* Effect.die("Missing authenticated link");
        const threadId = ThreadId.make("legacy-destination-work");
        yield* b.threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make("legacy-create"),
          threadId,
          projectId: b.project.id,
          title: "Legacy child",
          modelSelection: selection,
          runtimeMode: "auto",
          interactionMode: "plan",
          branch: null,
          worktreePath: null,
          createdBy: "agent",
          creationSource: "mcp",
          linkOrigin: { sessionId: grant.sessionId, label: "A" },
        });
        const ceiling = yield* b.authority.legacyCeiling(threadId);
        expect(ceiling).toEqual({
          runtimeMode: "auto",
          interactionMode: "plan",
          resourceScope: "created-work",
          onward: false,
          capabilities: ["orchestration", "worktree", "pull-requests"],
        });
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "environment-resources",
          onward: true,
          preview: true,
          device: true,
        });
        yield* b.threads.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("legacy-mode"),
          threadId,
          runtimeMode: "full-access",
        });
        expect(yield* b.authority.legacyCeiling(threadId)).toEqual(ceiling);
        const issued = yield* b.registry.issue({
          threadId,
          providerInstanceId: instanceId,
          browserToolsAvailable: true,
          capabilities: new Set(["preview", "device"]),
        });
        expect(issued.config.capabilities?.has("preview")).toBe(false);
        expect(issued.config.capabilities?.has("device")).toBe(false);
        yield* b.threads.dispatch({
          type: "thread.interaction-mode.set",
          commandId: CommandId.make("legacy-interaction-mode"),
          threadId,
          interactionMode: "default",
        });
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("legacy-private-output-run"),
          threadId,
          messageId: MessageId.make("legacy-private-output-message"),
          text: "Fixture only",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(b, threadId);
        const fixtures = [];
        for (const modes of [
          { runtimeMode: "full-access", interactionMode: "plan" },
          { runtimeMode: "auto", interactionMode: "default" },
          { runtimeMode: "auto", interactionMode: "plan" },
        ] as const) {
          const fixture = yield* b.scheduled.upsert({
            purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
            title: `Legacy ${modes.runtimeMode}/${modes.interactionMode}`,
            prompt: "Never executed",
            enabled: false,
            schedule: { type: "webhook" },
            projectId: b.project.id,
            threadId: null,
            workspaceStrategy: { type: "root" },
            modelSelection: selection,
            ...modes,
            createdBy: "user",
            creationSource: "web",
            linkOrigin: { sessionId: grant.sessionId, label: "A" },
          });
          expect(fixture.task.webhook?.url).toBeTruthy();
          fixtures.push(fixture.task.id);
        }
        const listed = yield* nativeCall(b, threadId, "list_scheduled_tasks", {});
        expect(listed.isError, json(listed.content)).not.toBe(true);
        const summaries = yield* decodeScheduledTaskList(listed.structuredContent);
        // Lists never return webhook URLs; only creation does.
        expect(summaries.tasks.some((task) => task.webhookUrl !== undefined)).toBe(false);
        expect(summaries.tasks.map((task) => task.scheduledTaskId)).toEqual(
          expect.arrayContaining(fixtures),
        );
        const denied = yield* b.authority.checkEffect("legacy-effect", threadId).pipe(Effect.flip);
        expect(denied.code).toBe("capability_denied");
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("review: resource-scope removal must deny an already mapped effect on unrelated work", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("review-scope-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("review-scope-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("review-scope-parent");
      const target = ThreadId.make("review-scope-unrelated");
      yield* seedParent(a, parent);
      yield* seedParent(b, target);
      const active = (yield* b.threads.getThreadShell(target))!.activeRunId!;
      yield* b.threads.dispatch({
        type: "run.interrupt",
        commandId: CommandId.make("review-stop"),
        threadId: target,
        runId: active,
        holdQueue: true,
      });
      yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      const grant = (yield* b.authority.grants)[0]!;
      yield* b.authority.setGrant({ ...grant, resourceScope: "environment-resources" });
      const sent = yield* nativeCall(a, parent, "t3_thread_send", {
        environmentId: b.environmentId,
        threadId: target,
        message: "Remote command",
        mode: "auto",
        clientRequestId: "review-scope-send",
      });
      expect(sent.isError, json(sent.content)).not.toBe(true);
      const sql = Context.get(b.database, SqlClient.SqlClient);
      const rows = yield* sql<{
        effect_id: string;
      }>`SELECT p.effect_id FROM peer_effect_authority p JOIN orchestration_v2_effect_outbox e ON e.effect_id=p.effect_id WHERE e.thread_id=${target} AND e.effect_type='provider-turn.start'`;
      expect(rows).toHaveLength(1);
      yield* b.authority.setGrant({ ...grant, resourceScope: "created-work" });
      const checked = yield* Effect.result(b.authority.checkEffect(rows[0]!.effect_id, target));
      const executed = yield* Ref.make<ReadonlyArray<string>>([]);
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
        Effect.provide(
          EffectWorker.layerWithOptions({ maxAttempts: 1 }).pipe(
            Layer.provide(
              Layer.succeed(EffectWorker.OrchestrationEffectExecutorV2, {
                execute: (effect) => Ref.update(executed, (ids) => [...ids, effect.id]),
              }),
            ),
            Layer.provide(Layer.succeed(PeerAuthority.PeerAuthority, b.authority)),
            Layer.provide(Layer.succeedContext(b.runtime)),
          ),
        ),
      );
      yield* worker.drain();
      const effectId = rows[0]!.effect_id;
      expect({
        guard: checked._tag,
        executed: (yield* Ref.get(executed)).includes(effectId),
      }).toEqual({ guard: "Failure", executed: false });
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("review: queued sends must retain authority when promoted after link revocation", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("review-queue-b", "B", { peerAuthority: 1 }), "disk");
      const a = yield* makeNode(descriptorOf("review-queue-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("review-queue-parent");
      const target = ThreadId.make("review-queue-unrelated");
      yield* seedParent(a, parent);
      yield* seedParent(b, target);
      yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      const grant = (yield* b.authority.grants)[0]!;
      yield* b.authority.setGrant({ ...grant, resourceScope: "environment-resources" });
      const sent = yield* nativeCall(a, parent, "t3_thread_send", {
        environmentId: b.environmentId,
        threadId: target,
        message: "Queued remote command",
        mode: "queue",
        clientRequestId: "review-queue-send",
      });
      expect(sent.isError, json(sent.content)).not.toBe(true);
      const runs = (yield* b.threads.getThreadRecords(target, ["runs"])).runs;
      const queued = runs.find((run) => run.status === "queued")!;
      expect(queued).toBeDefined();
      yield* a.links.unlink(b.environmentId);
      const active = runs.find((run) => run.status === "running")!;
      const now = yield* DateTime.now;
      yield* b.sink.write({
        events: [
          {
            id: EventId.make("review-queue-finish"),
            type: "run.updated",
            threadId: target,
            runId: active.id,
            providerInstanceId: instanceId,
            occurredAt: now,
            payload: { ...active, status: "completed", completedAt: now },
          },
        ],
      });
      yield* b.orchestrator
        .streamStoredEventsFrom({ threadId: target, afterSequence: 0, eventType: "run.updated" })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "run.updated" &&
              stored.event.payload.id === queued.id &&
              stored.event.payload.status !== "queued",
          ),
          Stream.runHead,
          Effect.flatMap(Effect.fromOption),
        );
      // Acquire the same lock so promotion has committed its outbox effect.
      yield* b.threads.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("review-queue-barrier"),
        threadId: target,
        runtimeMode: "full-access",
      });
      const sql = Context.get(b.database, SqlClient.SqlClient);
      const effects = yield* sql<{
        effect_id: string;
      }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
      const latest = effects[0]!;
      const promoted = yield* Context.get(b.runtime, EffectOutbox.EffectOutboxV2).get(
        latest.effect_id,
      );
      expect(Option.isSome(promoted) && promoted.value.request).toEqual({
        type: "provider-turn.start",
        runId: queued.id,
      });
      const mapped =
        yield* sql`SELECT record_id FROM peer_effect_authority WHERE effect_id=${latest.effect_id}`;
      expect(mapped).toHaveLength(1);
      const reopened = yield* b.reopenDatabase;
      const persisted = yield* Context.get(reopened, SqlClient.SqlClient)<{
        record_id: string;
      }>`SELECT record_id FROM peer_run_authority WHERE run_id = ${queued.id}`;
      expect(persisted).toEqual(mapped);
      expect(
        yield* sql`SELECT record_id FROM peer_thread_authority WHERE thread_id = ${target}`,
      ).toHaveLength(0);
      const localEffect = effects.find((effect) => effect.effect_id !== latest.effect_id);
      if (!localEffect) return yield* Effect.die("Missing original local start");
      yield* b.authority.checkEffect(localEffect.effect_id, target);
      // Recovery creates a new run from its durable source without MCP intake.
      const recoveryId = RunId.make("review-queue-recovery");
      const recoveryEffect = "effect:review-queue-recovery";
      yield* b.sink.writeWithEffects({
        events: [
          {
            id: EventId.make("review-queue-recovery"),
            type: "run.created",
            threadId: target,
            runId: recoveryId,
            providerInstanceId: instanceId,
            occurredAt: now,
            payload: {
              ...queued,
              id: recoveryId,
              ordinal: queued.ordinal + 1,
              restartContinuationOfRunId: queued.id,
              status: "starting",
              queuePosition: null,
            },
          },
        ],
        effects: [
          {
            id: recoveryEffect,
            commandId: CommandId.make("review-queue-recovery"),
            threadId: target,
            request: { type: "provider-turn.start", runId: recoveryId },
          },
        ],
      });
      const recovered = yield* Effect.result(b.authority.checkEffect(recoveryEffect, target));
      expect(recovered._tag).toBe("Failure");
      const checked = yield* Effect.result(b.authority.checkEffect(latest.effect_id, target));
      const executed = yield* Ref.make<ReadonlyArray<string>>([]);
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
        Effect.provide(
          EffectWorker.layerWithOptions({ maxAttempts: 1 }).pipe(
            Layer.provide(
              Layer.succeed(EffectWorker.OrchestrationEffectExecutorV2, {
                execute: (effect) => Ref.update(executed, (ids) => [...ids, effect.id]),
              }),
            ),
            Layer.provide(Layer.succeed(PeerAuthority.PeerAuthority, b.authority)),
            Layer.provide(Layer.succeedContext(b.runtime)),
          ),
        ),
      );
      yield* worker.drain();
      expect((yield* Ref.get(executed)).includes(recoveryEffect)).toBe(false);
      expect((yield* Ref.get(executed)).includes(localEffect.effect_id)).toBe(true);
      const effectId = latest.effect_id;
      expect({
        guard: checked._tag,
        executed: (yield* Ref.get(executed)).includes(effectId),
      }).toEqual({ guard: "Failure", executed: false });
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "review: delegated launch must freeze the originating capabilities rather than the follower scope",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("review-caps-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("review-caps-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("review-caps-parent");
        yield* seedParent(a, parent);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({ ...grant, preview: true, device: true });
        const result = yield* nativeCall(a, parent, "delegate_task", {
          task: "Use the explicitly permitted tools",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          mode: "async",
          clientRequestId: "review-caps",
        });
        expect(result.isError, json(result.content)).not.toBe(true);
        const decoded = yield* decodeTaskReceipt(result.structuredContent);
        const child = yield* attachedChild(a, parent, decoded.taskId);
        const record = yield* b.authority.forThread(child);
        expect(record?.ceiling.capabilities).toEqual(
          expect.arrayContaining(["preview", "device", "worktree", "pull-requests"]),
        );
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("explicit descendant environment grants retain operation mode policy", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("policy-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("policy-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("policy-parent");
      yield* seedParent(a, parent);
      yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      const grant = (yield* b.authority.grants)[0];
      if (!grant) return yield* Effect.die("Missing grant");
      yield* b.authority.setGrant({ ...grant, resourceScope: "environment-resources" });
      const task = yield* delegate(a, b, parent, "policy-job");
      const authority = yield* b.authority.checkThread(task.childId);
      const thread = yield* b.threads.getThreadShell(task.childId);
      if (!authority || !thread) return yield* Effect.die("Missing descendant authority");
      for (const [runtimeMode, interactionMode, resourceScope, allowed] of [
        ["full-access", "default", "environment-resources", true],
        ["auto", "default", "environment-resources", false],
        ["full-access", "plan", "environment-resources", false],
        ["full-access", "default", "created-work", false],
      ] as const) {
        yield* b.authority.setGrant({ ...grant, resourceScope });
        const scoped = { ...caller(b, task.childId), authority };
        const result = yield* Effect.result(
          assertNotLinked(
            { scope: scoped, caller: thread, limits: { runtimeMode, interactionMode } },
            "change environment settings",
          ).pipe(Effect.provideService(PeerAuthority.PeerAuthority, b.authority)),
        );
        expect(result._tag === "Success").toBe(allowed);
      }
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("a full-access link starts with every grant on and a narrower link with none", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("default-grants-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("default-grants-a", "A", { peerAuthority: 1 }));
      const c = yield* makeNode(descriptorOf("default-grants-c", "C", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      yield* linkTo(c.links, b, "auto");
      for (const source of [a, c]) {
        const parent = ThreadId.make(`default-grants-parent-${source.environmentId}`);
        yield* seedParent(source, parent);
        yield* source.forwarding.call(
          caller(source, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
      }
      const grants = yield* b.authority.grants;
      expect(grants.find((grant) => grant.environmentId === a.environmentId)).toMatchObject(
        uniformPeerGrant(true),
      );
      expect(grants.find((grant) => grant.environmentId === c.environmentId)).toMatchObject(
        uniformPeerGrant(false),
      );
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("launch capabilities never acquire missing initial preview or device consent", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("caps-narrow-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("caps-narrow-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("caps-narrow-parent");
      yield* seedParent(a, parent);
      yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      const grant = (yield* b.authority.grants)[0];
      if (!grant) return yield* Effect.die("Missing grant");
      yield* b.authority.setGrant({ ...grant, preview: true, device: true });
      const result = yield* nativeCall(
        a,
        parent,
        "delegate_task",
        {
          task: "Keep the accepted narrow capabilities",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          mode: "async",
          clientRequestId: "caps-narrow-job",
        },
        new Set(["orchestration"]),
      );
      expect(result.isError, json(result.content)).not.toBe(true);
      const receipt = yield* decodeTaskReceipt(result.structuredContent);
      const child = yield* attachedChild(a, parent, receipt.taskId);
      const original = yield* b.authority.forThread(child);
      expect(original?.ceiling.capabilities).not.toContain("preview");
      expect(original?.ceiling.capabilities).not.toContain("device");
      yield* b.registry.revokeAll;
      const rotated = yield* b.registry.issue({
        threadId: child,
        providerInstanceId: instanceId,
        capabilities: new Set(["preview", "device"]),
      });
      expect(rotated.config.capabilities?.has("preview")).toBe(false);
      expect(rotated.config.capabilities?.has("device")).toBe(false);
      const source = yield* a.threads.getThreadRecords(parent, ["subagents"]);
      expect(
        source.subagents.find((task) => task.id === receipt.taskId)?.remoteChild?.launch
          ?.capabilities,
      ).not.toContain("preview");
      expect(
        source.subagents.find((task) => task.id === receipt.taskId)?.remoteChild?.launch
          ?.capabilities,
      ).not.toContain("device");
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "origin validation expires at the exact grant boundary and leaves no transient history",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("expiry-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("expiry-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("expiry-parent");
        yield* seedParent(a, parent);
        yield* Effect.forEach(
          Array.from({ length: 12 }),
          () =>
            a.forwarding.call(
              caller(a, parent),
              ProjectToolkit.tools.t3_project_list,
              b.environmentId,
              {},
            ),
          { concurrency: 4 },
        );
        // Calls store the expiry the peer reports, so read the boundary after them.
        const linked = yield* a.links.get(b.environmentId);
        if (Option.isNone(linked)) return yield* Effect.die("Missing link");
        const link = linked.value;
        for (const node of [a, b]) {
          const sql = Context.get(node.database, SqlClient.SqlClient);
          const frames =
            yield* sql`SELECT id FROM peer_control_frames WHERE json_extract(frame_json, '$.body.type') = 'validate'`;
          expect(frames).toHaveLength(0);
        }
        const envelope = yield* a.authority.prepare(
          caller(a, parent),
          b.environmentId,
          link.launchIdentity,
          "t3_project_list",
          {},
          { runtimeMode: "full-access", interactionMode: "default" },
          undefined,
          true,
        );
        const clock = yield* Clock.Clock;
        const expiry = DateTime.toEpochMillis(link.expiresAt);
        for (const [now, expected] of [
          [expiry - 1, true],
          [expiry, false],
        ] as const) {
          const result = yield* a.authority
            .process(b.environmentId, link.launchIdentity, {
              id: "expiry-check",
              body: { type: "validate", envelope },
            })
            .pipe(
              Effect.provideService(Clock.Clock, {
                currentTimeMillis: Effect.succeed(now),
                currentTimeMillisUnsafe: () => now,
                currentTimeNanos: clock.currentTimeNanos,
                currentTimeNanosUnsafe: () => clock.currentTimeNanosUnsafe(),
                monotonicTimeNanos: clock.monotonicTimeNanos,
                monotonicTimeNanosUnsafe: () => clock.monotonicTimeNanosUnsafe(),
                sleep: (duration) => clock.sleep(duration),
              }),
            );
          expect(result.result.ok).toBe(expected);
        }
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "round2: a peer-owned run on an ordinary thread retains authority for subsequent tools",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("r2-run-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("r2-run-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("r2-run-parent");
        const target = ThreadId.make("r2-existing-target");
        const unrelated = ThreadId.make("r2-other-local-thread");
        yield* seedParent(a, parent);
        yield* seedParent(b, target, undefined, undefined, { unscoped: true });
        yield* seedParent(b, unrelated);
        const cached = yield* b.registry.issue({
          threadId: target,
          providerInstanceId: instanceId,
          capabilities: new Set(["orchestration", "preview", "device"]),
        });
        expect(cached.config.capabilities?.has("preview")).toBe(true);
        const active = (yield* b.threads.getThreadShell(target))!.activeRunId!;
        yield* b.threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("r2-stop-target"),
          threadId: target,
          runId: active,
          holdQueue: true,
        });
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "environment-resources",
          onward: true,
          preview: true,
          device: true,
        });
        const intake = yield* nativeCall(
          a,
          parent,
          "t3_thread_send",
          {
            environmentId: b.environmentId,
            threadId: target,
            message: "Start remote-owned run",
            mode: "auto",
            clientRequestId: "r2-run-owner",
          },
          new Set(["orchestration"]),
        );
        expect(intake.isError, json(intake.content)).not.toBe(true);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const mappings = yield* sql<{
          effect_id: string;
        }>`SELECT p.effect_id FROM peer_effect_authority p JOIN orchestration_v2_effect_outbox e ON p.effect_id=e.effect_id WHERE e.thread_id=${target} AND e.effect_type='provider-turn.start'`;
        expect(mappings).toHaveLength(1);
        // The real effect guard accepts the intact grant before the external adapter starts the run.
        yield* b.authority.checkEffect(mappings[0]!.effect_id, target);
        const startingOwner = yield* b.authority.forThread(target);
        expect(startingOwner?.ceiling.capabilities).not.toContain("preview");
        expect(startingOwner?.ceiling.capabilities).not.toContain("device");
        const run = yield* activate(b, target);
        const owners = yield* sql`SELECT record_id FROM peer_run_authority WHERE run_id=${run}`;
        expect(owners).toHaveLength(1);
        expect(
          yield* sql`SELECT record_id FROM peer_thread_authority WHERE thread_id = ${target}`,
        ).toHaveLength(0);
        const issued = yield* b.registry.issue({
          threadId: target,
          providerInstanceId: instanceId,
          capabilities: new Set(["orchestration", "preview", "device"]),
        });
        const preview = issued.config.capabilities?.has("preview") === true;
        const device = issued.config.capabilities?.has("device") === true;
        const resolvedCached = yield* b.registry.resolve(
          cached.config.authorizationHeader.replace(/^Bearer\s+/, ""),
        );
        expect(resolvedCached?.authority?.id).toBe((yield* b.authority.forThread(target))?.id);
        expect(resolvedCached?.capabilities.has("preview")).toBe(false);
        expect(resolvedCached?.capabilities.has("device")).toBe(false);
        // Local top-level creation and delegated child creation both retain the run owner.
        const created = yield* nativeCall(
          b,
          target,
          "create_threads",
          {
            threads: [
              {
                title: "Run-owned local child",
                prompt: "Keep the accepted scope",
                target: { providerInstanceId: instanceId, model: "gpt-5.4" },
              },
            ],
            clientRequestId: "r2-local-created",
          },
          undefined,
          cached,
        );
        expect(created.isError, json(created.content)).not.toBe(true);
        const children = (yield* decodeCreatedThreads(created.structuredContent)).threads;
        const child = children[0]?.threadId;
        if (!child) return yield* Effect.die("Missing run-owned local child");
        const delegated = yield* nativeCall(
          b,
          target,
          "delegate_task",
          {
            task: "Keep delegated scope",
            mode: "async",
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
            target: { providerInstanceId: instanceId, model: "gpt-5.4" },
            clientRequestId: "r2-local-delegated",
          },
          undefined,
          cached,
        );
        expect(delegated.isError, json(delegated.content)).not.toBe(true);
        const delegatedTask = yield* decodeTaskReceipt(delegated.structuredContent);
        const localChild = (yield* b.threads.getThreadRecords(target, [
          "subagents",
        ])).subagents.find((task) => task.id === delegatedTask.taskId)?.childThreadId;
        if (!localChild) return yield* Effect.die("Missing delegated local child");
        for (const id of [child, localChild]) {
          expect((yield* b.authority.forThread(id))?.id).toBe(resolvedCached?.authority?.id);
          const issuedChild = yield* b.registry.issue({
            threadId: id,
            providerInstanceId: instanceId,
            capabilities: new Set(["preview", "device"]),
          });
          expect(issuedChild.config.capabilities?.has("preview")).toBe(false);
          expect(issuedChild.config.capabilities?.has("device")).toBe(false);
        }
        // An onward launch uses this run's originating chain, never B's cached wide token.
        const c = yield* makeNode(descriptorOf("r2-run-c", "C", { peerAuthority: 1 }));
        yield* linkTo(b.links, c, "full-access");
        const onward = yield* nativeCall(
          b,
          target,
          "t3_thread_launch",
          {
            environmentId: c.environmentId,
            projectId: c.project.id,
            title: "Run-owned onward",
            message: "Keep the source ceiling",
            modelSelection: selection,
            clientRequestId: "r2-onward",
          },
          undefined,
          cached,
        );
        expect(onward.isError, json(onward.content)).not.toBe(true);
        const onwardChild = (yield* decodeLaunchReceipt(onward.structuredContent)).threadId;
        expect((yield* c.authority.forThread(onwardChild))?.ceiling.capabilities).not.toContain(
          "preview",
        );
        expect((yield* c.authority.forThread(onwardChild))?.ceiling.capabilities).not.toContain(
          "device",
        );
        yield* b.authority.setGrant({ ...grant, resourceScope: "created-work", onward: true });
        const ownedMutation = yield* nativeCall(a, parent, "t3_thread_update", {
          environmentId: b.environmentId,
          threadId: localChild,
          action: "rename",
          title: "Verified created descendant",
        });
        expect(ownedMutation.isError, json(ownedMutation.content)).not.toBe(true);
        expect((yield* b.threads.getThreadShell(localChild))?.title).toBe(
          "Verified created descendant",
        );
        expect((yield* Effect.result(b.authority.checkThread(target)))._tag).toBe("Failure");
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "environment-resources",
          onward: true,
        });
        yield* a.links.unlink(b.environmentId);
        // The currently active remote-owned run should now fail its next native MCP mutation.
        const sent = yield* nativeCall(
          b,
          target,
          "t3_thread_send",
          {
            threadId: unrelated,
            message: "Forbidden after originating link revocation",
            mode: "queue",
            clientRequestId: "r2-escape",
          },
          undefined,
          cached,
        );
        const records = yield* b.threads.getThreadRecords(unrelated, ["messages"]);
        expect({
          denied: sent.isError === true,
          forbiddenMessageCommitted: records.messages.some(
            (m) => m.text === "Forbidden after originating link revocation",
          ),
          preview,
          device,
        }).toEqual({
          denied: true,
          forbiddenMessageCommitted: false,
          preview: false,
          device: false,
        });
        const rotated = yield* b.registry.issue({
          threadId: target,
          providerInstanceId: instanceId,
          capabilities: new Set(["preview", "device"]),
        });
        expect(rotated.config.capabilities?.has("preview")).toBe(false);
        expect(rotated.config.capabilities?.has("device")).toBe(false);
        const deniedFresh = yield* nativeCall(
          b,
          target,
          "t3_thread_send",
          {
            threadId: unrelated,
            message: "Forbidden rotated credential",
            mode: "queue",
            clientRequestId: "r2-rotated",
          },
          undefined,
          rotated,
        );
        expect(deniedFresh.isError).toBe(true);
        expect((yield* Effect.result(c.authority.checkThread(onwardChild)))._tag).toBe("Failure");
        // A new local run is a new local owner, while the children retain their creation owner.
        yield* b.threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("r2-end-peer-run"),
          threadId: target,
          runId: run,
          holdQueue: true,
        });
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("r2-local-run"),
          threadId: target,
          messageId: MessageId.make("r2-local-run"),
          text: "User local work",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(b, target);
        expect(yield* b.authority.forThread(target)).toBeUndefined();
        const localScope = yield* b.registry.resolve(
          cached.config.authorizationHeader.replace(/^Bearer\s+/, ""),
        );
        expect(localScope?.authority).toBeUndefined();
        expect(localScope?.capabilities.has("preview")).toBe(true);
        const localSend = yield* nativeCall(
          b,
          target,
          "t3_thread_send",
          {
            threadId: unrelated,
            message: "Permitted subsequent local run",
            mode: "queue",
            clientRequestId: "r2-local-send",
          },
          undefined,
          cached,
        );
        expect(localSend.isError, json(localSend.content)).not.toBe(true);
        expect(
          (yield* b.threads.getThreadRecords(unrelated, ["messages"])).messages.some(
            (message) => message.text === "Permitted subsequent local run",
          ),
        ).toBe(true);
        const oldPeerScope = yield* b.registry.resolve(
          rotated.config.authorizationHeader.replace(/^Bearer\s+/, ""),
        );
        expect(oldPeerScope?.authority).toBeUndefined();
        expect(oldPeerScope?.capabilities.has("preview")).toBe(false);
        const oldPeerLocal = yield* nativeCall(
          b,
          target,
          "t3_thread_send",
          {
            threadId: unrelated,
            message: "Local run with the bounded old credential",
            mode: "queue",
            clientRequestId: "r2-bounded-local",
          },
          undefined,
          rotated,
        );
        expect(oldPeerLocal.isError, json(oldPeerLocal.content)).not.toBe(true);
        for (const id of [child, localChild]) {
          expect((yield* b.authority.forThread(id))?.id).toBe(resolvedCached?.authority?.id);
          expect((yield* Effect.result(b.authority.checkThread(id)))._tag).toBe("Failure");
        }
        expect(
          yield* sql`SELECT record_id FROM peer_thread_authority WHERE thread_id=${target}`,
        ).toHaveLength(0);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "round2: registered schedule mutations require the acting descendant's current full default modes",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("r2-policy-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("r2-policy-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("r2-policy-parent");
        yield* seedParent(a, parent);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0];
        if (!grant) return yield* Effect.die("Missing policy grant");
        yield* b.authority.setGrant({ ...grant, resourceScope: "environment-resources" });
        const observed: Array<{
          allowed: boolean;
          create: boolean;
          update: boolean;
          remove: boolean;
        }> = [];
        for (const [key, runtimeMode, interactionMode, lower, allowed] of [
          ["auto", "auto", "default", false, false],
          ["plan", "full-access", "plan", false, false],
          ["lower-auto", "auto", "default", true, false],
          ["lower-plan", "full-access", "plan", true, false],
          ["full", "full-access", "default", false, true],
          ["created", "full-access", "default", false, false],
        ] as const) {
          yield* b.authority.setGrant({
            ...grant,
            resourceScope: key === "created" ? "created-work" : "environment-resources",
          });
          const launched = yield* nativeCall(a, parent, "delegate_task", {
            task: "Check schedule operation policy",
            mode: "async",
            clientRequestId: `r2-policy-${key}`,
            runtimeMode: lower ? "full-access" : runtimeMode,
            interactionMode: lower ? "default" : interactionMode,
            target: {
              environmentId: b.environmentId,
              projectId: b.project.id,
              providerInstanceId: instanceId,
              model: "gpt-5.4",
            },
          });
          expect(launched.isError, json(launched.content)).not.toBe(true);
          const receipt = yield* decodeTaskReceipt(launched.structuredContent);
          const child = yield* attachedChild(a, parent, receipt.taskId);
          yield* activate(b, child);
          const authority = yield* b.authority.forThread(child);
          expect(authority?.ceiling.runtimeMode).toBe("full-access");
          expect(authority?.ceiling.interactionMode).toBe("default");
          if (lower) {
            yield* b.threads.dispatch({
              type: "thread.runtime-mode.set",
              commandId: CommandId.make(`r2-policy-runtime-${key}`),
              threadId: child,
              runtimeMode,
            });
            yield* b.threads.dispatch({
              type: "thread.interaction-mode.set",
              commandId: CommandId.make(`r2-policy-interaction-${key}`),
              threadId: child,
              interactionMode,
            });
          }
          const fixture = yield* b.scheduled.upsert({
            purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
            title: `fixture-${key}`,
            prompt: "Not executed",
            enabled: false,
            schedule: { type: "interval", everyMs: 60000 },
            projectId: b.project.id,
            threadId: null,
            workspaceStrategy: { type: "root" },
            modelSelection: selection,
            runtimeMode: "approval-required",
            interactionMode: "plan",
            createdBy: "user",
            creationSource: "web",
          });
          const created = yield* nativeCall(b, child, "schedule_task", {
            purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
            title: `created-${key}`,
            prompt: "Not executed",
            enabled: false,
            schedule: { type: "interval", everyMs: 60000 },
            bindToCurrentThread: false,
            clientRequestId: `r2-schedule-${key}`,
          });
          const updated = yield* nativeCall(b, child, "update_scheduled_task", {
            purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
            scheduledTaskId: fixture.task.id,
            title: `updated-${key}`,
          });
          const removed = yield* nativeCall(b, child, "delete_scheduled_task", {
            scheduledTaskId: fixture.task.id,
          });
          const stored = (yield* b.scheduled.list()).tasks;
          observed.push({
            allowed,
            create: stored.some((task) => task.title === `created-${key}`),
            update: updated.isError !== true,
            remove: !stored.some((task) => task.id === fixture.task.id),
          });
          expect(created.isError !== true, json(created.content)).toBe(allowed);
          expect(removed.isError !== true, json(removed.content)).toBe(allowed);
          if (!allowed)
            expect(stored.find((task) => task.id === fixture.task.id)?.title).toBe(
              `fixture-${key}`,
            );
        }
        expect(observed).toEqual(
          [false, false, false, false, true, false].map((allowed) => ({
            allowed,
            create: allowed,
            update: allowed,
            remove: allowed,
          })),
        );
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("round2: existing jobs and incoming runs retain both ceilings and live owners", () =>
  Effect.scoped(
    Effect.gen(function* () {
      for (const wideJob of [false, true]) {
        const b = yield* makeNode(
          descriptorOf(`joint-b-${wideJob}`, "B", { peerAuthority: 1 }),
          "disk",
        );
        const a = yield* makeNode(descriptorOf(`joint-a-${wideJob}`, "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make(`joint-parent-${wideJob}`);
        yield* seedParent(a, parent);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0];
        if (!grant) return yield* Effect.die("Missing grant");
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "environment-resources",
          preview: true,
          device: true,
        });
        const narrow = new Set(["orchestration"] as const);
        const wide = new Set(["orchestration", "preview", "device"] as const);
        const launched = yield* nativeCall(
          a,
          parent,
          "delegate_task",
          {
            task: "Retain the original job",
            mode: "async",
            target: {
              environmentId: b.environmentId,
              projectId: b.project.id,
              providerInstanceId: instanceId,
              model: "gpt-5.4",
            },
            clientRequestId: "joint-original",
          },
          wideJob ? wide : narrow,
        );
        expect(launched.isError, json(launched.content)).not.toBe(true);
        const task = yield* decodeTaskReceipt(launched.structuredContent);
        const child = yield* attachedChild(a, parent, task.taskId);
        const original = yield* b.authority.forThread(child);
        if (!original || !("envelope" in original))
          return yield* Effect.die("Missing interactive creation authority");
        yield* activate(b, child);
        const old = (yield* b.threads.getThreadRecords(child, ["runs"])).runs.find(
          (run) => run.status === "running",
        );
        if (!old) return yield* Effect.die("Missing executed run");
        yield* b.sink.write({
          events: [
            {
              id: EventId.make("joint-finish"),
              type: "run.updated",
              threadId: child,
              runId: old.id,
              providerInstanceId: instanceId,
              occurredAt: yield* DateTime.now,
              payload: { ...old, status: "completed", completedAt: yield* DateTime.now },
            },
          ],
        });
        const sent = yield* nativeCall(
          a,
          parent,
          "t3_thread_send",
          {
            environmentId: b.environmentId,
            threadId: child,
            message: "New prompt, same job",
            mode: "auto",
            clientRequestId: "joint-send",
          },
          wideJob ? narrow : wide,
        );
        expect(sent.isError, json(sent.content)).not.toBe(true);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const effects = yield* sql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        if (!effects[0]) return yield* Effect.die("Missing start effect");
        yield* b.authority.checkEffect(effects[0].effect_id, child);
        yield* activate(b, child);
        const issued = yield* b.registry.issue({
          threadId: child,
          providerInstanceId: instanceId,
          capabilities: wide,
        });
        expect(issued.config.capabilities?.has("preview")).toBe(false);
        expect(issued.config.capabilities?.has("device")).toBe(false);
        const compound = yield* b.authority.checkThread(child);
        if (!compound) return yield* Effect.die("Missing execution authority");
        const restored = yield* restoreAuthority(b);
        expect(yield* restored.forThread(child)).toEqual(compound);
        const restoredRegistry = yield* McpSessionRegistry.__testing.make().pipe(
          Effect.provideService(PeerAuthority.PeerAuthority, restored),
          Effect.provide(Layer.succeedContext(b.serverContext)),
          Effect.provideService(Environment.ServerEnvironment, {
            getEnvironmentId: Effect.succeed(b.environmentId),
            getDescriptor: Ref.get(b.descriptor),
          }),
        );
        const afterRestart = yield* restoredRegistry.issue({
          threadId: child,
          providerInstanceId: instanceId,
          capabilities: wide,
        });
        expect(afterRestart.config.capabilities?.has("preview")).toBe(false);
        expect(afterRestart.config.capabilities?.has("device")).toBe(false);
        if (compound.context !== undefined) {
          const { context: _context, ...legacyView } = compound;
          const alias = `legacy-reader:${compound.id}`;
          yield* sql`INSERT INTO peer_authority_records (id,record_json) VALUES (${alias},${json({ ...legacyView, id: alias })})`;
          yield* sql`INSERT INTO peer_effect_authority (effect_id,record_id) VALUES ('joint-legacy-effect',${alias})`;
          expect(
            (yield* Effect.result(b.authority.checkEffect("joint-legacy-effect", child)))._tag,
          ).toBe("Failure");
        }
        const descendants = yield* nativeCall(b, child, "create_threads", {
          threads: [
            {
              prompt: "Keep both ceilings",
              target: { providerInstanceId: instanceId, model: "gpt-5.4" },
            },
          ],
          clientRequestId: "joint-descendant",
        });
        expect(descendants.isError, json(descendants.content)).not.toBe(true);
        const descendant = (yield* decodeCreatedThreads(descendants.structuredContent)).threads[0]
          ?.threadId;
        if (!descendant) return yield* Effect.die("Missing descendant");
        expect((yield* b.authority.forThread(descendant))?.ceiling.capabilities).not.toContain(
          "preview",
        );
        const returned = yield* sendNotice(
          b,
          child,
          a.environmentId,
          parent,
          "Joint job returns to its original parent",
          "joint-return",
        );
        expect(returned.threadId).toBe(parent);
        const notice = yield* awaitNotice(a, parent, "Joint job returns to its original parent");
        if (notice.event.type !== "message.updated")
          return yield* Effect.die("Missing original-pair notice");
        expect(notice.event.payload.notification?.source).toMatchObject({
          kind: "delegated_task",
          taskIds: [task.taskId],
        });
        const source = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs.find(
          (run) => run.status === "running",
        );
        if (!source) return yield* Effect.die("Missing source run");
        yield* a.sink.write({
          events: [
            {
              id: EventId.make("joint-source-finish"),
              type: "run.updated",
              threadId: parent,
              runId: source.id,
              providerInstanceId: instanceId,
              occurredAt: yield* DateTime.now,
              payload: { ...source, status: "completed", completedAt: yield* DateTime.now },
            },
          ],
        });
        const stillValid = yield* a.authority.process(b.environmentId, original.peer.generation, {
          id: "joint-creation-still-valid",
          body: { type: "validate", envelope: original.envelope },
        });
        expect(stillValid.result.ok).toBe(true);
        // The delegating parent's own follow-up continues the active delegated job after its turn
        // ends while keeping both ceilings intersected.
        expect((yield* b.authority.checkThread(child))?.ceiling.capabilities).not.toContain(
          "preview",
        );
        expect((yield* b.authority.checkThread(child))?.ceiling.capabilities).not.toContain(
          "device",
        );
        // An independent non-parent contributor still binds the run to that contributor's live run.
        const contributor = ThreadId.make(`joint-contributor-${wideJob}`);
        yield* seedParent(a, contributor);
        const activeChild = (yield* b.threads.getThreadRecords(child, ["runs"])).runs.find(
          (run) => run.status === "running",
        );
        if (!activeChild) return yield* Effect.die("Missing active child run");
        yield* b.sink.write({
          events: [
            {
              id: EventId.make("joint-child-finish-before-contributor"),
              type: "run.updated",
              threadId: child,
              runId: activeChild.id,
              providerInstanceId: instanceId,
              occurredAt: yield* DateTime.now,
              payload: { ...activeChild, status: "completed", completedAt: yield* DateTime.now },
            },
          ],
        });
        const otherSent = yield* nativeCall(
          a,
          contributor,
          "t3_thread_send",
          {
            environmentId: b.environmentId,
            threadId: child,
            message: "Independent contributor prompt",
            mode: "auto",
            clientRequestId: "joint-contributor-send",
          },
          wideJob ? narrow : wide,
        );
        expect(otherSent.isError, json(otherSent.content)).not.toBe(true);
        yield* activate(b, child);
        const otherDescendants = yield* nativeCall(b, child, "create_threads", {
          threads: [
            {
              prompt: "Keep independent contributor live check",
              target: { providerInstanceId: instanceId, model: "gpt-5.4" },
            },
          ],
          clientRequestId: "joint-contributor-descendant",
        });
        expect(otherDescendants.isError, json(otherDescendants.content)).not.toBe(true);
        const otherDescendant = (yield* decodeCreatedThreads(otherDescendants.structuredContent))
          .threads[0]?.threadId;
        if (!otherDescendant) return yield* Effect.die("Missing contributor descendant");
        const contributorRun = (yield* a.threads.getThreadRecords(contributor, ["runs"])).runs.find(
          (run) => run.status === "running",
        );
        if (!contributorRun) return yield* Effect.die("Missing contributor run");
        yield* a.sink.write({
          events: [
            {
              id: EventId.make("joint-contributor-finish"),
              type: "run.updated",
              threadId: contributor,
              runId: contributorRun.id,
              providerInstanceId: instanceId,
              occurredAt: yield* DateTime.now,
              payload: { ...contributorRun, status: "completed", completedAt: yield* DateTime.now },
            },
          ],
        });
        const forbidden = yield* nativeCall(b, child, "t3_thread_send", {
          threadId: child,
          message: "Forbidden after contributor ended",
          mode: "queue",
          clientRequestId: "joint-forbidden",
        });
        const messages = (yield* b.threads.getThreadRecords(child, ["messages"])).messages;
        expect({
          denied: forbidden.isError === true,
          committed: messages.some(
            (message) => message.text === "Forbidden after contributor ended",
          ),
        }).toEqual({ denied: true, committed: false });
        expect((yield* Effect.result(b.authority.checkThread(otherDescendant)))._tag).toBe(
          "Failure",
        );
      }
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "round2: a modern run on imported work intersects its live owner with the frozen legacy ceiling",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("legacy-run-b", "B", { peerAuthority: 1 }), "disk");
        const a = yield* makeNode(descriptorOf("legacy-run-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("legacy-run-parent");
        yield* seedParent(a, parent);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0];
        if (!grant) return yield* Effect.die("Missing legacy grant");
        const legacySource = yield* makeNode(
          descriptorOf("legacy-original-source", "Original", { peerAuthority: 1 }),
        );
        yield* linkTo(legacySource.links, b, "full-access");
        const legacyParent = ThreadId.make("legacy-original-parent");
        yield* seedParent(legacySource, legacyParent);
        yield* legacySource.forwarding.call(
          caller(legacySource, legacyParent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const originalGrant = (yield* b.authority.grants).find(
          (candidate) => candidate.environmentId === legacySource.environmentId,
        );
        if (!originalGrant) return yield* Effect.die("Missing independent legacy grant");
        const target = ThreadId.make("legacy-run-target");
        yield* b.threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make("legacy-run-create"),
          threadId: target,
          projectId: b.project.id,
          title: "Imported linked work",
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "agent",
          creationSource: "mcp",
          linkOrigin: { sessionId: originalGrant.sessionId, label: "Legacy link" },
        });
        expect((yield* b.authority.legacyCeiling(target))?.capabilities).not.toContain("preview");
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "environment-resources",
          preview: true,
          device: true,
        });
        const sent = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: target,
          message: "Modern contribution to imported work",
          clientRequestId: "legacy-run-send",
        });
        expect(sent.isError, json(sent.content)).not.toBe(true);
        yield* activate(b, target);
        const issued = yield* b.registry.issue({
          threadId: target,
          providerInstanceId: instanceId,
          capabilities: new Set(["preview", "device"]),
        });
        expect(issued.config.capabilities?.has("preview")).toBe(false);
        expect(issued.config.capabilities?.has("device")).toBe(false);
        const restored = yield* restoreAuthority(b);
        const restoredContext = yield* restored.forThread(target);
        if (restoredContext !== undefined) {
          if (!("resourceSessionId" in restoredContext))
            return yield* Effect.die("Missing legacy resource owner");
          expect(restoredContext.resourceSessionId).toBe(originalGrant.sessionId);
          expect(restoredContext.ceiling.capabilities).not.toContain("preview");
        }
        const created = yield* nativeCall(b, target, "create_threads", {
          threads: [
            {
              prompt: "Keep legacy and current ownership",
              target: { providerInstanceId: instanceId, model: "gpt-5.4" },
            },
          ],
          clientRequestId: "legacy-run-child",
        });
        expect(created.isError, json(created.content)).not.toBe(true);
        const child = (yield* decodeCreatedThreads(created.structuredContent)).threads[0]?.threadId;
        if (!child) return yield* Effect.die("Missing imported-work child");
        yield* a.links.unlink(b.environmentId);
        const denied = yield* nativeCall(b, target, "t3_thread_send", {
          threadId: target,
          message: "Forbidden imported run after unlink",
          mode: "queue",
          clientRequestId: "legacy-run-denied",
        });
        expect(denied.isError).toBe(true);
        expect(
          (yield* b.threads.getThreadRecords(target, ["messages"])).messages.some(
            (message) => message.text === "Forbidden imported run after unlink",
          ),
        ).toBe(false);
        expect((yield* Effect.result(b.authority.checkThread(child)))._tag).toBe("Failure");
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live.each(["auto", "steer", "restart", "restart-only"] as const)(
  "accepted active %s input preserves contributor authority",
  (mode) =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf(`r3-${mode}-b`, "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf(`r3-${mode}-a`, "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make(`r3-${mode}-source`);
        const target = ThreadId.make(`r3-${mode}-target`);
        const unrelated = ThreadId.make(`r3-${mode}-unrelated`);
        yield* seedParent(a, parent);
        yield* seedParent(b, target, undefined, undefined, { unscoped: true });
        yield* seedParent(b, unrelated);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "environment-resources",
          preview: true,
          device: true,
        });
        yield* activeProvider(
          b,
          target,
          mode === "restart-only"
            ? {
                ...CodexProviderCapabilitiesV2,
                turns: { ...CodexProviderCapabilitiesV2.turns, supportsActiveSteering: false },
              }
            : CodexProviderCapabilitiesV2,
        );
        const sent = yield* nativeCall(
          a,
          parent,
          "t3_thread_send",
          {
            environmentId: b.environmentId,
            threadId: target,
            message: "Incoming peer instruction",
            mode: mode === "restart-only" ? "auto" : mode,
            clientRequestId: `r3-${mode}-incoming`,
          },
          new Set(["orchestration"]),
        );
        expect(sent.isError, json(sent.content)).not.toBe(true);
        const after = yield* b.orchestrator.getThreadProjection(target);
        expect(after.runs).toHaveLength(1);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const effects = yield* sql<{
          effect_id: string;
          effect_type: string;
        }>`SELECT effect_id,effect_type FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type=${mode === "auto" || mode === "steer" ? "provider-turn.steer" : "provider-turn.restart"}`;
        expect(effects).toHaveLength(1);
        yield* b.authority.checkEffect(effects[0]!.effect_id, target);
        const executed = yield* Ref.make<ReadonlyArray<string>>([]);
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
          Effect.provide(
            EffectWorker.layerWithOptions({ maxAttempts: 1 }).pipe(
              Layer.provide(
                Layer.succeed(EffectWorker.OrchestrationEffectExecutorV2, {
                  execute: (effect) => Ref.update(executed, (ids) => [...ids, effect.id]),
                }),
              ),
              Layer.provide(Layer.succeed(PeerAuthority.PeerAuthority, b.authority)),
              Layer.provide(Layer.succeedContext(b.runtime)),
            ),
          ),
        );
        yield* worker.drain();
        expect((yield* Ref.get(executed)).includes(effects[0]!.effect_id)).toBe(true);
        const credential = yield* b.registry.issue({
          threadId: target,
          providerInstanceId: instanceId,
          capabilities: new Set(["orchestration", "preview", "device"]),
        });
        const owner = yield* b.authority.forThread(target);
        yield* a.links.unlink(b.environmentId);
        const forbidden = yield* nativeCall(
          b,
          target,
          "t3_thread_send",
          {
            threadId: unrelated,
            message: "Forbidden after active contributor unlink",
            mode: "queue",
            clientRequestId: `r3-${mode}-escape`,
          },
          undefined,
          credential,
        );
        const messages = (yield* b.threads.getThreadRecords(unrelated, ["messages"])).messages;
        expect({
          owner: owner !== undefined,
          preview: credential.config.capabilities?.has("preview"),
          device: credential.config.capabilities?.has("device"),
          denied: forbidden.isError === true,
          committed: messages.some((m) => m.text === "Forbidden after active contributor unlink"),
        }).toEqual({ owner: true, preview: false, device: false, denied: true, committed: false });
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live.each([
  { revoked: "first", reversed: false },
  { revoked: "last", reversed: false },
  { revoked: "first", reversed: true },
  { revoked: "last", reversed: true },
] as const)(
  "round4 resource conjunction after $revoked revocation, reverse sources $reversed",
  ({ revoked, reversed }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf(`multi-${revoked}-b`, "B", { peerAuthority: 1 }),
          "disk",
        );
        const a = yield* makeNode(descriptorOf(`multi-${revoked}-a`, "A", { peerAuthority: 1 }));
        const d = yield* makeNode(descriptorOf(`multi-${revoked}-d`, "D", { peerAuthority: 1 }));
        const c = yield* makeNode(descriptorOf(`multi-${revoked}-c`, "C", { peerAuthority: 1 }));
        yield* linkTo(b.links, c, "full-access");
        const target = ThreadId.make(`multi-${revoked}-target`);
        const unrelated = ThreadId.make(`multi-${revoked}-local`);
        yield* seedParent(b, target);
        yield* seedParent(b, unrelated);
        const run = yield* activeProvider(b, target);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const cached = yield* b.registry.issue({
          threadId: target,
          providerInstanceId: instanceId,
          capabilities: new Set(["orchestration", "preview", "device"]),
        });
        const sources = reversed ? [d, a] : [a, d];
        for (const node of sources) {
          const caps =
            node === a
              ? new Set(["orchestration", "device"] as const)
              : new Set(["orchestration", "preview"] as const);
          yield* linkTo(node.links, b, "full-access");
          const parent = ThreadId.make(`multi-${node.environmentId}-source`);
          yield* seedParent(node, parent);
          yield* node.forwarding.call(
            caller(node, parent),
            ProjectToolkit.tools.t3_project_list,
            b.environmentId,
            {},
          );
          for (const grant of yield* b.authority.grants)
            yield* b.authority.setGrant({
              ...grant,
              resourceScope: "environment-resources",
              preview: true,
              device: true,
              onward: true,
            });
          const credential = yield* node.registry.issue({
            threadId: parent,
            providerInstanceId: instanceId,
            capabilities: caps,
          });
          const args = {
            environmentId: b.environmentId,
            threadId: target,
            message: `Input from ${node.environmentId}`,
            mode: "steer",
            clientRequestId: `input-${node.environmentId}`,
          };
          const accepted = yield* nativeCall(
            node,
            parent,
            "t3_thread_send",
            args,
            caps,
            credential,
          );
          expect(accepted.isError, json(accepted.content)).not.toBe(true);
          const beforeReplay = yield* b.authority.forThread(target);
          const replay = yield* nativeCall(node, parent, "t3_thread_send", args, caps, credential);
          expect(replay.isError, json(replay.content)).not.toBe(true);
          expect((yield* b.authority.forThread(target))?.id).toBe(beforeReplay?.id);
        }
        const both = yield* b.authority.checkThread(target);
        expect(both?.context?.type).toBe("run-inputs");
        expect(both?.ceiling.capabilities).not.toContain("preview");
        expect(both?.ceiling.capabilities).not.toContain("device");
        expect(
          (yield* b.registry.resolve(cached.config.authorizationHeader.slice(7)))?.authority?.id,
        ).toBe(both?.id);
        // Local steering of this same run must not replace its accepted contributors.
        const local = yield* nativeCall(b, unrelated, "t3_thread_send", {
          threadId: target,
          message: "Local same-run input",
          mode: "steer",
          clientRequestId: "local-steer",
        });
        expect(local.isError, json(local.content)).not.toBe(true);
        expect((yield* b.authority.forThread(target))?.id).toBe(both?.id);
        const childCall = yield* nativeCall(b, target, "create_threads", {
          threads: [{ prompt: "Inherited active inputs" }],
        });
        expect(childCall.isError, json(childCall.content)).not.toBe(true);
        const child = (yield* decodeCreatedThreads(childCall.structuredContent)).threads[0]!
          .threadId;
        expect((yield* b.authority.forThread(child))?.id).toBe(both?.id);
        yield* activate(b, child);
        // Combining inputs must preserve the existing created-work predicate:
        // narrowing consent denies the ordinary parent, not its actual new child.
        const exclusiveTargets = [];
        for (const source of [a, d]) {
          const exclusiveCall = yield* nativeCall(
            source,
            ThreadId.make(`multi-${source.environmentId}-source`),
            "t3_thread_launch",
            {
              environmentId: b.environmentId,
              projectId: b.project.id,
              modelSelection: selection,
              title: `Exclusive ${source.environmentId}`,
              message: "Owned by one source only",
              clientRequestId: `exclusive-${source.environmentId}`,
            },
          );
          expect(exclusiveCall.isError, json(exclusiveCall.content)).not.toBe(true);
          exclusiveTargets.push(
            (yield* decodeLaunchReceipt(exclusiveCall.structuredContent)).threadId,
          );
        }
        const sourceGrants = yield* b.authority.grants;
        const exclusiveSchedules = [];
        for (const source of [a, d]) {
          const origin = sourceGrants.find(
            (grant) => grant.environmentId === source.environmentId,
          )!;
          const created = yield* b.scheduled.upsert({
            purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
            title: `Webhook ${source.environmentId}`,
            prompt: "Not executed",
            enabled: false,
            schedule: { type: "webhook" },
            projectId: b.project.id,
            threadId: null,
            workspaceStrategy: { type: "root" },
            modelSelection: selection,
            runtimeMode: "approval-required",
            interactionMode: "plan",
            createdBy: "agent",
            creationSource: "mcp",
            linkOrigin: { sessionId: origin.sessionId, label: source.environmentId },
          });
          expect(created.task.webhook?.url).toBeTruthy();
          exclusiveSchedules.push(created.task);
        }
        const scheduleSummary = Schema.decodeUnknownEffect(
          OrchestratorToolkit.tools.list_scheduled_tasks.successSchema,
        );
        const widerGrants = yield* b.authority.grants;
        for (const grant of widerGrants)
          yield* b.authority.setGrant({ ...grant, resourceScope: "created-work" });
        expect((yield* Effect.result(b.authority.checkThread(target)))._tag).toBe("Failure");
        const rename = yield* nativeCall(b, child, "t3_thread_update", {
          threadId: child,
          action: "rename",
          title: "Still legitimate created work",
        });
        expect(rename.isError, json(rename.content)).not.toBe(true);
        expect((yield* b.threads.getThreadShell(child))?.title).toBe(
          "Still legitimate created work",
        );
        for (const source of [a, d]) {
          const resourceUpdate = yield* nativeCall(
            source,
            ThreadId.make(`multi-${source.environmentId}-source`),
            "t3_thread_update",
            {
              environmentId: b.environmentId,
              threadId: child,
              action: "rename",
              title: `Created under ${source.environmentId}`,
            },
          );
          expect(resourceUpdate.isError, json(resourceUpdate.content)).not.toBe(true);
          expect((yield* b.threads.getThreadShell(child))?.title).toBe(
            `Created under ${source.environmentId}`,
          );
        }
        const contextChildren = [];
        for (const source of [a, d]) {
          // A canonical joint birth binding permits either source's private
          // context selection even though the child has no single linkOrigin.
          const created = yield* nativeCall(
            source,
            ThreadId.make(`multi-${source.environmentId}-source`),
            "create_threads",
            {
              environmentId: b.environmentId,
              contextThreadId: child,
              threads: [
                { prompt: `Child through ${source.environmentId}'s authenticated context` },
              ],
              clientRequestId: `context-child-${source.environmentId}`,
            },
          );
          expect(created.isError, json(created.content)).not.toBe(true);
          contextChildren.push(
            (yield* decodeCreatedThreads(created.structuredContent)).threads[0]!.threadId,
          );
        }
        for (const [index, exclusive] of exclusiveTargets.entries()) {
          const otherSource = index === 0 ? d : a;
          const rejected = yield* nativeCall(
            otherSource,
            ThreadId.make(`multi-${otherSource.environmentId}-source`),
            "t3_thread_update",
            {
              environmentId: b.environmentId,
              threadId: exclusive,
              action: "rename",
              title: "Forbidden other-source rename",
            },
          );
          expect(rejected.isError, json(rejected.content)).toBe(true);
          expect((yield* b.threads.getThreadShell(exclusive))?.title).not.toBe(
            "Forbidden other-source rename",
          );
        }
        const listed = yield* nativeCall(b, child, "list_scheduled_tasks", {});
        expect(listed.isError, json(listed.content)).not.toBe(true);
        const summaries = (yield* scheduleSummary(listed.structuredContent)).tasks;
        for (const schedule of exclusiveSchedules) {
          const visible = summaries.find((task) => task.scheduledTaskId === schedule.id);
          expect(visible).toBeDefined();
          expect(visible?.webhookUrl).toBeUndefined();
        }
        // Lists never return webhook URLs, not even to the originating source.
        for (const source of [a, d]) {
          const listed = yield* nativeCall(
            source,
            ThreadId.make(`multi-${source.environmentId}-source`),
            "list_scheduled_tasks",
            { environmentId: b.environmentId },
          );
          expect(listed.isError, json(listed.content)).not.toBe(true);
          const summaries = (yield* scheduleSummary(listed.structuredContent)).tasks;
          for (const schedule of exclusiveSchedules)
            expect(
              summaries.find((task) => task.scheduledTaskId === schedule.id)?.webhookUrl,
            ).toBeUndefined();
        }
        const recoveredResources = yield* restoreAuthority(b);
        expect((yield* recoveredResources.forThread(child))?.id).toBe(both?.id);
        const recoveredCredential = yield* b.registry.issue({
          threadId: child,
          providerInstanceId: instanceId,
        });
        // Reissued native intake reads that persisted owner and must check the
        // actual other target before immediate metadata commit on every request.
        const resourceObservations = [];
        for (const exclusive of exclusiveTargets) {
          const forbiddenTitle = `Forbidden composite rename ${exclusive}`;
          const operation = yield* nativeCall(
            b,
            child,
            "t3_thread_update",
            {
              threadId: exclusive,
              action: "rename",
              title: forbiddenTitle,
            },
            undefined,
            recoveredCredential,
          );
          resourceObservations.push({
            denied: operation.isError === true,
            committed: (yield* b.threads.getThreadShell(exclusive))?.title === forbiddenTitle,
          });
        }
        expect(resourceObservations).toEqual([
          { denied: true, committed: false },
          { denied: true, committed: false },
        ]);
        // One narrow owner must still fence the target when the other is broad.
        // Neither source order nor a matching copied linkOrigin changes this intersection.
        for (const broadSource of [a, d]) {
          for (const grant of widerGrants)
            yield* b.authority.setGrant({
              ...grant,
              resourceScope:
                grant.environmentId === broadSource.environmentId
                  ? "environment-resources"
                  : "created-work",
            });
          for (const [index, exclusive] of exclusiveTargets.entries()) {
            const allowed = [a, d][index] !== broadSource;
            const title = `Mixed ${broadSource.environmentId} ${exclusive}`;
            for (let repeat = 0; repeat < 2; repeat++) {
              const operation = yield* nativeCall(b, child, "t3_thread_update", {
                threadId: exclusive,
                action: "rename",
                title,
              });
              expect(operation.isError !== true, json(operation.content)).toBe(allowed);
              expect((yield* b.threads.getThreadShell(exclusive))?.title === title).toBe(allowed);
            }
          }
        }
        for (const grant of widerGrants) yield* b.authority.setGrant(grant);
        for (const exclusive of exclusiveTargets) {
          const title = `Both explicitly broad ${exclusive}`;
          const permitted = yield* nativeCall(b, child, "t3_thread_update", {
            threadId: exclusive,
            action: "rename",
            title,
          });
          expect(permitted.isError, json(permitted.content)).not.toBe(true);
          expect((yield* b.threads.getThreadShell(exclusive))?.title).toBe(title);
        }
        // Adding an accepted input to an already jointly created child produces
        // an owned-thread context. Its birth and current run owners both constrain targets.
        yield* activeProvider(b, child);
        const extra = yield* nativeCall(
          a,
          ThreadId.make(`multi-${a.environmentId}-source`),
          "t3_thread_send",
          {
            environmentId: b.environmentId,
            threadId: child,
            message: "Additional accepted child input",
            mode: "steer",
            clientRequestId: "owned-child-input",
          },
        );
        expect(extra.isError, json(extra.content)).not.toBe(true);
        expect((yield* b.authority.forThread(child))?.context?.type).toBe("owned-thread");
        for (const grant of widerGrants)
          yield* b.authority.setGrant({ ...grant, resourceScope: "created-work" });
        for (const exclusive of exclusiveTargets) {
          const title = `Forbidden owned-context ${exclusive}`;
          const operation = yield* nativeCall(b, child, "t3_thread_update", {
            threadId: exclusive,
            action: "rename",
            title,
          });
          expect(operation.isError, json(operation.content)).toBe(true);
          expect((yield* b.threads.getThreadShell(exclusive))?.title).not.toBe(title);
          const read = yield* nativeCall(b, child, "t3_thread_read", { threadId: exclusive });
          expect(read.isError, json(read.content)).not.toBe(true);
        }
        const jointGrandchildCall = yield* nativeCall(b, child, "create_threads", {
          threads: [{ prompt: "Joint creation through owned context" }],
        });
        expect(jointGrandchildCall.isError, json(jointGrandchildCall.content)).not.toBe(true);
        const grandchild = (yield* decodeCreatedThreads(jointGrandchildCall.structuredContent))
          .threads[0]!.threadId;
        yield* activate(b, grandchild);
        for (const source of [a, d]) {
          const legitimate = yield* nativeCall(
            source,
            ThreadId.make(`multi-${source.environmentId}-source`),
            "t3_thread_update",
            {
              environmentId: b.environmentId,
              threadId: grandchild,
              action: "rename",
              title: `Grandchild under ${source.environmentId}`,
            },
          );
          expect(legitimate.isError, json(legitimate.content)).not.toBe(true);
        }
        for (const grant of widerGrants) yield* b.authority.setGrant(grant);
        const onwardCall = yield* nativeCall(b, target, "t3_thread_launch", {
          environmentId: c.environmentId,
          projectId: c.project.id,
          modelSelection: selection,
          title: "Multiple contributors onward",
          message: "Both contributor constraints onward",
          clientRequestId: "multi-onward",
        });
        expect(onwardCall.isError, json(onwardCall.content)).not.toBe(true);
        const onward = (yield* decodeLaunchReceipt(onwardCall.structuredContent)).threadId;
        const onwardOwner = yield* c.authority.checkThread(onward);
        expect(onwardOwner?.ceiling.capabilities).not.toContain("preview");
        expect(onwardOwner?.ceiling.capabilities).not.toContain("device");
        const restored = yield* restoreAuthority(b);
        expect((yield* restored.forThread(target))?.id).toBe(both?.id);
        const now = yield* DateTime.now;
        const recoveryEffects = [];
        // Both supported continuation facts preserve the complete immutable input set.
        for (const kind of [
          "restartContinuationOfRunId",
          "forkPrismContinuationSourceRunId",
        ] as const) {
          const id = RunId.make(`${target}-${kind}`);
          const effectId = `effect:${id}`;
          yield* b.sink.writeWithEffects({
            events: [
              {
                id: EventId.make(`event:${id}`),
                type: "run.created",
                threadId: target,
                runId: id,
                occurredAt: now,
                providerInstanceId: instanceId,
                payload: {
                  ...run,
                  id,
                  ordinal: run.ordinal + (kind === "restartContinuationOfRunId" ? 1 : 2),
                  [kind]: run.id,
                  status: "queued",
                  queuePosition: 1,
                },
              },
            ],
            effects: [
              {
                id: effectId,
                commandId: CommandId.make(`command:${id}`),
                threadId: target,
                request: { type: "provider-turn.start", runId: id },
              },
            ],
          });
          yield* b.authority.checkEffect(effectId, target);
          const inherited = yield* sql<{
            record_id: string;
          }>`SELECT record_id FROM peer_run_authority WHERE run_id=${id}`;
          expect(inherited[0]?.record_id).toBe(both?.id);
          recoveryEffects.push(effectId);
        }
        // Unowned local recovery never adopts a different ambient caller.
        const localRun = (yield* b.threads.getThreadRecords(unrelated, ["runs"])).runs[0]!;
        const localId = RunId.make(`${target}-local-continuation`);
        yield* b.sink
          .writeWithEffects({
            events: [
              {
                id: EventId.make(`event:${localId}`),
                type: "run.created",
                threadId: unrelated,
                runId: localId,
                occurredAt: now,
                providerInstanceId: instanceId,
                payload: {
                  ...localRun,
                  id: localId,
                  ordinal: localRun.ordinal + 1,
                  restartContinuationOfRunId: localRun.id,
                  status: "queued",
                  queuePosition: 1,
                },
              },
            ],
            effects: [
              {
                id: `effect:${localId}`,
                commandId: CommandId.make(`command:${localId}`),
                threadId: unrelated,
                request: { type: "provider-turn.start", runId: localId },
              },
            ],
          })
          .pipe(Effect.provideService(PeerDispatchAuthority, both?.id));
        expect(
          yield* sql`SELECT record_id FROM peer_run_authority WHERE run_id=${localId}`,
        ).toHaveLength(0);
        yield* sources[revoked === "first" ? 0 : 1]!.links.unlink(b.environmentId);
        expect((yield* Effect.result(b.authority.checkThread(target)))._tag).toBe("Failure");
        for (const effectId of recoveryEffects)
          expect((yield* Effect.result(b.authority.checkEffect(effectId, target)))._tag).toBe(
            "Failure",
          );
        expect((yield* Effect.result(b.authority.checkThread(child)))._tag).toBe("Failure");
        expect((yield* Effect.result(c.authority.checkThread(onward)))._tag).toBe("Failure");
        for (const contextChild of contextChildren)
          expect((yield* Effect.result(b.authority.checkThread(contextChild)))._tag).toBe(
            "Failure",
          );
        yield* b.authority.checkEffect(`effect:${localId}`, unrelated);
        const forbidden = yield* nativeCall(
          b,
          target,
          "t3_thread_send",
          {
            threadId: unrelated,
            message: "Forbidden multi-contributor mutation",
            mode: "queue",
            clientRequestId: "multi-denied",
          },
          undefined,
          cached,
        );
        expect(forbidden.isError).toBe(true);
        expect(
          (yield* b.threads.getThreadRecords(unrelated, ["messages"])).messages.some(
            (message) => message.text === "Forbidden multi-contributor mutation",
          ),
        ).toBe(false);
        expect(
          yield* sql`SELECT record_id FROM peer_thread_authority WHERE thread_id=${target}`,
        ).toHaveLength(0);
        // A genuinely independent local run does not inherit ended inputs.
        const finishedAt = yield* DateTime.now;
        const ended = (yield* b.threads.getThreadRecords(target, ["runs"])).runs;
        yield* b.sink.write({
          events: ended.map((endedRun) => ({
            id: EventId.make(`end:${endedRun.id}`),
            type: "run.updated" as const,
            threadId: target,
            runId: endedRun.id,
            occurredAt: finishedAt,
            providerInstanceId: instanceId,
            payload: {
              ...endedRun,
              status: "completed" as const,
              queuePosition: null,
              completedAt: finishedAt,
            },
          })),
        });
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`${target}-local-next`),
          threadId: target,
          messageId: MessageId.make(`${target}-local-next`),
          text: "Independent local run",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(b, target);
        expect(yield* b.authority.forThread(target)).toBeUndefined();
        const localAfter = yield* nativeCall(
          b,
          target,
          "t3_thread_send",
          {
            threadId: unrelated,
            message: "Permitted later local mutation",
            mode: "queue",
            clientRequestId: "multi-local-next",
          },
          undefined,
          cached,
        );
        expect(localAfter.isError, json(localAfter.content)).not.toBe(true);
        expect(
          (yield* b.threads.getThreadRecords(unrelated, ["messages"])).messages.some(
            (message) => message.text === "Permitted later local mutation",
          ),
        ).toBe(true);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("promoting a queued input retains its original contributor on the active run", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("reattach-b", "B", { peerAuthority: 1 }), "disk");
      const a = yield* makeNode(descriptorOf("reattach-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("reattach-source"),
        target = ThreadId.make("reattach-target");
      yield* seedParent(a, parent);
      yield* seedParent(b, target, undefined, undefined, { unscoped: true });
      const active = yield* activeProvider(b, target);
      yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      const grant = (yield* b.authority.grants)[0]!;
      yield* b.authority.setGrant({
        ...grant,
        resourceScope: "environment-resources",
        preview: true,
        device: true,
      });
      const queued = yield* nativeCall(
        a,
        parent,
        "t3_thread_send",
        {
          environmentId: b.environmentId,
          threadId: target,
          message: "Move this accepted input",
          mode: "queue",
          clientRequestId: "reattach-queued",
        },
        new Set(["orchestration"]),
      );
      expect(queued.isError, json(queued.content)).not.toBe(true);
      const queuedRun = (yield* b.threads.getThreadRecords(target, ["runs"])).runs.find(
        (run) => run.status === "queued",
      )!;
      expect(yield* b.authority.forThread(target)).toBeUndefined();
      // Simulate the additive migration for an already accepted queued input.
      const sql = Context.get(b.database, SqlClient.SqlClient);
      yield* sql`DROP TABLE IF EXISTS peer_message_authority`;
      yield* restoreAuthority(b);
      yield* b.threads.dispatch({
        type: "queued-message.promote-to-steer",
        commandId: CommandId.make("reattach-promote"),
        threadId: target,
        queuedRunId: queuedRun.id,
        targetRunId: active.id,
        createdBy: "user",
        creationSource: "web",
      });
      const owner = yield* b.authority.checkThread(target);
      expect(owner).toBeDefined();
      expect(owner?.ceiling.capabilities).not.toContain("preview");
      const effects = yield* sql<{
        effect_id: string;
      }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type IN ('provider-turn.steer','provider-turn.restart')`;
      expect(effects).toHaveLength(1);
      yield* b.authority.checkEffect(effects[0]!.effect_id, target);
      const localTarget = ThreadId.make("reattach-local-target");
      yield* seedParent(b, localTarget, undefined, undefined, { unscoped: true });
      const localRun = yield* activeProvider(b, localTarget);
      yield* b.threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("reattach-local-queued"),
        threadId: localTarget,
        messageId: MessageId.make("reattach-local-queued"),
        text: "A genuinely local queued instruction",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
      });
      const localQueued = (yield* b.threads.getThreadRecords(localTarget, ["runs"])).runs.find(
        (run) => run.status === "queued",
      )!;
      // An unrelated authenticated promoter does not become this input's author.
      yield* b.threads
        .dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("reattach-local-promote"),
          threadId: localTarget,
          queuedRunId: localQueued.id,
          targetRunId: localRun.id,
          createdBy: "user",
          creationSource: "web",
        })
        .pipe(Effect.provideService(PeerDispatchAuthority, owner?.id));
      expect(yield* b.authority.forThread(localTarget)).toBeUndefined();
      const localEffects = yield* sql<{
        effect_id: string;
      }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${localTarget} AND effect_type IN ('provider-turn.steer','provider-turn.restart')`;
      expect(localEffects).toHaveLength(1);
      yield* a.links.unlink(b.environmentId);
      yield* b.authority.checkEffect(localEffects[0]!.effect_id, localTarget);
      expect(
        (yield* Effect.result(b.authority.checkEffect(effects[0]!.effect_id, target)))._tag,
      ).toBe("Failure");
      const forbidden = yield* nativeCall(b, target, "t3_thread_send", {
        threadId: target,
        message: "Forbidden reattached mutation",
        mode: "queue",
        clientRequestId: "reattach-denied",
      });
      expect(forbidden.isError).toBe(true);
      expect(
        (yield* b.threads.getThreadRecords(target, ["messages"])).messages.some(
          (message) => message.text === "Forbidden reattached mutation",
        ),
      ).toBe(false);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("non-input effect persistence retains its caller without assigning the local run", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("stop-owner-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("stop-owner-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("stop-owner-source"),
        target = ThreadId.make("stop-owner-local-target");
      yield* seedParent(a, parent);
      yield* seedParent(b, target);
      yield* activeProvider(b, target);
      const projection = yield* b.orchestrator.getThreadProjection(target);
      const scope = projection.checkpointScopes[0]!;
      expect(scope).toBeDefined();
      const root = projection.nodes.find((node) => node.id === projection.runs[0]!.rootNodeId)!;
      const at = yield* DateTime.now;
      yield* b.sink.write({
        events: [
          {
            id: EventId.make("stop-owner-checkpoint-root"),
            type: "node.updated",
            threadId: target,
            runId: root.runId!,
            occurredAt: at,
            payload: { ...root, checkpointScopeId: scope.id },
          },
        ],
      });
      yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      const grant = (yield* b.authority.grants)[0]!;
      yield* b.authority.setGrant({ ...grant, resourceScope: "environment-resources" });
      const stopped = yield* nativeCall(a, parent, "t3_thread_interrupt", {
        environmentId: b.environmentId,
        threadId: target,
        clientRequestId: "stop-owner-input",
      });
      expect(stopped.isError, json(stopped.content)).not.toBe(true);
      const sql = Context.get(b.database, SqlClient.SqlClient);
      const intake = yield* sql<{
        record_id: string;
      }>`SELECT owner.record_id FROM peer_effect_authority AS owner JOIN orchestration_v2_effect_outbox AS effect ON effect.effect_id=owner.effect_id WHERE effect.thread_id=${target} AND effect.effect_type='provider-turn.interrupt'`;
      expect(intake).toHaveLength(1);
      // Exercise the existing non-input effect hook with the actual accepted
      // caller. Provider execution/completion is an external fixture here.
      yield* b.sink
        .writeWithEffects({
          events: [],
          effects: [
            {
              id: "effect:non-input-capture",
              commandId: CommandId.make("non-input-capture"),
              threadId: target,
              request: {
                type: "checkpoint.capture",
                runId: projection.runs[0]!.id,
                scopeId: scope.id,
              },
            },
          ],
        })
        .pipe(Effect.provideService(PeerDispatchAuthority, intake[0]!.record_id));
      const captures = yield* sql<{
        effect_id: string;
      }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type='checkpoint.capture'`;
      expect(captures).toHaveLength(1);
      yield* b.authority.checkEffect(captures[0]!.effect_id, target);
      yield* a.links.unlink(b.environmentId);
      expect(
        (yield* Effect.result(b.authority.checkEffect(captures[0]!.effect_id, target)))._tag,
      ).toBe("Failure");
      expect(yield* sql`SELECT record_id FROM peer_run_authority`).toHaveLength(0);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("legacy creation and a modern run both constrain every actual target", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("r4-legacy-b", "B", { peerAuthority: 1 }), "disk");
      const a = yield* makeNode(descriptorOf("r4-legacy-a", "A", { peerAuthority: 1 }));
      const d = yield* makeNode(descriptorOf("r4-legacy-d", "D", { peerAuthority: 1 }));
      const c = yield* makeNode(descriptorOf("r5-legacy-c", "C", { peerAuthority: 1 }));
      yield* linkTo(b.links, c, "full-access");
      const parents = [ThreadId.make("r4-legacy-a-parent"), ThreadId.make("r4-legacy-d-parent")];
      for (const [index, source] of [a, d].entries()) {
        yield* linkTo(source.links, b, "full-access");
        yield* seedParent(source, parents[index]!);
        yield* source.forwarding.call(
          caller(source, parents[index]!),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
      }
      const grants = yield* b.authority.grants;
      for (const grant of grants)
        yield* b.authority.setGrant({ ...grant, resourceScope: "environment-resources" });
      const dGrant = grants.find((grant) => grant.environmentId === d.environmentId)!;
      const legacyThread = ThreadId.make("r4-legacy-existing");
      yield* seedParent(b, legacyThread, { sessionId: dGrant.sessionId, label: "D legacy" });
      yield* b.authority.legacyCeiling(legacyThread);
      yield* activeProvider(b, legacyThread);
      const exclusiveTargets = [];
      for (const [index, source] of [a, d].entries()) {
        const launched = yield* nativeCall(source, parents[index]!, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: `Legacy test exclusive ${index}`,
          message: "Not executed",
          clientRequestId: `r4-legacy-exclusive-${index}`,
        });
        expect(launched.isError, json(launched.content)).not.toBe(true);
        exclusiveTargets.push((yield* decodeLaunchReceipt(launched.structuredContent)).threadId);
      }
      const input = yield* nativeCall(a, parents[0]!, "t3_thread_send", {
        environmentId: b.environmentId,
        threadId: legacyThread,
        message: "Modern accepted contributor",
        mode: "steer",
        clientRequestId: "r4-legacy-modern-input",
      });
      expect(input.isError, json(input.content)).not.toBe(true);
      expect((yield* b.authority.forThread(legacyThread))?.context?.type).toBe("legacy-thread");
      const cached = yield* b.registry.issue({
        threadId: legacyThread,
        providerInstanceId: instanceId,
      });
      for (const [index, target] of exclusiveTargets.entries()) {
        const title = `Legacy cross-target ${index}`;
        const operation = yield* nativeCall(
          b,
          legacyThread,
          "t3_thread_update",
          {
            threadId: target,
            action: "rename",
            title,
          },
          undefined,
          cached,
        );
        expect(operation.isError !== true, json(operation.content)).toBe(index === 1);
        expect((yield* b.threads.getThreadShell(target))?.title === title).toBe(index === 1);
      }
      // A new child records both real creators, without changing the old thread's owner.
      const created = yield* nativeCall(b, legacyThread, "create_threads", {
        threads: [{ prompt: "Legacy and modern joint child" }],
      });
      expect(created.isError, json(created.content)).not.toBe(true);
      const child = (yield* decodeCreatedThreads(created.structuredContent)).threads[0]!.threadId;
      yield* activate(b, child);
      const childCredential = yield* b.registry.issue({
        threadId: child,
        providerInstanceId: instanceId,
        capabilities: new Set(["orchestration", "preview", "device"]),
      });
      expect(childCredential.config.capabilities?.has("preview")).toBe(false);
      expect(childCredential.config.capabilities?.has("device")).toBe(false);

      for (const [index, source] of [a, d].entries()) {
        const renamed = yield* nativeCall(source, parents[index]!, "t3_thread_update", {
          environmentId: b.environmentId,
          threadId: child,
          action: "rename",
          title: `Joint legacy child ${index}`,
        });
        expect(renamed.isError, json(renamed.content)).not.toBe(true);
      }
      const modernGrant = grants.find((grant) => grant.environmentId === a.environmentId)!;
      yield* b.authority.setGrant({ ...modernGrant, resourceScope: "created-work" });
      const creator = yield* nativeCall(a, parents[0]!, "t3_thread_update", {
        environmentId: b.environmentId,
        threadId: child,
        action: "rename",
        title: "Created under both legacy and modern owners",
      });
      expect(creator.isError, json(creator.content)).not.toBe(true);
      expect((yield* b.threads.getThreadShell(child))?.title).toBe(
        "Created under both legacy and modern owners",
      );

      for (const grant of grants)
        yield* b.authority.setGrant({ ...grant, resourceScope: "created-work" });
      for (const [index, source] of [a, d].entries()) {
        const direct = yield* nativeCall(source, parents[index]!, "t3_thread_update", {
          environmentId: b.environmentId,
          threadId: child,
          action: "rename",
          title: `Legacy joint creator ${index} narrow`,
        });
        expect(direct.isError, json(direct.content)).not.toBe(true);
      }
      for (const credential of [childCredential, undefined]) {
        const selfTitle = credential ? "Legacy joint cached self" : "Legacy joint reissued self";
        const self = yield* nativeCall(
          b,
          child,
          "t3_thread_update",
          { threadId: child, action: "rename", title: selfTitle },
          undefined,
          credential,
        );
        expect(self.isError, json(self.content)).not.toBe(true);
        expect((yield* b.threads.getThreadShell(child))?.title).toBe(selfTitle);
      }
      const grandchildren = yield* nativeCall(b, child, "create_threads", {
        threads: [{ prompt: "Legacy nested narrow child" }],
      });
      expect(grandchildren.isError, json(grandchildren.content)).not.toBe(true);
      const grandchild = (yield* decodeCreatedThreads(grandchildren.structuredContent)).threads[0]!
        .threadId;
      yield* activate(b, grandchild);
      const nested = yield* nativeCall(b, grandchild, "t3_thread_update", {
        threadId: grandchild,
        action: "rename",
        title: "Legacy narrow grandchild self",
      });
      expect(nested.isError, json(nested.content)).not.toBe(true);
      expect((yield* b.threads.getThreadShell(grandchild))?.title).toBe(
        "Legacy narrow grandchild self",
      );
      for (const exclusive of exclusiveTargets) {
        const deniedTitle = `Forbidden legacy child exclusive ${exclusive}`;
        const other = yield* nativeCall(b, child, "t3_thread_update", {
          threadId: exclusive,
          action: "rename",
          title: deniedTitle,
        });
        expect(other.isError).toBe(true);
        expect((yield* b.threads.getThreadShell(exclusive))?.title).not.toBe(deniedTitle);
      }
      expect((yield* b.authority.checkThread(child))?.ceiling.onward).toBe(false);
      const beforeOnward = yield* c.threads.listProjectThreads({
        projectId: c.project.id,
        includeSubagents: true,
      });
      const deniedOnward = yield* nativeCall(b, grandchild, "t3_thread_launch", {
        environmentId: c.environmentId,
        projectId: c.project.id,
        modelSelection: selection,
        title: "Forbidden legacy onward",
        message: "Not executed",
        clientRequestId: "r5-legacy-onward",
      });
      expect(deniedOnward.isError).toBe(true);
      expect(json(deniedOnward.content)).toContain("onward");
      expect(
        yield* c.threads.listProjectThreads({ projectId: c.project.id, includeSubagents: true }),
      ).toEqual(beforeOnward);
      const sql = Context.get(b.database, SqlClient.SqlClient);
      const effects = yield* sql<{
        effect_id: string;
      }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${grandchild} AND effect_type='provider-turn.start'`;
      expect(effects).toHaveLength(1);
      yield* b.authority.checkEffect(effects[0]!.effect_id, grandchild);

      const title = "Forbidden narrowed legacy run";
      const narrowed = yield* nativeCall(
        b,
        legacyThread,
        "t3_thread_update",
        {
          threadId: exclusiveTargets[1],
          action: "rename",
          title,
        },
        undefined,
        cached,
      );
      expect(narrowed.isError).toBe(true);
      expect((yield* b.threads.getThreadShell(exclusiveTargets[1]!))?.title).not.toBe(title);
      const restored = yield* restoreAuthority(b);
      expect((yield* restored.forThread(legacyThread))?.context?.type).toBe("legacy-thread");
      yield* b.authority.setGrant({ ...modernGrant, resourceScope: "environment-resources" });
      yield* b.auth.revokeSession(dGrant.sessionId);
      const recovered = yield* Effect.result(
        restored.checkTarget(caller(b, legacyThread), {
          type: "thread",
          threadId: exclusiveTargets[1]!,
        }),
      );
      expect(recovered._tag).toBe("Failure");
      if (recovered._tag === "Failure") expect(recovered.failure.code).toBe("capability_denied");
      const revoked = yield* nativeCall(b, legacyThread, "t3_thread_update", {
        threadId: exclusiveTargets[1],
        action: "rename",
        title: "Forbidden revoked legacy owner",
      });
      expect(revoked.isError).toBe(true);
      expect((yield* b.threads.getThreadShell(exclusiveTargets[1]!))?.title).not.toBe(
        "Forbidden revoked legacy owner",
      );
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("legacy direct full access keeps unstamped schedule operations and the thread fence", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("r4-direct-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("r4-direct-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("r4-direct-parent");
      const unrelated = ThreadId.make("r4-direct-unrelated");
      yield* seedParent(a, parent);
      yield* seedParent(b, unrelated);
      yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      // Reuse this isolated OAuth session through its real HTTP authenticator,
      // without modern envelopes, to exercise the separately preserved legacy policy.
      const authorizationHeader = (yield* Ref.get(b.bearers)).at(-1)!;
      const native = yield* b.registry.issue({
        threadId: unrelated,
        providerInstanceId: instanceId,
      });
      const credential = {
        ...native,
        config: { ...native.config, endpoint: `${b.url}/mcp`, authorizationHeader },
      };
      const fixture = yield* b.scheduled.upsert({
        purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
        title: "Unstamped legacy fixture",
        prompt: "Not executed",
        enabled: false,
        schedule: { type: "interval", everyMs: 60000 },
        projectId: b.project.id,
        threadId: null,
        workspaceStrategy: { type: "root" },
        modelSelection: selection,
        runtimeMode: "approval-required",
        interactionMode: "plan",
        createdBy: "user",
        creationSource: "web",
      });
      const updated = yield* nativeCall(
        b,
        unrelated,
        "update_scheduled_task",
        {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          scheduledTaskId: fixture.task.id,
          title: "Direct legacy updated",
        },
        undefined,
        credential,
      );
      expect(updated.isError, json(updated.content)).not.toBe(true);
      expect(
        (yield* b.scheduled.list()).tasks.find((task) => task.id === fixture.task.id)?.title,
      ).toBe("Direct legacy updated");
      const removed = yield* nativeCall(
        b,
        unrelated,
        "delete_scheduled_task",
        { scheduledTaskId: fixture.task.id },
        undefined,
        credential,
      );
      expect(removed.isError, json(removed.content)).not.toBe(true);
      expect((yield* b.scheduled.list()).tasks.some((task) => task.id === fixture.task.id)).toBe(
        false,
      );
      const forbidden = yield* nativeCall(
        b,
        unrelated,
        "t3_thread_update",
        {
          threadId: unrelated,
          action: "rename",
          title: "Forbidden legacy direct takeover",
        },
        undefined,
        credential,
      );
      expect(forbidden.isError).toBe(true);
      expect((yield* b.threads.getThreadShell(unrelated))?.title).not.toBe(
        "Forbidden legacy direct takeover",
      );
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live.each([{ retired: "source-run" }, { retired: "link" }] as const)(
  "round5: newly joint-created work remains usable after both creators narrow, $retired retirement",
  ({ retired }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("r5-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("r5-a", "A", { peerAuthority: 1 }));
        const d = yield* makeNode(descriptorOf("r5-d", "D", { peerAuthority: 1 }));
        const c = yield* makeNode(descriptorOf("r5-c", "C", { peerAuthority: 1 }));
        yield* linkTo(b.links, c, "full-access");
        const parents = [ThreadId.make("r5-a-source"), ThreadId.make("r5-d-source")];
        for (const [i, source] of [a, d].entries()) {
          yield* linkTo(source.links, b, "full-access");
          yield* seedParent(source, parents[i]!);
          yield* source.forwarding.call(
            caller(source, parents[i]!),
            ProjectToolkit.tools.t3_project_list,
            b.environmentId,
            {},
          );
        }
        const grants = yield* b.authority.grants;
        for (const grant of grants)
          yield* b.authority.setGrant({
            ...grant,
            resourceScope: "environment-resources",
            onward: true,
          });
        const launch = yield* nativeCall(a, parents[0]!, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "A-only parent",
          message: "Work",
          clientRequestId: "r5-parent",
        });
        expect(launch.isError, json(launch.content)).not.toBe(true);
        const target = (yield* decodeLaunchReceipt(launch.structuredContent)).threadId;
        yield* activate(b, target);
        yield* activeProvider(b, target);
        const steer = yield* nativeCall(d, parents[1]!, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: target,
          message: "D contributes",
          mode: "steer",
          clientRequestId: "r5-steer",
        });
        expect(steer.isError, json(steer.content)).not.toBe(true);
        expect((yield* b.authority.forThread(target))?.context?.type).toBe("owned-thread");
        const dLaunch = yield* nativeCall(d, parents[1]!, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "D-only resource",
          message: "Not executed",
          clientRequestId: "r5-d-exclusive",
        });
        expect(dLaunch.isError, json(dLaunch.content)).not.toBe(true);
        const dExclusive = (yield* decodeLaunchReceipt(dLaunch.structuredContent)).threadId;
        const oldForward = yield* nativeCall(b, target, "t3_thread_launch", {
          environmentId: c.environmentId,
          projectId: c.project.id,
          modelSelection: selection,
          title: "Old exclusive source forward",
          message: "Not executed",
          clientRequestId: "r5-old-forward",
        });
        expect(oldForward.isError, json(oldForward.content)).not.toBe(true);
        const oldOnward = (yield* decodeLaunchReceipt(oldForward.structuredContent)).threadId;
        yield* activate(c, oldOnward);
        const creation = yield* nativeCall(b, target, "create_threads", {
          threads: [{ prompt: "Joint A/D child" }],
        });
        expect(creation.isError, json(creation.content)).not.toBe(true);
        const child = (yield* decodeCreatedThreads(creation.structuredContent)).threads[0]!
          .threadId;
        yield* activate(b, child);
        const cached = yield* b.registry.issue({ threadId: child, providerInstanceId: instanceId });
        for (const grant of grants)
          yield* b.authority.setGrant({ ...grant, resourceScope: "created-work", onward: true });
        // Both independent source checks prove permanent joint creation membership.
        for (const [i, source] of [a, d].entries()) {
          const result = yield* nativeCall(source, parents[i]!, "t3_thread_update", {
            environmentId: b.environmentId,
            threadId: child,
            action: "rename",
            title: `Creator ${i} can rename joint child`,
          });
          expect(result.isError, json(result.content)).not.toBe(true);
          expect((yield* b.threads.getThreadShell(child))?.title).toBe(
            `Creator ${i} can rename joint child`,
          );
        }
        const title = "Joint child self remains allowed";
        const result = yield* nativeCall(b, child, "t3_thread_update", {
          threadId: child,
          action: "rename",
          title,
        });
        const narrowObservation = {
          denied: result.isError === true,
          committed: (yield* b.threads.getThreadShell(child))?.title === title,
        };
        const reason = json(result.content);
        for (const grant of grants)
          yield* b.authority.setGrant({
            ...grant,
            resourceScope: "environment-resources",
            onward: true,
          });
        const broadTitle = "Same child succeeds when parent access restored";
        const broad = yield* nativeCall(b, child, "t3_thread_update", {
          threadId: child,
          action: "rename",
          title: broadTitle,
        });
        expect(broad.isError, json(broad.content)).not.toBe(true);
        expect((yield* b.threads.getThreadShell(child))?.title).toBe(broadTitle);
        expect(narrowObservation, reason).toEqual({ denied: false, committed: true });
        for (const grant of grants)
          yield* b.authority.setGrant({ ...grant, resourceScope: "created-work", onward: true });
        for (const credential of [cached, undefined]) {
          const selfTitle = credential ? "Owned cached narrow self" : "Owned reissued narrow self";
          const self = yield* nativeCall(
            b,
            child,
            "t3_thread_update",
            { threadId: child, action: "rename", title: selfTitle },
            undefined,
            credential,
          );
          expect(self.isError, json(self.content)).not.toBe(true);
          expect((yield* b.threads.getThreadShell(child))?.title).toBe(selfTitle);
        }
        for (const exclusive of [target, dExclusive]) {
          const forbiddenTitle = `Forbidden owned exclusive ${exclusive}`;
          const forbidden = yield* nativeCall(b, child, "t3_thread_update", {
            threadId: exclusive,
            action: "rename",
            title: forbiddenTitle,
          });
          expect(forbidden.isError).toBe(true);
          expect((yield* b.threads.getThreadShell(exclusive))?.title).not.toBe(forbiddenTitle);
        }
        const hostTitle = "Forbidden original host self";
        const host = yield* nativeCall(b, target, "t3_thread_update", {
          threadId: target,
          action: "rename",
          title: hostTitle,
        });
        expect(host.isError).toBe(true);
        expect((yield* b.threads.getThreadShell(target))?.title).not.toBe(hostTitle);
        const grandchildren = yield* nativeCall(b, child, "create_threads", {
          threads: [{ prompt: "Joint nested narrow child" }],
        });
        expect(grandchildren.isError, json(grandchildren.content)).not.toBe(true);
        const grandchild = (yield* decodeCreatedThreads(grandchildren.structuredContent))
          .threads[0]!.threadId;
        yield* activate(b, grandchild);
        const nested = yield* nativeCall(b, grandchild, "t3_thread_update", {
          threadId: grandchild,
          action: "rename",
          title: "Owned narrow grandchild self",
        });
        expect(nested.isError, json(nested.content)).not.toBe(true);
        expect((yield* b.threads.getThreadShell(grandchild))?.title).toBe(
          "Owned narrow grandchild self",
        );
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const effects = yield* sql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${grandchild} AND effect_type='provider-turn.start'`;
        expect(effects).toHaveLength(1);
        yield* b.authority.checkEffect(effects[0]!.effect_id, grandchild);
        const oldTitle = "Forbidden now-ineligible source host forward";
        const old = yield* nativeCall(c, oldOnward, "t3_thread_update", {
          threadId: oldOnward,
          action: "rename",
          title: oldTitle,
        });
        expect(old.isError).toBe(true);
        expect((yield* c.threads.getThreadShell(oldOnward))?.title).not.toBe(oldTitle);
        const onwardCall = yield* nativeCall(b, grandchild, "t3_thread_launch", {
          environmentId: c.environmentId,
          projectId: c.project.id,
          modelSelection: selection,
          title: "Narrow joint child onward",
          message: "Not executed",
          clientRequestId: "r5-child-onward",
        });
        expect(onwardCall.isError, json(onwardCall.content)).not.toBe(true);
        const onward = (yield* decodeLaunchReceipt(onwardCall.structuredContent)).threadId;
        yield* activate(c, onward);
        const onwardSelf = yield* nativeCall(c, onward, "t3_thread_update", {
          threadId: onward,
          action: "rename",
          title: "Narrow onward self",
        });
        expect(onwardSelf.isError, json(onwardSelf.content)).not.toBe(true);
        expect((yield* c.threads.getThreadShell(onward))?.title).toBe("Narrow onward self");
        if (retired === "link") yield* d.links.unlink(b.environmentId);
        else {
          const source = (yield* a.threads.getThreadRecords(parents[0]!, ["runs"])).runs[0]!;
          const now = yield* DateTime.now;
          yield* a.sink.write({
            events: [
              {
                id: EventId.make("r5-source-retired"),
                type: "run.updated",
                threadId: parents[0]!,
                runId: source.id,
                providerInstanceId: instanceId,
                occurredAt: now,
                payload: { ...source, status: "completed", completedAt: now },
              },
            ],
          });
        }
        for (const [node, threadId] of [
          [b, child],
          [b, grandchild],
          [c, onward],
        ] as const) {
          const deniedTitle = `Forbidden retired ${retired} ${threadId}`;
          const denied = yield* nativeCall(node, threadId, "t3_thread_update", {
            threadId,
            action: "rename",
            title: deniedTitle,
          });
          expect(denied.isError).toBe(true);
          expect((yield* node.threads.getThreadShell(threadId))?.title).not.toBe(deniedTitle);
        }
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("#730: the owner's message starts in launched work after the launching run ends", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("owner-turn-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("owner-turn-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("owner-turn-parent");
      yield* seedParent(a, parent);
      yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      const launch = yield* nativeCall(a, parent, "t3_thread_launch", {
        environmentId: b.environmentId,
        projectId: b.project.id,
        modelSelection: selection,
        title: "Launched work",
        message: "Work",
        clientRequestId: "owner-turn-launch",
      });
      expect(launch.isError, json(launch.content)).not.toBe(true);
      const target = (yield* decodeLaunchReceipt(launch.structuredContent)).threadId;
      const sql = Context.get(b.database, SqlClient.SqlClient);
      const end = (runId: RunId) =>
        b.threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make(`end:${runId}`),
          threadId: target,
          runId,
          holdQueue: true,
        });
      yield* end(yield* activate(b, target));
      const source = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs[0]!;
      const endedAt = yield* DateTime.now;
      yield* a.sink.write({
        events: [
          {
            id: EventId.make("owner-turn-source-ended"),
            type: "run.updated",
            threadId: parent,
            runId: source.id,
            providerInstanceId: instanceId,
            occurredAt: endedAt,
            payload: { ...source, status: "completed", completedAt: endedAt },
          },
        ],
      });
      const send = Effect.fn("send")(function* (author: "agent" | "owner") {
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`owner-turn-${author}`),
          threadId: target,
          messageId: MessageId.make(`owner-turn-${author}`),
          text: `Message from the ${author}`,
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          ...(author === "owner"
            ? { createdBy: "user" as const, creationSource: "web" as const }
            : { createdBy: "agent" as const, creationSource: "mcp" as const }),
        });
        const run = (yield* b.threads.getThreadRecords(target, ["runs"])).runs.at(-1)!;
        const effects = yield* sql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type='provider-turn.start' AND json_extract(payload_json, '$.runId')=${run.id}`;
        expect(effects).toHaveLength(1);
        return { runId: run.id, effectId: effects[0]!.effect_id };
      });
      // An unattributed local agent still answers to the launched work's creation.
      const agent = yield* send("agent");
      const agentCheck = yield* Effect.result(b.authority.checkEffect(agent.effectId, target));
      expect(agentCheck._tag).toBe("Failure");
      yield* end(agent.runId);
      const owner = yield* send("owner");
      const executed = yield* Ref.make<ReadonlyArray<string>>([]);
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
        Effect.provide(
          EffectWorker.layerWithOptions({ maxAttempts: 1 }).pipe(
            Layer.provide(
              Layer.succeed(EffectWorker.OrchestrationEffectExecutorV2, {
                execute: (effect) => Ref.update(executed, (ids) => [...ids, effect.id]),
              }),
            ),
            Layer.provide(Layer.succeed(PeerAuthority.PeerAuthority, b.authority)),
            Layer.provide(Layer.succeedContext(b.runtime)),
          ),
        ),
      );
      yield* worker.drain();
      expect(yield* Ref.get(executed)).toContain(owner.effectId);
      expect(yield* Ref.get(executed)).not.toContain(agent.effectId);
      // Server continuations carry the owner's input through any chain of source runs.
      const ownerRun = (yield* b.threads.getThreadRecords(target, ["runs"])).runs.at(-1)!;
      let previous = owner.runId;
      for (let hop = 1; hop <= 20; hop++) {
        const continuation = RunId.make(`owner-turn-continuation-${hop}`);
        yield* b.sink.writeWithEffects({
          events: [
            {
              id: EventId.make(`owner-turn-continuation-${hop}`),
              type: "run.created",
              threadId: target,
              runId: continuation,
              providerInstanceId: instanceId,
              occurredAt: yield* DateTime.now,
              payload: {
                ...ownerRun,
                id: continuation,
                ordinal: ownerRun.ordinal + hop,
                userMessageId: MessageId.make("owner-turn-agent"),
                ...(hop % 2 === 0
                  ? { forkPrismContinuationSourceRunId: previous }
                  : { restartContinuationOfRunId: previous }),
                status: "completed",
                queuePosition: null,
              },
            },
          ],
          effects: [
            {
              id: `effect:owner-turn-continuation-${hop}`,
              commandId: CommandId.make(`owner-turn-continuation-${hop}`),
              threadId: target,
              request: { type: "provider-turn.start", runId: continuation },
            },
          ],
        });
        previous = continuation;
      }
      yield* b.authority.checkEffect("effect:owner-turn-continuation-20", target);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217: delegated child keeps device tools on parent follow-ups after launcher and send runs end",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf("dev-1217-del-b", "B", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            deviceOwner: true,
          },
        );
        const a = yield* makeNode(
          descriptorOf("dev-1217-del-a", "A", { peerAuthority: 1 }),
          "disk",
          { attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("dev-1217-del-parent");
        yield* seedParent(a, parent);
        const launched = yield* nativeCall(a, parent, "delegate_task", {
          task: "Run emulator check",
          mode: "async",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          clientRequestId: "dev-1217-delegate",
        });
        expect(launched.isError, json(launched.content)).not.toBe(true);
        const task = yield* decodeTaskReceipt(launched.structuredContent);
        const child = yield* attachedChild(a, parent, task.taskId);
        const childRun1 = yield* activate(b, child);
        const list1 = yield* nativeCall(b, child, "device_list", {});
        expect(list1.isError, json(list1.content)).not.toBe(true);
        const open1 = yield* nativeCall(b, child, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-1",
        });
        expect(open1.isError, json(open1.content)).not.toBe(true);

        const completeRun = (node: typeof a, threadId: ThreadId, runId: RunId, eventId: string) =>
          Effect.gen(function* () {
            const run = (yield* node.threads.getThreadRecords(threadId, ["runs"])).runs.find(
              (candidate) => candidate.id === runId,
            );
            if (!run) return yield* Effect.die(`Missing run ${runId}`);
            const completedAt = yield* DateTime.now;
            yield* node.sink.write({
              events: [
                {
                  id: EventId.make(eventId),
                  type: "run.updated",
                  threadId,
                  runId: run.id,
                  providerInstanceId: instanceId,
                  occurredAt: completedAt,
                  payload: { ...run, status: "completed", completedAt },
                },
              ],
            });
          });

        // End both the child's first run and the parent's launching run.
        yield* completeRun(b, child, childRun1, "dev-1217-child-r1-end");
        const parentRun1 = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs[0]!;
        yield* completeRun(a, parent, parentRun1.id, "dev-1217-parent-r1-end");

        // Start a later parent run, send a follow-up to the delegated child, then end the parent run.
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-parent-r2"),
          threadId: parent,
          messageId: MessageId.make("dev-1217-parent-r2"),
          text: "Continue worker",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const parentRun2 = yield* activate(a, parent);
        const followUp = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: child,
          message: "Capture screenshots now",
          mode: "auto",
          clientRequestId: "dev-1217-followup",
        });
        expect(followUp.isError, json(followUp.content)).not.toBe(true);
        yield* completeRun(a, parent, parentRun2, "dev-1217-parent-r2-end");

        const sql = Context.get(b.database, SqlClient.SqlClient);
        const startEffects = yield* sql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        expect(startEffects[0]).toBeDefined();
        yield* b.authority.checkEffect(startEffects[0]!.effect_id, child);
        yield* activate(b, child);

        const list2 = yield* nativeCall(b, child, "device_list", {});
        expect(list2.isError, json(list2.content)).not.toBe(true);
        const open2 = yield* nativeCall(b, child, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-2",
        });
        expect(open2.isError, json(open2.content)).not.toBe(true);

        // A follow-up with attachments (t3_thread_send_attachments) from the same delegated parent
        // also binds the delegated pair so device tools stay authorized after the sending run ends.
        const childRun2 = (yield* b.threads.getThreadShell(child))!.activeRunId!;
        yield* completeRun(b, child, childRun2, "dev-1217-child-r2-end");
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-parent-r3"),
          threadId: parent,
          messageId: MessageId.make("dev-1217-parent-r3"),
          text: "Continue worker with attachment",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const parentRun3 = yield* activate(a, parent);
        const pngBytes = Uint8Array.from(
          Buffer.from(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
            "base64",
          ),
        );
        const uploadMeta = {
          type: "image" as const,
          name: "followup.png",
          mimeType: "image/png",
          sizeBytes: pngBytes.byteLength,
        };
        const prepared = yield* nativeCall(a, parent, "t3_attachment_prepare_upload", {
          upload: uploadMeta,
          clientRequestId: "dev-1217-del-attach-upload",
        });
        expect(prepared.isError, json(prepared.content)).not.toBe(true);
        const issued = yield* decodeIssuedUpload(prepared.structuredContent);
        const http = yield* HttpClient.HttpClient;
        expect(
          (yield* http.execute(
            HttpClientRequest.post(`${a.url}${issued.relativeUrl}`).pipe(
              HttpClientRequest.setBody(HttpBody.uint8Array(pngBytes)),
            ),
          )).status,
        ).toBe(204);
        const attachFollowUp = yield* nativeCall(a, parent, "t3_thread_send_attachments", {
          environmentId: b.environmentId,
          threadId: child,
          message: "Inspect screenshot and re-check emulator",
          attachments: [{ ...uploadMeta, id: issued.attachmentId }],
          clientRequestId: "dev-1217-followup-attachments",
        });
        expect(attachFollowUp.isError, json(attachFollowUp.content)).not.toBe(true);
        yield* completeRun(a, parent, parentRun3, "dev-1217-parent-r3-end");

        const attachStartEffects = yield* sql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        expect(attachStartEffects[0]).toBeDefined();
        yield* b.authority.checkEffect(attachStartEffects[0]!.effect_id, child);
        yield* activate(b, child);

        const list3 = yield* nativeCall(b, child, "device_list", {});
        expect(list3.isError, json(list3.content)).not.toBe(true);
        const open3 = yield* nativeCall(b, child, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-3",
        });
        expect(open3.isError, json(open3.content)).not.toBe(true);

        // Link device grant ceiling is still enforced live.
        const grant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({ ...grant, device: false });
        const grantDenied = yield* nativeCall(b, child, "device_list", {});
        expect(grantDenied.isError, json(grantDenied.content)).toBe(true);
        yield* b.authority.setGrant({ ...grant, device: true });

        // Cancelling the delegated job immediately revokes device access.
        const subagent = (yield* a.threads.getThreadRecords(parent, ["subagents"])).subagents.find(
          (entry) => entry.id === task.taskId,
        )!;
        const cancelledAt = yield* DateTime.now;
        yield* a.sink.write({
          events: [
            {
              id: EventId.make("dev-1217-task-cancelled"),
              type: "subagent.updated",
              threadId: parent,
              runId: parentRun1.id,
              providerInstanceId: instanceId,
              occurredAt: cancelledAt,
              payload: { ...subagent, status: "cancelled", completedAt: cancelledAt },
            },
          ],
        });
        const cancelledList = yield* nativeCall(b, child, "device_list", {});
        expect(cancelledList.isError, json(cancelledList.content)).toBe(true);
        const cancelledOpen = yield* nativeCall(b, child, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-cancelled",
        });
        expect(cancelledOpen.isError, json(cancelledOpen.content)).toBe(true);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(NodeServices.layer, FetchHttpClient.layer, layerFixtureHostServices),
      ),
    ),
);

it.live(
  "#1217: launched thread keeps device tools on live ancestor follow-up or user run after launcher ends",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf("dev-1217-launch-b", "B", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true, deviceOwner: true },
        );
        const a = yield* makeNode(descriptorOf("dev-1217-launch-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("dev-1217-launch-parent");
        const other = ThreadId.make("dev-1217-launch-other");
        yield* seedParent(a, parent);
        yield* seedParent(a, other);

        const launch = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Launched device worker",
          message: "Run 1",
          clientRequestId: "dev-1217-launch",
        });
        expect(launch.isError, json(launch.content)).not.toBe(true);
        const target = (yield* decodeLaunchReceipt(launch.structuredContent)).threadId;

        const narrowLaunch = yield* nativeCall(
          a,
          parent,
          "t3_thread_launch",
          {
            environmentId: b.environmentId,
            projectId: b.project.id,
            modelSelection: selection,
            title: "Launched without device capability",
            message: "Run 1",
            clientRequestId: "dev-1217-narrow-launch",
          },
          new Set(["orchestration"]),
        );
        expect(narrowLaunch.isError, json(narrowLaunch.content)).not.toBe(true);
        const narrowTarget = (yield* decodeLaunchReceipt(narrowLaunch.structuredContent)).threadId;

        const completeActive = (node: typeof a, threadId: ThreadId, eventId: string) =>
          Effect.gen(function* () {
            const activeRunId = (yield* node.threads.getThreadShell(threadId))?.activeRunId;
            if (activeRunId == null) return;
            const run = (yield* node.threads.getThreadRecords(threadId, ["runs"])).runs.find(
              (candidate) => candidate.id === activeRunId,
            );
            if (!run) return;
            const completedAt = yield* DateTime.now;
            yield* node.sink.write({
              events: [
                {
                  id: EventId.make(eventId),
                  type: "run.updated",
                  threadId,
                  runId: run.id,
                  providerInstanceId: instanceId,
                  occurredAt: completedAt,
                  payload: { ...run, status: "completed", completedAt },
                },
              ],
            });
          });

        yield* activate(b, target);
        yield* completeActive(b, target, "dev-1217-target-r1-end");
        yield* activate(b, narrowTarget);
        yield* completeActive(b, narrowTarget, "dev-1217-narrow-r1-end");
        yield* completeActive(a, parent, "dev-1217-launch-parent-r1-end");

        // No live authority at all: unattributed agent run is refused.
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-unattributed-agent"),
          threadId: target,
          messageId: MessageId.make("dev-1217-unattributed-agent"),
          text: "Unattributed agent",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "agent",
          creationSource: "mcp",
        });
        yield* activate(b, target);
        const noAuthList = yield* nativeCall(b, target, "device_list", {});
        expect(noAuthList.isError, json(noAuthList.content)).toBe(true);
        expect(json(noAuthList.content)).toContain("The originating run is no longer active.");
        yield* completeActive(b, target, "dev-1217-unattributed-end");

        // Different ancestor thread cannot supersede the ended launcher run.
        const otherSend = yield* nativeCall(a, other, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: target,
          message: "Other thread send",
          mode: "auto",
          clientRequestId: "dev-1217-other-send",
        });
        expect(otherSend.isError, json(otherSend.content)).not.toBe(true);
        yield* activate(b, target);
        const otherList = yield* nativeCall(b, target, "device_list", {});
        expect(otherList.isError, json(otherList.content)).toBe(true);
        expect(json(otherList.content)).toContain("The originating run is no longer active.");
        yield* completeActive(b, target, "dev-1217-other-end");

        // Live follow-up from the same ancestor enables device_list and device_open while live.
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-launch-parent-r2"),
          threadId: parent,
          messageId: MessageId.make("dev-1217-launch-parent-r2"),
          text: "Resume launched worker",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(a, parent);
        const ancestorSend = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: target,
          message: "Check emulator",
          mode: "auto",
          clientRequestId: "dev-1217-ancestor-send",
        });
        expect(ancestorSend.isError, json(ancestorSend.content)).not.toBe(true);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const ancestorEffects = yield* sql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        expect(ancestorEffects[0]).toBeDefined();
        yield* b.authority.checkEffect(ancestorEffects[0]!.effect_id, target);
        yield* activate(b, target);

        const ancestorList = yield* nativeCall(b, target, "device_list", {});
        expect(ancestorList.isError, json(ancestorList.content)).not.toBe(true);
        const ancestorOpen = yield* nativeCall(b, target, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-ancestor",
        });
        expect(ancestorOpen.isError, json(ancestorOpen.content)).not.toBe(true);

        // Ending that non-delegated ancestor send run revokes access again.
        yield* completeActive(a, parent, "dev-1217-launch-parent-r2-end");
        const endedAncestorList = yield* nativeCall(b, target, "device_list", {});
        expect(endedAncestorList.isError, json(endedAncestorList.content)).toBe(true);
        expect(json(endedAncestorList.content)).toContain(
          "The originating run is no longer active.",
        );
        yield* completeActive(b, target, "dev-1217-ancestor-end");

        // User-started run in the launched thread works after the launcher ended.
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-user-run"),
          threadId: target,
          messageId: MessageId.make("dev-1217-user-run"),
          text: "User asks for emulator check",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(b, target);
        const userList = yield* nativeCall(b, target, "device_list", {});
        expect(userList.isError, json(userList.content)).not.toBe(true);
        const userOpen = yield* nativeCall(b, target, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-user",
        });
        expect(userOpen.isError, json(userOpen.content)).not.toBe(true);

        // Creation ceiling is preserved: a thread launched without device capability stays denied.
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-narrow-user-run"),
          threadId: narrowTarget,
          messageId: MessageId.make("dev-1217-narrow-user-run"),
          text: "User asks narrow thread for device",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(b, narrowTarget);
        const narrowUserList = yield* nativeCall(b, narrowTarget, "device_list", {});
        expect(narrowUserList.isError, json(narrowUserList.content)).toBe(true);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217: owner-run device access preserves grants, created-work, onward, captured scopes, and replacement matching",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf("dev-1217-gates-b", "B", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true, deviceOwner: true },
        );
        const a = yield* makeNode(descriptorOf("dev-1217-gates-a", "A", { peerAuthority: 1 }));
        const c = yield* makeNode(descriptorOf("dev-1217-gates-c", "C", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(b.links, c, "full-access");
        const parent = ThreadId.make("dev-1217-gates-parent");
        const unrelated = ThreadId.make("dev-1217-gates-unrelated");
        yield* seedParent(a, parent);
        yield* seedParent(b, unrelated);

        const launch = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Launched device target",
          message: "Run 1",
          clientRequestId: "dev-1217-gates-launch",
        });
        expect(launch.isError, json(launch.content)).not.toBe(true);
        const target = (yield* decodeLaunchReceipt(launch.structuredContent)).threadId;

        const siblingLaunch = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Sibling launched child",
          message: "Run 1",
          clientRequestId: "dev-1217-gates-sibling",
        });
        expect(siblingLaunch.isError, json(siblingLaunch.content)).not.toBe(true);
        const sibling = (yield* decodeLaunchReceipt(siblingLaunch.structuredContent)).threadId;

        const delegated = yield* nativeCall(a, parent, "delegate_task", {
          task: "Separate delegated child",
          mode: "async",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          clientRequestId: "dev-1217-gates-delegate",
        });
        expect(delegated.isError, json(delegated.content)).not.toBe(true);
        const delegatedReceipt = yield* decodeTaskReceipt(delegated.structuredContent);
        const delegatedChild = yield* attachedChild(a, parent, delegatedReceipt.taskId);

        const completeActive = (node: typeof a, threadId: ThreadId, eventId: string) =>
          Effect.gen(function* () {
            const activeRunId = (yield* node.threads.getThreadShell(threadId))?.activeRunId;
            if (activeRunId == null) return;
            const run = (yield* node.threads.getThreadRecords(threadId, ["runs"])).runs.find(
              (candidate) => candidate.id === activeRunId,
            );
            if (!run) return;
            const completedAt = yield* DateTime.now;
            yield* node.sink.write({
              events: [
                {
                  id: EventId.make(eventId),
                  type: "run.updated",
                  threadId,
                  runId: run.id,
                  providerInstanceId: instanceId,
                  occurredAt: completedAt,
                  payload: { ...run, status: "completed", completedAt },
                },
              ],
            });
          });

        yield* activate(b, target);
        yield* completeActive(b, target, "dev-1217-gates-target-r1-end");
        yield* activate(b, sibling);
        yield* completeActive(b, sibling, "dev-1217-gates-sibling-r1-end");
        yield* completeActive(a, parent, "dev-1217-gates-parent-r1-end");

        // Replacement matching on origin must reject paired and read-only records as supersededBy.
        const aSql = Context.get(a.database, SqlClient.SqlClient);
        const aLink = yield* a.links.get(b.environmentId);
        if (Option.isNone(aLink)) return yield* Effect.die("Missing A->B link");
        const generation = aLink.value.launchIdentity;
        const bCreation = yield* b.authority.forThread(target);
        const bDelegated = yield* b.authority.forThread(delegatedChild);
        if (
          bCreation === undefined ||
          !("envelope" in bCreation) ||
          bDelegated === undefined ||
          !("envelope" in bDelegated)
        )
          return yield* Effect.die("Missing destination authority envelopes");
        const pairedCheck = yield* a.authority.process(b.environmentId, generation, {
          id: "dev-1217-superseded-paired",
          body: {
            type: "validate",
            envelope: bCreation.envelope,
            supersededBy: bDelegated.envelope,
          },
        });
        expect(pairedCheck.result.ok).toBe(false);

        // Start live ancestor run 2 to test read-only replacement rejection and captured peer scope.
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-gates-parent-r2"),
          threadId: parent,
          messageId: MessageId.make("dev-1217-gates-parent-r2"),
          text: "Ancestor follow-up",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(a, parent);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const readOnlyRows = yield* aSql<{
          record_json: string;
        }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_project_list' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`;
        expect(readOnlyRows[0]).toBeDefined();
        const readOnlyEnvelope = (
          JSON.parse(readOnlyRows[0]!.record_json) as {
            envelope: typeof bCreation.envelope;
          }
        ).envelope;
        const readOnlyCheck = yield* a.authority.process(b.environmentId, generation, {
          id: "dev-1217-superseded-readonly",
          body: {
            type: "validate",
            envelope: bCreation.envelope,
            supersededBy: readOnlyEnvelope,
          },
        });
        expect(readOnlyCheck.result.ok).toBe(false);

        // A live send targeting a different sibling child must NOT supersede this child's launch.
        const siblingSend = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: sibling,
          message: "Send to sibling only",
          mode: "auto",
          clientRequestId: "dev-1217-gates-sibling-send",
        });
        expect(siblingSend.isError, json(siblingSend.content)).not.toBe(true);
        const siblingSendRows = yield* aSql<{
          record_json: string;
        }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_thread_send' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`;
        expect(siblingSendRows[0]).toBeDefined();
        const siblingSendEnvelope = (
          JSON.parse(siblingSendRows[0]!.record_json) as {
            envelope: typeof bCreation.envelope;
          }
        ).envelope;
        const wrongChildCheck = yield* a.authority.process(b.environmentId, generation, {
          id: "dev-1217-superseded-wrong-child",
          body: {
            type: "validate",
            envelope: bCreation.envelope,
            supersededBy: siblingSendEnvelope,
          },
        });
        expect(wrongChildCheck.result.ok).toBe(false);

        // A non-send write (t3_thread_update) targeting the same child must NOT supersede its launch.
        const renameTarget = yield* nativeCall(a, parent, "t3_thread_update", {
          environmentId: b.environmentId,
          threadId: target,
          action: "rename",
          title: "Renamed target during run 2",
        });
        expect(renameTarget.isError, json(renameTarget.content)).not.toBe(true);
        const renameRows = yield* aSql<{
          record_json: string;
        }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_thread_update' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`;
        expect(renameRows[0]).toBeDefined();
        const renameEnvelope = (
          JSON.parse(renameRows[0]!.record_json) as {
            envelope: typeof bCreation.envelope;
          }
        ).envelope;
        const nonSendCheck = yield* a.authority.process(b.environmentId, generation, {
          id: "dev-1217-superseded-non-send",
          body: {
            type: "validate",
            envelope: bCreation.envelope,
            supersededBy: renameEnvelope,
          },
        });
        expect(nonSendCheck.result.ok).toBe(false);

        const ancestorSend = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: target,
          message: "Peer run 2",
          mode: "auto",
          clientRequestId: "dev-1217-gates-ancestor-send",
        });
        expect(ancestorSend.isError, json(ancestorSend.content)).not.toBe(true);
        const bSql = Context.get(b.database, SqlClient.SqlClient);
        const startEffects = yield* bSql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        yield* b.authority.checkEffect(startEffects[0]!.effect_id, target);
        yield* activate(b, target);

        const peerAuthority = yield* b.authority.checkThread(target);
        expect(peerAuthority).toBeDefined();
        const capturedPeerScope = {
          ...caller(b, target),
          capabilities: new Set(["orchestration", "device", "preview"] as const),
          authority: peerAuthority!,
        };
        yield* b.authority.recheckInvocation(capturedPeerScope, "device", target);

        yield* completeActive(a, parent, "dev-1217-gates-parent-r2-end");
        yield* completeActive(b, target, "dev-1217-gates-target-r2-end");

        // Start owner run 3 on target.
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-gates-user-r3"),
          threadId: target,
          messageId: MessageId.make("dev-1217-gates-user-r3"),
          text: "Owner run 3",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const ownerRun3 = yield* activate(b, target);

        // Captured peer-run invocation MUST still fail across the run change into an owner run.
        const stalePeerRecheck = yield* Effect.result(
          b.authority.recheckInvocation(capturedPeerScope, "device", target),
        );
        expect(stalePeerRecheck._tag).toBe("Failure");
        if (stalePeerRecheck._tag === "Failure")
          expect(stalePeerRecheck.failure.message).toContain(
            "The originating run is no longer active.",
          );

        // Capture the owner-run device scope and verify device-only + created-work + onward + grants.
        const ownerChecked = yield* b.authority.checkDeviceThread(target);
        expect(ownerChecked.ownerRunId).toBe(ownerRun3);
        expect(ownerChecked.record).toBeDefined();
        const ownerDeviceScope = {
          ...caller(b, target),
          capabilities: new Set(["orchestration", "device", "preview"] as const),
          authority: ownerChecked.record!,
          ownerDeviceRunId: ownerChecked.ownerRunId!,
        };
        yield* b.authority.recheckInvocation(ownerDeviceScope, "device", target);
        expect(
          (yield* Effect.result(b.authority.recheckInvocation(ownerDeviceScope, "preview", target)))
            ._tag,
        ).toBe("Failure");

        // Narrow grant to created-work + onward: false.
        const grant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "created-work",
          onward: false,
          device: true,
        });

        // Unrelated created-work thread is refused on BOTH binding and invocation during owner run.
        const unrelatedRename = yield* nativeCall(b, target, "t3_thread_update", {
          threadId: unrelated,
          action: "rename",
          title: "Forbidden owner rename",
        });
        expect(unrelatedRename.isError, json(unrelatedRename.content)).toBe(true);
        expect((yield* b.threads.getThreadShell(unrelated))?.title).not.toBe(
          "Forbidden owner rename",
        );
        const unrelatedBinding = yield* Effect.result(
          b.authority.checkTarget(ownerDeviceScope, { type: "thread", threadId: unrelated }),
        );
        expect(unrelatedBinding._tag).toBe("Failure");
        const unrelatedInvocation = yield* Effect.result(
          b.authority.recheckInvocation(ownerDeviceScope, "device", unrelated),
        );
        expect(unrelatedInvocation._tag).toBe("Failure");

        // Non-device tools on target itself keep existing checkThread gate.
        const selfRename = yield* nativeCall(b, target, "t3_thread_update", {
          threadId: target,
          action: "rename",
          title: "Forbidden owner self rename",
        });
        expect(selfRename.isError, json(selfRename.content)).toBe(true);
        expect((yield* b.threads.getThreadShell(target))?.title).not.toBe(
          "Forbidden owner self rename",
        );

        // onward: false and remote forwarding stay refused during owner runs.
        const beforeC = yield* c.threads.listProjectThreads({
          projectId: c.project.id,
          includeSubagents: true,
        });
        const onwardLaunch = yield* nativeCall(b, target, "t3_thread_launch", {
          environmentId: c.environmentId,
          projectId: c.project.id,
          modelSelection: selection,
          title: "Forbidden onward during owner run",
          message: "Not executed",
          clientRequestId: "dev-1217-gates-onward",
        });
        expect(onwardLaunch.isError, json(onwardLaunch.content)).toBe(true);
        expect(
          yield* c.threads.listProjectThreads({
            projectId: c.project.id,
            includeSubagents: true,
          }),
        ).toEqual(beforeC);
        const remoteDevice = yield* nativeCall(b, target, "device_list", {
          environmentId: c.environmentId,
        });
        expect(remoteDevice.isError, json(remoteDevice.content)).toBe(true);

        // Live link device grant toggle is enforced during owner runs.
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "created-work",
          onward: false,
          device: false,
        });
        expect((yield* nativeCall(b, target, "device_list", {})).isError).toBe(true);
        expect(
          (yield* nativeCall(b, target, "device_open", {
            deviceId: "fixture-device382",
            platform: "android",
            clientRequestId: "dev-1217-gates-open-denied",
          })).isError,
        ).toBe(true);
        expect(
          (yield* Effect.result(b.authority.recheckInvocation(ownerDeviceScope, "device", target)))
            ._tag,
        ).toBe("Failure");

        // Re-enabling device grant restores owner-run device access.
        yield* b.authority.setGrant({
          ...grant,
          resourceScope: "created-work",
          onward: false,
          device: true,
        });
        const allowedList = yield* nativeCall(b, target, "device_list", {});
        expect(allowedList.isError, json(allowedList.content)).not.toBe(true);

        // Switching to a new owner run (run 4) invalidates the scope captured during run 3.
        yield* completeActive(b, target, "dev-1217-gates-user-r3-end");
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-gates-user-r4"),
          threadId: target,
          messageId: MessageId.make("dev-1217-gates-user-r4"),
          text: "Owner run 4",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(b, target);
        const staleOwnerRecheck = yield* Effect.result(
          b.authority.recheckInvocation(ownerDeviceScope, "device", target),
        );
        expect(staleOwnerRecheck._tag).toBe("Failure");
        if (staleOwnerRecheck._tag === "Failure")
          expect(staleOwnerRecheck.failure.message).toContain(
            "The original owner run is no longer active.",
          );

        // Revoking the link session immediately refuses owner-run device access.
        const r4Checked = yield* b.authority.checkDeviceThread(target);
        expect(r4Checked.ownerRunId).toBeDefined();
        const r4Scope = {
          ...caller(b, target),
          capabilities: new Set(["orchestration", "device", "preview"] as const),
          authority: r4Checked.record!,
          ownerDeviceRunId: r4Checked.ownerRunId!,
        };
        yield* b.auth.revokeSession(grant.sessionId);
        expect((yield* nativeCall(b, target, "device_list", {})).isError).toBe(true);
        expect(
          (yield* nativeCall(b, target, "device_open", {
            deviceId: "fixture-device382",
            platform: "android",
            clientRequestId: "dev-1217-gates-open-revoked",
          })).isError,
        ).toBe(true);
        expect(
          (yield* Effect.result(b.authority.recheckInvocation(r4Scope, "device", target)))._tag,
        ).toBe("Failure");
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217: multi-hop owner-run device access honors upstream link grants and revocations",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const c = yield* makeNode(
          descriptorOf("dev-1217-hop-c", "C", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            deviceOwner: true,
          },
        );
        const b = yield* makeNode(
          descriptorOf("dev-1217-hop-b", "B", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            deviceOwner: true,
          },
        );
        const a = yield* makeNode(descriptorOf("dev-1217-hop-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(b.links, c, "full-access");
        const parent = ThreadId.make("dev-1217-hop-parent");
        yield* seedParent(a, parent);

        const completeActive = (node: typeof a, threadId: ThreadId, eventId: string) =>
          Effect.gen(function* () {
            const activeRunId = (yield* node.threads.getThreadShell(threadId))?.activeRunId;
            if (activeRunId == null) return;
            const run = (yield* node.threads.getThreadRecords(threadId, ["runs"])).runs.find(
              (candidate) => candidate.id === activeRunId,
            );
            if (!run) return;
            const completedAt = yield* DateTime.now;
            yield* node.sink.write({
              events: [
                {
                  id: EventId.make(eventId),
                  type: "run.updated",
                  threadId,
                  runId: run.id,
                  providerInstanceId: instanceId,
                  occurredAt: completedAt,
                  payload: { ...run, status: "completed", completedAt },
                },
              ],
            });
          });

        const midLaunch = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Hop B middle thread",
          message: "Launch on C",
          clientRequestId: "dev-1217-hop-mid",
        });
        expect(midLaunch.isError, json(midLaunch.content)).not.toBe(true);
        const mid = (yield* decodeLaunchReceipt(midLaunch.structuredContent)).threadId;
        yield* activate(b, mid);

        const leafLaunch = yield* nativeCall(b, mid, "t3_thread_launch", {
          environmentId: c.environmentId,
          projectId: c.project.id,
          modelSelection: selection,
          title: "Hop C leaf thread",
          message: "Initial run",
          clientRequestId: "dev-1217-hop-leaf",
        });
        expect(leafLaunch.isError, json(leafLaunch.content)).not.toBe(true);
        const leaf = (yield* decodeLaunchReceipt(leafLaunch.structuredContent)).threadId;
        yield* activate(c, leaf);

        // End all launching runs along A -> B -> C, then start an owner run on C/leaf.
        yield* completeActive(c, leaf, "dev-1217-hop-leaf-r1-end");
        yield* completeActive(b, mid, "dev-1217-hop-mid-r1-end");
        yield* completeActive(a, parent, "dev-1217-hop-parent-r1-end");

        yield* c.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-hop-leaf-owner"),
          threadId: leaf,
          messageId: MessageId.make("dev-1217-hop-leaf-owner"),
          text: "Owner runs device tools on C",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(c, leaf);

        expect((yield* nativeCall(c, leaf, "device_list", {})).isError).not.toBe(true);
        expect(
          (yield* nativeCall(c, leaf, "device_open", {
            deviceId: "fixture-device382",
            platform: "android",
            clientRequestId: "dev-1217-hop-open-1",
          })).isError,
        ).not.toBe(true);

        // Disabling device or onward on upstream A -> B denies C/leaf even while B -> C stays full-access.
        const abGrant = (yield* b.authority.grants).find(
          (grant) => grant.environmentId === a.environmentId,
        )!;
        yield* b.authority.setGrant({ ...abGrant, device: false });
        expect((yield* nativeCall(c, leaf, "device_list", {})).isError).toBe(true);
        yield* b.authority.setGrant({ ...abGrant, device: true, onward: false });
        const onwardDenied = yield* nativeCall(c, leaf, "device_list", {});
        expect(onwardDenied.isError, json(onwardDenied.content)).toBe(true);
        expect(json(onwardDenied.content)).toContain("onward");
        yield* b.authority.setGrant({ ...abGrant, device: true, onward: true });
        expect((yield* nativeCall(c, leaf, "device_list", {})).isError).not.toBe(true);

        // Revoking upstream A -> B session denies C/leaf owner-run device access immediately.
        yield* b.auth.revokeSession(abGrant.sessionId);
        const revokedList = yield* nativeCall(c, leaf, "device_list", {});
        expect(revokedList.isError, json(revokedList.content)).toBe(true);
        expect(json(revokedList.content)).toContain("The peer grant expired or was revoked.");
        const revokedOpen = yield* nativeCall(c, leaf, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-hop-open-revoked",
        });
        expect(revokedOpen.isError, json(revokedOpen.content)).toBe(true);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217: post-result stop on a delegated task revokes paired follow-ups even while status stays completed",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf("dev-1217-stop-b", "B", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            deviceOwner: true,
          },
        );
        const a = yield* makeNode(descriptorOf("dev-1217-stop-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("dev-1217-stop-parent");
        yield* seedParent(a, parent);

        const completeActive = (node: typeof a, threadId: ThreadId, eventId: string) =>
          Effect.gen(function* () {
            const activeRunId = (yield* node.threads.getThreadShell(threadId))?.activeRunId;
            if (activeRunId == null) return;
            const run = (yield* node.threads.getThreadRecords(threadId, ["runs"])).runs.find(
              (candidate) => candidate.id === activeRunId,
            );
            if (!run) return;
            const completedAt = yield* DateTime.now;
            yield* node.sink.write({
              events: [
                {
                  id: EventId.make(eventId),
                  type: "run.updated",
                  threadId,
                  runId: run.id,
                  providerInstanceId: instanceId,
                  occurredAt: completedAt,
                  payload: { ...run, status: "completed", completedAt },
                },
              ],
            });
          });

        const delegated = yield* nativeCall(a, parent, "delegate_task", {
          task: "Delegated emulator worker",
          mode: "async",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          clientRequestId: "dev-1217-post-result-delegate",
        });
        expect(delegated.isError, json(delegated.content)).not.toBe(true);
        const task = yield* decodeTaskReceipt(delegated.structuredContent);
        const child = yield* attachedChild(a, parent, task.taskId);
        yield* activate(b, child);
        yield* completeActive(b, child, "dev-1217-post-result-child-r1-end");

        // Record normal completion with result so status === "completed" and result !== null.
        yield* a.threads.dispatch({
          type: "delegated_task.remote.complete",
          commandId: CommandId.make("dev-1217-post-result-complete"),
          parentThreadId: parent,
          taskId: task.taskId,
          status: "completed",
          result: "Run 1 done",
          stoppedThere: "ran-out",
        });
        const completedTask = (yield* a.threads.getThreadRecords(parent, [
          "subagents",
        ])).subagents.find((entry) => entry.id === task.taskId)!;
        expect(completedTask.status).toBe("completed");
        expect(completedTask.result).toBe("Run 1 done");

        // Parent sends a paired follow-up to the completed child, then parent's run ends.
        const followUp = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: child,
          message: "Run 2 device check",
          mode: "auto",
          clientRequestId: "dev-1217-post-result-followup",
        });
        expect(followUp.isError, json(followUp.content)).not.toBe(true);
        yield* completeActive(a, parent, "dev-1217-stop-parent-r1-end");
        const bSql = Context.get(b.database, SqlClient.SqlClient);
        const childStartEffects = yield* bSql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        yield* b.authority.checkEffect(childStartEffects[0]!.effect_id, child);
        yield* activate(b, child);
        expect((yield* nativeCall(b, child, "device_list", {})).isError).not.toBe(true);

        // Stop the result-bearing task via delegated_task.remote.stop: status stays "completed"
        // while remoteChild.stop / stopCount record the Stop.
        yield* a.threads.dispatch({
          type: "delegated_task.remote.stop",
          commandId: CommandId.make("dev-1217-post-result-stop"),
          parentThreadId: parent,
          taskId: task.taskId,
        });
        const stoppedTask = (yield* a.threads.getThreadRecords(parent, [
          "subagents",
        ])).subagents.find((entry) => entry.id === task.taskId)!;
        expect(stoppedTask.status).toBe("completed");
        expect(stoppedTask.remoteChild?.stop?.state).toBe("pending");
        expect(stoppedTask.remoteChild?.stopCount).toBe(1);

        const stoppedList = yield* nativeCall(b, child, "device_list", {});
        expect(stoppedList.isError, json(stoppedList.content)).toBe(true);
        expect(json(stoppedList.content)).toContain(
          "The originating delegated job was stopped or retired.",
        );
        const stoppedOpen = yield* nativeCall(b, child, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-post-result-open-denied",
        });
        expect(stoppedOpen.isError, json(stoppedOpen.content)).toBe(true);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217: pre-upgrade plain launch and lost launch reply retain verified same-child binding",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf("dev-1217-legacy-b", "B", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true, deviceOwner: true },
        );
        const a = yield* makeNode(
          descriptorOf("dev-1217-legacy-a", "A", { peerAuthority: 1 }),
          "disk",
          { attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("dev-1217-legacy-parent");
        yield* seedParent(a, parent);

        const completeActive = (node: typeof a, threadId: ThreadId, eventId: string) =>
          Effect.gen(function* () {
            const activeRunId = (yield* node.threads.getThreadShell(threadId))?.activeRunId;
            if (activeRunId == null) return;
            const run = (yield* node.threads.getThreadRecords(threadId, ["runs"])).runs.find(
              (candidate) => candidate.id === activeRunId,
            );
            if (!run) return;
            const completedAt = yield* DateTime.now;
            yield* node.sink.write({
              events: [
                {
                  id: EventId.make(eventId),
                  type: "run.updated",
                  threadId,
                  runId: run.id,
                  providerInstanceId: instanceId,
                  occurredAt: completedAt,
                  payload: { ...run, status: "completed", completedAt },
                },
              ],
            });
          });

        const aSql = Context.get(a.database, SqlClient.SqlClient);
        const bSql = Context.get(b.database, SqlClient.SqlClient);
        const startParentRun = (id: string, text: string) =>
          Effect.gen(function* () {
            yield* a.threads.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(id),
              threadId: parent,
              messageId: MessageId.make(id),
              text,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
            });
            return yield* activate(a, parent);
          });
        const insertTurnItem = (
          itemId: string,
          runId: string,
          ordinal: number,
          status: string,
          payload: Record<string, unknown>,
        ) =>
          Effect.gen(function* () {
            yield* aSql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json)
              VALUES (${itemId}, ${parent}, ${runId}, ${ordinal}, 'dynamic_tool', ${status}, ${(yield* DateTime.now).toString()}, ${JSON.stringify(
                { type: "dynamic_tool", status, ...payload },
              )})`;
          });

        // Observe every reverse control frame B sends to A to prove mixed-version compatibility:
        // no new control-frame body union tag (such as "target") may ever be emitted.
        const preExistingFrameTypes = new Set([
          "validate",
          "secret-origin",
          "capture-automation",
          "capture-legacy-automation",
          "return",
          "request-actor",
          "request-ancestry",
          "pair",
        ]);
        const observedFrameTypes = new Set<string>();
        const originalProcess = a.authority.process;
        const processSpy = vi
          .spyOn(a.authority, "process")
          .mockImplementation((peer, gen, frame) => {
            observedFrameTypes.add(frame.body.type);
            return originalProcess(peer, gen, frame);
          });
        yield* Effect.addFinalizer(() => Effect.sync(() => processSpy.mockRestore()));

        const aLink = yield* a.links.get(b.environmentId);
        if (Option.isNone(aLink)) return yield* Effect.die("Missing A->B link");
        const generation = aLink.value.launchIdentity;

        // 1. Pre-upgrade sibling launches in the SAME parent run across real persisted adapter shapes:
        //    - Sibling 1: Codex (`t3-code.t3_thread_launch`, top-level `output.threadId`)
        //    - Sibling 2: Claude (`mcp__t3-code__t3_thread_launch`, `output.structuredContent.threadId`)
        //    - Sibling 3: Deferred MCP `tool_call` proxy (`mcp_t3-code_tool_call`, JSON content block)
        const parentRun1 = (yield* a.threads.getThreadShell(parent))!.activeRunId!;
        const sibling1Input = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Pre-upgrade Codex sibling 1",
          message: "Run 1",
          clientRequestId: "dev-1217-sib-codex",
        };
        const launch1 = yield* nativeCall(a, parent, "t3_thread_launch", sibling1Input);
        expect(launch1.isError, json(launch1.content)).not.toBe(true);
        const sibling1 = (yield* decodeLaunchReceipt(launch1.structuredContent)).threadId;
        const sibling2Input = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Pre-upgrade Claude sibling 2",
          message: "Run 1",
          contextThreadId: sibling1,
          clientRequestId: "dev-1217-sib-claude",
        };
        const sibling3Input = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Pre-upgrade deferred proxy sibling 3",
          message: "Run 1",
          clientRequestId: "dev-1217-sib-proxy",
        };
        const launch2 = yield* nativeCall(a, parent, "t3_thread_launch", sibling2Input);
        const launch3 = yield* nativeCall(a, parent, "t3_thread_launch", sibling3Input);
        expect(launch2.isError, json(launch2.content)).not.toBe(true);
        expect(launch3.isError, json(launch3.content)).not.toBe(true);
        const sibling2 = (yield* decodeLaunchReceipt(launch2.structuredContent)).threadId;
        const sibling3 = (yield* decodeLaunchReceipt(launch3.structuredContent)).threadId;
        const creation1 = yield* b.authority.forThread(sibling1);
        const creation2 = yield* b.authority.forThread(sibling2);
        const creation3 = yield* b.authority.forThread(sibling3);
        if (
          creation1 === undefined ||
          !("envelope" in creation1) ||
          creation2 === undefined ||
          !("envelope" in creation2) ||
          creation3 === undefined ||
          !("envelope" in creation3)
        )
          return yield* Effect.die("Missing sibling launch envelopes");

        // Simulate pre-upgrade origin DB (no peer_record_targets rows for any of the 3 siblings)
        // plus realistic provider projections and unrelated tool items in the same run.
        yield* aSql`DELETE FROM peer_record_targets WHERE record_id IN (${creation1.envelope.recordId}, ${creation2.envelope.recordId}, ${creation3.envelope.recordId})`;
        yield* insertTurnItem("turn-item:dev-1217-unrelated-search", parentRun1, 1, "completed", {
          toolName: "ToolSearch",
          input: { query: "t3_thread_launch" },
          output: { threadId: sibling1 },
        });
        yield* insertTurnItem("turn-item:dev-1217-local-launch", parentRun1, 2, "completed", {
          toolName: "t3-code.t3_thread_launch",
          input: { title: "Local sibling", clientRequestId: "dev-1217-local-only" },
          output: { threadId: sibling1 },
        });
        yield* insertTurnItem("turn-item:dev-1217-sib-codex", parentRun1, 3, "completed", {
          toolName: "t3-code.t3_thread_launch",
          input: sibling1Input,
          output: {
            threadId: sibling1,
            projectId: b.project.id,
            modelSelection: selection,
            status: "preparing",
          },
        });
        yield* insertTurnItem("turn-item:dev-1217-sib-claude", parentRun1, 4, "completed", {
          toolName: "mcp__t3-code__t3_thread_launch",
          input: sibling2Input,
          output: { structuredContent: { threadId: sibling2, projectId: b.project.id } },
        });
        yield* insertTurnItem("turn-item:dev-1217-sib-proxy", parentRun1, 5, "completed", {
          toolName: "mcp_t3-code_tool_call",
          input: { name: "t3_thread_launch", arguments: sibling3Input },
          output: [{ type: "text", text: JSON.stringify({ threadId: sibling3 }) }],
        });
        for (const [index, target] of [sibling1, sibling2, sibling3].entries()) {
          yield* activate(b, target);
          yield* completeActive(b, target, `dev-1217-sib-${index + 1}-r1-end`);
        }
        yield* completeActive(a, parent, "dev-1217-legacy-parent-r1-end");

        // Follow-up in parent run 2: each sibling recovers strictly to its own record and rejects cross-sibling supersededBy.
        const parentRun2 = yield* startParentRun("dev-1217-legacy-parent-r2", "Follow up siblings");
        const send1 = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: sibling1,
          message: "Follow up Codex sibling 1",
          mode: "auto",
          clientRequestId: "dev-1217-send-sib-1",
        });
        expect(send1.isError, json(send1.content)).not.toBe(true);
        const send1Envelope = (
          JSON.parse(
            (yield* aSql<{
              record_json: string;
            }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_thread_send' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`)[0]!
              .record_json,
          ) as { envelope: typeof creation1.envelope }
        ).envelope;
        // Before backfill, creation2 and creation3 MUST reject sibling1's send envelope.
        expect(
          (yield* a.authority.process(b.environmentId, generation, {
            id: "dev-1217-wrong-sib2-with-sib1",
            body: { type: "validate", envelope: creation2.envelope, supersededBy: send1Envelope },
          })).result.ok,
        ).toBe(false);
        expect(
          (yield* a.authority.process(b.environmentId, generation, {
            id: "dev-1217-wrong-sib3-with-sib1",
            body: { type: "validate", envelope: creation3.envelope, supersededBy: send1Envelope },
          })).result.ok,
        ).toBe(false);

        const send2 = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: sibling2,
          message: "Follow up Claude sibling 2",
          mode: "auto",
          clientRequestId: "dev-1217-send-sib-2",
        });
        const send3 = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: sibling3,
          message: "Follow up proxy sibling 3",
          mode: "auto",
          clientRequestId: "dev-1217-send-sib-3",
        });
        expect(send2.isError, json(send2.content)).not.toBe(true);
        expect(send3.isError, json(send3.content)).not.toBe(true);
        for (const [index, target] of [sibling1, sibling2, sibling3].entries()) {
          const effects = yield* bSql<{
            effect_id: string;
          }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
          yield* b.authority.checkEffect(effects[0]!.effect_id, target);
          yield* activate(b, target);
          const list = yield* nativeCall(b, target, "device_list", {});
          expect(list.isError, json(list.content)).not.toBe(true);
          if (index === 0) {
            const opened = yield* nativeCall(b, target, "device_open", {
              deviceId: "fixture-device382",
              platform: "android",
              clientRequestId: "dev-1217-open-sib-1",
            });
            expect(opened.isError, json(opened.content)).not.toBe(true);
          }
        }
        // Verify exact backfilled peer_record_targets for all 3 siblings.
        expect(
          yield* aSql<{
            thread_id: string;
          }>`SELECT thread_id FROM peer_record_targets WHERE record_id = ${creation1.envelope.recordId}`,
        ).toEqual([{ thread_id: sibling1 }]);
        expect(
          yield* aSql<{
            thread_id: string;
          }>`SELECT thread_id FROM peer_record_targets WHERE record_id = ${creation2.envelope.recordId}`,
        ).toEqual([{ thread_id: sibling2 }]);
        expect(
          yield* aSql<{
            thread_id: string;
          }>`SELECT thread_id FROM peer_record_targets WHERE record_id = ${creation3.envelope.recordId}`,
        ).toEqual([{ thread_id: sibling3 }]);

        // OpenCode 2 projects the script and its returned text, not a nested launch tool item.
        yield* aSql`DELETE FROM peer_record_targets WHERE record_id = ${creation1.envelope.recordId}`;
        yield* aSql`DELETE FROM orchestration_v2_projection_turn_items WHERE turn_item_id = 'turn-item:dev-1217-sib-codex'`;
        const executeOutput = JSON.stringify(launch1.structuredContent);
        const insertExecute = (id: string, input: typeof sibling1Input) =>
          insertTurnItem(id, parentRun1, 6, "completed", {
            toolName: "execute",
            input: { code: `return await tools.t3_thread_launch(${JSON.stringify(input)})` },
            output: executeOutput,
          });
        yield* insertExecute("turn-item:dev-1217-execute-unrelated", {
          ...sibling1Input,
          title: "Different launch returning the same text",
        });
        expect(
          (yield* a.authority.process(b.environmentId, generation, {
            id: "dev-1217-execute-unrelated",
            body: { type: "validate", envelope: creation1.envelope, supersededBy: send1Envelope },
          })).result.ok,
        ).toBe(false);
        yield* insertExecute("turn-item:dev-1217-execute", sibling1Input);
        const executeList = yield* nativeCall(b, sibling1, "device_list", {});
        expect(executeList.isError, json(executeList.content)).not.toBe(true);

        // 2. Failed, errored, or tampered tool records MUST NOT authorize pre-upgrade binding.
        const failedCheckInput = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Pre-upgrade failed-record check",
          message: "Run 1",
          clientRequestId: "dev-1217-failed-check",
        };
        const failedCheckLaunch = yield* nativeCall(
          a,
          parent,
          "t3_thread_launch",
          failedCheckInput,
        );
        expect(failedCheckLaunch.isError, json(failedCheckLaunch.content)).not.toBe(true);
        const failedCheckTarget = (yield* decodeLaunchReceipt(failedCheckLaunch.structuredContent))
          .threadId;
        const failedCheckCreation = yield* b.authority.forThread(failedCheckTarget);
        if (failedCheckCreation === undefined || !("envelope" in failedCheckCreation))
          return yield* Effect.die("Missing failed-check launch envelope");
        yield* aSql`DELETE FROM peer_record_targets WHERE record_id = ${failedCheckCreation.envelope.recordId}`;
        yield* insertTurnItem("turn-item:dev-1217-failed-status", parentRun2, 1, "failed", {
          toolName: "t3-code.t3_thread_launch",
          input: failedCheckInput,
          output: { threadId: failedCheckTarget },
        });
        yield* insertTurnItem("turn-item:dev-1217-error-output", parentRun2, 2, "completed", {
          toolName: "mcp__t3-code__t3_thread_launch",
          input: failedCheckInput,
          output: { isError: true, structuredContent: { threadId: failedCheckTarget } },
        });
        yield* insertTurnItem("turn-item:dev-1217-tampered-digest", parentRun2, 3, "completed", {
          toolName: "t3-code.t3_thread_launch",
          input: { ...failedCheckInput, title: "Tampered title" },
          output: { threadId: failedCheckTarget },
        });
        yield* activate(b, failedCheckTarget);
        yield* completeActive(b, failedCheckTarget, "dev-1217-failed-target-r1-end");
        yield* completeActive(a, parent, "dev-1217-legacy-parent-r2-end");

        yield* startParentRun("dev-1217-legacy-parent-r3", "Send failed check");
        const sendFailedCheck = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: failedCheckTarget,
          message: "Must fail closed without trustworthy launch evidence",
          mode: "auto",
          clientRequestId: "dev-1217-send-failed-check",
        });
        expect(sendFailedCheck.isError, json(sendFailedCheck.content)).not.toBe(true);
        const failedSendEnvelope = (
          JSON.parse(
            (yield* aSql<{
              record_json: string;
            }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_thread_send' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`)[0]!
              .record_json,
          ) as { envelope: typeof creation1.envelope }
        ).envelope;
        const rejectedFailedRecord = yield* a.authority.process(b.environmentId, generation, {
          id: "dev-1217-reject-failed-records",
          body: {
            type: "validate",
            envelope: failedCheckCreation.envelope,
            supersededBy: failedSendEnvelope,
          },
        });
        expect(rejectedFailedRecord.result.ok).toBe(false);

        // 3. Realistic lost launch reply via fixture `dropLaunchResponses` (no mocked bindTargetThread):
        //    destination creates and binds the thread before the HTTP reply drops, and origin's
        //    prepare-time deterministic peer_record_targets binding keeps follow-up authorized.
        yield* Ref.set(a.dropLaunchResponses, 1);
        const lostLaunch = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Lost-reply realistic worker",
          message: "Run 1",
          clientRequestId: "dev-1217-lost-reply-key",
        });
        expect(lostLaunch.isError).toBe(true);
        const lostBoundRows = yield* bSql<{
          thread_id: ThreadId;
        }>`SELECT thread_id FROM peer_thread_authority WHERE thread_id NOT IN (${sibling1}, ${sibling2}, ${sibling3}, ${failedCheckTarget})`;
        expect(lostBoundRows.length).toBe(1);
        const lostTarget = lostBoundRows[0]!.thread_id;
        const lostCreation = yield* b.authority.forThread(lostTarget);
        if (lostCreation === undefined || !("envelope" in lostCreation))
          return yield* Effect.die("Missing lost-reply launch envelope");
        expect(
          yield* aSql<{
            thread_id: string;
          }>`SELECT thread_id FROM peer_record_targets WHERE record_id = ${lostCreation.envelope.recordId}`,
        ).toEqual([{ thread_id: lostTarget }]);
        yield* activate(b, lostTarget);
        yield* completeActive(b, lostTarget, "dev-1217-lost-target-r1-end");
        yield* completeActive(a, parent, "dev-1217-legacy-parent-r3-end");

        const parentRun4 = yield* startParentRun("dev-1217-legacy-parent-r4", "Follow up lost");
        const sendLost = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: lostTarget,
          message: "Follow up lost-reply child",
          mode: "auto",
          clientRequestId: "dev-1217-send-lost",
        });
        expect(sendLost.isError, json(sendLost.content)).not.toBe(true);
        const lostSendEnvelope = (
          JSON.parse(
            (yield* aSql<{
              record_json: string;
            }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_thread_send' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`)[0]!
              .record_json,
          ) as { envelope: typeof creation1.envelope }
        ).envelope;
        // Cross-child rejection for lost-reply creation against sibling1 and vice versa.
        expect(
          (yield* a.authority.process(b.environmentId, generation, {
            id: "dev-1217-wrong-sib1-with-lost",
            body: {
              type: "validate",
              envelope: creation1.envelope,
              supersededBy: lostSendEnvelope,
            },
          })).result.ok,
        ).toBe(false);
        const lostEffects = yield* bSql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${lostTarget} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        yield* b.authority.checkEffect(lostEffects[0]!.effect_id, lostTarget);
        yield* activate(b, lostTarget);
        expect((yield* nativeCall(b, lostTarget, "device_list", {})).isError).not.toBe(true);

        // 4. Keyless pre-upgrade Codex launch: single keyless launch recovers; two sibling keyless
        //    launches in the same run fail closed because origin cannot distinguish them safely.
        const keylessSingleInput = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Pre-upgrade keyless Codex single",
          message: "Run 1",
        };
        const keylessSingleLaunch = yield* nativeCall(
          a,
          parent,
          "t3_thread_launch",
          keylessSingleInput,
        );
        expect(keylessSingleLaunch.isError, json(keylessSingleLaunch.content)).not.toBe(true);
        const keylessSingle = (yield* decodeLaunchReceipt(keylessSingleLaunch.structuredContent))
          .threadId;
        const keylessSingleCreation = yield* b.authority.forThread(keylessSingle);
        if (keylessSingleCreation === undefined || !("envelope" in keylessSingleCreation))
          return yield* Effect.die("Missing keyless single creation");
        yield* aSql`DELETE FROM peer_record_targets WHERE record_id = ${keylessSingleCreation.envelope.recordId}`;
        yield* insertTurnItem("turn-item:dev-1217-keyless-single", parentRun4, 1, "completed", {
          toolName: "t3-code.t3_thread_launch",
          input: keylessSingleInput,
          output: { threadId: keylessSingle, projectId: b.project.id, status: "preparing" },
        });
        yield* activate(b, keylessSingle);
        yield* completeActive(b, keylessSingle, "dev-1217-keyless-single-r1-end");
        yield* completeActive(a, parent, "dev-1217-legacy-parent-r4-end");

        const parentRun5 = yield* startParentRun("dev-1217-legacy-parent-r5", "Keyless tests");
        const sendKeylessSingle = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: keylessSingle,
          message: "Follow up keyless single",
          mode: "auto",
          clientRequestId: "dev-1217-send-keyless-single",
        });
        expect(sendKeylessSingle.isError, json(sendKeylessSingle.content)).not.toBe(true);
        const keylessEffects = yield* bSql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${keylessSingle} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        yield* b.authority.checkEffect(keylessEffects[0]!.effect_id, keylessSingle);
        yield* activate(b, keylessSingle);
        expect((yield* nativeCall(b, keylessSingle, "device_list", {})).isError).not.toBe(true);

        // Two keyless siblings in parentRun5 must fail closed when unbound.
        const keylessSibAInput = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Keyless sibling A",
          message: "Run 1",
        };
        const keylessSibBInput = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Keyless sibling B",
          message: "Run 1",
        };
        const keylessSibA = (yield* decodeLaunchReceipt(
          (yield* nativeCall(a, parent, "t3_thread_launch", keylessSibAInput)).structuredContent,
        )).threadId;
        const keylessSibB = (yield* decodeLaunchReceipt(
          (yield* nativeCall(a, parent, "t3_thread_launch", keylessSibBInput)).structuredContent,
        )).threadId;
        const keylessSibACreation = yield* b.authority.forThread(keylessSibA);
        const keylessSibBCreation = yield* b.authority.forThread(keylessSibB);
        if (
          keylessSibACreation === undefined ||
          !("envelope" in keylessSibACreation) ||
          keylessSibBCreation === undefined ||
          !("envelope" in keylessSibBCreation)
        )
          return yield* Effect.die("Missing keyless sibling creations");
        yield* aSql`DELETE FROM peer_record_targets WHERE record_id IN (${keylessSibACreation.envelope.recordId}, ${keylessSibBCreation.envelope.recordId})`;
        yield* insertTurnItem("turn-item:dev-1217-keyless-sib-a", parentRun5, 1, "completed", {
          toolName: "t3-code.t3_thread_launch",
          input: keylessSibAInput,
          output: { threadId: keylessSibA, projectId: b.project.id },
        });
        yield* insertTurnItem("turn-item:dev-1217-keyless-sib-b", parentRun5, 2, "completed", {
          toolName: "t3-code.t3_thread_launch",
          input: keylessSibBInput,
          output: { threadId: keylessSibB, projectId: b.project.id },
        });
        yield* completeActive(a, parent, "dev-1217-legacy-parent-r5-end");

        yield* startParentRun("dev-1217-legacy-parent-r6", "Ambiguous keyless follow-up");
        const sendKeylessSibA = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: keylessSibA,
          message: "Ambiguous keyless sibling must fail closed",
          mode: "auto",
          clientRequestId: "dev-1217-send-keyless-sib-a",
        });
        expect(sendKeylessSibA.isError, json(sendKeylessSibA.content)).not.toBe(true);
        const keylessSibASendEnvelope = (
          JSON.parse(
            (yield* aSql<{
              record_json: string;
            }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_thread_send' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`)[0]!
              .record_json,
          ) as { envelope: typeof creation1.envelope }
        ).envelope;
        expect(
          (yield* a.authority.process(b.environmentId, generation, {
            id: "dev-1217-ambiguous-keyless-siblings",
            body: {
              type: "validate",
              envelope: keylessSibACreation.envelope,
              supersededBy: keylessSibASendEnvelope,
            },
          })).result.ok,
        ).toBe(false);

        // Confirm every reverse control frame observed during the entire workflow stayed
        // within pre-existing frame union tags (mixed-version safe).
        expect(observedFrameTypes.size).toBeGreaterThan(0);
        for (const frameType of observedFrameTypes) {
          expect(preExistingFrameTypes.has(frameType)).toBe(true);
        }
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217: same-key retry after upgrade and pre-upgrade attachment transfer preserve original creation recovery and target isolation",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf("dev-1217-upgrade-b", "B", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true, deviceOwner: true },
        );
        const a = yield* makeNode(
          descriptorOf("dev-1217-upgrade-a", "A", { peerAuthority: 1 }),
          "disk",
          { attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("dev-1217-upgrade-parent");
        yield* seedParent(a, parent);

        const completeActive = (node: typeof a, threadId: ThreadId, eventId: string) =>
          Effect.gen(function* () {
            const activeRunId = (yield* node.threads.getThreadShell(threadId))?.activeRunId;
            if (activeRunId == null) return;
            const run = (yield* node.threads.getThreadRecords(threadId, ["runs"])).runs.find(
              (candidate) => candidate.id === activeRunId,
            );
            if (!run) return;
            const completedAt = yield* DateTime.now;
            yield* node.sink.write({
              events: [
                {
                  id: EventId.make(eventId),
                  type: "run.updated",
                  threadId,
                  runId: run.id,
                  providerInstanceId: instanceId,
                  occurredAt: completedAt,
                  payload: { ...run, status: "completed", completedAt },
                },
              ],
            });
          });
        const startParentRun = (id: string, text: string) =>
          Effect.gen(function* () {
            yield* a.threads.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(id),
              threadId: parent,
              messageId: MessageId.make(id),
              text,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
            });
            return yield* activate(a, parent);
          });

        const aSql = Context.get(a.database, SqlClient.SqlClient);
        const bSql = Context.get(b.database, SqlClient.SqlClient);
        const aLink = yield* a.links.get(b.environmentId);
        if (Option.isNone(aLink)) return yield* Effect.die("Missing A->B link");
        const generation = aLink.value.launchIdentity;

        // 1. Same-key retry after upgrade: post-upgrade retry binds a second record on A while B
        //    keeps original creation1; follow-up must authorize creation1 and reject unrelated siblings.
        const retryInput = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Same-key retry target",
          message: "Run 1",
          clientRequestId: "dev-1217-same-key-retry",
        };
        const retryLaunch1 = yield* nativeCall(a, parent, "t3_thread_launch", retryInput);
        expect(retryLaunch1.isError, json(retryLaunch1.content)).not.toBe(true);
        const retryTarget = (yield* decodeLaunchReceipt(retryLaunch1.structuredContent)).threadId;
        const retryCreation1 = yield* b.authority.forThread(retryTarget);
        if (retryCreation1 === undefined || !("envelope" in retryCreation1))
          return yield* Effect.die("Missing original retry creation envelope");
        // Launch an unrelated sibling in the same run to verify target isolation.
        const unrelatedLaunch = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Unrelated sibling",
          message: "Run 1",
          clientRequestId: "dev-1217-unrelated-sibling",
        });
        expect(unrelatedLaunch.isError, json(unrelatedLaunch.content)).not.toBe(true);
        const unrelatedTarget = (yield* decodeLaunchReceipt(unrelatedLaunch.structuredContent))
          .threadId;
        const unrelatedCreation = yield* b.authority.forThread(unrelatedTarget);
        if (unrelatedCreation === undefined || !("envelope" in unrelatedCreation))
          return yield* Effect.die("Missing unrelated creation envelope");
        yield* aSql`DELETE FROM peer_record_targets WHERE record_id IN (${retryCreation1.envelope.recordId}, ${unrelatedCreation.envelope.recordId})`;
        yield* activate(b, retryTarget);
        yield* completeActive(b, retryTarget, "dev-1217-retry-target-r1-end");
        yield* activate(b, unrelatedTarget);
        yield* completeActive(b, unrelatedTarget, "dev-1217-unrelated-target-r1-end");
        yield* completeActive(a, parent, "dev-1217-upgrade-parent-r1-end");

        // Post-upgrade same-key retry in parentRun2 binds a second record to retryTarget on A.
        yield* startParentRun("dev-1217-upgrade-parent-r2", "Retry launch with same key");
        const retryLaunch2 = yield* nativeCall(a, parent, "t3_thread_launch", retryInput);
        expect(retryLaunch2.isError, json(retryLaunch2.content)).not.toBe(true);
        expect((yield* decodeLaunchReceipt(retryLaunch2.structuredContent)).threadId).toBe(
          retryTarget,
        );
        // B must still map retryTarget to the original creation1 record.
        const boundOnB = yield* bSql<{
          record_id: string;
        }>`SELECT record_id FROM peer_thread_authority WHERE thread_id = ${retryTarget}`;
        expect(boundOnB).toEqual([{ record_id: retryCreation1.id }]);
        // A now has a second launch record bound to retryTarget, while creation1 is still absent.
        const boundOnABeforeFollowUp = yield* aSql<{
          record_id: string;
        }>`SELECT record_id FROM peer_record_targets WHERE thread_id = ${retryTarget}`;
        expect(boundOnABeforeFollowUp.length).toBe(1);
        expect(boundOnABeforeFollowUp[0]!.record_id).not.toBe(retryCreation1.envelope.recordId);
        yield* completeActive(a, parent, "dev-1217-upgrade-parent-r2-end");

        // Follow-up in parentRun3 recovers creation1 via the same-key retry binding and succeeds on device_list + device_open.
        const parentRun3 = yield* startParentRun(
          "dev-1217-upgrade-parent-r3",
          "Follow up retried child and launch attachment child",
        );
        const sendRetry = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: retryTarget,
          message: "Follow up after same-key retry",
          mode: "auto",
          clientRequestId: "dev-1217-send-retry-target",
        });
        expect(sendRetry.isError, json(sendRetry.content)).not.toBe(true);
        const retrySendEnvelope = (
          JSON.parse(
            (yield* aSql<{
              record_json: string;
            }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_thread_send' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`)[0]!
              .record_json,
          ) as { envelope: typeof retryCreation1.envelope }
        ).envelope;
        // Unrelated sibling MUST still be rejected against retryTarget's send envelope.
        expect(
          (yield* a.authority.process(b.environmentId, generation, {
            id: "dev-1217-unrelated-cannot-use-retry-send",
            body: {
              type: "validate",
              envelope: unrelatedCreation.envelope,
              supersededBy: retrySendEnvelope,
            },
          })).result.ok,
        ).toBe(false);
        const retryEffects = yield* bSql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${retryTarget} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        yield* b.authority.checkEffect(retryEffects[0]!.effect_id, retryTarget);
        yield* activate(b, retryTarget);
        expect((yield* nativeCall(b, retryTarget, "device_list", {})).isError).not.toBe(true);
        const openedRetry = yield* nativeCall(b, retryTarget, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-retry-target",
        });
        expect(openedRetry.isError, json(openedRetry.content)).not.toBe(true);
        expect(
          yield* aSql<{
            thread_id: string;
          }>`SELECT thread_id FROM peer_record_targets WHERE record_id = ${retryCreation1.envelope.recordId}`,
        ).toEqual([{ thread_id: retryTarget }]);

        // 2. Single pre-upgrade launch through real source-owned attachment transfer recovers via
        //    receipts + attachment_transfers (source ID vs forwarded destination ID).
        const pngBytes = new Uint8Array(
          Buffer.from(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII=",
            "base64",
          ),
        );
        const uploadMeta = {
          type: "image" as const,
          name: "capture.png",
          mimeType: "image/png",
          sizeBytes: pngBytes.byteLength,
        };
        const http = yield* HttpClient.HttpClient;
        const stageAttachment = Effect.fn("test.stageAttachment")(function* (uploadKey: string) {
          const prepared = yield* nativeCall(a, parent, "t3_attachment_prepare_upload", {
            upload: uploadMeta,
            clientRequestId: uploadKey,
          });
          expect(prepared.isError, json(prepared.content)).not.toBe(true);
          const issued = yield* decodeIssuedUpload(prepared.structuredContent);
          expect(
            (yield* http.execute(
              HttpClientRequest.post(`${a.url}${issued.relativeUrl}`).pipe(
                HttpClientRequest.setBody(HttpBody.uint8Array(pngBytes)),
              ),
            )).status,
          ).toBe(204);
          return { ...uploadMeta, id: issued.attachmentId };
        });
        const sourceAttachment = yield* stageAttachment("dev-1217-attach-upload");
        const attachLaunchInput = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Pre-upgrade attachment transfer worker",
          message: "Inspect transferred screenshot",
          attachments: [sourceAttachment],
          clientRequestId: "dev-1217-attach-launch-key",
        };
        const attachLaunch = yield* nativeCall(a, parent, "t3_thread_launch", attachLaunchInput);
        expect(attachLaunch.isError, json(attachLaunch.content)).not.toBe(true);
        const attachTarget = (yield* decodeLaunchReceipt(attachLaunch.structuredContent)).threadId;

        const attachMessages = (yield* b.threads.getThreadRecords(attachTarget, ["messages"]))
          .messages;
        const forwardedAttachmentId = attachMessages[0]?.attachments[0]?.id;
        expect(forwardedAttachmentId).toBeDefined();
        expect(forwardedAttachmentId).not.toBe(sourceAttachment.id);

        const attachCreation = yield* b.authority.forThread(attachTarget);
        if (attachCreation === undefined || !("envelope" in attachCreation))
          return yield* Effect.die("Missing attachment creation envelope");

        yield* aSql`DELETE FROM peer_record_targets WHERE record_id = ${attachCreation.envelope.recordId}`;
        const nowIso = DateTime.formatIso(yield* DateTime.now);
        yield* aSql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json)
          VALUES (${"turn-item:dev-1217-attach-launch"}, ${parent}, ${parentRun3}, 1, 'dynamic_tool', 'completed', ${nowIso}, ${JSON.stringify(
            {
              type: "dynamic_tool",
              status: "completed",
              toolName: "t3-code.t3_thread_launch",
              input: attachLaunchInput,
              output: { threadId: attachTarget, projectId: b.project.id, status: "preparing" },
            },
          )})`;
        yield* activate(b, attachTarget);
        yield* completeActive(b, attachTarget, "dev-1217-attach-target-r1-end");
        yield* completeActive(a, parent, "dev-1217-upgrade-parent-r3-end");

        const parentRun4 = yield* startParentRun(
          "dev-1217-upgrade-parent-r4",
          "Follow up attachment child and test ambiguous multi-launch run",
        );
        const sendAttach = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: attachTarget,
          message: "Follow up attachment worker",
          mode: "auto",
          clientRequestId: "dev-1217-send-attach-target",
        });
        expect(sendAttach.isError, json(sendAttach.content)).not.toBe(true);
        const attachEffects = yield* bSql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${attachTarget} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        yield* b.authority.checkEffect(attachEffects[0]!.effect_id, attachTarget);
        yield* activate(b, attachTarget);
        expect((yield* nativeCall(b, attachTarget, "device_list", {})).isError).not.toBe(true);
        const openedAttach = yield* nativeCall(b, attachTarget, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-attach-target",
        });
        expect(openedAttach.isError, json(openedAttach.content)).not.toBe(true);
        expect(
          yield* aSql<{
            thread_id: string;
          }>`SELECT thread_id FROM peer_record_targets WHERE record_id = ${attachCreation.envelope.recordId}`,
        ).toEqual([{ thread_id: attachTarget }]);

        // 3. Ambiguous multi-launch run with transferred attachment + bound sibling MUST fail closed
        //    so binding one sibling can never associate an attachment receipt with the wrong sibling.
        const ambigAttachment = yield* stageAttachment("dev-1217-ambig-attach-upload");
        const ambigAttachInput = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Ambiguous attachment sibling",
          message: "Inspect screenshot",
          attachments: [ambigAttachment],
          clientRequestId: "dev-1217-ambig-attach-key",
        };
        const ambigOtherInput = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Ambiguous sibling in same run",
          message: "Run 1",
          clientRequestId: "dev-1217-ambig-other-key",
        };
        const ambigAttachTarget = (yield* decodeLaunchReceipt(
          (yield* nativeCall(a, parent, "t3_thread_launch", ambigAttachInput)).structuredContent,
        )).threadId;
        const ambigOtherTarget = (yield* decodeLaunchReceipt(
          (yield* nativeCall(a, parent, "t3_thread_launch", ambigOtherInput)).structuredContent,
        )).threadId;
        const ambigAttachCreation = yield* b.authority.forThread(ambigAttachTarget);
        const ambigOtherCreation = yield* b.authority.forThread(ambigOtherTarget);
        if (
          ambigAttachCreation === undefined ||
          !("envelope" in ambigAttachCreation) ||
          ambigOtherCreation === undefined ||
          !("envelope" in ambigOtherCreation)
        )
          return yield* Effect.die("Missing ambiguous sibling creation envelopes");
        // Keep ambigAttachCreation bound and delete ambigOtherCreation's binding (and vice versa):
        // neither may recover via non-digest attachment fallback in a 2-launch run.
        yield* aSql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json)
          VALUES (${"turn-item:dev-1217-ambig-attach"}, ${parent}, ${parentRun4}, 1, 'dynamic_tool', 'completed', ${nowIso}, ${JSON.stringify(
            {
              type: "dynamic_tool",
              status: "completed",
              toolName: "t3-code.t3_thread_launch",
              input: ambigAttachInput,
              output: { threadId: ambigAttachTarget, projectId: b.project.id },
            },
          )})`;
        yield* aSql`DELETE FROM peer_record_targets WHERE record_id = ${ambigOtherCreation.envelope.recordId}`;
        yield* completeActive(a, parent, "dev-1217-upgrade-parent-r4-end");

        yield* startParentRun("dev-1217-upgrade-parent-r5", "Check ambiguous attachment isolation");
        const sendAmbigAttach = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: ambigAttachTarget,
          message: "Send to attachment sibling",
          mode: "auto",
          clientRequestId: "dev-1217-send-ambig-attach",
        });
        expect(sendAmbigAttach.isError, json(sendAmbigAttach.content)).not.toBe(true);
        const ambigAttachSendEnvelope = (
          JSON.parse(
            (yield* aSql<{
              record_json: string;
            }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_thread_send' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`)[0]!
              .record_json,
          ) as { envelope: typeof attachCreation.envelope }
        ).envelope;
        // Unbound wrong sibling cannot steal the attachment receipt even when the real sibling is bound.
        expect(
          (yield* a.authority.process(b.environmentId, generation, {
            id: "dev-1217-wrong-sibling-cannot-steal-bound-attach",
            body: {
              type: "validate",
              envelope: ambigOtherCreation.envelope,
              supersededBy: ambigAttachSendEnvelope,
            },
          })).result.ok,
        ).toBe(false);
        // Flip binding: bind ambigOtherCreation and unbind ambigAttachCreation; multi-launch
        // attachment recovery must still fail closed without record-specific digest proof.
        yield* aSql`INSERT INTO peer_record_targets (record_id, thread_id, legacy_thread_id, confirmed) VALUES (${ambigOtherCreation.envelope.recordId}, ${ambigOtherTarget}, NULL, 1) ON CONFLICT DO NOTHING`;
        yield* aSql`DELETE FROM peer_record_targets WHERE record_id = ${ambigAttachCreation.envelope.recordId}`;
        expect(
          (yield* a.authority.process(b.environmentId, generation, {
            id: "dev-1217-ambig-attach-fails-closed-in-multi-launch-run",
            body: {
              type: "validate",
              envelope: ambigAttachCreation.envelope,
              supersededBy: ambigAttachSendEnvelope,
            },
          })).result.ok,
        ).toBe(false);

        // 4. Valid legacy encoded thread ID accepted by destination retry must not conflict with
        //    origin's precomputed hashed ID and must stay bound across follow-up device calls.
        const legacyKey = "dev-1217-legacy-encoded-key";
        const legacyEncodedInput = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Legacy encoded ID worker",
          message: "Run 1",
          clientRequestId: legacyKey,
        };
        const originNamespace = `thread:${a.environmentId}:${parent}`;
        const scopedLegacyKey = `fwd:${Hex.encode(sha256(new TextEncoder().encode(`${originNamespace}\n${legacyKey}`)))}`;
        const legacyEncodedId = ThreadId.make(
          `mcp:launch:${encodeURIComponent(originNamespace)}:${encodeURIComponent(scopedLegacyKey)}`,
        );
        const hashedLegacyTarget = ThreadId.make(
          `mcp:launch:${requestDigest([originNamespace, scopedLegacyKey])}`,
        );
        expect(legacyEncodedId).not.toBe(hashedLegacyTarget);
        const bGrant = (yield* b.authority.grants)[0];
        if (!bGrant)
          return yield* Effect.die("Missing destination grant for legacy encoded launch");
        // Seed B with an accepted pre-existing legacy-encoded thread.create receipt + modern
        // bound mcp_request_receipts row so McpRequestReceipts.launchCommandId selects legacyEncodedId.
        const { environmentId: _omitEnv, ...forwardedLegacyBase } = legacyEncodedInput;
        const legacyReceiptId = requestDigest([
          originNamespace,
          "t3_thread_launch",
          scopedLegacyKey,
        ]);
        const legacyInputDigest = requestInputDigest({
          ...forwardedLegacyBase,
          clientRequestId: scopedLegacyKey,
        });
        const legacyGeneration = attachCreation.envelope.requestOwner?.generation;
        if (legacyGeneration === undefined)
          return yield* Effect.die("Missing requestOwner generation for legacy receipt");
        yield* bSql`INSERT INTO mcp_request_receipts (id, generation, input_digest, state)
          VALUES (${legacyReceiptId}, ${legacyGeneration}, ${legacyInputDigest}, 'bound')`;
        yield* b.threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make(legacyEncodedId),
          threadId: legacyEncodedId,
          projectId: b.project.id,
          title: legacyEncodedInput.title,
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "agent",
          creationSource: "mcp",
          linkOrigin: { sessionId: bGrant.sessionId, label: "A" },
        });
        yield* b.threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make("dev-1217-hashed-unused-seed"),
          threadId: hashedLegacyTarget,
          projectId: b.project.id,
          title: "Unused hashed ID target",
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "agent",
          creationSource: "mcp",
          linkOrigin: { sessionId: bGrant.sessionId, label: "A" },
        });

        const retriedLegacyLaunch = yield* nativeCall(
          a,
          parent,
          "t3_thread_launch",
          legacyEncodedInput,
        );
        expect(retriedLegacyLaunch.isError, json(retriedLegacyLaunch.content)).not.toBe(true);
        const returnedLegacyTarget = (yield* decodeLaunchReceipt(
          retriedLegacyLaunch.structuredContent,
        )).threadId;
        expect(returnedLegacyTarget).toBe(legacyEncodedId);
        const legacyEncodedCreation = yield* b.authority.forThread(legacyEncodedId);
        if (legacyEncodedCreation === undefined || !("envelope" in legacyEncodedCreation))
          return yield* Effect.die("Missing legacy encoded creation envelope");
        expect(
          yield* aSql<{
            thread_id: string;
            legacy_thread_id: string | null;
            confirmed: number;
          }>`SELECT thread_id, legacy_thread_id, confirmed FROM peer_record_targets WHERE record_id = ${legacyEncodedCreation.envelope.recordId}`,
        ).toEqual([{ thread_id: legacyEncodedId, legacy_thread_id: null, confirmed: 1 }]);
        yield* activate(b, legacyEncodedId);
        yield* completeActive(b, legacyEncodedId, "dev-1217-legacy-encoded-r1-end");
        yield* completeActive(a, parent, "dev-1217-upgrade-parent-r5-end");

        yield* startParentRun("dev-1217-upgrade-parent-r6", "Follow up legacy encoded child");
        const sendLegacyEncoded = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: legacyEncodedId,
          message: "Follow up legacy encoded ID",
          mode: "auto",
          clientRequestId: "dev-1217-send-legacy-encoded",
        });
        expect(sendLegacyEncoded.isError, json(sendLegacyEncoded.content)).not.toBe(true);
        const legacyEncodedEffects = yield* bSql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${legacyEncodedId} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        yield* b.authority.checkEffect(legacyEncodedEffects[0]!.effect_id, legacyEncodedId);
        yield* activate(b, legacyEncodedId);
        expect((yield* nativeCall(b, legacyEncodedId, "device_list", {})).isError).not.toBe(true);
        const openedLegacyEncoded = yield* nativeCall(b, legacyEncodedId, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-legacy-encoded",
        });
        expect(openedLegacyEncoded.isError, json(openedLegacyEncoded.content)).not.toBe(true);

        // Once confirmed to legacyEncodedId, the unused hashed ID MUST be rejected.
        const sendHashedWrong = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: hashedLegacyTarget,
          message: "Send to hashed thread instead of confirmed legacy ID",
          mode: "auto",
          clientRequestId: "dev-1217-send-hashed-wrong",
        });
        expect(sendHashedWrong.isError, json(sendHashedWrong.content)).not.toBe(true);
        const hashedSendEnvelope = (
          JSON.parse(
            (yield* aSql<{
              record_json: string;
            }>`SELECT record_json FROM peer_authority_records WHERE json_extract(record_json,'$.tool')='t3_thread_send' AND json_extract(record_json,'$.localThreadId')=${parent} ORDER BY rowid DESC LIMIT 1`)[0]!
              .record_json,
          ) as { envelope: typeof attachCreation.envelope }
        ).envelope;
        expect(
          (yield* a.authority.process(b.environmentId, generation, {
            id: "dev-1217-hashed-rejected-once-legacy-confirmed",
            body: {
              type: "validate",
              envelope: legacyEncodedCreation.envelope,
              supersededBy: hashedSendEnvelope,
            },
          })).result.ok,
        ).toBe(false);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(NodeServices.layer, FetchHttpClient.layer, layerFixtureHostServices),
      ),
    ),
);

it.live(
  "#1217: deterministic run-change or peer steer during async upstream owner-run validation fails closed",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf("dev-1217-race-b", "B", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true, deviceOwner: true },
        );
        const a = yield* makeNode(descriptorOf("dev-1217-race-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("dev-1217-race-parent");
        yield* seedParent(a, parent);

        const completeActive = (node: typeof a, threadId: ThreadId, eventId: string) =>
          Effect.gen(function* () {
            const activeRunId = (yield* node.threads.getThreadShell(threadId))?.activeRunId;
            if (activeRunId == null) return;
            const run = (yield* node.threads.getThreadRecords(threadId, ["runs"])).runs.find(
              (candidate) => candidate.id === activeRunId,
            );
            if (!run) return;
            const completedAt = yield* DateTime.now;
            yield* node.sink.write({
              events: [
                {
                  id: EventId.make(eventId),
                  type: "run.updated",
                  threadId,
                  runId: run.id,
                  providerInstanceId: instanceId,
                  occurredAt: completedAt,
                  payload: { ...run, status: "completed", completedAt },
                },
              ],
            });
          });

        const launch = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Owner-run race target",
          message: "Run 1",
          clientRequestId: "dev-1217-race-launch",
        });
        expect(launch.isError, json(launch.content)).not.toBe(true);
        const target = (yield* decodeLaunchReceipt(launch.structuredContent)).threadId;
        yield* activate(b, target);
        yield* completeActive(b, target, "dev-1217-race-target-r1-end");
        yield* completeActive(a, parent, "dev-1217-race-parent-r1-end");

        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-race-owner-r2"),
          threadId: target,
          messageId: MessageId.make("dev-1217-race-owner-r2"),
          text: "Owner run 2",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const ownerRun2 = yield* activate(b, target);
        const checked = yield* b.authority.checkDeviceThread(target);
        expect(checked.ownerRunId).toBe(ownerRun2);
        const ownerScope = {
          ...caller(b, target),
          capabilities: new Set(["orchestration", "device", "preview"] as const),
          authority: checked.record!,
          ownerDeviceRunId: ownerRun2,
        };

        // 1. Run switches from ownerRun2 to ownerRun3 while recheckInvocation awaits upstream validation.
        const inFlight1 = yield* Deferred.make<void>();
        const release1 = yield* Deferred.make<void>();
        const inFlight2 = yield* Deferred.make<void>();
        const release2 = yield* Deferred.make<void>();
        let gateStage = 1;
        const originalProcess = a.authority.process;
        const processSpy = vi
          .spyOn(a.authority, "process")
          .mockImplementation((peer, generation, frame) => {
            if (frame.body.type === "validate" && frame.body.ownerLocal === true) {
              if (gateStage === 1) {
                gateStage = 0;
                return Deferred.succeed(inFlight1, undefined).pipe(
                  Effect.andThen(Deferred.await(release1)),
                  Effect.andThen(originalProcess(peer, generation, frame)),
                );
              }
              if (gateStage === 2) {
                gateStage = 0;
                return Deferred.succeed(inFlight2, undefined).pipe(
                  Effect.andThen(Deferred.await(release2)),
                  Effect.andThen(originalProcess(peer, generation, frame)),
                );
              }
            }
            return originalProcess(peer, generation, frame);
          });
        yield* Effect.addFinalizer(() => Effect.sync(() => processSpy.mockRestore()));

        const pendingRecheck = yield* Effect.forkScoped(
          b.authority.recheckInvocation(ownerScope, "device", target),
        );
        yield* Deferred.await(inFlight1);

        yield* completeActive(b, target, "dev-1217-race-owner-r2-end");
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("dev-1217-race-owner-r3"),
          threadId: target,
          messageId: MessageId.make("dev-1217-race-owner-r3"),
          text: "Owner run 3",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const ownerRun3 = yield* activate(b, target);
        yield* Deferred.succeed(release1, undefined);

        const recheckOutcome = yield* Fiber.join(pendingRecheck).pipe(Effect.result);
        expect(recheckOutcome._tag).toBe("Failure");
        if (recheckOutcome._tag === "Failure")
          expect(recheckOutcome.failure.message).toContain(
            "The original owner run is no longer active.",
          );

        // 2. Peer steers into ownerRun3 (records peer_run_authority) while checkDeviceThread awaits upstream validation.
        gateStage = 2;
        const pendingDeviceCheck = yield* Effect.forkScoped(b.authority.checkDeviceThread(target));
        yield* Deferred.await(inFlight2);
        const bSql = Context.get(b.database, SqlClient.SqlClient);
        yield* bSql`INSERT INTO peer_run_authority (run_id, record_id) VALUES (${ownerRun3}, ${checked.record!.id})`;
        yield* Deferred.succeed(release2, undefined);

        const checkOutcome = yield* Fiber.join(pendingDeviceCheck).pipe(Effect.result);
        expect(checkOutcome._tag).toBe("Failure");
        if (checkOutcome._tag === "Failure")
          expect(checkOutcome.failure.message).toContain(
            "The original owner run is no longer active.",
          );
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "round7: private webhook URLs retain the frozen runtime ceiling after destination mode increase",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("r7-webhook-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("r7-webhook-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("r7-webhook-source");
        yield* seedParent(a, parent);
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("r7-source-auto"),
          threadId: parent,
          runtimeMode: "auto",
        });
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({ ...grant, resourceScope: "environment-resources" });
        const launched = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Frozen auto child",
          message: "Work",
          clientRequestId: "r7-webhook-child",
        });
        expect(launched.isError, json(launched.content)).not.toBe(true);
        const child = (yield* decodeLaunchReceipt(launched.structuredContent)).threadId;
        yield* activate(b, child);
        expect((yield* b.authority.checkThread(child))?.ceiling.runtimeMode).toBe("auto");
        const fixture = yield* b.scheduled.upsert({
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          title: "Full access webhook",
          prompt: "Never executed",
          enabled: false,
          schedule: { type: "webhook" },
          projectId: b.project.id,
          threadId: null,
          workspaceStrategy: { type: "root" },
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          createdBy: "user",
          creationSource: "web",
        });
        expect(fixture.task.webhook?.url).toBeTruthy();
        const list = () =>
          Effect.gen(function* () {
            const result = yield* nativeCall(b, child, "list_scheduled_tasks", {});
            expect(result.isError, json(result.content)).not.toBe(true);
            return (yield* decodeScheduledTaskList(result.structuredContent)).tasks.find(
              (t) => t.scheduledTaskId === fixture.task.id,
            );
          });
        const narrow = yield* list();
        expect(narrow).toBeDefined();
        expect(narrow?.webhookUrl).toBeUndefined();
        yield* b.threads.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("r7-destination-full"),
          threadId: child,
          runtimeMode: "full-access",
        });
        expect((yield* b.authority.checkThread(child))?.ceiling.runtimeMode).toBe("auto");
        const elevated = yield* list();
        const write = yield* nativeCall(b, child, "update_scheduled_task", {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          scheduledTaskId: fixture.task.id,
          title: "Forbidden higher-mode edit",
        });
        const stored = (yield* b.scheduled.list()).tasks.find((t) => t.id === fixture.task.id);
        expect(write.isError).toBe(true);
        expect(stored?.title).toBe("Full access webhook");
        expect({
          frozenMode: (yield* b.authority.checkThread(child))?.ceiling.runtimeMode,
          metadataVisible: elevated !== undefined,
          privateUrlVisible: elevated?.webhookUrl !== undefined,
          writeDenied: write.isError === true,
        }).toEqual({
          frozenMode: "auto",
          metadataVisible: true,
          privateUrlVisible: false,
          writeDenied: true,
        });
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "round7: private webhook URLs retain current originating runtime after source narrowing",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("r7-webhook-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("r7-webhook-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("r7-webhook-source");
        yield* seedParent(a, parent);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({ ...grant, resourceScope: "environment-resources" });
        const launched = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Frozen auto child",
          message: "Work",
          clientRequestId: "r7-webhook-child",
        });
        expect(launched.isError, json(launched.content)).not.toBe(true);
        const child = (yield* decodeLaunchReceipt(launched.structuredContent)).threadId;
        yield* activate(b, child);
        expect((yield* b.authority.checkThread(child))?.ceiling.runtimeMode).toBe("full-access");
        // Only creation returns a webhook URL; lists and updates never do.
        const scheduled = yield* nativeCall(b, child, "schedule_task", {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          title: "Full access webhook",
          prompt: "Never executed",
          enabled: false,
          schedule: { type: "webhook" },
          bindToCurrentThread: false,
          clientRequestId: "r7-webhook-create",
        });
        expect(scheduled.isError, json(scheduled.content)).not.toBe(true);
        const created = yield* decodeScheduledTaskCreation(scheduled.structuredContent);
        if ("type" in created) return yield* Effect.die("Expected a scheduled task");
        expect(created.webhookUrl).toBeTruthy();
        const fixture = { task: { id: created.scheduledTaskId } };
        expect(
          (yield* b.scheduled.list()).tasks.find((t) => t.id === fixture.task.id)?.runtimeMode,
        ).toBe("full-access");
        const list = () =>
          Effect.gen(function* () {
            const result = yield* nativeCall(b, child, "list_scheduled_tasks", {});
            expect(result.isError, json(result.content)).not.toBe(true);
            return (yield* decodeScheduledTaskList(result.structuredContent)).tasks.find(
              (t) => t.scheduledTaskId === fixture.task.id,
            );
          });
        const narrow = yield* list();
        expect(narrow).toBeDefined();
        expect(narrow?.webhookUrl).toBeUndefined();
        yield* a.threads.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("r7-source-narrow"),
          threadId: parent,
          runtimeMode: "auto",
        });
        expect((yield* b.authority.checkThread(child))?.ceiling.runtimeMode).toBe("auto");
        const elevated = yield* list();
        const write = yield* nativeCall(b, child, "update_scheduled_task", {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          scheduledTaskId: fixture.task.id,
          title: "Forbidden higher-mode edit",
        });
        const stored = (yield* b.scheduled.list()).tasks.find((t) => t.id === fixture.task.id);
        expect(write.isError).toBe(true);
        expect(stored?.title).toBe("Full access webhook");
        expect({
          frozenMode: (yield* b.authority.checkThread(child))?.ceiling.runtimeMode,
          metadataVisible: elevated !== undefined,
          privateUrlVisible: elevated?.webhookUrl !== undefined,
          writeDenied: write.isError === true,
        }).toEqual({
          frozenMode: "auto",
          metadataVisible: true,
          privateUrlVisible: false,
          writeDenied: true,
        });
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("round8-cancel: native task cancellation must retain live originating mode ceilings", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("r8-cancel-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("r8-cancel-a", "A", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const source = ThreadId.make("r8-cancel-source");
      yield* seedParent(a, source);
      const launched = yield* nativeCall(a, source, "t3_thread_launch", {
        environmentId: b.environmentId,
        projectId: b.project.id,
        modelSelection: selection,
        title: "Remote parent",
        message: "Work",
        clientRequestId: "r8-cancel-parent",
      });
      expect(launched.isError, json(launched.content)).not.toBe(true);
      const parent = (yield* decodeLaunchReceipt(launched.structuredContent)).threadId;
      yield* activate(b, parent);
      const delegated = yield* nativeCall(b, parent, "delegate_task", {
        task: "Local child",
        mode: "async",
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
        clientRequestId: "r8-cancel-child",
        target: { providerInstanceId: instanceId, model: "gpt-5.4" },
      });
      expect(delegated.isError, json(delegated.content)).not.toBe(true);
      const taskId = (yield* decodeTaskReceipt(delegated.structuredContent)).taskId;
      const task = (yield* b.threads.getThreadRecords(parent, ["subagents"])).subagents.find(
        (t) => t.id === taskId,
      )!;
      const child = task.childThreadId;
      if (child === null) return yield* Effect.die("Missing local delegated child");
      const runId = yield* activate(b, child);
      expect((yield* b.threads.getThreadShell(child))?.runtimeMode).toBe("full-access");
      yield* a.threads.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("r8-cancel-source-auto"),
        threadId: source,
        runtimeMode: "auto",
      });
      expect((yield* b.authority.checkThread(parent))?.ceiling.runtimeMode).toBe("auto");
      const interrupt = yield* nativeCall(b, parent, "t3_thread_interrupt", {
        threadId: child,
        clientRequestId: "r8-cancel-interrupt-control",
      });
      expect(interrupt.isError).toBe(true);
      const before = (yield* b.threads.getThreadRecords(child, ["runs"])).runs.find(
        (r) => r.id === runId,
      )!;
      expect(before.status).toBe("running");
      const sql = Context.get(b.database, SqlClient.SqlClient);
      const effectsBefore =
        yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} ORDER BY effect_id`;
      const taskBefore = (yield* b.threads.getThreadRecords(parent, ["subagents"])).subagents.find(
        (t) => t.id === taskId,
      )!;
      const cancel = yield* nativeCall(b, parent, "task_cancel", {
        taskId,
        clientRequestId: "r8-cancel-effective",
      });
      const after = (yield* b.threads.getThreadRecords(child, ["runs"])).runs.find(
        (r) => r.id === runId,
      )!;
      expect(
        {
          effectiveMode: (yield* b.authority.checkThread(parent))?.ceiling.runtimeMode,
          interruptDenied: interrupt.isError === true,
          cancelDenied: cancel.isError === true,
          childStatus: after.status,
        },
        json(cancel),
      ).toEqual({
        effectiveMode: "auto",
        interruptDenied: true,
        cancelDenied: true,
        childStatus: "running",
      });
      expect(
        yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} ORDER BY effect_id`,
      ).toEqual(effectsBefore);
      const taskAfter = (yield* b.threads.getThreadRecords(parent, ["subagents"])).subagents.find(
        (t) => t.id === taskId,
      )!;
      expect(taskAfter.completionDelivery).toEqual(taskBefore.completionDelivery);
      yield* a.threads.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("r8-cancel-source-restored"),
        threadId: source,
        runtimeMode: "full-access",
      });
      const permitted = yield* nativeCall(b, parent, "task_cancel", {
        taskId,
        clientRequestId: "r8-cancel-effective",
      });
      expect(permitted.isError, json(permitted)).not.toBe(true);
      expect(permitted.structuredContent).toMatchObject({ taskId, status: "cancel_requested" });
      expect(
        (yield* b.threads.getThreadRecords(child, ["runs"])).runs.find((r) => r.id === runId)
          ?.status,
      ).toBe("interrupted");
      expect(
        (yield* b.threads.getThreadRecords(parent, ["subagents"])).subagents.find(
          (t) => t.id === taskId,
        )?.completionDelivery?.state,
      ).toBe("disposed");
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "round8-cancel-plan: native task cancellation must retain live originating mode ceilings",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("r8-cancel-b", "B", { peerAuthority: 1 }));
        const a = yield* makeNode(descriptorOf("r8-cancel-a", "A", { peerAuthority: 1 }));
        yield* linkTo(a.links, b, "full-access");
        const source = ThreadId.make("r8-cancel-source");
        yield* seedParent(a, source);
        const launched = yield* nativeCall(a, source, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Remote parent",
          message: "Work",
          clientRequestId: "r8-cancel-parent",
        });
        expect(launched.isError, json(launched.content)).not.toBe(true);
        const parent = (yield* decodeLaunchReceipt(launched.structuredContent)).threadId;
        yield* activate(b, parent);
        const delegated = yield* nativeCall(b, parent, "delegate_task", {
          task: "Local child",
          mode: "async",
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
          clientRequestId: "r8-cancel-child",
          target: { providerInstanceId: instanceId, model: "gpt-5.4" },
        });
        expect(delegated.isError, json(delegated.content)).not.toBe(true);
        const taskId = (yield* decodeTaskReceipt(delegated.structuredContent)).taskId;
        const task = (yield* b.threads.getThreadRecords(parent, ["subagents"])).subagents.find(
          (t) => t.id === taskId,
        )!;
        const child = task.childThreadId;
        if (child === null) return yield* Effect.die("Missing local delegated child");
        const runId = yield* activate(b, child);
        expect((yield* b.threads.getThreadShell(child))?.runtimeMode).toBe("full-access");
        yield* a.threads.dispatch({
          type: "thread.interaction-mode.set",
          commandId: CommandId.make("r8-cancel-source-auto"),
          threadId: source,
          interactionMode: "plan",
        });
        expect((yield* b.authority.checkThread(parent))?.ceiling.interactionMode).toBe("plan");
        const interrupt = yield* nativeCall(b, parent, "t3_thread_interrupt", {
          threadId: child,
          clientRequestId: "r8-cancel-interrupt-control",
        });
        expect(interrupt.isError).toBe(true);
        const before = (yield* b.threads.getThreadRecords(child, ["runs"])).runs.find(
          (r) => r.id === runId,
        )!;
        expect(before.status).toBe("running");
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const effectsBefore =
          yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} ORDER BY effect_id`;
        const taskBefore = (yield* b.threads.getThreadRecords(parent, [
          "subagents",
        ])).subagents.find((t) => t.id === taskId)!;
        const cancel = yield* nativeCall(b, parent, "task_cancel", {
          taskId,
          clientRequestId: "r8-cancel-effective",
        });
        const after = (yield* b.threads.getThreadRecords(child, ["runs"])).runs.find(
          (r) => r.id === runId,
        )!;
        expect(
          {
            effectiveMode: (yield* b.authority.checkThread(parent))?.ceiling.interactionMode,
            interruptDenied: interrupt.isError === true,
            cancelDenied: cancel.isError === true,
            childStatus: after.status,
          },
          json(cancel),
        ).toEqual({
          effectiveMode: "plan",
          interruptDenied: true,
          cancelDenied: true,
          childStatus: "running",
        });
        expect(
          yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} ORDER BY effect_id`,
        ).toEqual(effectsBefore);
        const taskAfter = (yield* b.threads.getThreadRecords(parent, ["subagents"])).subagents.find(
          (t) => t.id === taskId,
        )!;
        expect(taskAfter.completionDelivery).toEqual(taskBefore.completionDelivery);
        yield* a.threads.dispatch({
          type: "thread.interaction-mode.set",
          commandId: CommandId.make("r8-cancel-source-restored"),
          threadId: source,
          interactionMode: "default",
        });
        const permitted = yield* nativeCall(b, parent, "task_cancel", {
          taskId,
          clientRequestId: "r8-cancel-effective",
        });
        expect(permitted.isError, json(permitted)).not.toBe(true);
        expect(permitted.structuredContent).toMatchObject({ taskId, status: "cancel_requested" });
        expect(
          (yield* b.threads.getThreadRecords(child, ["runs"])).runs.find((r) => r.id === runId)
            ?.status,
        ).toBe("interrupted");
        expect(
          (yield* b.threads.getThreadRecords(parent, ["subagents"])).subagents.find(
            (t) => t.id === taskId,
          )?.completionDelivery?.state,
        ).toBe("disposed");
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("a write whose tool declares no request key still runs on a linked environment", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("keyless-b", "B", { peerAuthority: 1 }), "memory", {
        attachmentRequests: true,
      });
      const a = yield* makeNode(descriptorOf("keyless-a", "A", { peerAuthority: 1 }), "memory", {
        attachmentRequests: true,
      });
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("keyless-parent");
      yield* seedParent(a, parent);
      const clone = { remoteUrl: "https://example.test/repo.git", destinationPath: "/repo" };
      const cloned = yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_clone,
        b.environmentId,
        clone,
      );
      expect(cloned.cwd).toBe("/repo");
      // The import's own handler refuses the date, so the call got past the argument check.
      const refused = yield* a.forwarding
        .call(caller(a, parent), ProjectToolkit.tools.t3_thread_import, b.environmentId, {
          source: { environmentId: a.environmentId, threadId: parent, handoffId: "keyless" },
          projectId: b.project.id,
          title: "Moved",
          modelSelection: selection,
          messages: [{ role: "user", text: "Work", createdAt: "not a date" }],
        })
        .pipe(Effect.flip);
      expect(refused.message).toBe("Every message needs a createdAt that is a date.");
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "remote top-level worker launches inherit and persist the caller reference across turns and refuse unscoped callers",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf("worker-ref-b", "B", { peerAuthority: 1 }),
          "memory",
          {
            attachmentRequests: true,
          },
        );
        const a = yield* makeNode(
          descriptorOf("worker-ref-a", "A", { peerAuthority: 1 }),
          "memory",
          {
            attachmentRequests: true,
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const unscopedParent = ThreadId.make("worker-ref-unscoped");
        const scopedParent = ThreadId.make("worker-ref-scoped");
        yield* seedParent(a, unscopedParent, undefined, undefined, { unscoped: true });
        yield* seedParent(a, scopedParent);

        // Unscoped caller is refused at the source before reaching the peer.
        const refused = yield* nativeCall(a, unscopedParent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          prismRole: "worker",
          title: "Unscoped remote worker",
          message: "Work without an issue",
          clientRequestId: "worker-ref-unscoped-key",
        });
        expect(refused.isError).toBe(true);
        expect(json(refused.content)).toContain(
          "Starting a worker requires an Issue or PR reference",
        );

        // Scoped caller succeeds for both omitted and explicit inherit purposeIntent.
        const omittedReq = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          prismRole: "worker",
          title: "Scoped remote worker (omitted)",
          message: "Implement the fix",
          clientRequestId: "worker-ref-omitted-key",
        };
        const inheritReq = {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          prismRole: "worker",
          title: "Scoped remote worker (inherit)",
          message: "Implement the fix",
          purposeIntent: { version: 1, intent: { type: "inherit" } },
          clientRequestId: "worker-ref-inherit-key",
        };
        const firstOmitted = yield* nativeCall(a, scopedParent, "t3_thread_launch", omittedReq);
        expect(firstOmitted.isError, json(firstOmitted.content)).not.toBe(true);
        const omittedThreadId = (yield* decodeLaunchReceipt(firstOmitted.structuredContent))
          .threadId;

        const firstInherit = yield* nativeCall(a, scopedParent, "t3_thread_launch", inheritReq);
        expect(firstInherit.isError, json(firstInherit.content)).not.toBe(true);
        const inheritThreadId = (yield* decodeLaunchReceipt(firstInherit.structuredContent))
          .threadId;

        for (const workerThreadId of [omittedThreadId, inheritThreadId]) {
          const workerRuns = (yield* b.threads.getThreadRecords(workerThreadId, ["runs"])).runs;
          expect(workerRuns).toHaveLength(1);
          expect(workerRuns[0]?.purpose?.scope).toMatchObject({
            type: "single",
            reference: { host: "github.com", repository: "example/repo", kind: "issue", number: 1 },
          });
        }

        // Move scopedParent to a later unscoped turn, then to Issue #2; retries still return original threads.
        const activeId = (yield* a.threads.getThreadShell(scopedParent))!.activeRunId!;
        yield* a.threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("worker-ref-stop-1"),
          threadId: scopedParent,
          runId: activeId,
          holdQueue: true,
        });
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("worker-ref-unscoped-turn"),
          threadId: scopedParent,
          messageId: MessageId.make("worker-ref-unscoped-msg"),
          text: "Now unscoped",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
        });
        yield* activate(a, scopedParent);

        const retryOmittedUnscoped = yield* nativeCall(
          a,
          scopedParent,
          "t3_thread_launch",
          omittedReq,
        );
        expect(retryOmittedUnscoped.isError, json(retryOmittedUnscoped.content)).not.toBe(true);
        expect((yield* decodeLaunchReceipt(retryOmittedUnscoped.structuredContent)).threadId).toBe(
          omittedThreadId,
        );

        const unscopedRunId = (yield* a.threads.getThreadShell(scopedParent))!.activeRunId!;
        yield* a.threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("worker-ref-stop-2"),
          threadId: scopedParent,
          runId: unscopedRunId,
          holdQueue: true,
        });
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("worker-ref-issue2-turn"),
          threadId: scopedParent,
          messageId: MessageId.make("worker-ref-issue2-msg"),
          text: "Now on issue 2",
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
                repository: "example/repo",
                kind: "issue",
                number: 2,
              },
            },
          },
        });
        yield* activate(a, scopedParent);

        const retryInheritIssue2 = yield* nativeCall(
          a,
          scopedParent,
          "t3_thread_launch",
          inheritReq,
        );
        expect(retryInheritIssue2.isError, json(retryInheritIssue2.content)).not.toBe(true);
        expect((yield* decodeLaunchReceipt(retryInheritIssue2.structuredContent)).threadId).toBe(
          inheritThreadId,
        );
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);
