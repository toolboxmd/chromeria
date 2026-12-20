import { migrateLinkOrigins } from "./migrateLinkOrigins.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import { layerFixtureHostServices } from "./PeerAuthority.workflow.fixture.ts";
import { PeerDispatchAuthority } from "./peerEffectAuthority.ts";
import { assertNotLinked } from "../mcp/linkOrigin.ts";
import * as Clock from "effect/Clock";
import * as Fiber from "effect/Fiber";
import * as Deferred from "effect/Deferred";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Ref from "effect/Ref";
import { purposeFromCauses } from "../orchestration-v2/ExecutionPurpose.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import * as Schema from "effect/Schema";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CommandId, EventId, MessageId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { uniformPeerGrant } from "@t3tools/contracts/peerAuthority";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as PeerAuthority from "./PeerAuthority.ts";
import { descriptorOf, linkTo } from "./PeerLinks.testkit.ts";
import * as Environment from "../environment/ServerEnvironment.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import { ProjectToolkit } from "../mcp/toolkits/project/tools.ts";
import { OrchestratorToolkit } from "../mcp/toolkits/orchestrator/tools.ts";
import {
  activate,
  activeProvider,
  automationAdapter,
  automationReply,
  automationWorkspace,
  drainAutomationRun,
  decodeAutomationScheduleReceipt,
  decodeAutomationSpectrumResult,
  traceAutomationValidation,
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
  type Node as PeerNode,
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
  "#1440: historical link evidence and failed launches survive rebuilding all projections",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(descriptorOf("migration-a", "A"), "disk");
        const b = yield* makeNode(descriptorOf("migration-b", "B"), "disk");
        const sql = Context.get(a.database, SqlClient.SqlClient);
        yield* sql`DROP TABLE IF EXISTS fork_link_origins_migrated`;
        const origin = { sessionId: "historical", label: "Original" };
        for (const kind of ["full", "restricted", "missing", "replaced"]) {
          const id = ThreadId.make(kind);
          yield* seedParent(a, id, origin);
          const { task: schedule } = yield* a.scheduled.upsert({
            purposeIntent: { version: 1, intent: { type: "unscoped" } },
            title: kind,
            prompt: "Unscheduled",
            enabled: false,
            schedule: { type: "interval", everyMs: 60000 },
            projectId: a.project.id,
            threadId: null,
            workspaceStrategy: { type: "root" },
            modelSelection: selection,
            runtimeMode: "full-access",
            interactionMode: "default",
            createdBy: "user",
            creationSource: "web",
            linkOrigin: origin,
          });
          if (kind === "missing") continue;
          const record = {
            id,
            sessionId: origin.sessionId,
            ceiling: {
              runtimeMode: "full-access",
              interactionMode: "default",
              onward: kind !== "restricted",
              resourceScope: kind === "restricted" ? "created-work" : "environment-resources",
            },
          };
          const [current] = yield* sql<{
            incarnation: string;
          }>`SELECT incarnation FROM scheduled_task_request_incarnations WHERE task_id=${schedule.id}`;
          if (current === undefined) return yield* Effect.die("Missing schedule incarnation");
          const certificate = {
            id,
            audience: a.environmentId,
            binding: {
              kind: "schedule",
              resourceId: schedule.id,
              projectId: a.project.id,
              incarnation: kind === "replaced" ? "obsolete" : current.incarnation,
            },
            graph: { records: [{ environmentId: a.environmentId, record }] },
            ceiling: record.ceiling,
          };
          yield* sql`UPDATE scheduled_tasks SET schedule_json=json_set(schedule_json,'$.certificateId',${id}) WHERE task_id=${schedule.id}`;
          yield* sql`INSERT INTO fork_automation_certificates(id,certificate_json) VALUES(${id},${json(certificate)})`;
          yield* sql`INSERT INTO fork_automation_bindings(kind,resource_id,certificate_id) VALUES('schedule',${schedule.id},${id})`;
          yield* sql`INSERT INTO peer_authority_records(id,record_json) VALUES(${id},${json(record)})`;
          yield* sql`INSERT INTO peer_thread_authority(thread_id,record_id) VALUES(${id},${id})`;
        }
        const parent = ThreadId.make("migration-parent");
        yield* seedParent(a, parent);
        yield* linkTo(a.links, b, "full-access");
        const { taskId } = yield* delegate(a, b, parent, "migration-task");
        yield* a.stopConnections;
        const task = (yield* a.threads.getThreadRecords(parent, ["subagents"])).subagents[0]!;
        const { threadId: _child, ...remote } = task.remoteChild!;
        yield* a.sink.write({
          events: [
            {
              type: "subagent.updated",
              id: EventId.make("failed-launch"),
              nodeId: taskId,
              threadId: parent,
              occurredAt: yield* DateTime.now,
              payload: {
                ...task,
                status: "failed",
                result: "Launch refused",
                remoteChild: {
                  ...remote,
                  stoppedThere: true,
                  launchError: "refused",
                  stop: { requestId: "orphan", state: "pending" },
                },
              },
            },
          ],
        });
        yield* sql`INSERT INTO peer_return_pairs(task_id,record_id,pair_json) VALUES(${taskId},'full',${json({ taskId, childThreadId: "never-created" })})`;
        const store = yield* EventStore.layer.pipe(
          Layer.provide(Layer.succeedContext(a.database)),
          Layer.build,
          Effect.map(Context.get(EventStore.EventStoreV2)),
        );
        const migrate = migrateLinkOrigins.pipe(
          Effect.provideService(ProjectionStore.ProjectionStoreV2, a.projections),
          Effect.provideService(EventStore.EventStoreV2, store),
          Effect.provideService(SqlClient.SqlClient, sql),
        );
        yield* migrate;
        const schedules = (yield* a.scheduled.list()).tasks;
        expect(
          schedules.filter((s) => s.linkOrigin?.access === "full-access").map((s) => s.title),
        ).toEqual(["full"]);
        expect(
          yield* store.read({ threadId: ThreadId.make("never-created") }).pipe(Stream.runCollect),
        ).toEqual([]);
        const sequence = yield* store.latestSequence();
        yield* migrate;
        expect(yield* store.latestSequence()).toBe(sequence);
        const rebuilt = Context.get(
          yield* ProjectionStore.layerMemory.pipe(Layer.build),
          ProjectionStore.ProjectionStoreV2,
        );
        yield* rebuilt.applyStoredEvents(yield* store.read().pipe(Stream.runCollect));
        for (const view of [a.projections, rebuilt]) {
          expect((yield* view.getThreadShell(ThreadId.make("full")))?.linkOrigin?.access).toBe(
            "full-access",
          );
          for (const id of ["restricted", "missing"])
            expect((yield* view.getThreadShell(ThreadId.make(id)))?.linkOrigin).toEqual(origin);
          const failed = (yield* view.getThreadRecords(parent, ["subagents"])).subagents[0]!;
          expect(failed.remoteChild?.threadId).toBeUndefined();
          expect(failed.remoteChild?.stop).toEqual({ requestId: "orphan", state: "not_started" });
        }
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("#1440: a delegated v1 launch replays with plain headers and the same input digest", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* makeNode(descriptorOf("retry-a", "A"), "disk", { attachmentRequests: true });
      const b = yield* makeNode(descriptorOf("retry-b", "B", { peerAuthority: 1 }), "disk", {
        attachmentRequests: true,
      });
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("retry-parent");
      yield* seedParent(a, parent);
      const { taskId, childId } = yield* delegate(a, b, parent, "retry-delegation");
      const task = (yield* a.threads.getThreadRecords(parent, ["subagents"])).subagents[0]!;
      const launch = task.remoteChild!.launch!;
      const db = Context.get(b.database, SqlClient.SqlClient);
      const before = yield* db`SELECT id,generation,input_digest FROM mcp_request_receipts`;
      expect(before).toHaveLength(1);
      expect(yield* db`SELECT 1 FROM peer_return_pairs WHERE task_id=${taskId}`).toHaveLength(1);
      yield* Ref.set(b.descriptor, descriptorOf(b.environmentId, "B"));
      const retry = yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_thread_launch,
        b.environmentId,
        {
          projectId: launch.projectId,
          title: launch.title,
          modelSelection: launch.modelSelection,
          prismRole: launch.prismRole,
          runtimeMode: launch.runtimeMode,
          interactionMode: launch.interactionMode,
          delegatedFrom: launch.delegatedFrom,
          purposeIntent: { version: 1, intent: { type: "inherit" } },
          message: task.prompt,
          clientRequestId: launch.clientRequestId,
        },
        { expectedLinkIdentity: launch.linkIdentity, pair: { parentThreadId: parent, taskId } },
      );
      expect(retry.threadId).toBe(childId);
      expect(yield* db`SELECT id,generation,input_digest FROM mcp_request_receipts`).toEqual(
        before,
      );
      expect((yield* b.threads.getThreadRecords(childId, ["runs"])).runs).toHaveLength(1);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live.each([true, false])("#1440: reciprocal notices before attachment %s", (early) =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* makeNode(descriptorOf("direct-a", "A"), "disk", {
        attachmentRequests: true,
      });
      const b = yield* makeNode(descriptorOf("direct-b", "B"), "disk", {
        attachmentRequests: true,
      });
      yield* linkTo(a.links, b, "full-access");
      yield* linkTo(b.links, a, "full-access");
      const parent = ThreadId.make("direct-parent");
      yield* seedParent(a, parent);
      yield* Ref.set(a.holdLaunchReply, early);
      const launch = yield* a.remote
        .delegate(caller(a, parent), {
          task: "Report progress",
          target: {
            environmentId: b.environmentId,
            projectId: b.project.id,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          mode: "async",
          clientRequestId: "direct-launch",
        })
        .pipe(Effect.forkScoped);
      yield* Effect.addFinalizer(() => Deferred.succeed(a.releaseLaunchReply, undefined));
      if (early) yield* Deferred.await(a.launchReplyHeld);
      else yield* Fiber.join(launch);
      const taskId = (yield* a.threads.getThreadRecords(parent, ["subagents"])).subagents[0]!.id;
      const child = early
        ? (yield* b.threads.getShellSnapshot()).threads.find(
            (t) => t.delegatedFrom?.threadId === parent,
          )?.id
        : yield* attachedChild(a, parent, taskId);
      if (child === undefined) return yield* Effect.die("Missing delegated thread");
      yield* activate(b, child);
      const db = Context.get(b.database, SqlClient.SqlClient);
      expect(yield* db`SELECT 1 FROM peer_return_pairs WHERE task_id=${taskId}`).toHaveLength(0);
      yield* sendNotice(b, child, a.environmentId, parent, "Still working", "direct-notice");
      const records = yield* a.threads.getThreadRecords(parent, ["messages", "runs"]);
      const notice = records.messages.find((m) => m.notification?.detail === "Still working");
      expect(notice?.notification?.source).toEqual({ kind: "delegated_task", taskIds: [taskId] });
      expect(records.runs.find((r) => r.userMessageId === notice?.id)?.status).toBe("queued");
      for (const mode of ["steer", "restart"]) {
        const result = yield* nativeCall(b, child, "t3_thread_send", {
          environmentId: a.environmentId,
          threadId: parent,
          mode,
          message: "Interrupt",
        });
        expect(result.isError).toBe(true);
      }
      yield* Deferred.succeed(a.releaseLaunchReply, undefined);
      expect(yield* attachedChild(a, parent, taskId)).toBe(child);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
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
        expect(yield* b.links.list).toEqual([]);
        // A v1 parent can attribute a retry only through its original return pair.
        yield* linkTo(b.links, a, "full-access");
        yield* sendNotice(
          b,
          childId,
          aScope.environmentId,
          parentId,
          "Evidence from B",
          "explicit-notice",
        );
        yield* Ref.set(a.descriptor, descriptorOf(a.environmentId, "A"));
        const replay = yield* sendNotice(
          b,
          childId,
          aScope.environmentId,
          parentId,
          "Evidence from B",
          "explicit-notice",
        );
        expect(replay.messageId).toBe(sent.messageId);
        yield* Ref.set(a.descriptor, descriptorOf(a.environmentId, "A", { peerAuthority: 1 }));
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

it.live.each([false, true])(
  "retries an unanswered v1 notice over a reciprocal link after upgrade (committed %s)",
  (committed) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("notice-upgrade-a", "A", { peerAuthority: 1 }),
          "disk",
          { attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf("notice-upgrade-b", "B", { peerAuthority: 1 }),
          "disk",
          { attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(b.links, a, "full-access");
        const parent = ThreadId.make("upgrade-parent");
        yield* seedParent(a, parent);
        const { childId } = yield* delegate(a, b, parent, "notice-upgrade");
        yield* activate(b, childId);
        if (!committed) yield* a.stopConnections;
        const send = () =>
          sendNotice(b, childId, a.environmentId, parent, "In flight", "in-flight");
        const first = yield* send();
        const db = Context.get(b.database, SqlClient.SqlClient);
        if (committed) {
          yield* awaitNotice(a, parent, "In flight");
          yield* a.stopConnections;
          // Model a restart between the parent's durable commit and its acknowledgment.
          yield* db`UPDATE peer_control_frames SET answer_json=NULL WHERE id LIKE 'return:%'`;
        } else expect(first.delivery).toBe("pending");
        expect(
          yield* db`SELECT 1 FROM peer_control_frames WHERE id LIKE 'return:%' AND answer_json IS NULL`,
        ).toHaveLength(1);
        yield* Ref.set(a.descriptor, descriptorOf(a.environmentId, "A"));
        const retry = yield* send();
        expect(retry.delivery).toBe("queued");
        expect(retry.messageId).toBe(first.messageId);
        expect(
          yield* db`SELECT 1 FROM peer_control_frames WHERE id LIKE 'return:%' AND answer_json IS NULL`,
        ).toHaveLength(0);
        expect((yield* send()).messageId).toBe(retry.messageId);
        expect(
          (yield* a.threads.getThreadRecords(parent, ["messages"])).messages.filter(
            (m) => m.notification?.detail === "In flight",
          ),
        ).toHaveLength(1);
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
  "executes a delegated provider turn after unlink when the destination already accepted the launch",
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
        }>`SELECT e.effect_id FROM orchestration_v2_effect_outbox e WHERE e.thread_id = ${revoked.childId} AND e.effect_type = 'provider-turn.start'`;
        expect(mapping).toHaveLength(1);
        yield* a.links.unlink(b.environmentId);
        yield* worker.drain();
        expect(
          (yield* Ref.get(executed)).some(
            (effect) =>
              effect.threadId === revoked.childId && effect.request.type === "provider-turn.start",
          ),
        ).toBe(true);
        const effect = yield* Context.get(b.runtime, EffectOutbox.EffectOutboxV2).get(
          mapping[0]?.effect_id ?? "missing-effect",
        );
        expect(Option.isSome(effect) && effect.value.status).toBe("succeeded");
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

it.live("review: narrowing resource scope preserves an accepted send to another thread", () =>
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
      }>`SELECT e.effect_id FROM orchestration_v2_effect_outbox e WHERE e.thread_id=${target} AND e.effect_type='provider-turn.start' ORDER BY e.rowid DESC LIMIT 1`;
      expect(rows).toHaveLength(1);
      yield* b.authority.setGrant({ ...grant, resourceScope: "created-work" });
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
      expect(yield* Ref.get(executed)).toContain(effectId);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("review: queued sends keep their request owner and run after link revocation", () =>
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
      const reopened = yield* b.reopenDatabase;
      const persisted = yield* Context.get(reopened, SqlClient.SqlClient)<{
        record_id: string;
      }>`SELECT record_id FROM peer_run_authority WHERE run_id = ${queued.id}`;
      expect(persisted).toHaveLength(1);
      expect(
        yield* sql`SELECT record_id FROM peer_thread_authority WHERE thread_id = ${target}`,
      ).toHaveLength(0);
      const localEffect = effects.find((effect) => effect.effect_id !== latest.effect_id);
      if (!localEffect) return yield* Effect.die("Missing original local start");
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
      expect((yield* Ref.get(executed)).includes(recoveryEffect)).toBe(true);
      expect((yield* Ref.get(executed)).includes(localEffect.effect_id)).toBe(true);
      const effectId = latest.effect_id;
      expect(yield* Ref.get(executed)).toContain(effectId);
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
          message: "Local message after contributor ended",
          mode: "queue",
          clientRequestId: "joint-forbidden",
        });
        const messages = (yield* b.threads.getThreadRecords(child, ["messages"])).messages;
        expect({
          denied: forbidden.isError === true,
          committed: messages.some(
            (message) => message.text === "Local message after contributor ended",
          ),
        }).toEqual({ denied: false, committed: true });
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
                ...CodexProviderCapabilities,
                turns: { ...CodexProviderCapabilities.turns, supportsActiveSteering: false },
              }
            : CodexProviderCapabilities,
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
      expect((yield* b.authority.forThread(target))?.id).toBe(owner?.id);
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

it.live("interrupt and checkpoint capture leave the local run unassigned", () =>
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
      expect(
        yield* sql`SELECT 1 FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type='provider-turn.interrupt'`,
      ).toHaveLength(1);
      yield* b.sink.writeWithEffects({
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
      });
      const captures = yield* sql<{
        effect_id: string;
      }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type='checkpoint.capture'`;
      expect(captures).toHaveLength(1);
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
      const childOrigin = (yield* b.threads.getThreadShell(child))?.linkOrigin;
      expect(childOrigin?.sessionId).toBe(dGrant.sessionId);
      expect(childOrigin?.access).toBeUndefined();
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

it.live("a bare full-access link can send text into an unstamped local thread", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("inbound-b", "B", { peerAuthority: 1 }));
      const a = yield* makeNode(descriptorOf("inbound-a", "A", { peerAuthority: 1 }));
      const narrow = yield* makeNode(descriptorOf("inbound-n", "N", { peerAuthority: 1 }));
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("inbound-parent");
      const local = ThreadId.make("inbound-local");
      const foreign = ThreadId.make("inbound-foreign");
      yield* seedParent(a, parent);
      yield* seedParent(b, local);
      yield* activeProvider(b, local);
      yield* a.forwarding.call(
        caller(a, parent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      const fullHeader = (yield* Ref.get(b.bearers)).at(-1)!;
      const issued = yield* b.registry.issue({
        threadId: local,
        providerInstanceId: instanceId,
      });
      const fullCredential = {
        ...issued,
        config: { ...issued.config, endpoint: `${b.url}/mcp`, authorizationHeader: fullHeader },
      };
      const sent = yield* nativeCall(
        b,
        local,
        "t3_thread_send",
        {
          threadId: local,
          message: "Inbound reply",
          clientRequestId: "inbound-once",
        },
        undefined,
        fullCredential,
      );
      expect(sent.isError, json(sent.content)).not.toBe(true);
      const steered = yield* nativeCall(
        b,
        local,
        "t3_thread_send",
        {
          threadId: local,
          message: "Must not steer",
          mode: "steer",
          clientRequestId: "inbound-steer",
        },
        undefined,
        fullCredential,
      );
      expect(steered.isError, json(steered.content)).toBe(true);
      expect(json(steered.content)).toContain("outside the link's current resource scope");
      const cleared = yield* nativeCall(
        b,
        local,
        "t3_thread_send",
        {
          threadId: local,
          message: "Must not clear",
          freshContext: true,
          clientRequestId: "inbound-clear",
        },
        undefined,
        fullCredential,
      );
      expect(cleared.isError, json(cleared.content)).toBe(true);
      expect(json(cleared.content)).toContain("outside the link's current resource scope");
      const renamed = yield* nativeCall(
        b,
        local,
        "t3_thread_update",
        {
          threadId: local,
          action: "rename",
          title: "Forbidden inbound takeover",
        },
        undefined,
        fullCredential,
      );
      expect(renamed.isError).toBe(true);
      expect((yield* b.threads.getThreadShell(local))?.title).not.toBe(
        "Forbidden inbound takeover",
      );
      yield* seedParent(b, foreign, {
        sessionId: "other-link-session",
        label: "Elsewhere",
      });
      const foreignSend = yield* nativeCall(
        b,
        local,
        "t3_thread_send",
        {
          threadId: foreign,
          message: "Must not land",
          clientRequestId: "inbound-foreign",
        },
        undefined,
        fullCredential,
      );
      expect(foreignSend.isError).toBe(true);
      const beforeNarrow = (yield* Ref.get(b.bearers)).length;
      yield* linkTo(narrow.links, b, "auto");
      const narrowParent = ThreadId.make("inbound-narrow-parent");
      yield* seedParent(narrow, narrowParent);
      yield* narrow.forwarding.call(
        caller(narrow, narrowParent),
        ProjectToolkit.tools.t3_project_list,
        b.environmentId,
        {},
      );
      expect((yield* Ref.get(b.bearers)).length).toBeGreaterThan(beforeNarrow);
      const narrowCredential = {
        ...issued,
        config: {
          ...issued.config,
          endpoint: `${b.url}/mcp`,
          authorizationHeader: (yield* Ref.get(b.bearers)).at(-1)!,
        },
      };
      const narrowed = yield* nativeCall(
        b,
        local,
        "t3_thread_send",
        {
          threadId: local,
          message: "Narrow must fail",
          clientRequestId: "inbound-narrow",
        },
        undefined,
        narrowCredential,
      );
      expect(narrowed.isError).toBe(true);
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
        const oldTitle = "Accepted destination edit";
        const old = yield* nativeCall(c, oldOnward, "t3_thread_update", {
          threadId: oldOnward,
          action: "rename",
          title: oldTitle,
        });
        expect(old.isError).not.toBe(true);
        expect((yield* c.threads.getThreadShell(oldOnward))?.title).toBe(oldTitle);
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
          const deniedLocally = node === b && retired === "link";
          expect(denied.isError).toBe(deniedLocally);
          expect((yield* node.threads.getThreadShell(threadId))?.title === deniedTitle).toBe(
            !deniedLocally,
          );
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
        expect(cancelledList.isError, json(cancelledList.content)).not.toBe(true);
        const cancelledOpen = yield* nativeCall(b, child, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-cancelled",
        });
        expect(cancelledOpen.isError, json(cancelledOpen.content)).not.toBe(true);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(NodeServices.layer, FetchHttpClient.layer, layerFixtureHostServices),
      ),
    ),
);

const completeActive = (node: PeerNode, threadId: ThreadId, eventId: string) =>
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

const launchFromLocalChild = Effect.gen(function* () {
  const a = yield* makeNode(descriptorOf("1395-a", "A", { peerAuthority: 1 }));
  const b = yield* makeNode(descriptorOf("1395-b", "B", { peerAuthority: 1 }), "disk", {
    productionKernel: true,
  });
  const c = yield* makeNode(descriptorOf("1395-c", "C", { peerAuthority: 1 }), "disk", {
    productionKernel: true,
    attachmentRequests: true,
    deviceOwner: true,
  });
  yield* linkTo(a.links, b, "full-access");
  yield* linkTo(b.links, c, "full-access");
  const parent = ThreadId.make("1395-source");
  yield* seedParent(a, parent);
  const launch = yield* nativeCall(a, parent, "t3_thread_launch", {
    environmentId: b.environmentId,
    projectId: b.project.id,
    modelSelection: selection,
    title: "Delegate locally",
    message: "Work",
    clientRequestId: "1395-parent",
  });
  expect(launch.isError, json(launch.content)).not.toBe(true);
  const target = (yield* decodeLaunchReceipt(launch.structuredContent)).threadId;
  const destinationDb = Context.get(b.database, SqlClient.SqlClient);
  yield* activate(b, target);
  yield* completeActive(a, parent, "1395-source-end");
  const delegated = yield* nativeCall(b, target, "delegate_task", {
    task: "Keep working while the parent is idle",
    mode: "async",
    clientRequestId: "1395-local-child",
    purposeIntent: {
      version: 1,
      intent: {
        type: "reference",
        reference: {
          host: "github.com",
          repository: "example/repo",
          kind: "issue",
          number: 1395,
        },
      },
    },
    target: { providerInstanceId: instanceId, model: "gpt-5.4" },
  });
  expect(delegated.isError, json(delegated.content)).not.toBe(true);
  const taskId = (yield* decodeTaskReceipt(delegated.structuredContent)).taskId;
  const child = (yield* b.threads.getThreadRecords(target, ["subagents"])).subagents.find(
    (task) => task.id === taskId,
  )?.childThreadId;
  if (!child) return yield* Effect.die("Missing local child");
  yield* completeActive(b, target, "1395-parent-idle");
  yield* awaitAutomationPrepared(b, child);
  expect((yield* b.threads.getThreadShell(target))?.activeRunId).toBeNull();
  const [childStart] = yield* destinationDb<{
    effect_id: string;
  }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} AND effect_type='provider-turn.start'`;
  yield* b.authority.checkEffect(childStart!.effect_id, child);
  yield* activate(b, child);
  const edit = yield* nativeCall(b, child, "t3_thread_update", {
    threadId: child,
    action: "rename",
    title: "Working independently",
  });
  expect(edit.isError, json(edit.content)).not.toBe(true);
  const onward = yield* nativeCall(b, child, "t3_thread_launch", {
    environmentId: c.environmentId,
    projectId: c.project.id,
    modelSelection: selection,
    title: "Forwarded by local child",
    message: "Work",
    clientRequestId: "1395-onward",
  });
  expect(onward.isError, json(onward.content)).not.toBe(true);
  const forwarded = (yield* decodeLaunchReceipt(onward.structuredContent)).threadId;
  expect((yield* c.threads.getThreadShell(forwarded))?.title).toBe("Forwarded by local child");

  return { a, b, c, parent, target, child, forwarded, destinationDb, childStart };
});

it.live("#1408: a remote launch keeps its grants through idle local ancestors", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { a, b, c, child, forwarded } = yield* launchFromLocalChild;
      yield* activate(c, forwarded);
      yield* completeActive(b, child, "1408-end");
      const list = () => nativeCall(c, forwarded, "device_list", {});
      const result = yield* list();
      expect(result.isError, json(result.content)).not.toBe(true);
      const upstream = (yield* b.authority.grants).find(
        (g) => g.environmentId === a.environmentId,
      )!;
      const downstream = (yield* c.authority.grants).find(
        (g) => g.environmentId === b.environmentId,
      )!;
      yield* b.authority.setGrant({ ...upstream, onward: false });
      expect((yield* list()).isError).not.toBe(true);
      yield* b.authority.setGrant({ ...upstream, device: false });
      expect((yield* list()).isError).not.toBe(true);
      yield* b.authority.setGrant(upstream);
      yield* c.authority.setGrant({ ...downstream, device: false });
      expect((yield* list()).isError).toBe(true);
      yield* c.authority.setGrant(downstream);
      expect((yield* list()).isError).not.toBe(true);
      yield* completeActive(c, forwarded, "1408-leaf-end");
      yield* c.threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("1408-unattributed"),
        threadId: forwarded,
        messageId: MessageId.make("1408-unattributed"),
        text: "Unattributed agent",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "agent",
        creationSource: "mcp",
      });
      yield* activate(c, forwarded);
      expect((yield* list()).isError).not.toBe(true);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live.each(["upstream", "downstream"] as const)(
  "#1408: only the destination sees a revoked %s link during local device calls",
  (hop) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { a, b, c, child, forwarded } = yield* launchFromLocalChild;
        yield* activate(c, forwarded);
        yield* completeActive(b, child, "1408-end");
        const [source, destination] = hop === "upstream" ? [a, b] : [b, c];
        const grant = (yield* destination.authority.grants).find(
          (g) => g.environmentId === source.environmentId,
        )!;
        expect((yield* nativeCall(c, forwarded, "device_list", {})).isError).not.toBe(true);
        yield* destination.auth.revokeSession(grant.sessionId);
        expect((yield* nativeCall(c, forwarded, "device_list", {})).isError).toBe(
          hop === "downstream",
        );
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live.each(["parent", "target", "child"] as const)(
  "#1408: local tools survive archiving or deleting the %s on a different environment",
  (ancestor) =>
    Effect.scoped(
      Effect.gen(function* () {
        const chain = yield* launchFromLocalChild;
        const { a, b, c, child, forwarded } = chain;
        yield* activate(c, forwarded);
        yield* completeActive(b, child, "1408-end");
        const list = () => nativeCall(c, forwarded, "device_list", {});
        const node = ancestor === "parent" ? a : b;
        const threadId = chain[ancestor];
        expect((yield* list()).isError).not.toBe(true);
        yield* node.threads.dispatch({
          type: "thread.archive",
          commandId: CommandId.make("1408-archive"),
          threadId,
        });
        expect((yield* list()).isError).not.toBe(true);
        yield* node.threads.dispatch({
          type: "thread.unarchive",
          commandId: CommandId.make("1408-unarchive"),
          threadId,
        });
        expect((yield* list()).isError).not.toBe(true);
        yield* node.threads.dispatch({
          type: "thread.delete",
          commandId: CommandId.make("1408-delete"),
          threadId,
        });
        expect((yield* list()).isError).not.toBe(true);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1395: a local child can forward while its parent is idle and accept a local follow-up",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { b, target, child, destinationDb, childStart } = yield* launchFromLocalChild;
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("1395-resume"),
          threadId: target,
          messageId: MessageId.make("1395-resume"),
          text: "Follow up with the child",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(b, target);
        yield* completeActive(b, child, "1395-child-end");
        const followUp = yield* nativeCall(b, target, "t3_thread_send", {
          threadId: child,
          message: "Continue",
          mode: "auto",
          clientRequestId: "1395-followup",
        });
        expect(followUp.isError, json(followUp.content)).not.toBe(true);
        yield* awaitAutomationPrepared(b, child);
        const [start] = yield* destinationDb<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${child} AND effect_type='provider-turn.start' AND effect_id != ${childStart!.effect_id}`;
        yield* b.authority.checkEffect(start!.effect_id, child);
        yield* activate(b, child);
        yield* b.authority.checkThread(child);
        yield* completeActive(b, child, "1395-followup-end");
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("1395-child-unattributed"),
          threadId: child,
          messageId: MessageId.make("1395-child-unattributed"),
          text: "Unattributed agent",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "agent",
          creationSource: "mcp",
        });
        yield* activate(b, child);
        expect((yield* Effect.result(b.authority.checkThread(child)))._tag).toBe("Failure");

        yield* completeActive(b, target, "1395-parent-end");
        expect((yield* Effect.result(b.authority.checkThread(child)))._tag).toBe("Failure");
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217 #1395: launched thread keeps tools on its first run, automated wakes and owner runs after launcher ends",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(
          descriptorOf("dev-1217-launch-b", "B", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true, deviceOwner: true },
        );
        const a = yield* makeNode(
          descriptorOf("dev-1217-launch-a", "A", { peerAuthority: 1 }),
          "disk",
          { attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("dev-1217-launch-parent");
        const other = ThreadId.make("dev-1217-launch-other");
        yield* seedParent(a, parent);
        yield* seedParent(a, other);

        yield* Ref.set(a.dropLaunchResponses, 1);
        const launch = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Launched device worker",
          message: "Run 1",
          clientRequestId: "dev-1217-launch",
        });
        expect(launch.isError).toBe(true);
        const destinationDb = Context.get(b.database, SqlClient.SqlClient);
        const launched = yield* destinationDb<{
          thread_id: ThreadId;
        }>`SELECT thread_id FROM peer_thread_authority`;
        expect(launched).toHaveLength(1);
        const target = launched[0]!.thread_id;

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

        yield* activate(b, target);
        yield* activate(b, narrowTarget);
        yield* completeActive(a, parent, "dev-1217-launch-parent-r1-end");

        const rename = (title: string) =>
          Effect.gen(function* () {
            const result = yield* nativeCall(b, target, "t3_thread_update", {
              threadId: target,
              action: "rename",
              title,
            });
            expect(result.isError, json(result.content)).not.toBe(true);
            expect((yield* b.threads.getThreadShell(target))?.title).toBe(title);
          });
        yield* rename("Launch run");
        const launchScope = {
          ...caller(b, target),
          capabilities: new Set(["orchestration", "device"] as const),
          authority: (yield* b.authority.checkThread(target))!,
        };
        yield* b.authority.recheckInvocation(launchScope, "device", target);
        expect((yield* nativeCall(b, target, "device_list", {})).isError).not.toBe(true);
        expect((yield* nativeCall(b, narrowTarget, "device_list", {})).isError).toBe(true);
        const first = (yield* b.threads.getThreadRecords(target, ["runs"])).runs[0]!;
        yield* completeActive(b, target, "dev-1217-target-r1-end");
        yield* completeActive(b, narrowTarget, "dev-1217-narrow-r1-end");
        const recovered = RunId.make("1395-restart");
        yield* b.sink.writeWithEffects({
          events: [
            {
              id: EventId.make("1395-restart"),
              type: "run.created",
              threadId: target,
              runId: recovered,
              providerInstanceId: instanceId,
              occurredAt: yield* DateTime.now,
              payload: {
                ...first,
                id: recovered,
                ordinal: first.ordinal + 1,
                restartContinuationOfRunId: first.id,
                status: "starting",
                rootNodeId: null,
              },
            },
          ],
          effects: [
            {
              id: "effect:1395-restart",
              commandId: CommandId.make("1395-restart"),
              threadId: target,
              request: { type: "provider-turn.start", runId: recovered },
            },
          ],
        });
        yield* activate(b, target);
        yield* rename("Recovered launch");
        yield* completeActive(b, target, "1395-restart-end");

        for (const wake of [
          "delegated_completion",
          "native_operation",
          "storage-cleanup",
        ] as const) {
          const id = `wake-1395-${wake}`;
          yield* b.threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId: target,
            messageId: MessageId.make(id),
            text: wake,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: wake === "native_operation" ? "provider" : "server",
            ...(wake === "storage-cleanup"
              ? {}
              : { purposeSource: purposeFromCauses([], [id], wake) }),
          });
          const [start] = yield* destinationDb<{
            effect_id: string;
          }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${target} AND effect_type='provider-turn.start' ORDER BY rowid DESC LIMIT 1`;
          expect(start).toBeDefined();
          yield* activate(b, target);
          yield* rename(wake);
          yield* completeActive(b, target, `${id}-end`);
        }

        // Local agent turns keep their accepted tools after the launch ends.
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
        expect(noAuthList.isError, json(noAuthList.content)).not.toBe(true);
        yield* completeActive(b, target, "dev-1217-unattributed-end");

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
        expect(otherList.isError, json(otherList.content)).not.toBe(true);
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
        yield* activate(b, target);

        const ancestorList = yield* nativeCall(b, target, "device_list", {});
        expect(ancestorList.isError, json(ancestorList.content)).not.toBe(true);
        const ancestorOpen = yield* nativeCall(b, target, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-ancestor",
        });
        expect(ancestorOpen.isError, json(ancestorOpen.content)).not.toBe(true);

        // Same-ancestor follow-up send keeps tools working after the sending run ends.
        yield* completeActive(a, parent, "dev-1217-launch-parent-r2-end");
        const endedAncestorList = yield* nativeCall(b, target, "device_list", {});
        expect(endedAncestorList.isError, json(endedAncestorList.content)).not.toBe(true);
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
        yield* rename("Web follow-up");
        expect(
          (yield* Effect.result(b.authority.recheckInvocation(launchScope, "device", target)))._tag,
        ).toBe("Failure");
        const userList = yield* nativeCall(b, target, "device_list", {});
        expect(userList.isError, json(userList.content)).not.toBe(true);
        const userOpen = yield* nativeCall(b, target, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-user",
        });
        expect(userOpen.isError, json(userOpen.content)).not.toBe(true);

        // A pre-upgrade launch has no origin-side target binding.
        const originDb = Context.get(a.database, SqlClient.SqlClient);
        yield* originDb`DELETE FROM peer_record_targets WHERE thread_id=${target}`;
        const oldLaunch = yield* nativeCall(b, target, "device_list", {});
        expect(oldLaunch.isError).not.toBe(true);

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
        yield* b.auth.revokeSession((yield* b.authority.grants)[0]!.sessionId);
        expect((yield* Effect.result(b.authority.checkThread(narrowTarget)))._tag).toBe("Failure");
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
        yield* activate(b, target);

        const peerAuthority = yield* b.authority.forThread(target);
        expect(peerAuthority).toBeDefined();
        const capturedPeerScope = {
          ...caller(b, target),
          capabilities: new Set(["orchestration", "device", "preview"] as const),
          authority: {
            ...peerAuthority!,
            callerRunId: (yield* b.threads.getThreadShell(target))!.activeRunId,
          },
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

        // The owner can still edit the launched thread within created-work.
        const selfRename = yield* nativeCall(b, target, "t3_thread_update", {
          threadId: target,
          action: "rename",
          title: "Owner self rename",
        });
        expect(selfRename.isError, json(selfRename.content)).not.toBe(true);
        expect((yield* b.threads.getThreadShell(target))?.title).toBe("Owner self rename");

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
  "#1217: a local device call in a multi-hop launch uses the grant at the destination after the source exits",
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

        const abGrant = (yield* b.authority.grants).find(
          (grant) => grant.environmentId === a.environmentId,
        )!;
        yield* b.authority.setGrant({ ...abGrant, device: false });
        expect((yield* nativeCall(c, leaf, "device_list", {})).isError).not.toBe(true);
        yield* b.authority.setGrant({ ...abGrant, device: true, onward: false });
        const onwardDenied = yield* nativeCall(c, leaf, "device_list", {});
        expect(onwardDenied.isError, json(onwardDenied.content)).not.toBe(true);
        yield* b.authority.setGrant({ ...abGrant, device: true, onward: true });
        expect((yield* nativeCall(c, leaf, "device_list", {})).isError).not.toBe(true);

        yield* b.auth.revokeSession(abGrant.sessionId);
        const revokedList = yield* nativeCall(c, leaf, "device_list", {});
        expect(revokedList.isError, json(revokedList.content)).not.toBe(true);
        const revokedOpen = yield* nativeCall(c, leaf, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-hop-open-revoked",
        });
        expect(revokedOpen.isError, json(revokedOpen.content)).not.toBe(true);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217: post-result Stop ends local device access when the destination interrupts the run",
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

        yield* b.threads
          .streamStoredEventsFrom({ threadId: child, afterSequence: 0, eventType: "run.updated" })
          .pipe(
            Stream.filter(
              ({ event }) => event.type === "run.updated" && event.payload.status === "interrupted",
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        const stoppedList = yield* nativeCall(b, child, "device_list", {});
        expect(stoppedList.isError, json(stoppedList.content)).toBe(true);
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
          title: "Local edit",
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
  "round7: later source mode changes leave local webhook access at the accepted destination ceiling",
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
          title: "Local edit",
        });
        const stored = (yield* b.scheduled.list()).tasks.find((t) => t.id === fixture.task.id);
        expect(write.isError).not.toBe(true);
        expect(stored?.title).toBe("Local edit");
        expect({
          frozenMode: (yield* b.authority.checkThread(child))?.ceiling.runtimeMode,
          metadataVisible: elevated !== undefined,
          privateUrlVisible: elevated?.webhookUrl !== undefined,
          writeDenied: write.isError === true,
        }).toEqual({
          frozenMode: "auto",
          metadataVisible: true,
          privateUrlVisible: false,
          writeDenied: false,
        });
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("round8-cancel: native task cancellation must retain local mode ceilings", () =>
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
      yield* b.threads.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("r8-cancel-source-auto"),
        threadId: parent,
        runtimeMode: "auto",
      });
      expect((yield* b.threads.getThreadShell(parent))?.runtimeMode).toBe("auto");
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
          effectiveMode: (yield* b.threads.getThreadShell(parent))?.runtimeMode,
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
      yield* b.threads.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("r8-cancel-source-restored"),
        threadId: parent,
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
  "round8-cancel-plan: native task cancellation respects the destination thread's interaction mode",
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
        yield* b.threads.dispatch({
          type: "thread.interaction-mode.set",
          commandId: CommandId.make("r8-cancel-source-auto"),
          threadId: parent,
          interactionMode: "plan",
        });
        expect((yield* b.threads.getThreadShell(parent))?.interactionMode).toBe("plan");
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
            effectiveMode: (yield* b.threads.getThreadShell(parent))?.interactionMode,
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
        yield* b.threads.dispatch({
          type: "thread.interaction-mode.set",
          commandId: CommandId.make("r8-cancel-source-restored"),
          threadId: parent,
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
  "#1412: keyless launches, preparing/waiting runs, and same-ancestor sends keep tools and queue delivery working after origin exits",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("i1412-b", "B", { peerAuthority: 1 }), "memory", {
          productionKernel: true,
          attachmentRequests: true,
          deviceOwner: true,
        });
        const a = yield* makeNode(descriptorOf("i1412-a", "A", { peerAuthority: 1 }), "memory", {
          productionKernel: true,
          attachmentRequests: true,
        });
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("i1412-parent");
        const other = ThreadId.make("i1412-other");
        yield* seedParent(a, parent);
        yield* seedParent(a, other);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        for (const grant of yield* b.authority.grants)
          yield* b.authority.setGrant({ ...grant, device: true, onward: true });

        // 1. Keyless remote t3_thread_launch (no clientRequestId -> mcp:<uuid>).
        const keyless = yield* nativeCall(
          a,
          parent,
          "t3_thread_launch",
          {
            environmentId: b.environmentId,
            projectId: b.project.id,
            modelSelection: selection,
            title: "Keyless launch",
            message: "Work keyless",
          },
          new Set(["orchestration", "device"]),
        );
        expect(keyless.isError, json(keyless.content)).not.toBe(true);
        const keylessTarget = (yield* decodeLaunchReceipt(keyless.structuredContent)).threadId;

        // 2. Keyed remote t3_thread_launch for follow-up send / queue / steer / child checks.
        const keyed = yield* nativeCall(
          a,
          parent,
          "t3_thread_launch",
          {
            environmentId: b.environmentId,
            projectId: b.project.id,
            modelSelection: selection,
            title: "Keyed launch",
            message: "Work keyed",
            clientRequestId: "i1412-keyed-launch",
          },
          new Set(["orchestration", "device"]),
        );
        expect(keyed.isError, json(keyed.content)).not.toBe(true);
        const keyedTarget = (yield* decodeLaunchReceipt(keyed.structuredContent)).threadId;

        // End launcher run 1 while keyless target is still in "preparing" / "waiting" / "running".
        yield* completeActive(a, parent, "i1412-parent-r1-end");

        const keylessRun = (yield* b.threads.getThreadRecords(keylessTarget, ["runs"])).runs[0]!;
        const now = yield* DateTime.now;
        for (const status of ["preparing", "waiting", "running"] as const) {
          yield* b.sink.write({
            events: [
              {
                id: EventId.make(`i1412-keyless-${status}`),
                type: "run.updated",
                threadId: keylessTarget,
                runId: keylessRun.id,
                providerInstanceId: instanceId,
                occurredAt: now,
                payload: { ...keylessRun, status },
              },
            ],
          });
          const checked = yield* Effect.result(b.authority.checkThread(keylessTarget));
          expect(
            checked._tag,
            `keyless status=${status}: ${checked._tag === "Failure" ? checked.failure.message : ""}`,
          ).toBe("Success");
        }
        const keylessRename = yield* nativeCall(b, keylessTarget, "t3_thread_update", {
          threadId: keylessTarget,
          action: "rename",
          title: "Keyless renamed after exit",
        });
        expect(keylessRename.isError, json(keylessRename.content)).not.toBe(true);

        // 3. Steer keyedTarget from the same launcher, then end the launcher's run.
        yield* activate(b, keyedTarget);
        yield* activeProvider(b, keyedTarget);
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("i1412-parent-r2"),
          threadId: parent,
          messageId: MessageId.make("i1412-parent-r2"),
          text: "Steer and queue follow-up",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(a, parent);
        const steered = yield* nativeCall(
          a,
          parent,
          "t3_thread_send",
          {
            environmentId: b.environmentId,
            threadId: keyedTarget,
            message: "Steer from launcher",
            mode: "steer",
            clientRequestId: "i1412-steer",
          },
          new Set(["orchestration", "device"]),
        );
        expect(steered.isError, json(steered.content)).not.toBe(true);
        const queued = yield* nativeCall(
          a,
          parent,
          "t3_thread_send",
          {
            environmentId: b.environmentId,
            threadId: keyedTarget,
            message: "Queued follow-up from launcher",
            mode: "queue",
            clientRequestId: "i1412-queue",
          },
          new Set(["orchestration", "device"]),
        );
        expect(queued.isError, json(queued.content)).not.toBe(true);

        // Launcher finishes its turn while steered run & queued follow-up are still pending.
        yield* completeActive(a, parent, "i1412-parent-r2-end");

        // Ordinary tools keep working on the steered run after launcher exits.
        const steeredRename = yield* nativeCall(b, keyedTarget, "t3_thread_update", {
          threadId: keyedTarget,
          action: "rename",
          title: "Steered rename after exit",
        });
        expect(steeredRename.isError, json(steeredRename.content)).not.toBe(true);

        // Hold the queue via run.interrupt(holdQueue: true) and finish run 1 cleanly.
        const run1 = (yield* b.threads.getThreadShell(keyedTarget))!.activeRunId!;
        yield* b.threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("i1412-hold-queue"),
          threadId: keyedTarget,
          runId: run1,
          holdQueue: true,
        });
        yield* completeActive(b, keyedTarget, "i1412-run1-finish");
        const queuedRun = (yield* b.threads.getThreadRecords(keyedTarget, ["runs"])).runs.find(
          (candidate) => candidate.status === "queued",
        );
        expect(queuedRun).toBeDefined();
        expect(queuedRun?.queueHeld).toBe(true);
        // Start an owner run, call t3_queue_resume (while A is idle!), then complete the owner run so queuedRun promotes.
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("i1412-owner-resume-run"),
          threadId: keyedTarget,
          messageId: MessageId.make("i1412-owner-resume-run"),
          text: "Resume queue",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(b, keyedTarget);
        const resumed = yield* nativeCall(b, keyedTarget, "t3_queue_resume", {});
        expect(resumed.isError, json(resumed.content)).not.toBe(true);
        yield* completeActive(b, keyedTarget, "i1412-owner-resume-end");

        // Wait for the queue promotion reactor to promote the queued follow-up after owner run finishes.
        yield* b.orchestrator
          .streamStoredEventsFrom({
            threadId: keyedTarget,
            afterSequence: 0,
            eventType: "run.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "run.updated" &&
                stored.event.payload.id === queuedRun!.id &&
                stored.event.payload.status !== "queued",
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        yield* b.threads.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("i1412-queue-barrier"),
          threadId: keyedTarget,
          runtimeMode: "full-access",
        });

        // Check queued follow-up dispatch and ordinary tools + local child during that run.
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const queuedEffects = yield* sql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${keyedTarget} AND effect_type='provider-turn.start' ORDER BY rowid DESC`;
        expect(queuedEffects[0]).toBeDefined();
        yield* activate(b, keyedTarget);

        const queuedResumeTool = yield* nativeCall(b, keyedTarget, "t3_queue_resume", {});
        expect(queuedResumeTool.isError, json(queuedResumeTool.content)).not.toBe(true);
        const queuedDevice = yield* nativeCall(b, keyedTarget, "device_list", {});
        expect(queuedDevice.isError, json(queuedDevice.content)).not.toBe(true);

        // Local child spawned during that same-ancestor follow-up run (owned-thread in peer_thread_authority).
        const children = yield* nativeCall(b, keyedTarget, "create_threads", {
          threads: [{ prompt: "Local child of follow-up run" }],
        });
        expect(children.isError, json(children.content)).not.toBe(true);
        const child = (yield* decodeCreatedThreads(children.structuredContent)).threads[0]!
          .threadId;
        yield* activate(b, child);
        yield* completeActive(b, keyedTarget, "i1412-keyed-r2-end");
        const childRename = yield* nativeCall(b, child, "t3_thread_update", {
          threadId: child,
          action: "rename",
          title: "Child survived launcher and parent exit",
        });
        expect(childRename.isError, json(childRename.content)).not.toBe(true);

        // Security invariants remain enforced: foreign thread auto send AND steer both stay denied.
        const foreignSend = yield* nativeCall(a, other, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: keyedTarget,
          message: "Foreign follow-up",
          mode: "auto",
          clientRequestId: "i1412-foreign-send",
        });
        expect(foreignSend.isError, json(foreignSend.content)).not.toBe(true);
        yield* activate(b, keyedTarget);
        const foreignDenied = yield* nativeCall(b, keyedTarget, "t3_queue_resume", {});
        expect(foreignDenied.isError, json(foreignDenied.content)).not.toBe(true);

        yield* activeProvider(b, keylessTarget);
        const foreignSteer = yield* nativeCall(
          a,
          other,
          "t3_thread_send",
          {
            environmentId: b.environmentId,
            threadId: keylessTarget,
            message: "Foreign steer into active launch",
            mode: "steer",
            clientRequestId: "i1412-foreign-steer",
          },
          new Set(["orchestration", "device"]),
        );
        expect(foreignSteer.isError, json(foreignSteer.content)).not.toBe(true);
        yield* completeActive(a, other, "i1412-other-end");
        const foreignSteerDenied = yield* nativeCall(b, keylessTarget, "device_list", {});
        expect(foreignSteerDenied.isError, json(foreignSteerDenied.content)).not.toBe(true);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1412: multi-hop remote launch survives busy intermediate hop and avoids duplicate validation asks",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const c = yield* makeNode(
          descriptorOf("i1412-hop-c", "C", { peerAuthority: 1 }),
          "memory",
          {
            productionKernel: true,
            attachmentRequests: true,
          },
        );
        const b = yield* makeNode(
          descriptorOf("i1412-hop-b", "B", { peerAuthority: 1 }),
          "memory",
          {
            productionKernel: true,
            attachmentRequests: true,
          },
        );
        const a = yield* makeNode(
          descriptorOf("i1412-hop-a", "A", { peerAuthority: 1 }),
          "memory",
          {
            productionKernel: true,
            attachmentRequests: true,
          },
        );
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(b.links, c, "full-access");
        const parent = ThreadId.make("i1412-hop-parent");
        yield* seedParent(a, parent);
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        for (const grant of yield* b.authority.grants)
          yield* b.authority.setGrant({ ...grant, onward: true });

        const launchB = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Hop B",
          message: "Launch C",
          clientRequestId: "i1412-hop-b",
        });
        expect(launchB.isError, json(launchB.content)).not.toBe(true);
        const mid = (yield* decodeLaunchReceipt(launchB.structuredContent)).threadId;
        yield* activate(b, mid);

        const launchC = yield* nativeCall(b, mid, "t3_thread_launch", {
          environmentId: c.environmentId,
          projectId: c.project.id,
          modelSelection: selection,
          title: "Hop C",
          message: "Work on C",
          clientRequestId: "i1412-hop-c",
        });
        expect(launchC.isError, json(launchC.content)).not.toBe(true);
        const leaf = (yield* decodeLaunchReceipt(launchC.structuredContent)).threadId;
        yield* activate(c, leaf);

        // End B run 1, send a same-ancestor follow-up from A to B (making B busy on a different run), then end A.
        yield* completeActive(b, mid, "i1412-hop-mid-r1-end");
        const followMid = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: mid,
          message: "Busy intermediate run",
          mode: "auto",
          clientRequestId: "i1412-hop-mid-r2",
        });
        expect(followMid.isError, json(followMid.content)).not.toBe(true);
        yield* activate(b, mid);
        yield* completeActive(a, parent, "i1412-hop-a-end");

        // C keeps working even while intermediate hop B is busy on a different run and A is idle.
        const leafRename = yield* nativeCall(c, leaf, "t3_thread_update", {
          threadId: leaf,
          action: "rename",
          title: "Leaf survived busy intermediate hop",
        });
        expect(leafRename.isError, json(leafRename.content)).not.toBe(true);

        // Count validate RPCs on a steered conjunction (owned-thread + run-inputs) on C (leaf, Run 1).
        yield* activeProvider(c, leaf);
        yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("i1412-hop-b-r3"),
          threadId: mid,
          messageId: MessageId.make("i1412-hop-b-r3"),
          text: "Steer leaf",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* completeActive(b, mid, "i1412-hop-mid-r2-end");
        yield* activate(b, mid);
        const steerLeaf1 = yield* nativeCall(b, mid, "t3_thread_send", {
          environmentId: c.environmentId,
          threadId: leaf,
          message: "Steer leaf 1",
          mode: "steer",
          clientRequestId: "i1412-hop-leaf-steer-1",
        });
        expect(steerLeaf1.isError, json(steerLeaf1.content)).not.toBe(true);
        const steerLeaf2 = yield* nativeCall(b, mid, "t3_thread_send", {
          environmentId: c.environmentId,
          threadId: leaf,
          message: "Steer leaf 2",
          mode: "steer",
          clientRequestId: "i1412-hop-leaf-steer-2",
        });
        expect(steerLeaf2.isError, json(steerLeaf2.content)).not.toBe(true);
        yield* completeActive(b, mid, "i1412-hop-mid-r3-end");

        let asks = 0;
        const origProcess = b.authority.process;
        (b.authority as unknown as { process: typeof origProcess }).process = (
          peer,
          gen,
          frame,
        ) => {
          if (frame.body.type === "validate") asks++;
          return origProcess(peer, gen, frame);
        };
        // 3 distinct leaf records (launch + steer1 + steer2): checkThread should ask at most once per distinct leaf.
        yield* c.authority.checkThread(leaf);
        expect(asks).toBeLessThanOrEqual(3);

        // A large conjunction (> 32 contributors, above the per-session transient mailbox cap)
        // must still validate cleanly without overflowing the control mailbox.
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("i1412-hop-a-bulk"),
          threadId: parent,
          messageId: MessageId.make("i1412-hop-a-bulk"),
          text: "Bulk steers",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(a, parent);
        const bulkLaunch = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          modelSelection: selection,
          title: "Bulk steered target",
          message: "Run bulk",
          clientRequestId: "i1412-bulk-launch",
        });
        expect(bulkLaunch.isError, json(bulkLaunch.content)).not.toBe(true);
        const bulkTarget = (yield* decodeLaunchReceipt(bulkLaunch.structuredContent)).threadId;
        yield* activate(b, bulkTarget);
        yield* activeProvider(b, bulkTarget);
        for (let i = 1; i <= 33; i++) {
          const sent = yield* nativeCall(a, parent, "t3_thread_send", {
            environmentId: b.environmentId,
            threadId: bulkTarget,
            message: `Bulk steer ${i}`,
            mode: "steer",
            clientRequestId: `i1412-bulk-steer-${i}`,
          });
          expect(sent.isError, `steer ${i}: ${json(sent.content)}`).not.toBe(true);
        }
        yield* completeActive(a, parent, "i1412-hop-a-bulk-end");
        const bulkChecked = yield* Effect.result(b.authority.checkThread(bulkTarget));
        expect(
          bulkChecked._tag,
          `bulk checkThread: ${bulkChecked._tag === "Failure" ? bulkChecked.failure.message : ""}`,
        ).toBe("Success");
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live.each(["queue", "spectrum", "schedule", "binding", "retry"] as const)(
  "#1440: the destination owns %s after the originating turn ends and the link goes offline",
  (action) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("ownership-source", "A", { peerAuthority: 1 }),
          "memory",
          { productionKernel: true, attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf("ownership-destination", "B", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: yield* automationWorkspace,
            providerAdapter: automationAdapter([], [], (turn, events) =>
              automationReply(turn, events, "Done"),
            ),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("ownership-parent");
        yield* seedParent(a, parent);
        const disconnect = Effect.gen(function* () {
          yield* completeActive(a, parent, "ownership-end");
          expect((yield* a.threads.getThreadShell(parent))?.activeRunId).toBeNull();
          yield* a.stopConnections;
        });
        const finish = Effect.fn("finish")(function* (threadId: ThreadId) {
          const run = (yield* b.threads.getThreadRecords(threadId, ["runs"])).runs.at(-1)!;
          const done = yield* drainAutomationRun(b, threadId, run);
          expect(done.event.payload).toMatchObject({ status: "completed", id: run.id });
        });
        const remote = { environmentId: b.environmentId, projectId: b.project.id };
        if (action === "queue") {
          const target = ThreadId.make("independent-target");
          yield* seedParent(b, target);
          const sent = yield* nativeCall(a, parent, "t3_thread_send", {
            environmentId: b.environmentId,
            threadId: target,
            message: "Queued",
            mode: "queue",
            clientRequestId: "ownership-send",
          });
          expect(sent.isError, json(sent)).not.toBe(true);
          const queued = (yield* b.threads.getThreadRecords(target, ["runs"])).runs.at(-1)!;
          expect(queued.status).toBe("queued");
          const attempts = yield* traceAutomationValidation(b);
          yield* disconnect;
          yield* completeActive(b, target, "ownership-promote");
          yield* b.threads
            .streamStoredEventsFrom({
              threadId: target,
              afterSequence: 0,
              eventType: "run.updated",
            })
            .pipe(
              Stream.filter(
                ({ event }) =>
                  event.type === "run.updated" &&
                  event.payload.id === queued.id &&
                  event.payload.status !== "queued",
              ),
              Stream.runHead,
              Effect.flatMap(Effect.fromOption),
            );
          yield* finish(target);
          expect(yield* attempts).toEqual([]);
          return;
        }
        const schedule = {
          title: "Owned",
          prompt: "Work",
          bindToCurrentThread: false,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          schedule: { type: "interval", everyMs: 3600000 },
          clientRequestId: "ownership-schedule",
        };
        if (action === "binding") {
          const target = ThreadId.make("ownership-local");
          yield* seedParent(b, target);
          yield* activeProvider(b, target);
          const sent = yield* nativeCall(a, parent, "t3_thread_send", {
            environmentId: b.environmentId,
            threadId: target,
            message: "Schedule work here",
            mode: "steer",
            clientRequestId: "ownership-steer",
          });
          expect(sent.isError, json(sent)).not.toBe(true);
          const saved = yield* nativeCall(b, target, "schedule_task", {
            ...schedule,
            bindToCurrentThread: true,
          });
          expect(saved.isError, json(saved)).not.toBe(true);
          const { scheduledTaskId: id } = yield* decodeAutomationScheduleReceipt(
            saved.structuredContent,
          );
          expect((yield* b.scheduled.list()).tasks[0]).toMatchObject({
            threadId: target,
            linkOrigin: { access: "full-access" },
          });
          expect((yield* b.threads.getThreadShell(target))?.linkOrigin).toBeUndefined();
          yield* disconnect;
          yield* completeActive(b, target, "ownership-local-end");
          const fired = yield* b.scheduled.runNow({ id });
          expect(fired.threadId).toBe(target);
          expect(fired.task.lastRunStatus).toBe("succeeded");
          return;
        }
        if (action === "schedule") {
          const saved = yield* nativeCall(a, parent, "schedule_task", { ...remote, ...schedule });
          expect(saved.isError, json(saved)).not.toBe(true);
          const { scheduledTaskId: id } = yield* decodeAutomationScheduleReceipt(
            saved.structuredContent,
          );
          const edited = yield* nativeCall(a, parent, "update_scheduled_task", {
            environmentId: b.environmentId,
            scheduledTaskId: id,
            prompt: "Updated work",
            clientRequestId: "ownership-edit",
          });
          expect(edited.isError, json(edited)).not.toBe(true);
          expect((yield* b.scheduled.list()).tasks[0]?.prompt).toBe("Updated work");
          const attempts = yield* traceAutomationValidation(b);
          yield* disconnect;
          const { threadId } = yield* b.scheduled.runNow({ id });
          if (!threadId) return yield* Effect.die("Missing scheduled thread");
          yield* finish(threadId);
          yield* b.threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("human-reply"),
            threadId,
            messageId: MessageId.make("human-reply"),
            text: "Follow up",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* finish(threadId);
          expect((yield* b.scheduled.list()).tasks[0]?.linkOrigin?.access).toBe("full-access");
          expect((yield* b.threads.getThreadShell(threadId))?.linkOrigin?.access).toBe(
            "full-access",
          );
          expect(yield* attempts).toEqual([]);
          return;
        }
        const launch = {
          ...remote,
          modelSelection: selection,
          title: "Hop",
          message: "Work",
          clientRequestId: "ownership-launch",
        };
        const opened = yield* nativeCall(a, parent, "t3_thread_launch", launch);
        expect(opened.isError, json(opened)).not.toBe(true);
        const mid = (yield* decodeLaunchReceipt(opened.structuredContent)).threadId;
        yield* activate(b, mid);
        if (action === "spectrum") {
          const attempts = yield* traceAutomationValidation(b);
          yield* disconnect;
          const started = yield* nativeCall(b, mid, "start_spectrum", {
            question: "Which approach?",
            mode: "council",
            colors: [
              { label: "Blue", selection },
              { label: "Red", selection },
            ],
            clientRequestId: "ownership-start",
          });
          expect(started.isError, json(started)).not.toBe(true);
          const result = yield* decodeAutomationSpectrumResult(started.structuredContent);
          expect((yield* b.threads.getThreadShell(result.threadId))?.linkOrigin?.access).toBe(
            "full-access",
          );
          expect(yield* attempts).toEqual([]);
          return;
        }
        const c = yield* makeNode(descriptorOf("ownership-leaf", "C"), "memory", {
          productionKernel: true,
          attachmentRequests: true,
        });
        yield* linkTo(b.links, c, "full-access");
        const next = yield* nativeCall(b, mid, "t3_thread_launch", {
          ...launch,
          environmentId: c.environmentId,
          projectId: c.project.id,
        });
        expect(next.isError, json(next)).not.toBe(true);
        const leaf = (yield* decodeLaunchReceipt(next.structuredContent)).threadId;
        yield* activate(c, leaf);
        const first = yield* nativeCall(c, leaf, "schedule_task", schedule);
        expect(first.isError, json(first)).not.toBe(true);
        const sql = Context.get(c.database, SqlClient.SqlClient);
        const ab = Option.getOrThrow(yield* a.links.get(b.environmentId)).launchIdentity;
        const bc = Option.getOrThrow(yield* b.links.get(c.environmentId)).launchIdentity;
        expect(yield* sql`SELECT generation FROM mcp_request_receipts`).toContainEqual({
          generation: `local:${ab}:${bc}`,
        });
        const attempts = yield* traceAutomationValidation(c);
        yield* disconnect;
        yield* completeActive(b, mid, "ownership-mid-end");
        yield* b.stopConnections;
        const replay = yield* nativeCall(c, leaf, "schedule_task", schedule);
        expect(replay.isError, json(replay)).not.toBe(true);
        expect(replay.structuredContent).toEqual(first.structuredContent);
        expect((yield* c.scheduled.list()).tasks).toHaveLength(1);
        expect(yield* attempts).toEqual([]);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);
