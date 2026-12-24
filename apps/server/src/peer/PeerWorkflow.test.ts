import { PeerMcpClient } from "./PeerMcpClient.ts";
import { migrateLinkOrigins } from "./migrateLinkOrigins.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import { layerFixtureHostServices } from "./PeerWorkflow.fixture.ts";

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

import * as Schema from "effect/Schema";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CommandId, EventId, MessageId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { descriptorOf, linkTo } from "./PeerLinks.testkit.ts";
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
  attachedChild,
  awaitAutomationPrepared,
  awaitNotice,
  caller,
  decodeCreatedThreads,
  decodeLaunchReceipt,
  decodeTaskReceipt,
  delegate,
  instanceId,
  json,
  makeNode,
  type Node as PeerNode,
  nativeCall,
  seedParent,
  selection,
  sendNotice,
} from "./PeerWorkflow.fixture.ts";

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
        yield* sql`CREATE TABLE IF NOT EXISTS peer_authority_records (id TEXT PRIMARY KEY,record_json TEXT NOT NULL)`;
        yield* sql`CREATE TABLE IF NOT EXISTS peer_thread_authority (thread_id TEXT PRIMARY KEY,record_id TEXT NOT NULL)`;
        yield* sql`CREATE TABLE IF NOT EXISTS peer_return_pairs (task_id TEXT PRIMARY KEY,record_id TEXT NOT NULL,pair_json TEXT NOT NULL)`;
        yield* sql`CREATE TABLE IF NOT EXISTS fork_automation_certificates (id TEXT PRIMARY KEY,certificate_json TEXT NOT NULL,disabled INTEGER DEFAULT 0)`;
        yield* sql`CREATE TABLE IF NOT EXISTS fork_automation_bindings (kind TEXT,resource_id TEXT,certificate_id TEXT)`;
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
            ...(kind === "full"
              ? { envelope: { requestOwner: { generation: "local:historical" } } }
              : {}),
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
          expect((yield* view.getThreadShell(ThreadId.make("full")))?.linkOrigin).toEqual({
            ...origin,
            access: "full-access",
            requestGeneration: "local:historical",
          });
          for (const id of ["restricted", "missing"])
            expect((yield* view.getThreadShell(ThreadId.make(id)))?.linkOrigin).toEqual(origin);
          const failed = (yield* view.getThreadRecords(parent, ["subagents"])).subagents[0]!;
          expect(failed.remoteChild?.threadId).toBeUndefined();
          expect(failed.remoteChild?.stop).toEqual({ requestId: "orphan", state: "not_started" });
        }
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1440: a delegated launch replays with its original generation and the same input digest",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(descriptorOf("retry-a", "A"), "disk", {
          attachmentRequests: true,
        });
        const b = yield* makeNode(descriptorOf("retry-b", "B"), "disk", {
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
        expect(before[0]).toMatchObject({
          generation: `local:${launch.linkIdentity}`,
          input_digest: expect.stringMatching(/^[a-f0-9]{64}$/),
        });
        const retry = yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_thread_launch,
          b.environmentId,
          {
            projectId: launch.projectId,
            ...(launch.workspaceStrategy === undefined
              ? {}
              : { workspaceStrategy: launch.workspaceStrategy }),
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
          { expectedLinkIdentity: launch.linkIdentity, taskId },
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
      yield* sendNotice(b, child, a.environmentId, parent, "Still working", "direct-notice");
      yield* sendNotice(b, child, a.environmentId, parent, "Still working", "direct-notice");
      const records = yield* a.threads.getThreadRecords(parent, ["messages", "runs"]);
      expect(
        records.messages.filter((m) => m.notification?.detail === "Still working"),
      ).toHaveLength(1);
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
      expect(
        (yield* a.threads.getThreadRecords(parent, ["messages"])).messages.filter(
          (message) => message.notification?.detail === "Still working",
        ),
      ).toHaveLength(1);
      const active = (yield* a.threads.getThreadShell(parent))?.activeRunId;
      if (!active) return yield* Effect.die("Missing active parent");
      yield* a.threads.dispatch({
        type: "run.interrupt",
        threadId: parent,
        runId: active,
        commandId: CommandId.make("hold-notices"),
        holdQueue: true,
      });
      yield* nativeCall(b, child, "t3_thread_send", {
        environmentId: a.environmentId,
        threadId: parent,
        mode: "auto",
        message: "Late progress",
        clientRequestId: "late-progress",
      });
      expect((yield* a.threads.getThreadShell(parent))?.activeRunId).toBeNull();
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("a returning PR 2 notice keeps its original message identity across retries", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* makeNode(descriptorOf("return-a", "A"), "disk", {
        attachmentRequests: true,
      });
      const b = yield* makeNode(descriptorOf("return-b", "B"), "disk", {
        attachmentRequests: true,
      });
      yield* linkTo(a.links, b, "full-access");
      yield* linkTo(b.links, a, "full-access");
      const parent = ThreadId.make("return-parent");
      yield* seedParent(a, parent);
      const { childId, taskId } = yield* delegate(a, b, parent, "return-launch");
      yield* activate(b, childId);
      const key = `peer-return:${"a".repeat(64)}`;
      const send = () =>
        Context.get(b.services, PeerMcpClient).call({
          environmentId: a.environmentId,
          sourceEnvironmentId: b.environmentId,
          sender: { environmentId: b.environmentId, threadId: childId, title: "Child" },
          taskId,
          tool: "t3_thread_send",
          arguments: { threadId: parent, message: "In flight", mode: "auto", clientRequestId: key },
          limits: { runtimeMode: "full-access", interactionMode: "default" },
          success: OrchestratorToolkit.tools.t3_thread_send.successSchema,
        });
      expect((yield* send()).messageId).toBe(key);
      expect((yield* send()).messageId).toBe(key);
      const { messages } = yield* a.threads.getThreadRecords(parent, ["messages"]);
      expect(messages.filter((m) => m.notification?.detail === "In flight")).toHaveLength(1);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("delegates A to B to C and returns notices using each parent's own task identity", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* makeNode(descriptorOf("onward-c", "C"));
      const b = yield* makeNode(descriptorOf("onward-b", "B"));
      const a = yield* makeNode(descriptorOf("onward-a", "A"));
      yield* linkTo(a.links, b, "full-access");
      yield* linkTo(b.links, c, "full-access");
      const parentId = ThreadId.make("onward-parent");
      yield* seedParent(a, parentId);
      yield* linkTo(b.links, a, "full-access");
      yield* linkTo(c.links, b, "full-access");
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
      expect(unrelated.code).toBe("invalid_request");
      expect(
        (yield* a.threads.getThreadRecords(parentId, ["messages"])).messages.some((message) =>
          message.text.includes("Cannot skip my parent"),
        ),
      ).toBe(false);
      // A later new job on A is ancestry, not a repeated hop in this operation's route.
      const back = yield* delegate(b, a, first.childId, "later-b-a-job");
      expect((yield* a.threads.getThreadShell(back.childId))?.projectId).toBe(a.project.id);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "executes a delegated provider turn after unlink when the destination already accepted the launch",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("effect-b", "B"));
        const a = yield* makeNode(descriptorOf("effect-a", "A"));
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

it.live("a full-access link can change a local schedule through the authenticated transport", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("r4-direct-b", "B"));
      const a = yield* makeNode(descriptorOf("r4-direct-a", "A"));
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
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("a bare full-access link can send text into an unstamped local thread", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("inbound-b", "B"));
      const a = yield* makeNode(descriptorOf("inbound-a", "A"));
      const narrow = yield* makeNode(descriptorOf("inbound-n", "N"));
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
      yield* seedParent(b, foreign, {
        sessionId: "other-link-session",
        label: "Elsewhere",
      });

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
      for (const threadId of [foreign, local]) {
        const original = yield* b.threads.getThreadShell(threadId);
        const denied = yield* nativeCall(
          b,
          local,
          "t3_thread_update",
          { threadId, action: "rename", title: "Outside scope" },
          undefined,
          narrowCredential,
        );
        expect(denied.isError).toBe(true);
        expect((yield* b.threads.getThreadShell(threadId))?.title).toBe(original?.title);
      }
      const own = yield* nativeCall(narrow, narrowParent, "t3_thread_launch", {
        environmentId: b.environmentId,
        projectId: b.project.id,
        title: "Restricted",
        message: "Work",
        modelSelection: selection,
        clientRequestId: "restricted-launch",
      });
      expect(own.isError, json(own)).not.toBe(true);
      const owned = (yield* decodeLaunchReceipt(own.structuredContent)).threadId;
      const edit = yield* nativeCall(narrow, narrowParent, "t3_thread_update", {
        environmentId: b.environmentId,
        threadId: owned,
        action: "rename",
        title: "Owned",
      });
      expect(edit.isError, json(edit)).not.toBe(true);
      expect((yield* b.threads.getThreadShell(owned))?.title).toBe("Owned");
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("#730: the owner's message starts in launched work after the launching run ends", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("owner-turn-b", "B"));
      const a = yield* makeNode(descriptorOf("owner-turn-a", "A"));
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
            Layer.provide(Layer.succeedContext(b.runtime)),
          ),
        ),
      );
      yield* worker.drain();
      expect(yield* Ref.get(executed)).toContain(owner.effectId);
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217: delegated child keeps device tools on parent follow-ups after launcher and send runs end",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("dev-1217-del-b", "B"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
          deviceOwner: true,
        });
        const a = yield* makeNode(descriptorOf("dev-1217-del-a", "A"), "disk", {
          attachmentRequests: true,
        });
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
        yield* activate(b, child);

        const list3 = yield* nativeCall(b, child, "device_list", {});
        expect(list3.isError, json(list3.content)).not.toBe(true);
        const open3 = yield* nativeCall(b, child, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-3",
        });
        expect(open3.isError, json(open3.content)).not.toBe(true);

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
  const a = yield* makeNode(descriptorOf("1395-a", "A"));
  const b = yield* makeNode(descriptorOf("1395-b", "B"), "disk", {
    productionKernel: true,
  });
  const c = yield* makeNode(descriptorOf("1395-c", "C"), "disk", {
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

it.live("#1408: a remote launch keeps device access through idle local ancestors", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, c, child, forwarded } = yield* launchFromLocalChild;
      yield* activate(c, forwarded);
      yield* completeActive(b, child, "1408-end");
      const list = () => nativeCall(c, forwarded, "device_list", {});
      const result = yield* list();
      expect(result.isError, json(result.content)).not.toBe(true);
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
        if (ancestor === "target") {
          const task = (yield* b.threads.getThreadRecords(chain.target, [
            "subagents",
          ])).subagents.find((t) => t.childThreadId === child)!;
          const occurredAt = yield* DateTime.now;
          yield* b.sink.write({
            events: [
              {
                id: EventId.make("1408-settled"),
                type: "subagent.updated",
                threadId: chain.target,
                nodeId: task.id,
                occurredAt,
                payload: { ...task, status: "completed", completedAt: occurredAt },
              },
            ],
          });
        }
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
        expect(start).toBeDefined();
        yield* activate(b, child);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217 #1395: launched thread keeps tools on its first run, automated wakes and owner runs after launcher ends",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("dev-1217-launch-b", "B"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
          deviceOwner: true,
        });
        const a = yield* makeNode(descriptorOf("dev-1217-launch-a", "A"), "disk", {
          attachmentRequests: true,
        });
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
        }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE deleted_at IS NULL`;
        expect(launched).toHaveLength(1);
        const target = launched[0]!.thread_id;

        yield* activate(b, target);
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
        expect((yield* nativeCall(b, target, "device_list", {})).isError).not.toBe(true);
        const first = (yield* b.threads.getThreadRecords(target, ["runs"])).runs[0]!;
        yield* completeActive(b, target, "dev-1217-target-r1-end");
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
        const userList = yield* nativeCall(b, target, "device_list", {});
        expect(userList.isError, json(userList.content)).not.toBe(true);
        const userOpen = yield* nativeCall(b, target, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-open-user",
        });
        expect(userOpen.isError, json(userOpen.content)).not.toBe(true);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "#1217: post-result Stop ends local device access when the destination interrupts the run",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* makeNode(descriptorOf("dev-1217-stop-b", "B"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
          deviceOwner: true,
        });
        const a = yield* makeNode(descriptorOf("dev-1217-stop-a", "A"));
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("dev-1217-stop-parent");
        yield* seedParent(a, parent);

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
        expect(childStartEffects).toHaveLength(2);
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
        const before = b.deviceProcessCalls.length;
        const stoppedOpen = yield* nativeCall(b, child, "device_open", {
          deviceId: "fixture-device382",
          platform: "android",
          clientRequestId: "dev-1217-post-result-open-denied",
        });
        expect(stoppedOpen.isError, json(stoppedOpen.content)).toBe(true);
        expect(b.deviceProcessCalls).toHaveLength(before);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("round8-cancel: native task cancellation must retain local mode ceilings", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* makeNode(descriptorOf("r8-cancel-b", "B"));
      const a = yield* makeNode(descriptorOf("r8-cancel-a", "A"));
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
        const b = yield* makeNode(descriptorOf("r8-cancel-b", "B"));
        const a = yield* makeNode(descriptorOf("r8-cancel-a", "A"));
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
      const b = yield* makeNode(descriptorOf("keyless-b", "B"), "memory", {
        attachmentRequests: true,
      });
      const a = yield* makeNode(descriptorOf("keyless-a", "A"), "memory", {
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
        const b = yield* makeNode(descriptorOf("i1412-b", "B"), "memory", {
          productionKernel: true,
          attachmentRequests: true,
          deviceOwner: true,
        });
        const a = yield* makeNode(descriptorOf("i1412-a", "A"), "memory", {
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
          expect((yield* b.threads.getThreadShell(keylessTarget))?.linkOrigin?.access).toBe(
            "full-access",
          );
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

        // A second full-access caller can send and steer without changing the destination’s tools.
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

it.live("#1412: multi-hop remote launch survives busy intermediate hop", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* makeNode(descriptorOf("i1412-hop-c", "C"), "memory", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const b = yield* makeNode(descriptorOf("i1412-hop-b", "B"), "memory", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const a = yield* makeNode(descriptorOf("i1412-hop-a", "A"), "memory", {
        productionKernel: true,
        attachmentRequests: true,
      });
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

      const rename = yield* nativeCall(c, leaf, "t3_thread_update", {
        threadId: leaf,
        action: "rename",
        title: "Still working",
      });
      expect(rename.isError, json(rename)).not.toBe(true);
      expect((yield* c.threads.getThreadShell(leaf))?.title).toBe("Still working");
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live.each([
  "queue",
  "queue on a revoked link",
  "spectrum",
  "schedule",
  "binding",
  "retry",
] as const)(
  "#1440: the destination owns %s after the originating turn ends and the link goes offline",
  (action) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(descriptorOf("ownership-source", "A"), "memory", {
          productionKernel: true,
          attachmentRequests: true,
        });
        const b = yield* makeNode(descriptorOf("ownership-destination", "B"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
          ownerWorkspace: yield* automationWorkspace,
          providerAdapter: automationAdapter([], [], (turn, events) =>
            automationReply(turn, events, "Done"),
          ),
        });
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
        if (action === "queue" || action === "queue on a revoked link") {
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
          if (action === "queue on a revoked link") yield* a.links.unlink(b.environmentId);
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
          const [bound] = (yield* b.scheduled.list()).tasks;
          expect(bound?.threadId).toBe(target);
          expect(bound?.linkOrigin).toBeUndefined();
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
        yield* disconnect;
        yield* completeActive(b, mid, "ownership-mid-end");
        yield* b.stopConnections;
        const replay = yield* nativeCall(c, leaf, "schedule_task", schedule);
        expect(replay.isError, json(replay)).not.toBe(true);
        expect(replay.structuredContent).toEqual(first.structuredContent);
        expect((yield* c.scheduled.list()).tasks).toHaveLength(1);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);
