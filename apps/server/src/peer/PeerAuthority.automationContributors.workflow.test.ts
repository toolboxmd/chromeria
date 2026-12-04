import * as Redacted from "effect/Redacted";
import { layerFixtureHostServices } from "./PeerAuthority.workflow.fixture.ts";
import * as RpcAuthorization from "../auth/RpcAuthorization.ts";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { RpcGroup, RpcServer, RpcSerialization } from "effect/rpc";
import { WsRpcGroup, WS_METHODS } from "@t3tools/contracts";
import * as Queue from "effect/Queue";
import { McpScheduledMutationReceipt, SecretRef } from "@t3tools/contracts";
import * as ScheduleMutation from "../scheduledTasks/mutationReceipts.ts";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Sink from "effect/Sink";
import * as ScheduledChecks from "../scheduledTaskChecks/ScheduledTaskChecks.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as AutomationAuthority from "../scheduledTasks/DestinationAutomationAuthority.ts";
import * as CheckStore from "../scheduledTaskChecks/store.ts";
import { ThreadToolkit } from "../mcp/toolkits/thread/tools.ts";
import * as FileSystem from "effect/FileSystem";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as Ref from "effect/Ref";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpBody from "effect/http/HttpBody";
import * as Schema from "effect/Schema";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as ProviderRuntimeRecovery from "../orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import { RESTART_CUT_REASONS } from "@t3tools/shared/restartCut";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import {
  CommandId,
  EventId,
  MessageId,
  OrchestratorMcpFailure,
  ProjectId,
  ProviderTurnId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as SqlClient from "effect/sql/SqlClient";
import { CurrentTransformer } from "effect/sql/Statement";
import type * as Adapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as PeerForwarding from "./PeerForwarding.ts";
import { descriptorOf, linkTo } from "./PeerLinks.testkit.ts";
import { layerLoopbackServerTest } from "../testUtils/loopbackHttpServer.ts";
import * as Secrets from "../auth/ServerSecretStore.ts";
import { ProjectToolkit } from "../mcp/toolkits/project/tools.ts";
import { OrchestratorToolkit } from "../mcp/toolkits/orchestrator/tools.ts";
import type { McpThreadInvocationScope } from "../mcp/McpInvocationContext.ts";
import {
  activate,
  automationAdapter,
  automationReply,
  automationWorkspace,
  awaitAutomationRunning,
  caller,
  decodeAutomationAck,
  decodeAutomationCertificate,
  decodeAutomationScheduleReceipt,
  decodePendingWsReply,
  decodeScheduledTaskList,
  decodeWorktreeBinding,
  driver,
  finishAutomationRun,
  finishLifecycleRun,
  instanceId,
  json,
  makeNode,
  nativeCall,
  nativeInvalidParams,
  seedParent,
  selection,
  traceAutomationValidation,
} from "./PeerAuthority.workflow.fixture.ts";

it.live.each([false, true])(
  "automation384-r2: authenticated local save preserves the captured schedule predecessor when concurrent acceptance is %s",
  (concurrent) =>
    Effect.scoped(
      Effect.gen(function* () {
        const armed = yield* Ref.make(false);
        const captured = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const a = yield* makeNode(
          descriptorOf("automation384-r2-origin", "Origin", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            captureReplyGate: Effect.gen(function* () {
              if (!(yield* Ref.getAndSet(armed, false))) return;
              yield* Deferred.succeed(captured, undefined);
              yield* Deferred.await(release);
            }),
          },
        );
        const b = yield* makeNode(
          descriptorOf("automation384-r2-destination", "Destination", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        const c = yield* makeNode(
          descriptorOf("automation384-r2-narrower", "Narrower", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(c.links, b, "full-access");
        const parent = ThreadId.make("automation384-r2-parent");
        const other = ThreadId.make("automation384-r2-other");
        yield* seedParent(a, parent);
        yield* seedParent(c, other);
        for (const [source, thread] of [
          [a, parent],
          [c, other],
        ] as const) {
          const routed = yield* nativeCall(source, thread, "t3_project_list", {
            environmentId: b.environmentId,
          });
          expect(routed.isError, json(routed)).not.toBe(true);
        }
        for (const grant of yield* b.authority.grants)
          yield* b.authority.setGrant({
            ...grant,
            resourceScope: "environment-resources",
            preview: grant.environmentId === a.environmentId,
          });
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Immutable accepted contributors",
          title: "Original",
          bindToCurrentThread: false,
          schedule: { type: "interval", everyMs: 60_000 },
          clientRequestId: "automation384-r2-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
        const task = (yield* b.scheduled.list()).tasks.find(
          (task) => task.id === receipt.scheduledTaskId,
        )!;
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const automation = yield* AutomationAuthority.layer.pipe(
          Layer.provide(Layer.succeedContext(b.database)),
          Layer.build,
        );
        const current = Context.get(automation, AutomationAuthority.DestinationAutomationAuthority)
          .current("schedule", task.id)
          .pipe(Effect.map(Option.getOrThrow));
        const original = yield* current;
        expect(original.ceiling.capabilities).toContain("preview");

        const upsertRpc = WsRpcGroup.requests.get(WS_METHODS.scheduledTasksUpsert);
        if (upsertRpc === undefined || upsertRpc._tag !== WS_METHODS.scheduledTasksUpsert)
          return yield* Effect.die("Missing production scheduled-upsert RPC");
        const group = RpcGroup.make(upsertRpc);
        const server = yield* layerLoopbackServerTest.pipe(Layer.fresh, Layer.build);
        const route = HttpRouter.add(
          "GET",
          "/ws",
          Effect.gen(function* () {
            const request = yield* HttpServerRequest.HttpServerRequest;
            const authenticated = yield* b.auth
              .authenticateWebSocketUpgrade(request, "rpc")
              .pipe(Effect.result);
            if (authenticated._tag === "Failure") return HttpServerResponse.empty({ status: 403 });
            const session = authenticated.success;
            const { protocol, httpEffect } = yield* RpcServer.makeProtocolWithHttpEffectWebsocket;
            yield* RpcServer.make(group, { disableTracing: true, disableFatalDefects: true }).pipe(
              Effect.provideService(RpcServer.Protocol, protocol),
              Effect.provide(
                Layer.merge(
                  group.toLayer({
                    [WS_METHODS.scheduledTasksUpsert]: (input) =>
                      b.scheduled.upsert(input, {
                        bareReadGrant: session.scopes.includes("filesystem:read")
                          ? { type: "all" }
                          : { type: "none" },
                      }),
                  }),
                  RpcAuthorization.layer(session.scopes),
                ),
              ),
              Effect.forkScoped,
            );
            return yield* httpEffect;
          }),
        );
        yield* HttpRouter.serve(route, { disableListenLog: true, disableLogger: true }).pipe(
          Layer.provide(Layer.succeedContext(server)),
          Layer.provide(RpcSerialization.layerJson),
          Layer.fresh,
          Layer.build,
        );
        const address = Context.get(server, HttpServer.HttpServer).address;
        if (address._tag === "UnixPathAddress")
          return yield* Effect.die("Expected isolated test socket");
        const pairing = yield* b.auth.issuePairingCredential({
          scopes: ["orchestration:read", "orchestration:operate"],
        });
        const token = yield* b.auth.exchangeBootstrapCredentialForAccessToken(
          pairing.credential,
          undefined,
          { deviceType: "desktop", os: "fixture", browser: "fixture", ipAddress: "127.0.0.1" },
        );
        const session = yield* b.auth.authenticateHttpRequest(
          HttpServerRequest.fromWeb(
            new Request(b.url, { headers: { authorization: `Bearer ${token.access_token}` } }),
          ),
        );
        const ticket = yield* b.auth.issueWebSocketTicket(session);
        const messages = yield* Queue.unbounded<string>();
        const socket = yield* Effect.acquireRelease(
          Effect.tryPromise({
            try: () =>
              new Promise<WebSocket>((resolve, reject) => {
                const socket = new WebSocket(
                  `ws://127.0.0.1:${address.port}/ws?wsTicket=${encodeURIComponent(Redacted.value(ticket.ticket))}`,
                );
                socket.addEventListener("message", (event) =>
                  Queue.offerUnsafe(messages, String(event.data)),
                );
                socket.addEventListener("open", () => resolve(socket), { once: true });
                socket.addEventListener(
                  "error",
                  () => reject(new Error("Local fixture WebSocket refused")),
                  { once: true },
                );
              }),
            catch: () =>
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: "Local fixture WebSocket failed",
              }),
          }),
          (socket) => Effect.sync(() => socket.close()),
        );
        yield* Ref.set(armed, true);
        socket.send(
          json({
            _tag: "Request",
            id: "1",
            tag: WS_METHODS.scheduledTasksUpsert,
            payload: {
              ...task,
              title: "Delayed local save",
              purposeIntent: { version: 1, intent: { type: "unscoped" } },
            },
            headers: [],
          }),
        );
        yield* Deferred.await(captured);
        if (concurrent) {
          const updated = yield* nativeCall(c, other, "update_scheduled_task", {
            environmentId: b.environmentId,
            scheduledTaskId: task.id,
            title: "New narrower acceptance",
            purposeIntent: { version: 1, intent: { type: "unscoped" } },
            clientRequestId: "automation384-r2-narrow-update",
          });
          expect(updated.isError, json(updated)).not.toBe(true);
          const narrower = yield* current;
          expect(narrower.id).not.toBe(original.id);
          expect(narrower.ceiling.capabilities).not.toContain("preview");
          expect(new Set(narrower.graph.records.map((node) => node.environmentId))).toEqual(
            new Set([a.environmentId, b.environmentId, c.environmentId]),
          );
        }
        const before = yield* sql`SELECT * FROM scheduled_tasks WHERE task_id=${task.id}`;
        const predecessor = yield* current;
        const certificates = yield* sql`SELECT * FROM fork_automation_certificates ORDER BY id`;
        const events = yield* sql`SELECT * FROM orchestration_v2_events ORDER BY sequence`;
        const effects = yield* sql`SELECT * FROM orchestration_v2_effect_outbox ORDER BY effect_id`;
        yield* Deferred.succeed(release, undefined);
        const reply = yield* decodePendingWsReply(yield* Queue.take(messages));
        expect(reply.requestId).toBe("1");
        if (concurrent) {
          expect(reply.exit?._tag, json(reply)).toBe("Failure");
          expect(yield* current).toEqual(predecessor);
          expect(yield* sql`SELECT * FROM scheduled_tasks WHERE task_id=${task.id}`).toEqual(
            before,
          );
          expect(yield* sql`SELECT * FROM fork_automation_certificates ORDER BY id`).toEqual(
            certificates,
          );
        } else {
          expect(reply.exit?._tag, json(reply)).toBe("Success");
          const accepted = yield* current;
          expect(accepted.id).not.toBe(original.id);
          expect(accepted.ceiling.capabilities).toEqual(original.ceiling.capabilities);
          expect(
            (yield* b.scheduled.list()).tasks.find((value) => value.id === task.id)?.title,
          ).toBe("Delayed local save");
        }
        expect(yield* sql`SELECT * FROM orchestration_v2_events ORDER BY sequence`).toEqual(events);
        expect(yield* sql`SELECT * FROM orchestration_v2_effect_outbox ORDER BY effect_id`).toEqual(
          effects,
        );
        expect(
          yield* sql`SELECT 1 FROM fork_scheduled_task_checks WHERE task_id=${task.id}`,
        ).toHaveLength(0);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live(
  "automation384: a destination grant narrowed during creation checking rejects the whole acceptance",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-fence-source", "Fence source", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const root = yield* automationWorkspace;
        let narrow: (() => Effect.Effect<void>) | undefined;
        let checks = 0;
        const spawner = ChildProcessSpawner.make(() =>
          Effect.gen(function* () {
            expect(yield* ScheduleMutation.InAcceptance).toBe(false);
            if (narrow === undefined) return yield* Effect.die("Missing fixture grant mutation");
            checks++;
            yield* narrow().pipe(Effect.orDie);
            return ChildProcessSpawner.makeHandle({
              pid: ChildProcessSpawner.ProcessId(384),
              exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(1)),
              exitStatus: Effect.map(Effect.succeed(ChildProcessSpawner.ExitCode(1)), (code) => ({
                _tag: "Exited" as const,
                code,
              })),
              isRunning: Effect.succeed(false),
              kill: () => Effect.void,
              stdin: Sink.drain,
              stdout: Stream.empty,
              stderr: Stream.empty,
              all: Stream.empty,
              getInputFd: () => Sink.drain,
              getOutputFd: () => Stream.empty,
              unref: Effect.succeed(Effect.void),
            });
          }),
        );
        const b = yield* makeNode(
          descriptorOf("automation384-fence-destination", "Fence destination", {
            peerAuthority: 1,
          }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: root,
            commandSpawner: spawner,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("automation384-fence-parent");
        yield* seedParent(a, parent);
        yield* nativeCall(a, parent, "t3_project_list", { environmentId: b.environmentId });
        const originalGrant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({ ...originalGrant, preview: true });
        narrow = () =>
          b.authority
            .setGrant({ ...originalGrant, preview: false })
            .pipe(Effect.asVoid, Effect.orDie);
        const result = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Isolated grant fence",
          title: "Grant fence",
          checkCommand: "isolated-fence-check",
          checkReason: "Fixture outcome",
          schedule: { type: "interval", everyMs: 60_000 },
          bindToCurrentThread: false,
          clientRequestId: "automation384-fence-create",
        });
        expect(checks).toBe(1);
        expect(result.isError, json(result)).toBe(true);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        expect(yield* sql`SELECT 1 FROM scheduled_tasks`).toHaveLength(0);
        expect(yield* sql`SELECT 1 FROM fork_automation_certificates`).toHaveLength(0);
        expect(yield* sql`SELECT 1 FROM orchestration_v2_effect_outbox`).toHaveLength(0);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live(
  "automation384: a source disable received before native acceptance tombstones the captured definition",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-tombstone-source", "Tombstone source", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const root = yield* automationWorkspace;
        let narrow: (() => Effect.Effect<void>) | undefined;
        let checks = 0;
        const spawner = ChildProcessSpawner.make(() =>
          Effect.gen(function* () {
            expect(yield* ScheduleMutation.InAcceptance).toBe(false);
            if (narrow === undefined) return yield* Effect.die("Missing fixture grant mutation");
            checks++;
            yield* narrow().pipe(Effect.orDie);
            return ChildProcessSpawner.makeHandle({
              pid: ChildProcessSpawner.ProcessId(384),
              exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(1)),
              exitStatus: Effect.map(Effect.succeed(ChildProcessSpawner.ExitCode(1)), (code) => ({
                _tag: "Exited" as const,
                code,
              })),
              isRunning: Effect.succeed(false),
              kill: () => Effect.void,
              stdin: Sink.drain,
              stdout: Stream.empty,
              stderr: Stream.empty,
              all: Stream.empty,
              getInputFd: () => Sink.drain,
              getOutputFd: () => Stream.empty,
              unref: Effect.succeed(Effect.void),
            });
          }),
        );
        const b = yield* makeNode(
          descriptorOf("automation384-tombstone-destination", "Tombstone destination", {
            peerAuthority: 1,
          }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: root,
            commandSpawner: spawner,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("automation384-tombstone-parent");
        yield* seedParent(a, parent);
        narrow = () =>
          Effect.gen(function* () {
            const sql = Context.get(a.database, SqlClient.SqlClient);
            const registered =
              yield* sql`SELECT 1 FROM fork_automation_obligations WHERE originating=1 AND ack_json IS NULL`;
            expect(registered).toHaveLength(1);
            yield* a.links.unlink(b.environmentId);
            const pending = (yield* a.authority.pendingAutomationDisables)[0];
            if (pending === undefined || a.links.resolveAutomationRecovery === undefined)
              return yield* Effect.die(
                "Capture did not retain its exact source disable dependency",
              );
            const original = yield* a.links.resolveAutomationRecovery(
              pending.environmentId,
              pending.generation,
            );
            const http = yield* HttpClient.HttpClient;
            const reply = yield* http.execute(
              HttpClientRequest.post(`${original.url}/mcp/peer-control/automation-disable`).pipe(
                HttpClientRequest.setHeader("authorization", `Bearer ${original.token}`),
                HttpClientRequest.setBody(
                  HttpBody.text(
                    json({ version: 1, dependency: pending.dependency }),
                    "application/json",
                  ),
                ),
              ),
            );
            expect(reply.status).toBe(200);
            expect((yield* decodeAutomationAck(yield* reply.text)).dependency).toEqual(
              pending.dependency,
            );
          }).pipe(Effect.provide(FetchHttpClient.layer), Effect.orDie);
        const result = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Isolated grant fence",
          title: "Grant fence",
          checkCommand: "isolated-fence-check",
          checkReason: "Fixture outcome",
          schedule: { type: "interval", everyMs: 60_000 },
          bindToCurrentThread: false,
          clientRequestId: "automation384-tombstone-create",
        });
        expect(checks).toBe(1);
        expect(result.isError, json(result)).toBe(true);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        expect(yield* sql`SELECT 1 FROM fork_automation_disable_acks`).toHaveLength(1);
        expect(yield* sql`SELECT 1 FROM scheduled_tasks`).toHaveLength(0);
        expect(yield* sql`SELECT 1 FROM fork_automation_certificates`).toHaveLength(0);
        expect(yield* sql`SELECT 1 FROM orchestration_v2_effect_outbox`).toHaveLength(0);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live(
  "automation384: accepted checked sends and outcome checks run offline and disable blocks the next check spawn",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-checked-source", "Checked source", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const root = yield* automationWorkspace;
        let checkStarts = 0;
        const spawner = ChildProcessSpawner.make(() =>
          Effect.gen(function* () {
            expect(yield* ScheduleMutation.InAcceptance).toBe(false);
            checkStarts++;
            return ChildProcessSpawner.makeHandle({
              pid: ChildProcessSpawner.ProcessId(384),
              exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(checkStarts === 1 ? 1 : 0)),
              exitStatus: Effect.map(
                Effect.succeed(ChildProcessSpawner.ExitCode(checkStarts === 1 ? 1 : 0)),
                (code) => ({ _tag: "Exited" as const, code }),
              ),
              isRunning: Effect.succeed(false),
              kill: () => Effect.void,
              stdin: Sink.drain,
              stdout: Stream.empty,
              stderr: Stream.empty,
              all: Stream.empty,
              getInputFd: () => Sink.drain,
              getOutputFd: () => Stream.empty,
              unref: Effect.succeed(Effect.void),
            });
          }),
        );
        const started: Adapter.ProviderAdapterV2TurnInput[] = [];
        const opened: Adapter.ProviderAdapterV2OpenSessionInput[] = [];
        const b = yield* makeNode(
          descriptorOf("automation384-checked-destination", "Checked destination", {
            peerAuthority: 1,
          }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: root,
            commandSpawner: spawner,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
            providerAdapter: automationAdapter(started, opened, (turn, events) =>
              automationReply(turn, events, "Isolated checked answer"),
            ),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("automation384-checked-parent");
        yield* seedParent(a, parent);
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Isolated checked work",
          checkCommand: "isolated-outcome-check-384",
          checkReason: "An isolated external adapter reports the outcome",
          title: "Offline checked native work",
          schedule: { type: "interval", everyMs: 60_000 },
          bindToCurrentThread: false,
          clientRequestId: "automation384-checked-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
        expect(
          checkStarts,
          json({ b: (yield* b.scheduled.list()).tasks, a: (yield* a.scheduled.list()).tasks }),
        ).toBe(1);
        yield* a.stopConnections;
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const read = CheckStore.readCheckState(receipt.scheduledTaskId).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.filterOrElse(
            (state) => state !== null,
            () => Effect.die("Missing native checked state"),
          ),
        );
        const checks = Option.getOrThrow(b.scheduledChecks);
        const execute = Effect.gen(function* () {
          yield* b.scheduled.runNow({ id: receipt.scheduledTaskId });
          const state = yield* read;
          const run = state.runs.at(-1);
          if (run?.threadId === null || run?.threadId === undefined)
            return yield* Effect.die("Missing pinned checked native thread");
          expect(run.automationCertificateId).toBe(state.automationCertificateId);
          expect(run.error, json(run)).toBeNull();
          expect(yield* b.threads.getThreadShell(run.threadId), json(run)).not.toBeNull();
          const prepared = yield* b.threads
            .streamStoredEventsFrom({
              threadId: run.threadId,
              afterSequence: 0,
              eventType: "run.updated",
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "run.updated" &&
                  stored.event.payload.status !== "preparing",
              ),
              Stream.runHead,
              Effect.flatMap(Effect.fromOption),
            );
          expect(
            prepared.event.type === "run.updated" ? prepared.event.payload.status : "missing",
            json(prepared),
          ).not.toBe("failed");
          yield* Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
          const complete = yield* finishAutomationRun(b, run.threadId);
          expect(
            complete.event.type === "run.updated" ? complete.event.payload.status : "missing",
            json(complete),
          ).toBe("completed");
        });
        yield* execute;
        yield* checks.reconcile;
        const passed = yield* b.scheduled.subscribeList().pipe(
          Stream.filter((list) =>
            list.tasks.some(
              (task) =>
                task.id === receipt.scheduledTaskId &&
                task.outcomeCheck?.lastVerdict?.passed === true,
            ),
          ),
          Stream.runHead,
          Effect.flatMap(Effect.fromOption),
        );
        expect(
          passed.tasks.find((task) => task.id === receipt.scheduledTaskId)?.outcomeCheck
            ?.lastVerdict?.passed,
        ).toBe(true);
        expect(checkStarts).toBe(2);
        yield* execute;
        yield* b.scheduled.setEnabled({ id: receipt.scheduledTaskId, enabled: false });
        yield* checks.reconcile;
        expect(checkStarts).toBe(2);
        expect(started).toHaveLength(2);
        expect(
          yield* sql`SELECT 1 FROM peer_control_frames WHERE answer_json IS NULL AND json_extract(frame_json,'$.body.type') IN ('validate','capture-automation')`,
        ).toHaveLength(0);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "automation384: local definition edits retain original contributors and cannot replace a revoked owner with ambient authority",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-edit-source", "Edit source", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf("automation384-edit-destination", "Edit destination", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("automation384-edit-parent");
        yield* seedParent(a, parent);
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Original bounded owner",
          prompt: "Isolated modified work",
          schedule: { type: "interval", everyMs: 60_000 },
          bindToCurrentThread: false,
          clientRequestId: "automation384-edit-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
        const task = (yield* b.scheduled.list()).tasks.find(
          (value) => value.id === receipt.scheduledTaskId,
        )!;
        const live = yield* b.scheduled.upsert({ ...task, title: "Live authorized local edit" });
        expect(live.task.title).toBe("Live authorized local edit");
        yield* b.auth.revokeSession((yield* b.linkedSessions)[0]!.sessionId);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const before = yield* sql`SELECT * FROM scheduled_tasks WHERE task_id=${task.id}`;
        const denied = yield* Effect.result(
          b.scheduled.upsert({ ...live.task, title: "Must not launder the revoked owner" }),
        );
        expect(denied._tag).toBe("Failure");
        expect(yield* sql`SELECT * FROM scheduled_tasks WHERE task_id=${task.id}`).toEqual(before);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "automation384: legacy accepted work keeps local autonomy but live onward calls still require its original source",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-legacy-onward-a", "Legacy source", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf("automation384-legacy-onward-b", "Legacy destination", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: yield* automationWorkspace,
            providerAdapter: automationAdapter([], []),
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        const c = yield* makeNode(
          descriptorOf("automation384-legacy-onward-c", "Onward target", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(b.links, c, "full-access");
        const parent = ThreadId.make("automation384-legacy-onward-parent");
        const local = ThreadId.make("automation384-legacy-onward-local");
        yield* seedParent(a, parent);
        yield* seedParent(b, local);
        yield* nativeCall(a, parent, "t3_project_list", { environmentId: b.environmentId });
        const grant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({ ...grant, onward: true });
        const native = yield* b.registry.issue({ threadId: local, providerInstanceId: instanceId });
        const credential = {
          ...native,
          config: {
            ...native.config,
            endpoint: `${b.url}/mcp`,
            authorizationHeader: (yield* Ref.get(b.bearers)).at(-1)!,
          },
        };
        const created = yield* nativeCall(
          b,
          local,
          "schedule_task",
          {
            projectId: b.project.id,
            purposeIntent: { version: 1, intent: { type: "unscoped" } },
            prompt: "Isolated legacy onward",
            title: "Legacy onward",
            schedule: { type: "interval", everyMs: 60_000 },
            bindToCurrentThread: false,
          },
          undefined,
          credential,
        );
        expect(created.isError, json(created)).not.toBe(true);
        const task = (yield* b.scheduled.list()).tasks.find(
          (task) => task.title === "Legacy onward",
        );
        if (task === undefined)
          return yield* Effect.die("The legacy HTTP call did not save its schedule");
        yield* b.scheduled.runNow({ id: task.id });
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const shell = (yield* sql<{
          thread_id: string;
        }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${b.project.id} AND thread_id<>${local}`)[0]!;
        const threadId = ThreadId.make(shell.thread_id);
        yield* b.threads
          .streamStoredEventsFrom({ threadId, afterSequence: 0, eventType: "run.updated" })
          .pipe(
            Stream.filter(
              (event) =>
                event.event.type === "run.updated" && event.event.payload.status !== "preparing",
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        yield* Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
        yield* awaitAutomationRunning(b, threadId);
        const online = yield* nativeCall(b, threadId, "t3_project_list", {
          environmentId: c.environmentId,
        });
        expect(online.isError, json(online)).not.toBe(true);
        const certificate = (yield* sql<{
          certificate_json: string;
        }>`SELECT certificate_json FROM fork_automation_certificates WHERE id=(SELECT certificate_id FROM fork_automation_bindings WHERE resource_id=${task.id})`)[0]!;
        expect(
          (yield* decodeAutomationCertificate(certificate.certificate_json)).recordIds,
        ).toHaveLength(0);
        yield* a.stopConnections;
        expect((yield* Effect.result(b.authority.checkThread(threadId)))._tag).toBe("Success");
        const offline = yield* nativeCall(b, threadId, "t3_project_list", {
          environmentId: c.environmentId,
        });
        expect(offline.isError, json(offline)).toBe(true);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live(
  "automation384: an onward automation captures every legacy ancestor and still validates them for interactive onward work",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-legacy-multihop-a", "Legacy source", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const root = yield* automationWorkspace;
        const started: Adapter.ProviderAdapterV2TurnInput[] = [];
        const opened: Adapter.ProviderAdapterV2OpenSessionInput[] = [];
        const b = yield* makeNode(
          descriptorOf("automation384-legacy-multihop-b", "Legacy destination", {
            peerAuthority: 1,
          }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: root,
            providerAdapter: automationAdapter(started, opened),
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        const c = yield* makeNode(
          descriptorOf("automation384-legacy-multihop-c", "Onward target", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: yield* automationWorkspace,
            providerAdapter: automationAdapter([], []),
          },
        );
        const d = yield* makeNode(
          descriptorOf("automation384-legacy-multihop-d", "Final target", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        yield* linkTo(c.links, d, "full-access");
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(b.links, c, "full-access");
        const parent = ThreadId.make("automation384-legacy-multihop-parent");
        const local = ThreadId.make("automation384-legacy-multihop-local");
        yield* seedParent(a, parent);
        yield* seedParent(b, local);
        yield* nativeCall(a, parent, "t3_project_list", { environmentId: b.environmentId });
        const grant = (yield* b.authority.grants)[0]!;
        yield* b.authority.setGrant({ ...grant, onward: true });
        const native = yield* b.registry.issue({ threadId: local, providerInstanceId: instanceId });
        const credential = {
          ...native,
          config: {
            ...native.config,
            endpoint: `${b.url}/mcp`,
            authorizationHeader: (yield* Ref.get(b.bearers)).at(-1)!,
          },
        };
        const created = yield* nativeCall(
          b,
          local,
          "schedule_task",
          {
            projectId: b.project.id,
            purposeIntent: { version: 1, intent: { type: "unscoped" } },
            prompt: "Isolated legacy onward",
            title: "Legacy onward",
            schedule: { type: "interval", everyMs: 60_000 },
            bindToCurrentThread: false,
          },
          undefined,
          credential,
        );
        expect(created.isError, json(created)).not.toBe(true);
        const task = (yield* b.scheduled.list()).tasks.find(
          (task) => task.title === "Legacy onward",
        );
        if (task === undefined)
          return yield* Effect.die("The legacy HTTP call did not save its schedule");
        yield* b.scheduled.runNow({ id: task.id });
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const shell = (yield* sql<{
          thread_id: string;
        }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${b.project.id} AND thread_id<>${local}`)[0]!;
        const threadId = ThreadId.make(shell.thread_id);
        yield* b.threads
          .streamStoredEventsFrom({ threadId, afterSequence: 0, eventType: "run.updated" })
          .pipe(
            Stream.filter(
              (event) =>
                event.event.type === "run.updated" && event.event.payload.status !== "preparing",
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        const online = yield* nativeCall(b, threadId, "t3_project_list", {
          environmentId: c.environmentId,
        });
        expect(online.isError, json(online)).not.toBe(true);
        yield* Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
        yield* b.threads
          .streamStoredEventsFrom({
            threadId,
            afterSequence: 0,
            eventType: "provider-turn.updated",
          })
          .pipe(
            Stream.filter(
              (event) =>
                event.event.type === "provider-turn.updated" &&
                event.event.payload.status === "running",
            ),
            Stream.runHead,
            Effect.flatMap(Effect.fromOption),
          );
        const onwardGrant = (yield* c.authority.grants)[0]!;
        yield* c.authority.setGrant({
          ...onwardGrant,
          onward: true,
          resourceScope: "environment-resources",
        });
        const next = yield* nativeCall(b, threadId, "schedule_task", {
          environmentId: c.environmentId,
          projectId: c.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Isolated multi-hop accepted work",
          title: "Accepted legacy ancestor",
          bindToCurrentThread: false,
          schedule: { type: "interval", everyMs: 60_000 },
          clientRequestId: "automation384-legacy-multihop-next",
        });
        expect(next.isError, json(next)).not.toBe(true);
        const nextReceipt = yield* decodeAutomationScheduleReceipt(next.structuredContent);
        const destinationSql = Context.get(c.database, SqlClient.SqlClient);
        const current = (yield* destinationSql<{
          certificate_json: string;
        }>`SELECT certificate_json FROM fork_automation_certificates WHERE id=(SELECT certificate_id FROM fork_automation_bindings WHERE resource_id=${nextReceipt.scheduledTaskId})`)[0]!;
        const inherited = yield* decodeAutomationCertificate(current.certificate_json);
        expect(
          inherited.graph.legacy.some(
            (owner) =>
              owner.environmentId === b.environmentId && owner.sessionId === grant.sessionId,
          ),
        ).toBe(true);
        yield* c.scheduled.runNow({ id: nextReceipt.scheduledTaskId });
        const nextThread = ThreadId.make(
          (yield* destinationSql<{
            thread_id: string;
          }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${c.project.id}`)[0]!
            .thread_id,
        );
        yield* Context.get(c.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
        yield* awaitAutomationRunning(c, nextThread);
        const onlineNext = yield* nativeCall(c, nextThread, "t3_project_list", {
          environmentId: d.environmentId,
        });
        expect(onlineNext.isError, json(onlineNext)).not.toBe(true);
        yield* a.stopConnections;
        expect((yield* Effect.result(c.authority.checkThread(nextThread)))._tag).toBe("Success");
        const offline = yield* nativeCall(c, nextThread, "t3_project_list", {
          environmentId: d.environmentId,
        });
        expect(offline.isError, json(offline)).toBe(true);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live(
  "automation384: a bound legacy birth owner and modern run contributor both survive local offline execution",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-bound-modern", "Modern", { peerAuthority: 1 }),
          "disk",
        );
        const c = yield* makeNode(
          descriptorOf("automation384-bound-legacy", "Legacy", { peerAuthority: 1 }),
          "disk",
        );
        const started: Adapter.ProviderAdapterV2TurnInput[] = [];
        const opened: Adapter.ProviderAdapterV2OpenSessionInput[] = [];
        const replies: Effect.Effect<void>[] = [];
        let steers = 0;
        const root = yield* automationWorkspace;
        const b = yield* makeNode(
          descriptorOf("automation384-bound-destination", "Bound", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: root,
            providerAdapter: automationAdapter(
              started,
              opened,
              (turn, events) => {
                const reply = automationReply(turn, events, "Bound native answer");
                if (started.length <= 2) {
                  replies.push(reply);
                  return Effect.void;
                }
                return reply;
              },
              () => {
                steers++;
              },
            ),
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        const parent = ThreadId.make("automation384-bound-parent");
        const legacyParent = ThreadId.make("automation384-bound-legacy-parent");
        yield* seedParent(a, parent);
        yield* seedParent(c, legacyParent);
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(c.links, b, "full-access");
        yield* a.forwarding.call(
          caller(a, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        yield* c.forwarding.call(
          caller(c, legacyParent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const modern = (yield* b.authority.grants).find(
          (grant) => grant.environmentId === a.environmentId,
        )!;
        const legacy = (yield* b.authority.grants).find(
          (grant) => grant.environmentId === c.environmentId,
        )!;
        yield* b.authority.setGrant({ ...modern, resourceScope: "environment-resources" });
        const target = ThreadId.make("automation384-bound-target");
        yield* b.threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make("automation384-bound-create"),
          threadId: target,
          projectId: b.project.id,
          title: "Imported bound work",
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "agent",
          creationSource: "mcp",
          linkOrigin: { sessionId: legacy.sessionId, label: "Legacy" },
        });
        const sent = yield* nativeCall(a, parent, "t3_thread_send", {
          environmentId: b.environmentId,
          threadId: target,
          message: "Modern contribution",
          clientRequestId: "automation384-bound-send",
        });
        expect(sent.isError, json(sent)).not.toBe(true);
        yield* Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
        expect(started).toHaveLength(1);
        const accepted = yield* b.scheduled.upsert({
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Bound accepted work",
          prompt: "Bound offline continuation",
          enabled: true,
          projectId: b.project.id,
          threadId: target,
          workspaceStrategy: { type: "root" },
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          schedule: { type: "interval", everyMs: 60_000 },
        });
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const state = (yield* sql<{
          certificate_json: string;
        }>`SELECT certificate_json FROM fork_automation_certificates WHERE id=(SELECT certificate_id FROM fork_automation_bindings WHERE resource_id=${accepted.task.id})`)[0]!;
        const certificate = yield* decodeAutomationCertificate(state.certificate_json);
        expect(certificate.graph.legacy.some((owner) => owner.sessionId === legacy.sessionId)).toBe(
          true,
        );
        expect(
          certificate.graph.records.some(
            (owner) => "envelope" in owner.record && owner.record.sessionId === modern.sessionId,
          ),
        ).toBe(true);
        const initialReply = replies[0];
        if (initialReply === undefined)
          return yield* Effect.die("Missing isolated external provider response");
        yield* initialReply;
        yield* finishAutomationRun(b, target);
        const validationAttempts = yield* traceAutomationValidation(b);
        yield* a.stopConnections;
        yield* c.stopConnections;
        yield* b.scheduled.runNow({ id: accepted.task.id });
        const next = yield* b.threads.getThreadShell(target);
        if (next?.activeRunId === null || next?.activeRunId === undefined)
          return yield* Effect.die("Missing accepted bound run");
        yield* Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
        expect(started).toHaveLength(2);
        expect(yield* validationAttempts).toHaveLength(0);
        const liveLegacy = yield* c.reconnect();
        const incoming = yield* Context.get(
          liveLegacy.services,
          PeerForwarding.PeerForwarding,
        ).call(caller(c, legacyParent), OrchestratorToolkit.tools.t3_thread_send, b.environmentId, {
          threadId: target,
          mode: "steer",
          message: "A new unrelated live contributor",
          clientRequestId: "automation384-unrelated-input",
        });
        expect(incoming.threadId).toBe(target);
        yield* c.threads.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("automation384-unrelated-narrow"),
          threadId: legacyParent,
          runtimeMode: "auto",
        });
        expect(
          (yield* Effect.result(
            b.authority.automationExecution(certificate.id, "original-record-still-valid"),
          ))._tag,
        ).toBe("Success");
        expect((yield* b.authority.checkThread(target))?.ceiling.runtimeMode).toBe("auto");
        const narrowedCredential = yield* b.registry.issue({
          threadId: target,
          providerInstanceId: instanceId,
        });
        const token = narrowedCredential.config.authorizationHeader.slice("Bearer ".length);
        expect((yield* b.registry.resolve(token))?.authority?.ceiling.runtimeMode).toBe("auto");
        yield* Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
        expect(started).toHaveLength(2);
        expect(steers).toBe(0);
        yield* liveLegacy.stop;
        yield* c.links.unlink(b.environmentId);
        expect((yield* c.authority.pendingAutomationDisables).length).toBe(1);
        const recoveredLegacy = yield* c.reconnect();
        if (recoveredLegacy.peers.drainAutomationDisables === undefined)
          return yield* Effect.die("Missing legacy disable recovery owner");
        yield* recoveredLegacy.peers.drainAutomationDisables;
        expect(yield* c.authority.pendingAutomationDisables).toEqual([]);
        expect(
          (yield* Effect.result(
            b.authority.automationExecution(certificate.id, "disabled-bound-run"),
          ))._tag,
        ).toBe("Failure");
        yield* Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
        expect(started).toHaveLength(2);
        expect(
          yield* sql`SELECT 1 FROM peer_control_frames WHERE answer_json IS NULL AND json_extract(frame_json,'$.body.type') IN ('validate','capture-automation','capture-legacy-automation')`,
        ).toHaveLength(0);
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live(
  "automation384: importing an unbound legacy schedule requires its live creator on every accepted edit",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const source = yield* makeNode(
          descriptorOf("automation384-legacy-source", "Legacy source", { peerAuthority: 1 }),
          "disk",
        );
        const b = yield* makeNode(
          descriptorOf("automation384-legacy-destination", "Legacy destination", {
            peerAuthority: 1,
          }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        yield* linkTo(source.links, b, "full-access");
        const parent = ThreadId.make("automation384-legacy-parent");
        yield* seedParent(source, parent);
        yield* source.forwarding.call(
          caller(source, parent),
          ProjectToolkit.tools.t3_project_list,
          b.environmentId,
          {},
        );
        const grant = (yield* b.authority.grants)[0]!;
        const created = yield* b.scheduled.upsert({
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          workspaceStrategy: { type: "root" },
          modelSelection: selection,
          projectId: b.project.id,
          title: "Historical imported schedule",
          enabled: true,
          prompt: "Isolated legacy work",
          schedule: { type: "interval", everyMs: 60_000 },
          threadId: null,
          runtimeMode: "full-access",
          interactionMode: "default",
        });
        const sql = Context.get(b.database, SqlClient.SqlClient);
        // Reproduce the historical row format, which has no acceptance certificate or native thread.
        yield* sql`UPDATE scheduled_tasks SET schedule_json=${json(created.task.schedule)},link_origin_json=${json({ sessionId: grant.sessionId, label: "Legacy source" })} WHERE task_id=${created.task.id}`;
        yield* sql`DELETE FROM fork_automation_bindings WHERE kind='schedule' AND resource_id=${created.task.id}`;
        const imported = (yield* b.scheduled.list()).tasks.find(
          (task) => task.id === created.task.id,
        )!;
        const live = yield* b.scheduled.upsert({ ...imported, title: "Explicit live import" });
        const sourceSql = Context.get(source.database, SqlClient.SqlClient);
        expect(
          yield* sourceSql`SELECT 1 FROM fork_automation_obligations WHERE json_extract(dependency_json,'$.resourceId')=${created.task.id}`,
        ).not.toHaveLength(0);
        yield* b.auth.revokeSession(grant.sessionId);
        const before = yield* sql`SELECT * FROM scheduled_tasks WHERE task_id=${created.task.id}`;
        expect(
          (yield* Effect.result(
            b.scheduled.upsert({ ...live.task, title: "Revoked import must fail" }),
          ))._tag,
        ).toBe("Failure");
        expect(yield* sql`SELECT * FROM scheduled_tasks WHERE task_id=${created.task.id}`).toEqual(
          before,
        );
      }),
    ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("moves a disabled schedule through both MCP update tools", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const node = yield* makeNode(
        descriptorOf("scheduler-move", "Scheduler move", { peerAuthority: 1 }),
        "disk",
        { productionKernel: true, attachmentRequests: true, nativeOwners: true },
      );
      const parent = ThreadId.make("scheduler-move-parent");
      yield* seedParent(node, parent);
      const sql = Context.get(node.database, SqlClient.SqlClient);
      const destination = ProjectId.make("project:destination");
      const workspace = yield* FileSystem.FileSystem.use((fs) => fs.makeTempDirectoryScoped());
      yield* sql`
        INSERT INTO projection_projects
          (project_id, title, workspace_root, scripts_json, created_at, updated_at)
        VALUES (${destination}, 'Destination', ${workspace}, '[]',
          '2026-10-16T00:00:00Z', '2026-10-16T00:00:00Z')
      `;
      const purposeIntent = { version: 1, intent: { type: "unscoped" } } as const;
      const schedule = { type: "interval", everyMs: 60_000 } as const;
      const created = yield* nativeCall(node, parent, "schedule_task", {
        prompt: "Disposable scheduler probe",
        purposeIntent,
        schedule,
        enabled: false,
        bindToCurrentThread: false,
        clientRequestId: "create-move-probe",
      });
      expect(created.isError, json(created)).not.toBe(true);
      const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(created.structuredContent);
      const getTask = (projectId: ProjectId) =>
        nativeCall(node, parent, "list_scheduled_tasks", { projectId, scheduledTaskId }).pipe(
          Effect.flatMap((reply) => decodeScheduledTaskList(reply.structuredContent)),
          Effect.map(({ tasks }) => tasks[0]),
        );
      yield* Effect.gen(function* () {
        const probe = (yield* node.scheduled.list()).tasks.find(
          (task) => task.id === scheduledTaskId,
        )!;
        yield* node.scheduled.upsert({
          ...probe,
          workspaceStrategy: { type: "root", branch: "source-only" },
          requireExisting: true,
        });
        const original = yield* getTask(node.project.id);
        expect(original).toMatchObject({
          scheduledTaskId,
          purposeIntent,
          schedule,
          enabled: false,
        });

        const moved = yield* nativeCall(node, parent, "schedule_task", {
          scheduledTaskId,
          projectId: destination,
          clientRequestId: "move-probe-to-destination",
        });
        expect(moved.isError, json(moved)).not.toBe(true);
        expect(moved.structuredContent).toMatchObject({ applied: true, scheduledTaskId });
        expect(yield* getTask(destination)).toEqual({ ...original, projectId: destination });
        expect(yield* getTask(node.project.id)).toBeUndefined();
        expect(
          (yield* node.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)
            ?.workspaceStrategy,
        ).toEqual({ type: "root" });

        const restored = yield* nativeCall(node, parent, "update_scheduled_task", {
          scheduledTaskId,
          projectId: node.project.id,
          clientRequestId: "move-probe-back",
        });
        expect(restored.isError, json(restored)).not.toBe(true);
        expect(restored.structuredContent).toMatchObject({ applied: true, scheduledTaskId });

        for (const [fields, error] of [
          [
            { projectId: "project:missing", title: "Must not save" },
            "Project project:missing was not found.",
          ],
          [{ checkReason: "No check edit", title: "Must not save" }, "checkReason"],
          [
            {
              schedule: {
                type: "fixed_time",
                timeOfDay: "09:00",
                chosen: [{ requested: "09:00", offsetMinutes: 5 }],
              },
            },
            "Omit chosen",
          ],
        ] as const) {
          const rejected = yield* nativeCall(node, parent, "schedule_task", {
            scheduledTaskId,
            ...fields,
            clientRequestId: `reject-probe-${error}`,
          });
          expect(rejected.isError, json(rejected)).toBe(true);
          expect(json(rejected)).toContain(error);
          expect(yield* getTask(node.project.id)).toEqual(original);
        }

        const wrongVariant = { ...schedule, weekdays: [1] };
        for (const [tool, invalidSchedule] of [
          ["schedule_task", wrongVariant],
          ["update_scheduled_task", json(wrongVariant)],
        ] as const) {
          const rejected = yield* nativeInvalidParams(node, parent, tool, {
            scheduledTaskId,
            schedule: invalidSchedule,
            clientRequestId: `reject-interval-weekdays-${tool}`,
          });
          expect(json(rejected)).toContain("weekdays");
          expect(yield* getTask(node.project.id)).toEqual(original);
        }

        for (const tool of ["schedule_task", "update_scheduled_task"] as const) {
          const rejected = yield* nativeInvalidParams(node, parent, tool, {
            scheduledTaskId,
            projectId: destination,
            bare: { additions: [{ type: "mcp", server: "t3-code", path: "/expected" }] },
            clientRequestId: `reject-bare-mcp-path-${tool}`,
          });
          expect(json(rejected)).toContain("path");
          expect(yield* getTask(node.project.id)).toEqual(original);
          expect(yield* getTask(destination)).toBeUndefined();
        }

        const bound = yield* nativeCall(node, parent, "update_scheduled_task", {
          scheduledTaskId,
          bindToCurrentThread: true,
          clientRequestId: "bind-move-probe",
        });
        expect(bound.isError, json(bound)).not.toBe(true);
        const boundTask = yield* getTask(node.project.id);
        expect(boundTask?.boundThreadId).toBe(parent);
        const rejected = yield* nativeCall(node, parent, "update_scheduled_task", {
          scheduledTaskId,
          projectId: destination,
          clientRequestId: "refuse-bound-probe",
        });
        expect(rejected.isError, json(rejected)).toBe(true);
        expect(json(rejected)).toContain("Unbind the scheduled task before moving it");
        expect(yield* getTask(node.project.id)).toEqual(boundTask);
      }).pipe(
        Effect.ensuring(
          nativeCall(node, parent, "delete_scheduled_task", {
            scheduledTaskId,
            clientRequestId: "delete-move-probe",
          }).pipe(
            Effect.tap((reply) =>
              Effect.sync(() => expect(reply.isError, json(reply)).not.toBe(true)),
            ),
            Effect.orDie,
          ),
        ),
      );
      expect(yield* getTask(node.project.id)).toBeUndefined();
      expect(yield* getTask(destination)).toBeUndefined();
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("preserves active checked authority and resumes after an explicit pause", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const source = yield* makeNode(
        descriptorOf("scheduler-held-source", "Scheduler held source", { peerAuthority: 1 }),
        "disk",
        { productionKernel: true, attachmentRequests: true },
      );
      const node = yield* makeNode(
        descriptorOf("scheduler-held-edit", "Scheduler held edit", { peerAuthority: 1 }),
        "disk",
        {
          productionKernel: true,
          attachmentRequests: true,
          nativeOwners: true,
          manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
        },
      );
      const parent = ThreadId.make("scheduler-held-edit-parent");
      yield* linkTo(source.links, node, "full-access");
      yield* seedParent(source, parent);
      const environmentId = node.environmentId;
      const created = yield* nativeCall(source, parent, "schedule_task", {
        environmentId,
        projectId: node.project.id,
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        title: "Paused authority probe",
        prompt: "Disposable",
        schedule: { type: "interval", everyMs: 60_000 },
        enabled: false,
        bindToCurrentThread: false,
        checkCommand: "false",
        checkReason: "Check the disposable run",
        clientRequestId: "create-held-edit-probe",
      });
      expect(created.isError, json(created)).not.toBe(true);
      const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(created.structuredContent);
      yield* Effect.gen(function* () {
        const sql = Context.get(node.database, SqlClient.SqlClient);
        const read = CheckStore.readCheckState(scheduledTaskId).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
        );
        const certificate = AutomationAuthority.currentAutomationCertificate(
          "schedule",
          scheduledTaskId,
        ).pipe(Effect.provideService(SqlClient.SqlClient, sql));
        const invalidProject = yield* nativeCall(source, parent, "update_scheduled_task", {
          environmentId,
          scheduledTaskId,
          projectId: source.project.id,
          clientRequestId: "reject-foreign-project-held-edit",
        });
        expect(invalidProject.isError, json(invalidProject)).toBe(true);
        expect(json(invalidProject)).toContain(`Project ${source.project.id} was not found.`);
        expect((yield* node.scheduled.list()).tasks[0]?.projectId).toBe(node.project.id);

        const destination = ProjectId.make("scheduler-held-destination");
        const workspace = yield* FileSystem.FileSystem.use((fs) => fs.makeTempDirectoryScoped());
        yield* sql`
            INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
            VALUES (${destination}, 'Destination', ${workspace}, '[]', '2026-10-16T00:00:00Z', '2026-10-16T00:00:00Z')
          `;
        const resumeRead = yield* Deferred.make<void>();
        const releaseResume = yield* Deferred.make<void>();
        const staleResume = yield* node.scheduled
          .setEnabled({ id: scheduledTaskId, enabled: true })
          .pipe(
            Effect.provideService(CurrentTransformer, (statement, _sql, _fiber, span) =>
              Option.isSome(span.parent) &&
              span.parent.value._tag === "Span" &&
              span.parent.value.name === "DestinationAutomationAuthority.current"
                ? Deferred.succeed(resumeRead, undefined).pipe(
                    Effect.andThen(Deferred.await(releaseResume)),
                    Effect.as(statement),
                  )
                : Effect.succeed(statement),
            ),
            Effect.result,
            Effect.forkScoped,
          );
        yield* Deferred.await(resumeRead);
        const moved = yield* nativeCall(source, parent, "update_scheduled_task", {
          environmentId,
          scheduledTaskId,
          projectId: destination,
          clientRequestId: "move-before-stale-resume",
        });
        expect(moved.isError, json(moved)).not.toBe(true);
        yield* Deferred.succeed(releaseResume, undefined);
        const stale = yield* Fiber.join(staleResume);
        expect(stale._tag).toBe("Failure");
        expect((yield* node.scheduled.list()).tasks[0]).toMatchObject({
          projectId: destination,
          enabled: false,
        });
        const toggle = (enabled: boolean, key: string) =>
          nativeCall(source, parent, "update_scheduled_task", {
            environmentId,
            scheduledTaskId,
            enabled,
            clientRequestId: key,
          });
        const enabled = yield* toggle(true, "enable-held-probe-for-run");
        expect(enabled.isError, json(enabled)).not.toBe(true);
        const state = (yield* read)!;
        const authority = (yield* certificate)!;
        const slot = "2026-10-16T00:00:00Z";
        const active = yield* CheckStore.writeCheckState(state, {
          ...state,
          runs: [
            {
              id: "paused-test-admitted-run",
              slot,
              checkVersion: 1,
              threadId: null,
              checkCwd: null,
              stage: "running",
              attempt: 0,
              retryAt: null,
              hasWork: false,
              sends: [],
              error: null,
              check: null,
              automationCertificateId: authority.id,
            },
          ],
        }).pipe(Effect.provideService(SqlClient.SqlClient, sql));
        const rejected = yield* nativeCall(source, parent, "update_scheduled_task", {
          environmentId,
          scheduledTaskId,
          title: "Must not replace the active certificate",
          clientRequestId: "reject-held-edit-probe",
        });
        expect(rejected.isError, json(rejected)).toBe(true);
        expect(json(rejected)).toContain("Let the unfinished scheduled run finish before editing");
        expect((yield* certificate)?.id).toBe(authority.id);
        expect(yield* read).toEqual(active);
        const paused = yield* toggle(false, "pause-held-probe");
        expect(paused.isError, json(paused)).not.toBe(true);
        const resumed = yield* toggle(true, "resume-held-probe-with-new-authority");
        expect(resumed.isError, json(resumed)).not.toBe(true);
        expect((yield* certificate)?.id).not.toBe(authority.id);
        expect((yield* node.scheduled.list()).tasks[0]).toMatchObject({
          projectId: destination,
          enabled: true,
          lastRunStatus: "failed",
        });
        expect((yield* read)?.runs).toEqual([
          {
            ...active.runs[0],
            stage: "done",
            retiredAuthority: true,
            error: "The run stopped when its automation authority was retired.",
          },
        ]);
      }).pipe(
        Effect.ensuring(
          nativeCall(source, parent, "delete_scheduled_task", {
            environmentId,
            scheduledTaskId,
            clientRequestId: "delete-held-edit-probe",
          }).pipe(
            Effect.tap((reply) =>
              Effect.sync(() => expect(reply.isError, json(reply)).not.toBe(true)),
            ),
            Effect.orDie,
          ),
        ),
      );
    }),
  ).pipe(Effect.provide(Layer.merge(NodeServices.layer, layerFixtureHostServices))),
);

it.live("scheduler-replay382: replayed creation preserves later independent schedule edits", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const node = yield* makeNode(
        descriptorOf("scheduler-replay382", "Scheduler", { peerAuthority: 1 }),
        "disk",
        { productionKernel: true, attachmentRequests: true },
      );
      const parent = ThreadId.make("scheduler-replay382-parent");
      yield* seedParent(node, parent);
      const input = {
        purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
        prompt: "Original isolated schedule intent",
        title: "Original title",
        schedule: { type: "interval", everyMs: 60_000 },
        clientRequestId: "scheduler-replay382-create",
      };
      const first = yield* nativeCall(node, parent, "schedule_task", input);
      expect(first.isError, json(first)).not.toBe(true);
      const result = yield* decodeScheduledTaskId(first.structuredContent);
      const later = yield* nativeCall(node, parent, "update_scheduled_task", {
        purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
        scheduledTaskId: result.scheduledTaskId,
        title: "Later independent title",
        clientRequestId: "scheduler-replay382-later-edit",
      });
      expect(later.isError, json(later)).not.toBe(true);
      const replay = yield* nativeCall(node, parent, "schedule_task", input);
      expect(replay.isError, json(replay)).not.toBe(true);
      expect(
        (yield* node.scheduled.list()).tasks.find((task) => task.id === result.scheduledTaskId)
          ?.title,
      ).toBe("Later independent title");
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
      ),
    ),
  ),
);

it.live(
  "scheduler-replay382: native acceptance survives edits, reconstruction and schedule incarnation replacement",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const node = yield* makeNode(
          descriptorOf("scheduler-history382", "Scheduler history", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const parent = ThreadId.make("scheduler-history382-parent");
        yield* seedParent(node, parent);
        const firstPrivate = "ISOLATED_SCHEDULE_PROMPT_382_ALPHA_NEVER_IN_RECEIPTS";
        const changedPrivate = "ISOLATED_SCHEDULE_PROMPT_382_BETA_CHANGED_INPUT";
        const create = {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          prompt: firstPrivate,
          title: "Original",
          schedule: { type: "interval", everyMs: 60_000 },
          checkCommand: "test -f isolated-original",
          checkReason: "Original isolated proof",
          bindToCurrentThread: false,
          clientRequestId: "history382-create",
        };
        const initialRivals = yield* Effect.all(
          [
            nativeCall(node, parent, "schedule_task", create),
            nativeCall(node, parent, "schedule_task", create),
          ],
          { concurrency: "unbounded" },
        );
        const first = initialRivals[0]!;
        expect(initialRivals[1]?.structuredContent).toEqual(first.structuredContent);
        expect(first.isError, json(first)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(first.structuredContent);
        expect(Object.keys(receipt).sort()).toEqual([
          "applied",
          "operationId",
          "requestId",
          "scheduledTaskId",
          "stage",
          "type",
        ]);
        const id = receipt.scheduledTaskId;
        const edit1 = {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          scheduledTaskId: id,
          title: "First edit",
          prompt: "Independent prompt",
          checkCommand: "test -f isolated-first",
          checkReason: "First edit",
          clientRequestId: "history382-edit1",
        };
        const edit2 = {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          scheduledTaskId: id,
          title: "Second edit",
          checkCommand: "test -f isolated-second",
          checkReason: "Second edit",
          clientRequestId: "history382-edit2",
        };
        const firstEdit = yield* nativeCall(node, parent, "update_scheduled_task", edit1);
        expect(firstEdit.isError, json(firstEdit)).not.toBe(true);
        expect((yield* nativeCall(node, parent, "update_scheduled_task", edit2)).isError).not.toBe(
          true,
        );
        expect(
          (yield* nativeCall(node, parent, "schedule_task", create)).structuredContent,
        ).toEqual(receipt);
        expect((yield* nativeCall(node, parent, "update_scheduled_task", edit1)).isError).not.toBe(
          true,
        );
        let current = (yield* node.scheduled.list()).tasks.find((task) => task.id === id)!;
        expect(current.title).toBe("Second edit");
        expect(current.prompt).toBe("Independent prompt");
        expect(current.outcomeCheck?.command).toBe("test -f isolated-second");
        const changed = yield* nativeCall(node, parent, "schedule_task", {
          ...create,
          prompt: changedPrivate,
        });
        expect(changed.isError).toBe(true);
        const sql = Context.get(node.database, SqlClient.SqlClient);
        const before = yield* sql`SELECT * FROM scheduled_mutation_receipts ORDER BY request_id`;
        expect(before).toHaveLength(3);
        for (const rows of [before, yield* sql`SELECT * FROM mcp_request_receipts`]) {
          expect(json(rows)).not.toContain(firstPrivate);
          expect(json(rows)).not.toContain(changedPrivate);
          expect(json(rows)).not.toContain("isolated-second");
        }
        const reopened = yield* node.reopenDatabase;
        const original = (yield* sql<{
          request_id: string;
          generation: string;
          input_digest: string;
        }>`SELECT * FROM scheduled_mutation_receipts WHERE request_id=${receipt.operationId}`)[0]!;
        const recovered = yield* ScheduleMutation.confirmed({
          id: original.request_id,
          generation: original.generation,
          inputDigest: original.input_digest,
          clientRequestId: create.clientRequestId,
        }).pipe(Effect.provide(Layer.succeedContext(reopened)));
        expect(Option.getOrThrow(recovered)).toEqual(receipt);
        const active = { ...node, ...(yield* node.restartSchedulerTransport) };
        const transportRecovered = yield* nativeCall(active, parent, "schedule_task", create);
        expect(transportRecovered.isError, json(transportRecovered)).not.toBe(true);
        expect(transportRecovered.structuredContent).toEqual(receipt);
        expect((yield* active.scheduled.list()).tasks.find((task) => task.id === id)?.title).toBe(
          "Second edit",
        );
        const concurrent = yield* Effect.all(
          [
            nativeCall(active, parent, "schedule_task", create),
            nativeCall(active, parent, "schedule_task", create),
          ],
          { concurrency: "unbounded" },
        );
        expect(concurrent.map((result) => result.structuredContent)).toEqual([receipt, receipt]);
        expect(yield* sql`SELECT * FROM scheduled_mutation_receipts ORDER BY request_id`).toEqual(
          before,
        );
        const rivalEdits = yield* Effect.all(
          [
            nativeCall(active, parent, "update_scheduled_task", {
              purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
              scheduledTaskId: id,
              title: "Rival A",
              clientRequestId: "history382-rival-a",
            }),
            nativeCall(active, parent, "update_scheduled_task", {
              purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
              scheduledTaskId: id,
              prompt: "ISOLATED_RIVAL_PRIVATE_PROMPT_382",
              clientRequestId: "history382-rival-b",
            }),
          ],
          { concurrency: "unbounded" },
        );
        expect(rivalEdits.every((result) => result.isError !== true)).toBe(true);
        const rivalTask = (yield* active.scheduled.list()).tasks.find((task) => task.id === id);
        expect(rivalTask?.title).toBe("Rival A");
        expect(rivalTask?.prompt).toBe("ISOLATED_RIVAL_PRIVATE_PROMPT_382");
        expect(yield* sql`SELECT * FROM scheduled_mutation_receipts`).toHaveLength(5);
        const failure = yield* nativeCall(active, parent, "update_scheduled_task", {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          scheduledTaskId: id,
          schedule: { type: "once", at: "2000-01-01T00:00:00.000Z" },
          clientRequestId: "history382-before-commit",
        });
        expect(failure.isError).toBe(true);
        expect(yield* sql`SELECT * FROM scheduled_mutation_receipts`).toHaveLength(5);
        const remove = { scheduledTaskId: id, clientRequestId: "history382-delete" };
        const deleted = yield* nativeCall(active, parent, "delete_scheduled_task", remove);
        expect(deleted.isError, json(deleted)).not.toBe(true);
        expect(
          (yield* nativeCall(active, parent, "schedule_task", create)).structuredContent,
        ).toEqual(receipt);
        expect(
          (yield* nativeCall(active, parent, "update_scheduled_task", edit1)).structuredContent,
        ).toEqual(firstEdit.structuredContent);
        expect(
          (yield* nativeCall(active, parent, "delete_scheduled_task", remove)).structuredContent,
        ).toEqual(deleted.structuredContent);
        // Deliberate unkeyed local replacement keeps the visible id but gets a new native incarnation.
        yield* active.scheduled.upsert({
          ...current,
          title: "Replacement incarnation",
          prompt: "Replacement private prompt",
          requireExisting: false,
        });
        const replacement = (yield* active.scheduled.list()).tasks.find((task) => task.id === id)!;
        for (const [tool, input] of [
          ["schedule_task", create],
          ["update_scheduled_task", edit1],
          ["delete_scheduled_task", remove],
        ] as const) {
          const historical = yield* nativeCall(active, parent, tool, input);
          expect(historical.isError, json(historical)).not.toBe(true);
        }
        current = (yield* active.scheduled.list()).tasks.find((task) => task.id === id)!;
        expect(current).toEqual(replacement);
        const nativeRows = yield* sql<{
          incarnation: string;
        }>`SELECT incarnation FROM scheduled_task_request_incarnations WHERE task_id=${id}`;
        const acceptedRows = yield* sql<{
          incarnation: string;
        }>`SELECT incarnation FROM scheduled_mutation_receipts WHERE request_id=${receipt.operationId}`;
        expect(nativeRows[0]?.incarnation).not.toBe(acceptedRows[0]?.incarnation);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live(
  "scheduler-secret382: committed native replay consumes once, while consume-to-commit uncertainty never consumes again",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("scheduler-secret-a382", "A", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf("scheduler-secret-b382", "B", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("scheduler-secret382-parent");
        yield* seedParent(a, parent);
        const store = Context.get(b.services, Secrets.ServerSecretStore);
        const seed = (hex: string) =>
          Clock.currentTimeMillis.pipe(
            Effect.flatMap((savedAt) =>
              store.set(
                `secret-request-${hex}`,
                new TextEncoder().encode(
                  json({ projectId: b.project.id, value: `ISOLATED_SECRET_382_${hex}`, savedAt }),
                ),
              ),
            ),
          );
        const firstHex = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        yield* seed(firstHex);
        const input = {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          environmentId: b.environmentId,
          projectId: b.project.id,
          title: "Webhook",
          prompt: "ISOLATED_WEBHOOK_PROMPT_382",
          schedule: {
            type: "webhook",
            signature: {
              header: "x-fixture-signature",
              encoding: "hex",
              prefix: "sha256=",
              secretRef: SecretRef.make(`secret-ref:${firstHex}`),
            },
          },
          clientRequestId: "secret382-committed",
        };
        yield* Ref.set(a.dropCommittedToolReply, "schedule_task");
        const lost = yield* nativeCall(a, parent, "schedule_task", input);
        expect(lost.isError, json(lost)).toBe(true);
        expect(yield* Ref.get(b.secretConsumes)).toBe(1);
        expect(Option.isNone(yield* store.get(`secret-request-${firstHex}`))).toBe(true);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const rows = yield* sql<{
          result_json: string;
        }>`SELECT result_json FROM scheduled_mutation_receipts WHERE stage='confirmed'`;
        expect(rows).toHaveLength(1);
        const receipt = yield* decodeMcpScheduledMutationReceipt(rows[0]!.result_json);
        const beforeRoute = Option.getOrThrow(yield* a.links.get(b.environmentId));
        const resumed = { ...b, ...(yield* b.restartSchedulerTransport) };
        // Only isolated transport location changes. Existing session, grant and
        // generation stay untouched; the real resolver probes the new server.
        yield* Context.get(
          a.database,
          SqlClient.SqlClient,
        )`UPDATE peer_environment_links SET urls_json=${json([resumed.url])} WHERE environment_id=${b.environmentId}`;
        expect(Option.getOrThrow(yield* a.links.get(b.environmentId)).launchIdentity).toBe(
          beforeRoute.launchIdentity,
        );
        const replay = yield* nativeCall(a, parent, "schedule_task", input);
        expect(replay.isError, json(replay)).not.toBe(true);
        expect(replay.structuredContent).toEqual(receipt);
        expect(yield* Ref.get(b.secretConsumes)).toBe(1);
        const listed = yield* nativeCall(a, parent, "list_scheduled_tasks", {
          environmentId: b.environmentId,
          projectId: b.project.id,
        });
        const projection = yield* decodeScheduledTaskList(listed.structuredContent);
        expect(projection.tasks[0]?.schedule.type).toBe("webhook");
        // Lists never carry webhook URLs; the listed task is the replayed one.
        expect(projection.tasks[0]?.scheduledTaskId).toBe(receipt.scheduledTaskId);
        expect(projection.tasks[0]?.webhookUrl).toBeUndefined();
        const secondHex = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        yield* seed(secondHex);
        yield* Ref.set(b.loseSecretConfirmation, true);
        const uncertain = {
          ...input,
          clientRequestId: "secret382-uncertain",
          schedule: {
            ...input.schedule,
            signature: {
              ...input.schedule.signature,
              secretRef: SecretRef.make(`secret-ref:${secondHex}`),
            },
          },
        };
        const failed = yield* nativeCall(a, parent, "schedule_task", uncertain);
        expect(failed.isError, json(failed)).toBe(true);
        expect(json(failed)).toContain("outcome_unknown");
        expect(yield* Ref.get(b.secretConsumes)).toBe(2);
        expect(Option.isNone(yield* store.get(`secret-request-${secondHex}`))).toBe(true);
        const reconstructed = { ...b, ...(yield* b.restartSchedulerTransport) };
        yield* Context.get(
          a.database,
          SqlClient.SqlClient,
        )`UPDATE peer_environment_links SET urls_json=${json([reconstructed.url])} WHERE environment_id=${b.environmentId}`;
        const native = reconstructed.scheduled;
        expect((yield* native.list()).tasks).toHaveLength(1);
        const again = yield* nativeCall(a, parent, "schedule_task", uncertain);
        expect(json(again)).toContain("outcome_unknown");
        expect(yield* Ref.get(b.secretConsumes)).toBe(2);
        for (const records of [
          yield* sql`SELECT * FROM scheduled_mutation_receipts`,
          yield* sql`SELECT * FROM mcp_request_receipts`,
        ]) {
          expect(json(records)).not.toContain("ISOLATED_SECRET_382_");
          expect(json(records)).not.toContain(input.prompt);
          expect(json(records)).not.toContain("https://hooks.");
        }
        yield* a.links.unlink(b.environmentId);
        yield* linkTo(a.links, b, "full-access");
        const replaced = yield* nativeCall(a, parent, "schedule_task", input);
        expect(replaced.isError).toBe(true);
        expect(yield* Ref.get(b.secretConsumes)).toBe(2);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live(
  "links382: registered SQL and native command link receipts cannot undo later independent links",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const node = yield* makeNode(
          descriptorOf("links382", "Links", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true, nativeOwners: true },
        );
        const parent = ThreadId.make("links382-parent");
        yield* seedParent(node, parent);
        const caps = new Set<
          McpThreadInvocationScope["capabilities"] extends ReadonlySet<infer A> ? A : never
        >(["orchestration", "pull-requests"]);
        const call = (tool: string, args: Record<string, unknown>) =>
          nativeCall(node, parent, tool, args, caps);
        for (const [link, unlink, list, url] of [
          [
            "link_issue",
            "unlink_issue",
            "list_thread_issues",
            "https://github.com/fixture/repo/issues/382",
          ],
          [
            "link_pull_request",
            "unlink_pull_request",
            "list_thread_pull_requests",
            "https://github.com/fixture/repo/pull/382",
          ],
        ]) {
          const initial = { url, clientRequestId: `${link}-original` };
          const first = yield* call(link!, initial);
          expect(first.isError, json(first)).not.toBe(true);
          const removed = yield* call(unlink!, { url, clientRequestId: `${unlink}-first` });
          expect(removed.isError, json(removed)).not.toBe(true);
          expect((yield* call(link!, initial)).structuredContent).toEqual(first.structuredContent);
          const absent = yield* call(list!, {});
          expect(json(absent.structuredContent)).not.toContain('"number":382');
          const later = yield* call(link!, { url, clientRequestId: `${link}-later` });
          expect(later.isError, json(later)).not.toBe(true);
          expect(
            (yield* call(unlink!, { url, clientRequestId: `${unlink}-first` })).structuredContent,
          ).toEqual(removed.structuredContent);
          const present = yield* call(list!, {});
          expect(json(present.structuredContent)).toContain('"number":382');
          const noOpLink = { url, clientRequestId: `${link}-original-no-op` };
          const noOp = yield* call(link!, noOpLink);
          expect(noOp.isError, json(noOp)).not.toBe(true);
          expect(
            (yield* call(unlink!, { url, clientRequestId: `${unlink}-independent` })).isError,
          ).not.toBe(true);
          expect((yield* call(link!, noOpLink)).structuredContent).toEqual(noOp.structuredContent);
          expect(json((yield* call(list!, {})).structuredContent)).not.toContain('"number":382');
          const noOpUnlink = { url, clientRequestId: `${unlink}-original-no-op` };
          const noOpRemoved = yield* call(unlink!, noOpUnlink);
          expect(noOpRemoved.isError, json(noOpRemoved)).not.toBe(true);
          expect(
            (yield* call(link!, { url, clientRequestId: `${link}-after-no-op` })).isError,
          ).not.toBe(true);
          expect((yield* call(unlink!, noOpUnlink)).structuredContent).toEqual(
            noOpRemoved.structuredContent,
          );
          expect(json((yield* call(list!, {})).structuredContent)).toContain('"number":382');
        }
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live(
  "worktree382: native worktree acceptance preserves files and bounds unresolved follow-up effects",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "worktree382-native-" });
        const git = (args: ReadonlyArray<string>) =>
          ProcessRunner.ProcessRunner.pipe(
            Effect.flatMap((runner) => runner.run({ command: "git", args: ["-C", root, ...args] })),
            Effect.provide(ProcessRunner.layer),
          );
        expect((yield* git(["init", "--quiet", "--initial-branch=main"])).code).toBe(0);
        yield* fs.writeFileString(`${root}/README.md`, "Isolated repository");
        expect((yield* git(["add", "README.md"])).code).toBe(0);
        expect(
          (yield* git([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "Fixture baseline",
          ])).code,
        ).toBe(0);
        const node = yield* makeNode(
          descriptorOf("worktree382", "Worktree", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            nativeOwners: true,
            ownerWorkspace: root,
          },
        );
        const parent = ThreadId.make("worktree382-parent");
        yield* seedParent(node, parent);
        const capabilities = new Set(["orchestration", "worktree"] as const);
        const input = {
          branch: "worktree382-accepted",
          baseRef: "main",
          startFromOrigin: false,
          runSetupScript: false,
          clientRequestId: "worktree382-once",
        };
        const first = yield* nativeCall(node, parent, "t3_worktree_handoff", input, capabilities);
        expect(first.isError, json(first)).not.toBe(true);
        const accepted = yield* decodeWorktreeBinding(first.structuredContent);
        expect((yield* node.threads.getThreadShell(parent))?.worktreePath).toBe(
          accepted.worktreePath,
        );
        yield* fs.writeFileString(`${accepted.worktreePath}/README.md`, "Later independent edit");
        const replay = yield* nativeCall(node, parent, "t3_worktree_handoff", input, capabilities);
        expect(replay.isError, json(replay)).not.toBe(true);
        expect(replay.structuredContent).toEqual(first.structuredContent);
        expect(yield* fs.readFileString(`${accepted.worktreePath}/README.md`)).toBe(
          "Later independent edit",
        );
        const next = ThreadId.make("worktree382-ambiguous-parent");
        yield* seedParent(node, next);
        yield* Ref.set(node.loseWorktreeReply, true);
        const ambiguousInput = {
          ...input,
          branch: "worktree382-ambiguous",
          clientRequestId: "worktree382-lost-native-reply",
        };
        const lost = yield* nativeCall(
          node,
          next,
          "t3_worktree_handoff",
          ambiguousInput,
          capabilities,
        );
        expect(lost.isError).toBe(true);
        expect(json(lost)).toContain("outcome_unknown");
        const ambiguousPath = (yield* node.threads.getThreadShell(next))?.worktreePath;
        if (ambiguousPath == null)
          throw new Error("Expected the native worktree binding after reply loss");
        expect(ambiguousPath).not.toBe(accepted.worktreePath);
        expect(yield* fs.exists(`${ambiguousPath}/README.md`)).toBe(true);
        const again = yield* nativeCall(
          node,
          next,
          "t3_worktree_handoff",
          ambiguousInput,
          capabilities,
        );
        expect(again.isError).toBe(true);
        expect(json(again)).toContain("native_binding_accepted");
        expect((yield* node.threads.getThreadShell(next))?.worktreePath).toBe(ambiguousPath);
        expect(yield* fs.exists(`${ambiguousPath}/README.md`)).toBe(true);
        const sql = Context.get(node.database, SqlClient.SqlClient);
        expect(
          yield* sql`SELECT command_id FROM orchestration_command_receipts WHERE command_type='thread.metadata.update' AND command_id LIKE 'worktree-handoff:%'`,
        ).toHaveLength(2);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live(
  "manual382: a durable command admission survives reconstruction without a second external start",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const started = yield* Deferred.make<void>();
        let starts = 0;
        const spawner = ChildProcessSpawner.make(() =>
          Effect.gen(function* () {
            starts++;
            yield* Deferred.succeed(started, undefined);
            return ChildProcessSpawner.makeHandle({
              pid: ChildProcessSpawner.ProcessId(382),
              exitCode: Effect.never,
              exitStatus: Effect.map(Effect.never, (code) => ({ _tag: "Exited" as const, code })),
              isRunning: Effect.succeed(true),
              kill: () => Effect.void,
              stdin: Sink.drain,
              stdout: Stream.empty,
              stderr: Stream.empty,
              all: Stream.empty,
              getInputFd: () => Sink.drain,
              getOutputFd: () => Stream.empty,
              unref: Effect.succeed(Effect.void),
            });
          }),
        );
        const node = yield* makeNode(
          descriptorOf("manual382-command", "Command", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true, commandSpawner: spawner },
        );
        const parent = ThreadId.make("manual382-command-parent");
        yield* seedParent(node, parent);
        const scheduled = yield* nativeCall(node, parent, "schedule_task", {
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          prompt: "Isolated external command",
          command: "isolated-external-boundary-382",
          title: "One command",
          schedule: { type: "interval", everyMs: 60_000 },
          bindToCurrentThread: false,
          clientRequestId: "manual382-command-schedule",
        });
        expect(scheduled.isError, json(scheduled)).not.toBe(true);
        const task = yield* decodeScheduledTaskId(scheduled.structuredContent);
        const input = { taskId: task.scheduledTaskId, clientRequestId: "manual382-command-fire" };
        const first = yield* nativeCall(node, parent, "run_scheduled_task_now", input);
        expect(first.isError, json(first)).not.toBe(true);
        const result = yield* decodeScheduledRun(first.structuredContent);
        expect(result.manualReceipt?.stage).toBe("admitted");
        yield* Deferred.await(started);
        expect(starts).toBe(1);
        expect(
          (yield* nativeCall(node, parent, "run_scheduled_task_now", input)).structuredContent,
        ).toEqual(result);
        expect(starts).toBe(1);
        const sql = Context.get(node.database, SqlClient.SqlClient);
        const row = (yield* sql<{
          request_id: string;
          generation: string;
          input_digest: string;
        }>`SELECT request_id,generation,input_digest FROM scheduled_manual_requests`)[0]!;
        const rebuilt = yield* node.rebuildScheduler;
        const owner = Context.get(rebuilt, ScheduledTasks.ScheduledTaskService);
        const identity = {
          id: row.request_id,
          generation: row.generation,
          inputDigest: row.input_digest,
          clientRequestId: input.clientRequestId,
        };
        // Drive the existing command owner after a process restart. Its unresolved
        // external start remains needs-you, never silently executed again. Awaiting it
        // first keeps its startup write out of the replay's admission fence.
        yield* Option.getOrThrow(Context.getOption(rebuilt, ScheduledChecks.ScheduledTaskChecks))
          .reconcile;
        expect(starts).toBe(1);
        const replay = yield* owner.runNow({ id: result.taskId }, { request: identity });
        expect(replay.manualReceipt).toEqual(result.manualReceipt);
        expect(starts).toBe(1);
        const current = (yield* owner.list()).tasks.find((t) => t.id === result.taskId)!;
        expect(current.command?.run).toMatchObject({ stage: "needs-you", imported: false });
        expect(current.command?.run?.error).toBeTruthy();
        expect(current.runCount).toBe(1);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

const decodeScheduledTaskId = Schema.decodeUnknownEffect(
  Schema.Struct({ scheduledTaskId: Schema.String }),
);
const decodeMcpScheduledMutationReceipt = Schema.decodeEffect(
  Schema.fromJsonString(McpScheduledMutationReceipt),
);
const decodeScheduledRun = Schema.decodeUnknownEffect(
  ThreadToolkit.tools.run_scheduled_task_now.successSchema,
);

it.live.each(["update_scheduled_task", "schedule_task"] as const)(
  "issue1137: %s edits, pauses, resumes, and deletes a linked schedule from later active runs",
  (tool) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf(`issue1137-lifecycle-${tool}-source`, "Source", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf(`issue1137-lifecycle-${tool}-destination`, "Destination", {
            peerAuthority: 1,
          }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make(`issue1137-lifecycle-${tool}-parent`);
        yield* seedParent(a, parent);
        const run1 = (yield* a.threads.getThreadShell(parent))!.activeRunId!;

        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Monthly report",
          prompt: "Original prompt",
          schedule: { type: "fixed_time", timeOfDay: "09:00", daysOfMonth: [1] },
          bindToCurrentThread: false,
          clientRequestId: `issue1137-${tool}-create`,
        });
        expect(created.isError, json(created)).not.toBe(true);
        const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(
          created.structuredContent,
        );

        const nextTurn = (label: string, previousRunId: typeof run1) =>
          Effect.gen(function* () {
            yield* finishLifecycleRun(
              a,
              parent,
              `${tool}-${label}`,
              "completed",
              label,
              previousRunId,
            );
            expect((yield* a.threads.getThreadShell(parent))?.activeRunId).toBeNull();
            yield* a.threads.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`issue1137-${tool}-msg-${label}`),
              threadId: parent,
              messageId: MessageId.make(`issue1137-${tool}-message-${label}`),
              text: `Turn ${label}`,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
            });
            return yield* activate(a, parent);
          });

        const run2 = yield* nextTurn("run1", run1);
        expect(run2).not.toBe(run1);

        const edited = yield* nativeCall(a, parent, tool, {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: `Updated via ${tool}`,
          clientRequestId: `issue1137-${tool}-edit-run2`,
        });
        expect(edited.isError, json(edited)).not.toBe(true);
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
        ).toBe(`Updated via ${tool}`);

        const run3 = yield* nextTurn("run2", run2);
        expect(run3).not.toBe(run2);

        const editedAgain = yield* nativeCall(a, parent, tool, {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: `Updated again via ${tool}`,
          clientRequestId: `issue1137-${tool}-edit-run3`,
        });
        expect(editedAgain.isError, json(editedAgain)).not.toBe(true);
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
        ).toBe(`Updated again via ${tool}`);

        const paused = yield* nativeCall(a, parent, tool, {
          environmentId: b.environmentId,
          scheduledTaskId,
          enabled: false,
          clientRequestId: `issue1137-${tool}-pause`,
        });
        expect(paused.isError, json(paused)).not.toBe(true);
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.enabled,
        ).toBe(false);

        const resumed = yield* nativeCall(a, parent, tool, {
          environmentId: b.environmentId,
          scheduledTaskId,
          enabled: true,
          clientRequestId: `issue1137-${tool}-resume`,
        });
        expect(resumed.isError, json(resumed)).not.toBe(true);
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.enabled,
        ).toBe(true);

        const deleted = yield* nativeCall(a, parent, "delete_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          clientRequestId: `issue1137-${tool}-delete`,
        });
        expect(deleted.isError, json(deleted)).not.toBe(true);
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId),
        ).toBeUndefined();
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live.each([
  "idle-caller",
  "stopped-creating-run",
  "stopped-creator-thread",
  "archived-creator",
  "removed-link",
  "narrowed-mode",
] as const)("issue1137: editing a linked schedule still refuses when %s", (scenario) =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* makeNode(
        descriptorOf(`issue1137-${scenario}-source`, "Source", { peerAuthority: 1 }),
        "disk",
        { productionKernel: true, attachmentRequests: true },
      );
      const b = yield* makeNode(
        descriptorOf(`issue1137-${scenario}-destination`, "Destination", { peerAuthority: 1 }),
        "disk",
        {
          productionKernel: true,
          attachmentRequests: true,
          manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
        },
      );
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make(`issue1137-${scenario}-parent`);
      yield* seedParent(a, parent);
      const run1 = (yield* a.threads.getThreadShell(parent))!.activeRunId!;

      const created = yield* nativeCall(a, parent, "schedule_task", {
        environmentId: b.environmentId,
        projectId: b.project.id,
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        title: "Protected task",
        prompt: "Original prompt",
        schedule: { type: "fixed_time", timeOfDay: "09:00", daysOfMonth: [1] },
        bindToCurrentThread: false,
        clientRequestId: `issue1137-${scenario}-create`,
      });
      expect(created.isError, json(created)).not.toBe(true);
      const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(created.structuredContent);

      const taskBefore = (yield* b.scheduled.list()).tasks.find(
        (task) => task.id === scheduledTaskId,
      )!;

      if (scenario === "stopped-creating-run") {
        yield* a.threads.dispatch({
          type: "thread.stop",
          threadId: parent,
          commandId: CommandId.make(`issue1137-stop-run1`),
        });
        // Resume into run 2; the interrupted creating run must still refuse.
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`issue1137-resume-after-stop`),
          threadId: parent,
          messageId: MessageId.make(`issue1137-msg-after-stop`),
          text: "Try editing after stopped run1",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* activate(a, parent);
        const refused = yield* nativeCall(a, parent, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: "Must not save",
          clientRequestId: `issue1137-${scenario}-edit`,
        });
        expect(refused.isError, json(refused)).toBe(true);
        expect(json(refused)).toContain("The originating run is no longer active.");
      } else {
        yield* finishLifecycleRun(a, parent, `${scenario}-run1`, "completed", "Done", run1);
        if (scenario === "idle-caller") {
          const refused = yield* nativeCall(a, parent, "update_scheduled_task", {
            environmentId: b.environmentId,
            scheduledTaskId,
            prompt: "Must not save while idle",
            clientRequestId: `issue1137-${scenario}-edit`,
          });
          expect(refused.isError, json(refused)).toBe(true);
          expect(json(refused)).toContain("parent_not_active");
        } else if (scenario === "stopped-creator-thread") {
          yield* a.threads.dispatch({
            type: "thread.stop",
            threadId: parent,
            commandId: CommandId.make(`issue1137-stop-idle`),
          });
          const refused = yield* Effect.result(
            b.scheduled.upsert({ ...taskBefore, prompt: "Must not save after creator stop" }),
          );
          expect(refused._tag).toBe("Failure");
          if (refused._tag === "Failure")
            expect(refused.failure.message).toContain("The originating run is no longer active.");
        } else if (scenario === "archived-creator") {
          yield* a.threads.dispatch({
            type: "thread.archive",
            threadId: parent,
            commandId: CommandId.make(`issue1137-archive`),
          });
          const refused = yield* Effect.result(
            b.scheduled.upsert({ ...taskBefore, prompt: "Must not save after creator archive" }),
          );
          expect(refused._tag).toBe("Failure");
          if (refused._tag === "Failure")
            expect(refused.failure.message).toContain("The originating run is no longer active.");
        } else if (scenario === "removed-link") {
          yield* a.links.unlink(b.environmentId);
          const refused = yield* Effect.result(
            b.scheduled.upsert({ ...taskBefore, prompt: "Must not save after unlink" }),
          );
          expect(refused._tag).toBe("Failure");
          if (refused._tag === "Failure")
            expect(refused.failure.message).toContain(
              "The originating link generation is no longer authorized.",
            );
        } else if (scenario === "narrowed-mode") {
          yield* a.threads.dispatch({
            type: "thread.runtime-mode.set",
            threadId: parent,
            commandId: CommandId.make(`issue1137-narrow-mode`),
            runtimeMode: "approval-required",
          });
          const refused = yield* Effect.result(
            b.scheduled.upsert({ ...taskBefore, prompt: "Must not save after mode narrow" }),
          );
          expect(refused._tag).toBe("Failure");
          if (refused._tag === "Failure")
            expect(refused.failure.message).toContain(
              "The automation definition exceeds an original contributor's current mode ceiling.",
            );
        }
      }

      expect(
        (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
      ).toBe("Original prompt");
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
      ),
    ),
  ),
);

it.live(
  "issue1137: editing from a broader peer after the creator run ends never widens accepted authority",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("issue1137-widen-source-a", "Source A", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const c = yield* makeNode(
          descriptorOf("issue1137-widen-source-c", "Source C", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf("issue1137-widen-destination", "Destination", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        yield* linkTo(c.links, b, "full-access");
        const parentA = ThreadId.make("issue1137-widen-parent-a");
        const parentC = ThreadId.make("issue1137-widen-parent-c");
        yield* seedParent(a, parentA);
        yield* seedParent(c, parentC);
        for (const [source, thread] of [
          [a, parentA],
          [c, parentC],
        ] as const) {
          const enrolled = yield* nativeCall(source, thread, "t3_project_list", {
            environmentId: b.environmentId,
          });
          expect(enrolled.isError, json(enrolled)).not.toBe(true);
        }
        // Narrow creator link A's grant (no preview), while editor link C has preview enabled.
        for (const grant of yield* b.authority.grants)
          yield* b.authority.setGrant({
            ...grant,
            resourceScope: "environment-resources",
            preview: grant.environmentId === c.environmentId,
          });

        const run1A = (yield* a.threads.getThreadShell(parentA))!.activeRunId!;
        const created = yield* nativeCall(a, parentA, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Bounded schedule",
          prompt: "Original",
          schedule: { type: "fixed_time", timeOfDay: "09:00", daysOfMonth: [1] },
          bindToCurrentThread: false,
          clientRequestId: "issue1137-widen-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(
          created.structuredContent,
        );
        yield* finishLifecycleRun(a, parentA, "widen-run1", "completed", "Done", run1A);

        const edited = yield* nativeCall(c, parentC, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: "Edited by broader link C",
          clientRequestId: "issue1137-widen-edit",
        });
        expect(edited.isError, json(edited)).not.toBe(true);

        const sql = Context.get(b.database, SqlClient.SqlClient);
        const certificate = yield* AutomationAuthority.currentAutomationCertificate(
          "schedule",
          scheduledTaskId,
        ).pipe(Effect.provideService(SqlClient.SqlClient, sql));
        expect(certificate).toBeDefined();
        expect(certificate!.ceiling.capabilities).not.toContain("preview");
        expect(new Set(certificate!.graph.records.map((node) => node.environmentId))).toEqual(
          new Set([a.environmentId, b.environmentId, c.environmentId]),
        );

        // Revoking creator A's link after C's edit still blocks later edits and execution.
        const sessionA = (yield* b.authority.grants).find(
          (g) => g.environmentId === a.environmentId,
        )!.sessionId;
        yield* b.auth.revokeSession(sessionA);
        const afterRevoke = yield* nativeCall(c, parentC, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: "Must not save after creator link revoked",
          clientRequestId: "issue1137-widen-after-revoke",
        });
        expect(afterRevoke.isError, json(afterRevoke)).toBe(true);
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
        ).toBe("Edited by broader link C");
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live.each([
  "creator-failed",
  "creator-restart-cut",
  "creator-cancelled-without-restart",
  "creator-restart-stop-declined",
  "editor-failed",
  "editor-stopped",
] as const)("issue1137: contributing run ending %s enforces retained-schedule rules", (ending) =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* makeNode(
        descriptorOf(`issue1137-ending-${ending}-source`, "Source", { peerAuthority: 1 }),
        "disk",
        { productionKernel: true, attachmentRequests: true },
      );
      const b = yield* makeNode(
        descriptorOf(`issue1137-ending-${ending}-destination`, "Destination", {
          peerAuthority: 1,
        }),
        "disk",
        {
          productionKernel: true,
          attachmentRequests: true,
          manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
        },
      );
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make(`issue1137-ending-${ending}-parent`);
      yield* seedParent(a, parent);
      const run1 = (yield* a.threads.getThreadShell(parent))!.activeRunId!;

      const created = yield* nativeCall(a, parent, "schedule_task", {
        environmentId: b.environmentId,
        projectId: b.project.id,
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        title: "Ending rules task",
        prompt: "Original prompt",
        schedule: { type: "fixed_time", timeOfDay: "09:00", daysOfMonth: [1] },
        bindToCurrentThread: false,
        clientRequestId: `issue1137-ending-${ending}-create`,
      });
      expect(created.isError, json(created)).not.toBe(true);
      const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(created.structuredContent);

      const startNextRun = (label: string) =>
        Effect.gen(function* () {
          yield* a.threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`issue1137-ending-${ending}-msg-${label}`),
            threadId: parent,
            messageId: MessageId.make(`issue1137-ending-${ending}-message-${label}`),
            text: `Turn ${label}`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          return yield* activate(a, parent);
        });

      const cancelRun = (
        runId: typeof run1,
        label: string,
        restartCut?:
          | { readonly continuation: "scheduled"; readonly cutAt: DateTime.Utc }
          | {
              readonly continuation: "declined";
              readonly cutAt: DateTime.Utc;
              readonly reason: (typeof RESTART_CUT_REASONS)[keyof typeof RESTART_CUT_REASONS];
            },
      ) =>
        Effect.gen(function* () {
          const run = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs.find(
            (candidate) => candidate.id === runId,
          )!;
          const now = yield* DateTime.now;
          yield* a.sink.write({
            commandId: CommandId.make(`issue1137-ending-${ending}-cancel-${label}`),
            events: [
              {
                id: EventId.make(`issue1137-ending-${ending}-cancel-event-${label}`),
                type: "run.updated",
                threadId: parent,
                runId,
                occurredAt: now,
                payload: {
                  ...run,
                  status: "cancelled",
                  completedAt: now,
                  ...(restartCut === undefined ? {} : { restartCut }),
                },
              },
            ],
          });
        });

      if (ending === "creator-failed") {
        yield* finishLifecycleRun(a, parent, `${ending}-run1`, "failed", "Failed", run1);
        yield* startNextRun("run2");
        const edited = yield* nativeCall(a, parent, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: "Edited after failed creator run",
          clientRequestId: `issue1137-ending-${ending}-edit`,
        });
        expect(edited.isError, json(edited)).not.toBe(true);
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
        ).toBe("Edited after failed creator run");
      } else if (ending === "creator-restart-cut") {
        const now = yield* DateTime.now;
        yield* cancelRun(run1, "restart", { continuation: "scheduled", cutAt: now });
        yield* startNextRun("run2");
        const edited = yield* nativeCall(a, parent, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: "Edited after restart-cut creator run",
          clientRequestId: `issue1137-ending-${ending}-edit`,
        });
        expect(edited.isError, json(edited)).not.toBe(true);
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
        ).toBe("Edited after restart-cut creator run");
      } else if (
        ending === "creator-cancelled-without-restart" ||
        ending === "creator-restart-stop-declined"
      ) {
        const now = yield* DateTime.now;
        yield* cancelRun(
          run1,
          ending,
          ending === "creator-restart-stop-declined"
            ? {
                continuation: "declined",
                cutAt: now,
                reason: RESTART_CUT_REASONS.STOP_REQUESTED,
              }
            : undefined,
        );
        yield* startNextRun("run2");
        const refused = yield* nativeCall(a, parent, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: "Must not save",
          clientRequestId: `issue1137-ending-${ending}-edit`,
        });
        expect(refused.isError, json(refused)).toBe(true);
        expect(json(refused)).toContain("The originating run is no longer active.");
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
        ).toBe("Original prompt");
      } else {
        yield* finishLifecycleRun(a, parent, `${ending}-run1`, "completed", "Done", run1);
        const run2 = yield* startNextRun("run2");
        const editedInRun2 = yield* nativeCall(a, parent, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: "Edited in run 2",
          clientRequestId: `issue1137-ending-${ending}-edit-run2`,
        });
        expect(editedInRun2.isError, json(editedInRun2)).not.toBe(true);

        if (ending === "editor-failed") {
          yield* finishLifecycleRun(a, parent, `${ending}-run2`, "failed", "Failed", run2);
          yield* startNextRun("run3");
          const editedInRun3 = yield* nativeCall(a, parent, "update_scheduled_task", {
            environmentId: b.environmentId,
            scheduledTaskId,
            prompt: "Edited in run 3 after failed run 2",
            clientRequestId: `issue1137-ending-${ending}-edit-run3`,
          });
          expect(editedInRun3.isError, json(editedInRun3)).not.toBe(true);
          expect(
            (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
          ).toBe("Edited in run 3 after failed run 2");
        } else {
          yield* a.threads.dispatch({
            type: "thread.stop",
            threadId: parent,
            commandId: CommandId.make(`issue1137-ending-${ending}-stop-run2`),
          });
          yield* startNextRun("run3");
          const refusedInRun3 = yield* nativeCall(a, parent, "update_scheduled_task", {
            environmentId: b.environmentId,
            scheduledTaskId,
            prompt: "Must not save after stopped edit run",
            clientRequestId: `issue1137-ending-${ending}-edit-run3`,
          });
          expect(refusedInRun3.isError, json(refusedInRun3)).toBe(true);
          expect(json(refusedInRun3)).toContain("The originating run is no longer active.");
          expect(
            (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
          ).toBe("Edited in run 2");
        }
      }
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
      ),
    ),
  ),
);

it.live(
  "issue1137: retained-schedule exemption stays bound to verified obligations and never covers the acting caller",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("issue1137-guards-source", "Source", { peerAuthority: 1 }),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf("issue1137-guards-destination", "Destination", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("issue1137-guards-parent");
        yield* seedParent(a, parent);
        const run1 = (yield* a.threads.getThreadShell(parent))!.activeRunId!;

        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Guard proof task",
          prompt: "Original prompt",
          schedule: { type: "fixed_time", timeOfDay: "09:00", daysOfMonth: [1] },
          bindToCurrentThread: false,
          clientRequestId: "issue1137-guards-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(
          created.structuredContent,
        );

        const link = Option.getOrThrow(yield* a.links.get(b.environmentId));
        const unrelatedEnvelope = yield* a.authority.prepare(
          caller(a, parent),
          b.environmentId,
          link.launchIdentity,
          "t3_thread_send",
          { threadId: "unrelated", message: "hello" },
          { runtimeMode: "full-access", interactionMode: "default" },
        );

        const sqlB = Context.get(b.database, SqlClient.SqlClient);
        const cert1 = (yield* AutomationAuthority.currentAutomationCertificate(
          "schedule",
          scheduledTaskId,
        ).pipe(Effect.provideService(SqlClient.SqlClient, sqlB)))!;
        const sourceRecord = cert1.graph.records.find(
          (node) => node.environmentId === a.environmentId && "envelope" in node.record,
        )!.record;
        const destinationRecord = cert1.graph.records.find(
          (node) => node.environmentId === b.environmentId && "envelope" in node.record,
        )!.record;
        if (!("envelope" in sourceRecord) || !("envelope" in destinationRecord))
          return yield* Effect.die("Expected interactive contributor records");

        yield* finishLifecycleRun(a, parent, "guards-run1", "completed", "Done", run1);

        const retainedSchedule = {
          audience: b.environmentId,
          resourceId: scheduledTaskId,
          certificateId: cert1.id,
        };
        const limits = {
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          resourceScope: "environment-resources" as const,
          onward: true,
          capabilities: ["orchestration", "worktree", "pull-requests"] as const,
        };

        // Control: destination capture with only retained contributors succeeds after run 1 completes.
        const retainedOnly = yield* b.authority.captureAutomation(
          undefined,
          {
            ...cert1.binding,
            definitionGeneration: "guards-control",
            definitionDigest: "guards-control",
          },
          { nativeCommandId: "guards-control" },
          limits,
        );
        expect(retainedOnly).toBeDefined();

        // Acting-caller guard: even a record with a valid retained obligation fails when passed as scope.authority.
        const staleActing = yield* Effect.result(
          b.authority.captureAutomation(
            {
              environmentId: b.environmentId,
              requestNamespace: "fixture:stale-acting",
              issuedAt: 0,
              thread: undefined,
              client: {
                sessionId: destinationRecord.sessionId!,
                label: "Source",
                access: "full-access",
                linked: true,
              },
              capabilities: new Set(["orchestration"]),
              authority: destinationRecord,
            },
            {
              ...cert1.binding,
              definitionGeneration: "guards-stale-acting",
              definitionDigest: "guards-stale-acting",
            },
            { nativeCommandId: "guards-stale-acting" },
            limits,
          ),
        );
        expect(staleActing._tag).toBe("Failure");
        if (staleActing._tag === "Failure")
          expect(staleActing.failure.message).toContain("The originating run is no longer active.");

        // Source obligation guard: positive control passes for the registered schedule record.
        const validAnswer = yield* a.authority.process(b.environmentId, link.launchIdentity, {
          id: "guards-valid-validate",
          body: {
            type: "validate",
            envelope: sourceRecord.envelope,
            retainedSchedule,
          },
        });
        expect(validAnswer.result.ok, json(validAnswer)).toBe(true);

        // Unrelated record on the same completed run cannot borrow the schedule's obligation.
        const unrelatedAnswer = yield* a.authority.process(b.environmentId, link.launchIdentity, {
          id: "guards-unrelated-validate",
          body: {
            type: "validate",
            envelope: unrelatedEnvelope,
            retainedSchedule,
          },
        });
        expect(unrelatedAnswer.result.ok, json(unrelatedAnswer)).toBe(false);
        if (!unrelatedAnswer.result.ok)
          expect(unrelatedAnswer.result.message).toContain(
            "The originating run is no longer active.",
          );

        // Wrong resourceId fails the exact obligation match.
        const wrongResourceAnswer = yield* a.authority.process(
          b.environmentId,
          link.launchIdentity,
          {
            id: "guards-wrong-resource-validate",
            body: {
              type: "validate",
              envelope: sourceRecord.envelope,
              retainedSchedule: {
                ...retainedSchedule,
                resourceId: ScheduledTaskId.make("scheduled-task:other"),
              },
            },
          },
        );
        expect(wrongResourceAnswer.result.ok, json(wrongResourceAnswer)).toBe(false);
        if (!wrongResourceAnswer.result.ok)
          expect(wrongResourceAnswer.result.message).toContain(
            "The originating run is no longer active.",
          );

        // capture-automation refuses a retainedSchedule targeting a different schedule binding.
        const mismatchedCapture = yield* a.authority.process(b.environmentId, link.launchIdentity, {
          id: "guards-mismatched-capture",
          body: {
            type: "capture-automation",
            envelope: sourceRecord.envelope,
            certificateId: "automation:guards-forged",
            audience: b.environmentId,
            binding: {
              ...cert1.binding,
              resourceId: ScheduledTaskId.make("scheduled-task:other"),
            },
            remaining: 16,
            retainedSchedule,
          },
        });
        expect(mismatchedCapture.result.ok, json(mismatchedCapture)).toBe(false);
        if (!mismatchedCapture.result.ok)
          expect(mismatchedCapture.result.message).toContain(
            "The retained schedule authority belongs to another automation.",
          );
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live.each([
  "stop-then-restart-continuation-off",
  "stop-then-restart-snoozed",
  "stop-then-provider-failed",
] as const)(
  "issue1137: a creating run stopped before settling still refuses edits after %s",
  (scenario) =>
    Effect.scoped(
      Effect.gen(function* () {
        const started: Adapter.ProviderAdapterV2TurnInput[] = [];
        const opened: Adapter.ProviderAdapterV2OpenSessionInput[] = [];
        let run1Turn: Adapter.ProviderAdapterV2TurnInput | undefined;
        let run1Events: Queue.Queue<Adapter.ProviderAdapterV2Event> | undefined;
        const a = yield* makeNode(
          descriptorOf(`issue1137-stop-settle-${scenario}-source`, "Source", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: yield* automationWorkspace,
            providerAdapter: automationAdapter(started, opened, (turn, events) =>
              Effect.sync(() => {
                if (run1Turn === undefined) {
                  run1Turn = turn;
                  run1Events = events;
                }
              }),
            ),
          },
        );
        const b = yield* makeNode(
          descriptorOf(`issue1137-stop-settle-${scenario}-destination`, "Destination", {
            peerAuthority: 1,
          }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make(`issue1137-stop-settle-${scenario}-parent`);
        yield* a.threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`issue1137-stop-settle-${scenario}-create-thread`),
          threadId: parent,
          projectId: a.project.id,
          title: parent,
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`issue1137-stop-settle-${scenario}-msg1`),
          threadId: parent,
          messageId: MessageId.make(`issue1137-stop-settle-${scenario}-message1`),
          text: "Create the schedule",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* awaitAutomationRunning(a, parent);
        const run1 = (yield* a.threads.getThreadShell(parent))!.activeRunId!;

        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Stop-then-settle task",
          prompt: "Original prompt",
          schedule: { type: "fixed_time", timeOfDay: "09:00", daysOfMonth: [1] },
          bindToCurrentThread: false,
          clientRequestId: `issue1137-stop-settle-${scenario}-create`,
        });
        expect(created.isError, json(created)).not.toBe(true);
        const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(
          created.structuredContent,
        );

        // User presses Stop while run 1's provider turn is still running.
        yield* a.threads.dispatch({
          type: "thread.stop",
          threadId: parent,
          commandId: CommandId.make(`issue1137-stop-settle-${scenario}-stop`),
        });

        const recoveryOwner = Context.getOption(
          a.runtime,
          ProviderRuntimeRecovery.ProviderRuntimeRecoveryService,
        );
        if (Option.isNone(recoveryOwner))
          return yield* Effect.die("Missing ProviderRuntimeRecoveryService on source node");

        if (scenario === "stop-then-restart-continuation-off") {
          yield* a.fixtureSettings.updateSettings({ continueThreadsAfterServerUpdate: false });
          yield* recoveryOwner.value.reconcile("startup");
          const settled = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs.find(
            (run) => run.id === run1,
          )!;
          expect(settled.status).toBe("cancelled");
          expect(settled.restartCut).toMatchObject({
            continuation: "declined",
            reason: RESTART_CUT_REASONS.CONTINUATION_OFF,
          });
        } else if (scenario === "stop-then-restart-snoozed") {
          const tomorrow = DateTime.formatIso(DateTime.add(yield* DateTime.now, { days: 1 }));
          yield* a.threads.dispatch({
            type: "thread.snooze",
            commandId: CommandId.make(`issue1137-stop-settle-${scenario}-snooze`),
            threadId: parent,
            snoozedUntil: tomorrow,
          });
          yield* recoveryOwner.value.reconcile("startup");
          const settled = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs.find(
            (run) => run.id === run1,
          )!;
          expect(settled.status).toBe("cancelled");
          expect(settled.restartCut).toMatchObject({
            continuation: "declined",
            reason: RESTART_CUT_REASONS.NO_CONTINUATION,
          });
        } else {
          if (run1Turn === undefined || run1Events === undefined)
            return yield* Effect.die("Missing run 1 provider turn");
          const now = yield* DateTime.now;
          const providerTurnId = ProviderTurnId.make(`external-384:${run1Turn.runId}`);
          const failedEvents: ReadonlyArray<Adapter.ProviderAdapterV2Event> = [
            {
              type: "provider_turn.updated",
              driver,
              threadId: run1Turn.threadId,
              providerTurn: {
                id: providerTurnId,
                providerThreadId: run1Turn.providerThread.id,
                nodeId: run1Turn.rootNodeId,
                runAttemptId: run1Turn.attemptId,
                nativeTurnRef: {
                  driver,
                  nativeId: `external-384:${run1Turn.runId}`,
                  strength: "strong",
                },
                ordinal: run1Turn.providerTurnOrdinal,
                status: "failed",
                startedAt: now,
                completedAt: now,
              },
            },
            {
              type: "turn.terminal",
              driver,
              providerThreadId: run1Turn.providerThread.id,
              providerTurnId,
              runOrdinal: run1Turn.runOrdinal,
              failureItemOrdinal: run1Turn.runOrdinal * 100 + 2,
              status: "failed",
              failure: makeProviderFailure({
                class: "provider_error",
                message: "Provider failed after stop.",
                code: "provider_failed",
              }),
              threadDisposition: "reusable",
            },
          ];
          yield* Queue.offerAll(run1Events, failedEvents);
          yield* finishAutomationRun(a, parent, run1);
          const settled = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs.find(
            (run) => run.id === run1,
          )!;
          expect(settled.status).toBe("failed");
        }

        // Resume into run 2 and try editing the task; Stop on run 1 must still refuse.
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`issue1137-stop-settle-${scenario}-msg2`),
          threadId: parent,
          messageId: MessageId.make(`issue1137-stop-settle-${scenario}-message2`),
          text: "Try editing after stop",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* awaitAutomationRunning(a, parent);
        const refused = yield* nativeCall(a, parent, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: "Must not save after stopped run settled",
          clientRequestId: `issue1137-stop-settle-${scenario}-edit`,
        });
        expect(refused.isError, json(refused)).toBe(true);
        expect(json(refused)).toContain("The originating run is no longer active.");
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
        ).toBe("Original prompt");
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live.each([
  "completed-idle-stop",
  "completed-background-stop",
  "failed-background-stop",
  "editor-completed-background-stop",
] as const)(
  "issue1137: Stop pressed after a contributing run ended still allows edits once resumed (%s)",
  (scenario) =>
    Effect.scoped(
      Effect.gen(function* () {
        const started: Adapter.ProviderAdapterV2TurnInput[] = [];
        const opened: Adapter.ProviderAdapterV2OpenSessionInput[] = [];
        const turns = new Map<
          string,
          {
            readonly turn: Adapter.ProviderAdapterV2TurnInput;
            readonly events: Queue.Queue<Adapter.ProviderAdapterV2Event>;
          }
        >();
        const a = yield* makeNode(
          descriptorOf(`issue1137-post-stop-${scenario}-source`, "Source", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: yield* automationWorkspace,
            providerAdapter: automationAdapter(started, opened, (turn, events) =>
              Effect.sync(() => {
                turns.set(turn.runId, { turn, events });
              }),
            ),
          },
        );
        const b = yield* makeNode(
          descriptorOf(`issue1137-post-stop-${scenario}-destination`, "Destination", {
            peerAuthority: 1,
          }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make(`issue1137-post-stop-${scenario}-parent`);
        yield* a.threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`issue1137-post-stop-${scenario}-create-thread`),
          threadId: parent,
          projectId: a.project.id,
          title: parent,
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });

        const dispatchMessage = (tag: string, text: string) =>
          Effect.gen(function* () {
            yield* a.threads.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`issue1137-post-stop-${scenario}-${tag}`),
              threadId: parent,
              messageId: MessageId.make(`issue1137-post-stop-${scenario}-msg-${tag}`),
              text,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
            });
            yield* awaitAutomationRunning(a, parent);
            return (yield* a.threads.getThreadShell(parent))!.activeRunId!;
          });

        const leaveRunningBackgroundCommand = (runId: string) =>
          Effect.gen(function* () {
            const active = turns.get(runId);
            if (active === undefined) return yield* Effect.die(`Missing turn for ${runId}`);
            const sink = Context.get(a.runtime, EventSink.EventSinkV2);
            const now = yield* DateTime.now;
            yield* sink.write({
              events: [
                {
                  id: EventId.make(`issue1137-bg-ev-${scenario}-${runId}`),
                  type: "turn-item.updated",
                  threadId: active.turn.threadId,
                  runId: active.turn.runId,
                  nodeId: active.turn.rootNodeId,
                  providerInstanceId: instanceId,
                  occurredAt: now,
                  payload: {
                    id: TurnItemId.make(`issue1137-bg-${scenario}-${runId}`),
                    threadId: active.turn.threadId,
                    runId: active.turn.runId,
                    nodeId: active.turn.rootNodeId,
                    providerThreadId: active.turn.providerThread.id,
                    providerTurnId: ProviderTurnId.make(`external-384:${active.turn.runId}`),
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: active.turn.runOrdinal * 100 + 5,
                    status: "running",
                    title: null,
                    startedAt: now,
                    completedAt: null,
                    updatedAt: now,
                    type: "command_execution",
                    input: "vp run dev",
                  },
                },
              ],
            });
            expect(
              (yield* a.threads.getThreadShell(parent))!.pendingBackgroundTasks?.length ?? 0,
            ).toBeGreaterThan(0);
          });

        const endRun = (runId: string, outcome: "completed" | "failed") =>
          Effect.gen(function* () {
            const active = turns.get(runId);
            if (active === undefined) return yield* Effect.die(`Missing turn for ${runId}`);
            if (outcome === "completed") {
              yield* automationReply(active.turn, active.events, `Finished ${runId}`);
            } else {
              const now = yield* DateTime.now;
              const providerTurnId = ProviderTurnId.make(`external-384:${active.turn.runId}`);
              const failedEvents: ReadonlyArray<Adapter.ProviderAdapterV2Event> = [
                {
                  type: "provider_turn.updated",
                  driver,
                  threadId: active.turn.threadId,
                  providerTurn: {
                    id: providerTurnId,
                    providerThreadId: active.turn.providerThread.id,
                    nodeId: active.turn.rootNodeId,
                    runAttemptId: active.turn.attemptId,
                    nativeTurnRef: {
                      driver,
                      nativeId: `external-384:${active.turn.runId}`,
                      strength: "strong",
                    },
                    ordinal: active.turn.providerTurnOrdinal,
                    status: "failed",
                    startedAt: now,
                    completedAt: now,
                  },
                },
                {
                  type: "turn.terminal",
                  driver,
                  providerThreadId: active.turn.providerThread.id,
                  providerTurnId,
                  runOrdinal: active.turn.runOrdinal,
                  failureItemOrdinal: active.turn.runOrdinal * 100 + 2,
                  status: "failed",
                  failure: makeProviderFailure({
                    class: "provider_error",
                    message: "Provider failed cleanly.",
                    code: "provider_failed",
                  }),
                  threadDisposition: "reusable",
                },
              ];
              yield* Queue.offerAll(active.events, failedEvents);
            }
            yield* finishAutomationRun(a, parent, active.turn.runId);
            const settled = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs.find(
              (run) => run.id === active.turn.runId,
            )!;
            expect(settled.status).toBe(outcome);
          });

        const run1 = yield* dispatchMessage("run1", "Create the schedule");
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Post-stop task",
          prompt: "Original prompt",
          schedule: { type: "fixed_time", timeOfDay: "09:00", daysOfMonth: [1] },
          bindToCurrentThread: false,
          clientRequestId: `issue1137-post-stop-${scenario}-create`,
        });
        expect(created.isError, json(created)).not.toBe(true);
        const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(
          created.structuredContent,
        );

        let stoppedRunId = run1;
        if (scenario === "completed-idle-stop") {
          yield* endRun(run1, "completed");
        } else if (scenario === "completed-background-stop") {
          yield* endRun(run1, "completed");
          yield* leaveRunningBackgroundCommand(run1);
        } else if (scenario === "failed-background-stop") {
          yield* endRun(run1, "failed");
          yield* leaveRunningBackgroundCommand(run1);
        } else {
          yield* endRun(run1, "completed");
          const run2 = yield* dispatchMessage("run2-edit", "First edit before stop");
          const firstEdit = yield* nativeCall(a, parent, "update_scheduled_task", {
            environmentId: b.environmentId,
            scheduledTaskId,
            prompt: "Edited before stop",
            clientRequestId: `issue1137-post-stop-${scenario}-edit1`,
          });
          expect(firstEdit.isError, json(firstEdit)).not.toBe(true);
          yield* endRun(run2, "completed");
          yield* leaveRunningBackgroundCommand(run2);
          stoppedRunId = run2;
        }

        // User presses Stop AFTER the contributing run already finished.
        yield* a.threads.dispatch({
          type: "thread.stop",
          threadId: parent,
          commandId: CommandId.make(`issue1137-post-stop-${scenario}-stop`),
        });
        const stopItems = (yield* a.threads.getThreadRecords(parent, ["turnItems"], {
          turnItemTypes: ["run_interrupt_request"],
          turnItemRunIds: [stoppedRunId],
        })).turnItems;
        expect(stopItems.length).toBeGreaterThan(0);

        // While the thread is still stopped, local edits on B remain refused.
        const taskWhileStopped = (yield* b.scheduled.list()).tasks.find(
          (task) => task.id === scheduledTaskId,
        )!;
        const refusedWhileStopped = yield* Effect.result(
          b.scheduled.upsert({ ...taskWhileStopped, prompt: "Must not save while stopped" }),
        );
        expect(refusedWhileStopped._tag).toBe("Failure");
        if (refusedWhileStopped._tag === "Failure")
          expect(refusedWhileStopped.failure.message).toContain(
            "The originating run is no longer active.",
          );

        // Once the user resumes the thread, edits from the new run succeed.
        yield* dispatchMessage("resume", "Resume and edit the schedule");
        const edited = yield* nativeCall(a, parent, "update_scheduled_task", {
          environmentId: b.environmentId,
          scheduledTaskId,
          prompt: "Updated after post-run stop and resume",
          clientRequestId: `issue1137-post-stop-${scenario}-edit-after-resume`,
        });
        expect(edited.isError, json(edited)).not.toBe(true);
        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)?.prompt,
        ).toBe("Updated after post-run stop and resume");
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);

it.live.each([
  "retried-setup-then-stopped-before-fail",
  "repeat-stop-then-prune-event-store",
  "stopped-during-setup-retried-then-post-run-stop",
  "failed-setup-stopped-retried-then-stopped-before-fail",
  "failed-setup-stopped-retried-then-clean-fail",
] as const)(
  "issue1137: stop ordering stays exact across workspace retries, repeat Stops, and event pruning (%s)",
  (scenario) =>
    Effect.scoped(
      Effect.gen(function* () {
        const started: Adapter.ProviderAdapterV2TurnInput[] = [];
        const opened: Adapter.ProviderAdapterV2OpenSessionInput[] = [];
        const turns = new Map<
          string,
          {
            readonly turn: Adapter.ProviderAdapterV2TurnInput;
            readonly events: Queue.Queue<Adapter.ProviderAdapterV2Event>;
          }
        >();
        const a = yield* makeNode(
          descriptorOf(`issue1137-stop-edge-${scenario}-source`, "Source", { peerAuthority: 1 }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: yield* automationWorkspace,
            providerAdapter: automationAdapter(started, opened, (turn, events) =>
              Effect.sync(() => {
                turns.set(turn.runId, { turn, events });
              }),
            ),
          },
        );
        const b = yield* makeNode(
          descriptorOf(`issue1137-stop-edge-${scenario}-destination`, "Destination", {
            peerAuthority: 1,
          }),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make(`issue1137-stop-edge-${scenario}-parent`);
        yield* a.threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`issue1137-stop-edge-${scenario}-create-thread`),
          threadId: parent,
          projectId: a.project.id,
          title: parent,
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });

        const failRun = (runId: string) =>
          Effect.gen(function* () {
            const active = turns.get(runId);
            if (active === undefined) return yield* Effect.die(`Missing turn for ${runId}`);
            const sql = Context.get(a.database, SqlClient.SqlClient);
            const afterSequence =
              (yield* sql<{ readonly seq: number }>`
                  SELECT COALESCE(MAX(sequence), 0) AS seq FROM orchestration_events`)[0]?.seq ?? 0;
            const now = yield* DateTime.now;
            const providerTurnId = ProviderTurnId.make(`external-384:${active.turn.runId}`);
            const failedEvents: ReadonlyArray<Adapter.ProviderAdapterV2Event> = [
              {
                type: "provider_turn.updated",
                driver,
                threadId: active.turn.threadId,
                providerTurn: {
                  id: providerTurnId,
                  providerThreadId: active.turn.providerThread.id,
                  nodeId: active.turn.rootNodeId,
                  runAttemptId: active.turn.attemptId,
                  nativeTurnRef: {
                    driver,
                    nativeId: `external-384:${active.turn.runId}`,
                    strength: "strong",
                  },
                  ordinal: active.turn.providerTurnOrdinal,
                  status: "failed",
                  startedAt: now,
                  completedAt: now,
                },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: active.turn.providerThread.id,
                providerTurnId,
                runOrdinal: active.turn.runOrdinal,
                failureItemOrdinal: active.turn.runOrdinal * 100 + 2,
                status: "failed",
                failure: makeProviderFailure({
                  class: "provider_error",
                  message: "Provider failed.",
                  code: "provider_failed",
                }),
                threadDisposition: "reusable",
              },
            ];
            yield* Queue.offerAll(active.events, failedEvents);
            yield* a.threads
              .streamStoredEventsFrom({
                threadId: parent,
                afterSequence,
                eventType: "run.updated",
              })
              .pipe(
                Stream.filter(
                  (stored) =>
                    stored.event.type === "run.updated" &&
                    stored.event.payload.id === active.turn.runId &&
                    stored.event.payload.status === "failed",
                ),
                Stream.runHead,
                Effect.flatMap(Effect.fromOption),
              );
            yield* Context.get(a.runtime, EffectWorker.OrchestrationEffectWorkerV2).drain();
            const settled = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs.find(
              (run) => run.id === active.turn.runId,
            )!;
            expect(settled.status).toBe("failed");
          });

        const leaveRunningBackgroundCommand = (runId: string) =>
          Effect.gen(function* () {
            const active = turns.get(runId);
            if (active === undefined) return yield* Effect.die(`Missing turn for ${runId}`);
            const sink = Context.get(a.runtime, EventSink.EventSinkV2);
            const now = yield* DateTime.now;
            yield* sink.write({
              events: [
                {
                  id: EventId.make(`issue1137-edge-bg-ev-${scenario}-${runId}`),
                  type: "turn-item.updated",
                  threadId: active.turn.threadId,
                  runId: active.turn.runId,
                  nodeId: active.turn.rootNodeId,
                  providerInstanceId: instanceId,
                  occurredAt: now,
                  payload: {
                    id: TurnItemId.make(`issue1137-edge-bg-${scenario}-${runId}`),
                    threadId: active.turn.threadId,
                    runId: active.turn.runId,
                    nodeId: active.turn.rootNodeId,
                    providerThreadId: active.turn.providerThread.id,
                    providerTurnId: ProviderTurnId.make(`external-384:${active.turn.runId}`),
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: active.turn.runOrdinal * 100 + 5,
                    status: "running",
                    title: null,
                    startedAt: now,
                    completedAt: null,
                    updatedAt: now,
                    type: "command_execution",
                    input: "vp run dev",
                  },
                },
              ],
            });
          });

        const pruneSourceEvents = Effect.gen(function* () {
          const sql = Context.get(a.database, SqlClient.SqlClient);
          const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
          yield* maintenance.pruneEventStore();
          const aged = DateTime.formatIso(DateTime.subtract(yield* DateTime.now, { hours: 25 }));
          yield* sql`
            UPDATE orchestration_v2_projection_metadata
            SET updated_at = ${aged}
            WHERE projection_name = 'event-log-prune-mark'`;
          const pruned = yield* maintenance.pruneEventStore();
          expect(pruned.deletedEventCount).toBeGreaterThan(0);
        }).pipe(
          Effect.provide(
            ProjectionMaintenance.layer.pipe(
              Layer.provide(
                Layer.succeed(SqlClient.SqlClient, Context.get(a.database, SqlClient.SqlClient)),
              ),
            ),
          ),
        );

        let run1: (typeof started)[number]["runId"];
        if (scenario === "repeat-stop-then-prune-event-store") {
          yield* a.threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`issue1137-stop-edge-${scenario}-msg1`),
            threadId: parent,
            messageId: MessageId.make(`issue1137-stop-edge-${scenario}-message1`),
            text: "Create the schedule",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* awaitAutomationRunning(a, parent);
          run1 = (yield* a.threads.getThreadShell(parent))!.activeRunId!;
        } else {
          // Start a run with deferred worktree setup so we can fail or stop setup, then retry.
          yield* a.threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`issue1137-stop-edge-${scenario}-msg1`),
            threadId: parent,
            messageId: MessageId.make(`issue1137-stop-edge-${scenario}-message1`),
            text: "Prepare workspace and create the schedule",
            attachments: [],
            dispatchMode: {
              type: "defer_start",
              workspaceStrategy: { type: "worktree", baseRef: "main" },
            },
            createdBy: "user",
            creationSource: "web",
          });
          run1 = (yield* a.threads.getThreadRecords(parent, ["runs"])).runs[0]!.id;
          if (
            scenario === "retried-setup-then-stopped-before-fail" ||
            scenario === "failed-setup-stopped-retried-then-stopped-before-fail" ||
            scenario === "failed-setup-stopped-retried-then-clean-fail"
          ) {
            yield* a.threads.dispatch({
              type: "prepared-run.fail",
              commandId: CommandId.make(`issue1137-stop-edge-${scenario}-prep-fail`),
              threadId: parent,
              runId: run1,
              failure: makeProviderFailure({
                class: "validation_error",
                message: "Initial worktree setup failed.",
                retryable: false,
              }),
            });
            if (
              scenario === "failed-setup-stopped-retried-then-stopped-before-fail" ||
              scenario === "failed-setup-stopped-retried-then-clean-fail"
            ) {
              // Idle Stop after failed setup must be cleared when setup is retried.
              yield* a.threads.dispatch({
                type: "thread.stop",
                commandId: CommandId.make(`issue1137-stop-edge-${scenario}-stop-after-prep-fail`),
                threadId: parent,
              });
            }
          } else {
            yield* a.threads.dispatch({
              type: "thread.stop",
              commandId: CommandId.make(`issue1137-stop-edge-${scenario}-stop-during-prep`),
              threadId: parent,
            });
          }
          yield* a.threads.dispatch({
            type: "prepared-run.retry",
            commandId: CommandId.make(`issue1137-stop-edge-${scenario}-prep-retry`),
            threadId: parent,
            runId: run1,
          });
          yield* a.threads.dispatch({
            type: "prepared-run.release",
            commandId: CommandId.make(`issue1137-stop-edge-${scenario}-prep-release`),
            threadId: parent,
            runId: run1,
          });
          yield* awaitAutomationRunning(a, parent);
        }

        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Stop edge task",
          prompt: "Original prompt",
          schedule: { type: "fixed_time", timeOfDay: "09:00", daysOfMonth: [1] },
          bindToCurrentThread: false,
          clientRequestId: `issue1137-stop-edge-${scenario}-create`,
        });
        expect(created.isError, json(created)).not.toBe(true);
        const { scheduledTaskId } = yield* decodeAutomationScheduleReceipt(
          created.structuredContent,
        );

        if (
          scenario === "retried-setup-then-stopped-before-fail" ||
          scenario === "failed-setup-stopped-retried-then-stopped-before-fail"
        ) {
          yield* a.threads.dispatch({
            type: "thread.stop",
            commandId: CommandId.make(`issue1137-stop-edge-${scenario}-stop-live`),
            threadId: parent,
          });
          yield* failRun(run1);
        } else if (scenario === "failed-setup-stopped-retried-then-clean-fail") {
          // Retried run fails cleanly without any Stop after the retry.
          yield* failRun(run1);
        } else if (scenario === "repeat-stop-then-prune-event-store") {
          // First Stop while running; provider ignores it and ends failed with background work still up.
          yield* a.threads.dispatch({
            type: "thread.stop",
            commandId: CommandId.make(`issue1137-stop-edge-${scenario}-stop1`),
            threadId: parent,
          });
          yield* failRun(run1);
          yield* leaveRunningBackgroundCommand(run1);
          expect(
            (yield* a.threads.getThreadShell(parent))!.pendingBackgroundTasks?.length ?? 0,
          ).toBeGreaterThan(0);
          // Second Stop after run ended to stop the leftover background command.
          yield* a.threads.dispatch({
            type: "thread.stop",
            commandId: CommandId.make(`issue1137-stop-edge-${scenario}-stop2`),
            threadId: parent,
          });
        } else {
          // Retried run finishes failed cleanly, then user presses Stop after it ended.
          yield* failRun(run1);
          yield* a.threads.dispatch({
            type: "thread.stop",
            commandId: CommandId.make(`issue1137-stop-edge-${scenario}-stop-after-fail`),
            threadId: parent,
          });
        }

        // Resume into run 2 and verify result both before and after pruning event history.
        yield* a.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`issue1137-stop-edge-${scenario}-msg2`),
          threadId: parent,
          messageId: MessageId.make(`issue1137-stop-edge-${scenario}-message2`),
          text: "Attempt edit after resume",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* awaitAutomationRunning(a, parent);

        const checkEdit = (phase: "before-prune" | "after-prune") =>
          Effect.gen(function* () {
            const res = yield* nativeCall(a, parent, "update_scheduled_task", {
              environmentId: b.environmentId,
              scheduledTaskId,
              prompt: `Updated ${phase}`,
              clientRequestId: `issue1137-stop-edge-${scenario}-edit-${phase}`,
            });
            if (
              scenario === "stopped-during-setup-retried-then-post-run-stop" ||
              scenario === "failed-setup-stopped-retried-then-clean-fail"
            ) {
              expect(res.isError, `${phase}: ${json(res)}`).not.toBe(true);
              expect(
                (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)
                  ?.prompt,
              ).toBe(`Updated ${phase}`);
            } else {
              expect(res.isError, `${phase}: ${json(res)}`).toBe(true);
              expect(json(res)).toContain("The originating run is no longer active.");
              expect(
                (yield* b.scheduled.list()).tasks.find((task) => task.id === scheduledTaskId)
                  ?.prompt,
              ).toBe("Original prompt");
            }
          });

        yield* checkEdit("before-prune");
        yield* pruneSourceEvents;
        yield* checkEdit("after-prune");
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
        ),
      ),
    ),
);
