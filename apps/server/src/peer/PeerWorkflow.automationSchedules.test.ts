import { layerFixtureHostServices } from "./PeerWorkflow.fixture.ts";
import * as ServerSettings from "../serverSettings.ts";

import { SecretRef } from "@t3tools/contracts/baseSchemas";
import * as ScheduleMutation from "../scheduledTasks/mutationReceipts.ts";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Sink from "effect/Sink";
import * as CheckStore from "../scheduledTaskChecks/store.ts";
import * as Clock from "effect/Clock";

import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as ProviderRuntimeRecovery from "../orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CommandId, MessageId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as SqlClient from "effect/sql/SqlClient";
import type * as Adapter from "@t3tools/provider-core/server/ProviderAdapter";
import { descriptorOf, linkTo } from "./PeerLinks.testkit.ts";
import * as Secrets from "../auth/ServerSecretStore.ts";
import {
  activate,
  automationAdapter,
  automationReply,
  automationWorkspace,
  awaitAutomationRunning,
  decodeAutomationScheduleReceipt,
  decodeLaunchReceipt,
  delegate,
  drainAutomationRun,
  finishAutomationRun,
  instanceId,
  json,
  makeNode,
  nativeCall,
  nativeInvalidParams,
  seedParent,
  selection,
} from "./PeerWorkflow.fixture.ts";

it.live.each(["client", "mcp", "unkeyed-mcp"] as const)(
  "paused linked schedule allows manual runs via %s without resuming",
  (entry) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(descriptorOf("paused586-source", "Source"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
        });
        const b = yield* makeNode(descriptorOf("paused586-destination", "Destination"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
          manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
        });
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("paused586-parent");
        yield* seedParent(a, parent);
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Run once while paused",
          bindToCurrentThread: false,
          schedule: { type: "interval", everyMs: 60_000 },
          clientRequestId: "paused586-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
        const id = receipt.scheduledTaskId;
        yield* b.scheduled.setEnabled({ id, enabled: false });
        const localParent = ThreadId.make("paused586-local-parent");
        if (entry === "unkeyed-mcp") yield* seedParent(b, localParent);
        if (entry === "client") {
          yield* b.scheduled.runNow({ id });
        } else {
          const result = yield* nativeCall(
            entry === "mcp" ? a : b,
            entry === "mcp" ? parent : localParent,
            "run_scheduled_task_now",
            {
              ...(entry === "mcp" ? { environmentId: b.environmentId } : {}),
              taskId: id,
              ...(entry === "mcp" ? { clientRequestId: "paused586-run" } : {}),
            },
          );
          expect(result.isError, json(result)).not.toBe(true);
        }
        expect((yield* b.scheduled.list()).tasks.find((task) => task.id === id)).toMatchObject({
          enabled: false,
          runCount: 1,
          lastRunStatus: "succeeded",
        });
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
);

it.live("automation384: an accepted webhook runs offline and queued work survives disable", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* makeNode(descriptorOf("automation384-source", "Automation source"), "disk", {
        productionKernel: true,
        attachmentRequests: true,
      });
      const root = yield* automationWorkspace;
      const started: Adapter.ProviderAdapterTurnInput[] = [];
      const opened: Adapter.ProviderAdapterOpenSessionInput[] = [];
      const b = yield* makeNode(
        descriptorOf("automation384-destination", "Automation destination"),
        "disk",
        {
          productionKernel: true,
          attachmentRequests: true,
          providerAdapter: automationAdapter(started, opened),
          ownerWorkspace: root,
        },
      );
      yield* linkTo(a.links, b, "full-access");
      const parent = ThreadId.make("automation384-parent");
      yield* seedParent(a, parent);
      const signingRef = "cccccccccccccccccccccccccccccccc";
      yield* Context.get(b.services, Secrets.ServerSecretStore).set(
        `secret-request-${signingRef}`,
        new TextEncoder().encode(
          json({
            projectId: b.project.id,
            value: "ISOLATED_SIGNING_KEY_384",
            savedAt: yield* Clock.currentTimeMillis,
          }),
        ),
      );
      const created = yield* nativeCall(a, parent, "schedule_task", {
        environmentId: b.environmentId,
        projectId: b.project.id,
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        title: "Automation 384 native authority",
        prompt: "Isolated accepted destination work",
        bindToCurrentThread: false,
        schedule: {
          type: "webhook",
          signature: {
            header: "x-isolated-signature",
            encoding: "hex",
            prefix: "sha256=",
            secretRef: SecretRef.make(`secret-ref:${signingRef}`),
          },
        },
        clientRequestId: "automation384-create",
      });
      expect(created.isError, json(created)).not.toBe(true);
      const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
      const task = (yield* b.scheduled.list()).tasks.find(
        (task) => task.id === receipt.scheduledTaskId,
      )!;
      expect(task.webhook?.url).toMatch(/^https:\/\/hooks\.example\.invalid\//);
      yield* a.stopConnections;
      const request = {
        hookId: task.id,
        token: new URL(task.webhook!.url!).pathname.split("/").at(-1)!,
        method: "POST",
        path: "/isolated-384",
        query: "",
        headers: {
          "x-isolated-signature":
            "sha256=4ba717bd166307a688cf02dec392a90be3ce186be07234ff65b1004d64084a30",
        },
        bodyText: "{}",
        body: new TextEncoder().encode("{}"),
        relayDeliveryId: "automation384-delivery",
      };
      const delivered = yield* b.scheduled.triggerWebhook(request);
      const duplicate = yield* b.scheduled.triggerWebhook(request);
      expect(duplicate._tag).toBe("accepted");
      expect(duplicate._tag === "accepted" ? duplicate.outcome : "rejected").toBe("duplicate");
      expect(delivered._tag).toBe("accepted");
      const finished = yield* b.scheduled.subscribeList().pipe(
        Stream.filter((list) =>
          list.tasks.some((entry) => entry.id === task.id && entry.runCount === 1),
        ),
        Stream.runHead,
        Effect.flatMap(Effect.fromOption),
      );
      expect(finished.tasks.find((entry) => entry.id === task.id)?.lastRunStatus).toBe("succeeded");
      const sql = Context.get(b.database, SqlClient.SqlClient);
      const shells = yield* sql<{
        thread_id: string;
      }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${b.project.id}`;
      expect(shells).toHaveLength(1);
      expect(
        (yield* b.threads.getThreadShell(ThreadId.make(shells[0]!.thread_id)))?.linkOrigin,
      ).toEqual(task.linkOrigin);
      const prepared = yield* b.threads
        .streamStoredEventsFrom({
          threadId: ThreadId.make(shells[0]!.thread_id),
          afterSequence: 0,
          eventType: "run.updated",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "run.updated" && stored.event.payload.status !== "preparing",
          ),
          Stream.runHead,
          Effect.flatMap(Effect.fromOption),
        );
      expect(
        prepared.event.type === "run.updated" ? prepared.event.payload.status : "missing",
        json(prepared),
      ).not.toBe("failed");
      const worker = Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2);
      yield* b.threads.dispatch({
        type: "queue.resume",
        threadId: ThreadId.make(shells[0]!.thread_id),
        commandId: CommandId.make("automation384-promote"),
      });
      yield* worker.drain();
      expect(started, json(yield* sql`SELECT * FROM orchestration_v2_effect_outbox`)).toHaveLength(
        1,
      );
      expect(opened).toHaveLength(1);
      const second = yield* b.scheduled.triggerWebhook({
        hookId: task.id,
        token: new URL(task.webhook!.url!).pathname.split("/").at(-1)!,
        method: "POST",
        path: "/isolated-384",
        query: "",
        headers: {
          "x-isolated-signature":
            "sha256=4ba717bd166307a688cf02dec392a90be3ce186be07234ff65b1004d64084a30",
        },
        bodyText: "{}",
        body: new TextEncoder().encode("{}"),
        relayDeliveryId: "automation384-delivery-second",
      });
      expect(second._tag).toBe("accepted");
      yield* b.scheduled.subscribeList().pipe(
        Stream.filter((list) =>
          list.tasks.some((entry) => entry.id === task.id && entry.runCount === 2),
        ),
        Stream.runHead,
        Effect.flatMap(Effect.fromOption),
      );
      const secondShell = (yield* sql<{
        thread_id: string;
      }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${b.project.id} AND thread_id<>${shells[0]!.thread_id}`)[0]!;
      const nextPrepared = yield* b.threads
        .streamStoredEventsFrom({
          threadId: ThreadId.make(secondShell.thread_id),
          afterSequence: 0,
          eventType: "run.updated",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "run.updated" && stored.event.payload.status !== "preparing",
          ),
          Stream.runHead,
          Effect.flatMap(Effect.fromOption),
        );
      expect(
        nextPrepared.event.type === "run.updated" ? nextPrepared.event.payload.status : "missing",
      ).not.toBe("failed");
      expect(
        yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id=${secondShell.thread_id} AND effect_type='provider-turn.start' AND status='pending'`,
      ).toHaveLength(1);
      const reusableCredential = yield* b.registry.issue({
        threadId: ThreadId.make(shells[0]!.thread_id),
        providerInstanceId: instanceId,
      });
      expect(
        yield* b.registry.resolve(
          reusableCredential.config.authorizationHeader.slice("Bearer ".length),
        ),
      ).toBeDefined();
      yield* b.scheduled.setEnabled({ id: task.id, enabled: false });
      yield* b.threads.dispatch({
        type: "queue.resume",
        threadId: ThreadId.make(secondShell.thread_id),
        commandId: CommandId.make("second-promote"),
      });
      yield* worker.drain();
      expect(started).toHaveLength(2);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.merge(NodeServices.layer, layerFixtureHostServices),
        FetchHttpClient.layer,
        ServerSettings.layerTest(),
      ),
    ),
  ),
);

it.live.each(["fresh_session", "continue"] as const)(
  "accepted destination %s schedules bind once and retain authority across fires and normalized saves",
  (threadMode) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(descriptorOf("binding-source", "Binding source"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
        });
        const started: Adapter.ProviderAdapterTurnInput[] = [];
        const opened: Adapter.ProviderAdapterOpenSessionInput[] = [];
        let holdScheduledTurn = false;
        const b = yield* makeNode(
          descriptorOf("binding-destination", "Binding destination"),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: yield* automationWorkspace,
            providerAdapter: automationAdapter(started, opened, (turn, events) =>
              holdScheduledTurn ? Effect.void : automationReply(turn, events, "Scheduled result"),
            ),
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("binding-parent");
        yield* seedParent(a, parent);
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Repeated destination work",
          bindToCurrentThread: false,
          freshSession: true,
          schedule: { type: "interval", everyMs: 60_000 },
          clientRequestId: "binding-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const { scheduledTaskId: id } = yield* decodeAutomationScheduleReceipt(
          created.structuredContent,
        );
        const original = (yield* b.scheduled.list()).tasks.find((task) => task.id === id)!;
        expect(original.linkOrigin?.sessionId).toBe((yield* b.linkedSessions)[0]!.sessionId);
        expect(original.linkOrigin?.access).toBe("full-access");
        if (threadMode === "continue") yield* b.scheduled.upsert({ ...original, threadMode });

        expect(
          (yield* b.scheduled.list()).tasks.find((task) => task.id === id)?.threadId,
        ).toBeNull();
        const fire = Effect.fn("binding.fire")(function* () {
          const result = yield* b.scheduled.runNow({ id });
          expect(result.task.lastRunStatus, result.task.lastRunError ?? "").toBe("succeeded");
          const threadId = result.threadId!;
          const queued = (yield* b.threads.getThreadRecords(threadId, ["runs"])).runs.at(-1)!;
          yield* b.threads.dispatch({
            type: "queue.resume",
            threadId,
            commandId: CommandId.make(`binding-promote:${queued.id}`),
          });
          const run = (yield* b.threads.getThreadRecords(threadId, ["runs"])).runs.at(-1)!;
          const ended = yield* drainAutomationRun(b, threadId, run);
          expect(ended.event.type === "run.updated" && ended.event.payload.status).toBe(
            "completed",
          );
          return threadId;
        });
        const first = yield* fire();
        expect(yield* fire()).toBe(first);
        expect((yield* b.scheduled.list()).tasks.find((task) => task.id === id)?.runCount).toBe(2);
        const stale = yield* b.scheduled.upsert({ ...original, threadId: null, threadMode });
        expect(stale.task.threadId).toBe(first);
        expect(yield* fire()).toBe(first);
        holdScheduledTurn = true;
        yield* b.scheduled.runNow({ id });
        const activeRun = (yield* b.threads.getThreadRecords(first, ["runs"])).runs.at(-1)!;
        yield* b.threads.dispatch({
          type: "queue.resume",
          threadId: first,
          commandId: CommandId.make(`binding-active:${activeRun.id}`),
        });
        yield* awaitAutomationRunning(b, first);
        expect((yield* b.threads.getThreadShell(first))?.activeRunId).toBe(activeRun.id);

        const activeSave = yield* b.scheduled.upsert({ ...original, threadId: null, threadMode });
        expect(activeSave.task.threadId).toBe(first);
        expect((yield* b.scheduled.runNow({ id })).threadId).toBe(first);
        holdScheduledTurn = false;
        const saved = yield* b.scheduled.upsert({ ...stale.task, threadMode: "new_thread" });
        expect(saved.task.threadId).toBeNull();
        const fresh = yield* fire();
        expect(fresh).not.toBe(first);

        yield* b.auth.revokeSession((yield* b.linkedSessions)[0]!.sessionId);
        expect((yield* b.scheduled.runNow({ id })).task.lastRunStatus).toBe("succeeded");
        expect((yield* b.scheduled.list()).tasks.find((task) => task.id === id)?.runCount).toBe(7);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
);

it.live.each(["disable", "edit", "delete"] as const)(
  "automation384-r1: an ordinary local schedule keeps user follow-ups after %s",
  (change) =>
    Effect.scoped(
      Effect.gen(function* () {
        const started: Adapter.ProviderAdapterTurnInput[] = [];
        const opened: Adapter.ProviderAdapterOpenSessionInput[] = [];
        const b = yield* makeNode(descriptorOf("automation384-r1-local", "Local only"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
          ownerWorkspace: yield* automationWorkspace,
          providerAdapter: automationAdapter(started, opened, (turn, events) =>
            automationReply(turn, events, "Local done"),
          ),
          manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
        });
        const definition = {
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Ordinary local",
          prompt: "Local scheduled work",
          enabled: true,
          projectId: b.project.id,
          threadId: null,
          workspaceStrategy: { type: "root" },
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          schedule: { type: "interval", everyMs: 60_000 },
          createdBy: "user",
          creationSource: "web",
        } as const;
        const saved = yield* b.scheduled.upsert(definition);
        if (change === "disable")
          yield* b.scheduled.setEnabled({ id: saved.task.id, enabled: false });
        const manual = yield* b.scheduled.runNow({ id: saved.task.id });
        expect(manual.task.enabled).toBe(change !== "disable");
        expect(manual.task.runCount).toBe(1);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const threadId = ThreadId.make(
          (yield* sql<{
            thread_id: string;
          }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${b.project.id}`)[0]!
            .thread_id,
        );
        const worker = Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2);
        const run = (created: { readonly id: RunId; readonly status: string }) =>
          Effect.gen(function* () {
            if (created.status === "preparing")
              yield* b.threads
                .streamStoredEventsFrom({ threadId, afterSequence: 0, eventType: "run.updated" })
                .pipe(
                  Stream.filter(
                    (event) =>
                      event.event.type === "run.updated" &&
                      event.event.payload.id === created.id &&
                      event.event.payload.status !== "preparing",
                  ),
                  Stream.runHead,
                  Effect.flatMap(Effect.fromOption),
                );
            yield* worker.drain();
            yield* finishAutomationRun(b, threadId, created.id);
          });
        const first = (yield* b.threads.getThreadRecords(threadId, ["runs"])).runs[0]!;
        yield* run(first);
        const follow = (label: string) =>
          Effect.gen(function* () {
            const result = yield* b.threads.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`local-r1-${label}`),
              threadId,
              messageId: MessageId.make(`local-r1-message-${label}`),
              text: "Ordinary local user follow-up",
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
            });
            const created = result.storedEvents.find((event) => event.event.type === "run.created");
            if (created?.event.type !== "run.created")
              return yield* Effect.die("Missing local follow-up run");
            yield* run(created.event.payload);
          });
        yield* follow("control");
        expect(started).toHaveLength(2);
        if (change === "disable")
          yield* b.scheduled.setEnabled({ id: saved.task.id, enabled: false });
        else if (change === "delete") yield* b.scheduled.delete({ id: saved.task.id });
        else yield* b.scheduled.upsert({ ...definition, id: saved.task.id, title: "Local edited" });
        yield* follow("after");
        expect(started).toHaveLength(3);
        expect((yield* b.threads.getThreadShell(threadId))?.linkOrigin).toBeUndefined();
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
);

it.live.each(["disable", "edit", "delete"] as const)(
  "automation384-r2-schedule: a linked schedule's thread keeps its origin and accepts replies after %s",
  (change) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-r2-schedule-source", "Schedule source"),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const started: Adapter.ProviderAdapterTurnInput[] = [];
        const opened: Adapter.ProviderAdapterOpenSessionInput[] = [];
        const b = yield* makeNode(descriptorOf("automation384-r1-local", "Local only"), "disk", {
          productionKernel: true,
          attachmentRequests: true,
          ownerWorkspace: yield* automationWorkspace,
          providerAdapter: automationAdapter(started, opened, (turn, events) =>
            automationReply(turn, events, "Local done"),
          ),
          manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
        });
        const definition = {
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Ordinary local",
          prompt: "Local scheduled work",
          enabled: true,
          projectId: b.project.id,
          threadId: null,
          workspaceStrategy: { type: "root" },
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          schedule: { type: "interval", everyMs: 60_000 },
          createdBy: "user",
          creationSource: "web",
        } as const;
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("automation384-r2-schedule-parent");
        yield* seedParent(a, parent);
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: definition.title,
          prompt: definition.prompt,
          schedule: definition.schedule,
          bindToCurrentThread: false,
          clientRequestId: "automation384-r2-schedule-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
        const task = (yield* b.scheduled.list()).tasks.find(
          (task) => task.id === receipt.scheduledTaskId,
        )!;
        const saved = { task };
        yield* b.scheduled.runNow({ id: saved.task.id });
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const threadId = ThreadId.make(
          (yield* sql<{
            thread_id: string;
          }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${b.project.id}`)[0]!
            .thread_id,
        );
        const worker = Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2);
        const run = (created: { readonly id: RunId; readonly status: string }) =>
          Effect.gen(function* () {
            if (created.status === "preparing")
              yield* b.threads
                .streamStoredEventsFrom({ threadId, afterSequence: 0, eventType: "run.updated" })
                .pipe(
                  Stream.filter(
                    (event) =>
                      event.event.type === "run.updated" &&
                      event.event.payload.id === created.id &&
                      event.event.payload.status !== "preparing",
                  ),
                  Stream.runHead,
                  Effect.flatMap(Effect.fromOption),
                );
            yield* worker.drain();
            yield* finishAutomationRun(b, threadId, created.id);
          });
        const first = (yield* b.threads.getThreadRecords(threadId, ["runs"])).runs[0]!;
        yield* run(first);
        const follow = (label: string) =>
          Effect.gen(function* () {
            const result = yield* b.threads.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`local-r1-${label}`),
              threadId,
              messageId: MessageId.make(`local-r1-message-${label}`),
              text: "Ordinary local user follow-up",
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
            });
            const created = result.storedEvents.find((event) => event.event.type === "run.created");
            if (created?.event.type !== "run.created")
              return yield* Effect.die("Missing local follow-up run");
            yield* run(created.event.payload);
          });
        const origin = (yield* b.threads.getThreadShell(threadId))?.linkOrigin;
        expect(origin?.access).toBe("full-access");
        yield* follow("control");
        expect(started).toHaveLength(2);
        if (change === "disable")
          yield* b.scheduled.setEnabled({ id: saved.task.id, enabled: false });
        else if (change === "delete") yield* b.scheduled.delete({ id: saved.task.id });
        else yield* b.scheduled.upsert({ ...definition, id: saved.task.id, title: "Local edited" });
        yield* follow("after");
        expect(started).toHaveLength(3);
        expect((yield* b.threads.getThreadShell(threadId))?.linkOrigin).toEqual(origin);
        yield* b.auth.revokeSession((yield* b.linkedSessions)[0]!.sessionId);
        yield* follow("after-revocation");
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
);

it.live.each(["schedule_task", "start_spectrum"] as const)(
  "automation384-r1: current negotiated %s reaches its native destination and refuses a narrower link",
  (tool) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-r1-routing-source", "Routing source"),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf("automation384-r1-routing-destination", "Routing destination"),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("automation384-r1-routing-parent");
        yield* seedParent(a, parent);
        const { childId } = yield* delegate(a, b, parent, "automation384-r1-routing-child");
        yield* activate(b, childId);
        const args =
          tool === "schedule_task"
            ? {
                environmentId: b.environmentId,
                projectId: b.project.id,
                purposeIntent: { version: 1, intent: { type: "unscoped" } },
                prompt: "Native routed schedule",
                bindToCurrentThread: false,
                schedule: { type: "interval", everyMs: 60_000 },
              }
            : {
                environmentId: b.environmentId,
                callerThreadId: childId,
                question: "Native routed Spectrum",
                mode: "council",
                colors: [
                  { label: "Blue", selection },
                  { label: "Red", selection },
                ],
              };
        const accepted = yield* nativeCall(a, parent, tool, {
          ...args,
          clientRequestId: "automation384-r1-routing-accepted",
        });
        expect(accepted.isError, json(accepted)).not.toBe(true);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const effects = yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox`;
        yield* linkTo(a.links, b, "auto");
        const refused = yield* nativeCall(a, parent, tool, {
          ...args,
          clientRequestId: "automation384-r1-routing-refused",
        });
        expect(refused.isError, json(refused)).toBe(true);
        expect(yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox`).toEqual(effects);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
);

it.live(
  "automation384-r1: an ordinary local checked run keeps its outcome check after an edit and permits a later user follow-up",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        let checkStarts = 0;
        const spawner = ChildProcessSpawner.make(() =>
          Effect.sync(() => {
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
        const started: Adapter.ProviderAdapterTurnInput[] = [];
        const opened: Adapter.ProviderAdapterOpenSessionInput[] = [];
        const b = yield* makeNode(
          descriptorOf("automation384-r1-local-checked", "Local checked"),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            commandSpawner: spawner,
            ownerWorkspace: yield* automationWorkspace,
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
            providerAdapter: automationAdapter(started, opened, (turn, events) =>
              automationReply(turn, events, "Local checked result"),
            ),
          },
        );
        const parent = ThreadId.make("automation384-r1-local-checked-parent");
        yield* seedParent(b, parent);
        const created = yield* nativeCall(b, parent, "schedule_task", {
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Ordinary local checked work",
          checkCommand: "synthetic-local-r1-check",
          checkReason: "Synthetic external outcome adapter",
          title: "Local checked",
          schedule: { type: "interval", everyMs: 60_000 },
          bindToCurrentThread: false,
          clientRequestId: "automation384-r1-local-checked-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
        expect(checkStarts).toBe(1);
        yield* b.scheduled.runNow({ id: receipt.scheduledTaskId });
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const read = CheckStore.readCheckState(receipt.scheduledTaskId).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.map(Option.fromNullishOr),
          Effect.flatMap(Effect.fromOption),
        );
        const checked = (yield* read).runs.at(-1)!;
        if (checked.threadId === null) return yield* Effect.die("Missing local checked thread");
        const threadId = checked.threadId;
        const nativeRun = (yield* b.threads.getThreadRecords(threadId, ["runs"])).runs.at(-1)!;
        yield* drainAutomationRun(b, threadId, nativeRun);
        const task = (yield* b.scheduled.list()).tasks.find(
          (task) => task.id === receipt.scheduledTaskId,
        )!;
        yield* b.scheduled.upsert({
          ...task,
          title: "Edited while the outcome is pending",
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
        });
        yield* Option.getOrThrow(b.scheduledChecks).reconcile;
        expect(checkStarts).toBe(2);
        const finished = yield* read;
        expect(finished.runs.at(-1)?.stage).toBe("done");
        const follow = yield* b.threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("local-checked-r1-follow"),
          threadId,
          messageId: MessageId.make("local-checked-r1-follow-message"),
          text: "Ordinary user follow-up",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const run = follow.storedEvents.find((event) => event.event.type === "run.created");
        if (run?.event.type !== "run.created")
          return yield* Effect.die("Missing checked-thread follow-up");
        yield* drainAutomationRun(b, threadId, run.event.payload);
        expect((yield* b.threads.getThreadShell(threadId))?.linkOrigin).toBeUndefined();
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
);

it.live(
  "automation384: native restart continuation retains accepted ownership offline after schedule changes",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf("automation384-restart-source", "Restart source"),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const root = yield* automationWorkspace;
        const started: Adapter.ProviderAdapterTurnInput[] = [];
        const opened: Adapter.ProviderAdapterOpenSessionInput[] = [];
        const b = yield* makeNode(
          descriptorOf("automation384-restart-destination", "Restart destination"),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: root,
            providerAdapter: automationAdapter(started, opened),
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* b.fixtureSettings.updateSettings({ continueThreadsAfterServerUpdate: true });
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("automation384-restart-parent");
        yield* seedParent(a, parent);
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Isolated restart work",
          title: "Restart authority",
          bindToCurrentThread: false,
          schedule: { type: "interval", everyMs: 60_000 },
          clientRequestId: "automation384-restart-create",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
        yield* a.stopConnections;
        yield* b.scheduled.runNow({ id: receipt.scheduledTaskId });
        const sql = Context.get(b.database, SqlClient.SqlClient);
        const shell = (yield* sql<{
          thread_id: string;
        }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${b.project.id}`)[0]!;
        const threadId = ThreadId.make(shell.thread_id);
        const prepared = (afterSequence: number) =>
          b.threads
            .streamStoredEventsFrom({ threadId, afterSequence, eventType: "run.updated" })
            .pipe(
              Stream.filter(
                (event) =>
                  event.event.type === "run.updated" && event.event.payload.status !== "preparing",
              ),
              Stream.runHead,
              Effect.flatMap(Effect.fromOption),
            );
        yield* prepared(0);
        const worker = Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2);
        yield* worker.drain();
        expect(started).toHaveLength(1);
        const running = yield* b.threads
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
        const recoveryOwner = Context.getOption(
          b.runtime,
          ProviderRuntimeRecovery.ProviderRuntimeRecoveryService,
        );
        if (Option.isNone(recoveryOwner))
          return yield* Effect.die("The production kernel has no runtime recovery owner");
        const recovery = recoveryOwner.value;
        yield* recovery.reconcile("startup");
        yield* worker.drain();
        yield* prepared(running.sequence);
        yield* worker.drain();
        expect(started).toHaveLength(2);
        const next = started[1]!;
        expect(
          (yield* b.threads.getThreadRecords(threadId, ["runs"])).runs.find(
            (run) => run.id === next.runId,
          )?.restartContinuationOfRunId,
        ).toBe(started[0]!.runId);
        expect(
          (yield* Effect.result(b.registry.issue({ threadId, providerInstanceId: instanceId })))
            ._tag,
        ).toBe("Success");
        yield* b.scheduled.setEnabled({ id: receipt.scheduledTaskId, enabled: false });
        yield* recovery.reconcile("startup");
        yield* worker.drain();
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
);

it.live(
  "automation384: the registered timer runs a pinned command offline and local disable prevents another spawn",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const work = new Map<string, Effect.Effect<void>>();
        const scheduler = Scheduler.Scheduler.of({
          register: <E, R>(name: string, run: Effect.Effect<void, E, R>) =>
            Effect.gen(function* () {
              const context = yield* Effect.context<R>();
              work.set(name, run.pipe(Effect.provideContext(context), Effect.orDie));
            }),
        });
        let starts = 0;
        const spawner = ChildProcessSpawner.make(() =>
          Effect.gen(function* () {
            expect(yield* ScheduleMutation.InAcceptance).toBe(false);
            starts++;
            return ChildProcessSpawner.makeHandle({
              pid: ChildProcessSpawner.ProcessId(384),
              exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(0)),
              exitStatus: Effect.map(Effect.succeed(ChildProcessSpawner.ExitCode(0)), (code) => ({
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
        const a = yield* makeNode(
          descriptorOf("automation384-command-source", "Command source"),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const b = yield* makeNode(
          descriptorOf("automation384-command-destination", "Command destination"),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            commandSpawner: spawner,
            manualScheduler: scheduler,
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make("automation384-command-parent");
        yield* seedParent(a, parent);
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Isolated pinned command",
          command: "isolated-command-384",
          title: "Offline command timer",
          schedule: { type: "interval", everyMs: 60_000 },
          bindToCurrentThread: false,
          clientRequestId: "automation384-command-timer",
        });
        expect(created.isError, json(created)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
        const taskId = receipt.scheduledTaskId;
        yield* a.stopConnections;
        const sql = Context.get(b.database, SqlClient.SqlClient);
        // Set only the clock-owned due slot; the registered timer performs actual admission and spawn.
        yield* sql`UPDATE scheduled_tasks SET next_run_at='2000-01-01T00:00:00.000Z' WHERE task_id=${taskId}`;
        const tick = work.get("scheduled-tasks");
        if (tick === undefined)
          return yield* Effect.die("The actual scheduler did not register its due-work owner");
        yield* tick;
        const completed = yield* b.scheduled.subscribeList().pipe(
          Stream.filter((list) =>
            list.tasks.some(
              (task) =>
                task.id === taskId &&
                task.command?.lastSuccessfulRunId !== null &&
                task.command?.lastSuccessfulRunId !== undefined,
            ),
          ),
          Stream.runHead,
          Effect.flatMap(Effect.fromOption),
        );
        expect(starts).toBe(1);
        expect(completed.tasks.find((task) => task.id === taskId)?.command?.run?.stage).toBe(
          "done",
        );
        yield* b.scheduled.setEnabled({ id: taskId, enabled: false });
        yield* sql`UPDATE scheduled_tasks SET next_run_at='2000-01-02T00:00:00.000Z' WHERE task_id=${taskId}`;
        yield* tick;
        expect(starts).toBe(1);
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          ServerSettings.layerTest(),
        ),
      ),
    ),
);

it.live.each(["browser-off-after", "device-default", "browser-off-nested"] as const)(
  "automation384-r4: destination settings restrict %s tools without blocking local follow-ups",
  (variant) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* makeNode(
          descriptorOf(`probe384r4-${variant}-source`, "Probe source"),
          "disk",
          { productionKernel: true, attachmentRequests: true },
        );
        const started: Adapter.ProviderAdapterTurnInput[] = [];
        const opened: Adapter.ProviderAdapterOpenSessionInput[] = [];
        const b = yield* makeNode(
          descriptorOf(`probe384r4-${variant}-dest`, "Probe destination"),
          "disk",
          {
            productionKernel: true,
            attachmentRequests: true,
            ownerWorkspace: yield* automationWorkspace,
            providerAdapter: automationAdapter(started, opened, (turn, events) =>
              turn.message.text === "R4 nested capture"
                ? Effect.void
                : automationReply(turn, events, "Done"),
            ),
            manualScheduler: Scheduler.Scheduler.of({ register: () => Effect.void }),
          },
        );
        yield* linkTo(a.links, b, "full-access");
        const parent = ThreadId.make(`probe384r4-${variant}-parent`);
        yield* seedParent(a, parent);
        // Interactive-born control under the same link, project and grant.
        const launched = yield* nativeCall(a, parent, "t3_thread_launch", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          title: "Interactive control",
          message: "Wait",
          modelSelection: selection,
          clientRequestId: `probe384r4-${variant}-child`,
        });
        expect(launched.isError, json(launched)).not.toBe(true);
        const child = (yield* decodeLaunchReceipt(launched.structuredContent)).threadId;
        yield* activate(b, child);
        if (variant === "device-default") {
          // Product default for B: agent device access is off.
          yield* b.fixtureSettings.updateSettings({ enableAgentDeviceAccess: false });
        }
        const created = yield* nativeCall(a, parent, "schedule_task", {
          environmentId: b.environmentId,
          projectId: b.project.id,
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Probe schedule",
          prompt: "Scheduled work",
          schedule: { type: "interval", everyMs: 60_000 },
          bindToCurrentThread: false,
          clientRequestId: `probe384r4-${variant}-create`,
        });
        expect(created.isError, json(created)).not.toBe(true);
        const receipt = yield* decodeAutomationScheduleReceipt(created.structuredContent);
        const sql = Context.get(b.database, SqlClient.SqlClient);
        yield* b.scheduled.runNow({ id: receipt.scheduledTaskId });
        let threadId = ThreadId.make(
          (yield* sql<{
            thread_id: string;
          }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${b.project.id} AND thread_id<>${child}`)[0]!
            .thread_id,
        );
        const worker = Context.get(b.runtime, EffectWorker.OrchestrationEffectWorkerV2);
        const run = (target: ThreadId, created: { readonly id: RunId; readonly status: string }) =>
          Effect.gen(function* () {
            if (created.status === "preparing")
              yield* b.threads
                .streamStoredEventsFrom({
                  threadId: target,
                  afterSequence: 0,
                  eventType: "run.updated",
                })
                .pipe(
                  Stream.filter(
                    (event) =>
                      event.event.type === "run.updated" &&
                      event.event.payload.id === created.id &&
                      event.event.payload.status !== "preparing",
                  ),
                  Stream.runHead,
                  Effect.flatMap(Effect.fromOption),
                );
            yield* worker.drain();
            yield* finishAutomationRun(b, target, created.id);
          });
        const first = (yield* b.threads.getThreadRecords(threadId, ["runs"])).runs[0]!;
        yield* run(threadId, first);
        if (variant === "browser-off-nested") {
          yield* b.threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("r4-nested-active"),
            threadId,
            messageId: MessageId.make("r4-nested-active"),
            text: "R4 nested capture",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* awaitAutomationRunning(b, threadId);
          const nested = yield* nativeCall(b, threadId, "schedule_task", {
            projectId: b.project.id,
            purposeIntent: { version: 1, intent: { type: "unscoped" } },
            prompt: "Nested local birth",
            bindToCurrentThread: false,
            schedule: { type: "interval", everyMs: 60_000 },
            clientRequestId: "r4-nested-create",
          });
          expect(nested.isError, json(nested)).not.toBe(true);
          const nestedReceipt = yield* decodeAutomationScheduleReceipt(nested.structuredContent);
          const nestedManual = yield* b.scheduled.runNow({ id: nestedReceipt.scheduledTaskId });
          expect(nestedManual.task.lastRunError, json(nestedManual)).toBeNull();
          yield* worker.drain();
          const nestedRows = yield* sql<{
            thread_id: string;
          }>`SELECT thread_id FROM orchestration_v2_projection_threads WHERE project_id=${b.project.id} AND thread_id<>${child} AND thread_id<>${threadId}`;
          expect(nestedRows).toHaveLength(1);
          threadId = ThreadId.make(nestedRows[0]!.thread_id);
          const created = yield* b.threads
            .streamStoredEventsFrom({ threadId, afterSequence: 0, eventType: "run.created" })
            .pipe(Stream.runHead, Effect.flatMap(Effect.fromOption));
          if (created.event.type !== "run.created")
            return yield* Effect.die("Missing nested native run");
          yield* run(threadId, created.event.payload);
        }
        const follow = (target: ThreadId, label: string) =>
          Effect.gen(function* () {
            const result = yield* b.threads.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`probe384r4-${variant}-${label}`),
              threadId: target,
              messageId: MessageId.make(`probe384r4-${variant}-message-${label}`),
              text: "Ordinary local user follow-up",
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
            });
            const createdRun = result.storedEvents.find(
              (event) => event.event.type === "run.created",
            );
            if (createdRun?.event.type !== "run.created")
              return yield* Effect.die("Missing follow-up run");
            yield* run(target, createdRun.event.payload);
          });
        if (variant !== "device-default") {
          const before = yield* Effect.result(follow(threadId, "before"));
          expect(before._tag).toBe("Success");
          yield* b.fixtureSettings.updateSettings({ enableAgentBrowserAccess: false });
        }
        const startsBefore = started.length;
        const after = yield* Effect.result(follow(threadId, "after"));
        const renamed = yield* nativeCall(a, parent, "t3_thread_update", {
          environmentId: b.environmentId,
          threadId: child,
          action: "rename",
          title: "R4 interactive control",
        });
        expect(renamed.isError, json(renamed)).not.toBe(true);
        if (variant === "device-default") {
          const deniedTool = yield* nativeInvalidParams(b, threadId, "device_commands", {});
          expect(deniedTool.error.message).toMatch(/not found|not available|unknown tool/i);
        } else {
          const deniedTool = yield* nativeCall(b, threadId, "preview_status", {});
          expect(deniedTool.isError, json(deniedTool)).toBe(true);
          expect(json(deniedTool)).toMatch(/browser|preview|capability/i);
        }
        if (variant !== "device-default") {
          yield* b.fixtureSettings.updateSettings({ enableAgentBrowserAccess: true });
          expect((yield* Effect.result(follow(threadId, "restored")))._tag).toBe("Success");
        }
        expect(after._tag).toBe("Success");
        expect(started.length).toBeGreaterThan(startsBefore);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.merge(NodeServices.layer, layerFixtureHostServices),
          FetchHttpClient.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
);
