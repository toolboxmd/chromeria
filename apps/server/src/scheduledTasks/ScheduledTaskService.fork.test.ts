import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import { EventId, ProjectId, ScheduledTaskId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";

import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import * as Deferred from "effect/Deferred";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";
import { makeThread } from "../../testkit/PersistenceFixtures.ts";
import { makeScheduledTaskServiceLayer } from "../../testkit/ScheduledTaskHarness.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as MutationReceipts from "./mutationReceipts.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";

const threadShell = (
  projectId: ProjectId,
  state: { archivedAt?: string | null; deletedAt?: string | null } = {},
) => ({ projectId, archivedAt: null, deletedAt: null, ...state }) as never;

const movedProjectId = ProjectId.make("project:moved");
const seedMoveProjects = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
    VALUES ('project:test', 'Original', '/projects/original', '[]', '1970-01-01', '1970-01-01'),
           (${movedProjectId}, 'Destination', '/projects/destination', '[]', '1970-01-01', '1970-01-01')
  `;
});

const insertRow = (
  sql: SqlClient.SqlClient,
  row: {
    id: string | null;
    next: string | null;
    enabled: number;
    status: string;
    scheduleJson?: string;
    prompt?: string;
  },
  now: string,
) =>
  sql`INSERT INTO scheduled_tasks ${sql.insert({
    task_id: row.id,
    title: "task",
    prompt: row.prompt ?? "Run task",
    enabled: row.enabled,
    schedule_json: row.scheduleJson ?? '{"type":"interval","everyMs":60000}',
    project_id: "project:test",
    thread_id: null,
    workspace_strategy_json: '{"type":"root"}',
    model_selection_json: '{"instanceId":"codex","model":"gpt-5"}',
    runtime_mode: "full-access",
    interaction_mode: "default",
    created_by: "user",
    creation_source: "web",
    created_at: now,
    updated_at: now,
    next_run_at: row.next,
    last_run_at: null,
    last_run_status: row.status,
    last_run_error: null,
    run_count: 0,
  })}`;

// `at` is the fork's one-time trigger; accepted automation wraps either form. Upstream's suite
// covers a plain `runAt`.
it.effect.each([
  { name: "at", schedule: { type: "once", at: "2026-11-01T08:01:00+01:00" }, wrapped: false },
  {
    name: "wrapped runAt",
    schedule: { type: "once", runAt: "2026-11-01T07:01:00.000Z" },
    wrapped: true,
  },
  { name: "wrapped at", schedule: { type: "once", at: "2026-11-01T07:01:00Z" }, wrapped: true },
] as const)("a one-time $name task is removed once its turn completes", ({ schedule, wrapped }) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-11-01T07:00:00.000Z"));
    const sql = yield* SqlClient.SqlClient;
    const projectId = ProjectId.make("project:test");
    const threadId = ThreadId.make("thread:once");
    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const threadManagement = yield* ThreadManagementService.ThreadManagementService;
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const now = yield* DateTime.now;
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("seed:once:thread"),
            type: "thread.created",
            threadId,
            occurredAt: now,
            payload: makeThread(threadId, now, { projectId }),
          },
        ],
      });
      const { task } = yield* service.upsert({
        id: ScheduledTaskId.make("task:once"),
        title: "Release notes",
        prompt: "Draft the release notes",
        enabled: true,
        schedule,
        projectId,
        threadId,
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      });
      if (wrapped) {
        yield* sql`UPDATE scheduled_tasks SET schedule_json = json_object(
          'type', 'destination-automation-v1', 'certificateId', 'certificate:once',
          'schedule', json(schedule_json)) WHERE task_id = ${task.id}`;
      }
      const dispatched = service.subscribeList().pipe(
        Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === task.id)),
        Stream.filter((current) => current?.lastRunStatus === "succeeded"),
        Stream.runHead,
      );
      const removed = service.subscribeList().pipe(
        Stream.filter(({ tasks }) => tasks.every((candidate) => candidate.id !== task.id)),
        Stream.runHead,
      );
      const recorded = yield* Effect.forkChild(dispatched);
      const gone = yield* Effect.forkChild(removed);
      yield* TestClock.adjust("2 minutes");
      // The dispatch alone keeps it: the turn can still fail.
      assert.isNull(Option.getOrThrow(yield* Fiber.join(recorded))?.nextRunAt);
      const { runs } = yield* threadManagement.getThreadRecords(threadId, ["runs"]);
      const run = runs[0]!;
      const completedAt = yield* DateTime.now;
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("seed:once:completed"),
            type: "run.updated",
            threadId,
            occurredAt: completedAt,
            payload: { ...run, status: "completed", completedAt },
          },
        ],
      });
      yield* Fiber.join(gone);
      assert.lengthOf((yield* service.list()).tasks, 0);
    }).pipe(Effect.provide(makeScheduledTaskServiceLayer({ sql })));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("a bound run follows its thread when promotion moves it mid-send", () =>
  Effect.gen(function* () {
    const scratch = ProjectId.make("project:scratch");
    const promoted = ProjectId.make("project:promoted");
    const sends = yield* Ref.make<
      Array<{
        projectId: ProjectId;
        commandId: string;
        messageId: string | undefined;
        text: string;
      }>
    >([]);
    // Saving reads it first. Then the rebind lands, and the promotion commits between the shell
    // read and the retry.
    const shellProjects = yield* Ref.make([promoted, scratch, promoted]);
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            sendToThread: (input) =>
              Ref.updateAndGet(sends, (all) => [
                ...all,
                {
                  projectId: input.projectId,
                  commandId: input.commandId,
                  messageId: input.messageId,
                  text: input.text,
                },
              ]).pipe(
                Effect.flatMap((all) =>
                  all.length < 3
                    ? Effect.fail(
                        new ThreadManagementService.ThreadManagementThreadNotFoundError({
                          projectId: input.projectId,
                          threadId: input.threadId,
                        }),
                      )
                    : Effect.succeed({} as never),
                ),
              ),
            getThreadShell: () =>
              Ref.modify(shellProjects, ([next, ...rest]) => [threadShell(next ?? promoted), rest]),
          }),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Scheduler.layer,
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const threadId = ThreadId.make("thread:promoted-during-run");
      const { task } = yield* service.upsert({
        id: ScheduledTaskId.make("task:promoted-during-run"),
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        title: "Check in",
        prompt: "Check progress",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId: promoted,
        threadId,
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      });

      const result = yield* service.runNow({ id: task.id });

      assert.equal(result.threadId, threadId);
      const attempts = yield* Ref.get(sends);
      assert.deepEqual(
        attempts.map((attempt) => attempt.projectId),
        [promoted, scratch, promoted],
      );
      assert.equal(new Set(attempts.map((attempt) => attempt.commandId)).size, 1);
      assert.equal(new Set(attempts.map((attempt) => attempt.messageId)).size, 1);
      assert.deepEqual(
        attempts.map((attempt) => attempt.text),
        Array(3).fill(task.prompt),
      );
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("a fresh-session task launches one thread, then starts each later run fresh in it", () =>
  Effect.gen(function* () {
    const launches = yield* Ref.make(0);
    const sends = yield* Ref.make<
      Array<{ threadId: ThreadId; freshContext?: boolean; text: string }>
    >([]);
    const initialLaunch = yield* Ref.make<ThreadLaunchService.ThreadLaunchInput | undefined>(
      undefined,
    );
    const messageIds = yield* Ref.make<Array<string>>([]);
    const launched = ThreadId.make("thread:fresh-session-task");
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(BareLaunch.BareLaunch)({}),
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({
            launch: (input) =>
              Ref.set(initialLaunch, input).pipe(
                Effect.andThen(Ref.update(launches, (n) => n + 1)),
                Effect.andThen(
                  Ref.update(messageIds, (all) => [
                    ...all,
                    String(input.initialMessage?.messageId),
                  ]),
                ),
                Effect.as({ threadId: launched, resumed: false } as never),
              ),
          }),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            getThreadShell: () =>
              Effect.succeed({
                deletedAt: null,
                archivedAt: null,
                projectId: ProjectId.make("project:test"),
              } as never),
            sendToThread: (input) =>
              Ref.update(sends, (all) => [
                ...all,
                {
                  threadId: input.threadId,
                  text: input.text,
                  ...(input.freshContext === undefined ? {} : { freshContext: input.freshContext }),
                },
              ]).pipe(
                Effect.andThen(Ref.update(messageIds, (all) => [...all, input.messageId])),
                Effect.as({} as never),
              ),
          }),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Layer.succeed(Scheduler.Scheduler, { register: () => Effect.void }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const input = {
        id: ScheduledTaskId.make("task:fresh-session"),
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        title: "Triage",
        prompt: "Triage new issues",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId: ProjectId.make("project:test"),
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      } as const;
      yield* service.upsert({ ...input, threadMode: "fresh_session" });

      assert.equal((yield* service.runNow({ id: input.id })).threadId, launched);
      const { commandId, initialMessage } = (yield* Ref.get(initialLaunch))!;
      const delivered = initialMessage!.text;
      assert.isTrue(delivered.startsWith(input.prompt + "\n\n"));
      assert.include(delivered, "t3_thread_organize");
      // Outcome writes are fenced by the start time, so a second start at that instant is refused.
      // A keyed run can hold the instant without the local reservation; the refusal leaves it alone.
      const sql = yield* SqlClient.SqlClient;
      // Keep only the provenance that survives event log compaction.
      yield* sql`
        INSERT INTO orchestration_events
          (event_id, command_id, stream_id, event_type, occurred_at, payload_json,
            stream_version, aggregate_kind, actor_kind, metadata_json, application_event_version)
        VALUES ('thread-created', ${commandId}, ${launched}, 'thread.created',
          '1970-01-01T00:00:00Z', '{}', 1, 'thread', 'server', '{}', 2)
      `;
      yield* sql`
        INSERT INTO orchestration_v2_projection_messages
          (message_id, thread_id, role, streaming, created_at, updated_at, payload_json)
        VALUES (${initialMessage!.messageId}, ${launched}, 'user', 0,
          '1970-01-01T00:00:00Z', '1970-01-01T00:00:00Z',
          ${JSON.stringify({ scheduledTaskId: input.id })})
      `;
      yield* sql`UPDATE scheduled_tasks SET last_run_status = 'running' WHERE task_id = ${input.id}`;
      const sameInstant = yield* Effect.flip(service.runNow({ id: input.id }));
      assert.include(sameInstant.message, "already started a run at this instant");
      const held = (yield* service.list()).tasks.find((task) => task.id === input.id)!;
      assert.equal(held.lastRunStatus, "running");
      assert.equal(held.runCount, 1);
      yield* TestClock.adjust(5);
      // A form opened before the first run saves no thread; the binding stays.
      const { task } = yield* service.upsert({
        ...input,
        threadId: null,
        threadMode: "fresh_session",
      });
      assert.equal(task.threadId, launched);
      assert.equal(task.threadMode, "fresh_session");
      assert.equal(task.prompt, input.prompt);
      // A client that predates thread modes sends neither; both stay.
      const legacy = yield* service.upsert({ ...input, threadId: null });
      assert.equal(legacy.task.threadId, launched);
      assert.equal(legacy.task.threadMode, "fresh_session");
      yield* service.runNow({ id: input.id });

      assert.equal(yield* Ref.get(launches), 1);
      assert.deepEqual(yield* Ref.get(sends), [
        { threadId: launched, freshContext: true, text: delivered },
      ]);
      // After the clock steps back to the first run's instant, a Run Now still sends its own message.
      yield* TestClock.setTime(0);
      yield* service.runNow({ id: input.id });
      assert.equal(new Set(yield* Ref.get(messageIds)).size, 3);
      for (const prompt of ["/goal pause", "/compact"]) {
        yield* service.upsert({ ...input, prompt, threadMode: "fresh_session" });
        yield* TestClock.adjust(5);
        yield* service.runNow({ id: input.id });
        assert.equal((yield* Ref.get(sends)).at(-1)?.text, prompt);
      }
      const before = yield* service
        .list()
        .pipe(Effect.map(({ tasks }) => tasks.find((task) => task.id === input.id)!));
      const move = {
        ...input,
        prompt: before.prompt,
        projectId: movedProjectId,
        threadId: launched,
      };
      const rejected = yield* Effect.flip(service.upsert(move));
      assert.include(rejected.message, "destination project was not found in this environment");
      assert.deepEqual((yield* service.list()).tasks, [before]);

      // Its thread stays in the old project, so moving the task leaves it for a new one.
      yield* seedMoveProjects;
      const { task: moved } = yield* service.upsert(move);
      assert.isAbove(Date.parse(moved.updatedAt), Date.parse(before.updatedAt));
      assert.deepEqual(moved, {
        ...before,
        projectId: movedProjectId,
        threadId: null,
        updatedAt: moved.updatedAt,
      });
      yield* TestClock.adjust(5);
      yield* service.runNow({ id: input.id });
      assert.equal((yield* Ref.get(initialLaunch))?.projectId, movedProjectId);
      const unbound = yield* service.upsert({ ...input, threadMode: "new_thread" });
      assert.equal(unbound.task.threadId, null);
      // Clearing the thread keeps the mode, so the next run starts a thread for later runs.
      yield* service.upsert({ ...input, threadId: launched, threadMode: "continue" });
      const cleared = yield* service.upsert({
        ...input,
        threadId: null,
        unbindThread: true,
        threadMode: "continue",
      });
      assert.equal(cleared.task.threadId, null);
      assert.equal(cleared.task.threadMode, "continue");
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect.each(["recreated under the same id", "moved to another project"] as const)(
  "a first run leaves a clean binding after the task is %s",
  (change) =>
    Effect.gen(function* () {
      const launching = yield* Deferred.make<void>();
      const proceed = yield* Deferred.make<void>();
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(BareLaunch.BareLaunch)({}),
            ManagedPolicy.layerTest(),
            Layer.mock(ThreadLaunchService.ThreadLaunchService)({
              launch: () =>
                Deferred.succeed(launching, undefined).pipe(
                  Effect.andThen(Deferred.await(proceed)),
                  Effect.as({
                    threadId: ThreadId.make("thread:old-generation"),
                    resumed: false,
                  } as never),
                ),
            }),
            Layer.mock(ThreadManagementService.ThreadManagementService)({}),
            Layer.mock(SecretRequests.SecretRequests)({}),
            Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
              namedProjectsRoot: "/projects",
              isScratchProject: () => Effect.succeed(false),
            }),
            NodeCrypto.layer,
            Layer.succeed(Scheduler.Scheduler, { register: () => Effect.void }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const input = {
          id: ScheduledTaskId.make("task:recreated-mid-launch"),
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          title: "Triage",
          prompt: "Triage new issues",
          enabled: true,
          schedule: { type: "interval", everyMs: 60_000 },
          projectId: ProjectId.make("project:test"),
          threadMode: "fresh_session",
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
        } as const;
        yield* service.upsert(input);
        const run = yield* Effect.forkChild(service.runNow({ id: input.id }));
        yield* Deferred.await(launching);
        if (change === "recreated under the same id") {
          yield* service.delete({ id: input.id });
          yield* TestClock.adjust("1 second");
          yield* service.upsert(input);
        } else {
          yield* seedMoveProjects;
          const refused = yield* Effect.flip(
            service.upsert({ ...input, projectId: movedProjectId }),
          );
          assert.include(refused.message, "Let the running scheduled task finish");
        }
        yield* Deferred.succeed(proceed, undefined);
        yield* Fiber.await(run);
        if (change === "moved to another project")
          yield* service.upsert({ ...input, projectId: movedProjectId });

        const replacement = (yield* service.list()).tasks.find((task) => task.id === input.id);
        assert.equal(replacement?.threadId, null);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "a task stored before incarnations existed can be deleted with and without a receipt",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = "2026-09-09T12:00:00.000Z";
      for (const id of ["legacy-mcp", "legacy-settings", "current"])
        yield* insertRow(sql, { id, next: null, enabled: 1, status: "never" }, now);
      yield* sql`CREATE TABLE scheduled_task_request_incarnations (task_id TEXT PRIMARY KEY, incarnation TEXT NOT NULL, active_request_id TEXT)`;
      yield* sql`INSERT INTO scheduled_task_request_incarnations VALUES ('current','kept',NULL)`;
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ManagedPolicy.layerTest(),
            Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
            Layer.mock(ThreadManagementService.ThreadManagementService)({}),
            Layer.mock(SecretRequests.SecretRequests)({}),
            Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
              namedProjectsRoot: "/projects",
              isScratchProject: () => Effect.succeed(false),
            }),
            Layer.mock(BareLaunch.BareLaunch)({}),
            NodeCrypto.layer,
            Scheduler.layer,
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const incarnations = yield* sql<{
          task_id: string;
          incarnation: string;
        }>`SELECT task_id,incarnation FROM scheduled_task_request_incarnations ORDER BY task_id`;
        assert.deepEqual(
          incarnations.map((row) => row.task_id),
          ["current", "legacy-mcp", "legacy-settings"],
        );
        assert.equal(incarnations[0]?.incarnation, "kept");
        yield* service.delete({ id: ScheduledTaskId.make("legacy-mcp") }).pipe(
          Effect.provideService(MutationReceipts.CurrentMutation, {
            request: {
              id: "a".repeat(64),
              generation: "generation:1",
              inputDigest: "digest:1",
              clientRequestId: "delete-legacy",
            },
            secret: { type: "none" },
            recheck: Effect.void,
          }),
        );
        yield* service.delete({ id: ScheduledTaskId.make("legacy-settings") });
        assert.deepEqual(
          (yield* service.list()).tasks.map((task) => task.id),
          ["current"],
        );
        const receipts = yield* sql<{
          stage: string;
        }>`SELECT stage FROM scheduled_mutation_receipts WHERE task_id='legacy-mcp'`;
        assert.deepEqual(
          receipts.map((row) => row.stage),
          ["confirmed"],
        );
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);
