import * as ServerConfig from "../config.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import { readScheduledBare } from "../scheduledTasks/bareState.ts";
import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
// oxlint-disable effecttsgo/node-builtin-import -- Fixtures create and inspect temporary files directly.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { GitCommandError } from "@t3tools/contracts/git";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2ServerCommand,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import type { ServerSettingsError } from "@t3tools/contracts/settings";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import type * as PlatformError from "effect/PlatformError";
import type * as Migrator from "effect/sql/Migrator";
import type * as SqlError from "effect/sql/SqlError";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";
import * as Tracer from "effect/Tracer";
import * as TestClock from "effect/testing/TestClock";

import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import type { ProviderAdapter } from "@t3tools/provider-core/server/ProviderAdapter";
import * as Registry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import { continuationAdmission } from "../prism/continuationAdmission.ts";
import * as Prism from "../prism/PrismService.ts";
import { errorFor, recoveryRun } from "../prism/recovery.testkit.ts";
import * as History from "../prism/RecoveryHistory.ts";
import { continuationRunFields } from "../prism/RecoveryHooks.ts";
import * as RecoveryStore from "../prism/RecoveryStore.ts";
import { buildUnavailableProviderSnapshot } from "../provider/unavailableProviderSnapshot.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as Harness from "../../testkit/ProviderReplayHarness.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ProcessRunner } from "../processRunner.ts";
import * as MutationReceipts from "../scheduledTasks/mutationReceipts.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import {
  ScheduledTaskDispatchPolicy,
  type ScheduledTaskDispatchPolicyShape,
} from "./DispatchPolicy.ts";
import { ScheduledTaskSpectra } from "./handoff.ts";
import * as ScheduledTaskChecks from "./ScheduledTaskChecks.ts";
import {
  bindSpectrum,
  ensureSpectraFixture,
  fixtureSpectra,
  reportReceipt,
} from "./spectra.testkit.ts";
import { RECOVERY_DELAYS_MS, type CheckState } from "./state.ts";
import { ensureCheckSchema, readCheckState, writeCheckState } from "./store.ts";

const toJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const instanceId = ProviderInstanceId.make("codex");
const projectId = ProjectId.make("project:checks");
const threadId = ThreadId.make("thread:checks");
const selection = {
  instanceId,
  model: "fixed",
  options: [{ id: "reasoningEffort", value: "high" }],
};
// Committed dispatch only: no provider process ever starts.
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  bareSupport: Effect.succeed({ supported: true as const }),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("These tests prove committed dispatch without a provider process"),
} satisfies ProviderAdapter["Service"];

/** Production wiring of upstream's scheduler with outcome checks, on a real orchestrator. */
type Database = Layer.Layer<
  SqlClient.SqlClient,
  Migrator.MigrationError | PlatformError.PlatformError | SqlError.SqlError
>;

const checkResult = (code: number) => ({
  stdout: "",
  stderr: code === 0 ? "" : "not yet",
  code: code as never,
  timedOut: false,
  stdoutTruncated: false,
  stderrTruncated: false,
  stdoutInvalidUtf8: false,
  stderrInvalidUtf8: false,
});

/** Where a fork dispatch waits once admitted, until the test releases it. */
interface DispatchBarrier {
  readonly admitted: Deferred.Deferred<void>;
  readonly proceed: Deferred.Deferred<void>;
  readonly beforeMark?: boolean;
}

/** Upstream's service with the fork's policy, its admitted dispatches held at a barrier. */
const withDispatchBarrier = (barrier: DispatchBarrier) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const policy = yield* ScheduledTaskDispatchPolicy;
      const hold = Deferred.succeed(barrier.admitted, undefined).pipe(
        Effect.andThen(Deferred.await(barrier.proceed)),
      );
      const held: ScheduledTaskDispatchPolicyShape = {
        ...policy,
        decide: (input) =>
          policy.decide(input).pipe(
            Effect.tap((decision) =>
              decision._tag === "fork" && barrier.beforeMark ? hold : Effect.void,
            ),
            Effect.map((decision) =>
              decision._tag === "fork" && !barrier.beforeMark
                ? { ...decision, dispatch: hold.pipe(Effect.andThen(decision.dispatch)) }
                : decision,
            ),
          ),
      };
      return ScheduledTaskService.layer.pipe(
        Layer.provide(Layer.mock(BareLaunch.BareLaunch)({})),
        Layer.provide(Layer.succeed(ScheduledTaskDispatchPolicy, held)),
      );
    }),
  );

const runtime = (
  database: Database,
  options: {
    /** Each outcome check's exit code; checks fail by default. */
    readonly check?: Effect.Effect<number>;
    readonly spectra?: ReturnType<typeof fixtureSpectra>;
    /** A thread launch built on the real orchestrator; launches die without one. */
    readonly launch?: (services: {
      readonly sink: EventSink.EventSinkV2["Service"];
      readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
    }) => ThreadLaunchService.ThreadLaunchService["Service"]["launch"];
    readonly dispatchBarrier?: DispatchBarrier;
    readonly prism?: Partial<Prism.PrismService["Service"]>;
    readonly routing?: Layer.Layer<
      Prism.PrismService | ProviderRegistry.ProviderRegistry,
      Layer.Error<Database> | ServerSettingsError
    >;
    /** Collects registered scheduler work for the test to run instead of a background timer. */
    readonly workers?: Map<string, Effect.Effect<void>>;
  } = {},
) => {
  const orchestration = Harness.layerWithRegistry(
    { name: "scheduled-task-checks" },
    Registry.layerFromAdapters([adapter]),
    { databaseLayer: database, runEffectWorker: false },
  );
  const dependencies = Layer.mergeAll(
    ManagedPolicy.layerTest().pipe(Layer.provide(NodeCrypto.layer)),
    database,
    orchestration,
    ProjectStore.layer.pipe(Layer.provide(database)),
    options.launch === undefined
      ? Layer.mock(ThreadLaunchService.ThreadLaunchService)({
          launch: () => Effect.die("These tasks post to a bound thread"),
          isNonGitProject: () => Effect.succeed(false),
        })
      : Layer.unwrap(
          Effect.gen(function* () {
            const sink = yield* EventSink.EventSinkV2;
            const orchestrator = yield* Orchestrator.OrchestratorV2;
            return Layer.mock(ThreadLaunchService.ThreadLaunchService)({
              launch: options.launch!({ sink, orchestrator }),
            });
          }),
        ).pipe(Layer.provide(orchestration)),
    Layer.mock(SecretRequests.SecretRequests)({}),
    Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
      namedProjectsRoot: "/projects",
      isScratchProject: () => Effect.succeed(false),
    }),
    Layer.succeed(ProcessRunner, {
      run: () => (options.check ?? Effect.succeed(1)).pipe(Effect.map(checkResult)),
    }),
    // Prism's recovery history and controller tables, as production starts them.
    RecoveryStore.layer.pipe(Layer.provide(database)),
    ...(options.spectra === undefined
      ? []
      : [Layer.succeed(ScheduledTaskSpectra, options.spectra)]),
    NodeCrypto.layer,
    NodeServices.layer,
    options.workers === undefined
      ? Scheduler.layer
      : Layer.succeed(Scheduler.Scheduler, {
          register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
            Effect.gen(function* () {
              const context = yield* Effect.context<R>();
              options.workers!.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
            }),
        }),
    options.routing ??
      Layer.mergeAll(
        Layer.mock(Prism.PrismService)(options.prism ?? {}),
        Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
      ),
    Registry.layerFromAdapters([adapter]),
  );
  return Layer.mergeAll(
    dependencies,
    ScheduledTaskChecks.withOutcomeChecks(
      options.dispatchBarrier === undefined
        ? ScheduledTaskService.layer.pipe(
            Layer.provide(
              BareLaunch.layer.pipe(Layer.provide(Layer.mock(GitWorkflow.GitWorkflowService)({}))),
            ),
          )
        : withDispatchBarrier(options.dispatchBarrier),
    ).pipe(Layer.provide(dependencies)),
  );
};

const createThreadIn = (
  worktreePath: string | null,
  targetThreadId = threadId,
  commandId = CommandId.make("checks:create"),
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId,
      threadId: targetThreadId,
      projectId,
      title: "Checked work",
      modelSelection: selection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath,
      createdBy: "user",
      creationSource: "web",
    });
  });
const createThread = createThreadIn(null);

const insertTask = (input: {
  readonly id: string;
  readonly schedule: unknown;
  readonly next: string | null;
  readonly status?: string;
  readonly createdAt?: string;
  /** Null for a task that launches a new thread per run. */
  readonly threadId?: string | null;
}) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`INSERT INTO scheduled_tasks ${sql.insert({
      task_id: input.id,
      title: "Checked work",
      prompt: "Do the scheduled work",
      enabled: 1,
      schedule_json: toJson(input.schedule),
      project_id: projectId,
      thread_id: input.threadId === undefined ? threadId : input.threadId,
      workspace_strategy_json: '{"type":"root"}',
      model_selection_json: toJson(selection),
      runtime_mode: "full-access",
      interaction_mode: "default",
      created_by: "agent",
      creation_source: "mcp",
      created_at: input.createdAt ?? "2026-10-08T00:00:00.000Z",
      updated_at: "2026-10-08T00:00:00.000Z",
      next_run_at: input.next,
      last_run_at: input.status === "running" ? "2026-10-08T12:00:00.000Z" : null,
      last_run_status: input.status ?? "never",
      last_run_error: null,
      run_count: 0,
    })}`;
  });

const messagesOfThread = (id: ThreadId) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projection = yield* orchestrator.getThreadProjection(id);
    return projection.messages.map((message) => message.id as string);
  });

const messagesOf = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projection = yield* orchestrator.getThreadProjection(threadId);
  return projection.messages.map((message) => message.id as string);
});

/** Waits on the service's own change stream, never on time. */
const awaitTask = (id: string, predicate: (task: ScheduledTask) => boolean) =>
  Effect.gen(function* () {
    const service = yield* ScheduledTaskService.ScheduledTaskService;
    return yield* service.subscribeList().pipe(
      Stream.map((result) => result.tasks.find((entry) => entry.id === id)),
      Stream.filter((task): task is ScheduledTask => task !== undefined && predicate(task)),
      Stream.runHead,
    );
  });

const checkState = (id: string, runs: CheckState["runs"] = []): CheckState => ({
  version: 1,
  taskId: ScheduledTaskId.make(id),
  revision: 0,
  kind: "agent",
  command: null,
  role: null,
  lane: null,
  checks: [
    {
      version: 1,
      command: "test -f done",
      actor: "agent",
      reason: "the work leaves done",
      createdAt: "2026-10-08T00:00:00.000Z",
      revertedFrom: null,
    },
  ],
  runs,
  failureStreak: 0,
  lastError: null,
  lastSuccessfulRunId: null,
});

const tempDatabase = Effect.gen(function* () {
  const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-checks-"));
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true })),
  );
  return SqlitePersistence.layerFromPath(NodePath.join(directory, "chromeria-v2.sqlite")).pipe(
    Layer.provide(NodeServices.layer),
  );
});

/** A fire has settled once its run status left never and running. */
const settled = (task: ScheduledTask) =>
  task.lastRunStatus === "succeeded" || task.lastRunStatus === "failed";

const ONCE_ID = "scheduled-task:once";
const CANONICAL = "2026-10-08T12:00:00.000Z";

it.effect(
  "the production decorator preserves admitted bare reads, explicit denial and old-client edits",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const input = {
          id: ScheduledTaskId.make("scheduled-task:bare-grant"),
          title: "Bare grant",
          purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
          prompt: "Read the named file",
          enabled: false,
          projectId,
          threadId: null,
          workspaceStrategy: { type: "root" as const },
          modelSelection: selection,
          runtimeMode: "approval-required" as const,
          interactionMode: "default" as const,
          schedule: { type: "interval" as const, everyMs: 60_000 },
          bare: { additions: [{ type: "file" as const, path: "/outside-project/input.txt" }] },
        };
        const grant = { type: "roots" as const, roots: ["/outside-project"] };
        yield* service.upsert(input, { bareReadGrant: grant });
        assert.deepEqual((yield* readScheduledBare(input.id))?.readGrant, grant);

        const { bare: _bare, ...oldForm } = input;
        yield* service.upsert(
          { ...oldForm, title: "Edited by an older client", requireExisting: true },
          { bareReadGrant: { type: "none" } },
        );
        assert.deepEqual((yield* readScheduledBare(input.id))?.readGrant, grant);
        assert.deepEqual((yield* service.list()).tasks[0]?.bare, input.bare);

        const denied = yield* service
          .upsert(input, { bareReadGrant: { type: "none" } })
          .pipe(Effect.flip);
        assert.include(denied.message, "filesystem:read");
        assert.deepEqual((yield* readScheduledBare(input.id))?.readGrant, grant);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "an overdue one-shot fires once through real dispatch; a replay with another offset and a restart send nothing more",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL) + 2 * 3_600_000);
      // The bound thread exists before the slot passes.
      yield* createThread.pipe(Effect.provide(runtime(database)), Effect.scoped);
      // The slot passed while the server was off, so the task is already due when it starts.
      yield* insertTask({
        id: ONCE_ID,
        schedule: { type: "once", at: "2026-10-08T14:00:00+02:00" },
        next: CANONICAL,
      }).pipe(Effect.provide(database));
      // First server: it fires once on its first poll.
      yield* Effect.gen(function* () {
        const fired = yield* awaitTask(ONCE_ID, settled).pipe(Effect.forkScoped);
        yield* TestClock.adjust("6 seconds");
        const task = yield* Fiber.join(fired);
        assert.deepEqual(
          Option.map(task, (entry) => [entry.lastRunStatus, entry.lastRunError]),
          Option.some(["succeeded", null]),
        );
        assert.deepEqual(yield* messagesOf, [
          `scheduled-task-message:${ONCE_ID}:once:${CANONICAL}`,
        ]);
        const sql = yield* SqlClient.SqlClient;
        const [row] = yield* sql<{ next_run_at: string | null }>`
          SELECT next_run_at FROM scheduled_tasks WHERE task_id = ${ONCE_ID}`;
        assert.isNull(row?.next_run_at ?? null);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
      // A lost completion replays the same slot after a restart, written with an equivalent offset.
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`UPDATE scheduled_tasks
          SET next_run_at = ${CANONICAL}, last_run_status = 'never',
              schedule_json = ${toJson({ type: "once", at: "2026-10-08T12:00:00Z" })}
          WHERE task_id = ${ONCE_ID}`;
      }).pipe(Effect.provide(database));
      yield* Effect.gen(function* () {
        const replayed = yield* awaitTask(ONCE_ID, (entry) => entry.runCount === 2).pipe(
          Effect.forkScoped,
        );
        yield* TestClock.adjust("6 seconds");
        yield* Fiber.join(replayed);
        // The same instant is the same command: the orchestrator's receipt keeps it to one message.
        assert.deepEqual(yield* messagesOf, [
          `scheduled-task-message:${ONCE_ID}:once:${CANONICAL}`,
        ]);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
      // Second server on the same database: only the control task is due, inserted while it is off.
      yield* insertTask({
        id: "scheduled-task:control",
        schedule: { type: "interval", everyMs: 3_600_000 },
        next: CANONICAL,
      }).pipe(Effect.provide(database));
      yield* Effect.gen(function* () {
        const control = yield* awaitTask("scheduled-task:control", settled).pipe(Effect.forkScoped);
        yield* TestClock.adjust("6 seconds");
        assert.deepEqual(
          Option.map(yield* Fiber.join(control), (entry) => [
            entry.lastRunStatus,
            entry.lastRunError,
          ]),
          Option.some(["succeeded", null]),
        );
        const messages = yield* messagesOf;
        assert.equal(
          messages.filter((id) => id.includes(":once:")).length,
          1,
          "the one-shot never fires again",
        );
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "a checked fire records its send before upstream marks it running; after a crash the recorded send lands once",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = "scheduled-task:checked";
      const runId = `${id}:${CANONICAL}`;
      const commandId = `scheduled-task-check:${runId}:0`;
      const messageId = `scheduled-task-check-message:${runId}:0`;
      // What the policy records before dispatch, with the server dying right after.
      yield* Effect.gen(function* () {
        yield* createThread;
        yield* insertTask({
          id,
          schedule: { type: "interval", everyMs: 3_600_000 },
          next: CANONICAL,
          status: "running",
        });
        yield* writeCheckState(
          null,
          checkState(id, [
            {
              id: runId,
              slot: CANONICAL,
              checkVersion: 1,
              threadId,
              checkCwd: null,
              stage: "running",
              attempt: 0,
              retryAt: null,
              hasWork: false,
              sends: [
                {
                  index: 0,
                  commandId: CommandId.make(commandId),
                  messageId: messageId as never,
                  kind: "start",
                  createdAt: CANONICAL,
                  payload: {
                    text: "Pinned text from before the crash",
                    modelSelection: null,
                    launch: null,
                    projectId,
                  },
                },
              ],
              error: null,
              check: null,
            },
          ]),
        );
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
      // Restart: upstream releases its stuck row; the checked run resends its own send.
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        // The task row is edited after the crash; the resend still carries the pinned text.
        yield* sql`UPDATE scheduled_tasks SET prompt = 'An edited prompt' WHERE task_id = ${id}`;
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* checks.reconcile;
        yield* checks.reconcile;
        yield* checks.reconcile;
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(
          projection.messages.map((message) => message.id as string),
          [messageId],
        );
        assert.equal(projection.messages[0]?.text, "Pinned text from before the crash");
        assert.equal(projection.messages[0]?.scheduledTaskId, id);
        assert.equal(projection.messages[0]?.creationSource, "server");
        // The run keeps the thread's stored model and effort.
        assert.deepEqual(projection.runs[0]?.modelSelection, selection);
        const [row] = yield* sql<{ last_run_status: string; last_run_error: string | null }>`
          SELECT last_run_status, last_run_error FROM scheduled_tasks WHERE task_id = ${id}`;
        assert.equal(row?.last_run_status, "failed");
        // The read model reports the checked run, not upstream's interrupted dispatch.
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const listed = (yield* service.list()).tasks.find((task) => task.id === id);
        assert.equal(listed?.lastRunStatus, "running");
        assert.equal(listed?.outcomeCheck?.run?.stage, "running");
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "scheduled fires skip an unfinished checked run and Run now does not queue behind a busy thread",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      yield* Effect.gen(function* () {
        const id = "scheduled-task:busy";
        yield* createThread;
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        yield* writeCheckState(null, checkState(id));
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        // Run now starts a checked run; its message is the thread's active turn.
        const started = yield* service.runNow({ id: ScheduledTaskId.make(id) });
        assert.equal(started.task.lastRunStatus, "running");
        assert.equal((yield* messagesOf).length, 1);
        // A due slot meanwhile is consumed without a run or a message.
        const sql = yield* SqlClient.SqlClient;
        yield* sql`UPDATE scheduled_tasks SET next_run_at = ${CANONICAL} WHERE task_id = ${id}`;
        const skipped = yield* awaitTask(
          id,
          (task) => task.nextRunAt !== null && task.nextRunAt > CANONICAL,
        ).pipe(Effect.forkScoped);
        yield* TestClock.adjust("6 seconds");
        yield* Fiber.join(skipped);
        assert.equal((yield* messagesOf).length, 1);
        // A keyed run can hold the row as running without this process's reservation.
        yield* sql`UPDATE scheduled_tasks SET last_run_status = 'running' WHERE task_id = ${id}`;
        const refused = yield* Effect.exit(service.runNow({ id: ScheduledTaskId.make(id) }));
        assert.isTrue(Exit.isFailure(refused));
        assert.include(String(refused), "unfinished work");
        // A start refused before it marked the task running leaves the holder's row alone.
        const [held] = yield* sql<{
          last_run_status: string;
          run_count: number;
        }>`SELECT last_run_status, run_count FROM scheduled_tasks WHERE task_id = ${id}`;
        assert.deepEqual(
          { status: held?.last_run_status, runCount: held?.run_count },
          { status: "running", runCount: started.task.runCount },
        );
        // Even a needs-you run is not resumed while its thread still has an active turn.
        const state = (yield* readCheckState(ScheduledTaskId.make(id)))!;
        yield* writeCheckState(state, {
          ...state,
          runs: state.runs.map((run) => ({ ...run, stage: "needs-you", error: "gave up" })),
        });
        const busy = yield* Effect.exit(service.runNow({ id: ScheduledTaskId.make(id) }));
        assert.isTrue(Exit.isFailure(busy));
        assert.include(String(busy), "busy or waiting on you");
        assert.equal((yield* messagesOf).length, 1);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

const runEvent = (
  type: "run.created" | "run.updated",
  payload: OrchestrationV2Run,
  suffix: string,
): OrchestrationV2DomainEvent => ({
  id: EventId.make(`event:${suffix}`),
  type,
  threadId: payload.threadId,
  occurredAt: payload.requestedAt,
  payload,
});

const persist = (
  id: string,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  targetThreadId = threadId,
) =>
  Effect.gen(function* () {
    yield* (yield* EventSink.EventSinkV2).commitCommand({
      commandId: CommandId.make(id),
      commandType: "fixture",
      threadId: targetThreadId,
      acceptedAt: recoveryRun.requestedAt,
      events,
      effects: [],
    });
  });

/** A run on the checked thread, recorded as the orchestrator records it. */
const threadRun = (
  id: string,
  userMessageId: string,
  status: OrchestrationV2Run["status"],
  ordinal = 1,
) =>
  ({
    ...recoveryRun,
    id: RunId.make(id),
    ordinal,
    threadId,
    providerInstanceId: instanceId,
    modelSelection: selection,
    userMessageId: MessageId.make(userMessageId),
    status,
  }) satisfies OrchestrationV2Run;

/** A checked run whose one send started the given run. */
const sentRun = (id: string, messageId: string): CheckState["runs"][number] => ({
  id,
  slot: CANONICAL,
  checkVersion: 1,
  threadId,
  checkCwd: null,
  stage: "running",
  attempt: 0,
  retryAt: null,
  hasWork: true,
  sends: [
    {
      index: 0,
      commandId: CommandId.make(`scheduled-task-check:${id}:0`),
      messageId: MessageId.make(messageId),
      kind: "start",
      createdAt: CANONICAL,
    },
  ],
  error: null,
  check: null,
});

const runOf = (id: string) =>
  readCheckState(ScheduledTaskId.make(id)).pipe(Effect.map((state) => state!.runs[0]!));

it.effect.each(["interrupted", "cancelled", "completed"] as const)(
  "a checked run stopped in the app whose turn was %s reports that it was stopped, and Run now starts a new run",
  (status) =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      yield* Effect.gen(function* () {
        const id = ScheduledTaskId.make("scheduled-task:stopped");
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* ensureSpectraFixture;
        yield* createThreadIn(NodeOS.tmpdir());
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        yield* writeCheckState(null, checkState(id));
        yield* service.runNow({ id });
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const started = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("stopped:follow-up"),
          messageId: MessageId.make("message:follow-up"),
          threadId,
          text: "Then do this",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        // Its Spectrum has a report that is not delivered yet.
        yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: (yield* runOf(id)).id,
          status: "settled",
          report: "held",
        });
        // The app's Stop button, which also retires the thread and holds the follow-up.
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stopped:stop"),
          threadId,
          runId: started.id,
          holdQueue: true,
        });
        // A started turn keeps running until its provider ends it; the scheduler may look meanwhile.
        const stopped = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
        yield* persist("stopped:ending", [
          runEvent("run.updated", { ...stopped, status: "running", completedAt: null }, "ending"),
        ]);
        yield* checks.reconcile;
        assert.equal((yield* runOf(id)).stage, "running");
        yield* persist("stopped:end", [
          runEvent(
            "run.updated",
            { ...stopped, status, completedAt: recoveryRun.completedAt },
            "stopped",
          ),
        ]);
        // No effect worker runs here; settle the capture Stop queued for the starting run.
        yield* (yield* SqlClient.SqlClient)`
          UPDATE orchestration_v2_effect_outbox
          SET status = 'succeeded'
          WHERE effect_id = ${`effect:checkpoint.capture:${started.id}`}
        `;
        yield* checks.reconcile;
        const task = (yield* service.list()).tasks.find((entry) => entry.id === id);
        assert.equal(task?.lastRunStatus, "failed");
        assert.equal(task?.lastRunError, "The run was stopped before its outcome check passed.");
        // The stopped agent is never asked to continue.
        yield* TestClock.adjust("59 minutes");
        yield* checks.reconcile;
        assert.equal((yield* messagesOf).length, 2);
        yield* service.runNow({ id });
        const restarted = (yield* orchestrator.getThreadProjection(threadId)).runs;
        // It starts at once: the stopped thread's queue does not hold it.
        assert.deepEqual(
          restarted.map((run) => run.status),
          [status, "queued", "starting"],
        );
        assert.deepEqual(
          (yield* readCheckState(id))!.runs.map((run) => run.stage),
          ["done", "running"],
        );
      }).pipe(
        Effect.provide(runtime(database, { check: Effect.succeed(1), spectra: fixtureSpectra() })),
        Effect.scoped,
      );
    }).pipe(Effect.scoped),
);

it.effect.each([true, false])(
  "a Spectrum report turn only settles its scheduler-owned thread when the final check passes (%s)",
  (passes) =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      const worktree = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-checks-wt-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(worktree, { recursive: true, force: true })),
      );
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = ScheduledTaskId.make("scheduled-task:settlement-after-report");
      const schedulerRunId = `${id}:${CANONICAL}`;
      const ownedThread = ThreadId.make(`scheduled-run:${schedulerRunId}`);
      const sentMessage = `scheduled-task-check-message:${schedulerRunId}:0`;
      const reportId = "settlement-proof";
      const primary = {
        ...threadRun("run:settlement:checked", sentMessage, "completed"),
        threadId: ownedThread,
      };
      const report = {
        ...threadRun("run:settlement:report", `report-message:${reportId}`, "completed", 2),
        threadId: ownedThread,
      };
      yield* Effect.gen(function* () {
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const scheduler = yield* ScheduledTaskService.ScheduledTaskService;
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        const gateReached = yield* Deferred.make<void>();
        yield* ensureSpectraFixture;
        yield* createThreadIn(worktree, ownedThread);
        yield* insertTask({
          id,
          schedule: { type: "interval", everyMs: 3_600_000 },
          next: null,
          threadId: null,
        });
        yield* writeCheckState(
          null,
          checkState(id, [
            {
              ...sentRun(schedulerRunId, sentMessage),
              threadId: ownedThread,
              attempt: RECOVERY_DELAYS_MS.length,
            },
          ]),
        );
        yield* bindSpectrum({
          callerThreadId: ownedThread,
          schedulerRunId,
          status: "settled",
          report: reportId,
        });
        yield* reportReceipt(ownedThread, reportId, "accepted");
        yield* persist(
          "settlement:work-and-report",
          [
            runEvent("run.created", primary, "settlement:work"),
            runEvent("run.created", report, "settlement:report"),
          ],
          ownedThread,
        );
        const settlement = yield* threads
          .closeAfterRun({
            action: "settle",
            projectId,
            threadId: ownedThread,
            runId: report.id,
            allowSettlement: Deferred.succeed(gateReached, undefined).pipe(
              Effect.andThen(scheduler.awaitCheckedRunPass!(ownedThread)),
            ),
          })
          .pipe(Effect.forkChild);
        yield* Deferred.await(gateReached);
        assert.notEqual((yield* threads.getThreadShell(ownedThread))?.settledOverride, "settled");
        yield* checks.reconcile;
        assert.equal((yield* runOf(id)).stage, passes ? "done" : "needs-you");
        yield* Fiber.join(settlement);
        assert.equal(
          (yield* threads.getThreadShell(ownedThread))?.settledOverride === "settled",
          passes,
        );
      }).pipe(
        Effect.provide(
          runtime(database, { check: Effect.succeed(passes ? 0 : 1), spectra: fixtureSpectra() }),
        ),
        Effect.scoped,
      );
    }).pipe(Effect.scoped),
);

it.effect(
  "a pass never settles when recovery resumes the run's work during its check, and settles once that work completes",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      const worktree = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-checks-wt-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(worktree, { recursive: true, force: true })),
      );
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = "scheduled-task:race";
      const runId = `${id}:${CANONICAL}`;
      const sentMessage = `scheduled-task-check-message:${runId}:0`;
      // What happens while a check runs; the check passes either way.
      let duringCheck: Effect.Effect<void> = Effect.void;
      const check = Effect.suspend(() => duringCheck).pipe(Effect.as(0));
      yield* Effect.gen(function* () {
        yield* createThreadIn(worktree);
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        // The scheduler's send started a run that failed, and recovery concluded.
        const source = threadRun("run:race:source", sentMessage, "failed");
        yield* persist("race:source", [
          runEvent("run.created", source, "race:source"),
          {
            id: EventId.make("event:race:failure"),
            type: "turn-item.updated",
            threadId,
            occurredAt: source.requestedAt,
            payload: errorFor(source),
          },
        ]);
        yield* History.writeRecoveryOutcome({
          sourceRunId: source.id,
          threadId,
          status: "decided",
          outcome: "not_retryable",
          reason: "non_mcp",
        });
        yield* writeCheckState(null, checkState(id, [sentRun(runId, sentMessage)]));
        // While the check runs, recovery admits a continuation of that failed run.
        const command: OrchestrationV2ServerCommand = {
          type: "message.dispatch",
          commandId: CommandId.make("race:retry"),
          messageId: MessageId.make("race:retry:message"),
          threadId,
          forkPrismRetryOfRunId: source.id,
          text: "Continue",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "system",
          creationSource: "server",
        };
        const successor: OrchestrationV2Run = {
          ...source,
          ...continuationRunFields(command),
          id: RunId.make("run:race:successor"),
          ordinal: 2,
          userMessageId: command.messageId,
          status: "running",
          completedAt: null,
        };
        const admitted = [runEvent("run.created", successor, "race:successor")];
        const sink = yield* EventSink.EventSinkV2;
        duringCheck = sink
          .commitCommand({
            commandId: command.commandId,
            commandType: command.type,
            threadId,
            acceptedAt: source.requestedAt,
            events: admitted,
            effects: [],
            forkPlans: [continuationAdmission(command, admitted)!],
          })
          .pipe(
            Effect.andThen(
              Effect.sync(() => {
                duringCheck = Effect.void;
              }),
            ),
            Effect.orDie,
          );
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* checks.reconcile;
        // The settle transaction saw the resumed work and wrote nothing.
        const resumed = yield* runOf(id);
        assert.equal(resumed.stage, "running");
        assert.isNull(resumed.check);
        assert.notEqual(resumed.awaitingReports, true);
        // While the continuation runs, the check is not run again.
        yield* checks.reconcile;
        assert.equal((yield* runOf(id)).stage, "running");
        yield* persist("race:successor:completed", [
          runEvent(
            "run.updated",
            { ...successor, status: "completed", completedAt: source.completedAt },
            "race:successor:completed",
          ),
        ]);
        yield* checks.reconcile;
        const done = yield* runOf(id);
        assert.equal(done.stage, "done");
        assert.isTrue(done.check?.passed === true);
      }).pipe(Effect.provide(runtime(database, { check })), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "a passed check waits for its bound report, a report that needs you makes the run need you, and the user's abandonment lets the check decide",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      const worktree = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-checks-wt-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(worktree, { recursive: true, force: true })),
      );
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = "scheduled-task:reports";
      const runId = `${id}:${CANONICAL}`;
      const sentMessage = `scheduled-task-check-message:${runId}:0`;
      const reason = "Spectrum could not deliver its report after 3 attempts";
      const needsYou = new Map<string, string>();
      yield* Effect.gen(function* () {
        yield* ensureSpectraFixture;
        yield* createThreadIn(worktree);
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        // The scheduler's own work completed.
        yield* persist("reports:work", [
          runEvent("run.created", threadRun("run:reports:work", sentMessage, "completed"), "work"),
        ]);
        yield* writeCheckState(null, checkState(id, [sentRun(runId, sentMessage)]));
        // A Spectrum the run started is still deliberating.
        const spectrum = yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "active",
        });
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        yield* checks.reconcile;
        const waiting = yield* runOf(id);
        assert.equal(waiting.stage, "running");
        assert.isTrue(waiting.awaitingReports === true);
        // Its report's last attempt failed and recovery concluded: Spectrum will not try again.
        yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "settled",
          report: "a3",
          spectrumThreadId: spectrum,
        });
        yield* reportReceipt(threadId, "a3", "accepted");
        const report = threadRun("run:reports:a3", "report-message:a3", "failed", 2);
        yield* persist("reports:a3", [runEvent("run.created", report, "a3")]);
        yield* History.writeRecoveryOutcome({
          sourceRunId: report.id,
          threadId,
          status: "decided",
          outcome: "not_retryable",
          reason: "non_mcp",
        });
        needsYou.set("report:a3", reason);
        yield* checks.reconcile;
        const needs = yield* runOf(id);
        assert.equal(needs.stage, "needs-you");
        assert.equal(needs.error, `Spectrum report: ${reason}`);
        const listed = (yield* service.list()).tasks.find((task) => task.id === id);
        assert.equal(listed?.outcomeCheck?.run?.stage, "needs-you");
        assert.equal(listed?.lastRunError, `Needs you: Spectrum report: ${reason}`);
        // Run now while the report still needs you is refused, and nothing is sent.
        const before = (yield* messagesOf).length;
        const refused = yield* Effect.exit(service.runNow({ id: ScheduledTaskId.make(id) }));
        assert.isTrue(Exit.isFailure(refused));
        assert.include(String(refused), "The Spectrum report still needs you");
        // The user abandons that report; Run now resumes without messaging the agent.
        yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "settled",
          report: "a3",
          abandoned: "a3",
          spectrumThreadId: spectrum,
        });
        yield* service.runNow({ id: ScheduledTaskId.make(id) });
        assert.equal((yield* runOf(id)).stage, "running");
        yield* checks.reconcile;
        assert.equal((yield* runOf(id)).stage, "done");
        assert.equal((yield* messagesOf).length, before);
      }).pipe(
        Effect.provide(
          runtime(database, { check: Effect.succeed(0), spectra: fixtureSpectra(needsYou) }),
        ),
        Effect.scoped,
      );
    }).pipe(Effect.scoped),
);

it.effect(
  "a report that needs you before any passing check makes the run need you without running the failing check",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      const worktree = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-checks-wt-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(worktree, { recursive: true, force: true })),
      );
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = "scheduled-task:early-report";
      const runId = `${id}:${CANONICAL}`;
      const sentMessage = `scheduled-task-check-message:${runId}:0`;
      const reason = "The Spectrum report run failed and will not be retried";
      let checksRun = 0;
      // The check would fail, so a check would lead to a retry.
      const check = Effect.sync(() => {
        checksRun += 1;
        return 1;
      });
      yield* Effect.gen(function* () {
        yield* ensureSpectraFixture;
        yield* createThreadIn(worktree);
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        // The scheduler's own work ended idle, with no check run yet.
        yield* persist("early:work", [
          runEvent("run.created", threadRun("run:early:work", sentMessage, "completed"), "work"),
        ]);
        yield* writeCheckState(null, checkState(id, [sentRun(runId, sentMessage)]));
        yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "settled",
          report: "early",
        });
        yield* reportReceipt(threadId, "early", "accepted");
        yield* persist("early:report", [
          runEvent(
            "run.created",
            threadRun("run:early:report", "report-message:early", "failed", 2),
            "report",
          ),
        ]);
        const before = (yield* messagesOf).length;
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* checks.reconcile;
        const needs = (yield* readCheckState(ScheduledTaskId.make(id)))!.runs[0]!;
        assert.equal(needs.stage, "needs-you");
        assert.equal(needs.error, `Spectrum report: ${reason}`);
        assert.equal(needs.attempt, 0);
        assert.equal(checksRun, 0, "the failing check never ran");
        yield* checks.reconcile;
        assert.equal(checksRun, 0);
        assert.equal((yield* messagesOf).length, before, "nothing was resent");
      }).pipe(
        Effect.provide(
          runtime(database, {
            check,
            spectra: fixtureSpectra(new Map([["report:early", reason]])),
          }),
        ),
        Effect.scoped,
      );
    }).pipe(Effect.scoped),
);

it.effect(
  "after a crash, a recorded retry send is never redelivered over a report that needs you",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      const worktree = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-checks-wt-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(worktree, { recursive: true, force: true })),
      );
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = "scheduled-task:crash-report";
      const runId = `${id}:${CANONICAL}`;
      const firstMessage = `scheduled-task-check-message:${runId}:0`;
      const retryMessage = `scheduled-task-check-message:${runId}:1`;
      const reason = "Spectrum could not deliver its report after 3 attempts";
      let checksRun = 0;
      const check = Effect.sync(() => {
        checksRun += 1;
        return 1;
      });
      const spectra = fixtureSpectra(new Map([["report:crash", reason]]));
      // Before the crash: the first send's run started a Spectrum and ended; a failed
      // check recorded a retry send that was never submitted.
      yield* Effect.gen(function* () {
        yield* ensureSpectraFixture;
        yield* createThreadIn(worktree);
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        yield* persist("crash:work", [
          runEvent("run.created", threadRun("run:crash:work", firstMessage, "completed"), "work"),
        ]);
        const first = sentRun(runId, firstMessage);
        yield* writeCheckState(
          null,
          checkState(id, [
            {
              ...first,
              attempt: 1,
              sends: [
                ...first.sends,
                {
                  index: 1,
                  commandId: CommandId.make(`scheduled-task-check:${runId}:1`),
                  messageId: MessageId.make(retryMessage),
                  kind: "continue",
                  createdAt: CANONICAL,
                  payload: {
                    text: "Keep working: the check still fails.",
                    modelSelection: null,
                    launch: null,
                    projectId,
                  },
                },
              ],
            },
          ]),
        );
        yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "settled",
          report: "crash",
        });
        yield* reportReceipt(threadId, "crash", "accepted");
        yield* persist("crash:report", [
          runEvent(
            "run.created",
            threadRun("run:crash:report", "report-message:crash", "failed", 2),
            "report",
          ),
        ]);
      }).pipe(Effect.provide(runtime(database, { check, spectra })), Effect.scoped);
      // Restart: the report needs you, so the run does; the recorded send stays unsent.
      yield* Effect.gen(function* () {
        const before = yield* messagesOf;
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* checks.reconcile;
        yield* checks.reconcile;
        const needs = (yield* readCheckState(ScheduledTaskId.make(id)))!.runs[0]!;
        assert.equal(needs.stage, "needs-you");
        assert.equal(needs.error, `Spectrum report: ${reason}`);
        assert.equal(checksRun, 0, "no check ran");
        const after = yield* messagesOf;
        assert.deepEqual(after, before);
        assert.notInclude(after, retryMessage);
      }).pipe(Effect.provide(runtime(database, { check, spectra })), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "an extended fixed_time late after downtime fires once for its latest slot, and a restart sends nothing more",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      const id = "scheduled-task:hourly";
      // Down from before 09:00 until 11:40: the 09, 10 and 11 slots passed, more than ten minutes ago.
      yield* TestClock.setTime(Date.parse("2026-10-08T11:40:00.000Z"));
      yield* createThread.pipe(Effect.provide(runtime(database)), Effect.scoped);
      const schedule = {
        type: "fixed_time",
        timeOfDay: "09:00",
        extraTimes: ["10:00", "11:00", "12:00"],
        timeZone: "UTC",
      };
      yield* insertTask({ id, schedule, next: "2026-10-08T09:00:00.000Z" }).pipe(
        Effect.provide(database),
      );
      const latest = `scheduled-task-message:${id}:weekly:2026-10-08T11:00:00.000Z`;
      const nextRunAt = Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const [row] = yield* sql<{ next_run_at: string | null }>`
          SELECT next_run_at FROM scheduled_tasks WHERE task_id = ${id}`;
        return row?.next_run_at ?? null;
      });
      yield* Effect.gen(function* () {
        const fired = yield* awaitTask(id, settled).pipe(Effect.forkScoped);
        yield* TestClock.adjust("6 seconds");
        assert.deepEqual(
          Option.map(yield* Fiber.join(fired), (entry) => [entry.lastRunStatus, entry.runCount]),
          Option.some(["succeeded", 1]),
        );
        assert.deepEqual(yield* messagesOf, [latest]);
        // The next run is after now, so the missed 09 and 10 slots never replay.
        assert.equal(yield* nextRunAt, "2026-10-08T12:00:00.000Z");
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
      // A lost completion leaves the old pending slot; the restart admits the same latest slot again.
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`UPDATE scheduled_tasks
          SET next_run_at = ${"2026-10-08T09:00:00.000Z"}, last_run_status = 'never'
          WHERE task_id = ${id}`;
      }).pipe(Effect.provide(database));
      yield* Effect.gen(function* () {
        const replayed = yield* awaitTask(id, (entry) => entry.runCount === 2).pipe(
          Effect.forkScoped,
        );
        yield* TestClock.adjust("6 seconds");
        yield* Fiber.join(replayed);
        assert.deepEqual(yield* messagesOf, [latest]);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "a direct upsert never turns a checked task into a webhook, refuses a past one-shot, and places spread times",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = ScheduledTaskId.make("scheduled-task:rpc");
      yield* Effect.gen(function* () {
        yield* createThread;
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        yield* writeCheckState(null, checkState(id));
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const input = {
          purposeIntent: { version: 1, intent: { type: "unscoped" } } as const,
          id,
          title: "Checked work",
          prompt: "Do the scheduled work",
          enabled: true,
          projectId,
          threadId,
          workspaceStrategy: { type: "root" as const },
          modelSelection: selection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
        };
        const sql = yield* SqlClient.SqlClient;
        const scheduleOf = sql<{ readonly schedule_json: string }>`
          SELECT schedule_json FROM scheduled_tasks WHERE task_id = ${id}`.pipe(
          Effect.map((rows) => rows[0]?.schedule_json),
        );
        const before = yield* scheduleOf;
        // The RPC path cannot strip a task's check by making it a webhook.
        const webhook = yield* Effect.exit(
          service.upsert({ ...input, schedule: { type: "webhook", signature: null } }),
        );
        assert.isTrue(Exit.isFailure(webhook));
        assert.include(String(webhook), "Webhook tasks cannot have an outcome check");
        assert.equal(yield* scheduleOf, before);
        const past = yield* Effect.exit(
          service.upsert({ ...input, schedule: { type: "once", at: "2026-10-08T11:00:00Z" } }),
        );
        assert.isTrue(Exit.isFailure(past));
        assert.include(String(past), "The one-shot time is in the past.");
        assert.equal(yield* scheduleOf, before);
        const future = yield* service.upsert({
          ...input,
          schedule: { type: "once", at: "2026-10-09T09:00:00+02:00" },
        });
        assert.equal(future.task.schedule.type, "once");
        assert.equal(future.task.nextRunAt, "2026-10-09T07:00:00.000Z");
        // The server places each spread time and reports its pick.
        const spread = yield* service.upsert({
          ...input,
          schedule: {
            type: "fixed_time",
            timeOfDay: "09:00",
            weekdays: [1],
            timeZone: "UTC",
            windowMinutes: 30,
          },
        });
        assert.deepEqual(
          spread.task.schedule.type === "fixed_time" ? spread.task.schedule.chosen : undefined,
          [{ requested: "09:00", offsetMinutes: 0 }],
        );
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "schedule_task defaults fresh agents to Prism and preserves command and thread bindings",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const scope = {
        environmentId: EnvironmentId.make("environment:monthly"),
        requestNamespace: "client:monthly",
        thread: undefined,
        client: undefined,
        capabilities: new Set(["orchestration"] as const),
        issuedAt: 1,
      };
      const mcp = OrchestratorMcpService.layer.pipe(
        Layer.provide(
          ServerConfig.layerTest(process.cwd(), { prefix: "t3-task-checks-" }).pipe(
            Layer.provide(NodeServices.layer),
          ),
        ),
        Layer.provideMerge(
          Layer.mergeAll(
            runtime(database),
            ServerSettings.layerTest(),
            Layer.mock(ProjectService.ProjectService)({
              getById: (id) =>
                Effect.succeedSome({
                  id,
                  title: "Invoices",
                  workspaceRoot: "/projects/invoices",
                  defaultModelSelection: selection,
                  scripts: [],
                  createdAt: CANONICAL,
                  updatedAt: CANONICAL,
                  deletedAt: null,
                }),
            }),
            Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
            Layer.mock(RemoteDelegation.RemoteDelegation)({}),
            Layer.mock(BareLaunch.BareLaunch)({}),
            Layer.mock(GitVcsDriver.GitVcsDriver)({
              resolvePrimaryRemoteName: (cwd) =>
                Effect.fail(
                  new GitCommandError({
                    operation: "fixture",
                    command: "git",
                    cwd,
                    detail: "No remote configured",
                  }),
                ),
              resolveCommit: () => Effect.succeed({ commitSha: "fixture-commit" }),
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        yield* service.scheduleTask(scope, {
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          projectId,
          prompt: "Send the invoices",
          command: "echo invoices",
          schedule: {
            type: "fixed_time",
            timeOfDay: "09:00",
            monthDays: [31],
            timeZone: "Europe/Warsaw",
          },
        });
        const listed = yield* service.listScheduledTasks(scope, { projectId });
        const task = listed.tasks.find((entry) => entry.command?.command === "echo invoices");
        assert.deepEqual(task?.schedule, {
          type: "fixed_time",
          timeOfDay: "09:00",
          monthDays: [31],
          timeZone: "Europe/Warsaw",
        });
        assert.equal(task?.command?.command, "echo invoices");
        // October 31, after the clocks went back to UTC+1.
        assert.equal(task?.nextRunAt, "2026-10-31T08:00:00.000Z");
        // An edit that leaves the fork fields out keeps them; [] clears them.
        const moved = yield* service.updateScheduledTask(scope, {
          scheduledTaskId: task!.scheduledTaskId,
          schedule: { type: "fixed_time", timeOfDay: "10:00" },
        });
        assert.deepEqual("schedule" in moved ? moved.schedule : moved, {
          type: "fixed_time",
          timeOfDay: "10:00",
          monthDays: [31],
          timeZone: "Europe/Warsaw",
        });
        const daily = yield* service.updateScheduledTask(scope, {
          scheduledTaskId: task!.scheduledTaskId,
          schedule: {
            type: "fixed_time",
            timeOfDay: "10:00",
            monthDays: [],
            extraTimes: ["18:00"],
          },
        });
        assert.deepEqual("schedule" in daily ? daily.schedule : daily, {
          type: "fixed_time",
          timeOfDay: "10:00",
          extraTimes: ["18:00"],
          timeZone: "Europe/Warsaw",
        });
        assert.equal("nextRunAt" in daily ? daily.nextRunAt : null, "2026-10-08T16:00:00.000Z");
        // A role alone is no outcome check.
        const roleCreated = yield* service.scheduleTask(scope, {
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          projectId,
          prompt: "Download the statement",
          role: "computer-use",
          schedule: { type: "fixed_time", timeOfDay: "09:00", monthDays: [1] },
        });
        const roleTask = (yield* service.listScheduledTasks(scope, { projectId })).tasks.find(
          (entry) =>
            "scheduledTaskId" in roleCreated &&
            entry.scheduledTaskId === roleCreated.scheduledTaskId,
        );
        assert.equal(roleTask?.lastRunStatus, "never");
        assert.isUndefined(roleTask?.outcomeCheck);
        assert.deepEqual(roleTask?.prismRole, { role: "computer-use" });
        for (const schedule of [
          { type: "fixed_time", timeOfDay: "09:00" },
          { type: "interval", everyMs: 3_600_000 },
          { type: "once", at: "2026-10-10T09:00:00Z" },
          { type: "webhook" },
        ] as const) {
          const created = yield* service.scheduleTask(scope, {
            purposeIntent: { version: 1, intent: { type: "unscoped" } },
            clientRequestId: `fresh-${schedule.type}`,
            projectId,
            prompt: "Start fresh",
            schedule,
            bindToCurrentThread: false,
          });
          assert.deepInclude(created, { prismRole: { role: "worker", lane: "medium" } });
          const commandId = OrchestratorMcpService.stableCommandId({
            scope,
            requestKey: `fresh-${schedule.type}`,
            operation: "schedule-task",
          });
          assert.equal(
            created.scheduledTaskId,
            ScheduledTaskService.scheduledTaskIdForCommand(commandId),
          );
          assert.equal((yield* readCheckState(created.scheduledTaskId))?.lane, "medium");
        }
        yield* createThreadIn("/worktree");
        const caller = {
          ...scope,
          thread: { threadId, providerSessionId: "schedule", providerInstanceId: instanceId },
        };
        const request = { purposeIntent: agentInput.purposeIntent, projectId, prompt: "Run" };
        for (const schedule of [
          { type: "interval", everyMs: 60_000 },
          { type: "webhook" },
        ] as const) {
          const bound = yield* service.scheduleTask(caller, { ...request, schedule });
          assert.deepInclude(bound, { boundThreadId: threadId });
          assert.notProperty(bound, "prismRole");
        }
        const checked = yield* service.scheduleTask(caller, {
          ...request,
          schedule: agentInput.schedule,
          bindToCurrentThread: true,
          role: null,
          checkCommand: "check",
          checkReason: "done",
        });
        assert.isNull("outcomeCheck" in checked ? checked.outcomeCheck?.role : undefined);
        assert.notProperty(checked, "prismRole");
        const fresh = {
          ...request,
          schedule: { type: "webhook" as const },
          bindToCurrentThread: false,
        };
        assert.include(
          (yield* Effect.flip(service.scheduleTask(caller, { ...fresh, role: null, lane: "easy" })))
            .message,
          "lane only applies",
        );
        for (const restricted of [{ role: "writer" }, { role: "worker", lane: "ui" }] as const) {
          const fixed = yield* service.scheduleTask(caller, { ...fresh, role: null });
          const { scheduledTaskId } = fixed;
          assert.isNull(yield* readCheckState(scheduledTaskId));
          const routed = yield* service.updateScheduledTask(caller, {
            scheduledTaskId,
            ...restricted,
          });
          assert.deepInclude(routed, { prismRole: restricted });
          const bound = yield* service.updateScheduledTask(caller, {
            scheduledTaskId,
            role: null,
            bindToCurrentThread: true,
          });
          assert.deepInclude(bound, { boundThreadId: threadId });
          assert.notProperty(bound, "prismRole");
        }
      }).pipe(Effect.provide(mcp), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "saves merge left-out fork fields with the stored task and refuse conflicts and stale merges",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = ScheduledTaskId.make("scheduled-task:merge");
      yield* Effect.gen(function* () {
        yield* createThread;
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const sql = yield* SqlClient.SqlClient;
        const stored = sql<{ readonly schedule_json: string; readonly next_run_at: string }>`
          SELECT schedule_json, next_run_at FROM scheduled_tasks WHERE task_id = ${id}`.pipe(
          Effect.map((rows) => rows[0]!),
        );
        const input = {
          purposeIntent: { version: 1, intent: { type: "unscoped" } } as const,
          id,
          title: "Checked work",
          prompt: "Do the scheduled work",
          enabled: true,
          projectId,
          threadId,
          workspaceStrategy: { type: "root" as const },
          modelSelection: selection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
        };
        const plain = { type: "fixed_time", timeOfDay: "09:00" } as const;
        // A plain save with neutral fork values stays upstream's own task.
        yield* service.upsert({
          ...input,
          schedule: { ...plain, extraTimes: [], monthDays: [], windowMinutes: 0 },
        });
        assert.deepEqual(JSON.parse((yield* stored).schedule_json), plain);
        const created = yield* service.upsert({
          ...input,
          schedule: {
            ...plain,
            extraTimes: ["17:00"],
            monthDays: [5],
            windowMinutes: 20,
            timeZone: "Europe/Warsaw",
          },
        });
        const picks =
          created.task.schedule.type === "fixed_time" ? created.task.schedule.chosen : [];
        assert.lengthOf(picks ?? [], 2);
        // The form of a client that predates the fork fields: they stay, with the picks.
        const kept = yield* service.upsert({ ...input, title: "Renamed", schedule: plain });
        assert.deepEqual(kept.task.schedule, { ...created.task.schedule });
        assert.equal(kept.task.title, "Renamed");
        // A weekday subset over stored month days is refused and changes nothing.
        const before = yield* stored;
        const conflict = yield* Effect.exit(
          service.upsert({ ...input, schedule: { ...plain, weekdays: [1] } }),
        );
        assert.isTrue(Exit.isFailure(conflict));
        assert.include(String(conflict), "monthDays cannot be combined");
        assert.deepEqual(yield* stored, before);
        const weekdays = yield* service.upsert({
          ...input,
          schedule: { ...plain, weekdays: [1], monthDays: [] },
        });
        assert.notProperty(weekdays.task.schedule, "monthDays");
        assert.equal(weekdays.task.nextRunAt?.slice(0, 10), "2026-10-12");

        // A save that lands after this one read the task wins: the stale merge is refused.
        const current = JSON.parse((yield* stored).schedule_json);
        const newer = JSON.stringify({ ...current, extraTimes: ["18:00"] });
        const late = yield* Effect.exit(
          service.upsert({ ...input, schedule: { ...plain, weekdays: [1] } }).pipe(
            Effect.provideService(MutationReceipts.DefinitionExtension, {
              prepare:
                sql`UPDATE scheduled_tasks SET schedule_json = ${newer} WHERE task_id = ${id}`.pipe(
                  Effect.as(Effect.void),
                  Effect.orDie,
                ),
            }),
          ),
        );
        assert.isTrue(Exit.isFailure(late));
        assert.include(String(late), "The task changed while saving");
        assert.deepEqual(JSON.parse((yield* stored).schedule_json).extraTimes, ["18:00"]);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "startup converts interrupted weekly and monthly rows before recovery reschedules them",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const weekly = {
        type: "weekly",
        weekdays: [1],
        times: ["09:00"],
        timeZone: "Europe/Warsaw",
        windowMinutes: 0,
      };
      const monthly = { type: "monthly", day: "last", times: ["09:00"], timeZone: "Europe/Warsaw" };
      yield* Effect.gen(function* () {
        yield* insertTask({
          id: "scheduled-task:weekly",
          schedule: weekly,
          next: "2026-10-05T07:00:00.000Z",
          status: "running",
        });
        yield* insertTask({
          id: "scheduled-task:monthly",
          schedule: {
            type: "destination-automation-v1",
            certificateId: "certificate:monthly",
            schedule: monthly,
          },
          next: "2026-09-30T07:00:00.000Z",
          status: "running",
        });
      }).pipe(Effect.provide(database));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const rows = yield* sql<{
          readonly task_id: string;
          readonly schedule_json: string;
          readonly next_run_at: string | null;
          readonly last_run_status: string;
        }>`SELECT task_id, schedule_json, next_run_at, last_run_status FROM scheduled_tasks ORDER BY task_id`;
        // Recovery decoded both rows, so each moved on to its next slot instead of staying stuck.
        assert.deepEqual(
          rows.map((row) => [row.task_id, row.last_run_status, row.next_run_at]),
          [
            ["scheduled-task:monthly", "failed", "2026-10-31T08:00:00.000Z"],
            ["scheduled-task:weekly", "failed", "2026-10-12T07:00:00.000Z"],
          ],
        );
        assert.deepEqual(JSON.parse(rows[0]!.schedule_json), {
          type: "destination-automation-v1",
          certificateId: "certificate:monthly",
          schedule: {
            type: "fixed_time",
            timeOfDay: "09:00",
            timeZone: "Europe/Warsaw",
            monthDays: [31],
          },
        });
        assert.deepEqual(JSON.parse(rows[1]!.schedule_json), {
          type: "fixed_time",
          timeOfDay: "09:00",
          weekdays: [1],
          timeZone: "Europe/Warsaw",
          windowMinutes: 0,
        });
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect("a direct upsert changes a command task's command and gives no other task one", () =>
  Effect.gen(function* () {
    const database = yield* tempDatabase;
    yield* TestClock.setTime(Date.parse(CANONICAL));
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const input = {
        purposeIntent: { version: 1, intent: { type: "unscoped" } } as const,
        title: "Sweep",
        prompt: "Run the sweep",
        enabled: true,
        projectId,
        threadId: null,
        schedule: { type: "interval" as const, everyMs: 3_600_000 },
        workspaceStrategy: { type: "root" as const },
        modelSelection: selection,
        runtimeMode: "full-access" as const,
        interactionMode: "default" as const,
      };
      const { task } = yield* service.upsert(input);
      yield* writeCheckState(null, {
        ...checkState(task.id),
        kind: "command",
        command: "sweep",
        checks: [],
      });
      const edited = yield* service.upsert({ ...input, id: task.id, shellCommand: "sweep --all" });
      assert.equal(edited.task.command?.command, "sweep --all");
      assert.equal((yield* readCheckState(task.id))?.command, "sweep --all");

      for (const update of [
        { prismRole: null },
        { prismRole: { role: "worker" as const } },
        { shellCommand: "echo", prismRole: null },
      ]) {
        const denied = yield* Effect.flip(service.upsert({ ...input, id: task.id, ...update }));
        assert.include(denied.message, "shellCommand" in update ? "command" : "Only an agent");
      }
      const agent = (yield* service.upsert(input)).task;
      const converted = yield* Effect.flip(
        service.upsert({ ...input, id: agent.id, shellCommand: "sweep" }),
      );
      assert.include(converted.message, "Only a command task");
      assert.isNull(yield* readCheckState(agent.id));
      const created = yield* Effect.flip(service.upsert({ ...input, shellCommand: "sweep" }));
      assert.include(created.message, "Only a command task");
      assert.lengthOf((yield* service.list()).tasks, 2);
    }).pipe(Effect.provide(runtime(database)), Effect.scoped);
  }).pipe(Effect.scoped),
);

const agentInput = {
  purposeIntent: { version: 1, intent: { type: "unscoped" } },
  title: "Scheduled work",
  prompt: "Do the scheduled work",
  enabled: true,
  projectId,
  workspaceStrategy: { type: "root" },
  modelSelection: selection,
  runtimeMode: "full-access",
  interactionMode: "default",
  schedule: { type: "interval", everyMs: 3_600_000 },
} as const;

it.effect(
  "Settings persists the role under the task ID derived from the command and preserves omitted fields",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const commandId = CommandId.make("settings:create");
        const prismRole = { role: "worker", lane: "easy" } as const;
        const { task: linked } = yield* service.upsert({ ...agentInput, commandId, prismRole });
        assert.equal(linked.id, ScheduledTaskService.scheduledTaskIdForCommand(commandId));
        assert.deepEqual(linked.prismRole, prismRole);
        const saved = yield* readCheckState(linked.id);
        assert.deepEqual({ role: saved?.role, lane: saved?.lane }, prismRole);
        const { task } = yield* service.upsert({ ...agentInput, prismRole });
        const state = yield* readCheckState(task.id);
        const same = yield* service.upsert({ ...task, title: "Renamed" });
        assert.deepEqual(same.task.prismRole, prismRole);
        assert.deepEqual(yield* readCheckState(task.id), state);
        const edit = { ...agentInput, id: task.id };
        assert.deepEqual((yield* service.upsert(edit)).task.prismRole, prismRole);
        assert.include(
          (yield* Effect.flip(
            service.upsert({ ...edit, prismRole: { role: "planner", lane: "ui" } }),
          )).message,
          "lane only applies",
        );
        assert.deepEqual(
          (yield* service.upsert({ ...edit, prismRole: { role: "worker" } })).task.prismRole,
          { role: "worker", lane: "medium" },
        );
        yield* service.upsert({ ...edit, prismRole: { role: "writer" } });
        assert.include(
          (yield* Effect.flip(
            service.upsert({ ...edit, prismRole: { role: "writer", lane: "ui" } }),
          )).message,
          "lane only applies to the worker role.",
        );
        assert.isUndefined((yield* service.upsert({ ...edit, prismRole: null })).task.prismRole);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "coalesced webhooks resolve fresh launches, release refused deliveries and replay accepted work without Prism",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const launches: string[] = [];
      let picks = 0;
      const completed = yield* Queue.unbounded<void>();
      const workers = new Map<string, Effect.Effect<void>>();
      const tracer = Tracer.make({
        span(options) {
          const span = new Tracer.NativeSpan(options);
          if (span.name === "ScheduledTaskService.dispatchPendingWebhook") {
            const end = span.end.bind(span);
            span.end = (...args) => {
              end(...args);
              Queue.offerUnsafe(completed, undefined);
            };
          }
          return span;
        },
      });
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        for (const scenario of ["fresh", "refused", "launch", "first-bound", "post"] as const) {
          const isPost = scenario === "post";
          if (isPost) yield* createThread;
          const { task } = yield* service.upsert({
            ...agentInput,
            modelSelection: { instanceId, model: "creator" },
            threadMode: scenario === "first-bound" || isPost ? "continue" : "new_thread",
            threadId: isPost ? threadId : null,
            prismRole: { role: "worker", lane: "medium" },
            schedule: {
              type: "webhook",
              dedupe: { replayKey: "{{body}}", coalesceKey: "{{body}}", coalesceWindowSeconds: 10 },
            },
          });
          const request = {
            hookId: task.id,
            token: task.webhook!.path.split("/").at(-1)!,
            method: "POST",
            path: `/api/hooks/${task.id}`,
            query: "",
            headers: { "content-type": "application/json" },
            body: new TextEncoder().encode("{}"),
            bodyText: "{}",
          };
          const received = yield* service.triggerWebhook(request);
          assert.equal(received._tag, "accepted");
          const [pending] = yield* sql<{
            delivery_id: string;
          }>`SELECT delivery_id FROM scheduled_task_webhook_pending WHERE task_id=${task.id}`;
          const key = `${task.id}:webhook:${pending!.delivery_id}`;
          const base = `scheduled-task:${key}`;
          if (scenario !== "fresh" && scenario !== "refused") {
            const destination = isPost ? threadId : ThreadId.make(`thread:${scenario}`);
            if (!isPost) yield* createThreadIn(null, destination, CommandId.make(base));
            if (scenario === "first-bound")
              yield* sql`UPDATE scheduled_tasks SET thread_id=${destination} WHERE task_id=${task.id}`;
            if (scenario !== "launch")
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(isPost ? base : `${base}:initial-message`),
                messageId: MessageId.make(`scheduled-task-message:${key}`),
                threadId: destination,
                scheduledTaskId: task.id,
                purposeSource: {
                  version: 1,
                  scope: { type: "unscoped", reason: "deliberate" },
                  provenance: { type: "schedule", scheduledTaskId: task.id },
                },
                text: task.prompt,
                attachments: [],
                dispatchMode: { type: "queue_after_active" },
                createdBy: "user",
                creationSource: "web",
              });
            yield* sql`UPDATE scheduled_task_webhook_pending SET state='running' WHERE task_id=${task.id}`;
          }
          yield* TestClock.adjust("11 seconds");
          yield* workers.get("webhook-coalescing")!;
          yield* Queue.take(completed);
          const current = (yield* service.list()).tasks.find((t) => t.id === task.id)!;
          const delivery = (yield* service.listWebhookDeliveries({ id: task.id })).deliveries[0]!;
          assert.equal(
            delivery.outcome,
            scenario === "refused" ? "dispatch_failed" : "accepted",
            `${scenario}: ${current.lastRunError} / ${delivery.error}`,
          );
          assert.isNull(current.nextRunAt);
          assert.equal(current.runCount, scenario === "refused" ? 0 : 1, scenario);
          assert.lengthOf(
            yield* sql`SELECT 1 FROM scheduled_task_webhook_pending WHERE task_id=${task.id}`,
            0,
            scenario,
          );
          assert.lengthOf(
            yield* sql`SELECT 1 FROM scheduled_task_webhook_replay_keys WHERE task_id=${task.id}`,
            scenario === "refused" ? 0 : 1,
            scenario,
          );
          if (current.threadId !== null)
            assert.lengthOf(yield* messagesOfThread(current.threadId), 1, scenario);
        }
        assert.equal(picks, 2);
        assert.deepEqual(launches, ["picked", "fixed"]);
      }).pipe(
        Effect.provide(
          runtime(database, {
            workers,
            prism: {
              resolve: () =>
                Effect.suspend(() => {
                  picks++;
                  const picked = { ...selection, model: "picked" };
                  return picks === 1
                    ? Effect.succeed({
                        modelSelection: picked,
                        modelSelections: [picked],
                        release: Effect.void,
                      })
                    : Effect.fail(
                        new OrchestratorMcpFailure({
                          code: "provider_unavailable",
                          message: "Exhausted",
                        }),
                      );
                }),
            },
            launch: () => (input) =>
              Effect.sync(() => {
                launches.push(input.modelSelection.model);
                return {
                  threadId: ThreadId.make("thread:launch"),
                  projection: {} as never,
                  resumed: false,
                };
              }),
          }),
        ),
        Effect.withTracer(tracer),
        Effect.scoped,
      );
    }).pipe(Effect.scoped),
);

it.effect("only an empty unrestricted kit inherits the scheduled model", () =>
  Effect.gen(function* () {
    const database = yield* tempDatabase;
    yield* TestClock.setTime(Date.parse(CANONICAL));
    const provider = yield* buildUnavailableProviderSnapshot({
      driverKind: "codex",
      instanceId,
      reason: "test",
      checkedAt: CANONICAL,
    });
    const providers = Effect.succeed([
      {
        ...provider,
        installed: true,
        status: "ready" as const,
        enabled: true,
        availability: "available" as const,
        models: [{ slug: "fixed", name: "Fixed", isCustom: false, capabilities: null }],
      },
    ]);
    const routing = Prism.layer.pipe(
      Layer.provideMerge(
        Layer.mergeAll(
          database,
          Layer.mock(ProviderRegistry.ProviderRegistry)({
            getProviders: providers,
            refreshInstance: () => providers,
          }),
          ServerSettings.layerTest({
            prismRoles: {
              worker: { lanes: { medium: [], ui: [] } },
              writer: { models: [] },
              planner: { models: [{ instanceId, model: "unavailable" }] },
            },
          }),
        ),
      ),
    );
    const launches: string[] = [];
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      for (const prismRole of [
        { role: "worker", lane: "medium" },
        { role: "worker", lane: "ui" },
        { role: "writer" },
        { role: "planner" },
      ] as const) {
        const { task } = yield* service.upsert({
          ...agentInput,
          modelSelection: { instanceId, model: "fixed" },
          prismRole,
        });
        const run = service.runNow({ id: task.id });
        if ("lane" in prismRole && prismRole.lane === "medium") {
          assert.equal((yield* run).task.lastRunStatus, "succeeded");
        } else {
          assert.include((yield* Effect.flip(run)).message, "Prism could not start role");
        }
      }
      assert.deepEqual(launches, ["fixed"]);
    }).pipe(
      Effect.provide(
        runtime(database, {
          routing,
          launch: () => (input) =>
            Effect.sync(() => {
              launches.push(input.modelSelection.model);
              return {
                threadId: ThreadId.make("thread:fixed"),
                projection: {} as never,
                resumed: false,
              };
            }),
        }),
      ),
      Effect.scoped,
    );
  }).pipe(Effect.scoped),
);

it.effect("a direct upsert cannot bind a restricted task to a thread", () =>
  Effect.gen(function* () {
    const database = yield* tempDatabase;
    yield* TestClock.setTime(Date.parse(CANONICAL));
    const id = ScheduledTaskId.make("scheduled-task:ui");
    yield* Effect.gen(function* () {
      yield* createThread;
      yield* insertTask({
        id,
        schedule: { type: "interval", everyMs: 3_600_000 },
        next: null,
        threadId: null,
      });
      const ui = yield* writeCheckState(null, { ...checkState(id), role: "worker", lane: "ui" });
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const input = {
        purposeIntent: { version: 1, intent: { type: "unscoped" } } as const,
        id,
        title: "UI work",
        prompt: "Do the scheduled work",
        enabled: true,
        projectId,
        schedule: { type: "interval" as const, everyMs: 3_600_000 },
        workspaceStrategy: { type: "root" as const },
        modelSelection: selection,
        runtimeMode: "full-access" as const,
        interactionMode: "default" as const,
      };
      const bound = yield* Effect.exit(service.upsert({ ...input, threadId }));
      assert.isTrue(Exit.isFailure(bound));
      assert.include(String(bound), "cannot be bound to a thread");
      yield* writeCheckState(ui, { ...ui, role: "writer", lane: null });
      const writing = yield* Effect.flip(service.upsert({ ...input, threadId }));
      assert.include(writing.message, "writer");
      const unbound = yield* service.upsert({ ...input, threadId: null });
      assert.isNull(unbound.task.threadId);
      // Its own first run may have bound it; that task can still be edited.
      const sql = yield* SqlClient.SqlClient;
      yield* sql`UPDATE scheduled_tasks SET thread_id = ${threadId} WHERE task_id = ${id}`;
      const edited = yield* service.upsert({ ...input, threadId, title: "Edited" });
      assert.equal(edited.task.title, "Edited");
      const cleared = yield* service.upsert({ ...input, prismRole: null });
      assert.isUndefined(cleared.task.prismRole);
      assert.isNull(cleared.task.outcomeCheck?.role);
      assert.equal(cleared.task.threadId, threadId);
      const writer = { role: "writer" } as const;
      const denied = yield* Effect.flip(service.upsert({ ...input, prismRole: writer }));
      assert.include(denied.message, "writer");
      const fresh = yield* service.upsert({ ...input, unbindThread: true, prismRole: writer });
      assert.isNull(fresh.task.threadId);
      assert.deepEqual(fresh.task.prismRole, writer);
      assert.equal(fresh.task.outcomeCheck?.role, "writer");
      assert.isNull(
        (yield* service.upsert({ ...input, threadMode: "new_thread", threadId, prismRole: writer }))
          .task.threadId,
      );
      const rebound = yield* service.upsert({
        ...input,
        threadId,
        threadMode: "continue",
        prismRole: null,
      });
      assert.equal(rebound.task.threadId, threadId);
      assert.isUndefined(rebound.task.prismRole);
      const destination = ProjectId.make("project:destination");
      yield* sql`
        INSERT INTO projection_projects
          (project_id, title, workspace_root, scripts_json, created_at, updated_at)
        VALUES (${destination}, 'Destination', '/projects/other', '[]', ${CANONICAL}, ${CANONICAL})
      `;
      const moved = yield* service.upsert({
        ...input,
        projectId: destination,
        threadId,
        prismRole: writer,
      });
      assert.isNull(moved.task.threadId);
      assert.deepEqual(moved.task.prismRole, writer);
    }).pipe(Effect.provide(runtime(database)), Effect.scoped);
  }).pipe(Effect.scoped),
);

it.effect(
  "a new-thread launch the orchestrator rejected before its thread existed is launched again after a restart, once",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = ScheduledTaskId.make("scheduled-task:relaunch");
      const runId = `${id}:${CANONICAL}`;
      const runThread = ThreadId.make(`scheduled-run:${runId}`);
      const attempts: Array<{
        readonly commandId: string;
        readonly threadId: string | undefined;
        readonly launch: unknown;
        readonly message: unknown;
      }> = [];
      // The real launch's receipt contract on the real orchestrator: its first
      // `thread.create` is refused before any shell exists, the next succeeds.
      const launch =
        ({
          sink,
          orchestrator,
        }: {
          readonly sink: EventSink.EventSinkV2["Service"];
          readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
        }): ThreadLaunchService.ThreadLaunchService["Service"]["launch"] =>
        (input) =>
          Effect.gen(function* () {
            const threadId = input.threadId!;
            attempts.push({
              commandId: input.commandId,
              threadId: input.threadId,
              launch: {
                projectId: input.projectId,
                title: input.title,
                modelSelection: input.modelSelection,
                runtimeMode: input.runtimeMode,
                interactionMode: input.interactionMode,
                workspaceStrategy: input.workspaceStrategy,
              },
              message: {
                text: input.initialMessage?.text,
                messageId: input.initialMessage?.messageId,
              },
            });
            if (attempts.length === 1) {
              yield* sink
                .commitRejectedCommand({
                  commandId: input.commandId,
                  threadId,
                  commandType: "thread.create",
                  rejectedAt: yield* DateTime.now,
                  error: "The orchestrator refused the thread.",
                })
                .pipe(Effect.orDie);
              return yield* new ThreadLaunchService.ThreadLaunchError({
                operation: "create-thread",
                commandId: input.commandId,
                projectId: input.projectId,
                threadId,
                cause: "The orchestrator refused the thread.",
              });
            }
            yield* orchestrator
              .dispatch({
                type: "thread.create",
                commandId: input.commandId,
                threadId,
                projectId: input.projectId,
                title: input.title,
                modelSelection: input.modelSelection,
                runtimeMode: input.runtimeMode,
                interactionMode: input.interactionMode,
                branch: null,
                worktreePath: null,
                createdBy: input.createdBy,
                creationSource: input.creationSource,
              })
              .pipe(Effect.orDie);
            yield* orchestrator
              .dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`${input.commandId}:initial-message`),
                threadId,
                messageId: input.initialMessage!.messageId!,
                text: input.initialMessage!.text,
                ...(input.initialMessage!.scheduledTaskId === undefined
                  ? {}
                  : { scheduledTaskId: input.initialMessage!.scheduledTaskId }),
                attachments: [],
                modelSelection: input.modelSelection,
                dispatchMode: { type: "defer_start" },
                createdBy: input.createdBy,
                creationSource: input.creationSource,
              })
              .pipe(Effect.orDie);
            return {
              threadId,
              projection: yield* orchestrator.getThreadProjection(threadId).pipe(Effect.orDie),
              resumed: false,
            };
          });
      const receiptOf = (commandId: string) =>
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const rows = yield* sql<{ readonly status: string }>`
            SELECT status FROM orchestration_command_receipts WHERE command_id = ${commandId}`;
          return rows[0]?.status ?? null;
        });
      const shellExists = Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const rows = yield* sql`
          SELECT 1 FROM orchestration_v2_projection_threads WHERE thread_id = ${runThread}`;
        return rows.length > 0;
      });
      // First server: Run now launches a new thread, and the orchestrator refuses it.
      yield* Effect.gen(function* () {
        yield* insertTask({
          id,
          schedule: { type: "interval", everyMs: 3_600_000 },
          next: null,
          threadId: null,
        });
        yield* writeCheckState(null, checkState(id));
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        yield* Effect.exit(service.runNow({ id }));
        const refused = yield* runOf(id);
        assert.equal(refused.stage, "retry");
        assert.equal(refused.threadId, runThread);
        assert.equal(refused.sends.length, 1);
        assert.equal(yield* receiptOf(refused.sends[0]!.commandId), "rejected");
        assert.isFalse(yield* shellExists);
      }).pipe(Effect.provide(runtime(database, { launch })), Effect.scoped);
      // Restart after the retry delay: the thread was never created, so it is launched again.
      yield* TestClock.adjust("31 seconds");
      yield* Effect.gen(function* () {
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* checks.reconcile;
        const relaunched = yield* runOf(id);
        assert.equal(relaunched.stage, "running", "a never-created thread is not unavailable");
        assert.equal(relaunched.sends.length, 2);
        const [first, second] = relaunched.sends;
        assert.notEqual(second!.commandId, first!.commandId);
        assert.notEqual(second!.messageId, first!.messageId);
        assert.equal(yield* receiptOf(first!.commandId), "rejected");
        assert.equal(yield* receiptOf(second!.commandId), "accepted");
        assert.isTrue(yield* shellExists);
        // Both attempts launched the same thread with the same launch fields.
        assert.equal(attempts.length, 2);
        assert.deepEqual(
          attempts.map((attempt) => attempt.threadId),
          [runThread, runThread],
        );
        assert.deepEqual(attempts[1]!.launch, attempts[0]!.launch);
        assert.deepEqual(
          attempts.map((attempt) => attempt.commandId),
          [first!.commandId, second!.commandId],
        );
        assert.deepEqual(yield* messagesOfThread(runThread), [second!.messageId]);
      }).pipe(Effect.provide(runtime(database, { launch })), Effect.scoped);
      // Another restart replays nothing: no second launch and no duplicate message.
      yield* Effect.gen(function* () {
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* checks.reconcile;
        yield* checks.reconcile;
        assert.equal(attempts.length, 2);
        assert.equal((yield* runOf(id)).sends.length, 2);
        assert.equal((yield* messagesOfThread(runThread)).length, 1);
        // Once the thread existed, losing it is not a missing launch: the run needs you.
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        yield* orchestrator.dispatch({
          type: "thread.delete",
          commandId: CommandId.make("relaunch:delete"),
          threadId: runThread,
        });
        yield* checks.reconcile;
        const lost = yield* runOf(id);
        assert.equal(lost.stage, "needs-you");
        assert.equal(lost.sends.length, 2);
        assert.equal(attempts.length, 2);
      }).pipe(Effect.provide(runtime(database, { launch })), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "a report whose real receipt is accepted and whose turn completed releases the run; absent or rejected holds",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      const worktree = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-checks-wt-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(worktree, { recursive: true, force: true })),
      );
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = "scheduled-task:receipts";
      const runId = `${id}:${CANONICAL}`;
      const sentMessage = `scheduled-task-check-message:${runId}:0`;
      yield* Effect.gen(function* () {
        yield* ensureSpectraFixture;
        yield* createThreadIn(worktree);
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        yield* persist("receipts:work", [
          runEvent("run.created", threadRun("run:receipts:work", sentMessage, "completed"), "work"),
        ]);
        yield* writeCheckState(null, checkState(id, [sentRun(runId, sentMessage)]));
        const spectrum = yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "settled",
          report: "first",
        });
        // The report's turn completed, but its dispatch has no receipt yet: hold.
        yield* persist("receipts:report", [
          runEvent(
            "run.created",
            threadRun("run:receipts:report", "report-message:first", "completed", 2),
            "report",
          ),
        ]);
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* checks.reconcile;
        assert.equal((yield* runOf(id)).stage, "running");
        // A rejected attempt holds too, until Spectrum's next attempt delivers.
        yield* reportReceipt(threadId, "first", "rejected");
        yield* checks.reconcile;
        assert.equal((yield* runOf(id)).stage, "running");
        yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "settled",
          report: "second",
          spectrumThreadId: spectrum,
        });
        yield* reportReceipt(threadId, "second", "accepted");
        yield* persist("receipts:second", [
          runEvent(
            "run.created",
            threadRun("run:receipts:second", "report-message:second", "completed", 3),
            "second",
          ),
        ]);
        yield* checks.reconcile;
        assert.equal((yield* runOf(id)).stage, "done");
      }).pipe(
        Effect.provide(runtime(database, { check: Effect.succeed(0), spectra: fixtureSpectra() })),
        Effect.scoped,
      );
    }).pipe(Effect.scoped),
);

it.effect(
  "the live task subscription carries no command output, while the list and the agent tools keep it",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = ScheduledTaskId.make("scheduled-task:output");
      const runId = `${id}:${CANONICAL}`;
      const marker = "UNIQUE-OUTPUT-MARKER-174";
      yield* Effect.gen(function* () {
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        yield* writeCheckState(null, {
          ...checkState(id, [
            {
              id: runId,
              slot: CANONICAL,
              checkVersion: null,
              threadId: null,
              checkCwd: null,
              stage: "done",
              attempt: 0,
              retryAt: null,
              hasWork: false,
              sends: [],
              error: null,
              check: null,
              commandResult: { exitCode: 0, timedOut: false, endedAt: CANONICAL, output: marker },
            },
          ]),
          kind: "command",
          command: "make backup",
          checks: [],
          lastSuccessfulRunId: runId,
        });
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const live = yield* service.subscribeList().pipe(Stream.runHead);
        const liveTask = Option.getOrThrow(live).tasks.find((task) => task.id === id)!;
        // The compact state every client watches stays whole; only the output is gone.
        assert.equal(liveTask.command?.run?.id, runId);
        assert.equal(liveTask.command?.run?.exitCode, 0);
        assert.equal(liveTask.command?.lastSuccessfulRunId, runId);
        assert.notInclude(toJson(Option.getOrThrow(live)), marker);
        // The full list, which Settings fetches on demand, and the agent tools keep it.
        const listed = (yield* service.list()).tasks.find((task) => task.id === id)!;
        assert.equal(listed.command?.run?.output, marker);
        assert.include(toJson(ScheduledTaskChecks.forkSummaryFields(listed)), marker);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "a task deleted between admitting a run and sending it sends nothing, and its fork state goes with it",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = ScheduledTaskId.make("scheduled-task:deleted");
      const barrier = {
        admitted: yield* Deferred.make<void>(),
        proceed: yield* Deferred.make<void>(),
      };
      yield* Effect.gen(function* () {
        yield* createThread;
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        yield* writeCheckState(null, checkState(id));
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const starting = yield* service.runNow({ id }).pipe(Effect.exit, Effect.forkScoped);
        // Admitted and recorded with its send, which has not gone out.
        yield* Deferred.await(barrier.admitted);
        assert.equal((yield* readCheckState(id))?.runs[0]?.sends.length, 1);
        yield* service.delete({ id });
        yield* Deferred.succeed(barrier.proceed, undefined);
        yield* Fiber.join(starting);
        assert.deepEqual(yield* messagesOf, []);
        assert.isNull(yield* readCheckState(id));
        const sql = yield* SqlClient.SqlClient;
        assert.deepEqual(yield* sql`SELECT task_id FROM scheduled_tasks WHERE task_id = ${id}`, []);
      }).pipe(Effect.provide(runtime(database, { dispatchBarrier: barrier })), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "a judged thread's delete that races its run's start is refused, and anyone else's removes the task with its fork state",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = ScheduledTaskId.make("scheduled-task:guarded");
      yield* Effect.gen(function* () {
        yield* createThread;
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        yield* writeCheckState(null, checkState(id));
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        const existing = (yield* service.list()).tasks.find((task) => task.id === id)!;
        const reached = yield* Deferred.make<void>();
        const proceed = yield* Deferred.make<void>();
        // The tool's delete, held after its hook began and before upstream's delete.
        const remove = (input: { readonly id: ScheduledTaskId }) =>
          Deferred.succeed(reached, undefined).pipe(
            Effect.andThen(Deferred.await(proceed)),
            Effect.andThen(service.delete(input)),
          );
        const deleting = yield* checks
          .delete(
            { existing, parent: { thread: { id: threadId } } },
            remove,
          )({ id })
          .pipe(Effect.exit, Effect.forkScoped);
        yield* Deferred.await(reached);
        // Meanwhile the task's run starts on that same thread.
        yield* service.runNow({ id });
        assert.equal((yield* readCheckState(id))?.runs[0]?.threadId, threadId);
        yield* Deferred.succeed(proceed, undefined);
        const refused = yield* Fiber.join(deleting);
        assert.isTrue(Exit.isFailure(refused));
        assert.include(String(refused), "A judged thread cannot change its own scheduled task");
        assert.isNotNull(yield* readCheckState(id));
        assert.isDefined((yield* service.list()).tasks.find((task) => task.id === id));
        yield* checks.delete(
          { existing, parent: { thread: { id: ThreadId.make("thread:other") } } },
          service.delete,
        )({ id });
        assert.isNull(yield* readCheckState(id));
        assert.isUndefined((yield* service.list()).tasks.find((task) => task.id === id));
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "a report that comes to need you after Run now admits a send holds that send, and the run needs you",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = "scheduled-task:boundary";
      const runId = `${id}:${CANONICAL}`;
      const sentMessage = `scheduled-task-check-message:${runId}:0`;
      const reason = "The Spectrum report run failed and will not be retried";
      const barrier = {
        admitted: yield* Deferred.make<void>(),
        proceed: yield* Deferred.make<void>(),
      };
      const bind = (report: string) =>
        bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "active",
          report,
          spectrumThreadId: "spectrum:boundary",
        });
      yield* Effect.gen(function* () {
        yield* ensureSpectraFixture;
        yield* createThread;
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        // The run's work ended and its checks gave out, so it needs you.
        yield* persist("boundary:work", [
          runEvent("run.created", threadRun("run:boundary:work", sentMessage, "completed"), "bw"),
        ]);
        yield* writeCheckState(
          null,
          checkState(id, [
            { ...sentRun(runId, sentMessage), stage: "needs-you", error: "Outcome check failed" },
          ]),
        );
        // A bound Spectrum is still working on its first report.
        yield* bind("first");
        const before = yield* messagesOf;
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const resuming = yield* service
          .runNow({ id: ScheduledTaskId.make(id) })
          .pipe(Effect.exit, Effect.forkScoped);
        yield* Deferred.await(barrier.admitted);
        assert.equal((yield* runOf(id)).sends.length, 2);
        // Its next report needs you before the admitted send goes out.
        yield* bind("second");
        yield* Deferred.succeed(barrier.proceed, undefined);
        yield* Fiber.join(resuming);
        assert.deepEqual(yield* messagesOf, before);
        const held = yield* runOf(id);
        assert.equal(held.stage, "needs-you");
        assert.equal(held.error, `Spectrum report: ${reason}`);
        assert.equal(held.sends.length, 2, "the recorded send is kept");
      }).pipe(
        Effect.provide(
          runtime(database, {
            spectra: fixtureSpectra(new Map([["report:second", reason]])),
            dispatchBarrier: barrier,
          }),
        ),
        Effect.scoped,
      );
    }).pipe(Effect.scoped),
);

it.effect(
  "a send held for a waiting report stays unsent through reconcile and a restart, then lands once with its recorded id and text",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = "scheduled-task:waiting";
      const runId = `${id}:${CANONICAL}`;
      const sentMessage = `scheduled-task-check-message:${runId}:0`;
      const heldMessage = `scheduled-task-check-message:${runId}:1`;
      const barrier = {
        admitted: yield* Deferred.make<void>(),
        proceed: yield* Deferred.make<void>(),
      };
      const spectrumThreadId = "spectrum:waiting";
      // Before the restart: Run now admits a send while a bound Spectrum still works on its report.
      yield* Effect.gen(function* () {
        yield* ensureSpectraFixture;
        yield* createThread;
        yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
        yield* persist("waiting:work", [
          runEvent("run.created", threadRun("run:waiting:work", sentMessage, "completed"), "ww"),
        ]);
        yield* writeCheckState(
          null,
          checkState(id, [
            { ...sentRun(runId, sentMessage), stage: "needs-you", error: "Outcome check failed" },
          ]),
        );
        yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "active",
          report: "first",
          spectrumThreadId,
        });
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const resuming = yield* service
          .runNow({ id: ScheduledTaskId.make(id) })
          .pipe(Effect.exit, Effect.forkScoped);
        yield* Deferred.await(barrier.admitted);
        yield* Deferred.succeed(barrier.proceed, undefined);
        yield* Fiber.join(resuming);
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* checks.reconcile;
        assert.notInclude(yield* messagesOf, heldMessage);
      }).pipe(
        Effect.provide(runtime(database, { spectra: fixtureSpectra(), dispatchBarrier: barrier })),
        Effect.scoped,
      );
      // After the restart: still held until the report's turn completes, then sent once.
      yield* Effect.gen(function* () {
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        yield* checks.reconcile;
        assert.notInclude(yield* messagesOf, heldMessage);
        const held = yield* runOf(id);
        assert.equal(held.stage, "running");
        assert.equal(held.sends.length, 2);
        const recorded = held.sends[1]!;
        assert.equal(recorded.messageId, heldMessage);
        yield* bindSpectrum({
          callerThreadId: threadId,
          schedulerRunId: runId,
          status: "settled",
          report: "first",
          spectrumThreadId,
        });
        yield* reportReceipt(threadId, "first", "accepted");
        yield* persist("waiting:report", [
          runEvent(
            "run.created",
            threadRun("run:waiting:report", "report-message:first", "completed", 2),
            "wr",
          ),
        ]);
        yield* checks.reconcile;
        yield* checks.reconcile;
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projection = yield* orchestrator.getThreadProjection(threadId);
        const landed = projection.messages.filter((message) => message.id === heldMessage);
        assert.equal(landed.length, 1);
        assert.equal(landed[0]?.text, recorded.payload?.text);
        assert.deepEqual((yield* runOf(id)).sends, held.sends);
      }).pipe(Effect.provide(runtime(database, { spectra: fixtureSpectra() })), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "the schedule tool's retried request id reaches the same task after a delete, and Run now at the same instant the same command run id",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      const workspace = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-checks-cmd-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(workspace, { recursive: true, force: true })),
      );
      yield* TestClock.setTime(Date.parse(CANONICAL));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`INSERT INTO projection_projects ${sql.insert({
          project_id: projectId,
          title: "Checked project",
          workspace_root: workspace,
          default_model_selection_json: null,
          default_thread_env_mode: null,
          auto_pull: 0,
          favicon_path: null,
          project_icon_json: null,
          scripts_json: "[]",
          created_at: CANONICAL,
          updated_at: CANONICAL,
          deleted_at: null,
        })}`;
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        // The schedule tool's own call under one stable request key.
        const create = (command: string) =>
          checks.schedule(
            {
              input: { command, schedule: { type: "interval" }, clientRequestId: "nightly" },
              projectId,
              parent: undefined,
              bindToCurrentThread: false,
              scope: { requestNamespace: "caller" },
            },
            service.upsert,
          )({
            title: "Nightly backup",
            purposeIntent: { version: 1, intent: { type: "unscoped" } },
            prompt: "Nightly backup",
            enabled: false,
            projectId,
            threadId: null,
            workspaceStrategy: { type: "root" },
            modelSelection: selection,
            runtimeMode: "full-access",
            interactionMode: "default",
            schedule: { type: "interval", everyMs: 3_600_000 },
          });
        const runToEnd = (id: ScheduledTaskId) =>
          Effect.gen(function* () {
            const ended = yield* awaitTask(id, (task) => task.command?.run?.stage === "done").pipe(
              Effect.forkScoped,
            );
            yield* service.runNow({ id });
            yield* Fiber.join(ended);
            return (yield* readCheckState(id))!.runs.at(-1)!;
          });
        const first = yield* create("printf first");
        const firstRun = yield* runToEnd(first.task.id);
        assert.equal(firstRun.commandResult?.output, "first");
        yield* service.delete({ id: first.task.id });
        assert.isNull(yield* readCheckState(first.task.id));
        const second = yield* create("printf second");
        assert.equal(second.task.id, first.task.id);
        // The clock has not moved: the new run takes the old run's id.
        const secondRun = yield* runToEnd(second.task.id);
        assert.equal(secondRun.id, firstRun.id);
        assert.equal(secondRun.commandResult?.output, "second");
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "an agent task recreated through the schedule tool with the same request id gets, at the same instant, the same run and send ids",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      const worktree = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-checks-wt-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(worktree, { recursive: true, force: true })),
      );
      yield* TestClock.setTime(Date.parse(CANONICAL));
      yield* Effect.gen(function* () {
        yield* createThreadIn(worktree);
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        // The schedule tool's own call from the bound thread, under one stable request key.
        const create = (prompt: string) =>
          checks.schedule(
            {
              input: {
                checkCommand: "test -f done",
                checkReason: "the work leaves done",
                schedule: { type: "interval" },
                clientRequestId: "nightly",
              },
              projectId,
              parent: { thread: { id: threadId } },
              bindToCurrentThread: true,
              scope: { requestNamespace: "caller" },
            },
            service.upsert,
          )({
            title: "Nightly work",
            purposeIntent: { version: 1, intent: { type: "unscoped" } },
            prompt,
            enabled: false,
            projectId,
            threadId,
            workspaceStrategy: { type: "root" },
            modelSelection: selection,
            runtimeMode: "full-access",
            interactionMode: "default",
            schedule: { type: "interval", everyMs: 3_600_000 },
          });
        const first = yield* create("Old work");
        yield* service.runNow({ id: first.task.id });
        const old = (yield* readCheckState(first.task.id))!.runs[0]!;
        yield* service.delete({ id: first.task.id });
        const second = yield* create("New work");
        assert.equal(second.task.id, first.task.id);
        yield* service.runNow({ id: second.task.id });
        const replacement = (yield* readCheckState(second.task.id))!.runs[0]!;
        assert.equal(replacement.id, old.id);
        assert.equal(replacement.sends[0]!.commandId, old.sends[0]!.commandId);
        assert.equal(replacement.sends[0]!.messageId, old.sends[0]!.messageId);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "an update without a purpose keeps the purpose saved after the caller read the task",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      yield* Effect.gen(function* () {
        yield* createThread;
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const purpose = (number: number) =>
          ({
            version: 1,
            intent: {
              type: "reference",
              reference: {
                host: "github.com",
                repository: "toolboxmd/chromeria",
                kind: "issue",
                number,
              },
            },
          }) as const;
        const base = {
          title: "Checked work",
          prompt: "Do the scheduled work",
          enabled: false,
          projectId,
          threadId: null,
          workspaceStrategy: { type: "root" as const },
          modelSelection: selection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          schedule: { type: "interval" as const, everyMs: 3_600_000 },
        };
        const { task: stale } = yield* service.upsert({ ...base, purposeIntent: purpose(1) });
        // Another caller moves the task to a new purpose after this caller read it.
        yield* service.upsert({ ...base, id: stale.id, purposeIntent: purpose(2) });
        const { task } = yield* checks.update(
          {
            input: { scheduledTaskId: stale.id, prompt: "Do the new work" },
            existing: stale,
            threadId: null,
            parent: undefined,
          },
          service.upsert,
        )({ ...base, id: stale.id, purposeIntent: stale.purposeIntent, prompt: "Do the new work" });
        assert.equal(task.prompt, "Do the new work");
        assert.deepEqual(task.purposeIntent, purpose(2));
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect(
  "a project move cannot overwrite a thread mode changed since the caller read the task",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* Effect.gen(function* () {
        const checks = yield* ScheduledTaskChecks.ScheduledTaskChecks;
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const sql = yield* SqlClient.SqlClient;
        const destination = ProjectId.make("project:other");
        yield* sql`
        INSERT INTO projection_projects
          (project_id, title, workspace_root, scripts_json, created_at, updated_at)
        VALUES (${destination}, 'Destination', '/projects/other', '[]', ${CANONICAL}, ${CANONICAL})
      `;
        const base = {
          title: "Concurrent edit",
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Review",
          enabled: false,
          projectId,
          threadId: null,
          threadMode: "new_thread",
          workspaceStrategy: { type: "root" },
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          schedule: { type: "interval", everyMs: 3_600_000 },
        } as const;
        const { task: stale } = yield* service.upsert(base);
        const { task: current } = yield* service.upsert({
          ...base,
          id: stale.id,
          threadMode: "fresh_session",
        });
        const result = yield* Effect.result(
          checks.update(
            {
              input: { scheduledTaskId: stale.id, projectId: destination },
              existing: stale,
              threadId: null,
              parent: undefined,
            },
            service.upsert,
          )({ ...base, id: stale.id, projectId: destination }),
        );
        assert.equal(result._tag, "Failure");
        assert.deepEqual((yield* service.list()).tasks, [current]);

        yield* service.upsert({
          ...base,
          id: stale.id,
          projectId: destination,
          threadMode: "fresh_session",
        });
        const { task: edited } = yield* checks.update(
          {
            input: { scheduledTaskId: stale.id, title: "Edited concurrently" },
            existing: stale,
            threadId: null,
            parent: undefined,
          },
          service.upsert,
        )({ ...base, id: stale.id, title: "Edited concurrently" });
        assert.equal(edited.title, "Edited concurrently");
        assert.equal(edited.projectId, destination);
        assert.equal(edited.threadMode, "fresh_session");
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect.each(["runAt", "at"] as const)(
  "moves an enabled pending one-time task after its %s arrives",
  (field) =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const sql = yield* SqlClient.SqlClient;
        const destination = ProjectId.make("project:due-move");
        yield* sql`
          INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
          VALUES (${destination}, 'Destination', '/projects/due-move', '[]', ${CANONICAL}, ${CANONICAL})
        `;
        const runAt = "2026-10-08T12:00:00.001Z";
        const input = {
          title: "One-time work",
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Review",
          enabled: true,
          projectId,
          threadId: null,
          workspaceStrategy: { type: "root" },
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          schedule: { type: "once", ...(field === "runAt" ? { runAt } : { at: runAt }) },
        } as const;
        const { task: original } = yield* service.upsert(input);
        yield* TestClock.adjust(2);
        const { task: moved } = yield* service.upsert({
          ...input,
          id: original.id,
          projectId: destination,
          requireExisting: true,
        });
        assert.equal(moved.projectId, destination);
        assert.deepEqual(moved.schedule, original.schedule);
        assert.equal(moved.nextRunAt, runAt);
        assert.equal(moved.runCount, 0);
        assert.equal(moved.id, original.id);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect("a checked run must settle before its task can move to a different project", () =>
  Effect.gen(function* () {
    const database = yield* tempDatabase;
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const sql = yield* SqlClient.SqlClient;
      const destination = ProjectId.make("project:after-run");
      yield* sql`
        INSERT INTO projection_projects
          (project_id, title, workspace_root, scripts_json, created_at, updated_at)
        VALUES (${destination}, 'Destination', '/projects/after-run', '[]', ${CANONICAL}, ${CANONICAL})
      `;
      const input = {
        title: "Checked schedule",
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        prompt: "Review",
        enabled: false,
        projectId,
        threadId: null,
        workspaceStrategy: { type: "root" },
        modelSelection: selection,
        runtimeMode: "full-access",
        interactionMode: "default",
        schedule: { type: "interval", everyMs: 3_600_000 },
      } as const;
      const { task } = yield* service.upsert(input);
      const run = sentRun("run:before-move", "message:before-move");
      const active = yield* writeCheckState(null, checkState(task.id, [run]));
      const move = { ...input, id: task.id, projectId: destination };
      const refused = yield* Effect.flip(service.upsert(move));
      assert.include(refused.message, "Let the unfinished scheduled run finish before moving");
      assert.equal((yield* service.list()).tasks[0]?.projectId, projectId);
      assert.deepEqual(yield* readCheckState(task.id), active);

      const settled = yield* writeCheckState(active, {
        ...active,
        runs: [{ ...run, stage: "done" }],
      });
      const moved = yield* service.upsert(move);
      assert.equal(moved.task.projectId, destination);
      assert.equal(moved.task.id, task.id);
      assert.deepEqual(yield* readCheckState(task.id), settled);
    }).pipe(Effect.provide(runtime(database)), Effect.scoped);
  }).pipe(Effect.scoped),
);

it.effect.each(["ordinary", "command", "command round-trip"] as const)(
  "a page move wins over a %s admission that still has the old definition",
  (kind) =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const sql = yield* SqlClient.SqlClient;
        const destination = ProjectId.make("project:moved-during-admission");
        yield* sql`
        INSERT INTO projection_projects
          (project_id, title, workspace_root, scripts_json, created_at, updated_at)
        VALUES
          (${projectId}, 'Source', '/projects/source', '[]', ${CANONICAL}, ${CANONICAL}),
          (${destination}, 'Destination', '/projects/moved', '[]', ${CANONICAL}, ${CANONICAL})
      `;
        const input = {
          title: "Checked command",
          purposeIntent: { version: 1, intent: { type: "unscoped" } },
          prompt: "Review",
          enabled: true,
          projectId,
          threadId: null,
          workspaceStrategy: { type: "root", branch: "old-branch" },
          modelSelection: selection,
          runtimeMode: "full-access",
          interactionMode: "default",
          schedule: { type: "interval", everyMs: 3_600_000 },
        } as const;
        const { task } = yield* service.upsert(input);
        const state =
          kind === "ordinary"
            ? null
            : yield* writeCheckState(null, {
                ...checkState(task.id),
                kind: "command",
                command: "true",
                checks: [],
              });
        const pauseAt = "ScheduledTaskChecks.read";
        const checkedSnapshot = yield* Deferred.make<void>();
        const continueAdmission = yield* Deferred.make<void>();
        const starting = yield* service.runNow({ id: task.id }).pipe(
          Effect.provideService(Statement.CurrentTransformer, (statement, _sql, _fiber, span) =>
            Option.isSome(span.parent) &&
            span.parent.value._tag === "Span" &&
            span.parent.value.name === pauseAt
              ? Deferred.succeed(checkedSnapshot, undefined).pipe(
                  Effect.andThen(Deferred.await(continueAdmission)),
                  Effect.as(statement),
                )
              : Effect.succeed(statement),
          ),
          Effect.result,
          Effect.forkScoped,
        );
        yield* Deferred.await(checkedSnapshot);
        let moved = yield* service.upsert({
          ...input,
          id: task.id,
          projectId: destination,
          workspaceStrategy: { type: "root" },
        });
        assert.equal(moved.task.projectId, destination);
        if (kind === "command round-trip") {
          moved = yield* service.upsert({
            ...input,
            id: task.id,
            workspaceStrategy: { type: "root" },
          });
          assert.equal(moved.task.projectId, projectId);
          assert.deepEqual(moved.task.workspaceStrategy, { type: "root" });
        }
        yield* Deferred.succeed(continueAdmission, undefined);
        const result = yield* Fiber.join(starting);
        assert.equal(result._tag, "Failure");
        assert.deepEqual(yield* readCheckState(task.id), state);
        assert.deepEqual((yield* service.list()).tasks, [moved.task]);
      }).pipe(Effect.provide(runtime(database)), Effect.scoped);
    }).pipe(Effect.scoped),
);

it.effect("an admitted checked run still dispatches after a same-project edit", () =>
  Effect.gen(function* () {
    const database = yield* tempDatabase;
    const barrier = {
      admitted: yield* Deferred.make<void>(),
      proceed: yield* Deferred.make<void>(),
      beforeMark: true,
    };
    const id = ScheduledTaskId.make("scheduled-task:edit-after-admission");
    yield* Effect.gen(function* () {
      yield* createThread;
      yield* insertTask({ id, schedule: { type: "interval", everyMs: 3_600_000 }, next: null });
      yield* writeCheckState(null, checkState(id));
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const starting = yield* service.runNow({ id }).pipe(Effect.result, Effect.forkScoped);
      yield* Deferred.await(barrier.admitted);
      const [task] = (yield* service.list()).tasks;
      yield* TestClock.adjust(1);
      yield* service.upsert({
        ...task!,
        title: "Edited after admission",
        purposeIntent: { version: 1, intent: { type: "unscoped" } },
        requireExisting: true,
      });
      yield* Deferred.succeed(barrier.proceed, undefined);
      assert.equal((yield* Fiber.join(starting))._tag, "Success");
      assert.lengthOf(yield* messagesOf, 1);
    }).pipe(Effect.provide(runtime(database, { dispatchBarrier: barrier })), Effect.scoped);
  }).pipe(Effect.scoped),
);

it.effect("the live list shows a save and a delete as soon as each returns", () =>
  Effect.gen(function* () {
    const database = yield* tempDatabase;
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const input = {
        id: ScheduledTaskId.make("scheduled-task:live-list"),
        title: "Nightly review",
        purposeIntent: { version: 1 as const, intent: { type: "unscoped" as const } },
        prompt: "Review the day",
        enabled: false,
        projectId,
        threadId: null,
        workspaceStrategy: { type: "root" as const },
        modelSelection: selection,
        runtimeMode: "approval-required" as const,
        interactionMode: "default" as const,
        schedule: { type: "interval" as const, everyMs: 60_000 },
      };
      yield* service.upsert(input);
      const titles = yield* Queue.unbounded<ReadonlyArray<string>>();
      yield* service.subscribeList().pipe(
        Stream.runForEach((result) =>
          Queue.offer(
            titles,
            result.tasks.map((task) => task.title),
          ),
        ),
        Effect.forkScoped,
      );
      assert.deepEqual(yield* Queue.take(titles), ["Nightly review"]);

      yield* service.upsert({ ...input, title: "Nightly review 2", requireExisting: true });
      assert.deepEqual(yield* Queue.take(titles), ["Nightly review 2"]);

      yield* service.delete({ id: input.id });
      assert.deepEqual(yield* Queue.take(titles), []);
    }).pipe(Effect.provide(runtime(database)), Effect.scoped);
  }).pipe(Effect.scoped),
);

it.effect("a restart keeps a refused run's retry but corrects one saved by a clock ahead", () =>
  Effect.gen(function* () {
    const database = yield* tempDatabase;
    const id = ScheduledTaskId.make("scheduled-task:refused-interval");
    yield* Effect.gen(function* () {
      yield* ensureCheckSchema;
      yield* writeCheckState(null, { ...checkState(id), role: "computer-use", checks: [] });
      yield* insertTask({
        id,
        schedule: { type: "interval", everyMs: 60_000 },
        next: CANONICAL,
        threadId: null,
      });
    }).pipe(Effect.provide(database));
    const at = (offsetMs: number) => Date.parse(CANONICAL) + offsetMs;
    const nextAfterStartAt = (offsetMs: number) => {
      const workers = new Map<string, Effect.Effect<void>>();
      const poll = Effect.gen(function* () {
        yield* workers.get("scheduled-tasks")!;
        // Runs start in the background; the first poll's refusal moves the slot on.
        const task = yield* awaitTask(id, (current) => current.nextRunAt !== CANONICAL);
        return Date.parse(Option.getOrThrow(task).nextRunAt!);
      }).pipe(
        Effect.provide(
          runtime(database, {
            workers,
            launch: () => () => Effect.die("Prism refuses the role"),
            prism: {
              resolve: () =>
                Effect.fail(
                  new OrchestratorMcpFailure({
                    code: "invalid_request",
                    message: "No Color is available.",
                  }),
                ),
            },
          }),
        ),
        Effect.scoped,
      );
      // Set first: a running service would replay every timer tick up to the new time.
      return TestClock.setTime(at(offsetMs)).pipe(Effect.andThen(poll));
    };
    assert.equal(yield* nextAfterStartAt(0), at(300_000));
    assert.equal(yield* nextAfterStartAt(30_000), at(300_000));
    // The clock that saved the retry was an hour ahead.
    assert.equal(yield* nextAfterStartAt(-3_600_000), at(-3_540_000));
  }).pipe(Effect.scoped),
);

it.effect(
  "a role task without a check keeps a refused run until Prism places it, then runs in its role",
  () =>
    Effect.gen(function* () {
      const database = yield* tempDatabase;
      yield* TestClock.setTime(Date.parse(CANONICAL));
      const id = ScheduledTaskId.make("scheduled-task:role");
      const picked = { ...selection, model: "picked-model" };
      const launches: Array<{ readonly model: string; readonly text: string | undefined }> = [];
      let placed = false;
      let refusals = 0;
      yield* Effect.gen(function* () {
        yield* ensureCheckSchema;
        yield* writeCheckState(null, { ...checkState(id), role: "computer-use", checks: [] });
        yield* insertTask({
          id,
          schedule: { type: "fixed_time", timeOfDay: "12:00" },
          next: CANONICAL,
          threadId: null,
        });
      }).pipe(Effect.provide(database));
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const changeSignals = yield* Queue.unbounded<void>();
        yield* (service.streamChanges ?? Stream.empty).pipe(
          Stream.runForEach(() => Queue.offer(changeSignals, undefined)),
          Effect.forkScoped,
        );
        // Upstream skips a plain fixed_time slot ten minutes late; a refused one outlasts that.
        let next: string | null = CANONICAL;
        for (let attempt = 1; attempt <= 4; attempt += 1) {
          const before: string | null = next;
          const refused = yield* awaitTask(id, (task) => task.nextRunAt !== before).pipe(
            Effect.forkScoped,
          );
          yield* TestClock.adjust(attempt === 1 ? "6 seconds" : "306 seconds");
          const kept: ScheduledTask = Option.getOrThrow(yield* Fiber.join(refused));
          assert.include(kept.lastRunError ?? "", "Prism could not start role computer-use");
          assert.isBelow(Date.parse(kept.nextRunAt!) - Date.parse(before!), 320_000);
          assert.equal(refusals, attempt, "Prism is not asked again before the retry");
          if (attempt === 1) yield* Queue.take(changeSignals);
          next = kept.nextRunAt;
        }
        assert.deepEqual(launches, []);
        placed = true;
        const ran = yield* awaitTask(id, (task) => task.lastRunStatus === "succeeded").pipe(
          Effect.forkScoped,
        );
        yield* TestClock.adjust("306 seconds");
        yield* Fiber.join(ran);
        yield* TestClock.adjust("1 second");
        // A keyed run stores the role with its request. This launch leaves no receipt to confirm.
        yield* service
          .runNow(
            { id },
            {
              request: {
                id: "a".repeat(64),
                generation: "generation",
                inputDigest: "b".repeat(64),
                clientRequestId: "keyed",
              },
            },
          )
          .pipe(Effect.exit);
        assert.deepEqual(
          launches.map(({ model, text }) => [model, text?.startsWith("Do the scheduled work")]),
          [
            ["picked-model", true],
            ["picked-model", true],
          ],
        );
      }).pipe(
        Effect.provide(
          runtime(database, {
            prism: {
              resolve: () =>
                placed
                  ? Effect.succeed({
                      modelSelection: picked,
                      modelSelections: [picked],
                      release: Effect.void,
                    })
                  : Effect.suspend(() => {
                      refusals += 1;
                      return Effect.fail(
                        new OrchestratorMcpFailure({
                          code: "invalid_request",
                          message: "No Color is available.",
                        }),
                      );
                    }),
            },
            launch: () => (input) =>
              Effect.suspend(() => {
                launches.push({
                  model: input.modelSelection.model,
                  text: input.initialMessage?.text,
                });
                return Effect.succeed({
                  threadId: ThreadId.make("thread:launched"),
                  projection: {} as never,
                  resumed: false,
                });
              }),
          }),
        ),
        Effect.scoped,
      );
    }).pipe(Effect.scoped),
);
