import { assert, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  CommandId,
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { OrchestrationV2Run, OrchestrationV2Subagent } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  KEEP_WARM_INTERVAL_MS,
  KEEP_WARM_PING_TEXT,
  keepWarmPingMessageId,
  type KeepWarmMode,
} from "@t3tools/contracts/threadIdleMode";
import type { ProviderAdapter } from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";
import { ClaudeProviderCapabilities } from "../orchestration-v2/Adapters/ClaudeAdapter.ts";
import * as CommandReceipts from "../orchestration-v2/CommandReceiptStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as Projection from "../orchestration-v2/ProjectionStore.ts";
import * as Registry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as Harness from "../../testkit/ProviderReplayHarness.ts";
import * as Persistence from "../persistence/Sqlite.ts";
import * as Providers from "../provider/ProviderRegistry.ts";
import { ServerActivation } from "../serverActivation.ts";
import { ensureCheckSchema } from "../scheduledTaskChecks/store.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as Settings from "../serverSettings.ts";
import * as Hooks from "../wight/AdmissionHooks.ts";
import * as KeepWarm from "./KeepWarmService.ts";

const instanceId = ProviderInstanceId.make("claudeAgent");
const driver = ProviderDriverKind.make("claudeAgent");
const threadId = ThreadId.make("keep-warm:integration");
const adapter = {
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("These tests prove committed dispatch without a provider process"),
} satisfies ProviderAdapter["Service"];
const provider = {
  instanceId,
  driver,
  enabled: true,
  usageLimits: {
    checkedAt: "1970-01-01T00:00:00.000Z",
    windows: [{ id: "session", kind: "session", label: "Session", usedPercent: 20 }],
  },
} as unknown as ServerProvider;
const database = Persistence.layerMemory;
const foundation = Layer.mergeAll(
  database,
  Settings.layerTest(),
  CommandReceipts.layer.pipe(Layer.provide(database)),
  Projection.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(database)),
  Layer.mock(Providers.ProviderRegistry)({
    getProviders: Effect.succeed([provider]),
    streamChanges: Stream.never,
  }),
);
const hooks = Hooks.layer.pipe(Layer.provide(foundation));
const replay = Harness.layerWithRegistry(
  { name: "keep-warm" },
  Registry.layerFromAdapters([adapter]),
  { databaseLayer: database, runEffectWorker: false },
).pipe(Layer.provide(hooks));
const dependencies = Layer.mergeAll(
  foundation,
  replay,
  hooks,
  Threads.layer.pipe(Layer.provide(Layer.merge(replay, foundation))),
  Layer.succeed(ServerActivation, Effect.never),
);
const layer = Layer.mergeAll(dependencies, KeepWarm.layer.pipe(Layer.provide(dependencies)));

const encodeRun = Schema.encodeSync(Schema.fromJsonString(OrchestrationV2Run));
const encodeSubagent = Schema.encodeSync(Schema.fromJsonString(OrchestrationV2Subagent));

const mode: KeepWarmMode = {
  type: "keepWarm",
  enabledAt: "1970-01-01T00:00:00.000Z",
  hiddenRequestAt: "1970-01-01T00:00:00.000Z",
  stopped: null,
};

it.effect("a due ping is one silent turn in the thread's own session, even when replayed", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const settings = yield* Settings.ServerSettingsService;
    const projections = yield* Projection.ProjectionStoreV2;
    const keepWarm = yield* KeepWarm.KeepWarm;
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("keep-warm:create"),
      threadId,
      projectId: ProjectId.make("project:keep-warm"),
      title: "Keep warm",
      modelSelection: { instanceId, model: "claude-haiku-4-5" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    // The user snoozed the thread past the ping; the ping must not wake it.
    const snoozedUntil = "2099-01-01T00:00:00.000Z";
    yield* orchestrator.dispatch({
      type: "thread.snooze",
      commandId: CommandId.make("keep-warm:snooze"),
      threadId,
      snoozedUntil,
    });
    // The user reopened the thread with Un-settle; the ping must keep that override.
    yield* orchestrator.dispatch({
      type: "thread.unsettle",
      commandId: CommandId.make("keep-warm:unsettle"),
      threadId,
      reason: "user",
    });
    yield* settings.updateSettings({ threadIdleModes: { [threadId]: mode } });
    yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
    yield* keepWarm.reconcile;
    yield* keepWarm.reconcile;

    const messageId = keepWarmPingMessageId(threadId, mode, KEEP_WARM_INTERVAL_MS);
    // A restarted server that never recorded the ping sends the same command again.
    yield* orchestrator
      .dispatch({
        type: "message.dispatch",
        threadId,
        commandId: CommandId.make(`server:${messageId}`),
        messageId: MessageId.make(messageId),
        text: KEEP_WARM_PING_TEXT,
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "agent",
        creationSource: "server",
      })
      .pipe(Effect.ignore);

    const projection = yield* orchestrator.getThreadProjection(threadId);
    assert.deepEqual(
      projection.messages.map((message) => [message.id, message.text]),
      [[messageId, KEEP_WARM_PING_TEXT]],
    );
    assert.equal(projection.runs.length, 1);
    assert.equal(
      projection.thread.snoozedUntil == null
        ? null
        : DateTime.formatIso(projection.thread.snoozedUntil),
      snoozedUntil,
    );
    assert.equal(projection.thread.settledOverride, "active");
    assert.deepEqual(projection.runs[0]?.modelSelection, { instanceId, model: "claude-haiku-4-5" });
    const recorded = (yield* settings.getSettings).threadIdleModes[threadId];
    assert.equal(
      recorded?.type === "keepWarm" ? recorded.hiddenRequestAt : null,
      "1970-01-01T00:55:00.000Z",
    );
    // Thread lists, unread state and notifications read the shell, which leaves the ping out.
    const shell = yield* projections.getThreadShell(threadId);
    assert.equal(shell?.latestRunId, null);
    assert.equal(shell?.latestUserMessageAt, null);
    // The shell shows the thread idle, but the ping's run has not finished: no second ping.
    yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
    yield* keepWarm.reconcile;
    assert.equal((yield* orchestrator.getThreadProjection(threadId)).messages.length, 1);
  }).pipe(Effect.provide(layer)),
);

it.effect("the latest request survives cancelled queued runs and a reordered queue", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const at = (minute: number) => `2026-11-23T12:${String(minute).padStart(2, "0")}:00.000Z`;
    const insert = (
      thread: string,
      ordinal: number,
      status: string,
      startedAt: string | null,
      completedAt: string | null,
    ) => sql`
      INSERT INTO orchestration_v2_projection_runs
        (run_id, thread_id, ordinal, provider, status, requested_at, completed_at, payload_json)
      VALUES (${`${thread}:${ordinal}`}, ${thread}, ${ordinal}, 'claudeAgent', ${status},
        ${at(0)}, ${completedAt}, ${JSON.stringify({ startedAt, userMessageId: `m:${ordinal}` })})`;
    // One finished turn, then 20 queued messages cancelled before they started.
    yield* insert("cancelled", 1, "completed", at(0), at(1));
    for (let ordinal = 2; ordinal <= 21; ordinal++)
      yield* insert("cancelled", ordinal, "cancelled", null, at(2));
    // 21 queued turns where the first one was moved to the end of the queue.
    for (let ordinal = 2; ordinal <= 21; ordinal++)
      yield* insert("reordered", ordinal, "completed", at(ordinal - 2), at(ordinal - 1));
    yield* insert("reordered", 1, "completed", at(20), at(21));
    assert.equal((yield* KeepWarm.readLatestRequest(ThreadId.make("cancelled")))?.requestAt, at(0));
    assert.equal(
      (yield* KeepWarm.readLatestRequest(ThreadId.make("reordered")))?.requestAt,
      at(20),
    );
  }).pipe(Effect.provide(layer)),
);

it.effect("an open delegated task warms its idle parent without the switch, until it settles", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const settings = yield* Settings.ServerSettingsService;
    const keepWarm = yield* KeepWarm.KeepWarm;
    const sql = yield* SqlClient.SqlClient;
    const parentId = ThreadId.make("keep-warm:parent");
    const childId = ThreadId.make("keep-warm:child");
    for (const id of [parentId, childId])
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make(`create:${id}`),
        threadId: id,
        projectId: ProjectId.make("project:keep-warm"),
        title: id,
        modelSelection: { instanceId, model: "claude-haiku-4-5" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
    const delegatedAt = "1970-01-01T00:00:00.000Z";
    const task = (result: string | null) =>
      encodeSubagent({
        id: NodeId.make("task:1"),
        threadId: parentId,
        runId: null,
        parentNodeId: NodeId.make("task:1"),
        origin: "app_owned",
        createdBy: "agent",
        driver,
        providerInstanceId: instanceId,
        providerThreadId: null,
        childThreadId: childId,
        nativeTaskRef: null,
        prompt: "Work.",
        title: null,
        model: null,
        status: result === null ? "running" : "completed",
        result,
        startedAt: DateTime.makeUnsafe(0),
        completedAt: null,
        updatedAt: DateTime.makeUnsafe(0),
      });
    yield* sql`
      INSERT INTO orchestration_v2_projection_subagents
        (subagent_id, thread_id, parent_node_id, provider, child_thread_id, origin, status,
         started_at, updated_at, payload_json)
      VALUES ('task:1', ${parentId}, 'task:1', 'claudeAgent', ${childId}, 'app_owned', 'running',
        ${delegatedAt}, ${delegatedAt}, ${task(null)})`;
    assert.deepEqual(yield* KeepWarm.readDelegatingThreads(), [{ id: parentId, delegatedAt }]);
    // The parent's turn that delegated the task, finished at the same instant.
    yield* sql`
      INSERT INTO orchestration_v2_projection_runs
        (run_id, thread_id, ordinal, provider, status, requested_at, completed_at, payload_json)
      VALUES ('run:parent', ${parentId}, 1, 'claudeAgent', 'completed', ${delegatedAt},
        ${delegatedAt}, ${encodeRun({
          id: RunId.make("run:parent"),
          threadId: parentId,
          ordinal: 1,
          providerInstanceId: instanceId,
          modelSelection: { instanceId, model: "claude-haiku-4-5" },
          providerThreadId: null,
          userMessageId: MessageId.make("message:parent"),
          rootNodeId: null,
          activeAttemptId: null,
          status: "completed",
          requestedAt: DateTime.makeUnsafe(0),
          startedAt: DateTime.makeUnsafe(0),
          completedAt: DateTime.makeUnsafe(0),
          checkpointId: null,
          contextHandoffId: null,
        })})`;

    yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
    yield* keepWarm.reconcile;
    const pinged = yield* orchestrator.getThreadProjection(parentId);
    assert.deepEqual(
      pinged.messages.map((message) => message.text),
      [KEEP_WARM_PING_TEXT],
    );
    // Nothing is written: the idle control still reads Off.
    assert.deepEqual((yield* settings.getSettings).threadIdleModes, {});
    assert.deepEqual(yield* keepWarm.read(parentId), { enabled: false });

    yield* sql`
      UPDATE orchestration_v2_projection_subagents
      SET payload_json = ${task("Done.")}, status = 'completed'
      WHERE subagent_id = 'task:1'`;
    assert.deepEqual(yield* KeepWarm.readDelegatingThreads(), []);
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "the admission hook refuses task-derived warming when the thread has its own idle choice",
  () =>
    Effect.gen(function* () {
      const settings = yield* Settings.ServerSettingsService;
      const hooks = yield* Hooks.AdmissionHooks;
      for (const trigger of ["delegatedTasks", "scheduledTask"] as const) {
        const command = {
          type: "message.dispatch" as const,
          threadId,
          commandId: CommandId.make(`keep-warm:admission:${trigger}`),
          messageId: MessageId.make(`keep-warm:admission:${trigger}`),
          text: KEEP_WARM_PING_TEXT,
          attachments: [],
          dispatchMode: { type: "start_immediately" as const },
          createdBy: "agent" as const,
          creationSource: "server" as const,
          idleAdmission: {
            mode: "keepWarm" as const,
            latestRunId: null,
            updatedAt: 0,
            providerInstanceId: instanceId,
            enabledAt: "1970-01-01T00:00:00.000Z",
            trigger,
          },
        };
        yield* settings.updateSettings({ threadIdleModes: { [threadId]: null } });
        assert.isTrue(yield* hooks.permits(command));
        yield* settings.updateSettings({
          threadIdleModes: {
            [threadId]: { type: "wight", enabledAt: "1970-01-01T00:00:00.000Z", expiresAt: null },
          },
        });
        assert.isFalse(yield* hooks.permits(command));
      }
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "only open delegated tasks count, each with a delegation time observations never move",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const started = "2026-12-02T10:00:00.000Z";
      const observed = "2026-12-02T15:00:00.000Z";
      const followupAt = "2026-12-02T12:00:00.000Z";
      const remote = (patch: object) => ({
        environmentId: "env:other",
        threadId: "remote:thread",
        label: "Other",
        ...patch,
      });
      const snapshot = (workState: string) => ({ snapshot: { workState } });
      // [parent, task payload, local child: "alive" | "archived" | null, follow-up run, expected]
      const rows: ReadonlyArray<
        readonly [
          string,
          object,
          "alive" | "archived" | null,
          "live" | "monitor" | null,
          string | null,
        ]
      > = [
        ["local-open", { result: null }, "alive", null, started],
        ["local-open-archived-child", { result: null }, "archived", null, null],
        ["local-settled", { result: "Done." }, "alive", null, null],
        ["local-followup", { result: "Done." }, "alive", "live", followupAt],
        ["local-monitor-wake", { result: "Done." }, "alive", "monitor", null],
        [
          "local-followup-disposed",
          { result: "Done.", completionDelivery: { state: "disposed", disposedBy: "parent" } },
          "alive",
          "live",
          null,
        ],
        ["remote-open", { result: null, remoteChild: remote({}) }, null, null, started],
        [
          "remote-open-stopped",
          { result: null, remoteChild: remote({ stop: { requestId: "s" } }) },
          null,
          null,
          null,
        ],
        [
          "remote-open-lost",
          { result: null, remoteChild: remote({ availability: "lost" }) },
          null,
          null,
          null,
        ],
        [
          "remote-working-again",
          { result: "Done.", remoteChild: remote(snapshot("working")) },
          null,
          null,
          started,
        ],
        [
          "remote-lost-working",
          {
            result: "Failed.",
            remoteChild: remote({ ...snapshot("working"), availability: "lost" }),
          },
          null,
          null,
          null,
        ],
        [
          "remote-disposed",
          {
            result: "Done.",
            remoteChild: remote(snapshot("waiting_for_children")),
            completionDelivery: { state: "disposed", disposedBy: "parent" },
          },
          null,
          null,
          null,
        ],
        [
          "remote-result-available",
          { result: "Done.", remoteChild: remote(snapshot("result_available")) },
          null,
          null,
          null,
        ],
      ];
      for (const [parent, payload, child, followup] of rows) {
        const task = `task:${parent}`;
        const childId = child === null ? null : `child:${parent}`;
        if (childId !== null)
          yield* sql`
          INSERT INTO orchestration_v2_projection_threads
            (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
             created_at, updated_at, archived_at, payload_json)
          VALUES (${childId}, 'p', 't', 'claudeAgent', 'full-access', 'default', ${started},
            ${started}, ${child === "archived" ? started : null},
            ${JSON.stringify({ archivedAt: child === "archived" ? started : null })})`;
        const settled = "result" in payload && payload.result !== null;
        // A remote observation rewrites updated_at; the delegation time must not follow it.
        yield* sql`
        INSERT INTO orchestration_v2_projection_subagents
          (subagent_id, thread_id, parent_node_id, provider, child_thread_id, origin, status,
           started_at, completed_at, updated_at, payload_json)
        VALUES (${task}, ${parent}, ${task}, 'claudeAgent', ${childId}, 'app_owned',
          ${settled ? "completed" : "running"}, ${started}, ${settled ? started : null},
          ${observed}, ${JSON.stringify(payload)})`;
        if (followup !== null && childId !== null) {
          const messageId = `message:${parent}`;
          yield* sql`
          INSERT INTO orchestration_v2_projection_runs
            (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
          VALUES (${`run:${parent}`}, ${childId}, 2, 'claudeAgent', 'running', ${followupAt},
            ${JSON.stringify({ delegatedTaskId: task, userMessageId: messageId })})`;
          if (followup === "monitor")
            yield* sql`
            INSERT INTO orchestration_v2_projection_messages
              (message_id, thread_id, role, streaming, created_at, updated_at, payload_json)
            VALUES (${messageId}, ${childId}, 'user', 0, ${followupAt}, ${followupAt},
              ${JSON.stringify({ notification: { source: { kind: "monitor" } } })})`;
        }
      }
      const open = new Map(
        (yield* KeepWarm.readDelegatingThreads()).map((row) => [row.id as string, row.delegatedAt]),
      );
      assert.deepEqual(
        rows.map(([parent]) => [parent, open.get(parent) ?? null]),
        rows.map(([parent, , , , expected]) => [parent, expected]),
      );
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "only enabled bound non-fresh-session timer tasks in the future count, picking the earliest run",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = "1970-01-01T02:00:00.000Z";
      const past = "1970-01-01T01:00:00.000Z";
      const soon = "1970-01-01T04:00:00.000Z";
      const later = "1970-01-01T10:00:00.000Z";
      yield* TestClock.adjust(2 * 60 * 60_000);
      const insert = (
        id: string,
        opts: {
          enabled?: number;
          threadId?: string | null;
          threadMode?: string;
          schedule?: object;
          nextRunAt?: string | null;
        },
      ) => sql`
        INSERT INTO scheduled_tasks (
          task_id, title, prompt, enabled, schedule_json, project_id, thread_id, thread_mode,
          workspace_strategy_json, model_selection_json, runtime_mode, interaction_mode,
          created_by, creation_source, created_at, updated_at, next_run_at, last_run_status, run_count
        ) VALUES (
          ${id}, ${id}, 'p', ${opts.enabled ?? 1},
          ${JSON.stringify(opts.schedule ?? { type: "once", runAt: soon })},
          'p', ${opts.threadId === undefined ? `thread:${id}` : opts.threadId},
          ${opts.threadMode ?? "continue"},
          '{"type":"root"}', '{"instanceId":"claudeAgent","model":"claude-haiku-4-5"}',
          'full-access', 'default', 'agent', 'mcp', ${now}, ${now},
          ${opts.nextRunAt === undefined ? soon : opts.nextRunAt}, 'never', 0
        )`;
      // Eligible thread with past, soon, and later runs: must pick soon.
      yield* insert("multi-past", { threadId: "thread:multi", nextRunAt: past });
      yield* insert("multi-later", { threadId: "thread:multi", nextRunAt: later });
      yield* insert("multi-soon", { threadId: "thread:multi", nextRunAt: soon });
      // Excluded rows.
      yield* insert("unbound", { threadId: null });
      yield* insert("fresh", { threadMode: "fresh_session" });
      yield* insert("new-thread", { threadMode: "new_thread" });
      yield* insert("disabled", { enabled: 0 });
      yield* insert("webhook", { schedule: { type: "webhook" } });
      yield* insert("wrapped-webhook", {
        schedule: { type: "destination-automation-v1", schedule: { type: "webhook" } },
      });
      yield* insert("past-only", { nextRunAt: past });
      yield* insert("null-next", { nextRunAt: null });
      // Command tasks run no agent turn, so they never warm; a sooner one does not count.
      yield* ensureCheckSchema;
      const check = (id: string, state: object) => sql`
        INSERT INTO fork_scheduled_task_checks (task_id, revision, state_json)
        VALUES (${id}, 1, ${JSON.stringify(state)})`;
      yield* insert("command-only", {});
      yield* check("command-only", { kind: "command" });
      yield* insert("command-stamped", {});
      yield* check("command-stamped", {
        version: "destination-automation-v1",
        state: { kind: "command" },
      });
      yield* insert("checked-agent", {});
      yield* check("checked-agent", { kind: "agent" });
      yield* insert("mixed-command", { threadId: "thread:mixed", nextRunAt: soon });
      yield* check("mixed-command", { kind: "command" });
      yield* insert("mixed-agent", { threadId: "thread:mixed", nextRunAt: later });

      assert.deepEqual(
        (yield* KeepWarm.readScheduledThreads()).toSorted((a, b) => a.id.localeCompare(b.id)),
        [
          { id: ThreadId.make("thread:checked-agent"), nextRunAt: soon },
          { id: ThreadId.make("thread:mixed"), nextRunAt: later },
          { id: ThreadId.make("thread:multi"), nextRunAt: soon },
        ],
      );
    }).pipe(Effect.provide(layer)),
);

it.effect("a scheduled task change event triggers reconciliation and warms the bound thread", () =>
  Effect.gen(function* () {
    const scheduleChanges = yield* Queue.unbounded<void>();
    const scheduledLayer = Layer.mock(ScheduledTaskService.ScheduledTaskService)({
      streamChanges: Stream.fromQueue(scheduleChanges),
    });
    const depsWithSchedules = Layer.mergeAll(
      foundation,
      replay,
      hooks,
      Threads.layer.pipe(Layer.provide(Layer.merge(replay, foundation))),
      scheduledLayer,
      Layer.succeed(ServerActivation, Effect.void),
    );
    const liveLayer = Layer.mergeAll(
      depsWithSchedules,
      KeepWarm.layer.pipe(Layer.provide(depsWithSchedules)),
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threads = yield* Threads.ThreadManagementService;
      const settings = yield* Settings.ServerSettingsService;
      const sql = yield* SqlClient.SqlClient;
      const boundId = ThreadId.make("keep-warm:scheduled");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:scheduled"),
        threadId: boundId,
        projectId: ProjectId.make("project:keep-warm"),
        title: "Scheduled",
        modelSelection: { instanceId, model: "claude-haiku-4-5" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const t0 = "1970-01-01T00:00:00.000Z";
      yield* sql`
        INSERT INTO orchestration_v2_projection_runs
          (run_id, thread_id, ordinal, provider, status, requested_at, completed_at, payload_json)
        VALUES ('run:scheduled', ${boundId}, 1, 'claudeAgent', 'completed', ${t0}, ${t0},
          ${encodeRun({
            id: RunId.make("run:scheduled"),
            threadId: boundId,
            ordinal: 1,
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "claude-haiku-4-5" },
            providerThreadId: null,
            userMessageId: MessageId.make("message:scheduled"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: DateTime.makeUnsafe(0),
            startedAt: DateTime.makeUnsafe(0),
            completedAt: DateTime.makeUnsafe(0),
            checkpointId: null,
            contextHandoffId: null,
          })})`;
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
      const pingCreated = yield* threads.streamDomainEvents.pipe(
        Stream.filter((event) => event.type === "run.created" && event.threadId === boundId),
        Stream.runHead,
        Effect.forkChild,
      );
      // Task is added after the thread went idle; the change stream wakes the reconciler.
      const runAt = "1970-01-01T04:00:00.000Z";
      yield* sql`
        INSERT INTO scheduled_tasks (
          task_id, title, prompt, enabled, schedule_json, project_id, thread_id, thread_mode,
          workspace_strategy_json, model_selection_json, runtime_mode, interaction_mode,
          created_by, creation_source, created_at, updated_at, next_run_at, last_run_status, run_count
        ) VALUES (
          'task:bound', 'Bound', 'p', 1, ${JSON.stringify({ type: "once", runAt })},
          'project:keep-warm', ${boundId}, 'continue',
          '{"type":"root"}', '{"instanceId":"claudeAgent","model":"claude-haiku-4-5"}',
          'full-access', 'default', 'agent', 'mcp', ${t0}, ${t0}, ${runAt}, 'never', 0
        )`;
      yield* Queue.offer(scheduleChanges, undefined);
      yield* Fiber.join(pingCreated);
      const pinged = yield* orchestrator.getThreadProjection(boundId);
      assert.deepEqual(
        pinged.messages.map((message) => message.text),
        [KEEP_WARM_PING_TEXT],
      );
      assert.deepEqual((yield* settings.getSettings).threadIdleModes, {});
    }).pipe(Effect.provide(liveLayer));
  }),
);
