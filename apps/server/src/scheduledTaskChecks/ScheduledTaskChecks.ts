import { requestDigest } from "../mcp/McpRequestReceipts.ts";
import * as MutationReceipts from "../scheduledTasks/mutationReceipts.ts";
import { ScheduledTaskId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { linkOriginIsFenced, OrchestrationV2RunJson } from "@t3tools/contracts/orchestrationV2";
import {
  type OrchestratorMcpUpdateScheduledTaskInput,
  OrchestratorMcpFailure,
} from "@t3tools/contracts/orchestratorMcp";
import { DEFAULT_PRISM_LANE } from "@t3tools/contracts/prism";
import {
  scheduledTaskThreadMode,
  ScheduledTaskError,
  type ScheduledTask,
  type ScheduledTaskSchedule,
  type ScheduledTaskUpsertInput,
  type ScheduledTaskRunNowInput,
  type ScheduledTaskRunNowResult,
} from "@t3tools/contracts/scheduledTask";
import {
  isForkScheduledTaskSchedule,
  type ScheduledTaskOutcomeCheckUpdate,
} from "@t3tools/contracts/scheduledTaskChecks";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlError from "effect/sql/SqlError";

import { readRetirementState } from "../childThreads/retirement.ts";
import { ProviderAdapterRegistryV2 } from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as Prism from "../prism/PrismService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { ProcessRunner } from "../processRunner.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import { nextScheduledRunAt } from "../scheduledTasks/Schedule.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { COMMAND_TIMEOUT_MS, startShellCommand } from "./commandRunner.ts";
import {
  ScheduledTaskDispatchPolicy,
  type ScheduledTaskDispatchDecision,
} from "./DispatchPolicy.ts";
import {
  effectiveRole,
  makeCheckedRuns,
  ScheduledTaskCheckError,
  type CheckedRuns,
} from "./engine.ts";
import { followSend, reportsFence, ScheduledTaskSpectra } from "./handoff.ts";
import {
  chooseMinutes,
  effectiveFixedTime,
  forkSameSchedule,
  occupiedMinutes,
} from "./schedules.ts";
import {
  CHECK_OUTPUT_BYTES,
  activeCheck,
  checkedRunPassed,
  checkedRunStatus,
  commandSummary,
  outcomeCheckSummary,
  prismRoleSummary,
  unfinishedRun,
  type CheckState,
  type CheckedRun,
  type RunSend,
} from "./state.ts";
import { ensureCheckSchema, listCheckStates, readCheckState } from "./store.ts";
import { ownedCheckedRunThreadId, ownsScheduledThread } from "./runPrompt.ts";

/** The fork summaries an agent sees on a listed task. */
export const forkSummaryFields = (task: ScheduledTask) => ({
  ...(task.prismRole === undefined ? {} : { prismRole: task.prismRole }),
  ...(task.outcomeCheck === undefined ? {} : { outcomeCheck: task.outcomeCheck }),
  ...(task.command === undefined ? {} : { command: task.command }),
});

const hasForkFields = (fields: ScheduledTaskOutcomeCheckUpdate, creating = false) =>
  fields.checkCommand !== undefined ||
  fields.checkReason !== undefined ||
  fields.revertCheckVersion !== undefined ||
  (fields.role !== undefined && (!creating || fields.role !== null)) ||
  fields.lane !== undefined ||
  fields.command !== undefined;

/** The calling agent's thread, as upstream's tool handlers load it. */
type Caller = { readonly thread: { readonly id: ThreadId } } | undefined;

/**
 * The hooks upstream's agent tools call (`schedule_task`, `update_scheduled_task`,
 * `delete_scheduled_task`), so outcome checks and command tasks never need
 * logic inside the tool handlers.
 */
export class ScheduledTaskChecks extends Context.Service<
  ScheduledTaskChecks,
  {
    /**
     * Wraps `schedule_task`'s save in place: a new task's fork fields and its
     * upstream row commit in one transaction, so the task never fires without
     * them and a failed save leaves neither.
     */
    readonly schedule: <A, E, R>(
      hook: {
        readonly input: ScheduledTaskOutcomeCheckUpdate & {
          readonly schedule: { readonly type: ScheduledTaskSchedule["type"] };
          readonly clientRequestId?: string | undefined;
        };
        readonly projectId: ScheduledTask["projectId"];
        readonly parent: Caller;
        readonly bindToCurrentThread: boolean;
        readonly scope: { readonly requestNamespace: string };
      },
      save: (input: ScheduledTaskUpsertInput) => Effect.Effect<A, E, R>,
    ) => (
      input: ScheduledTaskUpsertInput,
    ) => Effect.Effect<A, E | ScheduledTaskError | OrchestratorMcpFailure, R>;
    /**
     * Wraps `update_scheduled_task`'s save the same way, under the task's lock
     * so no fire sees the new fork fields with the old definition. Refuses a
     * judged thread changing its own task.
     */
    readonly update: <A, E, R>(
      hook: {
        readonly input: OrchestratorMcpUpdateScheduledTaskInput;
        readonly existing: ScheduledTask;
        readonly threadId: ThreadId | null;
        readonly parent: Caller;
      },
      save: (input: ScheduledTaskUpsertInput) => Effect.Effect<A, E, R>,
    ) => (
      input: ScheduledTaskUpsertInput,
    ) => Effect.Effect<A, E | ScheduledTaskError | OrchestratorMcpFailure, R>;
    /**
     * Wraps `delete_scheduled_task`'s delete: a judged thread cannot delete its
     * own task. The guard runs inside the decorated delete, under the task's lock.
     */
    readonly delete: <I, A, E, R>(
      hook: { readonly existing: ScheduledTask; readonly parent: Caller },
      remove: (input: I) => Effect.Effect<A, E, R>,
    ) => (input: I) => Effect.Effect<A, E | ScheduledTaskError | OrchestratorMcpFailure, R>;
    /** Advances every unfinished fork run one step; the shared scheduler runs it each tick. */
    readonly reconcile: Effect.Effect<void, ScheduledTaskError>;
  }
>()("t3/scheduledTaskChecks/ScheduledTaskChecks") {}

class PendingRole extends Context.Reference<Pick<ScheduledTaskOutcomeCheckUpdate, "role" | "lane">>(
  "t3/scheduledTaskChecks/PendingRole",
  { defaultValue: () => ({}) },
) {}

const effectiveThreadId = (input: ScheduledTaskUpsertInput, existing?: ScheduledTask) =>
  ScheduledTaskService.resolveThreadBinding(input, existing ?? null).threadId;

/** The agent thread deleting a task through its tools, for the judged-thread guard; null otherwise. */
class ScheduledTaskDeleteActor extends Context.Reference<ThreadId | null>(
  "t3/scheduledTaskChecks/ScheduledTaskDeleteActor",
  { defaultValue: () => null },
) {}

/** A transaction that cannot begin or commit is a defect, not a caller error. */
const rethrowSql = <A, E, R>(effect: Effect.Effect<A, E | SqlError.SqlError, R>) =>
  effect.pipe(Effect.catchIf(SqlError.isSqlError, (error) => Effect.die(error)));

const unavailableHere = () =>
  new ScheduledTaskError({
    message: "Outcome checks, Prism roles and command tasks are not available in this environment.",
  });

/** The hooks where the service exists; otherwise every fork field is refused, never ignored. */
export const orRefuse = (
  checks: Option.Option<ScheduledTaskChecks["Service"]>,
): ScheduledTaskChecks["Service"] =>
  Option.getOrElse(checks, () => ({
    schedule: (hook, save) => (input) =>
      hasForkFields(hook.input) ? Effect.fail(unavailableHere()) : save(input),
    update: (hook, save) => (input) =>
      hasForkFields(hook.input) ? Effect.fail(unavailableHere()) : save(input),
    delete: (_hook, remove) => remove,
    reconcile: Effect.void,
  }));

class Engine extends Context.Service<
  Engine,
  {
    readonly runs: CheckedRuns;
    readonly changes: PubSub.PubSub<void>;
    readonly sql: SqlClient.SqlClient;
  }
>()("t3/scheduledTaskChecks/ScheduledTaskChecks/Engine") {}

// Stored payloads are JSON-encoded: dates are ISO strings, so the JSON codec decodes them.
const decodeRun = Schema.decodeUnknownOption(Schema.fromJsonString(OrchestrationV2RunJson));
const isCheckError = Schema.is(ScheduledTaskCheckError);
const BUSY_STATUSES = new Set(["preparing", "queued", "starting", "running", "waiting"]);
// Server-generated values only. Inert inside single quotes, double quotes or none at all.
const SAFE_VALUE = /^[A-Za-z0-9._:-]+$/;

/**
 * Fills `{date}`, `{run_id}` and `{task_id}`; refuses, before anything runs,
 * a referenced value a shell could interpret.
 */
export const expandCheckCommand = (
  command: string,
  variables: { readonly date: string; readonly runId: string; readonly taskId: string },
): Effect.Effect<string, ScheduledTaskCheckError> => {
  const valueOf = (key: string | undefined) =>
    key === "date" ? variables.date : key === "run_id" ? variables.runId : variables.taskId;
  const placeholders = /\{(date|run_id|task_id)\}/g;
  const used = [...command.matchAll(placeholders)].map((match) => valueOf(match[1]));
  return used.every((value) => SAFE_VALUE.test(value))
    ? Effect.succeed(command.replace(placeholders, (_, key: string) => valueOf(key)))
    : Effect.fail(
        new ScheduledTaskCheckError({
          message: "Refusing to substitute a value with shell syntax.",
        }),
      );
};

const checkError = (message: string) => (cause: unknown) =>
  new ScheduledTaskCheckError({
    message: `${message}${cause instanceof Error && cause.message ? `: ${cause.message}` : ""}`,
  });

const makeEngine = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projects = yield* ProjectStore.ProjectStoreV2;
  const threadLaunch = yield* ThreadLaunchService.ThreadLaunchService;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const processes = yield* ProcessRunner;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const prism = yield* Prism.PrismService;
  const adapters = yield* ProviderAdapterRegistryV2;
  const providers = yield* ProviderRegistry.ProviderRegistry;
  // Spectrum provides its Spectra here once wired; without it no run has any.
  const spectra = yield* ScheduledTaskSpectra;
  const changes = yield* PubSub.sliding<void>(1);
  yield* ensureCheckSchema;

  const shellOf = (threadId: ThreadId) =>
    projections.getThreadShell(threadId).pipe(Effect.mapError(checkError("Could not read thread")));

  const retirementOf = (threadId: ThreadId) =>
    readRetirementState(threadId).pipe(
      Effect.provideService(ProjectionStore.ProjectionStoreV2, projections),
      Effect.mapError(checkError("Could not read thread retirement")),
    );

  const dispatchCheckedSend = Effect.fn("ScheduledTaskChecks.dispatchCheckedSend")(function* (
    taskId: ScheduledTaskId,
    run: CheckedRun,
    send: RunSend,
  ) {
    const payload = send.payload;
    if (payload === undefined)
      return yield* new ScheduledTaskCheckError({
        message: "The recorded send lost its payload and cannot be repeated.",
      });
    const threadId = run.threadId!;
    // Automatic sends are server messages: they never acknowledge a retirement.
    const provenance = { createdBy: "system", creationSource: "server" } as const;
    const launch = payload.launch;
    if (payload.linkOrigin !== undefined && linkOriginIsFenced(payload.linkOrigin)) {
      const target = yield* shellOf(threadId);
      if (target !== null && target.linkOrigin?.sessionId !== payload.linkOrigin.sessionId)
        return yield* new ScheduledTaskCheckError({
          message: "A linked scheduled send may target only its own link's thread.",
        });
    }
    if (launch !== null && (launch.bare !== undefined || (yield* shellOf(threadId)) === null)) {
      const start = threadLaunch.launch({
        purposeSource: payload.purposeSource,
        commandId: send.commandId,
        threadId,
        ...launch,
        ...(payload.bareReadGrant === undefined ? {} : { bareReadGrant: payload.bareReadGrant }),
        ...(payload.linkOrigin === undefined ? {} : { linkOrigin: payload.linkOrigin }),
        initialMessage: {
          messageId: send.messageId,
          scheduledTaskId: taskId,
          text: payload.text,
          attachments: [],
        },
        ...provenance,
      });
      yield* (
        launch.bare === undefined
          ? start
          : threadLaunch.replayOrLaunch(
              {
                commandId: send.commandId,
                purposeSource: payload.purposeSource,
                threadId,
                projectId: launch.projectId,
                ...(launch.bare === undefined ? {} : { bare: launch.bare }),
                runtimeMode: launch.runtimeMode,
                interactionMode: launch.interactionMode,
                createdBy: "agent",
                ...(payload.linkOrigin === undefined ? {} : { linkOrigin: payload.linkOrigin }),
                messageId: send.messageId,
              },
              start,
            )
      ).pipe(Effect.mapError(checkError("Could not start the scheduled thread")));
      return;
    }
    // A run without work yet resumes a stopped thread, as any scheduled task does; a "continue"
    // never does, and neither reopens a Spectrum.
    const resumes =
      send.kind === "start" &&
      (yield* retirementOf(threadId)).retired &&
      (yield* shellOf(threadId))?.forkSpectrumRunning === undefined;
    yield* threads
      .sendToThread({
        purposeSource: payload.purposeSource,
        projectId: payload.projectId,
        commandId: send.commandId,
        threadId,
        messageId: send.messageId,
        scheduledTaskId: taskId,
        text: payload.text,
        attachments: [],
        // Never interrupt the thread; its stored model and effort are kept.
        mode: "queue",
        ...(resumes ? ({ createdBy: "agent", creationSource: "mcp" } as const) : provenance),
      })
      .pipe(Effect.mapError(checkError("Could not send the scheduled message")));
  });

  const runs = yield* makeCheckedRuns({
    changed: sql.afterCommit(PubSub.publish(changes, undefined).pipe(Effect.asVoid)),
    workOpen: (run) => {
      const last = run.sends.at(-1);
      return last === undefined || run.threadId === null
        ? Effect.succeed(false)
        : followSend(run.threadId, last.messageId).pipe(
            Effect.map((end) => end.kind === "waiting"),
            Effect.mapError(checkError("Could not follow the scheduled run")),
          );
    },
    reportsFence: (schedulerRunId) =>
      reportsFence(schedulerRunId).pipe(
        Effect.provideService(ScheduledTaskSpectra, spectra),
        Effect.mapError(checkError("Could not read the run's bound reports")),
      ),
    observe: Effect.fn("ScheduledTaskChecks.observe")(
      function* (task, run) {
        const threadId = run.threadId!;
        const shell = yield* shellOf(threadId);
        if (shell === null) {
          // A new-thread run's thread exists once any of its sends was accepted, so
          // missing after that it was deleted. Missing before, it was never created
          // (a rejected or failed launch) and is launched again.
          const accepted =
            run.sends.length === 0
              ? []
              : yield* sql`
                  SELECT 1 FROM orchestration_command_receipts
                  WHERE command_id IN ${sql.in(run.sends.map((send) => send.commandId))}
                    AND status = 'accepted'
                  LIMIT 1
                `.pipe(Effect.mapError(checkError("Could not read the run's receipts")));
          const neverCreated = task.threadId === null && !run.hasWork && accepted.length === 0;
          return {
            unavailable: !neverCreated,
            threadMissing: neverCreated,
            landed: false,
            started: false,
            busy: false,
            blocked: false,
            usageLimit: null,
            runError: null,
          };
        }
        const messageIds = run.sends.map((send) => send.messageId);
        const rows =
          messageIds.length === 0
            ? []
            : yield* sql<{ payload_json: string }>`
                SELECT payload_json FROM orchestration_v2_projection_runs
                WHERE thread_id = ${threadId}
                  AND json_extract(payload_json, '$.userMessageId') IN ${sql.in(messageIds)}
              `.pipe(Effect.mapError(checkError("Could not read runs")));
        const sendRuns = rows.flatMap((row) => Option.toArray(decodeRun(row.payload_json)));
        const queued = yield* sql`
          SELECT 1 FROM orchestration_v2_projection_runs
          WHERE thread_id = ${threadId} AND status = 'queued'
            -- Stop holds queued messages until a person sends them.
            AND json_extract(payload_json, '$.queueHeld') IS NOT 1
          LIMIT 1
        `.pipe(Effect.mapError(checkError("Could not read runs")));
        const last = run.sends.at(-1);
        const landed =
          last !== undefined && sendRuns.some((entry) => entry.userMessageId === last.messageId);
        const limited = shell.status === "failed" && shell.lastErrorClass === "usage_limit";
        // The latest send's work, followed through exact continuations and recovery facts.
        const work =
          last === undefined
            ? null
            : yield* followSend(threadId, last.messageId).pipe(
                Effect.mapError(checkError("Could not follow the scheduled run")),
              );
        // Stop retires the thread, so whatever its work came to, this run is over.
        const { retired, complete } = yield* retirementOf(threadId);
        const stopped =
          work?.kind === "stopped" ||
          (retired && complete && work !== null && work.kind !== "waiting");
        // Stop may still be ending the turn, and a "start" send resumes the thread once it lands.
        const settling = landed
          ? shell.activeRunId !== null
          : last?.kind === "start" && shell.forkSpectrumRunning === undefined;
        return {
          unavailable: shell.archivedAt !== null || !complete || (retired && !settling),
          threadMissing: false,
          landed,
          started: sendRuns.some((entry) => entry.startedAt !== null),
          busy:
            shell.activeRunId !== null ||
            BUSY_STATUSES.has(shell.status) ||
            queued.length > 0 ||
            (sendRuns.length > 0 && work?.kind === "waiting"),
          stopped,
          blocked: shell.pendingRuntimeRequest !== null || shell.hasActionableProposedPlan,
          usageLimit: limited
            ? {
                resetAt:
                  shell.usageLimitResetAt == null ? null : Date.parse(shell.usageLimitResetAt),
                upstreamResumes: shell.limitRecovery?.autoResume === true,
              }
            : null,
          runError: shell.status === "failed" ? (shell.lastError ?? "The run failed.") : null,
        };
      },
      Effect.provideService(SqlClient.SqlClient, sql),
    ),
    dispatch: Effect.fn("ScheduledTaskChecks.dispatch")(function* ({ taskId, run, send }) {
      return yield* dispatchCheckedSend(taskId, run, send);
    }),
    runCheck: Effect.fn("ScheduledTaskChecks.runCheck")(function* ({
      command,
      cwd,
      taskId,
      runId,
      date,
    }) {
      return yield* expandCheckCommand(command, { taskId, runId, date }).pipe(
        Effect.flatMap((expanded) =>
          processes
            .run({
              command: "/bin/sh",
              args: ["-c", expanded],
              cwd,
              timeout: "30 seconds",
              maxOutputBytes: CHECK_OUTPUT_BYTES,
              outputMode: "truncate",
              timeoutBehavior: "timedOutResult",
            })
            .pipe(Effect.mapError(checkError("Outcome check could not run"))),
        ),
        Effect.map((result) => ({
          passed: result.code === 0 && !result.timedOut,
          output: `${result.stdout}${result.stderr}${result.timedOut ? "\nOutcome check timed out." : ""}`,
        })),
      );
    }),
    start: ({ command, cwd, taskId, runId, date }) =>
      expandCheckCommand(command, { taskId, runId, date }).pipe(
        Effect.flatMap((expanded) =>
          startShellCommand({ command: expanded, cwd, deadline: Effect.sleep(COMMAND_TIMEOUT_MS) }),
        ),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
      ),
    workspace: Effect.fn("ScheduledTaskChecks.workspace")(function* ({ projectId, threadId }) {
      const shell = threadId === null ? null : yield* shellOf(threadId);
      if (shell?.worktreePath) return shell.worktreePath;
      const project = yield* projects
        .get(projectId)
        .pipe(Effect.mapError(checkError("Could not read project")));
      if (Option.isNone(project))
        return yield* new ScheduledTaskCheckError({ message: "Target project not found." });
      return project.value.workspaceRoot;
    }),
    recoverAcceptedWebhook: Effect.fn("ScheduledTaskChecks.recoverAcceptedWebhook")(
      function* (
        task,
        deliveryId,
      ): Effect.fn.Return<ScheduledTaskDispatchDecision | undefined, ScheduledTaskCheckError> {
        const base = `scheduled-task:${task.id}:webhook:${deliveryId}`;
        const initial = `${base}:initial-message`;
        const receipts = yield* sql<{
          command_id: string;
          command_type: string;
          aggregate_id: ThreadId;
        }>`
          SELECT command_id, command_type, aggregate_id FROM orchestration_command_receipts
          WHERE command_id IN (${base}, ${initial}) AND status = 'accepted'
        `.pipe(Effect.mapError(checkError("Could not read the webhook's receipts")));
        const receipt = receipts.find((row) => row.command_id === base);
        if (receipt?.command_type === "message.dispatch") return { _tag: "upstream" };
        if (receipt?.command_type !== "thread.create") return undefined;
        if (task.threadId !== null) {
          // The first launch bound its thread before the pending delivery could finish.
          return receipts.some((row) => row.command_id === initial)
            ? { _tag: "fork", dispatch: Effect.void }
            : undefined;
        }
        const shell = yield* shellOf(receipt.aggregate_id);
        return {
          _tag: "upstream",
          role: shell === null ? undefined : { modelSelection: shell.modelSelection },
        };
      },
    ),
    role: Effect.fn("ScheduledTaskChecks.role")(function* (state, task, threadId) {
      if (state.role === null) return null;
      const launching = threadId === null;
      // A schedule can retain its creator's model after Prism launched a different one.
      let explicit = task.modelSelection;
      if (state.role === "writer" && threadId !== null) {
        const shell = yield* shellOf(threadId);
        if (!shell)
          return yield* new ScheduledTaskCheckError({ message: "Writer thread not found." });
        explicit = shell.modelSelection;
      }
      return yield* prism
        .resolve({
          bare: task.bare !== undefined,
          projectId: task.projectId,
          role: state.role,
          // A post keeps its thread's model; a ui task only posts into the thread it launched.
          lane: launching ? (state.lane ?? undefined) : undefined,
          // Validate new launches before dispatch. Posts retain their existing model.
          ...(launching
            ? {
                inherited: task.modelSelection,
                validate: (selection: ModelSelection) =>
                  Prism.validateLaunchSelection(selection, task.bare !== undefined).pipe(
                    Effect.provideService(ProviderAdapterRegistryV2, adapters),
                    Effect.provideService(ProviderRegistry.ProviderRegistry, providers),
                  ),
              }
            : { explicit }),
        })
        .pipe(
          Effect.map((picked) => ({
            modelSelection: picked.modelSelection,
          })),
          Effect.mapError(
            (error) =>
              new ScheduledTaskCheckError({
                message: `Prism could not start role ${state.role}: ${error.message}`,
              }),
          ),
        );
    }),
  });
  return { runs, changes, sql };
});

const engineLayer = Layer.effect(Engine, makeEngine);

const policyLayer = Layer.effect(
  ScheduledTaskDispatchPolicy,
  Effect.gen(function* () {
    const { runs, sql } = yield* Engine;
    const withSql = <A, E>(effect: Effect.Effect<A, E, SqlClient.SqlClient>) =>
      Effect.provideService(effect, SqlClient.SqlClient, sql);
    return {
      beforeDefinitionChange: Effect.fn("ScheduledTaskDispatchPolicy.beforeDefinitionChange")(
        function* (id) {
          const state = yield* readCheckState(id);
          const run = state === null ? undefined : unfinishedRun(state);
          if (state === null || run === undefined) return;
          return yield* new ScheduledTaskError({
            message: "Let the unfinished scheduled run finish before moving the task.",
            taskId: id,
          });
        },
        (effect, id) =>
          withSql(effect).pipe(
            Effect.mapError((error) =>
              error._tag === "ScheduledTaskError" ? error : toTaskError(id)(error),
            ),
          ),
      ),
      decide: Effect.fn("ScheduledTaskDispatchPolicy.decide")((input) =>
        runs.decide(input).pipe(Effect.provideService(SqlClient.SqlClient, sql)),
      ),
    };
  }),
);

const toTaskError = (taskId: ScheduledTaskId | undefined) => (cause: unknown) =>
  new ScheduledTaskError({
    message: isCheckError(cause) ? cause.message : "Could not read the task's fork state.",
    ...(taskId === undefined ? {} : { taskId }),
    cause,
  });

/** The read model reports a fork run's real outcome, never a bare dispatch. */
/**
 * What the live task subscription carries: everything but command output,
 * which only the list and the agent tools return. Every client holds the
 * subscription open, and none shows output from it.
 */
function withoutCommandOutput(task: ScheduledTask): ScheduledTask {
  const run = task.command?.run;
  if (run?.output === undefined) return task;
  const { output: _output, ...compact } = run;
  return { ...task, command: { ...task.command!, run: compact } };
}

function withForkState(task: ScheduledTask, state: CheckState | undefined): ScheduledTask {
  if (state === undefined) return task;
  const status = checkedRunStatus(state);
  const prismRole = prismRoleSummary(state);
  return {
    ...task,
    ...(state.kind === "command"
      ? { command: commandSummary(state) }
      : {
          outcomeCheck: outcomeCheckSummary(state),
          ...(prismRole === undefined ? {} : { prismRole }),
        }),
    ...(status === null ? {} : { lastRunStatus: status.status, lastRunError: status.error }),
  };
}

const DAY_MS = 86_400_000;
const MINUTE_MS = 60_000;

/** Minutes other enabled tasks fire in the next nine days, for minute spreading. */
function busyMinutes(
  tasks: ReadonlyArray<ScheduledTask>,
  exceptId: string | undefined,
  nowMs: number,
) {
  const minutes = new Set<number>();
  const end = nowMs + 9 * DAY_MS;
  for (const task of tasks) {
    if (task.id === exceptId || !task.enabled) continue;
    const schedule = task.schedule;
    if (isForkScheduledTaskSchedule(schedule)) {
      for (const minute of occupiedMinutes(schedule, nowMs)) minutes.add(minute);
    } else if (schedule.type === "fixed_time") {
      let from: DateTime.DateTime = DateTime.makeUnsafe(nowMs);
      for (let step = 0; step < 16; step += 1) {
        const next = nextScheduledRunAt(schedule, from);
        if (next === null || DateTime.toEpochMillis(next) > end) break;
        minutes.add(Math.floor(DateTime.toEpochMillis(next) / MINUTE_MS));
        from = next;
      }
    } else if (schedule.type === "interval" && task.nextRunAt !== null) {
      const every = Math.max(schedule.everyMs, MINUTE_MS);
      for (let at = Date.parse(task.nextRunAt); at <= end; at += every)
        if (at >= nowMs) minutes.add(Math.floor(at / MINUTE_MS));
    }
  }
  return minutes;
}

const decoratedLayer = Layer.effect(
  ScheduledTaskService.ScheduledTaskService,
  Effect.gen(function* () {
    const inner = yield* ScheduledTaskService.ScheduledTaskService;
    const { runs, changes, sql } = yield* Engine;
    const crypto = yield* SecureRandom.SecureRandom;
    const withSql = <A, E>(effect: Effect.Effect<A, E, SqlClient.SqlClient>) =>
      Effect.provideService(effect, SqlClient.SqlClient, sql);
    const awaitCheckedRunPass = Effect.fn("ScheduledTaskChecks.awaitCheckedRunPass")(function* (
      threadId: ThreadId,
    ) {
      return yield* Effect.scoped(
        Effect.gen(function* () {
          const changesSubscription = yield* PubSub.subscribe(changes);
          // A report or other wake may run in the same thread without a checked-send message ID.
          const candidates = yield* sql<{ task_id: ScheduledTaskId }>`
            SELECT DISTINCT state.task_id
            FROM fork_scheduled_task_checks AS state, json_each(state.state_json, '$.runs') AS run
            WHERE json_extract(state.state_json, '$.kind') = 'agent'
              AND json_extract(run.value, '$.threadId') = ${threadId}
              AND json_extract(run.value, '$.stage') != 'done'
          `;
          for (const { task_id: taskId } of candidates) {
            const read = withSql(readCheckState(taskId));
            const state = yield* read;
            const run = state === null ? undefined : unfinishedRun(state);
            if (run?.threadId !== threadId) continue;
            if (
              threadId !== ownedCheckedRunThreadId(run.id) &&
              !(yield* withSql(ownsScheduledThread({ id: taskId, threadId })))
            )
              continue;
            const send = run.sends.at(-1);
            return yield* Stream.concat(
              Stream.succeed(undefined),
              Stream.fromSubscription(changesSubscription),
            ).pipe(
              Stream.mapEffect(() =>
                Effect.map(read, (currentState) => {
                  const current = currentState?.runs.find((candidate) => candidate.id === run.id);
                  if (current === undefined || current.sends.at(-1)?.messageId !== send?.messageId)
                    return false;
                  if (current.stage === "running" || current.stage === "usage-limit")
                    return undefined;
                  return checkedRunPassed(current);
                }),
              ),
              Stream.filter((passed): passed is boolean => passed !== undefined),
              Stream.runHead,
              Effect.map(Option.getOrElse(() => false)),
            );
          }
          return true;
        }),
      ).pipe(Effect.orElseSucceed(() => false));
    });
    const states = withSql(listCheckStates()).pipe(
      Effect.map((all) => new Map(all.map((state) => [state.taskId, state] as const))),
    );
    const attach = (task: ScheduledTask) =>
      states.pipe(
        Effect.map((byId) => withForkState(task, byId.get(task.id))),
        Effect.mapError(toTaskError(task.id)),
      );
    const attachList = (result: { readonly tasks: ReadonlyArray<ScheduledTask> }) =>
      states.pipe(
        Effect.map((byId) => ({
          tasks: result.tasks.map((task) => withForkState(task, byId.get(task.id))),
        })),
        Effect.mapError(toTaskError(undefined)),
      );
    const storedScheduleJson = (taskId: ScheduledTaskId) =>
      sql<{ readonly schedule_json: string }>`
        SELECT schedule_json FROM scheduled_tasks WHERE task_id = ${taskId}`.pipe(
        Effect.map((rows) => rows[0]?.schedule_json ?? null),
        Effect.mapError(toTaskError(taskId)),
      );
    const refused = (message: string, taskId: ScheduledTaskId | undefined) =>
      new ScheduledTaskError({ message, ...(taskId === undefined ? {} : { taskId }) });

    type RunNowResult = ScheduledTaskRunNowResult & { readonly threadId: ThreadId | null };
    function runNow(
      input: ScheduledTaskRunNowInput,
    ): Effect.Effect<RunNowResult, ScheduledTaskError>;
    function runNow(
      input: ScheduledTaskRunNowInput,
      options: ScheduledTaskService.ManualOptions,
    ): Effect.Effect<RunNowResult, ScheduledTaskError | OrchestratorMcpFailure>;
    function runNow(input: ScheduledTaskRunNowInput, options?: ScheduledTaskService.ManualOptions) {
      // A keyed result is the original owner's historical receipt. Decorating it
      // with current fork state would silently change that accepted intent.
      return options === undefined
        ? inner
            .runNow(input)
            .pipe(
              Effect.flatMap((result) =>
                attach(result.task).pipe(
                  Effect.map((task) => ({ task, threadId: result.threadId })),
                ),
              ),
            )
        : inner.runNow(input, options);
    }

    const upsertTask = Effect.fn("ScheduledTaskChecks.upsertTask")(
      function* (
        input: ScheduledTaskUpsertInput,
        options?: Parameters<ScheduledTaskService.ScheduledTaskService["Service"]["upsert"]>[1],
        settings?: ScheduledTaskOutcomeCheckUpdate,
      ) {
        const mutation = yield* MutationReceipts.CurrentMutation;
        if (
          mutation !== undefined &&
          Option.isSome(
            yield* MutationReceipts.confirmed(mutation.request).pipe(
              Effect.provideService(SqlClient.SqlClient, sql),
            ),
          )
        )
          return yield* inner.upsert(input, options);
        const now = yield* Clock.currentTimeMillis;
        // Read before the task: a save landing after this read fails the guard below.
        const before = input.id === undefined ? null : yield* storedScheduleJson(input.id);
        const { tasks } = yield* inner.list();
        const existing =
          input.id === undefined ? undefined : tasks.find((task) => task.id === input.id);
        const state =
          input.id === undefined
            ? null
            : yield* withSql(readCheckState(input.id)).pipe(Effect.mapError(toTaskError(input.id)));
        if (
          state !== null &&
          (state.kind === "command" || activeCheck(state) !== undefined) &&
          input.schedule.type === "webhook"
        )
          return yield* refused(
            "Webhook tasks cannot have an outcome check or a shell command.",
            input.id,
          );
        if (settings?.command !== undefined && state?.kind !== "command")
          return yield* refused("Only a command task has a shell command.", input.id);
        if (settings?.role !== undefined && state?.kind === "command")
          return yield* refused("Only an agent task can use a Prism role.", input.id);
        const nextThreadId = effectiveThreadId(input, existing);
        const next = effectiveRole(settings ?? (yield* PendingRole), state);
        if ("error" in next) return yield* refused(next.error, input.id);
        // A first run can bind a restricted task to the thread Prism launched for it.
        if (
          ((next.role === "worker" && next.lane === "ui") || next.role === "writer") &&
          nextThreadId !== null &&
          nextThreadId !== existing?.threadId
        )
          return yield* refused(
            next.role === "writer"
              ? "A writer task must launch on a writing Color, so it cannot be bound to a thread."
              : "A ui lane task must launch its own thread on the ui lane's Colors, so it cannot be bound to a thread.",
            input.id,
          );
        let schedule = input.schedule;
        if (schedule.type === "fixed_time") {
          const effective = effectiveFixedTime(
            schedule,
            existing?.schedule,
            DateTime.zoneToString(DateTime.zoneMakeLocal()),
          );
          if ("error" in effective) return yield* refused(effective.error, input.id);
          schedule = effective.schedule;
        }
        // Only fork triggers need this; upstream handles its own schedule changes.
        const changed =
          existing === undefined ||
          !isForkScheduledTaskSchedule(schedule) ||
          !forkSameSchedule(existing.schedule, schedule);
        if (
          input.enabled &&
          schedule.type === "once" &&
          "at" in schedule &&
          (changed || existing?.enabled !== input.enabled) &&
          Date.parse(schedule.at) <= now
        )
          return yield* refused("The one-shot time is in the past.", input.id);
        if (schedule.type === "fixed_time" && isForkScheduledTaskSchedule(schedule)) {
          // The server places each time; an unchanged schedule keeps its earlier picks.
          const previous =
            existing !== undefined &&
            existing.schedule.type === "fixed_time" &&
            isForkScheduledTaskSchedule(existing.schedule)
              ? existing.schedule.chosen
              : undefined;
          const { chosen: _ignored, ...requested } = schedule;
          const chosen =
            (schedule.windowMinutes ?? 0) === 0
              ? undefined
              : !changed && previous !== undefined
                ? previous
                : chooseMinutes(schedule, busyMinutes(tasks, input.id, now), now);
          schedule = chosen === undefined ? requested : { ...requested, chosen };
        }
        let extension = yield* MutationReceipts.DefinitionExtension;
        if (
          settings !== undefined &&
          input.id !== undefined &&
          (settings.command !== undefined ||
            existing === undefined ||
            (state?.role ?? null) !== next.role ||
            (state?.lane ?? null) !== next.lane)
        ) {
          const taskId = input.id;
          const prepare = withSql(
            runs.prepareSave({
              taskId,
              projectId: input.projectId,
              threadId: nextThreadId,
              schedule,
              fields: settings,
              actor: "user",
              actorThreadId: null,
            }),
          ).pipe(
            Effect.map((commit) =>
              withSql(commit).pipe(Effect.asVoid, Effect.mapError(toTaskError(taskId))),
            ),
            Effect.mapError(toTaskError(taskId)),
          );
          extension = { prepare };
        }
        if (input.id !== undefined && input.schedule.type === "fixed_time") {
          // A newer save must not overwrite fields this merge read outside the transaction.
          const taskId = input.id;
          const unchanged = storedScheduleJson(taskId).pipe(
            Effect.flatMap((current) =>
              current === before
                ? Effect.void
                : Effect.fail(refused("The task changed while saving; try again.", taskId)),
            ),
          );
          extension = {
            prepare:
              extension === undefined
                ? Effect.succeed(unchanged)
                : extension.prepare.pipe(Effect.map((commit) => Effect.andThen(unchanged, commit))),
          };
        }
        const { task } = yield* inner
          .upsert({ ...input, schedule }, options)
          .pipe(Effect.provideService(MutationReceipts.DefinitionExtension, extension));
        if (existing?.enabled === false && input.enabled) yield* PubSub.publish(changes, undefined);
        return { task: yield* attach(task) };
      },
      Effect.catchTags({
        OrchestratorMcpFailure: (cause) =>
          Effect.fail(new ScheduledTaskError({ message: cause.message, cause })),
      }),
    );

    return ScheduledTaskService.ScheduledTaskService.of({
      ...inner,
      awaitCheckedRunPass,
      list: Effect.fn("ScheduledTaskService.ScheduledTaskService.list")(() =>
        inner.list().pipe(Effect.flatMap(attachList)),
      ),
      subscribeList: () =>
        Stream.merge(
          inner.subscribeList(),
          Stream.fromPubSub(changes).pipe(Stream.mapEffect(() => inner.list())),
        ).pipe(
          Stream.mapEffect(attachList),
          Stream.map((result) => ({ ...result, tasks: result.tasks.map(withoutCommandOutput) })),
        ),
      streamChanges: Stream.merge(inner.streamChanges ?? Stream.empty, Stream.fromPubSub(changes)),
      upsert: Effect.fn("ScheduledTaskChecks.upsert")(function* (request, options) {
        const { shellCommand: command, prismRole, ...input } = request;
        if (command !== undefined) {
          if (prismRole !== undefined)
            return yield* refused(
              "A command task runs a shell command and has no outcome check or role.",
              input.id,
            );
          if (input.id === undefined)
            return yield* refused("Only a command task has a shell command.", input.id);
          return yield* runs.withTaskLock(input.id, upsertTask(input, options, { command }));
        }
        if (prismRole === undefined || (prismRole === null && input.id === undefined))
          return yield* upsertTask(input, options);
        const id =
          input.id ??
          (input.commandId !== undefined
            ? ScheduledTaskService.scheduledTaskIdForCommand(input.commandId)
            : ScheduledTaskId.make(`scheduled-task:${yield* crypto.uuidV4().pipe(Effect.orDie)}`));
        const fields =
          prismRole === null
            ? { role: null }
            : prismRole.role === "worker"
              ? { ...prismRole, lane: prismRole.lane ?? DEFAULT_PRISM_LANE }
              : prismRole;
        if (input.id !== undefined) {
          const stored = yield* withSql(readCheckState(input.id)).pipe(
            Effect.mapError(toTaskError(input.id)),
          );
          // A binding edit can echo the role while authorization holds the task lock.
          if (
            stored === null
              ? prismRole === null
              : stored.kind === "agent" &&
                stored.role === fields.role &&
                (fields.role === "worker"
                  ? stored.lane === fields.lane
                  : prismRole?.lane === undefined && stored.lane === null)
          )
            return yield* upsertTask(input, options);
        }
        return yield* runs.withTaskLock(id, upsertTask({ ...input, id }, options, fields));
      }),
      setEnabled: Effect.fn("ScheduledTaskService.ScheduledTaskService.setEnabled")((input) =>
        inner.setEnabled(input).pipe(
          Effect.tap(() =>
            input.enabled ? PubSub.publish(changes, undefined).pipe(Effect.asVoid) : Effect.void,
          ),
          Effect.flatMap((result) => attach(result.task)),
          Effect.map((task) => ({ task })),
        ),
      ),
      // The guard, upstream's delete and the fork state share the task's lock and one transaction.
      delete: Effect.fn("ScheduledTaskChecks.delete")(
        function* (input) {
          const mutation = yield* MutationReceipts.CurrentMutation;
          if (
            mutation !== undefined &&
            Option.isSome(
              yield* MutationReceipts.confirmed(mutation.request).pipe(
                Effect.provideService(SqlClient.SqlClient, sql),
              ),
            )
          )
            return { id: input.id };
          const actorThreadId = yield* ScheduledTaskDeleteActor;
          return yield* runs.removeTask(input.id, actorThreadId, inner.delete(input));
        },
        (effect, input) =>
          effect.pipe(
            Effect.provideService(SqlClient.SqlClient, sql),
            Effect.mapError((error) =>
              error._tag === "ScheduledTaskError"
                ? error
                : new ScheduledTaskError({
                    message: error.message,
                    taskId: input.id,
                    cause: error,
                  }),
            ),
          ),
      ),
      runNow,
      rotateWebhookToken: Effect.fn("ScheduledTaskService.ScheduledTaskService.rotateWebhookToken")(
        (input) =>
          inner.rotateWebhookToken(input).pipe(
            Effect.flatMap((result) => attach(result.task)),
            Effect.map((task) => ({ task })),
          ),
      ),
    });
  }),
);

const checksLayer = Layer.effect(
  ScheduledTaskChecks,
  Effect.gen(function* () {
    // The undecorated upstream service: tasks as stored, before outcome reporting.
    const inner = yield* ScheduledTaskService.ScheduledTaskService;
    const { runs, sql } = yield* Engine;
    const crypto = yield* SecureRandom.SecureRandom;
    const scheduler = yield* Scheduler.Scheduler;
    const withSql = <A, E>(effect: Effect.Effect<A, E, SqlClient.SqlClient>) =>
      Effect.provideService(effect, SqlClient.SqlClient, sql).pipe(
        Effect.mapError((error) =>
          isCheckError(error)
            ? error
            : new ScheduledTaskCheckError({ message: "Could not store the task's fork state." }),
        ),
      );
    const reconcile = Effect.gen(function* () {
      const pending = (yield* listCheckStates().pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.mapError(toTaskError(undefined)),
      )).filter((state) => unfinishedRun(state) !== undefined);
      if (pending.length === 0) return;
      const { tasks } = yield* inner.list();
      const byId = new Map(tasks.map((task) => [task.id, task] as const));
      yield* Effect.forEach(
        pending,
        (state) => {
          const task = byId.get(state.taskId);
          // A deleted task's state is removed with it; nothing drives it meanwhile.
          return task === undefined
            ? Effect.void
            : Effect.provideService(runs.drive(task), SqlClient.SqlClient, sql).pipe(
                Effect.catchCause((cause) =>
                  Effect.logWarning("Fork scheduled task step failed", { taskId: task.id, cause }),
                ),
              );
        },
        { concurrency: 1, discard: true },
      );
    });
    yield* scheduler.register("scheduled-task-checks", reconcile);
    return ScheduledTaskChecks.of({
      schedule:
        ({ input: requested, projectId, parent, bindToCurrentThread, scope }, save) =>
        (input) =>
          Effect.gen(function* () {
            const defaultFreshRole =
              requested.command === undefined &&
              requested.role === undefined &&
              requested.lane === undefined &&
              !bindToCurrentThread;
            const fields = defaultFreshRole
              ? { ...requested, role: "worker" as const, lane: DEFAULT_PRISM_LANE }
              : requested;
            if (!hasForkFields(fields, true)) return yield* save(input);
            // A retried call with the same request key reaches the same task.
            const id =
              input.id ??
              (input.commandId !== undefined
                ? ScheduledTaskService.scheduledTaskIdForCommand(input.commandId)
                : ScheduledTaskId.make(
                    `scheduled-task:${
                      fields.clientRequestId === undefined
                        ? yield* crypto.uuidV4().pipe(Effect.orDie)
                        : `${scope.requestNamespace}:${fields.clientRequestId}`
                    }`,
                  ));
            const prepare = withSql(
              runs.prepareSave({
                taskId: id,
                projectId,
                threadId: bindToCurrentThread && parent !== undefined ? parent.thread.id : null,
                schedule: fields.schedule,
                fields,
                actor: parent?.thread.id ?? "agent",
                actorThreadId: null,
              }),
            ).pipe(
              Effect.map((commit) =>
                withSql(commit).pipe(Effect.asVoid, Effect.mapError(toTaskError(id))),
              ),
              Effect.mapError(toTaskError(id)),
            );
            return yield* runs.withTaskLock(
              id,
              save({ ...input, id }).pipe(
                Effect.provideService(PendingRole, fields),
                Effect.provideService(MutationReceipts.DefinitionExtension, {
                  prepare,
                }),
              ),
            );
          }).pipe(rethrowSql),
      update:
        ({ input: fields, existing, threadId, parent }, save) =>
        (input) =>
          runs
            .withTaskLock(
              existing.id,
              Effect.gen(function* () {
                const current = (yield* inner.list()).tasks.find((task) => task.id === existing.id);
                if (current === undefined)
                  return yield* new ScheduledTaskError({
                    message: "Scheduled task not found.",
                    taskId: existing.id,
                  });
                if (
                  (fields.projectId !== undefined ||
                    fields.bindToCurrentThread !== undefined ||
                    fields.freshSession !== undefined) &&
                  (existing.projectId !== current.projectId ||
                    existing.threadId !== current.threadId ||
                    scheduledTaskThreadMode(existing) !== scheduledTaskThreadMode(current) ||
                    requestDigest(existing.workspaceStrategy) !==
                      requestDigest(current.workspaceStrategy))
                )
                  return yield* new ScheduledTaskError({
                    message: "The schedule destination changed before the edit. Read it and retry.",
                    taskId: current.id,
                  });
                const projectId = fields.projectId ?? current.projectId;
                const boundThread =
                  fields.bindToCurrentThread === undefined ? current.threadId : threadId;
                const updated: ScheduledTaskUpsertInput = {
                  ...input,
                  purposeIntent: fields.purposeIntent ?? current.purposeIntent,
                  bare: fields.bare ?? current.bare,
                  title: fields.title ?? current.title,
                  prompt: fields.prompt ?? current.prompt,
                  enabled: fields.enabled ?? current.enabled,
                  schedule: fields.schedule ?? current.schedule,
                  projectId,
                  threadId: boundThread,
                  threadMode:
                    fields.freshSession === undefined && fields.bindToCurrentThread === undefined
                      ? scheduledTaskThreadMode(current)
                      : input.threadMode,
                  workspaceStrategy:
                    fields.bindToCurrentThread !== undefined || projectId !== current.projectId
                      ? input.workspaceStrategy
                      : current.workspaceStrategy,
                  modelSelection: current.modelSelection,
                  runtimeMode: current.runtimeMode,
                  interactionMode: current.interactionMode,
                  createdBy: current.createdBy,
                  creationSource: current.creationSource,
                  requireExisting: true,
                };
                const prepare = Effect.gen(function* () {
                  const commit = yield* withSql(
                    runs.prepareSave({
                      taskId: current.id,
                      projectId,
                      threadId: effectiveThreadId(updated, current),
                      schedule: updated.schedule,
                      fields,
                      actor: parent?.thread.id ?? "agent",
                      actorThreadId: parent?.thread.id ?? null,
                    }),
                  ).pipe(Effect.mapError(toTaskError(current.id)));
                  return Effect.gen(function* () {
                    const actual = (yield* inner.list()).tasks.find(
                      (task) => task.id === existing.id,
                    );
                    if (requestDigest(actual) !== requestDigest(current))
                      return yield* new ScheduledTaskError({
                        message: "The schedule changed during live authorization.",
                        taskId: current.id,
                      });
                    yield* withSql(commit).pipe(Effect.mapError(toTaskError(current.id)));
                  });
                });
                return yield* save(updated).pipe(
                  Effect.provideService(PendingRole, fields),
                  Effect.provideService(MutationReceipts.DefinitionExtension, {
                    prepare,
                  }),
                );
              }),
            )
            .pipe(rethrowSql),
      delete:
        ({ parent }, remove) =>
        (input) =>
          remove(input).pipe(
            Effect.provideService(ScheduledTaskDeleteActor, parent?.thread.id ?? null),
          ),
      reconcile,
    });
  }),
);

/**
 * Upstream's scheduler with the fork's scheduled task extensions
 * (toolboxmd/chromeria#174): one scheduler, a dispatch policy inside its
 * `runTask`, a read model that reports real outcomes, and a due-work source
 * that continues fork runs.
 */
export const withOutcomeChecks = <E, R>(
  upstream: Layer.Layer<ScheduledTaskService.ScheduledTaskService, E, R>,
) =>
  Layer.merge(decoratedLayer, checksLayer).pipe(
    Layer.provide(upstream.pipe(Layer.provide(policyLayer))),
    Layer.provide(engineLayer),
  );
