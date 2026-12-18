import { requestDigest } from "../mcp/McpRequestReceipts.ts";
import * as AutomationAuthority from "../scheduledTasks/DestinationAutomationAuthority.ts";
import { LEGACY_EXECUTION_PURPOSE, purposeScopeOfSavedIntent } from "@t3tools/contracts";
import * as MutationReceipts from "../scheduledTasks/mutationReceipts.ts";
import { readScheduledBare } from "../scheduledTasks/bareState.ts";
import {
  CommandId,
  MessageId,
  type ThreadId,
  type ModelSelection,
  type ScheduledTask,
  type ScheduledTaskId,
  type ScheduledTaskOutcomeCheckUpdate,
  type ScheduledTaskSchedule,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";

import {
  ScheduledTaskDispatchFailed,
  ScheduledTaskDispatchRefused,
  type ScheduledTaskDispatchDecision,
} from "./DispatchPolicy.ts";
import type { ReportFence } from "./handoff.ts";
import {
  appendScheduledRunSettlement,
  ownedCheckedRunThreadId,
  ownsScheduledThread,
  scheduledRunCanSettle,
} from "./runPrompt.ts";
import { forkScheduledSlot } from "./schedules.ts";
import {
  RECOVERY_DELAYS_MS,
  activeCheck,
  compact,
  type CheckResult,
  type CheckState,
  type CheckedRun,
  type RunSend,
  truncateOutput,
  unfinishedRun,
} from "./state.ts";
import {
  consumeSlot,
  deleteCheckState,
  isCurrentTask,
  postponeRefusedFire,
  readCheckState,
  writeCheckState,
} from "./store.ts";

export class ScheduledTaskCheckError extends Schema.TaggedError<ScheduledTaskCheckError>()(
  "ScheduledTaskCheckError",
  { message: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {}

/** What the reactor needs to know about a run's thread, read from the v2 projection. */
export interface RunObservation {
  /** The thread is missing, archived or retired; only the user can recover it. */
  readonly unavailable: boolean;
  /**
   * A new-thread run's thread was never created: no shell, and none of its
   * sends was accepted. Its next send launches the thread again.
   */
  readonly threadMissing: boolean;
  /** The latest send produced a v2 run (matched by its message id). */
  readonly landed: boolean;
  /** A run started by one of this run's sends reached the provider. */
  readonly started: boolean;
  /**
   * A run is active or queued on the thread, or the latest send's work is still
   * continuing or awaiting a conclusive recovery decision.
   */
  readonly busy: boolean;
  /** Someone stopped the latest send's work or its thread, so the agent is not asked to continue. */
  readonly stopped?: boolean;
  /** The thread waits on the user: a pending approval, question or plan. */
  readonly blocked: boolean;
  /** The thread stopped on a usage limit. */
  readonly usageLimit: {
    readonly resetAt: number | null;
    readonly upstreamResumes: boolean;
  } | null;
  /** The error of the thread's last failed run, when it failed. */
  readonly runError: string | null;
}

/** How one command run ended. */
export interface CommandOutcome {
  readonly exitCode: number | null;
  readonly output: string;
  readonly timedOut: boolean;
  /** Why there is no exit code when the process never started or a signal stopped it. */
  readonly failure: string | null;
}

export interface CheckedRunDeps {
  readonly observe: (
    task: ScheduledTask,
    run: CheckedRun,
  ) => Effect.Effect<RunObservation, ScheduledTaskCheckError>;
  /** Launches the run's thread or posts to it, exactly as the send recorded. */
  readonly dispatch: (input: {
    readonly taskId: ScheduledTaskId;
    readonly run: CheckedRun;
    readonly send: RunSend;
  }) => Effect.Effect<void, ScheduledTaskCheckError>;
  readonly runCheck: (input: {
    readonly command: string;
    readonly cwd: string;
    readonly taskId: string;
    readonly runId: string;
    readonly date: string;
  }) => Effect.Effect<
    { readonly passed: boolean; readonly output: string },
    ScheduledTaskCheckError
  >;
  /**
   * Starts a command task's command once, in the caller's scope, and returns
   * when its process has spawned or could not start. The returned effect waits
   * for it to end; only the command's own timeout ends it early.
   */
  readonly start: (input: {
    readonly command: string;
    readonly cwd: string;
    readonly taskId: string;
    readonly runId: string;
    readonly date: string;
  }) => Effect.Effect<Effect.Effect<CommandOutcome>, ScheduledTaskCheckError, Scope.Scope>;
  /** The workspace a check runs in: the thread's worktree, else the project root. */
  readonly workspace: (input: {
    readonly projectId: ScheduledTask["projectId"];
    readonly threadId: ThreadId | null;
  }) => Effect.Effect<string, ScheduledTaskCheckError>;
  /**
   * The Prism pick for a task with a role, null without one. A null thread ID asks
   * for a model for a new thread; a post only uses the kit. It fails when a
   * role cannot be honored; a role never falls back to the task's model.
   */
  readonly role: (
    state: CheckState,
    task: ScheduledTask,
    threadId: ThreadId | null,
  ) => Effect.Effect<
    { readonly modelSelection: ModelSelection; readonly kitText: string | null } | null,
    ScheduledTaskCheckError
  >;
  /**
   * Whether the run's latest send's work is still continuing or undecided, such
   * as an admitted continuation or pending recovery; read in the caller's transaction.
   */
  readonly workOpen: (
    run: CheckedRun,
  ) => Effect.Effect<boolean, ScheduledTaskCheckError, SqlClient.SqlClient>;
  /** Where bound Spectrum reports leave this run (the D32/D40 fence), read in the caller's transaction. */
  readonly reportsFence: (
    schedulerRunId: string,
  ) => Effect.Effect<ReportFence, ScheduledTaskCheckError, SqlClient.SqlClient>;
  readonly changed: Effect.Effect<void>;
}

/** How long a scheduled fire waits after Prism could not place its role. */
const REFUSED_FIRE_RETRY_MS = 300_000;

const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
const upstreamDecision: ScheduledTaskDispatchDecision = { _tag: "upstream" };
const skipDecision: ScheduledTaskDispatchDecision = { _tag: "skip" };
const refuse = (message: string) => new ScheduledTaskDispatchRefused({ message });
const fail = (message: string) => new ScheduledTaskCheckError({ message });

const sendIdentity = (run: CheckedRun, index: number) => ({
  commandId: CommandId.make(`scheduled-task-check:${run.id}:${index}`),
  messageId: MessageId.make(`scheduled-task-check-message:${run.id}:${index}`),
});

const runContext = (task: ScheduledTask, run: CheckedRun) =>
  `Scheduled task ${task.id}, run ${run.id}. Immutable outcome check version ${run.checkVersion}.\n`;

/** First sends carry the task prompt; continuations ask the same thread to finish. */
function sendText(
  task: ScheduledTask,
  run: CheckedRun,
  send: Pick<RunSend, "kind">,
  kit: string | null,
): string {
  if (send.kind === "start")
    return task.bare === undefined
      ? `${runContext(task, run)}${kit === null ? "" : `${kit}\n\n`}${task.prompt}`
      : task.prompt;
  return `${runContext(task, run)}Continue in this conversation. Check what is already done, then finish. Do not repeat completed side effects.\n${run.error ?? "Recovering after a server restart."}\n${run.check?.output ?? ""}`;
}

const replaceRun = (state: CheckState, run: CheckedRun): CheckState => ({
  ...state,
  runs: state.runs.map((entry) => (entry.id === run.id ? run : entry)),
});

const RUN_STOPPED = "The run was stopped before its outcome check passed.";
const ORPHANED_COMMAND =
  "This command run was interrupted before its result was recorded, for example by a Chromeria restart. It may or may not have finished, and it was not run again.";

type RunDestination = {
  readonly task: Pick<ScheduledTask, "projectId" | "createdAt" | "updatedAt">;
  readonly certificateId?: string | null | undefined;
};

export const makeCheckedRuns = Effect.fnUntraced(function* (deps: CheckedRunDeps) {
  const sql = yield* SqlClient.SqlClient;
  yield* AutomationAuthority.ensureAutomationAuthoritySchema;
  const claimRun = Effect.fn("ScheduledTaskChecksEngine.claimRun")(
    function* (taskId: ScheduledTaskId, run: CheckedRun) {
      const current = yield* AutomationAuthority.currentAutomationCertificate("schedule", taskId);
      if (run.automationCertificateId === undefined) {
        if (current !== undefined)
          return yield* fail(
            "The unfinished run predates this accepted automation definition and cannot borrow its authority.",
          );
        return;
      }
      const certificate = yield* AutomationAuthority.claimAutomationCertificate(
        run.automationCertificateId,
      );
      if (certificate.binding.kind !== "schedule" || certificate.binding.resourceId !== taskId)
        return yield* fail("The run belongs to another accepted automation definition.");
    },
    Effect.mapError((error) => fail(error.message)),
  );
  // Scheduler reconstruction closes the service scope while callers can still use the old handle.
  // Count waiters as well as holders so they always serialize on the same semaphore.
  const locks = new Map<string, { semaphore: Semaphore.Semaphore; users: number }>();
  const locked = <A, E, R>(taskId: string, body: Effect.Effect<A, E, R>) =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        const lock = locks.get(taskId) ?? { semaphore: Semaphore.makeUnsafe(1), users: 0 };
        locks.set(taskId, lock);
        lock.users++;
        return lock;
      }),
      (lock) => lock.semaphore.withPermit(body),
      (lock) =>
        Effect.sync(() => {
          lock.users--;
          if (lock.users === 0) locks.delete(taskId);
        }),
    );
  // Command processes run outside their task lock; closing the engine's scope stops them.
  const commands = yield* FiberSet.make();
  /**
   * Each run a fire or Run now admitted in this process, by run id, set under the task's lock.
   * Re-admitting the same id replaces it, so an older admission's deferred send or command never
   * reaches the new run. A recovered step needs none; `launched` marks a dispatched command.
   */
  const admissions = new Map<string, { launched: boolean }>();
  const store = (previous: CheckState, next: CheckState, destination?: RunDestination) => {
    const write = writeCheckState(previous, compact(next));
    // New work and a project move exclude each other at the write. The earlier
    // snapshot check can race certificate capture or Prism's role selection.
    const recorded =
      destination === undefined
        ? write
        : sql.withTransaction(
            Effect.gen(function* () {
              const current = yield* sql`
                SELECT 1 FROM scheduled_tasks AS task
                LEFT JOIN fork_automation_bindings AS binding
                  ON binding.kind = 'schedule' AND binding.resource_id = task.task_id
                WHERE task.task_id = ${next.taskId} AND task.project_id = ${destination.task.projectId}
                  AND task.created_at = ${destination.task.createdAt}
                  AND (
                    ${destination.certificateId === undefined ? 1 : 0} = 1
                    OR (
                      task.updated_at = ${destination.task.updatedAt}
                      AND binding.certificate_id IS ${destination.certificateId ?? null}
                    )
                  )
              `;
              if (current.length === 0)
                return yield* fail(
                  "The schedule destination or authority changed before the run could start.",
                );
              return yield* write;
            }),
          );
    return recorded.pipe(Effect.tap(() => deps.changed));
  };

  /** A bound report needs the user, so the run does (D40); its check is not run until it releases. */
  const reportNeedsYou = (state: CheckState, run: CheckedRun, reason: string) => {
    const error = `Spectrum report: ${reason}`;
    return store(state, {
      ...replaceRun(state, {
        ...run,
        stage: "needs-you",
        awaitingReports: true,
        retryAt: null,
        error,
      }),
      lastError: error,
    });
  };

  const retry = (
    state: CheckState,
    run: CheckedRun,
    error: string,
    now: number,
    destination?: RunDestination,
  ) => {
    const delay = RECOVERY_DELAYS_MS[run.attempt];
    return store(
      state,
      {
        ...replaceRun(state, {
          ...run,
          error,
          stage: delay === undefined ? "needs-you" : "retry",
          attempt: run.attempt + 1,
          retryAt: delay === undefined ? null : iso(now + delay),
        }),
        failureStreak: state.failureStreak + 1,
        lastError: error,
      },
      destination,
    );
  };

  /** Sends exactly the recorded send; a failure turns into a delayed retry. */
  const deliver = (taskId: ScheduledTaskId, state: CheckState, run: CheckedRun, send: RunSend) =>
    claimRun(taskId, run).pipe(
      Effect.andThen(deps.dispatch({ taskId, run, send })),
      Effect.tapError((error) =>
        Clock.currentTimeMillis.pipe(
          Effect.flatMap((now) => retry(state, run, error.message, now)),
        ),
      ),
    );

  /**
   * Records the next send with its whole payload before anything leaves the
   * server. Prism's pick and the text are fixed here; a role that cannot be
   * honored becomes a delayed retry and records no send.
   */
  const startSend = Effect.fn("ScheduledTaskChecksEngine.startSend")(function* (
    task: ScheduledTask,
    state: CheckState,
    run: CheckedRun,
    now: number,
    threadMissing = false,
    certificateId?: string | null,
  ) {
    const destination = { task, certificateId };
    const index = run.sends.length;
    const kind = run.hasWork ? "continue" : "start";
    // A new-thread run launches until its thread exists, each time as a new send.
    const launching = task.threadId === null && (index === 0 || threadMissing);
    const picked = yield* deps
      .role(state, task, launching ? null : run.threadId)
      .pipe(Effect.result);
    if (picked._tag === "Failure") {
      const failed = yield* retry(state, run, picked.failure.message, now, destination);
      return { _tag: "refused", state: failed, error: picked.failure } as const;
    }
    const role = picked.success;
    const launch = launching
      ? {
          ...(task.bare === undefined ? {} : { bare: task.bare }),
          projectId: task.projectId,
          title: task.title,
          modelSelection: role?.modelSelection ?? task.modelSelection,
          runtimeMode: task.runtimeMode,
          interactionMode: task.interactionMode,
          workspaceStrategy: task.workspaceStrategy,
        }
      : null;
    const bareAuthority =
      task.bare === undefined || !launching
        ? undefined
        : yield* readScheduledBare(task.id).pipe(
            Effect.mapError(
              (cause) =>
                new ScheduledTaskCheckError({
                  cause,
                  message: "Could not read bare schedule authority.",
                }),
            ),
          );
    const text = sendText(
      task,
      run,
      { kind },
      kind === "start" && task.bare === undefined ? (role?.kitText ?? null) : null,
    );
    const ownsThread =
      run.threadId === ownedCheckedRunThreadId(run.id) ||
      (yield* ownsScheduledThread({ id: task.id, threadId: run.threadId }));
    const canSettle =
      ownsThread && (yield* scheduledRunCanSettle(task.bare, launching ? null : run.threadId));
    const send: RunSend = {
      index,
      ...sendIdentity(run, index),
      kind,
      createdAt: iso(now),
      payload: {
        ...(run.automationCertificateId === undefined
          ? {}
          : { automationCertificateId: run.automationCertificateId }),
        purposeSource: run.purpose ?? LEGACY_EXECUTION_PURPOSE,
        ...(bareAuthority === undefined ? {} : { bareReadGrant: bareAuthority.readGrant }),
        ...(task.bare === undefined ? {} : { bare: task.bare }),
        ...(task.linkOrigin === undefined ? {} : { linkOrigin: task.linkOrigin }),
        text: canSettle ? appendScheduledRunSettlement(text) : text,
        modelSelection: launch === null ? null : launch.modelSelection,
        launch,
        projectId: task.projectId,
      },
    };
    const next: CheckedRun = {
      ...run,
      stage: "running",
      retryAt: null,
      sends: [...run.sends, send],
    };
    const stored = yield* store(state, replaceRun(state, next), destination);
    return { _tag: "recorded", state: stored, run: next, send } as const;
  });

  /** Records a command run's result, but only for the admission this process started. */
  const finishCommand = (
    taskId: ScheduledTaskId,
    runId: string,
    admission: { launched: boolean },
    outcome: CommandOutcome,
  ) =>
    locked(
      taskId,
      Effect.gen(function* () {
        if (admissions.get(runId) !== admission) return;
        const state = yield* readCheckState(taskId);
        const run = state?.runs.find((entry) => entry.id === runId);
        if (state === null || run === undefined || run.stage !== "running") return;
        const now = yield* Clock.currentTimeMillis;
        const passed = outcome.exitCode === 0 && !outcome.timedOut;
        const error = passed
          ? null
          : outcome.timedOut
            ? "The command timed out and was stopped."
            : (outcome.failure ?? `The command exited with code ${outcome.exitCode}.`);
        yield* store(state, {
          ...replaceRun(state, {
            ...run,
            stage: passed ? "done" : "needs-you",
            error,
            commandResult: {
              exitCode: outcome.exitCode,
              timedOut: outcome.timedOut,
              endedAt: iso(now),
              output: outcome.output,
            },
          }),
          failureStreak: passed ? 0 : state.failureStreak + 1,
          lastError: error,
          ...(passed ? { lastSuccessfulRunId: run.id } : {}),
        });
      }),
    );

  /**
   * Starts a command run's process detached so it never holds upstream's poll. The ownership check
   * and spawn share the task's lock, so a deleted task or moved-on run starts nothing, and only the
   * admitted command runs. The lock is released once the process has spawned.
   */
  const launchCommand = Effect.fn("ScheduledTaskChecksEngine.launchCommand")(function* (
    task: ScheduledTask,
    run: CheckedRun,
    command: string,
    admission: { launched: boolean },
  ) {
    const runId = run.id;
    admission.launched = true;
    yield* FiberSet.run(
      commands,
      Effect.scoped(
        Effect.gen(function* () {
          const cwd = yield* deps.workspace({ projectId: task.projectId, threadId: null });
          const started = yield* locked(
            task.id,
            Effect.gen(function* () {
              if (admissions.get(runId) !== admission) return null;
              const state = yield* readCheckState(task.id);
              const owned = state?.runs.find((entry) => entry.id === runId);
              if (owned === undefined || owned.stage !== "running") return null;
              yield* claimRun(task.id, owned);
              return yield* deps.start({
                command,
                cwd,
                taskId: task.id,
                runId,
                date: run.slot.slice(0, 10),
              });
            }),
          );
          return started === null ? null : yield* started;
        }),
      ).pipe(
        Effect.orElseSucceed((error) => ({
          exitCode: null,
          output: "",
          timedOut: false,
          failure: error.message,
        })),
        Effect.flatMap((outcome) =>
          outcome === null ? Effect.void : finishCommand(task.id, runId, admission, outcome),
        ),
        Effect.catchCause((cause) =>
          Effect.logWarning("Scheduled command result was not recorded", {
            taskId: task.id,
            runId,
            cause,
          }),
        ),
        // Ends only its own admission, never a later one under the same run id.
        Effect.ensuring(
          Effect.sync(() => {
            if (admissions.get(runId) === admission) admissions.delete(runId);
          }),
        ),
      ),
    );
  });

  /**
   * Every send goes out through here, and only if the task still owns it when
   * its turn comes: a deleted task, or a run that moved on, sends nothing. A
   * bound report that needs you makes the run need you, and one still waiting
   * keeps the recorded send until it releases (D40). Callers hold the task's lock.
   */
  const deliverIfOwned = Effect.fn("ScheduledTaskChecksEngine.deliverIfOwned")(function* (
    taskId: ScheduledTaskId,
    runId: string,
    send: RunSend,
  ) {
    const state = yield* readCheckState(taskId);
    const run = state?.runs.find((entry) => entry.id === runId);
    if (
      state === null ||
      run === undefined ||
      run.stage !== "running" ||
      run.sends.at(-1)?.commandId !== send.commandId
    )
      return;
    const fence = yield* sql.withTransaction(
      Effect.gen(function* () {
        const fence = yield* deps.reportsFence(run.id);
        if (fence.kind === "needs-you") yield* reportNeedsYou(state, run, fence.reason);
        return fence;
      }),
    );
    if (fence.kind === "released") yield* deliver(taskId, state, run, send);
  });

  /** A new admission for a run, replacing any earlier one. Callers hold the task's lock. */
  const admit = (runId: string) => {
    const admission = { launched: false };
    admissions.set(runId, admission);
    return admission;
  };
  /** An admitted run's deferred send, only while that exact admission stands; it then ends. */
  const deliverAdmitted = (
    taskId: ScheduledTaskId,
    runId: string,
    send: RunSend,
    admission: { launched: boolean },
  ) =>
    locked(
      taskId,
      Effect.suspend(() =>
        admissions.get(runId) === admission ? deliverIfOwned(taskId, runId, send) : Effect.void,
      ).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (admissions.get(runId) === admission) admissions.delete(runId);
          }),
        ),
      ),
    );

  const newRun = (
    state: CheckState,
    task: ScheduledTask,
    slot: string,
    manualRequestId?: string,
  ): CheckedRun => ({
    purpose:
      task.purposeIntent === undefined
        ? LEGACY_EXECUTION_PURPOSE
        : {
            version: 1,
            scope: purposeScopeOfSavedIntent(task.purposeIntent),
            provenance: { type: "schedule", scheduledTaskId: task.id },
          },

    id:
      manualRequestId === undefined ? `${task.id}:${slot}` : `${task.id}:manual:${manualRequestId}`,
    ...(manualRequestId === undefined ? {} : { manualRequestId }),
    slot,
    checkVersion: activeCheck(state)?.version ?? null,
    threadId:
      state.kind === "agent"
        ? (task.threadId ??
          ownedCheckedRunThreadId(
            manualRequestId === undefined
              ? `${task.id}:${slot}`
              : `${task.id}:manual:${manualRequestId}`,
          ))
        : null,
    checkCwd: null,
    stage: "running",
    attempt: 0,
    retryAt: null,
    hasWork: false,
    sends: [],
    error: null,
    check: null,
  });

  const decide = (input: {
    readonly task: ScheduledTask;
    readonly trigger: "scheduled" | "manual" | "webhook";
    readonly startedAt: DateTime.DateTime;
    readonly manualRequestId?: string;
  }): Effect.Effect<
    ScheduledTaskDispatchDecision,
    ScheduledTaskDispatchRefused,
    SqlClient.SqlClient
  > =>
    input.trigger === "webhook"
      ? Effect.succeed(upstreamDecision)
      : locked(
          input.task.id,
          Effect.gen(function* () {
            const { task, trigger } = input;
            const sql = yield* SqlClient.SqlClient;
            // The dispatch runs later, after upstream marks the task running.
            const fork = (
              dispatch: Effect.Effect<void, { readonly message: string }, SqlClient.SqlClient>,
              run?: CheckedRun,
            ): ScheduledTaskDispatchDecision => ({
              ...(input.manualRequestId === undefined || run === undefined
                ? {}
                : {
                    manualReceipt: { runId: run.id, requestId: input.manualRequestId },
                  }),
              _tag: "fork",
              dispatch: dispatch.pipe(
                Effect.provideService(SqlClient.SqlClient, sql),
                Effect.mapError(
                  (error) => new ScheduledTaskDispatchFailed({ message: error.message }),
                ),
              ),
            });
            const state = yield* readCheckState(task.id);
            if (state === null) return upstreamDecision;
            // Nothing judges a role task without a check, so it runs as a plain task in its role.
            if (state.kind === "agent" && activeCheck(state) === undefined) {
              const role = yield* deps
                .role(state, task, task.threadId)
                .pipe(
                  Effect.tapError((error) =>
                    trigger === "scheduled"
                      ? postponeRefusedFire(
                          task,
                          error.message,
                          iso(DateTime.toEpochMillis(input.startedAt) + REFUSED_FIRE_RETRY_MS),
                        ).pipe(Effect.andThen(deps.changed))
                      : Effect.void,
                  ),
                );
              return { _tag: "upstream" as const, role: role ?? undefined };
            }
            // A retry observes its original admitted job. It never resumes a
            // different needs-you run or starts another command/provider action.
            if (input.manualRequestId !== undefined) {
              const original = state.runs.find(
                (run) => run.manualRequestId === input.manualRequestId,
              );
              if (original !== undefined) return fork(Effect.void, original);
            }
            // An edit committed since upstream read this task: act on the stored definition
            // instead. A scheduled fire is not consumed, so the next poll fires it fresh.
            if (!(yield* isCurrentTask(task))) {
              if (trigger === "scheduled") return skipDecision;
              return yield* refuse("The task changed while it was starting; try again.");
            }
            const now = DateTime.toEpochMillis(input.startedAt);
            const current = unfinishedRun(state);
            if (current !== undefined) {
              if (trigger === "scheduled") {
                yield* consumeSlot(task, input.startedAt);
                yield* deps.changed;
                return skipDecision;
              }
              if (state.kind === "command") return yield* refuse("This command is still running.");
              if (current.stage !== "needs-you")
                return yield* refuse("This task already has unfinished work.");
              // A bound report that needs you is resolved first; nothing is sent over it.
              const fence = yield* deps.reportsFence(current.id);
              if (fence.kind === "needs-you")
                return yield* refuse(`The Spectrum report still needs you: ${fence.reason}`);
              // Its next check waits on its reports: resuming reads them again and
              // never messages the agent.
              if (current.awaitingReports === true) {
                yield* store(
                  state,
                  replaceRun(state, { ...current, stage: "running", error: null }),
                );
                return skipDecision;
              }
              const observation = yield* deps.observe(task, current);
              if (observation.unavailable)
                return yield* refuse(
                  "Recover the retired or missing thread explicitly before resuming its pinned run.",
                );
              // Resuming must not queue a second turn behind work or a pending question.
              if (observation.busy || observation.blocked || observation.usageLimit !== null)
                return yield* refuse(
                  "The run's thread is busy or waiting on you; finish that before resuming.",
                );
              const resumed = yield* startSend(
                task,
                state,
                { ...current, attempt: 0, hasWork: current.hasWork || observation.started },
                now,
                observation.threadMissing,
              );
              return resumed._tag === "refused"
                ? fork(Effect.fail(resumed.error), current)
                : fork(
                    deliverAdmitted(task.id, resumed.run.id, resumed.send, admit(resumed.run.id)),
                    resumed.run,
                  );
            }
            // A scheduled fork trigger is identified by its slot, so a replayed fire is the same run.
            const slot = forkScheduledSlot(task, trigger, input.startedAt) ?? iso(now);
            if (
              input.manualRequestId === undefined &&
              state.runs.some((run) => run.id === `${task.id}:${slot}`)
            ) {
              if (trigger !== "scheduled")
                return yield* refuse(
                  "A run of this task already started at this instant; try again.",
                );
              yield* consumeSlot(task, input.startedAt);
              yield* deps.changed;
              return skipDecision;
            }
            const certificate = yield* AutomationAuthority.currentAutomationCertificate(
              "schedule",
              task.id,
            ).pipe(Effect.mapError((error) => fail(error.message)));
            if (certificate !== undefined)
              yield* AutomationAuthority.claimAutomationCertificate(certificate.id).pipe(
                Effect.mapError((error) => fail(error.message)),
              );
            const run: CheckedRun = {
              ...newRun(state, task, slot, input.manualRequestId),
              ...(certificate === undefined ? {} : { automationCertificateId: certificate.id }),
            };
            const withRun: CheckState = { ...state, runs: [...state.runs, run] };
            if (state.kind === "command") {
              // Stored as running before anything is spawned: a restart never runs it twice.
              yield* store(state, withRun, {
                task,
                certificateId: certificate?.id ?? null,
              });
              return fork(launchCommand(task, run, state.command!, admit(run.id)), run);
            }
            const started = yield* startSend(
              task,
              withRun,
              run,
              now,
              false,
              certificate?.id ?? null,
            );
            return started._tag === "refused"
              ? fork(Effect.fail(started.error), run)
              : fork(
                  deliverAdmitted(task.id, started.run.id, started.send, admit(started.run.id)),
                  started.run,
                );
          }),
        ).pipe(
          Effect.catchTags({
            SchemaError: () => Effect.fail(refuse("The task's fork state is unreadable.")),
            SqlError: () => Effect.fail(refuse("Could not read the task's fork state.")),
            CheckStateConflict: () =>
              Effect.fail(refuse("The task changed while it was starting; try again.")),
            ScheduledTaskCheckError: (error) => Effect.fail(refuse(error.message)),
          }),
        );

  const check = Effect.fn("ScheduledTaskChecksEngine.check")(function* (
    task: ScheduledTask,
    state: CheckState,
    run: CheckedRun,
    now: number,
  ) {
    const version = state.checks.find((entry) => entry.version === run.checkVersion)!;
    const cwd =
      run.checkCwd ??
      (yield* deps.workspace({ projectId: task.projectId, threadId: run.threadId }));
    yield* claimRun(task.id, run);
    const verdict = yield* deps
      .runCheck({
        command: version.command,
        cwd,
        taskId: task.id,
        runId: run.id,
        date: run.slot.slice(0, 10),
      })
      .pipe(Effect.orElseSucceed((error) => ({ passed: false, output: error.message })));
    const result: CheckResult = {
      version: version.version,
      passed: verdict.passed,
      output: truncateOutput(verdict.output),
      checkedAt: iso(now),
    };
    return { result, cwd };
  });

  /** One reconciliation step for a task's unfinished run, serialized per task. */
  const drive = (task: ScheduledTask) =>
    locked(
      task.id,
      Effect.gen(function* () {
        let state = yield* readCheckState(task.id);
        if (state === null) return;
        let run = unfinishedRun(state);
        if (run === undefined) return;
        if (state.kind === "command") {
          // A command run started by an earlier process, or whose result was lost, may have run.
          if (admissions.get(run.id)?.launched === true) return;
          yield* store(state, {
            ...replaceRun(state, { ...run, stage: "needs-you", error: ORPHANED_COMMAND }),
            failureStreak: state.failureStreak + 1,
            lastError: ORPHANED_COMMAND,
          });
          return;
        }
        if (run.stage === "needs-you") return;
        const now = yield* Clock.currentTimeMillis;
        const observation = yield* deps.observe(task, run);
        const stopped = observation.stopped === true;
        if (observation.unavailable && !stopped) {
          yield* store(state, {
            ...replaceRun(state, {
              ...run,
              stage: "needs-you",
              retryAt: null,
              error: "Thread is retired or unavailable; explicit recovery is required.",
            }),
            failureStreak: state.failureStreak + 1,
            lastError: "Thread is retired or unavailable; explicit recovery is required.",
          });
          return;
        }
        // A bound report that needs you makes the run need you before any check,
        // retry, resend or redelivery, whether or not a check passed before (D40).
        const fenceState = state;
        const fenceRun = run;
        const fence = yield* sql.withTransaction(
          Effect.gen(function* () {
            const fence = yield* deps.reportsFence(fenceRun.id);
            if (fence.kind === "needs-you")
              yield* reportNeedsYou(fenceState, fenceRun, fence.reason);
            return fence;
          }),
        );
        if (fence.kind === "needs-you") return;
        const last = run.sends.at(-1);
        // A send recorded before a crash, a failed dispatch or a waiting report is resent
        // with its own identity, once its reports release.
        if (run.stage === "running" && last !== undefined && !observation.landed) {
          yield* deliverIfOwned(task.id, run.id, last).pipe(Effect.ignore);
          return;
        }
        if (observation.started && !run.hasWork) {
          run = { ...run, hasWork: true };
          state = yield* store(state, replaceRun(state, run));
        }
        if (observation.blocked && !stopped) return;
        if (observation.usageLimit !== null && !stopped) {
          const resetAt =
            observation.usageLimit.resetAt === null ? null : iso(observation.usageLimit.resetAt);
          if (run.stage !== "usage-limit" || run.retryAt !== resetAt) {
            run = {
              ...run,
              stage: "usage-limit",
              retryAt: resetAt,
              error: observation.runError ?? "Usage limit reached",
            };
            state = yield* store(state, replaceRun(state, run));
          }
          // Upstream's recovery resumes the thread at reset; never resume it twice.
          if (
            observation.usageLimit.upstreamResumes ||
            observation.busy ||
            observation.usageLimit.resetAt === null ||
            observation.usageLimit.resetAt > now
          )
            return;
        } else if (observation.busy) {
          return;
        } else if (stopped || run.stage === "running" || run.stage === "usage-limit") {
          // A passed check waits for bound reports before it is run again.
          if (run.awaitingReports === true && fence.kind !== "released" && !stopped) return;
          const { result, cwd } = yield* check(task, state, run, now);
          if (result.passed || stopped) {
            const checked = state;
            const settledRun = run;
            // Settle only in one transaction that re-evaluates the run's own work,
            // which may have resumed during the check, and every bound report.
            yield* sql.withTransaction(
              Effect.gen(function* () {
                if (yield* deps.workOpen(settledRun)) return;
                const fence = yield* deps.reportsFence(settledRun.id);
                const checkedRun = { ...settledRun, checkCwd: cwd, check: result, retryAt: null };
                if (fence.kind === "needs-you")
                  return yield* reportNeedsYou(checked, checkedRun, fence.reason);
                // Stop holds a report that still waits, so a stopped run does not wait for it.
                const released = stopped || fence.kind === "released";
                yield* store(checked, {
                  ...replaceRun(checked, {
                    ...checkedRun,
                    stage: released ? "done" : settledRun.stage,
                    awaitingReports: !released,
                    error: released && !result.passed ? RUN_STOPPED : settledRun.error,
                  }),
                  ...(released && result.passed ? { failureStreak: 0, lastError: null } : {}),
                });
              }),
            );
            return;
          }
          const failedState = state;
          const failedRun = { ...run, checkCwd: cwd, check: result };
          // A report that came to need you during the check is what follows, never a retry.
          yield* sql.withTransaction(
            Effect.gen(function* () {
              const fence = yield* deps.reportsFence(failedRun.id);
              if (fence.kind === "needs-you")
                return yield* reportNeedsYou(failedState, failedRun, fence.reason);
              yield* retry(
                failedState,
                failedRun,
                observation.runError ?? `Outcome check failed:\n${result.output}`,
                now,
              );
            }),
          );
          return;
        }
        if (run.stage === "retry" && run.retryAt !== null && Date.parse(run.retryAt) > now) return;
        const started = yield* startSend(task, state, run, now, observation.threadMissing);
        if (started._tag === "recorded")
          yield* deliverIfOwned(task.id, started.run.id, started.send).pipe(Effect.ignore);
      }),
    );

  const judgedGuard = (state: CheckState | null, actorThreadId: ThreadId | null) => {
    const run = state === null ? undefined : unfinishedRun(state);
    return actorThreadId !== null && run?.threadId === actorThreadId
      ? Effect.fail(fail("A judged thread cannot change its own scheduled task or outcome check."))
      : Effect.void;
  };

  /**
   * Agent-tool writes: refuses webhook tasks, kind changes and a judged
   * thread's own task. Callers hold the task's lock (see `withTaskLock`).
   */
  const commitSaveUnlocked = Effect.fn("ScheduledTaskChecksEngine.commitSaveUnlocked")(function* (
    input: {
      readonly taskId: ScheduledTaskId;
      readonly projectId: ScheduledTask["projectId"];
      readonly threadId: ThreadId | null;
      readonly schedule: { readonly type: ScheduledTaskSchedule["type"] };
      readonly fields: ScheduledTaskOutcomeCheckUpdate;
      readonly actor: string;
      readonly actorThreadId: ThreadId | null;
    },
    expectedState: CheckState | null,
    creationChecked: boolean,
  ) {
    const { fields } = input;
    const state = yield* readCheckState(input.taskId);
    if (requestDigest(state) !== requestDigest(expectedState))
      return yield* fail("The check definition changed during live authorization.");
    yield* judgedGuard(state, input.actorThreadId);
    const checkFields =
      fields.checkCommand !== undefined ||
      fields.checkReason !== undefined ||
      fields.revertCheckVersion !== undefined ||
      fields.role !== undefined ||
      fields.lane !== undefined;
    const commandField = fields.command !== undefined;
    if (input.schedule.type === "webhook" && (checkFields || commandField || state !== null))
      return yield* fail(
        "Webhook tasks cannot have an outcome check, a Prism role or a shell command.",
      );
    if (checkFields && commandField)
      return yield* fail("A command task runs a shell command and has no outcome check or role.");
    // A post keeps its thread's model, so restricted roles must launch their own thread.
    if (fields.role === "writer" && state?.role !== "writer" && input.threadId !== null)
      return yield* fail(
        "A writer task must launch on a writing Color. Set bindToCurrentThread to false.",
      );
    // Binding a task already on the lane is refused by `upsert`, which knows its current thread.
    if (fields.lane === "ui" && state?.lane !== "ui" && input.threadId !== null)
      return yield* fail(
        "A ui lane task must launch its own thread on the ui lane's Colors. Set bindToCurrentThread to false.",
      );
    if (!checkFields && !commandField) return state;
    const now = yield* Clock.currentTimeMillis;
    if (state === null) {
      if (commandField) {
        const stored = yield* writeCheckState(null, {
          version: 1,
          taskId: input.taskId,
          revision: 0,
          kind: "command",
          command: fields.command!,
          role: null,
          lane: null,
          checks: [],
          runs: [],
          failureStreak: 0,
          lastError: null,
          lastSuccessfulRunId: null,
        });
        yield* deps.changed;
        return stored;
      }
      if (fields.revertCheckVersion !== undefined)
        return yield* fail("This task has no outcome check to revert.");
      const { checkCommand, checkReason } = fields;
      if ((checkCommand === undefined) !== (checkReason === undefined))
        return yield* fail("An outcome check needs both checkCommand and checkReason.");
      const unchecked = checkCommand === undefined || checkReason === undefined;
      if (!unchecked && !creationChecked)
        return yield* fail("The creation-time check has no matching live admission.");
      const stored = yield* writeCheckState(null, {
        version: 1,
        taskId: input.taskId,
        revision: 0,
        kind: "agent",
        command: null,
        role: fields.role ?? (unchecked || fields.lane === "ui" ? "worker" : null),
        lane: fields.lane ?? null,
        checks: unchecked
          ? []
          : [
              {
                version: 1,
                command: checkCommand,
                actor: input.actor,
                reason: checkReason,
                createdAt: iso(now),
                revertedFrom: null,
              },
            ],
        runs: [],
        failureStreak: 0,
        lastError: null,
        lastSuccessfulRunId: null,
      });
      yield* deps.changed;
      return stored;
    }
    if (state.kind === "command") {
      if (checkFields)
        return yield* fail("Command tasks have no outcome check. Change the command instead.");
      return yield* store(state, { ...state, command: fields.command! });
    }
    if (commandField) return yield* fail("A task's kind cannot change. Create a new task instead.");
    if (
      fields.checkReason !== undefined &&
      fields.checkCommand === undefined &&
      fields.revertCheckVersion === undefined
    )
      return yield* fail("checkReason requires a check edit or revert.");
    let checks = state.checks;
    if (fields.checkCommand !== undefined || fields.revertCheckVersion !== undefined) {
      if (fields.checkReason === undefined)
        return yield* fail("Check edits and reverts require checkReason.");
      if (fields.checkCommand !== undefined && fields.revertCheckVersion !== undefined)
        return yield* fail("Choose a new check or a revert, not both.");
      const command =
        fields.checkCommand ??
        state.checks.find((entry) => entry.version === fields.revertCheckVersion)?.command;
      if (command === undefined) return yield* fail("Check version not found.");
      checks = [
        ...checks,
        {
          version: (activeCheck(state)?.version ?? 0) + 1,
          command,
          actor: input.actor,
          reason: fields.checkReason,
          createdAt: iso(now),
          revertedFrom: fields.revertCheckVersion ?? null,
        },
      ];
    }
    return yield* store(state, {
      ...state,
      checks,
      role: fields.role ?? state.role ?? (fields.lane === "ui" ? "worker" : null),
      lane: fields.lane ?? state.lane,
    });
  });

  const prepareSave = Effect.fn("ScheduledTaskChecksEngine.prepareSave")(function* (
    input: Parameters<typeof commitSaveUnlocked>[0],
  ) {
    const state = yield* readCheckState(input.taskId);
    yield* judgedGuard(state, input.actorThreadId);
    let creationChecked = false;
    const fields = input.fields;
    if (
      (state === null || (state.kind === "agent" && activeCheck(state) === undefined)) &&
      fields.command === undefined &&
      input.schedule.type !== "webhook" &&
      fields.revertCheckVersion === undefined &&
      fields.checkCommand !== undefined &&
      fields.checkReason !== undefined
    ) {
      const cwd = yield* deps.workspace({ projectId: input.projectId, threadId: input.threadId });
      const tested = yield* deps.runCheck({
        command: fields.checkCommand,
        cwd,
        taskId: input.taskId,
        runId: `${input.taskId}:creation`,
        date: iso(yield* Clock.currentTimeMillis).slice(0, 10),
      });
      if (tested.passed) return yield* fail("Outcome check already passes. Task creation refused.");
      creationChecked = true;
    }
    return commitSaveUnlocked(input, state, creationChecked);
  });
  const saveUnlocked = (input: Parameters<typeof commitSaveUnlocked>[0]) =>
    prepareSave(input).pipe(Effect.flatten);

  const save = (input: Parameters<typeof saveUnlocked>[0]) =>
    locked(input.taskId, saveUnlocked(input));

  /**
   * Deletes a task under its lock, in one transaction: the judged-thread guard,
   * upstream's delete and the fork state, so no fire, step or admitted send
   * lands in between. A judged thread cannot delete its own task.
   */
  const removeTask = <A, E, R>(
    taskId: ScheduledTaskId,
    actorThreadId: ThreadId | null,
    deleteUpstream: Effect.Effect<A, E, R>,
  ) =>
    locked(
      taskId,
      MutationReceipts.accept(
        taskId,
        sql
          .withTransaction(
            Effect.gen(function* () {
              const state = yield* readCheckState(taskId);
              yield* judgedGuard(state, actorThreadId);
              const deleted = yield* deleteUpstream;
              yield* deleteCheckState(taskId);
              yield* deps.changed;
              return { deleted, runs: state?.runs ?? [] };
            }),
          )
          .pipe(
            // Once committed, its runs' admissions end: no admitted send, command or result follows.
            Effect.map(({ deleted, runs }) => {
              for (const run of runs) admissions.delete(run.id);
              return deleted;
            }),
          ),
        deleteUpstream,
      ).pipe(Effect.provideService(SqlClient.SqlClient, sql)),
    );

  /** Completes when every command this engine started has recorded its result. */
  const drainCommands = FiberSet.awaitEmpty(commands);

  /** Serializes a write with this task's fires and steps; never nest it inside `save`. */
  const withTaskLock = locked;

  return {
    decide,
    drive,
    save,
    saveUnlocked,
    prepareSave,
    withTaskLock,
    removeTask,
    drainCommands,
  };
});

export type CheckedRuns = Effect.Success<ReturnType<typeof makeCheckedRuns>>;
