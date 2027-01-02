import { runRanAfter } from "@t3tools/shared/orchestrationV2ThreadError";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import { CommandId, MessageId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  idleCompactionOf,
  isCompactionCommandMessage,
  isOrchestrationV2WorkActive,
  isNativeMaintenanceCommand,
  type OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type {
  ProjectionRecordField,
  ProjectionRecordFilter,
  ProjectionRecords,
  ProjectionRuntimeRecoveryState,
} from "./ProjectionStore.ts";
import { RESTART_CUT_REASONS, type RestartCutReason } from "@t3tools/shared/restartCut";

import * as ServerSettings from "../serverSettings.ts";
import { originalTaskId } from "./captain.ts";
import { isPromptCacheWarm } from "./IdleCompaction.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import {
  type BackgroundWorkLossCause,
  awaitingProviderThreadId,
  cancelledRosterTaskWork,
  cancelledTurnItemWork,
  continuationFailedBeforePrompt,
  isAwaitedWork,
  isRestartContinuationSource,
  isRestartNoteSource,
  neverStarted,
  restartCancelledBackgroundWorkNote,
  restartContinuationBlockReason,
  restartContinuationNote,
} from "./RestartBackgroundNote.ts";

const CONTINUE_PROMPT =
  "Continue where you left off. Your last turn was cut short, so a command or other action it started may have finished or may still be running. Before you repeat one that changes state, confirm it did not take effect and is not still running; if you cannot tell, say so instead of repeating it.";

const MAX_CONTINUATION_CHAIN = 3;
const CONTINUATION_LOOP_WINDOW_MS = 5 * 60 * 1_000;

export function restartContinuationBlocked(
  ...args: Parameters<typeof restartContinuationBlockReason>
) {
  return restartContinuationBlockReason(...args) !== undefined;
}

/** A Stop from the user, or from the parent that delegated the task, that a restart cut short. */
export const restartStopRequested = Effect.fn("RestartContinuation.restartStopRequested")(
  function* <E>(
    getThreadRecords: <K extends ProjectionRecordField>(
      threadId: ThreadId,
      fields: ReadonlyArray<K>,
      filter: ProjectionRecordFilter,
    ) => Effect.Effect<ProjectionRecords<K>, E>,
    thread: Pick<
      ProjectionRuntimeRecoveryState["thread"],
      "id" | "lineage" | "forkedFrom" | "takenOver"
    >,
    source: Pick<OrchestrationV2Run, "id" | "delegatedTaskId" | "requestedAt">,
  ) {
    const { turnItems } = yield* getThreadRecords(thread.id, ["turnItems"], {
      turnItemRunIds: [source.id],
      turnItemTypes: ["run_interrupt_request"],
      turnItemStatuses: ["completed"],
    });
    if (turnItems.some((item) => item.runId === source.id && item.type === "run_interrupt_request"))
      return true;
    const { lineage } = thread;
    const taskId = source.delegatedTaskId ?? originalTaskId(thread);
    if (
      lineage.relationshipToParent !== "subagent" ||
      lineage.parentThreadId === null ||
      taskId === undefined
    )
      return false;
    const task = (yield* getThreadRecords(lineage.parentThreadId, ["subagents"], {
      subagentIds: [taskId],
    })).subagents.find((candidate) => candidate.id === taskId);
    // A settled task no longer owns later work in its thread.
    if (
      task === undefined ||
      task.runId === null ||
      task.result !== null ||
      !isOrchestrationV2WorkActive(task.status)
    )
      return false;
    const { turnItems: parentStops } = yield* getThreadRecords(
      lineage.parentThreadId,
      ["turnItems"],
      {
        turnItemTypes: ["run_interrupt_request"],
        turnItemStatuses: ["completed"],
        turnItemRunIds: [task.runId],
      },
    );
    // Work can start under a run that was stopped before, or a captain can take it over then.
    const sinceMs = Math.max(
      DateTime.toEpochMillis(source.requestedAt),
      thread.takenOver == null ? 0 : Date.parse(thread.takenOver.at),
    );
    return parentStops.some(
      (item) => DateTime.toEpochMillis(item.startedAt ?? item.updatedAt) >= sinceMs,
    );
  },
);

/** App-owned delegations continue in their own threads and report back. */
function hasOpenAwaitedWork(
  projection: Pick<ProjectionRuntimeRecoveryState, "runs" | "turnItems">,
  providerThread: ProjectionRuntimeRecoveryState["providerThreads"][number],
): boolean {
  const openItem = projection.turnItems.some((item) => {
    if (item.status !== "pending" && item.status !== "running" && item.status !== "waiting")
      return false;
    if (
      item.type === "subagent" &&
      item.origin === "app_owned" &&
      (item.childThreadId !== null || item.remoteChild !== undefined)
    )
      return false;
    const work = cancelledTurnItemWork(item);
    return (
      work !== undefined &&
      isAwaitedWork(work) &&
      awaitingProviderThreadId(item, projection.runs) === providerThread.id
    );
  });
  return (
    openItem ||
    (providerThread.ownerNodeId === null &&
      (providerThread.pendingBackgroundTasks ?? []).some(
        (task) =>
          !(task.kind === "command" && task.awaitingWake) &&
          isAwaitedWork(cancelledRosterTaskWork(task)),
      ))
  );
}

type RestartProjection = Pick<
  ProjectionRuntimeRecoveryState,
  | "thread"
  | "runs"
  | "providerThreads"
  | "providerSessions"
  | "providerTurns"
  | "runtimeRequests"
  | "turnItems"
>;

function latestRestartSource(projection: RestartProjection) {
  // Queued runs never started; recovery holds them behind the cut run.
  return projection.runs.reduce<OrchestrationV2Run | undefined>(
    (latest, candidate) =>
      candidate.status !== "queued" &&
      !neverStarted(candidate) &&
      (!latest || runRanAfter(candidate, latest))
        ? candidate
        : latest,
    undefined,
  );
}

function restartContinuationReason(
  projection: RestartProjection,
  run: OrchestrationV2Run,
  now: DateTime.Utc,
): RestartCutReason | undefined {
  if (projection.thread.archivedAt !== null || projection.thread.deletedAt !== null)
    return RESTART_CUT_REASONS.THREAD_INACTIVE;
  const preparedContinuation =
    run.status === "starting" && run.restartContinuationOfRunId !== undefined;
  const settled = run.status === "completed" || run.status === "waiting";
  if (run.status !== "running" && !preparedContinuation && !settled)
    return RESTART_CUT_REASONS.NOT_STARTED;
  if (restartContinuationBlocked(projection, run, now, settled))
    return RESTART_CUT_REASONS.NO_CONTINUATION;
  const liveTurnRequired = !preparedContinuation && !settled;
  if (projection.thread.providerInstanceId !== run.providerInstanceId)
    return RESTART_CUT_REASONS.PROVIDER_CHANGED;
  const providerThread = projection.providerThreads.find(
    (thread) => thread.id === run.providerThreadId,
  );
  if (
    !providerThread ||
    providerThread.appThreadId !== projection.thread.id ||
    providerThread.ownerNodeId !== null ||
    providerThread.providerInstanceId !== run.providerInstanceId ||
    providerThread.nativeThreadRef?.nativeId == null ||
    providerThread.nativeThreadRef.strength !== "strong" ||
    providerThread.nativeThreadRef.driver !== providerThread.driver ||
    providerThread.status === "closed" ||
    providerThread.status === "archived"
  )
    return RESTART_CUT_REASONS.NOT_RESUMABLE;
  const session = projection.providerSessions.find(
    (candidate) => candidate.id === providerThread.providerSessionId,
  );
  // Recovery stops shared sessions while visiting other bound threads. The
  // run's own live turn establishes liveness; a prior runtime error still rules it out.
  if (
    session === undefined ||
    session.providerInstanceId !== run.providerInstanceId ||
    session.driver !== providerThread.driver
  )
    return RESTART_CUT_REASONS.NOT_RESUMABLE;
  if (liveTurnRequired && session.status === "error") return RESTART_CUT_REASONS.SESSION_FAILED;
  // Settled turns have no live attempt to distinguish this cut from an older crash.
  if (settled) {
    if (session.status === "stopped" || session.status === "error")
      return RESTART_CUT_REASONS.NOT_RESUMABLE;
    return hasOpenAwaitedWork(projection, providerThread)
      ? undefined
      : RESTART_CUT_REASONS.BACKGROUND_ONLY;
  }
  if (
    liveTurnRequired &&
    !projection.providerTurns.some(
      (turn) =>
        turn.providerThreadId === providerThread.id &&
        turn.runAttemptId === run.activeAttemptId &&
        turn.status === "running",
    )
  )
    return RESTART_CUT_REASONS.NO_LIVE_TURN;
}

export function restartContinuationRun(
  projection: RestartProjection,
  now: DateTime.Utc,
): OrchestrationV2Run | undefined {
  const run = latestRestartSource(projection);
  return run !== undefined && restartContinuationReason(projection, run, now) === undefined
    ? run
    : undefined;
}

type RestartCutDecision =
  | { readonly run: OrchestrationV2Run; readonly cut: { readonly continuation: "scheduled" } }
  | {
      readonly run: OrchestrationV2Run;
      readonly cut: { readonly continuation: "declined"; readonly reason: RestartCutReason };
    };

/** Decide only a run this reconciliation actually cancels; checkpoint replay is not a cut. */
export function restartCutDecision(
  projection: RestartProjection,
  cancelled: ReadonlySet<RunId>,
  enabled: boolean | undefined,
  now: DateTime.Utc,
): RestartCutDecision | undefined {
  const run = latestRestartSource(projection);
  if (run === undefined || !cancelled.has(run.id)) return;
  const reason =
    projection.thread.archivedAt !== null || projection.thread.deletedAt !== null
      ? RESTART_CUT_REASONS.THREAD_INACTIVE
      : run.status !== "running" &&
          run.status !== "waiting" &&
          !(run.status === "starting" && run.restartContinuationOfRunId !== undefined)
        ? RESTART_CUT_REASONS.NOT_STARTED
        : enabled === undefined
          ? RESTART_CUT_REASONS.SETTINGS_UNAVAILABLE
          : !enabled
            ? RESTART_CUT_REASONS.CONTINUATION_OFF
            : restartContinuationReason(projection, run, now);
  return reason === undefined
    ? { run, cut: { continuation: "scheduled" } }
    : { run, cut: { continuation: "declined", reason } };
}

export const continueRestartedRun = Effect.fn("RestartContinuation.continueRestartedRun")(
  function* (input: {
    readonly threadId: ThreadId;
    readonly sourceRunId: RunId;
    readonly processLossCount?: number;
    readonly unheldQueuedRunIds?: ReadonlyArray<RunId>;
    readonly cause?: BackgroundWorkLossCause;
  }) {
    const ids = { threadId: input.threadId, sourceRunId: input.sourceRunId };
    const skip = (reason: string) =>
      Effect.logInfo("orchestration-v2.restart-continuation.skipped", { ...ids, reason });
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const messageId = MessageId.make(`message:restart-continuation:${input.sourceRunId}`);
    const projection = yield* threads.getThreadRecords(
      input.threadId,
      ["messages", "runs", "providerTurns", "attempts", "runtimeRequests", "turnItems"],
      { messageIds: [messageId], turnItemTypes: ["secret_request"] },
    );
    if (projection.messages.some((message) => message.id === messageId))
      return yield* skip("already-dispatched");
    const source = projection.runs.find((run) => run.id === input.sourceRunId);
    if (!source) return yield* skip("source-not-found");
    // A native note continuation may wake a settled run that lost awaited work.
    if (source.restartCut?.continuation === "declined") return yield* skip("declined");
    const decline = (reason: RestartCutReason) =>
      threads.recordRestartCutDecline(input.threadId, input.sourceRunId, reason);
    if (!(
      isRestartContinuationSource(source, projection.providerTurns) ||
      continuationFailedBeforePrompt(source, projection.providerTurns)
    )) {
      if (source.status === "cancelled") yield* decline(RESTART_CUT_REASONS.BACKGROUND_ONLY);
      return yield* skip("source-ineligible");
    }
    // Settings failures use the worker's existing retry/failure path, never a successful no-op.
    const settings = yield* ServerSettings.ServerSettingsService;
    const enabled = yield* settings.getSettings;
    if (
      !resolveProjectSettings(enabled, projection.thread.projectId).settings
        .continueThreadsAfterServerUpdate
    ) {
      yield* decline(RESTART_CUT_REASONS.CONTINUATION_OFF);
      return yield* skip("disabled");
    }
    const settled = isRestartNoteSource(source, projection.providerTurns);
    const blockReason = restartContinuationBlockReason(
      projection,
      source,
      yield* DateTime.now,
      settled,
    );
    if (blockReason) {
      yield* decline(RESTART_CUT_REASONS.NO_CONTINUATION);
      return yield* skip(blockReason);
    }
    // Bound consecutive crash recovery without creating another retry owner.
    let chainLength = 0;
    const loopWindowStart =
      DateTime.toEpochMillis(source.completedAt ?? source.requestedAt) -
      CONTINUATION_LOOP_WINDOW_MS;
    for (
      let run: OrchestrationV2Run | undefined = source;
      run?.restartContinuationOfRunId !== undefined && chainLength < MAX_CONTINUATION_CHAIN;
      run = projection.runs.find((candidate) => candidate.id === run?.restartContinuationOfRunId)
    ) {
      if (DateTime.toEpochMillis(run.requestedAt) < loopWindowStart) break;
      chainLength += 1;
    }
    if (
      input.processLossCount === undefined
        ? chainLength >= MAX_CONTINUATION_CHAIN
        : input.processLossCount > MAX_CONTINUATION_CHAIN
    ) {
      yield* decline(RESTART_CUT_REASONS.INVALID_CHAIN);
      return yield* Effect.logWarning("orchestration-v2.restart-continuation.skipped", {
        ...ids,
        reason: "restart-limit",
      });
    }
    // Archive, provider changes and newer work are decided again at dispatch,
    // in the same transaction that records their refusal.
    if (yield* restartStopRequested(threads.getThreadRecords, projection.thread, source)) {
      yield* decline(RESTART_CUT_REASONS.STOP_REQUESTED);
      return yield* skip("stop-requested");
    }
    const sourceMessage = (yield* threads.getThreadRecords(input.threadId, ["messages"], {
      messageIds: [source.userMessageId],
    })).messages.find((message) => message.id === source.userMessageId);
    const compact =
      sourceMessage && isCompactionCommandMessage(sourceMessage) ? sourceMessage : undefined;
    if (sourceMessage && isNativeMaintenanceCommand(sourceMessage) && (!compact || settled)) {
      yield* decline(RESTART_CUT_REASONS.MAINTENANCE);
      return yield* skip("maintenance-command");
    }
    // With nothing waiting, this /compact only pays off while the cache it was sent to beat is warm.
    if (
      compact &&
      idleCompactionOf(compact) === "beforeCacheExpires" &&
      !projection.runs.some(
        (run) => run.status === "queued" && input.unheldQueuedRunIds?.includes(run.id),
      ) &&
      !isPromptCacheWarm(
        projection.providerTurns,
        source.providerThreadId,
        DateTime.toEpochMillis(yield* DateTime.now),
      )
    ) {
      yield* decline(RESTART_CUT_REASONS.NO_CONTINUATION);
      return yield* skip("prompt-cache-expired");
    }
    const note = restartContinuationNote(
      source,
      projection.runs,
      projection.providerTurns,
      projection.attempts,
    );
    const noteText =
      projection.thread.bare !== undefined || note.work.length === 0
        ? undefined
        : restartCancelledBackgroundWorkNote(note.work, input.cause);
    const text =
      noteText === undefined
        ? CONTINUE_PROMPT
        : note.settled
          ? noteText
          : `${noteText}\n\n${CONTINUE_PROMPT}`;
    yield* threads
      .dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`command:restart-continuation:${input.sourceRunId}`),
        threadId: input.threadId,
        messageId,
        text: compact?.text ?? text,
        idleCompaction: compact && idleCompactionOf(compact),
        notification: compact
          ? undefined
          : {
              source: { kind: "system" },
              outcome: "updated",
              summary:
                input.cause === "provider_exit"
                  ? "The agent runtime exited and stopped background work"
                  : note.settled
                    ? "T3 Code restarted and stopped background work"
                    : "T3 Code restarted and resumed this turn",
              detail: text,
            },
        attachments: [],
        modelSelection: source.modelSelection,
        dispatchMode: { type: "start_immediately" },
        createdBy: compact?.createdBy ?? "agent",
        // A client send would release all holds. An agent's source distinguishes manual and idle compactions.
        creationSource: compact?.createdBy === "agent" ? compact.creationSource : "server",
        restartContinuationOfRunId: input.sourceRunId,
      })
      .pipe(
        Effect.flatMap(({ storedEvents, replayed }) => {
          if (replayed) return skip("command-replayed");
          // A stale command can be accepted with only a metadata update.
          const created = storedEvents.find(
            ({ event }) =>
              event.type === "run.created" &&
              event.payload.restartContinuationOfRunId === source.id,
          );
          if (!created) return skip("no-run-created");
          return Effect.logInfo("orchestration-v2.restart-continuation.dispatched", {
            ...ids,
            runId: created.event.runId,
          });
        }),
        // Disabled instances, and threads above a policy ceiling, cannot resume; still run success
        // cleanup so delegated children recover without futile retries.
        Effect.catchTags({
          ThreadManagementProviderInstanceDisabledError: () =>
            decline(RESTART_CUT_REASONS.NOT_RESUMABLE).pipe(
              Effect.andThen(skip("instance-disabled")),
            ),
          OrchestratorRuntimeModeAboveCeilingError: () =>
            decline(RESTART_CUT_REASONS.NOT_RESUMABLE).pipe(Effect.andThen(skip("above-ceiling"))),
        }),
      );
  },
  // Declined child continuations still owe parent results; existing continuation runs settle them instead.
  (effect, input) =>
    effect.pipe(
      Effect.andThen(
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService.ThreadManagementService;
          yield* threads.recoverDelegatedTask(input.threadId, { sourceRunId: input.sourceRunId });
        }),
      ),
    ),
);
