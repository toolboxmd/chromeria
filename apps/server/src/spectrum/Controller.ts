import { CommandId, MessageId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import type {
  OrchestrationV2Command,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import type { SpectrumTranscriptAppend } from "@t3tools/contracts/spectrum";
import { ThreadCommandExecutor } from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { readRetirementState } from "../childThreads/retirement.ts";
import type { ForkCommitPlan } from "../childThreads/ForkCommitPlan.ts";
import { ForkDispatchPlans } from "../fork/ForkDispatchPlans.ts";
import * as Sink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as Projections from "../orchestration-v2/ProjectionStore.ts";
import { followRunDetailed, runEndUnchanged } from "../scheduledTaskChecks/handoff.ts";
import {
  acceptReply,
  barrierComplete,
  fallBackStartedSlot,
  nextRound,
  readCouncilReply,
  whiteMayContinue,
} from "./barrier.ts";
import { ownedActiveRuns, spectrumCancellationPlan } from "./cancellationPlan.ts";
import * as Reports from "./ReportService.ts";
import * as Rounds from "./RoundService.ts";
import * as Transcript from "./TranscriptService.ts";
import { spectrumPlan } from "./spectrumPlan.ts";
import { lifecycleEvents, lifecyclePlan } from "./lifecycle.ts";
import { acceptFreeReply, isWhiteCall, markDelivered, retryWhiteCall } from "./freeMode.ts";
import { endingReport, failedRunCause, noSynthesisCause, type SpectrumEnding } from "./ending.ts";
import { questionEntryId, questionText, replyEntryId } from "./roundInput.ts";
import { formatRecoveryCallerNotice, spectrumTaskUpdate } from "./delegatedTask.ts";
import { makeInitialReport } from "./reportPolicy.ts";
import { readSpectrum } from "./store.ts";
import { memberOf, type SpectrumState } from "./state.ts";

export class SpectrumControllerError extends Schema.TaggedError<SpectrumControllerError>()(
  "SpectrumControllerError",
  { threadId: ThreadId, cause: Schema.Defect() },
) {}
export class SpectrumController extends Context.Service<
  SpectrumController,
  {
    readonly resume: (threadId: ThreadId) => Effect.Effect<SpectrumState, SpectrumControllerError>;
  }
>()("t3/spectrum/Controller/SpectrumController") {}

const isRecoveryNoticeCommand = (
  state: Pick<SpectrumState, "threadId" | "callerThreadId" | "report">,
  command: SpectrumState["outbox"][number],
): boolean =>
  command.type === "message.dispatch" &&
  command.threadId === state.callerThreadId &&
  command.commandId !== state.report?.commandId &&
  command.commandId.startsWith(`spectrum:${state.threadId}:`) &&
  command.commandId.includes(":recovery-notice:");

const orRefusal = <A, E>(step: Effect.Effect<A, E | Rounds.SpectrumRoundRefused>) =>
  step.pipe(
    Effect.catchIf(Schema.is(Rounds.SpectrumRoundRefused), (error) =>
      Effect.succeed({ refused: error.cause }),
    ),
  );

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const locks = yield* ThreadCommandExecutor;
  const sink = yield* Sink.EventSinkV2;
  const projections = yield* Projections.ProjectionStoreV2;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const rounds = yield* Rounds.SpectrumRoundService;
  const transcript = yield* Transcript.SpectrumTranscriptService;
  const reports = yield* Reports.SpectrumReportService;
  const read = (id: ThreadId) =>
    readSpectrum(id).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
      Effect.map(Option.getOrThrow),
    );
  const save = Effect.fn("SpectrumController.save")(function* (
    old: SpectrumState,
    next: SpectrumState,
    key: string,
    plans: ReadonlyArray<ForkCommitPlan> = [],
    events: ReadonlyArray<OrchestrationV2DomainEvent> = [],
  ) {
    const now = yield* DateTime.now;
    const thread = yield* projections.getThread(old.threadId);
    const lifecycle = lifecycleEvents(thread, next, key, now);
    yield* sink.commitCommand({
      commandId: CommandId.make(key),
      threadId: old.threadId,
      commandType: "spectrum.controller",
      acceptedAt: now,
      events: [...lifecycle, ...events],
      effects: [],
      forkPlans: [
        ...plans,
        ...(lifecycle.length === 0 ? [] : [lifecyclePlan(thread)]),
        spectrumPlan({
          expectedRevision: old.revision,
          expectedGeneration: old.generation,
          state: next,
        }),
      ],
    });
    return yield* read(old.threadId);
  });
  const append = Effect.fn("SpectrumController.append")(function* (
    state: SpectrumState,
    id: MessageId,
    text: string,
    role: "user" | "assistant",
    key: string,
  ) {
    const revision = state.revision + 1;
    const command: SpectrumTranscriptAppend = {
      type: "spectrum.transcript.append",
      commandId: CommandId.make(key),
      threadId: state.threadId,
      generation: state.generation,
      revision,
      messageId: id,
      role,
      text,
    };
    yield* save(
      state,
      { ...state, revision, outbox: [...state.outbox, command] },
      `${key}:enqueue`,
    );
    yield* transcript.dispatch(state.threadId, command.commandId);
    return yield* read(state.threadId);
  });
  /** Retires and settles the report in one commit, so a restart never finds a retired Spectrum without one. */
  const cancelOwned = Effect.fn("SpectrumController.cancelOwned")(function* (
    state: SpectrumState,
    key: string,
    report: { readonly text: string; readonly outcome: "failed" | "cancelled" },
    plans: ReadonlyArray<ForkCommitPlan> = [],
  ) {
    // Lineage-only Colors are not delegated task rows. Enumerate their full owned lineage explicitly.
    const owned = yield* ownedActiveRuns(state.threadId).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
    );
    const generation = state.generation + 1;
    const commands: OrchestrationV2Command[] = owned.map((run) => {
      const identity = {
        commandId: CommandId.make(`${key}:cancel:${run.run_id}`),
        threadId: ThreadId.make(run.thread_id),
        runId: RunId.make(run.run_id),
      };
      return run.status === "queued"
        ? { ...identity, type: "queued-run.cancel" }
        : { ...identity, type: "run.interrupt", holdQueue: false, reason: "Spectrum stopped" };
    });
    const next = makeInitialReport(
      {
        ...state,
        generation,
        revision: state.revision + 1,
        status: "retired",
        round: null,
        outbox: commands,
      },
      report.text,
      true,
    );
    const task = yield* spectrumTaskUpdate(
      next,
      { status: report.outcome, result: report.text },
      key,
      yield* DateTime.now,
    ).pipe(Effect.provideService(Projections.ProjectionStoreV2, projections));
    return yield* save(state, next, key, plans, task);
  });
  const ownedWorkDrained = Effect.fn("SpectrumController.ownedWorkDrained")(function* (
    id: ThreadId,
  ) {
    const pending = yield* sql`WITH RECURSIVE owned(thread_id) AS (
      SELECT thread_id FROM orchestration_v2_projection_threads WHERE json_extract(payload_json,'$.lineage.parentThreadId')=${id}
        AND json_extract(payload_json,'$.lineage.relationshipToParent')='subagent'
      UNION SELECT t.thread_id FROM orchestration_v2_projection_threads t JOIN owned p ON json_extract(t.payload_json,'$.lineage.parentThreadId')=p.thread_id
        WHERE json_extract(t.payload_json,'$.lineage.relationshipToParent')='subagent'
    ) SELECT 1 FROM orchestration_v2_effect_outbox e JOIN owned o ON e.thread_id=o.thread_id
      WHERE e.status IN('pending','running') AND json_extract(e.payload_json,'$.type') IN('provider-turn.start','provider-turn.restart','provider-turn.interrupt','provider-runtime.continue') LIMIT 1`;
    return (
      pending.length === 0 &&
      (yield* ownedActiveRuns(id).pipe(Effect.provideService(SqlClient.SqlClient, sql))).length ===
        0
    );
  });
  const reconcileRetired = Effect.fn("SpectrumController.reconcileRetired")(function* (
    state: SpectrumState,
  ) {
    const owned = yield* ownedActiveRuns(state.threadId).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
    );
    const commands: OrchestrationV2Command[] = owned.map((run) => {
      const type = run.status === "queued" ? "queued-run.cancel" : "run.interrupt";
      const existing = state.outbox.find(
        (command) => command.type === type && command.runId === run.run_id,
      );
      if (existing !== undefined && existing.type !== "spectrum.transcript.append") return existing;
      const identity = {
        commandId: CommandId.make(
          `spectrum:${state.threadId}:${state.generation}:drain:${run.run_id}:${run.status}`,
        ),
        threadId: ThreadId.make(run.thread_id),
        runId: RunId.make(run.run_id),
      };
      return run.status === "queued"
        ? { ...identity, type: "queued-run.cancel" }
        : { ...identity, type: "run.interrupt", holdQueue: false, reason: "Spectrum stopped" };
    });
    const other = state.outbox.filter(
      (command) => command.type !== "run.interrupt" && command.type !== "queued-run.cancel",
    );
    const outbox = [...commands, ...other];
    if (
      outbox.length === state.outbox.length &&
      outbox.every((command, index) => command.commandId === state.outbox[index]?.commandId)
    )
      return state;
    // Stop's snapshot may predate a Color launch commit. Keep its generation/report and persist exact cancellations before delivery.
    return yield* save(
      state,
      { ...state, revision: state.revision + 1, outbox },
      `spectrum:${state.threadId}:${state.generation}:drain:${state.revision}`,
    );
  });
  const report = Effect.fn("SpectrumController.report")(function* (
    state: SpectrumState,
    ending: SpectrumEnding,
  ) {
    const records = yield* projections.getThreadRecords(state.threadId, ["messages"]);
    const said = records.messages.filter(
      (message) => state.transcript.includes(message.id) && message.role === "assistant",
    );
    return endingReport(state, ending, said);
  });
  /** A council that cannot go on ends here, with what its completed rounds said and why. */
  const end = Effect.fn("SpectrumController.end")(function* (
    state: SpectrumState,
    key: string,
    ending: Extract<SpectrumEnding, { type: "failed" }>,
    plans: ReadonlyArray<ForkCommitPlan> = [],
  ) {
    const text = yield* report(state, ending);
    return yield* cancelOwned(state, key, { text, outcome: "failed" }, plans);
  });
  /** Ends the Spectrum when `step` refuses its round, which then never runs; null otherwise. */
  const refusedRound = Effect.fn("SpectrumController.refusedRound")(function* (
    id: ThreadId,
    step: Effect.Effect<unknown, Rounds.SpectrumRoundError | Rounds.SpectrumRoundRefused>,
  ) {
    const refused = yield* step.pipe(
      Effect.as(null),
      Effect.catchTags({ SpectrumRoundRefused: (error) => Effect.succeed(error) }),
    );
    if (refused === null) return null;
    const state = yield* read(id);
    return yield* end(state, `spectrum:${id}:${state.generation}:refused:${refused.round.step}`, {
      type: "failed",
      cause: refused.cause,
      round: refused.round,
    });
  });
  const drain = Effect.fn("SpectrumController.drain")(function* (id: ThreadId) {
    let state = yield* read(id);
    const queue = [...state.outbox];
    for (let command = queue.shift(); command !== undefined; command = queue.shift()) {
      if (command.type === "spectrum.transcript.append") {
        yield* transcript.dispatch(id, command.commandId);
      } else if (command.type === "run.interrupt" || command.type === "queued-run.cancel") {
        yield* orchestrator
          .dispatch(command)
          .pipe(
            Effect.provideService(ForkDispatchPlans, [
              spectrumCancellationPlan(id, state.generation, command),
            ]),
          );
        state = yield* read(id);
        yield* save(
          state,
          {
            ...state,
            revision: state.revision + 1,
            outbox: state.outbox.filter((pending) => pending.commandId !== command.commandId),
          },
          `${command.commandId}:drained`,
        );
      } else if (state.report?.commandId === command.commandId) {
        if (state.status !== "retired" || (yield* ownedWorkDrained(id))) yield* reports.deliver(id);
      } else if (command.type === "message.dispatch") {
        if (isRecoveryNoticeCommand(state, command)) {
          if (state.status === "active") {
            // Best-effort one-shot notice: idempotent by commandId, never blocks the Spectrum.
            yield* orchestrator.dispatch(command).pipe(Effect.ignore);
          }
          state = yield* read(id);
          if (state.outbox.some((pending) => pending.commandId === command.commandId)) {
            yield* save(
              state,
              {
                ...state,
                revision: state.revision + 1,
                outbox: state.outbox.filter((pending) => pending.commandId !== command.commandId),
              },
              `${command.commandId}:drained`,
            );
          }
        } else {
          const ended = yield* refusedRound(id, rounds.dispatch(id, command.commandId));
          // Ending replaced the outbox with the round's cancellations and the report.
          if (ended !== null) queue.splice(0, queue.length, ...ended.outbox);
        }
      }
      state = yield* read(id);
    }
    return state;
  });
  const fail = Effect.fn("SpectrumController.fail")(function* (...input: Parameters<typeof end>) {
    yield* end(...input);
    return yield* drain(input[0].threadId);
  });
  const pump = Effect.fn("SpectrumController.resume")(function* (id: ThreadId) {
    let state = yield* read(id);
    const shell = yield* projections.getThread(id);
    if (shell.forkSpectrumRunning !== (state.status === "active")) {
      state = yield* save(
        state,
        { ...state, revision: state.revision + 1 },
        `spectrum:${id}:lifecycle:${state.revision}`,
      );
    }
    const retirement = yield* readRetirementState(id).pipe(
      Effect.provideService(Projections.ProjectionStoreV2, projections),
    );
    if (state.status === "active" && (retirement.retired || !retirement.complete)) {
      state = yield* cancelOwned(state, `spectrum:${id}:${state.generation}:retirement`, {
        text: endingReport(state, { type: "stopped" }, []),
        outcome: "cancelled",
      });
    }
    for (let step = 0; step < 128; step++) {
      if (state.status === "retired") state = yield* reconcileRetired(state);
      state = yield* drain(id);
      if (state.status !== "active") {
        if (state.status !== "retired" || (yield* ownedWorkDrained(id))) yield* reports.deliver(id);
        return yield* read(id);
      }
      if (state.round === null) {
        // Registration opens the transcript; a Spectrum saved before it did may still lack that.
        if (!state.transcript.includes(questionEntryId(id)))
          state = yield* append(
            state,
            questionEntryId(id),
            questionText(state),
            "user",
            `spectrum:${id}:question`,
          );
        state = (yield* refusedRound(id, rounds.prepare(id))) ?? state;
        continue;
      }
      let accepted = false;
      for (const slot of state.round.slots) {
        if (slot.runId === null || slot.replyIds !== null) continue;
        const end = yield* followRunDetailed(slot.runId).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
        );
        if (end.kind === "waiting") {
          if (end.pendingRecovery?.reason === "reset") {
            // The key and the command id must change together, or the commit is deduped unsaved.
            const noticeKey = `${slot.commandId}:${end.pendingRecovery.runId}:${end.pendingRecovery.resetAt ?? ""}`;
            if (!(state.recoveryNotices ?? []).includes(noticeKey)) {
              const label = memberOf(state, slot.threadId)?.label ?? slot.threadId;
              const noticeCommandId = CommandId.make(
                `spectrum:${id}:${state.generation}:recovery-notice:${noticeKey}`,
              );
              const text = formatRecoveryCallerNotice({
                threadId: slot.threadId,
                label,
                runId: end.pendingRecovery.runId,
                reason: end.pendingRecovery.reason,
                resetAt: end.pendingRecovery.resetAt,
              });
              const noticeCommand: Extract<OrchestrationV2Command, { type: "message.dispatch" }> = {
                type: "message.dispatch",
                commandId: noticeCommandId,
                messageId: MessageId.make(`${noticeCommandId}:message`),
                threadId: state.callerThreadId,
                senderThreadId: id,
                createdBy: "system",
                creationSource: "server",
                attachments: [],
                dispatchMode: { type: "queue_after_active" },
                text,
              };
              state = yield* save(
                state,
                {
                  ...state,
                  revision: state.revision + 1,
                  recoveryNotices: [...(state.recoveryNotices ?? []), noticeKey],
                  outbox: [...state.outbox, noticeCommand],
                },
                `${noticeCommandId}:enqueue`,
              );
              accepted = true;
              break;
            }
          }
          continue;
        }
        const runId = RunId.make(end.runId);
        const records = yield* projections.getThreadRecords(
          slot.threadId,
          ["runs", "messages", "turnItems"],
          {
            runIds: [runId],
            messageRunIds: [runId],
            turnItemRunIds: [runId],
            turnItemTypes: ["assistant_message"],
          },
        );
        const run = records.runs.find((candidate) => candidate.id === runId);
        if (run === undefined) continue;
        const completion = runEndUnchanged(id, slot.runId, end);
        // followRun validates every immutable restart/Prism source link before selecting this exact run.
        const linked = {
          ...state.round,
          slots: state.round.slots.map((current) =>
            current.commandId === slot.commandId ? { ...current, runId: run.id } : current,
          ),
        };
        const reply = acceptReply(linked, {
          generation: state.generation,
          run,
          messages: records.messages,
          turnItems: records.turnItems,
        });
        if (reply.type === "failed") {
          const member = memberOf(state, slot.threadId);
          if (
            end.kind !== "stopped" &&
            (member?.fallbacks.length ?? 0) > 0 &&
            (yield* projections.getThread(slot.threadId)).bare === undefined
          ) {
            const userMessages = (yield* projections.getThreadRecords(slot.threadId, ["messages"], {
              messageRoles: ["user"],
            })).messages;
            const prompt = userMessages.find((message) => message.id === slot.messageId);
            const fallback =
              prompt === undefined
                ? null
                : fallBackStartedSlot(state, slot.commandId, {
                    text: prompt.text,
                    attachments: prompt.attachments.filter(Schema.is(ChatAttachment)),
                  });
            if (fallback !== null) {
              const planned = yield* orRefusal(
                rounds.replan(fallback, CommandId.make(`${slot.commandId}:fallback`)),
              );
              if ("refused" in planned)
                return yield* fail(
                  state,
                  `spectrum:${id}:${state.generation}:failed:${slot.commandId}`,
                  { type: "failed", cause: planned.refused, round: state.round },
                  [completion],
                );
              state = yield* save(state, planned, `${slot.commandId}:mid-run-fallback`, [
                completion,
              ]);
              accepted = true;
              break;
            }
          }
          const white = state.mode === "free" && isWhiteCall(state.round);
          const retry = white ? retryWhiteCall(state) : null;
          if (retry !== null) {
            // An empty reply list closes this call's barrier; the retry is the next round.
            state = yield* save(
              state,
              {
                ...state,
                revision: state.revision + 1,
                free: retry,
                round: {
                  ...linked,
                  slots: linked.slots.map((current) =>
                    current.commandId === slot.commandId ? { ...current, replyIds: [] } : current,
                  ),
                },
              },
              `${slot.commandId}:retry`,
              [completion],
            );
            accepted = true;
            break;
          }
          return yield* fail(
            state,
            `spectrum:${id}:${state.generation}:failed:${slot.commandId}`,
            {
              type: "failed",
              cause: failedRunCause(
                memberOf(state, slot.threadId)!.label,
                reply.reason,
                run,
                // Only a failure reads its run's error items, never the thread's other output.
                (yield* projections.getThreadRecords(slot.threadId, ["turnItems"], {
                  turnItemRunIds: [run.id],
                  turnItemTypes: ["error"],
                })).turnItems,
              ),
              round: state.round,
            },
            [completion],
          );
        }
        if (reply.type !== "accepted") continue;
        // The member answered without entries its session was counted on to hold: ask it once more.
        const whole = yield* orRefusal(rounds.resendWhole(state, slot.commandId));
        if (whole !== null) {
          if ("refused" in whole)
            return yield* fail(
              state,
              `spectrum:${id}:${state.generation}:failed:${slot.commandId}`,
              { type: "failed", cause: whole.refused, round: state.round },
              [completion],
            );
          state = yield* save(state, whole, `${slot.commandId}:whole:enqueue`, [completion]);
          accepted = true;
          break;
        }
        const key = replyEntryId(slot);
        const revision = state.revision + 1;
        const label = memberOf(state, slot.threadId)!.label;
        const text = reply.messages.map((message) => message.text).join("\n\n");
        const free = state.mode === "free" ? acceptFreeReply(state, state.round.phase, text) : null;
        const council = readCouncilReply(
          state,
          state.round,
          reply.messages.map((message) => message.text),
        );
        if (council.type === "refused")
          return yield* fail(
            state,
            `spectrum:${id}:${state.generation}:failed:${slot.commandId}`,
            {
              type: "failed",
              cause: noSynthesisCause(label, whiteMayContinue(state, state.round)),
              round: state.round,
            },
            [completion],
          );
        // The transcript keeps White's questions, never the control word or a refused request.
        const said =
          free !== null
            ? free.transcript
            : council.type === "continue"
              ? council.questions
              : council.type === "reask"
                ? null
                : text;
        const command: SpectrumTranscriptAppend = {
          type: "spectrum.transcript.append",
          commandId: CommandId.make(key),
          threadId: id,
          generation: state.generation,
          revision,
          messageId: MessageId.make(key),
          role: "assistant",
          text: `[${label}]\n${said}`,
        };
        state = yield* save(
          state,
          {
            ...state,
            revision,
            round:
              council.type === "answer"
                ? reply.round
                : {
                    ...reply.round,
                    continued: true,
                    ...(council.type === "reask" ? { unasked: true } : {}),
                  },
            outbox: said === null ? [] : [command],
            ...(free === null ? {} : { free: free.free }),
            ...(free === null || free.malformed
              ? {}
              : markDelivered(state, slot, {
                  reply: command.messageId,
                  runId: run.id,
                })),
          },
          `${key}:enqueue`,
          [completion],
        );
        state = yield* drain(id);
        accepted = true;
        break;
      }
      if (accepted) continue;
      if (state.round !== null && barrierComplete(state.round)) {
        if (nextRound(state) !== null) {
          state = (yield* refusedRound(id, rounds.prepare(id))) ?? state;
          continue;
        }
        yield* reports.settle(id, yield* report(state, { type: "completed" }));
        return yield* drain(id);
      }
      return state;
    }
    return yield* read(id);
  });
  const guarded = <A, E>(id: ThreadId, effect: Effect.Effect<A, E>) =>
    locks
      .withLock(id, effect)
      .pipe(Effect.mapError((cause) => new SpectrumControllerError({ threadId: id, cause })));
  return SpectrumController.of({
    resume: Effect.fn("SpectrumController.resume")((id) => guarded(id, pump(id))),
  });
});
export const layer = Layer.effect(SpectrumController, make);
