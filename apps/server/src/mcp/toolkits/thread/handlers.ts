import { graphemePrefixByCodePoints } from "@t3tools/shared/graphemes";
import * as Predicate from "effect/Predicate";
import { CurrentRequest } from "../../McpRequestReceipts.ts";
import { type CommandId, type RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ThreadProjection,
  OrchestrationV2Command,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { threadOwner } from "@t3tools/contracts/people";
import { INDEFINITE_SNOOZE_UNTIL } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as PendingRequests from "../../../childThreads/PendingRequestService.ts";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import { findProviderModel } from "@t3tools/shared/listedModels";
import { findProviderOptionConflict, modelSelectionCommandType } from "@t3tools/shared/model";
import { topOfPinnedRunOrderKey } from "@t3tools/shared/pinOrderKey";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import { requestAnswerer } from "../../../childThreads/pendingRequests.ts";
import { assertSameLink } from "../../linkOrigin.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import {
  dispatchFailure,
  newCommandId,
  readCaller,
  readThread,
  unavailable,
} from "../../threadAccess.ts";
import { providerOptionDescriptors, refuseAgentModePick } from "../../delegatedTaskModes.ts";
import { firstLineTitle } from "../../firstLineTitle.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import { withVisibleDel } from "../../../orchestration-v2/ContextHandoffDelivery.ts";
import type * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadMessageIntake from "../../../orchestration-v2/ThreadMessageIntake.ts";
import * as ThreadSearch from "../../../orchestration-v2/ThreadSearch.ts";
import * as ScheduledTasks from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as KeepWarm from "../../../keepWarm/KeepWarmService.ts";
import { queuedRunsInDeliveryOrder } from "../../../orchestration-v2/QueuedRunOrder.ts";
import { rejectionText } from "../../../orchestration-v2/runOutput.ts";
import { ThreadToolkit } from "./tools.ts";

const pendingRequestEffect = (input: unknown) =>
  Predicate.isObject(input) && "action" in input && input.action !== "respond"
    ? ("read" as const)
    : ("owned" as const);

function cutQueuedText(text: string, limit: number) {
  const kept = graphemePrefixByCodePoints(text, limit);
  return { text: kept, truncated: kept.length < text.length };
}

export function queueEntry(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  runId: RunId,
  limit: number,
) {
  const run = projection.runs.find((run) => run.id === runId && run.status === "queued");
  const message = projection.messages.find((message) => message.id === run?.userMessageId);
  if (run === undefined || message === undefined) return undefined;
  return {
    queuedRunId: run.id,
    held: run.queueHeld === true,
    ...cutQueuedText(withVisibleDel(message.text), limit),
  };
}
const dispatch = Effect.fn("mcp.dispatchThreadCommand")(function* (
  threadId: ThreadId | undefined,
  command: (common: { commandId: CommandId; threadId: ThreadId }) => OrchestrationV2Command,
) {
  const { threads, projection } = yield* readThread(threadId);
  const result = yield* threads
    .dispatch(command({ commandId: yield* newCommandId(), threadId: projection.thread.id }))
    .pipe(Effect.mapError(dispatchFailure));
  return { sequence: result.sequence };
});

/**
 * Places an agent pin at the top of the Pinned section, as a client pin is placed.
 * Without a key the sidebar sorts the pin below every keyed pin. Ordering is
 * best effort: if the index cannot be read, the pin still lands, keyless.
 */
const topOfPinnedRunKey = Effect.fn("mcp.topOfPinnedRunKey")(function* (
  threads: Pick<ThreadManagement.ThreadManagementService["Service"], "listActiveShellIndex">,
) {
  const index = yield* threads.listActiveShellIndex().pipe(Effect.orElseSucceed(() => null));
  if (index === null) return undefined;
  const pinnedKeys = index.flatMap((entry) => (entry.pinnedAt == null ? [] : [entry.pinOrderKey]));
  return topOfPinnedRunOrderKey(pinnedKeys) ?? undefined;
});

export { normalizeAnswerKeys } from "../../../childThreads/PendingRequestService.ts";
const writesThread = <P extends { readonly threadId?: ThreadId | undefined }, A, E, R>(
  handle: (params: P) => Effect.Effect<A, E, R>,
) => McpToolAccess.writesThreads((params: P) => [params.threadId], handle);

// The tool is hidden while the setting is off. A call that still arrives is refused here too.
const threadGroupsOn = McpInvocationContext.McpInvocationContext.pipe(
  Effect.flatMap((scope) =>
    scope.threadGroups === true
      ? Effect.void
      : Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message:
              "Thread groups is off on this machine. The user can turn it on in its Settings → Labs.",
          }),
        ),
  ),
);

export const layer = McpToolAccess.toLayer(
  ThreadToolkit,
  Effect.gen(function* () {
    const pending = yield* PendingRequests.PendingRequests;
    const listPendingRequests = Effect.fn("listPendingRequests")(function* (input: {
      readonly threadId?: ThreadId | undefined;
    }) {
      const context = yield* readThread(input.threadId, ["runtimeRequests"]);
      const { projection } = context;
      const answerer = yield* requestAnswerer(context, projection.thread);
      const descendant = answerer !== undefined && answerer.kind !== "own";
      return {
        requestIds: projection.runtimeRequests
          .filter(
            (request) =>
              request.status === "pending" &&
              (request.kind === "user_input" ||
                (descendant &&
                  request.kind !== "dynamic_tool_call" &&
                  request.kind !== "auth_refresh")),
          )
          .map((request) => request.id),
      };
    });
    return {
      run_scheduled_task_now: McpToolAccess.writesEnvironment((input, check) =>
        Effect.gen(function* () {
          const scheduler = yield* ScheduledTasks.ScheduledTaskService;
          const { tasks } = yield* scheduler.list().pipe(Effect.mapError(unavailable));
          const selected = tasks.find((task) => task.id === input.taskId);
          if (selected === undefined)
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "The scheduled task was not found.",
            });
          yield* assertSameLink(yield* readCaller(), selected);
          const request = yield* CurrentRequest;
          // The native owner captures its local binding fence before this live check.
          // Re-authorize the actual current target, not the handler's earlier snapshot.
          const recheck = check.pipe(
            Effect.andThen(
              Effect.gen(function* () {
                const current = (yield* scheduler
                  .list()
                  .pipe(Effect.mapError(unavailable))).tasks.find(
                  (task) => task.id === input.taskId,
                );
                if (current === undefined)
                  return yield* new OrchestratorMcpFailure({
                    code: "invalid_request",
                    message: "The scheduled task was not found.",
                  });
                yield* assertSameLink(yield* readCaller(), current);
              }),
            ),
          );
          const context = yield* Effect.context<Effect.Services<typeof recheck>>();
          const operation =
            request === undefined
              ? scheduler.runNow({ id: input.taskId })
              : scheduler.runNow(
                  { id: input.taskId },
                  { request, recheck: recheck.pipe(Effect.provideContext(context), Effect.asVoid) },
                );
          const { task, threadId, manualReceipt } = yield* operation.pipe(
            Effect.mapError((error) =>
              error._tag === "OrchestratorMcpFailure"
                ? error
                : new OrchestratorMcpFailure({
                    code: "orchestration_error",
                    message: error.message,
                  }),
            ),
          );
          return {
            taskId: task.id,
            ...(manualReceipt === undefined ? {} : { manualReceipt }),
            threadId,
            lastRunStatus:
              task.lastRunStatus === "succeeded" && (task.lastRunQueued || task.lastRunInProgress)
                ? "running"
                : task.lastRunStatus,
            ...(task.lastRunQueued ? { lastRunQueued: true } : {}),
            lastRunError: task.lastRunError,
            runCount: task.runCount,
            nextRunAt: task.nextRunAt,
          };
        }),
      ),
      t3_thread_search: McpToolAccess.readsHistory((input) =>
        Effect.gen(function* () {
          const { caller, scope } = yield* readCaller();
          // Like the other project tools, an omitted project means the caller's own; a client
          // outside a thread searches every project.
          const threadSearch = yield* ThreadSearch.ThreadSearch;
          const { matches } = yield* threadSearch
            .searchThreads({ ...input, projectId: input.projectId ?? caller?.projectId })
            .pipe(Effect.mapError(unavailable));
          return {
            currentThreadId: scope.thread?.threadId ?? null,
            matches: matches.map((match) => {
              const title = withVisibleDel(match.title);
              return {
                ...match,
                title,
                link: McpInvocationContext.threadLinkFor(scope, match.threadId, title),
                ...(match.snippet === undefined ? {} : { snippet: withVisibleDel(match.snippet) }),
              };
            }),
          };
        }),
      ),
      t3_thread_fork: writesThread((input) =>
        Effect.gen(function* () {
          const { threads, projection, caller } = yield* readThread(input.threadId);
          const commandId = yield* newCommandId();
          const targetThreadId = ThreadId.make(`${commandId}:fork`);
          const title = firstLineTitle(input.title);
          const result = yield* threads
            .dispatch({
              type: "thread.fork",
              commandId,
              sourceThreadId: projection.thread.id,
              targetThreadId,
              sourcePoint: input.sourcePoint,
              ...(title === undefined ? {} : { title }),
              createdBy: "agent",
              creationSource: "mcp",
              // Fork: an agent's fork belongs to its caller's owner (toolboxmd/chromeria#170).
              ...(caller === undefined ? {} : { owner: threadOwner(caller) }),
            })
            .pipe(Effect.mapError(dispatchFailure));
          return { sequence: result.sequence, targetThreadId };
        }),
      ),
      t3_thread_merge_back: McpToolAccess.writesThreads(
        (input) => [input.targetThreadId, input.sourceThreadId],
        (input) =>
          Effect.gen(function* () {
            const context = yield* readThread(input.targetThreadId);
            const source = yield* readThread(input.sourceThreadId);
            const result = yield* context.threads
              .dispatch({
                type: "thread.merge_back",
                commandId: yield* newCommandId(),
                sourceThreadId: source.projection.thread.id,
                targetThreadId: input.targetThreadId,
                sourcePoint: input.sourcePoint,
                createdBy: "agent",
                creationSource: "mcp",
              })
              .pipe(Effect.mapError(dispatchFailure));
            return { sequence: result.sequence, targetThreadId: input.targetThreadId };
          }),
      ),
      t3_thread_transfers: McpToolAccess.reads((input) =>
        Effect.gen(function* () {
          const { projection } = yield* readThread(input.threadId, ["contextTransfers"]);
          return {
            transfers: projection.contextTransfers.map(
              ({ id, sourceThreadId, targetThreadId, status }) => ({
                id,
                sourceThreadId,
                targetThreadId,
                status,
              }),
            ),
          };
        }),
      ),
      t3_thread_configuration: McpToolAccess.reads((input) =>
        Effect.gen(function* () {
          const {
            projection: { thread },
          } = yield* readThread(input.threadId);
          const keepWarm = yield* KeepWarm.KeepWarm;
          return {
            ...(thread.bare === undefined ? {} : { bare: thread.bare }),
            ...(thread.tools === undefined ? {} : { tools: thread.tools }),
            threadId: thread.id,
            modelSelection: thread.modelSelection,
            runtimeMode: thread.runtimeMode,
            interactionMode: thread.interactionMode,
            keepCacheWarm: yield* keepWarm
              .read(thread.id)
              .pipe(Effect.mapError(() => unavailable())),
          };
        }),
      ),
      t3_thread_configure: writesThread((input) =>
        Effect.gen(function* () {
          const {
            threads,
            projection: { thread },
          } = yield* readThread(input.threadId);
          if (input.keepCacheWarm !== undefined && input.modelSelection !== undefined)
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "Set keepCacheWarm and modelSelection in separate calls.",
            });
          if (input.keepCacheWarm !== undefined) {
            const keepWarm = yield* KeepWarm.KeepWarm;
            yield* keepWarm.set(thread.id, input.keepCacheWarm).pipe(
              Effect.mapError((error) =>
                error._tag === "KeepWarmUnsupportedError"
                  ? new OrchestratorMcpFailure({
                      code: "invalid_request",
                      message: error.message,
                    })
                  : unavailable(),
              ),
            );
          }
          if (input.modelSelection === undefined)
            return {
              threadId: thread.id,
              modelSelection: thread.modelSelection,
              runtimeMode: thread.runtimeMode,
              interactionMode: thread.interactionMode,
            };
          const modelSelection = input.modelSelection;
          const providers = yield* (yield* ProviderRegistry.ProviderRegistry).getProviders;
          const provider = providers.find(
            (candidate) => candidate.instanceId === modelSelection.instanceId,
          );
          const conflict =
            provider &&
            findProviderOptionConflict(
              findProviderModel(provider, modelSelection.model)?.capabilities?.optionDescriptors ??
                [],
              modelSelection.options ?? [],
            );
          if (conflict) {
            const [left, right] = conflict;
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: `Model ${modelSelection.model} rejected options: ${left.id}=${left.value} cannot run with ${right.id}=${right.value}.`,
            });
          }
          yield* refuseAgentModePick({
            callerRuntimeMode: (yield* readCaller()).limits.runtimeMode,
            picked: modelSelection.options,
            descriptors: providerOptionDescriptors(provider),
            held:
              thread.modelSelection.instanceId === modelSelection.instanceId
                ? thread.modelSelection.options
                : undefined,
          });
          const type = modelSelectionCommandType(thread.providerInstanceId, modelSelection);
          const result = yield* threads
            .dispatch({
              type,
              threadId: thread.id,
              commandId: yield* newCommandId(),
              modelSelection,
            })
            .pipe(Effect.mapError(dispatchFailure));
          return { sequence: result.sequence };
        }),
      ),
      t3_submit_output: McpToolAccess.actsAsCaller((input) =>
        Effect.gen(function* () {
          const { scope, threads } = yield* readCaller();
          if (scope.thread === undefined) return yield* unavailable();
          return yield* threads
            .submitRunOutput({
              threadId: scope.thread.threadId,
              commandId: yield* newCommandId(),
              json: input.json,
            })
            .pipe(
              Effect.mapError((error) =>
                error._tag === "ThreadManagementRunOutputRejectedError"
                  ? new OrchestratorMcpFailure({
                      code: "invalid_request",
                      // The agent wrote the value, so it is told what in it did not fit.
                      message: rejectionText(error),
                    })
                  : unavailable(),
              ),
            );
        }),
      ),
      t3_thread_delegation_claims: McpToolAccess.writes(
        (input) =>
          Effect.gen(function* () {
            const scope = yield* McpInvocationContext.McpInvocationContext;
            if (scope.client?.linked !== true)
              return yield* new OrchestratorMcpFailure({
                code: "capability_denied",
                message: "Only a linked environment can review the threads that claim its parents.",
              });
            const remote = yield* RemoteDelegation.RemoteDelegation;
            return yield* remote.delegationClaims(scope, input);
          }),
        // The service keeps a fenced link to the threads it started.
        { linkedCallers: "allowed" },
      ),
      t3_pending_request: McpToolAccess.either(
        (input) => input.action !== "respond",
        McpToolAccess.reads((input) =>
          Effect.gen(function* () {
            if (input.action === "list") return yield* listPendingRequests(input);
            if (input.requestId === undefined)
              return yield* new OrchestratorMcpFailure({
                code: "invalid_request",
                message: "Pass requestId.",
              });
            return yield* pending.read({ ...input, requestId: input.requestId });
          }),
        ),
        McpToolAccess.writesThreads(
          () => [],
          (input) =>
            Effect.gen(function* () {
              if (input.requestId === undefined)
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: "Pass requestId.",
                });
              return yield* pending.respond(
                { ...input, requestId: input.requestId },
                { type: "respond", answers: input.answers, decision: input.decision },
              );
            }),
        ),
        pendingRequestEffect,
      ),
      t3_pending_request_list: McpToolAccess.reads(listPendingRequests),
      t3_pending_request_read: McpToolAccess.reads((input) => pending.read(input)),
      t3_pending_request_respond: McpToolAccess.writesThreads(
        () => [],
        (input) =>
          pending.respond(input, {
            type: "respond",
            answers: input.answers,
            decision: input.decision,
          }),
      ),
      t3_pending_request_dismiss: McpToolAccess.writesThreads(
        () => [],
        (input) => pending.respond(input, { type: "dismiss" }),
      ),
      t3_queue_list: McpToolAccess.reads((input) =>
        Effect.gen(function* () {
          const { threads, projection: queued } = yield* readThread(input.threadId, ["runs"], {
            runStatuses: ["queued", "running"],
          });
          const messages = yield* threads
            .getMessagesById(
              queued.thread.id,
              queued.runs.filter((run) => run.status === "queued").map((run) => run.userMessageId),
            )
            .pipe(Effect.mapError(unavailable));
          const projection = { runs: queued.runs, messages: [...messages.values()] };
          const active = queued.runs.find((run) => run.status === "running");
          const runs = queuedRunsInDeliveryOrder(projection);
          const cursor = input.cursor ?? 0;
          const end = cursor + (input.limit ?? 20);
          return {
            ...(active?.activeAttemptId
              ? { targetRunId: active.id, restartForSkillAttemptId: active.activeAttemptId }
              : {}),
            items: runs.slice(cursor, end).flatMap((run) => {
              const entry = queueEntry(projection, run.id, 1000);
              return entry === undefined ? [] : [entry];
            }),
            nextCursor: end < runs.length ? end : null,
          };
        }),
      ),
      t3_queue_read: McpToolAccess.reads((input) =>
        Effect.gen(function* () {
          const { threads, projection: queued } = yield* readThread(input.threadId, ["runs"], {
            runStatuses: ["queued"],
          });
          const messages = yield* threads
            .getMessagesById(
              queued.thread.id,
              queued.runs.map((run) => run.userMessageId),
            )
            .pipe(Effect.mapError(unavailable));
          const projection = { runs: queued.runs, messages: [...messages.values()] };
          const entry = queueEntry(projection, input.queuedRunId, 16000);
          return (
            entry ??
            (yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "The queued message was not found.",
            }))
          );
        }),
      ),
      t3_queue_edit: writesThread((input) =>
        Effect.gen(function* () {
          const { threads, projection } = yield* readThread(input.threadId);
          // An agent must not turn a person's queued message into a provider sign-out.
          const command = yield* ThreadMessageIntake.withQueuedAttachmentsOnSignOutText({
            type: "queued-run.edit",
            commandId: yield* newCommandId(),
            threadId: projection.thread.id,
            runId: input.queuedRunId,
            text: input.text,
          }).pipe(
            Effect.mapError((error) =>
              error._tag === "EnvironmentAuthorizationError"
                ? new OrchestratorMcpFailure({
                    code: "invalid_request",
                    message: "A queued message cannot be edited into a provider sign-out.",
                  })
                : dispatchFailure(error),
            ),
          );
          const result = yield* threads
            .dispatch({ ...command, keepContextLinks: true })
            .pipe(Effect.mapError(dispatchFailure));
          return { sequence: result.sequence };
        }),
      ),
      t3_queue_cancel: writesThread((input) =>
        dispatch(input.threadId, (common) => ({
          ...common,
          type: "queued-run.cancel",
          runId: input.queuedRunId,
        })),
      ),
      t3_queue_resume: writesThread((input) =>
        dispatch(input.threadId, (common) => ({ ...common, type: "queue.resume" })),
      ),
      t3_queue_reorder: writesThread((input) =>
        dispatch(input.threadId, (common) => ({
          ...common,
          type: "queued-run.reorder",
          runId: input.queuedRunId,
          beforeRunId: input.beforeRunId,
        })),
      ),
      t3_queue_promote_to_steer: writesThread((input) =>
        Effect.gen(function* () {
          const { targetRunId, restartForSkillAttemptId } = input;
          if (targetRunId === undefined && restartForSkillAttemptId !== undefined)
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "Pass targetRunId.",
            });
          if (targetRunId === undefined) {
            const { threads, projection } = yield* readThread(input.threadId);
            const steered = yield* threads
              .steerQueuedRun({
                threadId: projection.thread.id,
                commandId: yield* newCommandId(),
                queuedRunId: input.queuedRunId,
              })
              .pipe(Effect.mapError(dispatchFailure));
            if (steered) return { delivery: "steered" as const };
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message:
                "The thread has no running turn that can take this message without stopping its work, so it stays queued. For an urgent interruption use `t3_thread_send` with `mode:'restart'`.",
            });
          }
          const { caller } = yield* readCaller();
          return yield* dispatch(input.threadId, (common) => ({
            ...common,
            type: "queued-message.promote-to-steer",
            queuedRunId: input.queuedRunId,
            targetRunId,
            ...(restartForSkillAttemptId === undefined ? {} : { restartForSkillAttemptId }),
            createdBy: "agent",
            creationSource: "mcp",
            ...(caller === undefined ? {} : { senderThreadId: caller.id }),
          }));
        }),
      ),
      t3_thread_organize: writesThread((input) =>
        Effect.gen(function* () {
          const { threads, projection, caller } = yield* readThread(input.threadId);
          const common = { commandId: yield* newCommandId(), threadId: projection.thread.id };
          const byOwnAgent = caller?.id === projection.thread.id;
          if (input.action === "settle" || (input.action === "archive" && byOwnAgent)) {
            const scheduledTasks = yield* ScheduledTasks.ScheduledTaskService;
            return yield* threads
              .closeThread({
                ...common,
                action: input.action,
                byOwnAgent,
                allowSettlement: scheduledTasks.awaitCheckedRunPass?.(projection.thread.id),
              })
              .pipe(Effect.mapError(dispatchFailure));
          }
          let command: OrchestrationV2Command;
          switch (input.action) {
            case "snooze":
              command = {
                ...common,
                type: "thread.snooze",
                snoozedUntil: input.snoozedUntil ?? INDEFINITE_SNOOZE_UNTIL,
              };
              break;
            case "unsnooze":
            case "unsettle":
              command = { ...common, type: `thread.${input.action}`, reason: "user" };
              break;
            case "mark_unread":
              command = { ...common, type: "thread.mark-unread" };
              break;
            case "pin": {
              // Always send a key, as the client does: the reducer ignores it for a
              // thread that is already pinned, and a projection read before this
              // command can be stale if an unpin commits in between.
              const orderKey = yield* topOfPinnedRunKey(threads);
              command = { ...common, type: "thread.pin", ...(orderKey ? { orderKey } : {}) };
              break;
            }
            default:
              command = { ...common, type: `thread.${input.action}` };
          }
          const result = yield* threads.dispatch(command).pipe(Effect.mapError(dispatchFailure));
          return { sequence: result.sequence };
        }),
      ),
      t3_captain_thread: writesThread((input) =>
        Effect.gen(function* () {
          const { threads, projection, caller } = yield* readThread(input.threadId);
          const { id, lineage } = projection.thread;
          if (caller === undefined || caller.captain == null) {
            return yield* new OrchestratorMcpFailure({
              code: "capability_denied",
              message: "Only a captain can take over or give back threads.",
            });
          }
          if (input.action === "give_back" && lineage.parentThreadId !== caller.id) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "You do not run this thread, so you cannot give it back.",
            });
          }
          const result = yield* threads
            .dispatch({
              type: "thread.captain.assign",
              commandId: yield* newCommandId(),
              threadId: id,
              byCaptain: true,
              ...(input.action === "take_over"
                ? { captainThreadId: caller.id }
                : { captainThreadId: null, expectedCaptainThreadId: caller.id }),
            })
            .pipe(Effect.mapError(dispatchFailure));
          return { sequence: result.sequence };
        }),
      ),
      t3_thread_group: writesThread((input) =>
        Effect.gen(function* () {
          yield* threadGroupsOn;
          const { threads, projection } = yield* readThread(input.threadId);
          const common = { commandId: yield* newCommandId(), threadId: projection.thread.id };
          const current = projection.thread.group ?? null;
          if (input.action === "group" && !input.group) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "group requires `group` with an id and name.",
            });
          }
          // Repeating a call, or renaming the thread's own group, is safe. Moving is the user's call.
          if (input.action === "group" && current !== null && current.id !== input.group?.id) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: `Thread is already in the group "${current.name}" (${current.id}). Use ungroup first to move it.`,
            });
          }
          const icon =
            input.group?.icon ?? (current?.id === input.group?.id ? current?.icon : undefined);
          const result = yield* threads
            .dispatch(
              input.action === "group" && input.group
                ? {
                    ...common,
                    type: "thread.group.set",
                    group: { ...input.group, ...(icon ? { icon } : {}) },
                    expectedGroup: current,
                  }
                : { ...common, type: "thread.group.set", group: null },
            )
            .pipe(Effect.mapError(dispatchFailure));
          return { sequence: result.sequence };
        }),
      ),
    } satisfies McpToolAccess.Handlers<typeof ThreadToolkit.tools>;
  }).pipe(Effect.provide(PendingRequests.layer)),
);
