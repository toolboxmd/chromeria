import { purposeFromCauses } from "./ExecutionPurpose.ts";
import {
  CommandId,
  type MessageId,
  type NodeId,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadProjection,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import type * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import { delegatedCompletionText, isUndeliveredMailboxSteer } from "./NotificationMailbox.ts";

const CONTINUATION_MESSAGE_TEXT = "Background task completed.";

const TERMINAL_TASK_STATUSES = new Set<OrchestrationV2Subagent["status"]>([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);

const LIVE_RUN_STATUSES = new Set<OrchestrationV2Run["status"]>([
  "preparing",
  "starting",
  "running",
]);

function currentDelegatedCompletionDelivery(
  projection: Pick<OrchestrationV2ThreadProjection, "messages" | "runs" | "providerTurns">,
  completion: NonNullable<
    ProviderContinuationRequests.ProviderContinuationRequest["delegatedCompletion"]
  >,
) {
  const sourceRun = projection.runs.find((candidate) => candidate.id === completion.parentRunId);
  const delivery = sourceRun?.delegatedCompletion?.delivery;
  const alreadyDispatched = projection.messages.some(
    (message) => message.id === completion.messageId,
  );
  if (
    sourceRun?.delegatedCompletion?.disposition !== "open" ||
    delivery === null ||
    delivery === undefined ||
    delivery.generation !== completion.generation ||
    delivery.messageId !== completion.messageId ||
    (alreadyDispatched && !isUndeliveredMailboxSteer(projection, completion.messageId))
  ) {
    return undefined;
  }
  return delivery;
}

function delegatedCompletionRetryKey(
  request: ProviderContinuationRequests.ProviderContinuationRequest,
  completion: NonNullable<
    ProviderContinuationRequests.ProviderContinuationRequest["delegatedCompletion"]
  >,
): string {
  return `${request.threadId}:${completion.parentRunId}:${completion.generation}:${completion.messageId}`;
}

// App-owned mailbox offers use the same producer-owned eligibility hook as
// adapter-buffered wakes. Check before loading records, including on a retry.
const withCurrentDelegatedOffer = <A, E, R>(
  request: ProviderContinuationRequests.ProviderContinuationRequest,
  effect: Effect.Effect<A, E, R>,
) =>
  request.delegatedCompletion !== undefined && request.dispatchIfCurrent !== undefined
    ? request.dispatchIfCurrent(effect)
    : effect.pipe(Effect.asSome);

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const ids = yield* IdAllocator.IdAllocatorV2;
    const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const retryAttempts = yield* Ref.make(new Map<string, number>());
    const delayedRetryKeys = yield* Ref.make(new Set<string>());
    const continuations = yield* KeyedLock.makeRunner<ThreadId>();

    const clearRetryAttempt = (key: string) =>
      Ref.update(retryAttempts, (current) => {
        if (!current.has(key)) return current;
        const updated = new Map(current);
        updated.delete(key);
        return updated;
      });

    const nextRetryDelay = (key: string) =>
      Ref.modify(retryAttempts, (current) => {
        const attempt = current.get(key) ?? 0;
        const updated = new Map(current);
        updated.set(key, attempt + 1);
        return [Math.min(100 * 2 ** Math.min(attempt, 6), 5_000), updated] as const;
      });

    // Cancelling or stopping a queued continuation ends it unstarted; only the request can release the adapter's wake latch.
    const releaseIfNeverStarted = Effect.fn("ProviderContinuationService.releaseIfNeverStarted")(
      function* (
        request: ProviderContinuationRequests.ProviderContinuationRequest,
        messageId: MessageId,
        dispatched: Orchestrator.OrchestratorV2DispatchResult,
      ) {
        const onRunEndedWithoutStarting = request.onRunEndedWithoutStarting;
        if (onRunEndedWithoutStarting === undefined) return;
        const runId = dispatched.storedEvents.flatMap(({ event }) =>
          event.type === "run.created" && event.payload.userMessageId === messageId
            ? [event.payload.id]
            : [],
        )[0];
        if (runId === undefined) return;
        yield* threads
          .streamStoredEventsFrom({
            threadId: request.threadId,
            afterSequence: dispatched.sequence,
            eventType: "run.updated",
          })
          .pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "run.updated" &&
                event.payload.id === runId &&
                ThreadManagementService.isTerminalRunStatus(event.payload.status),
            ),
            Stream.runHead,
            Effect.flatMap((ended) =>
              Option.isSome(ended) &&
              ended.value.event.type === "run.updated" &&
              ended.value.event.payload.startedAt === null
                ? onRunEndedWithoutStarting()
                : Effect.void,
            ),
            Effect.catchCause((cause) =>
              Effect.logWarning("orchestration-v2.provider-continuation.run-watch-failed", {
                threadId: request.threadId,
                providerThreadId: request.providerThreadId,
                cause,
              }),
            ),
            Effect.forkScoped,
          );
      },
    );

    // A refused wake disposes what one wake used to carry: its results and every waiting result
    // of the cohort a wake may carry, including those disposal folds into the same delivery. A
    // settled_only result of a live spawning run stays pending for that run's wait.
    const disposeRefusedWake = Effect.fn("ProviderContinuationService.disposeRefusedWake")(
      function* (
        request: ProviderContinuationRequests.ProviderContinuationRequest,
        completion: NonNullable<
          ProviderContinuationRequests.ProviderContinuationRequest["delegatedCompletion"]
        >,
        firstTaskIds: ReadonlyArray<NodeId>,
      ) {
        const disposed = new Set<NodeId>();
        let taskIds = firstTaskIds;
        while (taskIds.length > 0) {
          for (const taskId of taskIds) {
            disposed.add(taskId);
            const commandId = yield* ids.allocate.command({
              fixtureName: "delegated-completion",
              commandName: "dispose-disabled",
            });
            yield* threads.dispatch({
              type: "delegated_task.completion-delivery.dispose",
              commandId,
              parentThreadId: request.threadId,
              taskId,
            });
          }
          const projection = yield* threads.getThreadRecords(
            request.threadId,
            ["messages", "runs", "providerTurns", "subagents"],
            { messageIds: [completion.messageId], subagentRunIds: [completion.parentRunId] },
          );
          const spawningRun = projection.runs.find((run) => run.id === completion.parentRunId);
          const spawningRunLive =
            spawningRun !== undefined && LIVE_RUN_STATUSES.has(spawningRun.status);
          const waiting = (projection.subagents ?? []).filter(
            (task) =>
              task.origin === "app_owned" &&
              task.runId === completion.parentRunId &&
              task.completionDelivery?.state === "pending" &&
              TERMINAL_TASK_STATUSES.has(task.status) &&
              (!spawningRunLive || task.completionWake === "always"),
          );
          taskIds = [
            ...new Set([
              ...(currentDelegatedCompletionDelivery(projection, completion)?.taskIds ?? []),
              ...waiting.map((task) => task.id),
            ]),
          ].filter((taskId) => !disposed.has(taskId));
        }
      },
    );

    const dispatchContinuation = Effect.fn("ProviderContinuationService.dispatchContinuation")(
      function* (request: ProviderContinuationRequests.ProviderContinuationRequest) {
        const projection = yield* threads.getThreadRecords(
          request.threadId,
          ["messages", "runs", "providerTurns"],
          {
            messageIds:
              request.delegatedCompletion === undefined
                ? []
                : [request.delegatedCompletion.messageId],
          },
        );
        if (projection.thread.archivedAt !== null || projection.thread.deletedAt !== null) {
          yield* Effect.logInfo("orchestration-v2.provider-continuation.thread-archived", {
            threadId: request.threadId,
            providerThreadId: request.providerThreadId,
          });
          if (request.delegatedCompletion !== undefined) {
            yield* clearRetryAttempt(
              delegatedCompletionRetryKey(request, request.delegatedCompletion),
            );
          }
          if (request.clearIfCurrent !== undefined) {
            yield* request.clearIfCurrent();
          } else if (request.dispatchIfCurrent !== undefined) {
            yield* request.dispatchIfCurrent(Effect.void);
          }
          return;
        }
        if (request.delegatedCompletion !== undefined) {
          const completion = request.delegatedCompletion;
          const retryKey = delegatedCompletionRetryKey(request, completion);
          const delivery = currentDelegatedCompletionDelivery(projection, completion);
          if (delivery === undefined) {
            yield* clearRetryAttempt(retryKey);
            return;
          }
          const delayMs = request.delayMs;
          if (delayMs !== undefined && delayMs > 0) {
            const scheduled = yield* Ref.modify(delayedRetryKeys, (current) => {
              if (current.has(retryKey)) return [false, current] as const;
              const updated = new Set(current);
              updated.add(retryKey);
              return [true, updated] as const;
            });
            if (!scheduled) return;
            const { delayMs: _delay, ...readyRequest } = request;
            const clearDelayedRetry = Ref.update(delayedRetryKeys, (current) => {
              if (!current.has(retryKey)) return current;
              const updated = new Set(current);
              updated.delete(retryKey);
              return updated;
            });
            // dispatchContinuation re-checks the delivery when the request comes back.
            yield* Effect.sleep(`${delayMs} millis`).pipe(
              Effect.andThen(clearDelayedRetry),
              Effect.andThen(requests.offer(readyRequest)),
              Effect.ensuring(clearDelayedRetry),
              Effect.forkScoped,
            );
            return;
          }
          if ((yield* Ref.get(delayedRetryKeys)).has(retryKey)) {
            return;
          }
          const commandId = yield* ids.allocate.command({
            fixtureName: "delegated-completion",
            commandName: "dispatch",
          });
          yield* threads
            .dispatch({
              type: "message.dispatch",
              commandId,
              threadId: request.threadId,
              messageId: delivery.messageId,
              text: delegatedCompletionText(delivery.taskIds),
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
              delegatedCompletion: {
                parentRunId: request.delegatedCompletion.parentRunId,
                generation: delivery.generation,
                taskIds: delivery.taskIds,
              },
            })
            .pipe(
              Effect.catchTags({
                ThreadManagementProviderInstanceDisabledError: (error) =>
                  Effect.logInfo(
                    "orchestration-v2.provider-continuation.delegated-completion-disabled",
                    {
                      threadId: request.threadId,
                      projectId: error.projectId,
                      instanceId: error.instanceId,
                    },
                  ).pipe(
                    Effect.andThen(
                      disposeRefusedWake(request, request.delegatedCompletion!, delivery.taskIds),
                    ),
                    Effect.andThen(
                      request.clearIfCurrent !== undefined
                        ? request.clearIfCurrent()
                        : request.dispatchIfCurrent !== undefined
                          ? request.dispatchIfCurrent(Effect.void)
                          : Effect.void,
                    ),
                  ),
              }),
            );
          yield* clearRetryAttempt(retryKey);
          return;
        }
        const messageId =
          request.messageId ??
          (yield* ids.allocate.message({
            threadId: request.threadId,
            ordinal: projection.messages.length + 1,
          }));
        const commandId = CommandId.make(`provider-continuation:${messageId}`);
        const dispatch = threads
          .dispatch({
            purposeSource: purposeFromCauses(
              (request.nativeCauses ?? []).map((cause) => cause.purpose),
              (request.nativeCauses ?? []).map((cause) => cause.operationId),
            ),
            type: "message.dispatch",
            commandId,
            threadId: request.threadId,
            messageId,
            text: request.detail ?? CONTINUATION_MESSAGE_TEXT,
            notification: request.notification ?? {
              source: { kind: "background_task" },
              outcome: "updated",
              summary: "Background activity updated",
            },
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            // Only buffered wakes use creationSource "provider"; Claude would drain an empty buffer instead of prompting message_text.
            creationSource: request.delivery === "message_text" ? "server" : "provider",
          })
          .pipe(Effect.tap((dispatched) => releaseIfNeverStarted(request, messageId, dispatched)));
        // Catch after dispatchIfCurrent so adapters see raw failures first; clearIfCurrent is idempotent and covers others.
        const logInstanceDisabled = (
          error: ThreadManagementService.ThreadManagementProviderInstanceDisabledError,
        ) =>
          Effect.logInfo("orchestration-v2.provider-continuation.instance-disabled", {
            threadId: request.threadId,
            providerThreadId: request.providerThreadId,
            projectId: error.projectId,
            instanceId: error.instanceId,
          }).pipe(
            Effect.andThen(request.recordDisposition?.("dropped_disabled") ?? Effect.void),
            Effect.andThen(
              request.clearIfCurrent !== undefined ? request.clearIfCurrent() : Effect.void,
            ),
          );
        if (request.dispatchIfCurrent === undefined) {
          yield* dispatch.pipe(
            Effect.catchTags({
              ThreadManagementProviderInstanceDisabledError: logInstanceDisabled,
            }),
          );
          return;
        }
        yield* request.dispatchIfCurrent(dispatch).pipe(
          Effect.catchTags({
            ThreadManagementProviderInstanceDisabledError: logInstanceDisabled,
          }),
        );
      },
    );

    const takeNext =
      requests.takeTracked ??
      Effect.map(requests.take, (request) => ({ request, release: () => {} }));

    yield* takeNext.pipe(
      Effect.flatMap(({ request, release }) =>
        withCurrentDelegatedOffer(request, dispatchContinuation(request)).pipe(
          Effect.tap((current) =>
            Option.isNone(current) && request.delegatedCompletion !== undefined
              ? clearRetryAttempt(delegatedCompletionRetryKey(request, request.delegatedCompletion))
              : Effect.void,
          ),
          Effect.catchCause((cause) =>
            Effect.gen(function* () {
              yield* Effect.logWarning("orchestration-v2.provider-continuation.dispatch-failed", {
                threadId: request.threadId,
                providerThreadId: request.providerThreadId,
                cause,
              });
              if (request.delegatedCompletion !== undefined) {
                const completion = request.delegatedCompletion;
                const retryKey = delegatedCompletionRetryKey(request, completion);
                const retryDelay = yield* nextRetryDelay(retryKey);
                yield* Effect.gen(function* () {
                  yield* Effect.sleep(`${retryDelay} millis`);
                  const retried = yield* withCurrentDelegatedOffer(
                    request,
                    Effect.gen(function* () {
                      const projection = yield* threads.getThreadRecords(
                        request.threadId,
                        ["messages", "runs", "providerTurns"],
                        {
                          messageIds:
                            request.delegatedCompletion === undefined
                              ? []
                              : [request.delegatedCompletion.messageId],
                        },
                      );
                      if (
                        currentDelegatedCompletionDelivery(projection, completion) !== undefined
                      ) {
                        yield* requests.offer(request);
                      } else {
                        yield* clearRetryAttempt(retryKey);
                      }
                    }),
                  );
                  if (Option.isNone(retried)) yield* clearRetryAttempt(retryKey);
                }).pipe(
                  Effect.catchCause((retryCause) =>
                    Effect.logWarning("orchestration-v2.provider-continuation.retry-check-failed", {
                      threadId: request.threadId,
                      providerThreadId: request.providerThreadId,
                      cause: retryCause,
                    }).pipe(Effect.andThen(requests.offer(request))),
                  ),
                  Effect.forkScoped,
                );
              } else if (request.clearIfCurrent !== undefined) {
                yield* request.clearIfCurrent();
              }
            }),
          ),
          // A dispatch can wait on its parent's lock, so only its own thread's later requests queue behind it.
          (handled) =>
            continuations
              .run(request.threadId, handled)
              .pipe(Effect.ensuring(Effect.sync(release))),
        ),
      ),
      Effect.forever,
      Effect.forkScoped,
    );
  }),
);
