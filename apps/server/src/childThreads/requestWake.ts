import { purposeForRuntimeRequest } from "../orchestration-v2/ExecutionPurpose.ts";
import {
  CommandId,
  MessageId,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2Subagent,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as Option from "effect/Option";
import { CommandReceiptStoreV2 } from "../orchestration-v2/CommandReceiptStore.ts";

import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { ThreadCommandExecutor } from "../orchestration-v2/ThreadCommandExecutor.ts";
import { readRetirementState } from "./retirement.ts";
import { readStopDescendants } from "./stopDescendants.ts";

const isUndeliveredKind = (request: { readonly kind: string }) =>
  request.kind === "dynamic_tool_call" || request.kind === "auth_refresh";

/** Acquires each recipient lock itself. Call outside thread locks and pass the
 * already-serialized dispatch path, which must not acquire that lock again. */
export const reconcileChildRequests = Effect.fn("childThreads.reconcileRequests")(function* <E>(
  childId: ThreadId,
  dispatch: (command: OrchestrationV2ServerCommand) => Effect.Effect<unknown, E>,
  reconcileNativeQuestion: (
    task: OrchestrationV2Subagent,
    request: OrchestrationV2RuntimeRequest,
  ) => Effect.Effect<unknown, E>,
) {
  const projections = yield* ProjectionStoreV2;
  const serialization = yield* ThreadCommandExecutor;
  const receiptsStore = yield* CommandReceiptStoreV2;
  const child = yield* projections.getThreadRecords(childId, ["runtimeRequests"]);
  if (child.runtimeRequests.every(isUndeliveredKind)) return;
  const ancestors: Array<ThreadId> = [];
  const seen = new Set<ThreadId>([childId]);
  let lineage = child.thread.lineage;
  while (lineage.relationshipToParent === "subagent" && lineage.parentThreadId !== null) {
    const parentId = lineage.parentThreadId;
    if (seen.has(parentId)) return;
    seen.add(parentId);
    const parent = yield* projections.getThreadShell(parentId);
    if (parent === null) return;
    ancestors.push(parentId);
    lineage = parent.lineage;
  }
  for (const parentId of ancestors) {
    yield* serialization
      .withLock(
        parentId,
        Effect.gen(function* () {
          const current = yield* projections.getThreadRecords(childId, ["runtimeRequests"]);
          const retirement = yield* readRetirementState(childId);
          const parent = yield* projections.getThreadRecords(parentId, ["runs", "subagents"]);
          const parentRetirement = yield* readRetirementState(parentId);
          const nativeTask = parent.subagents.find(
            (task) => task.origin === "app_owned" && task.childThreadId === childId,
          );
          for (const request of current.runtimeRequests) {
            if (isUndeliveredKind(request)) continue;
            if (nativeTask !== undefined && request.kind === "user_input") {
              yield* reconcileNativeQuestion(nativeTask, request);
              continue;
            }
            const identity = `child-request:${childId}:${request.id}:${parentId}`;
            const messageId = MessageId.make(identity);
            const pending =
              request.status === "pending" &&
              current.thread.archivedAt === null &&
              current.thread.deletedAt === null &&
              parent.thread.archivedAt === null &&
              parent.thread.deletedAt === null &&
              retirement.complete &&
              !retirement.retired;
            if (!pending || parentRetirement.retired || !parentRetirement.complete) {
              for (const run of parent.runs) {
                if (run.userMessageId === messageId && run.status === "queued") {
                  yield* dispatch({
                    type: "queued-run.cancel",
                    commandId: CommandId.make(`${identity}:cancel:${run.id}`),
                    threadId: parentId,
                    runId: run.id,
                  });
                }
              }
              continue;
            }
            const prefix = `command:${identity}:`;
            let attempt = 0;
            let accepted = false;
            while (true) {
              const receipt = yield* receiptsStore.getByCommandId(
                CommandId.make(`${prefix}${attempt}`),
              );
              if (Option.isNone(receipt)) break;
              if (receipt.value.status === "accepted") {
                accepted = true;
                break;
              }
              attempt += 1;
            }
            if (accepted) continue;
            yield* dispatch({
              purposeSource: yield* purposeForRuntimeRequest(childId, request),
              type: "message.dispatch",
              commandId: CommandId.make(`${prefix}${attempt}`),
              threadId: parentId,
              messageId,
              createdBy: "system",
              creationSource: "server",
              context: {
                version: 1,
                records: [],
                childRequest: {
                  childThreadId: childId,
                  requestId: request.id,
                  kind: request.kind === "user_input" ? "question" : "approval",
                },
              },
              attachments: [],
              deliveryIntent: "auto",
              dispatchMode: { type: "queue_after_active" },
              text: `Descendant ${childId} is waiting for ${request.kind === "user_input" ? "a question answer" : "an approval"} (${request.id}). Read it with t3_pending_request_read and respond with t3_pending_request_respond. Preserve the child's mode.`,
            });
          }
        }),
      )
      .pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Failed to deliver descendant request", { childId, parentId, cause }),
        ),
      );
  }
});

export const childRequestHistory = Effect.fn("childThreads.requestHistory")(function* () {
  const sql = yield* SqlClient.SqlClient;
  return yield* sql<{ thread_id: string }>`
      SELECT child.thread_id
      FROM (SELECT DISTINCT thread_id FROM orchestration_v2_projection_runtime_requests) history
      CROSS JOIN orchestration_v2_projection_threads child ON child.thread_id = history.thread_id
      WHERE child.deleted_at IS NULL AND json_valid(child.payload_json)
        AND json_extract(child.payload_json, '$.lineage.relationshipToParent') = 'subagent'
    `;
});

export const reconcilePendingChildRequests = Effect.fn("childThreads.reconcilePendingRequests")(
  function* <E>(
    dispatch: (command: OrchestrationV2ServerCommand) => Effect.Effect<unknown, E>,
    reconcileNativeQuestion: (
      task: OrchestrationV2Subagent,
      request: OrchestrationV2RuntimeRequest,
    ) => Effect.Effect<unknown, E>,
  ) {
    const children = yield* childRequestHistory();
    for (const child of children)
      yield* reconcileChildRequests(
        ThreadId.make(child.thread_id),
        dispatch,
        reconcileNativeQuestion,
      );
  },
);

/** Stop and resume change retirement only for this thread and its descendants. */
export const reconcileSubtreeChildRequests = Effect.fn("childThreads.reconcileSubtreeRequests")(
  function* <E>(
    threadId: ThreadId,
    dispatch: (command: OrchestrationV2ServerCommand) => Effect.Effect<unknown, E>,
    reconcileNativeQuestion: (
      task: OrchestrationV2Subagent,
      request: OrchestrationV2RuntimeRequest,
    ) => Effect.Effect<unknown, E>,
  ) {
    const projections = yield* ProjectionStoreV2;
    const snapshot = yield* projections.getShellSnapshot();
    const descendants = yield* readStopDescendants(
      threadId,
      [...snapshot.threads, ...snapshot.archivedThreads],
      (id) =>
        projections
          .getThread(id)
          .pipe(
            Effect.asSome,
            Effect.catchTags({ ProjectionStoreThreadNotFoundError: () => Effect.succeedNone }),
          ),
    );
    for (const id of [threadId, ...descendants])
      yield* reconcileChildRequests(id, dispatch, reconcileNativeQuestion);
  },
);
