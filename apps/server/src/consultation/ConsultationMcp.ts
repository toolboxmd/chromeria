import { MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  orchestratorMcpConsultNext,
  type OrchestratorMcpThreadConsultInput,
  type OrchestratorMcpThreadConsultResult,
} from "@t3tools/contracts/orchestratorMcpConsult";
import { threadOwner } from "@t3tools/contracts/people";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";

import { assertSameLink } from "../mcp/linkOrigin.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { stableCommandId } from "../mcp/OrchestratorMcpService.ts";
import {
  assertTargetWithinLimits,
  dispatchFailure,
  readCaller,
  threadNotFound,
  unavailable,
} from "../mcp/threadAccess.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { providerPromptExceedsInputLimit } from "../scheduledTaskChecks/runPrompt.ts";

/** Fork: `t3_thread_consult` (toolboxmd/chromeria#1601). */

export const CONSULT_ELSEWHERE =
  "t3_thread_consult works only from a thread on this environment, about a thread on this environment. For a thread on another machine, use t3_thread_send with its environmentId.";

const refused = (code: "invalid_request" | "thread_not_sendable", message: string) =>
  Effect.fail(new OrchestratorMcpFailure({ code, message }));

/** Only a top-level thread with a conversation can be consulted. */
const assertConsultable = (
  target: OrchestrationV2ThreadShell,
  callerId: ThreadId,
): Effect.Effect<void, OrchestratorMcpFailure> => {
  const { lineage } = target;
  const parent = lineage.parentThreadId ?? target.delegatedFrom?.threadId;
  if (target.id === callerId)
    return refused("invalid_request", "A thread cannot consult itself. Name another thread.");
  if (lineage.sideChat === true)
    return refused(
      "thread_not_sendable",
      `Thread ${target.id} is a side chat of thread ${parent}. Consult thread ${parent} instead.`,
    );
  if (
    lineage.relationshipToParent === "subagent" ||
    lineage.workflowStep === true ||
    target.delegatedFrom !== undefined
  )
    return refused(
      "thread_not_sendable",
      `Thread ${target.id} is a subagent of thread ${parent}. Consult that thread instead.`,
    );
  if (target.archivedAt !== null)
    return refused(
      "thread_not_sendable",
      `Thread ${target.id} is archived and cannot be consulted.`,
    );
  // A Spectrum transcript has messages but never a run or a provider thread.
  if (
    target.latestRunId === null &&
    target.activeProviderThreadId === null &&
    target.forkedFrom === null
  )
    return refused(
      "thread_not_sendable",
      `Thread ${target.id} has no provider conversation to consult. It has not started one, or is a Spectrum transcript.`,
    );
  return Effect.void;
};

const keyReused = (clientRequestId: string | undefined) =>
  refused(
    "invalid_request",
    `clientRequestId ${clientRequestId} was already used for a different consultation, so nothing was sent. Use a new clientRequestId.`,
  );

export const consultThread = Effect.fn("ConsultationMcp.consultThread")(function* (
  input: OrchestratorMcpThreadConsultInput,
) {
  const context = yield* readCaller();
  const { threads, limits } = context;
  const caller = context.caller;
  const scope = yield* McpInvocationContext.requireThreadScope(context.scope, "t3_thread_consult");
  if (caller === undefined) return yield* unavailable();
  const random = yield* SecureRandom.SecureRandom;
  const commandId = stableCommandId({
    scope,
    requestKey: input.clientRequestId ?? (yield* random.uuidV4()),
    operation: "thread-consult",
  });
  // A retry returns its first result, whatever the consulted thread has become since.
  if (!(yield* threads.hasAcceptedReceipt(commandId))) {
    const target = yield* threads.getThreadShell(input.threadId).pipe(Effect.mapError(unavailable));
    if (target === null || target.deletedAt !== null)
      return yield* threadNotFound(threads, scope, input.threadId, "The thread was not found.");
    yield* assertConsultable(target, caller.id);
    yield* assertTargetWithinLimits(limits, target);
    yield* assertSameLink(context, target);
    // The command refuses this too, but its stored refusal would answer a shortened retry.
    if (providerPromptExceedsInputLimit({ text: input.message }))
      return yield* refused(
        "invalid_request",
        "The message is too long for one turn after expanding quotes, so nothing was sent. Shorten it and try again.",
      );
  }
  const { runs } = yield* threads
    .getThreadRecords(caller.id, ["runs"], {
      runStatuses: ["preparing", "starting", "running", "waiting"],
    })
    .pipe(Effect.mapError(unavailable));
  const openerRun = ThreadManagement.latestActiveRun({ runs });
  if (openerRun === undefined || openerRun.rootNodeId === null)
    return yield* new OrchestratorMcpFailure({
      code: "parent_not_active",
      message: "A consultation needs an active run of the calling thread.",
    });
  const sideChatId = IdAllocator.boundedThreadId("thread:consult:", commandId);
  const messageId = MessageId.make(`message:${commandId}`);
  const { storedEvents } = yield* threads
    .dispatch({
      type: "thread.fork",
      commandId,
      sourceThreadId: input.threadId,
      targetThreadId: sideChatId,
      sourcePoint: { type: "latest_stable" },
      sideChat: true,
      title: `Consultation from ${caller.title}`,
      createdBy: "agent",
      creationSource: "mcp",
      owner: threadOwner(caller),
      initialMessage: {
        messageId,
        text: input.message,
        openerThreadId: caller.id,
        openerRunId: openerRun.id,
        openerNodeId: openerRun.rootNodeId,
      },
    })
    .pipe(Effect.mapError(dispatchFailure));
  // The key names the first request, so a replay for another thread or message is refused.
  let runId = undefined;
  let title = undefined;
  for (const { event } of storedEvents) {
    if (event.type === "thread.created") {
      if (event.payload.lineage.parentThreadId !== input.threadId)
        return yield* keyReused(input.clientRequestId);
      title = event.payload.title;
    }
    if (
      event.type === "message.updated" &&
      event.payload.id === messageId &&
      event.payload.text !== input.message
    )
      return yield* keyReused(input.clientRequestId);
    if (event.type === "run.created" && event.payload.threadId === sideChatId)
      runId ??= event.payload.id;
  }
  // With the command's events pruned, the message still names its run by order.
  if (runId === undefined || title === undefined) {
    const sideChat = yield* threads
      .getThreadRecords(sideChatId, ["runs"])
      .pipe(Effect.mapError(unavailable));
    runId ??= sideChat.runs.toSorted((a, b) => a.ordinal - b.ordinal)[0]?.id;
    title ??= sideChat.thread.title;
  }
  if (runId === undefined) return yield* unavailable();
  return {
    threadId: sideChatId,
    link: McpInvocationContext.threadLinkFor(scope, sideChatId, title),
    runId,
    consultedThreadId: input.threadId,
    next: orchestratorMcpConsultNext({ threadId: sideChatId, runId }),
  } satisfies OrchestratorMcpThreadConsultResult;
});
