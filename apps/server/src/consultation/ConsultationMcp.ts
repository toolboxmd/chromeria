import { CommandId, MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { agreementMessageText } from "@t3tools/contracts/consultation";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpFailure,
  type OrchestratorMcpThreadSendInput,
  type OrchestratorMcpThreadSendResult,
} from "@t3tools/contracts/orchestratorMcp";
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
import {
  isThreadManagementError,
  stableCommandId,
  threadManagementFailure,
} from "../mcp/OrchestratorMcpService.ts";
import {
  assertTargetWithinLimits,
  dispatchFailure,
  readCaller,
  threadNotFound,
  unavailable,
} from "../mcp/threadAccess.ts";
import { withVisibleDel } from "../orchestration-v2/ContextHandoffDelivery.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { providerPromptExceedsInputLimit } from "../scheduledTaskChecks/runPrompt.ts";
import { findConsultationItem } from "./ConsultationFork.ts";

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

/** Only an agent at work opens a consultation or sends its agreement. */
const requireOpenerRun = Effect.fn("ConsultationMcp.requireOpenerRun")(function* (
  threads: ThreadManagement.ThreadManagementService["Service"],
  callerId: ThreadId,
) {
  const { runs } = yield* threads
    .getThreadRecords(callerId, ["runs"], {
      runStatuses: ["preparing", "starting", "running", "waiting"],
    })
    .pipe(Effect.mapError(unavailable));
  const run = ThreadManagement.latestActiveRun({ runs });
  if (run === undefined || run.rootNodeId === null)
    return yield* new OrchestratorMcpFailure({
      code: "parent_not_active",
      message: "A consultation needs an active run of the calling thread.",
    });
  return { id: run.id, rootNodeId: run.rootNodeId };
});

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
  const openerRun = yield* requireOpenerRun(threads, caller.id);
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
    link: McpInvocationContext.threadLinkFor(scope, sideChatId, withVisibleDel(title)),
    runId,
    consultedThreadId: input.threadId,
    next: orchestratorMcpConsultNext({ threadId: sideChatId, runId }, input.threadId),
  } satisfies OrchestratorMcpThreadConsultResult;
});

export const AGREEMENT_ELSEWHERE =
  "consultationThreadId works only from the thread that opened the consultation, to a thread on this environment.";

/** Fork: `t3_thread_send` with `consultationThreadId` (toolboxmd/chromeria#1602). */
export const sendAgreement = Effect.fn("ConsultationMcp.sendAgreement")(function* (
  input: OrchestratorMcpThreadSendInput,
  consultationThreadId: ThreadId,
) {
  const context = yield* readCaller();
  const { threads, limits, caller } = context;
  const scope = yield* McpInvocationContext.requireThreadScope(context.scope, "t3_thread_send");
  if (caller === undefined) return yield* unavailable();
  // The caller's own line proves that it opened the consultation, and outlives the side chat.
  const readItem = threads
    .getThreadRecords(caller.id, ["turnItems"], { turnItemTypes: ["thread_created"] })
    .pipe(
      Effect.mapError(unavailable),
      Effect.map(({ turnItems }) => findConsultationItem(turnItems, consultationThreadId)),
    );
  let item = yield* readItem;
  if (item === undefined)
    return yield* refused(
      "invalid_request",
      `This thread opened no consultation ${consultationThreadId}. Pass the threadId that t3_thread_consult returned.`,
    );
  if (item.consultation.threadId !== input.threadId)
    return yield* refused(
      "invalid_request",
      `An agreement goes to the consulted thread. Pass threadId ${item.consultation.threadId}.`,
    );
  yield* requireOpenerRun(threads, caller.id);
  const messageId = MessageId.make(`message:agreement:${consultationThreadId}`);
  const text = agreementMessageText(input.message);
  // A retry returns its first result, whatever the consulted thread has become since.
  if (item.consultation.agreement === undefined) {
    const target = yield* threads.getThreadShell(input.threadId).pipe(Effect.mapError(unavailable));
    if (target === null || target.deletedAt !== null)
      return yield* threadNotFound(threads, scope, input.threadId, "The thread was not found.");
    yield* assertTargetWithinLimits(limits, target);
    yield* assertSameLink(context, target);
    // The command refuses this too, but its stored refusal would answer a shortened retry.
    if (providerPromptExceedsInputLimit({ text }))
      return yield* refused(
        "invalid_request",
        "The message is too long for one turn after expanding quotes, so nothing was sent. Shorten it and try again.",
      );
    // The consultation is the key. A stored refusal sent nothing, so the next attempt may.
    const send = (attempt: number): ReturnType<typeof threads.sendToThread> =>
      threads
        .sendToThread({
          projectId: target.projectId,
          commandId: CommandId.make(`command:agreement:${consultationThreadId}:${attempt}`),
          threadId: target.id,
          messageId,
          senderThreadId: caller.id,
          agreement: { consultationThreadId, askingTitle: caller.title },
          text,
          attachments: [],
          mode: "queue",
          purposeIntent: input.purposeIntent,
          ...(input.freshContext ? { freshContext: true } : {}),
          ...(input.outputSchema === undefined ? {} : { outputSchema: input.outputSchema }),
          createdBy: "agent",
          creationSource: "mcp",
        })
        .pipe(
          Effect.catchTags({
            OrchestratorCommandPreviouslyRejectedError: () => send(attempt + 1),
          }),
        );
    yield* send(0).pipe(
      Effect.mapError((error) =>
        isThreadManagementError(error) ? threadManagementFailure(error) : dispatchFailure(error),
      ),
    );
    item = yield* readItem;
  }
  const agreement = item?.consultation.agreement;
  if (item === undefined || agreement === undefined) return yield* unavailable();
  const { messages } = yield* threads
    .getThreadRecords(input.threadId, ["messages"], { messageIds: [messageId] })
    .pipe(Effect.mapError(unavailable));
  const sent = messages.find((message) => message.id === messageId);
  if (sent !== undefined && sent.text !== text)
    return yield* refused(
      "invalid_request",
      "This consultation already sent a different agreement, so nothing was sent. Open a new consultation to agree on something else.",
    );
  return {
    threadId: input.threadId,
    link: McpInvocationContext.threadLinkFor(
      scope,
      input.threadId,
      withVisibleDel(item.title ?? input.threadId),
    ),
    messageId,
    runId: agreement.runId,
    status: agreement.delivery === "queued" ? ("queued" as const) : ("starting" as const),
    delivery: agreement.delivery,
  } satisfies OrchestratorMcpThreadSendResult;
});
