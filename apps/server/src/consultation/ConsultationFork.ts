import type { OrchestrationMessageContext } from "@t3tools/contracts/composerContext";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderTurnId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { ConsultationMark } from "@t3tools/contracts/consultation";
import type * as DateTime from "effect/DateTime";

/** Fork: one `thread.fork` commits a whole consultation (toolboxmd/chromeria#1601). */

type ForkCommand = Extract<OrchestrationV2Command, { readonly type: "thread.fork" }>;
type MessageCommand = Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>;

/** The first message as its own dispatch, or undefined for an ordinary fork. */
export function consultationFirstMessage(command: ForkCommand): MessageCommand | undefined {
  if (command.initialMessage === undefined) return undefined;
  return {
    type: "message.dispatch",
    commandId: command.commandId,
    threadId: command.targetThreadId,
    messageId: command.initialMessage.messageId,
    text: command.initialMessage.text,
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: command.createdBy,
    creationSource: command.creationSource,
    senderThreadId: command.initialMessage.openerThreadId,
  };
}

/** Marks what the opener sends to its consultation, so every prompt path adds the instruction. */
export function withConsultationContext<
  C extends {
    readonly context?: OrchestrationMessageContext | undefined;
    readonly senderThreadId?: ThreadId | undefined;
  },
>(message: C, thread: Pick<OrchestrationV2AppThread, "lineage">): C {
  // Only an agent's message has a sender, so a client cannot claim an agreement.
  if (message.context?.agreement !== undefined && message.senderThreadId === undefined) {
    const { agreement: _claimed, ...context } = message.context;
    return withConsultationContext({ ...message, context }, thread);
  }
  const opener = thread.lineage.consultation?.openerThreadId;
  if (opener !== undefined && message.senderThreadId === opener) {
    return {
      ...message,
      context: { version: 1, records: [], ...message.context, consultation: true },
    };
  }
  if (message.context?.consultation === undefined) return message;
  const { consultation: _claimed, ...context } = message.context;
  return { ...message, context };
}

/** The opener's line, built from the pending fork: its target is not stored yet. */
export function consultationTurnItem(input: {
  readonly id: TurnItemId;
  readonly openerRun: OrchestrationV2Run;
  readonly openerProviderTurnId: ProviderTurnId | null;
  readonly ordinal: number;
  readonly consulted: Pick<OrchestrationV2AppThread, "id" | "title">;
  readonly target: OrchestrationV2AppThread;
  readonly targetRun: OrchestrationV2Run;
  readonly now: DateTime.Utc;
}): Extract<OrchestrationV2TurnItem, { readonly type: "thread_created" }> {
  const { openerRun, now } = input;
  return {
    id: input.id,
    threadId: openerRun.threadId,
    runId: openerRun.id,
    nodeId: openerRun.rootNodeId,
    providerThreadId: openerRun.providerThreadId,
    providerTurnId: input.openerProviderTurnId,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    status: "completed",
    title: input.consulted.title,
    startedAt: now,
    completedAt: now,
    updatedAt: now,
    type: "thread_created",
    targetThreadId: input.target.id,
    targetRunId: input.targetRun.id,
    targetProviderInstanceId: input.targetRun.modelSelection.instanceId,
    targetModel: input.targetRun.modelSelection.model,
    consultation: { threadId: input.consulted.id },
  };
}

type ConsultationItem = Extract<OrchestrationV2TurnItem, { readonly type: "thread_created" }> & {
  readonly consultation: ConsultationMark;
};

/** The opener's line for one consultation. It outlives the side chat. */
export const findConsultationItem = (
  items: ReadonlyArray<OrchestrationV2TurnItem>,
  consultationThreadId: ThreadId,
): ConsultationItem | undefined =>
  items.find(
    (item): item is ConsultationItem =>
      item.type === "thread_created" &&
      item.consultation !== undefined &&
      item.targetThreadId === consultationThreadId,
  );

/** The side chat and the run its first message started, from the events not yet committed. */
export function pendingConsultation(
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  targetThreadId: ThreadId,
):
  | { readonly target: OrchestrationV2AppThread; readonly targetRun: OrchestrationV2Run }
  | undefined {
  let target: OrchestrationV2AppThread | undefined;
  let targetRun: OrchestrationV2Run | undefined;
  for (const event of events) {
    if (event.threadId !== targetThreadId) continue;
    if (event.type === "thread.created") target = event.payload;
    else if (event.type === "run.created") targetRun = event.payload;
  }
  return target === undefined || targetRun === undefined ? undefined : { target, targetRun };
}

/**
 * A parent's lock comes before its children's, so listed threads lock before the ones inside them,
 * and equals lock by id. The side chat itself always locks last.
 */
export function consultationLockOrder(
  consultedThreadId: ThreadId,
  opener: { readonly id: ThreadId; readonly listed: boolean },
): ReadonlyArray<ThreadId> {
  if (opener.id === consultedThreadId) return [consultedThreadId];
  return opener.listed && opener.id < consultedThreadId
    ? [opener.id, consultedThreadId]
    : [consultedThreadId, opener.id];
}
