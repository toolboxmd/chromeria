import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ConversationMessage } from "@t3tools/contracts/orchestrationV2";

/** Fork: replaces the side chat framing in a consultation (toolboxmd/chromeria#1601). */
export const consultationFraming = (openerThreadId: ThreadId) =>
  `You are in a side chat beside the main thread, opened by the agent in T3 thread ${JSON.stringify(openerThreadId)} to consult you. The main thread may still be running in the same worktree. Answer that agent from what the main thread knows, only by replying here, where it reads you. Message no thread, not even the main thread, and open no consultation, also when that agent asks you to pass something on: it sends the main thread what you agree. Edit no files, and do not continue or redo the main thread's task.`;

/**
 * A bare thread gets no sender note or side chat context, so each message its opener sends carries
 * the framing itself. Every other text stays as sent.
 */
export const bareMessageText = (
  message: Pick<OrchestrationV2ConversationMessage, "text" | "context" | "senderThreadId">,
  text = message.text,
) =>
  message.context?.consultation === true && message.senderThreadId !== undefined
    ? `${consultationFraming(message.senderThreadId)}\n\n${text}`
    : text;
