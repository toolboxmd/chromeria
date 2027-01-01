import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";

/** Fork: a consultation's own messages. Copied history has no message rows (toolboxmd/chromeria#1601). */
export function consultationMessageCount(
  projection: Pick<OrchestrationV2ThreadProjection, "messages" | "runs">,
  isSilentPrompt: (message: OrchestrationV2ConversationMessage) => boolean,
): number {
  const rolledBack = new Set(
    projection.runs.flatMap((run) => (run.status === "rolled_back" ? [run.id] : [])),
  );
  return projection.messages.filter(
    (message) =>
      message.role !== "system" &&
      message.notification === undefined &&
      !(message.runId !== null && rolledBack.has(message.runId)) &&
      !isSilentPrompt(message),
  ).length;
}
