import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2SubagentFailure,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { resolveT3McpToolId } from "@t3tools/shared/t3McpToolPresentation";

const stampFailures = (failures: ReadonlyArray<OrchestrationV2SubagentFailure>, sequence: number) =>
  failures.map((failure) => (failure.sequence === undefined ? { ...failure, sequence } : failure));

/** The writes a red failure line orders: replies, status lines, and failed commands or tasks. */
function ordersFailures(item: OrchestrationV2TurnItem): boolean {
  switch (item.type) {
    case "assistant_message":
      return true;
    case "dynamic_tool":
      return resolveT3McpToolId(item.toolName) === "send_to_user";
    case "command_execution":
    case "subagent":
      return item.status === "failed";
    default:
      return false;
  }
}

/**
 * Replies and status lines keep the sequence of their first write: one the agent began before a
 * failure never answers it, however it later grows, completes or is cut. A failed command or task
 * row moves only when it becomes failed.
 */
function keepsStoredSequence(
  stored: OrchestrationV2TurnItem,
  next: OrchestrationV2TurnItem,
): boolean {
  switch (next.type) {
    case "assistant_message":
    case "dynamic_tool":
      return true;
    default:
      return stored.status === next.status;
  }
}

/**
 * Fork (promachos-mode): stamps an event with the store-wide sequence it is written at, for red
 * failure lines to order failures and reports without wall clocks. A reply or status line keeps
 * its first write, a failed command or task row the write that failed it; a task's failure and a pull request wake keep the batch they were first written in, so a
 * record and its row agree. A fork keeps its source's values.
 */
export function withWriteSequence(
  event: OrchestrationV2DomainEvent,
  sequence: number,
  batchSequence: number,
  /** The item's stored row, for a turn-item write. */
  stored?: OrchestrationV2TurnItem,
): OrchestrationV2DomainEvent {
  switch (event.type) {
    case "turn-item.updated": {
      let payload = event.payload;
      if (payload.type === "subagent" && payload.failures !== undefined) {
        payload = { ...payload, failures: stampFailures(payload.failures, batchSequence) };
      }
      if (
        payload.type === "notification" &&
        payload.source.kind === "monitor" &&
        payload.source.pullRequest !== undefined &&
        payload.sequence === undefined
      ) {
        payload = { ...payload, sequence: batchSequence };
      }
      if (ordersFailures(payload)) {
        const kept =
          stored?.writeSequence !== undefined && keepsStoredSequence(stored, payload)
            ? stored.writeSequence
            : sequence;
        payload = { ...payload, writeSequence: kept };
      }
      return payload === event.payload ? event : { ...event, payload };
    }
    case "subagent.updated":
      return event.payload.failures === undefined
        ? event
        : {
            ...event,
            payload: {
              ...event.payload,
              failures: stampFailures(event.payload.failures, batchSequence),
            },
          };
    case "thread.pull-request-failures-recorded":
      return {
        ...event,
        payload: {
          ...event.payload,
          added: event.payload.added.map((failure) =>
            failure.sequence === undefined ? { ...failure, sequence: batchSequence } : failure,
          ),
        },
      };
    case "message.updated": {
      const notification = event.payload.notification;
      return notification === undefined ||
        notification.sequence !== undefined ||
        notification.source.kind !== "monitor" ||
        notification.source.pullRequest === undefined
        ? event
        : {
            ...event,
            payload: {
              ...event.payload,
              notification: { ...notification, sequence: batchSequence },
            },
          };
    }
    default:
      return event;
  }
}
