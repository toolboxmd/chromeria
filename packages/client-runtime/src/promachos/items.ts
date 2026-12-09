import type { OrchestrationV2TurnItem } from "@t3tools/contracts";

export type PromachosTurnItemDisposition = "keep" | "notice" | "hide";

/**
 * Exhaustive classification of every V2 turn item for Promachos mode.
 * Adding a new turn item variant forces a deliberate choice here instead of silent dropping.
 */
export function promachosTurnItemDisposition(
  item: OrchestrationV2TurnItem,
): PromachosTurnItemDisposition {
  switch (item.type) {
    case "user_message":
    case "assistant_message":
    case "proposed_plan":
    case "secret_request":
    case "feedback_request":
    case "handoff_request":
    case "link_request":
    case "error":
    case "run_interrupt_result":
    case "thread_created":
      return "keep";
    case "system_notice":
      if (item.mcpSignIn !== undefined && item.providerThreadId !== null) return "keep";
      return item.level === "warning" || item.level === "error" ? "notice" : "hide";
    case "compaction":
      return item.status === "failed" ? "keep" : "hide";
    case "handoff":
    case "fork":
      return "notice";
    case "subagent":
    case "notification":
    case "reasoning":
    case "todo_list":
    case "user_input_request":
    case "file_change":
    case "command_execution":
    case "file_search":
    case "web_search":
    case "approval_request":
    case "checkpoint":
    case "run_interrupt_request":
    case "dynamic_tool":
      return "hide";
    default: {
      const exhaustive: never = item;
      return exhaustive;
    }
  }
}

// A pause this long starts a new group under its own time line.
const TIME_GAP_MS = 60 * 60 * 1000;

/** Whether a row at `atMs` starts a new group: after a long pause, or on a new local calendar day. */
export function promachosStartsTimeGroup(lastAtMs: number, atMs: number): boolean {
  if (atMs - lastAtMs >= TIME_GAP_MS) return true;
  if (!Number.isFinite(lastAtMs)) return false;
  // @effect-diagnostics-next-line globalDate:off -- the device's local calendar, outside any Effect.
  return new Date(lastAtMs).toDateString() !== new Date(atMs).toDateString();
}
