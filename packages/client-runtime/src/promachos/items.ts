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
      return item.mcpSignIn !== undefined && item.providerThreadId !== null ? "keep" : "notice";
    case "compaction":
      return item.status === "failed" ? "keep" : "notice";
    case "subagent":
    case "handoff":
    case "notification":
    case "fork":
      return "notice";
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
