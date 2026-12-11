import type { NodeId, OrchestrationV2Subagent } from "@t3tools/contracts";

/**
 * Fork (run-groups): the tasks of one Run group, every app-owned task one Run N delegation
 * started under `groupId`. Membership never changes after the group command commits.
 */
export function runGroupMembers<T extends Pick<OrchestrationV2Subagent, "origin" | "runGroupId">>(
  subagents: ReadonlyArray<T>,
  groupId: NodeId | string,
): ReadonlyArray<T> {
  return subagents.filter((task) => task.origin === "app_owned" && task.runGroupId === groupId);
}
