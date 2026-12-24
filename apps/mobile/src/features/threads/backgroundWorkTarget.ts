import { resolveSubagentOpen } from "@t3tools/client-runtime/state/remote-tasks";
import type { PendingBackgroundWorkItem } from "@t3tools/client-runtime/state/thread-execution";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";

import type { SubagentThreadTarget } from "./threadAgentsPresentation";

/**
 * Where a background work item's thread opens: here for a local child, in the remote child's own
 * environment when this app is connected there, else read-only through this environment's link.
 */
export function backgroundWorkThreadTarget(
  item: Pick<PendingBackgroundWorkItem, "childThreadId" | "childEnvironmentId">,
  environmentId: EnvironmentId,
  ownConnection: (environmentId: EnvironmentId) => { readonly connected: boolean } | undefined,
  /** The label of `environmentId`'s link to the given environment, when it has one. */
  linkLabel: (environmentId: EnvironmentId) => string | undefined,
): SubagentThreadTarget | null {
  if (item.childThreadId === undefined) return null;
  const target = {
    environmentId: item.childEnvironmentId ?? environmentId,
    threadId: item.childThreadId,
  };
  const label = linkLabel(target.environmentId);
  const route = resolveSubagentOpen(
    target,
    label === undefined ? undefined : { ...target, label },
    environmentId,
    (id) => ownConnection(id)?.connected === true,
  );
  if (route?.kind === "direct") return target;
  if (route?.kind === "linked")
    return {
      ...target,
      linked: { viaEnvironmentId: route.target.viaEnvironmentId, label: route.target.label },
    };
  return null;
}

/** The remote children's environments this app is not connected to, whose link names a read needs. */
export function backgroundWorkLinkTargets(
  items: ReadonlyArray<Pick<PendingBackgroundWorkItem, "childThreadId" | "childEnvironmentId">>,
  ownConnection: (environmentId: EnvironmentId) => { readonly connected: boolean } | undefined,
): EnvironmentId[] {
  return items.flatMap((item) =>
    item.childThreadId !== undefined &&
    item.childEnvironmentId !== undefined &&
    ownConnection(item.childEnvironmentId)?.connected !== true
      ? [item.childEnvironmentId]
      : [],
  );
}
