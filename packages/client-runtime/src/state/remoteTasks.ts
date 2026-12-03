import {
  type EnvironmentId,
  type OrchestrationV2Subagent,
  type ThreadId,
  type TurnItemId,
  WS_METHODS,
} from "@t3tools/contracts";
import type * as Atom from "effect/reactivity/Atom";
import type * as EnvironmentRegistry from "../connection/registry.ts";
import type { LinkedThreadTarget } from "../linkedThread.ts";
import type { ThreadStructureTurnItem } from "./models.ts";
import { createEnvironmentRpcCommand, createEnvironmentRpcQueryAtomFamily } from "./runtime.ts";
import type { SubagentChildTarget } from "./threadRelationships.ts";

/** Queries remain on the parent's authenticated environment; no destination profile is needed. */
export function createRemoteTaskState<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry.EnvironmentRegistry | R, E>,
) {
  const view = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "remote-tasks:view",
    tag: WS_METHODS.remoteTaskView,
  });
  const stop = createEnvironmentRpcCommand(runtime, {
    label: "remote-tasks:stop",
    tag: WS_METHODS.remoteTaskStop,
  });
  const request = createEnvironmentRpcCommand(runtime, {
    label: "remote-tasks:request",
    tag: WS_METHODS.remoteTaskRequest,
  });
  const readRequest = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "remote-tasks:read-request",
    tag: WS_METHODS.remoteTaskRequestRead,
  });
  return { view, stop, request, readRequest };
}

/** Acknowledged remote launches support the source-owned viewer. */
export function hasSourceRemoteTaskView(
  task: Pick<OrchestrationV2Subagent, "remoteChild"> | undefined,
): task is {
  remoteChild: NonNullable<OrchestrationV2Subagent["remoteChild"]> & { threadId: ThreadId };
} {
  return (
    task?.remoteChild?.threadId !== undefined && task.remoteChild.launch?.lifecycleVersion === 1
  );
}

export function findBackgroundSubagentItem(
  items: ReadonlyArray<ThreadStructureTurnItem>,
  taskId: string,
  itemId?: TurnItemId,
) {
  return items.findLast(
    (item): item is Extract<ThreadStructureTurnItem, { type: "subagent" }> =>
      item.type === "subagent" &&
      (itemId === undefined
        ? item.subagentId === taskId || (item.nativeItemRef?.nativeId || item.id) === taskId
        : item.id === itemId),
  );
}

export function resolveSubagentOpen(
  target: SubagentChildTarget | null,
  remoteChild: OrchestrationV2Subagent["remoteChild"],
  sourceEnvironmentId: EnvironmentId | undefined,
  isConnected: (id: EnvironmentId) => boolean,
):
  | { readonly kind: "direct"; readonly target: SubagentChildTarget }
  | { readonly kind: "source" }
  | { readonly kind: "linked"; readonly target: Omit<LinkedThreadTarget, "title"> }
  | null {
  if (
    target !== null &&
    (target.environmentId === null ||
      target.environmentId === sourceEnvironmentId ||
      isConnected(target.environmentId))
  ) {
    return { kind: "direct", target };
  }
  if (sourceEnvironmentId !== undefined && hasSourceRemoteTaskView({ remoteChild })) {
    return { kind: "source" };
  }
  if (
    sourceEnvironmentId !== undefined &&
    remoteChild?.threadId !== undefined &&
    remoteChild.environmentId !== sourceEnvironmentId
  ) {
    return {
      kind: "linked",
      target: {
        viaEnvironmentId: sourceEnvironmentId,
        environmentId: remoteChild.environmentId,
        threadId: remoteChild.threadId,
        label: remoteChild.label,
      },
    };
  }
  return null;
}
