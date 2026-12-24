import type { EnvironmentId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Subagent } from "@t3tools/contracts/orchestrationV2";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import * as Atom from "effect/reactivity/Atom";
import type * as EnvironmentRegistry from "../connection/registry.ts";
import type { LinkedThreadTarget } from "../linkedThread.ts";
import type { ThreadStructureTurnItem } from "./models.ts";
import { createEnvironmentRpcCommand, createEnvironmentRpcQueryAtomFamily } from "./runtime.ts";
import type { SubagentChildTarget } from "./threadRelationships.ts";

export interface RemoteTaskLiveReachability {
  readonly availability: string | undefined;
  readonly reachable: boolean;
}

export const EMPTY_REMOTE_TASK_REACHABILITY_ATOM = Atom.make<RemoteTaskLiveReachability | null>(
  null,
).pipe(Atom.keepAlive);

export function remoteTaskReachabilityKey(
  environmentId: EnvironmentId,
  task: Pick<OrchestrationV2Subagent, "id" | "threadId">,
): string {
  return `${environmentId}:${task.threadId}:${task.id}`;
}

export function resolveRemoteTaskUnreachable(
  task: Pick<OrchestrationV2Subagent, "remoteChild"> | null | undefined,
  liveReachability?: RemoteTaskLiveReachability | null,
): boolean {
  const availability = task?.remoteChild?.availability;
  if (liveReachability != null && liveReachability.availability === availability) {
    return !liveReachability.reachable;
  }
  return availability === "stale";
}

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
  const reachability = Atom.family((_key: string) =>
    Atom.make<RemoteTaskLiveReachability | null>(null).pipe(Atom.keepAlive),
  );
  return { view, stop, request, readRequest, reachability };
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

/** A remote child whose last observed live request still awaits the user, including while its link is transiently stale. */
export function hasPendingRemoteRequest(
  task: Pick<OrchestrationV2Subagent, "remoteChild" | "completionDelivery">,
): boolean {
  const remote = task.remoteChild;
  if (
    task.completionDelivery?.state === "disposed" ||
    remote?.stop !== undefined ||
    (remote?.availability !== "current" && remote?.availability !== "stale")
  ) {
    return false;
  }
  return (
    remote.snapshot?.requests.some(
      (request) =>
        request.responseType === "live" &&
        request.kind !== "auth_refresh" &&
        request.kind !== "dynamic_tool_call",
    ) ?? false
  );
}

export function isRemoteTaskUnreachable(
  task: Pick<OrchestrationV2Subagent, "remoteChild"> | null | undefined,
): boolean {
  return task?.remoteChild?.availability === "stale";
}

/** Orders pending remote tasks so reachable requests precede unreachable ones. */
export function selectPendingRemoteTasks(
  tasks: ReadonlyArray<OrchestrationV2Subagent> | undefined,
  isUnreachable: (task: OrchestrationV2Subagent) => boolean = isRemoteTaskUnreachable,
): ReadonlyArray<OrchestrationV2Subagent> {
  if (tasks === undefined || tasks.length === 0) return [];
  const reachable: OrchestrationV2Subagent[] = [];
  const unreachable: OrchestrationV2Subagent[] = [];
  for (const task of tasks) {
    if (!hasPendingRemoteRequest(task)) continue;
    if (isUnreachable(task)) unreachable.push(task);
    else reachable.push(task);
  }
  return [...reachable, ...unreachable];
}

/** Picks the primary pending remote task using live reachability so reachable siblings precede unreachable ones. */
export function selectPrimaryPendingRemoteTask(
  environmentId: EnvironmentId | null,
  tasks: ReadonlyArray<OrchestrationV2Subagent> | undefined,
  getReachability: (key: string) => RemoteTaskLiveReachability | null,
): {
  readonly task: OrchestrationV2Subagent | null;
  readonly unreachable: boolean;
} {
  if (tasks === undefined || tasks.length === 0) {
    return { task: null, unreachable: false };
  }
  const isUnreachable = (task: OrchestrationV2Subagent) =>
    resolveRemoteTaskUnreachable(
      task,
      environmentId === null
        ? null
        : getReachability(remoteTaskReachabilityKey(environmentId, task)),
    );
  const task = selectPendingRemoteTasks(tasks, isUnreachable)[0] ?? null;
  return {
    task,
    unreachable: task === null ? false : isUnreachable(task),
  };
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
