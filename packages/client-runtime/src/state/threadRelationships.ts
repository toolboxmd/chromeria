import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2Subagent,
  orchestrationV2SubagentDisplayStatus,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderRequestKind } from "@t3tools/contracts/providerPolicy";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";
import { mSource, msg } from "gt-i18n";
import type { M } from "gt-i18n";

const isApprovalRequestKind = Schema.is(ProviderRequestKind);

import type { ThreadStructure } from "./models.ts";

export type ThreadRelationshipKind = "parent" | "fork" | "subagent" | "transfer";

export interface ThreadRelationshipNode {
  readonly threadId: ThreadId;
  readonly thread: OrchestrationV2ThreadShell | null;
  readonly missing: boolean;
  /** The linked environment this thread runs in, when it is not the local one. */
  readonly environmentId: EnvironmentId | null;
}

export interface ThreadRelationshipEdge {
  readonly sourceThreadId: ThreadId;
  /** Set when the source runs in a linked environment instead of locally. */
  readonly sourceEnvironmentId: EnvironmentId | null;
  readonly targetThreadId: ThreadId;
  readonly kind: ThreadRelationshipKind;
  readonly status: string | null;
  /** Set when the target runs in a linked environment instead of locally. */
  readonly targetEnvironmentId: EnvironmentId | null;
}

/**
 * Identity of one graph node. Thread ids are only unique inside one
 * environment (a copied database replays the same ids on another machine),
 * so a remote thread is keyed by its environment as well. A local thread
 * keys by its bare thread id.
 */
export function threadRelationshipNodeKey(
  threadId: ThreadId,
  environmentId: EnvironmentId | null,
): string {
  return environmentId === null ? threadId : `${environmentId}\u001f${threadId}`;
}

export function getThreadRelationshipNode(
  graph: ThreadRelationshipGraph,
  threadId: ThreadId,
  environmentId: EnvironmentId | null = null,
): ThreadRelationshipNode | undefined {
  return graph.nodes.get(threadRelationshipNodeKey(threadId, environmentId));
}

export interface SubagentChildTarget {
  readonly threadId: ThreadId;
  /** The linked environment the child runs in; null for a local child thread. */
  readonly environmentId: EnvironmentId | null;
}

/**
 * Where a subagent's work can be opened. A task delegated to a linked
 * environment has no local `childThreadId`; its thread lives in
 * `remoteChild` once the launch there is attached. Before that there is
 * nothing to open yet.
 */
export function subagentChildTarget(
  subagent: Pick<OrchestrationV2Subagent, "childThreadId" | "remoteChild">,
): SubagentChildTarget | null {
  if (subagent.childThreadId !== null) {
    return { threadId: subagent.childThreadId, environmentId: null };
  }
  const remoteChild = subagent.remoteChild;
  if (remoteChild?.threadId === undefined) return null;
  return { threadId: remoteChild.threadId, environmentId: remoteChild.environmentId };
}

export interface ThreadRelationshipGraph {
  /** Keyed by `threadRelationshipNodeKey`, not by bare thread id. */
  readonly nodes: ReadonlyMap<string, ThreadRelationshipNode>;
  readonly edges: ReadonlyArray<ThreadRelationshipEdge>;
}

export interface ThreadRelationshipWalkRow {
  readonly threadId: ThreadId;
  /** The linked environment this related thread runs in; null when local. */
  readonly environmentId: EnvironmentId | null;
  readonly fromThreadId: ThreadId;
  readonly depth: number;
  readonly edge: ThreadRelationshipEdge;
}

export function resolveMergeBackTargetThreadId(
  projection: Pick<ThreadStructure, "thread"> | null,
): ThreadId | null {
  if (projection?.thread.lineage.relationshipToParent !== "fork") return null;
  return projection.thread.forkedFrom?.type === "run"
    ? projection.thread.forkedFrom.threadId
    : projection.thread.lineage.parentThreadId;
}

function edgeKey(edge: ThreadRelationshipEdge): string {
  return `${threadRelationshipNodeKey(edge.sourceThreadId, edge.sourceEnvironmentId)}\u001f${threadRelationshipNodeKey(edge.targetThreadId, edge.targetEnvironmentId)}\u001f${edge.kind}`;
}

/** A shell, or a shell tagged with the linked environment it came from. */
export type ThreadRelationshipShellInput =
  | OrchestrationV2ThreadShell
  | {
      readonly shell: OrchestrationV2ThreadShell;
      readonly environmentId: EnvironmentId;
    };

function scopedShell(entry: ThreadRelationshipShellInput): {
  readonly shell: OrchestrationV2ThreadShell;
  readonly environmentId: EnvironmentId | null;
} {
  return "shell" in entry ? entry : { shell: entry, environmentId: null };
}

export function selectLatestSubagentsByChildThread<
  Subagent extends {
    readonly childThreadId: ThreadId | null;
    readonly status: Parameters<typeof isOrchestrationV2WorkActive>[0];
    readonly startedAt: DateTime.Utc | null;
    readonly updatedAt: DateTime.Utc;
  },
>(subagents: ReadonlyArray<Subagent>): Map<ThreadId, Subagent> {
  // A queued follow-up is stamped startedAt while still pending; only its status says it waits.
  const isRunning = (subagent: Subagent) =>
    subagent.status !== "pending" && isOrchestrationV2WorkActive(subagent.status);
  const orderMs = (subagent: Subagent) =>
    DateTime.toEpochMillis(subagent.startedAt ?? subagent.updatedAt);
  const latestByChildId = new Map<ThreadId, Subagent>();
  for (const subagent of subagents) {
    if (subagent.childThreadId === null) continue;
    const previous = latestByChildId.get(subagent.childThreadId);
    if (previous === undefined) {
      latestByChildId.set(subagent.childThreadId, subagent);
      continue;
    }
    const previousRunning = isRunning(previous);
    const nextRunning = isRunning(subagent);
    if (previousRunning && !nextRunning) continue;
    if ((!previousRunning && nextRunning) || orderMs(subagent) >= orderMs(previous)) {
      latestByChildId.set(subagent.childThreadId, subagent);
    }
  }
  return latestByChildId;
}

export function deriveThreadRelationshipGraph(input: {
  readonly threads: ReadonlyArray<ThreadRelationshipShellInput>;
  readonly projection: Pick<ThreadStructure, "thread" | "subagents" | "contextTransfers"> | null;
}): ThreadRelationshipGraph {
  const threadsByKey = new Map<
    string,
    { readonly shell: OrchestrationV2ThreadShell; readonly environmentId: EnvironmentId | null }
  >();
  for (const entry of input.threads) {
    const scoped = scopedShell(entry);
    const key = threadRelationshipNodeKey(scoped.shell.id, scoped.environmentId);
    // Callers order shells from most to least authoritative. In particular,
    // live shells precede archived snapshots, which may still contain a stale
    // copy during archive refresh.
    if (!threadsByKey.has(key)) {
      threadsByKey.set(key, scoped);
    }
  }
  const threads = [...threadsByKey.values()];
  const nodes = new Map<string, ThreadRelationshipNode>(
    threads.map(({ shell, environmentId }) => [
      threadRelationshipNodeKey(shell.id, environmentId),
      { threadId: shell.id, thread: shell, missing: false, environmentId },
    ]),
  );
  const edgesByKey = new Map<string, ThreadRelationshipEdge>();
  const ensureNode = (threadId: ThreadId, environmentId: EnvironmentId | null = null) => {
    const key = threadRelationshipNodeKey(threadId, environmentId);
    if (!nodes.has(key)) {
      nodes.set(key, { threadId, thread: null, missing: true, environmentId });
    }
  };
  const addEdge = (edge: ThreadRelationshipEdge) => {
    ensureNode(edge.sourceThreadId, edge.sourceEnvironmentId);
    ensureNode(edge.targetThreadId, edge.targetEnvironmentId);
    edgesByKey.set(
      edgeKey(edge),
      edge.kind === "subagent" && edge.status === "rolled_back"
        ? { ...edge, status: "interrupted" }
        : edge,
    );
  };

  const selectedThread = input.projection?.thread;
  const lineageThreads =
    selectedThread !== undefined &&
    !threadsByKey.has(threadRelationshipNodeKey(selectedThread.id, null))
      ? [
          ...threads,
          {
            shell: { ...selectedThread, activityRunStatus: null, status: null },
            environmentId: null,
          },
        ]
      : threads;
  for (const { shell: thread, environmentId } of lineageThreads) {
    const parentThreadId =
      thread.forkedFrom?.type === "run"
        ? thread.forkedFrom.threadId
        : thread.lineage.parentThreadId;
    if (parentThreadId === null) continue;
    addEdge({
      sourceThreadId: parentThreadId,
      // Lineage is recorded inside one environment, so the parent of a
      // scoped shell lives in that same environment.
      sourceEnvironmentId: environmentId,
      targetThreadId: thread.id,
      kind: thread.lineage.relationshipToParent === "subagent" ? "subagent" : "fork",
      status: threadRelationshipLiveStatus(thread) ?? thread.activityRunStatus ?? thread.status,
      targetEnvironmentId: environmentId,
    });
  }

  if (input.projection !== null) {
    const ownerThreadId = input.projection.thread.id;
    const latestLocal = new Set(
      selectLatestSubagentsByChildThread(input.projection.subagents).values(),
    );
    for (const subagent of input.projection.subagents) {
      if (subagent.childThreadId !== null && !latestLocal.has(subagent)) continue;
      const target = subagentChildTarget(subagent);
      if (target === null) continue;
      const child = threadsByKey.get(
        threadRelationshipNodeKey(target.threadId, target.environmentId),
      )?.shell;
      // The row describes the child conversation, including queued follow-ups
      // and their outcomes. A child without an app run still uses its task.
      addEdge({
        sourceThreadId: ownerThreadId,
        sourceEnvironmentId: null,
        targetThreadId: target.threadId,
        kind: "subagent",
        status:
          threadRelationshipLiveStatus(child, subagent.remoteChild) ??
          child?.activityRunStatus ??
          (child?.latestRunId != null && !isOrchestrationV2WorkActive(subagent.status)
            ? child.status
            : subagent.remoteChild?.snapshot !== undefined &&
                subagent.remoteChild.snapshot.workState !== "result_available"
              ? "running"
              : (subagent.remoteChild?.latestResult?.status ??
                orchestrationV2SubagentDisplayStatus(subagent))),
        targetEnvironmentId: target.environmentId,
      });
    }
    for (const transfer of input.projection.contextTransfers) {
      if (transfer.sourceThreadId === transfer.targetThreadId) continue;
      addEdge({
        sourceThreadId: transfer.sourceThreadId,
        sourceEnvironmentId: null,
        targetThreadId: transfer.targetThreadId,
        kind: "transfer",
        // A fork's transfer stays pending until the fork's first turn starts, so the fork is idle, not queued.
        status:
          transfer.type === "fork" && transfer.status === "pending" ? "idle" : transfer.status,
        targetEnvironmentId: null,
      });
    }
  }

  return { nodes, edges: [...edgesByKey.values()] };
}

function relatedNodeRef(
  edge: ThreadRelationshipEdge,
  currentThreadId: ThreadId,
  currentEnvironmentId: EnvironmentId | null,
): { readonly threadId: ThreadId; readonly environmentId: EnvironmentId | null } | null {
  if (
    edge.sourceThreadId === currentThreadId &&
    edge.sourceEnvironmentId === currentEnvironmentId
  ) {
    return { threadId: edge.targetThreadId, environmentId: edge.targetEnvironmentId };
  }
  if (
    edge.targetThreadId === currentThreadId &&
    edge.targetEnvironmentId === currentEnvironmentId
  ) {
    return { threadId: edge.sourceThreadId, environmentId: edge.sourceEnvironmentId };
  }
  return null;
}

export function immediateThreadRelationships(
  graph: ThreadRelationshipGraph,
  threadId: ThreadId,
): ReadonlyArray<ThreadRelationshipWalkRow> {
  const visited = new Set<string>();
  const rows: ThreadRelationshipWalkRow[] = [];

  for (const edge of graph.edges) {
    const related = relatedNodeRef(edge, threadId, null);
    if (related === null) continue;
    const relatedKey = threadRelationshipNodeKey(related.threadId, related.environmentId);
    if (visited.has(relatedKey)) continue;
    visited.add(relatedKey);
    rows.push({
      threadId: related.threadId,
      environmentId: related.environmentId,
      fromThreadId: threadId,
      depth: 1,
      edge,
    });
  }

  return rows;
}

export function isParentThreadRelationship(
  edge: ThreadRelationshipEdge,
  currentThreadId: ThreadId,
): boolean {
  // The current thread is the graph's local root, so a same-id child in a
  // linked environment (target environment set) is not its parent edge:
  // bare id equality would misclassify that child as the parent.
  return (
    edge.kind !== "transfer" &&
    edge.targetThreadId === currentThreadId &&
    edge.targetEnvironmentId === null
  );
}

export function threadRelationshipLiveStatusLabel(
  status: string | null,
  resolve: M = mSource,
): string | null {
  switch (status) {
    case "awaiting_approval":
      return resolve(msg("Awaiting approval"));
    case "awaiting_input":
      return resolve(msg("Awaiting input"));
    case "background_active":
      return resolve(msg("Background active"));
    default:
      return null;
  }
}

export function threadRelationshipLiveStatus(
  thread:
    | (Pick<
        OrchestrationV2ThreadShell,
        "activityRunStatus" | "pendingBackgroundTasks" | "remotePendingRequest"
      > & {
        readonly pendingRuntimeRequest?: OrchestrationV2ThreadShell["pendingRuntimeRequest"];
        readonly status: OrchestrationV2ThreadShell["status"] | null;
      })
    | null
    | undefined,
  remoteChild?: OrchestrationV2Subagent["remoteChild"],
): "awaiting_approval" | "awaiting_input" | "background_active" | null {
  const request = thread?.pendingRuntimeRequest;
  const kind = request?.blocking === false ? null : request?.kind;
  const remoteRequests =
    thread == null
      ? (remoteChild?.snapshot?.requests ?? []).filter((request) => request.responseType === "live")
      : [];
  if (
    isApprovalRequestKind(kind) ||
    thread?.remotePendingRequest === "approval" ||
    remoteRequests.some((request) => isApprovalRequestKind(request.kind))
  )
    return "awaiting_approval";
  if (
    kind === "user_input" ||
    thread?.remotePendingRequest === "user_input" ||
    remoteRequests.some((request) => request.kind === "user_input")
  )
    return "awaiting_input";
  if (
    !thread?.activityRunStatus &&
    !["queued", "preparing", "starting", "running"].includes(thread?.status ?? "") &&
    ((thread?.pendingBackgroundTasks?.length ?? 0) > 0 ||
      (thread == null && remoteChild?.snapshot?.workState === "waiting_for_children"))
  )
    return "background_active";
  return null;
}

export function threadRelationshipRowStatus(
  graph: ThreadRelationshipGraph,
  row: Pick<ThreadRelationshipWalkRow, "threadId" | "environmentId" | "edge">,
): string | null {
  const thread = getThreadRelationshipNode(graph, row.threadId, row.environmentId)?.thread;
  if (row.edge.kind !== "transfer") {
    const liveStatus = threadRelationshipLiveStatus(thread);
    if (liveStatus !== null) return liveStatus;
  }
  if (
    row.edge.kind === "transfer" ||
    (row.threadId === row.edge.targetThreadId && row.environmentId === row.edge.targetEnvironmentId)
  ) {
    return row.edge.status;
  }
  return thread?.activityRunStatus ?? thread?.status ?? null;
}

function threadCreatedAtMillis(node: ThreadRelationshipNode | undefined): number | null {
  const createdAt: unknown = node?.thread?.createdAt;
  if (!DateTime.isDateTime(createdAt)) return null;
  const millis = DateTime.toEpochMillis(createdAt);
  return Number.isFinite(millis) ? millis : null;
}

/**
 * Web pins the parent and distinct merge-back target before newest-created-first ordering.
 * Mobile does not share this exception; do not reuse it as the canonical relationship order.
 */
export function orderWebThreadLineageRows(input: {
  readonly graph: ThreadRelationshipGraph;
  readonly rows: ReadonlyArray<ThreadRelationshipWalkRow>;
  readonly currentThreadId: ThreadId;
  readonly mergeTargetThreadId: ThreadId | null;
}): ReadonlyArray<ThreadRelationshipWalkRow> {
  const pinRank = (row: ThreadRelationshipWalkRow): number => {
    if (isParentThreadRelationship(row.edge, input.currentThreadId)) return 0;
    // The merge target is a local thread; a same-id child in a linked
    // environment must not inherit its pin.
    if (row.threadId === input.mergeTargetThreadId && row.environmentId === null) return 1;
    return 2;
  };

  return [...input.rows].sort((left, right) => {
    const rankDelta = pinRank(left) - pinRank(right);
    if (rankDelta !== 0) return rankDelta;
    const leftCreatedAt = threadCreatedAtMillis(
      getThreadRelationshipNode(input.graph, left.threadId, left.environmentId),
    );
    const rightCreatedAt = threadCreatedAtMillis(
      getThreadRelationshipNode(input.graph, right.threadId, right.environmentId),
    );
    if (leftCreatedAt !== rightCreatedAt) {
      if (leftCreatedAt === null) return 1;
      if (rightCreatedAt === null) return -1;
      return rightCreatedAt - leftCreatedAt;
    }
    if (left.threadId !== right.threadId) return left.threadId < right.threadId ? -1 : 1;
    const leftEnv = left.environmentId ?? "";
    const rightEnv = right.environmentId ?? "";
    return leftEnv < rightEnv ? -1 : leftEnv > rightEnv ? 1 : 0;
  });
}
