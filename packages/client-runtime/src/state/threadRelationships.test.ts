import { describe, expect, it } from "vite-plus/test";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import {
  deriveThreadRelationshipGraph,
  getThreadRelationshipNode,
  immediateThreadRelationships,
  isParentThreadRelationship,
  orderWebThreadLineageRows,
  resolveMergeBackTargetThreadId,
  selectLatestSubagentsByChildThread,
  threadRelationshipRowStatus,
  threadRelationshipLiveStatus,
} from "./threadRelationships.ts";

describe("thread relationships", () => {
  it.each([
    ["running", "completed"],
    ["completed", "running"],
  ])("keeps parent %s independent of child %s", (parentStatus, childStatus) => {
    const parent = ThreadId.make("parent");
    const child = ThreadId.make("child");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        {
          id: parent,
          activityRunStatus: parentStatus,
          status: "cancelled",
          lineage: { parentThreadId: null },
        },
        {
          id: child,
          activityRunStatus: childStatus,
          lineage: { parentThreadId: parent, relationshipToParent: "fork" },
        },
      ] as never,
      projection: null,
    });
    expect(threadRelationshipRowStatus(graph, immediateThreadRelationships(graph, child)[0]!)).toBe(
      parentStatus,
    );
    expect(
      threadRelationshipRowStatus(graph, immediateThreadRelationships(graph, parent)[0]!),
    ).toBe(childStatus);
  });

  it.each([
    [{ pendingRuntimeRequest: { kind: "command" } }, "awaiting_approval"],
    [{ pendingRuntimeRequest: { kind: "file-read" } }, "awaiting_approval"],
    [{ pendingRuntimeRequest: { kind: "file-change" } }, "awaiting_approval"],
    [{ pendingRuntimeRequest: { kind: "mcp-elicitation" } }, "awaiting_approval"],
    [{ pendingRuntimeRequest: { kind: "permission" } }, "awaiting_approval"],
    [{ pendingRuntimeRequest: { kind: "user_input" } }, "awaiting_input"],
    [{ pendingRuntimeRequest: { kind: "user_input", blocking: false } }, "completed"],
    [{ remotePendingRequest: "approval" }, "awaiting_approval"],
    [{ remotePendingRequest: "user_input" }, "awaiting_input"],
    [{ pendingBackgroundTasks: [{ taskId: "bg", kind: "command" }] }, "background_active"],
    [{ pendingBackgroundTasks: [{ taskId: "monitor", kind: "monitor" }] }, "background_active"],
    [{ pendingBackgroundTasks: [] }, "completed"],
    [
      { activityRunStatus: "running", pendingBackgroundTasks: [{ taskId: "bg", kind: "command" }] },
      "running",
    ],
    [
      {
        pendingRuntimeRequest: { kind: "command" },
        pendingBackgroundTasks: [{ taskId: "bg", kind: "command" }],
      },
      "awaiting_approval",
    ],
  ])("presents live child state %j as %s and clears it with the shell", (state, expected) => {
    const parent = ThreadId.make("parent");
    const child = ThreadId.make("child");
    const derive = (live: object, includeTask = true) =>
      deriveThreadRelationshipGraph({
        threads: [
          { id: parent, status: "idle", lineage: { parentThreadId: null } },
          {
            id: child,
            status: "completed",
            latestRunId: "run",
            activityRunStatus: null,
            pendingRuntimeRequest: null,
            pendingBackgroundTasks: [],
            lineage: { parentThreadId: parent, relationshipToParent: "subagent" },
            ...live,
          },
        ] as never,
        projection: includeTask
          ? ({
              thread: { id: parent },
              subagents: [{ childThreadId: child, status: "completed" }],
              contextTransfers: [],
            } as never)
          : null,
      });
    expect(derive(state, false).edges[0]?.status).toBe(expected);
    const graph = derive(state);
    expect(
      threadRelationshipRowStatus(graph, immediateThreadRelationships(graph, parent)[0]!),
    ).toBe(expected);
    const cleared = derive({});
    expect(
      threadRelationshipRowStatus(cleared, immediateThreadRelationships(cleared, parent)[0]!),
    ).toBe("completed");
  });

  it.each([
    [
      { requests: [{ kind: "command", responseType: "live" }], workState: "working" },
      "awaiting_approval",
    ],
    [
      { requests: [{ kind: "user_input", responseType: "live" }], workState: "working" },
      "awaiting_input",
    ],
    [{ requests: [{ kind: "user_input", responseType: "message" }], workState: "working" }, null],
    [{ requests: [], workState: "waiting_for_children" }, "background_active"],
    [{ requests: [], workState: "result_available" }, null],
  ])("presents a remote snapshot without a shell: %j", (snapshot, expected) => {
    expect(threadRelationshipLiveStatus(null, { snapshot } as never)).toBe(expected);
    expect(
      threadRelationshipLiveStatus(
        { status: "completed", pendingRuntimeRequest: null } as never,
        { snapshot } as never,
      ),
    ).toBeNull();
  });

  it("does not label a missing parent with its child's running status", () => {
    const parent = ThreadId.make("missing-parent");
    const child = ThreadId.make("child");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        {
          id: child,
          status: "running",
          lineage: { parentThreadId: parent, relationshipToParent: "subagent" },
        },
      ] as never,
      projection: null,
    });
    expect(
      threadRelationshipRowStatus(graph, immediateThreadRelationships(graph, child)[0]!),
    ).toBeNull();
  });

  it.each(["fork", "subagent"] as const)(
    "keeps the parent edge of an opened %s omitted from the shell",
    (relationshipToParent) => {
      const parent = ThreadId.make("parent");
      const child = ThreadId.make("omitted-child");
      const projection = {
        thread: {
          id: child,
          forkedFrom:
            relationshipToParent === "fork"
              ? { type: "run", threadId: parent, runId: "source-run" }
              : null,
          lineage: { rootThreadId: parent, parentThreadId: parent, relationshipToParent },
        },
        subagents: [],
        contextTransfers: [],
      } as never;
      const graph = deriveThreadRelationshipGraph({ threads: [], projection });
      expect(immediateThreadRelationships(graph, child)).toEqual([
        expect.objectContaining({
          threadId: parent,
          edge: expect.objectContaining({
            sourceThreadId: parent,
            targetThreadId: child,
            kind: relationshipToParent,
          }),
        }),
      ]);
      expect(resolveMergeBackTargetThreadId(projection)).toBe(
        relationshipToParent === "fork" ? parent : null,
      );
    },
  );

  it("keeps an older activity run visible over a newer cancelled run", () => {
    const parent = ThreadId.make("thread-parent");
    const child = ThreadId.make("thread-child");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        {
          id: child,
          title: "Active child",
          activityRunStatus: "running",
          status: "cancelled",
          forkedFrom: { type: "run", threadId: parent, runId: "run-parent" },
          lineage: {
            rootThreadId: parent,
            parentThreadId: parent,
            relationshipToParent: "subagent",
          },
        },
      ] as never,
      projection: null,
    });

    expect(graph.edges).toEqual([
      expect.objectContaining({ targetThreadId: child, status: "running" }),
    ]);
  });

  it("keeps missing parents and cycles navigable without recursive traversal", () => {
    const root = ThreadId.make("thread-root");
    const child = ThreadId.make("thread-child");
    const missing = ThreadId.make("thread-missing");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        {
          id: root,
          title: "Root",
          status: "completed",
          forkedFrom: { type: "run", threadId: child, runId: "run-cycle" },
          lineage: { rootThreadId: root, parentThreadId: child, relationshipToParent: "fork" },
        },
        {
          id: child,
          title: "Child",
          status: "completed",
          forkedFrom: { type: "run", threadId: missing, runId: "run-missing" },
          lineage: { rootThreadId: root, parentThreadId: missing, relationshipToParent: "fork" },
        },
      ] as never,
      projection: null,
    });

    expect(graph.nodes.get(missing)?.missing).toBe(true);
    expect(immediateThreadRelationships(graph, root).map(({ threadId }) => threadId)).toEqual([
      child,
    ]);
  });

  it("combines subagent and transfer edges with archived shell state", () => {
    const parent = ThreadId.make("thread-parent");
    const child = ThreadId.make("thread-child");
    const transferTarget = ThreadId.make("thread-transfer");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        {
          id: parent,
          title: "Parent",
          status: "completed",
          archivedAt: null,
          forkedFrom: null,
          lineage: { rootThreadId: parent, parentThreadId: null, relationshipToParent: null },
        },
        {
          id: child,
          title: "Subagent",
          status: "completed",
          archivedAt: "2026-06-24T00:00:00.000Z",
          forkedFrom: null,
          lineage: {
            rootThreadId: parent,
            parentThreadId: parent,
            relationshipToParent: "subagent",
          },
        },
      ] as never,
      projection: {
        thread: { id: parent },
        subagents: [{ childThreadId: child, status: "completed" }],
        contextTransfers: [
          {
            sourceThreadId: child,
            targetThreadId: transferTarget,
            status: "completed",
          },
        ],
      } as never,
    });

    expect(graph.nodes.get(child)?.thread?.archivedAt).not.toBeNull();
    expect(graph.nodes.get(transferTarget)?.missing).toBe(true);
    expect(graph.edges).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          sourceThreadId: parent,
          targetThreadId: child,
          kind: "subagent",
        }),
        expect.objectContaining({
          sourceThreadId: child,
          targetThreadId: transferTarget,
          kind: "transfer",
        }),
      ]),
    );
  });

  it("links a remote delegated child through remoteChild, not childThreadId", () => {
    const parent = ThreadId.make("thread-parent");
    const child = ThreadId.make("thread-remote-child");
    const remoteEnvironment = EnvironmentId.make("environment-cavallo");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        { id: parent, status: "running", forkedFrom: null, lineage: { parentThreadId: null } },
      ] as never,
      projection: {
        thread: { id: parent },
        subagents: [
          {
            childThreadId: null,
            remoteChild: {
              environmentId: remoteEnvironment,
              threadId: child,
              label: "cavallo",
            },
            status: "running",
          },
        ],
        contextTransfers: [],
      } as never,
    });

    expect(graph.edges).toEqual([
      expect.objectContaining({
        sourceThreadId: parent,
        targetThreadId: child,
        kind: "subagent",
        status: "running",
        targetEnvironmentId: remoteEnvironment,
      }),
    ]);
    expect(getThreadRelationshipNode(graph, child, remoteEnvironment)?.environmentId).toBe(
      remoteEnvironment,
    );
    expect(getThreadRelationshipNode(graph, child)).toBeUndefined();
    const row = immediateThreadRelationships(graph, parent)[0]!;
    expect(row.environmentId).toBe(remoteEnvironment);
    expect(threadRelationshipRowStatus(graph, row)).toBe("running");
  });

  it("shows later destination work without a saved destination shell and preserves the original result", () => {
    const parent = ThreadId.make("source-parent");
    const child = ThreadId.make("destination-child");
    const environment = EnvironmentId.make("destination-without-connection");
    const task = {
      childThreadId: null,
      remoteChild: {
        environmentId: environment,
        threadId: child,
        label: "B",
        snapshot: { workState: "waiting_for_children" },
        stop: { requestId: "earlier-stop", state: "confirmed" },
      },
      status: "completed",
      result: "immutable original",
    };
    const graph = deriveThreadRelationshipGraph({
      threads: [{ id: parent, status: "completed", lineage: { parentThreadId: null } }] as never,
      projection: { thread: { id: parent }, subagents: [task], contextTransfers: [] } as never,
    });
    const row = immediateThreadRelationships(graph, parent)[0]!;
    expect(row.environmentId).toBe(environment);
    expect(threadRelationshipRowStatus(graph, row)).toBe("background_active");
    expect(getThreadRelationshipNode(graph, child)).toBeUndefined();
    expect(task.result).toBe("immutable original");
  });

  it.each([
    ["running", "running"],
    ["rolled_back", "interrupted"],
  ])(
    "shows a remote child shell activity %s as %s after its delegated task settled",
    (childActivity, expected) => {
      const parent = ThreadId.make("thread-parent");
      const child = ThreadId.make("thread-remote-child");
      const remoteEnvironment = EnvironmentId.make("environment-cavallo");
      const graph = deriveThreadRelationshipGraph({
        threads: [
          { id: parent, status: "running", forkedFrom: null, lineage: { parentThreadId: null } },
          {
            shell: {
              id: child,
              title: "Remote child",
              status: "completed",
              activityRunStatus: childActivity,
              forkedFrom: null,
              lineage: { parentThreadId: null, relationshipToParent: null },
            },
            environmentId: remoteEnvironment,
          },
        ] as never,
        projection: {
          thread: { id: parent },
          subagents: [
            {
              childThreadId: null,
              remoteChild: {
                environmentId: remoteEnvironment,
                threadId: child,
                label: "cavallo",
              },
              status: "completed",
            },
          ],
          contextTransfers: [],
        } as never,
      });

      const row = immediateThreadRelationships(graph, parent)[0]!;
      expect(threadRelationshipRowStatus(graph, row)).toBe(expected);
      expect(getThreadRelationshipNode(graph, child, remoteEnvironment)?.thread?.title).toBe(
        "Remote child",
      );
    },
  );

  it("keeps same-id threads in different environments as separate rows", () => {
    const parent = ThreadId.make("thread-parent");
    const shared = ThreadId.make("thread-shared");
    const cavallo = EnvironmentId.make("environment-cavallo");
    const bestia = EnvironmentId.make("environment-bestia");
    const remoteShell = (environmentId: EnvironmentId, title: string, status: string) => ({
      shell: {
        id: shared,
        title,
        status,
        activityRunStatus: status,
        forkedFrom: null,
        lineage: { parentThreadId: null, relationshipToParent: null },
      },
      environmentId,
    });
    const graph = deriveThreadRelationshipGraph({
      threads: [
        { id: parent, status: "running", forkedFrom: null, lineage: { parentThreadId: null } },
        remoteShell(cavallo, "Cavallo child", "running"),
        remoteShell(bestia, "Bestia child", "completed"),
      ] as never,
      projection: {
        thread: { id: parent },
        subagents: [
          {
            childThreadId: null,
            remoteChild: { environmentId: cavallo, threadId: shared, label: "cavallo" },
            status: "running",
          },
          {
            childThreadId: null,
            remoteChild: { environmentId: bestia, threadId: shared, label: "bestia" },
            status: "completed",
          },
        ],
        contextTransfers: [],
      } as never,
    });

    const rows = immediateThreadRelationships(graph, parent);
    expect(rows).toHaveLength(2);
    expect(rows.map((row) => row.environmentId)).toEqual([cavallo, bestia]);
    expect(getThreadRelationshipNode(graph, shared, cavallo)?.thread?.title).toBe("Cavallo child");
    expect(getThreadRelationshipNode(graph, shared, bestia)?.thread?.title).toBe("Bestia child");
    expect(rows.map((row) => threadRelationshipRowStatus(graph, row))).toEqual([
      "running",
      "completed",
    ]);
  });

  it("does not classify a same-id remote child as the current thread's parent", () => {
    const shared = ThreadId.make("thread-shared");
    const remoteEnvironment = EnvironmentId.make("environment-cavallo");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        { id: shared, status: "running", forkedFrom: null, lineage: { parentThreadId: null } },
      ] as never,
      projection: {
        thread: { id: shared },
        subagents: [
          {
            childThreadId: null,
            remoteChild: {
              environmentId: remoteEnvironment,
              threadId: shared,
              label: "cavallo",
            },
            status: "running",
          },
        ],
        contextTransfers: [],
      } as never,
    });

    const row = immediateThreadRelationships(graph, shared)[0]!;
    expect(row.environmentId).toBe(remoteEnvironment);
    expect(isParentThreadRelationship(row.edge, shared)).toBe(false);
    expect(threadRelationshipRowStatus(graph, row)).toBe("running");
  });

  it("keeps an unattached remote launch rowless until its thread is known", () => {
    const parent = ThreadId.make("thread-parent");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        { id: parent, status: "running", forkedFrom: null, lineage: { parentThreadId: null } },
      ] as never,
      projection: {
        thread: { id: parent },
        subagents: [
          {
            childThreadId: null,
            remoteChild: {
              environmentId: EnvironmentId.make("environment-cavallo"),
              label: "cavallo",
            },
            status: "running",
          },
        ],
        contextTransfers: [],
      } as never,
    });

    expect(graph.edges).toEqual([]);
  });

  it("keeps the live shell when an archived snapshot contains the same thread id", () => {
    const parent = ThreadId.make("thread-parent");
    const staleParent = ThreadId.make("thread-stale-parent");
    const child = ThreadId.make("thread-child");
    const liveChild = {
      id: child,
      title: "Live child",
      status: "running",
      archivedAt: null,
      forkedFrom: { type: "run", threadId: parent, runId: "run-live" },
      lineage: {
        rootThreadId: parent,
        parentThreadId: parent,
        relationshipToParent: "fork",
      },
    } as const;
    const staleArchivedChild = {
      ...liveChild,
      title: "Stale archived child",
      status: "completed",
      archivedAt: "2026-06-24T00:00:00.000Z",
      forkedFrom: { type: "run", threadId: staleParent, runId: "run-stale" },
      lineage: {
        rootThreadId: staleParent,
        parentThreadId: staleParent,
        relationshipToParent: "fork",
      },
    } as const;

    const graph = deriveThreadRelationshipGraph({
      threads: [liveChild, staleArchivedChild] as never,
      projection: null,
    });

    expect(graph.nodes.get(child)?.thread).toMatchObject({
      title: "Live child",
      status: "running",
      archivedAt: null,
    });
    expect(graph.edges).toEqual([
      expect.objectContaining({
        sourceThreadId: parent,
        targetThreadId: child,
      }),
    ]);
    expect(graph.nodes.has(staleParent)).toBe(false);
  });

  it("resolves merge-back only for forks and prefers the recorded fork source", () => {
    const source = ThreadId.make("thread-source");
    const fallbackParent = ThreadId.make("thread-parent");
    const fork = ThreadId.make("thread-fork");

    expect(
      resolveMergeBackTargetThreadId({
        thread: {
          id: fork,
          forkedFrom: { type: "run", threadId: source, runId: "run-source" },
          lineage: {
            rootThreadId: source,
            parentThreadId: fallbackParent,
            relationshipToParent: "fork",
          },
        },
      } as never),
    ).toBe(source);
    expect(
      resolveMergeBackTargetThreadId({
        thread: {
          id: fork,
          forkedFrom: null,
          lineage: {
            rootThreadId: source,
            parentThreadId: fallbackParent,
            relationshipToParent: "fork",
          },
        },
      } as never),
    ).toBe(fallbackParent);
    expect(
      resolveMergeBackTargetThreadId({
        thread: {
          id: fork,
          forkedFrom: null,
          lineage: {
            rootThreadId: source,
            parentThreadId: fallbackParent,
            relationshipToParent: "subagent",
          },
        },
      } as never),
    ).toBeNull();
  });
});

const current = ThreadId.make("thread-current");

function forkShell(input: {
  readonly id: ThreadId;
  readonly parentThreadId: ThreadId | null;
  readonly createdAt?: string;
  readonly updatedAt?: string;
  readonly status?: string;
}) {
  return {
    id: input.id,
    title: input.id,
    status: input.status ?? "completed",
    archivedAt: null,
    forkedFrom:
      input.parentThreadId === null
        ? null
        : { type: "run", threadId: input.parentThreadId, runId: `run-${input.id}` },
    lineage: {
      rootThreadId: input.parentThreadId ?? input.id,
      parentThreadId: input.parentThreadId,
      relationshipToParent: input.parentThreadId === null ? null : "fork",
    },
    createdAt: input.createdAt === undefined ? undefined : DateTime.makeUnsafe(input.createdAt),
    updatedAt: DateTime.makeUnsafe(input.updatedAt ?? "2026-06-20T00:00:00.000Z"),
  };
}

function orderedLineageIds(input: {
  readonly threads: ReadonlyArray<unknown>;
  readonly mergeTargetThreadId?: ThreadId | null;
  readonly projection?: unknown;
}): ReadonlyArray<ThreadId> {
  const graph = deriveThreadRelationshipGraph({
    threads: input.threads as never,
    projection: (input.projection ?? null) as never,
  });
  return orderWebThreadLineageRows({
    graph,
    rows: immediateThreadRelationships(graph, current),
    currentThreadId: current,
    mergeTargetThreadId: input.mergeTargetThreadId ?? null,
  }).map(({ threadId }) => threadId);
}

describe("web thread lineage ordering", () => {
  it("does not reorder when related-thread activity arrives", () => {
    const first = ThreadId.make("thread-fork-a");
    const second = ThreadId.make("thread-fork-b");
    const third = ThreadId.make("thread-fork-c");
    const before = orderedLineageIds({
      threads: [
        forkShell({ id: current, parentThreadId: null, createdAt: "2026-06-01T00:00:00.000Z" }),
        forkShell({ id: first, parentThreadId: current, createdAt: "2026-06-02T00:00:00.000Z" }),
        forkShell({ id: second, parentThreadId: current, createdAt: "2026-06-03T00:00:00.000Z" }),
        forkShell({ id: third, parentThreadId: current, createdAt: "2026-06-04T00:00:00.000Z" }),
      ],
    });

    const after = orderedLineageIds({
      threads: [
        forkShell({
          id: second,
          parentThreadId: current,
          createdAt: "2026-06-03T00:00:00.000Z",
          updatedAt: "2026-07-30T00:00:00.000Z",
          status: "running",
        }),
        forkShell({ id: third, parentThreadId: current, createdAt: "2026-06-04T00:00:00.000Z" }),
        forkShell({ id: current, parentThreadId: null, createdAt: "2026-06-01T00:00:00.000Z" }),
        forkShell({
          id: first,
          parentThreadId: current,
          createdAt: "2026-06-02T00:00:00.000Z",
          updatedAt: "2026-07-31T00:00:00.000Z",
          status: "failed",
        }),
      ],
    });

    expect(before).toEqual([third, second, first]);
    expect(after).toEqual(before);
  });

  it("pins the parent first and a distinct merge-back target second", () => {
    const parent = ThreadId.make("thread-parent");
    const mergeTarget = ThreadId.make("thread-merge-target");
    const newestFork = ThreadId.make("thread-newest-fork");

    expect(
      orderedLineageIds({
        threads: [
          forkShell({ id: parent, parentThreadId: null, createdAt: "2026-06-01T00:00:00.000Z" }),
          forkShell({
            id: current,
            parentThreadId: parent,
            createdAt: "2026-06-02T00:00:00.000Z",
          }),
          forkShell({
            id: mergeTarget,
            parentThreadId: current,
            createdAt: "2026-06-03T00:00:00.000Z",
          }),
          forkShell({
            id: newestFork,
            parentThreadId: current,
            createdAt: "2026-06-09T00:00:00.000Z",
          }),
        ],
        mergeTargetThreadId: mergeTarget,
      }),
    ).toEqual([parent, mergeTarget, newestFork]);
  });

  it("does not pin a same-id remote child as the merge-back target", () => {
    const parent = ThreadId.make("thread-parent");
    const newestFork = ThreadId.make("thread-newest-fork");
    const cavallo = EnvironmentId.make("environment-cavallo");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        forkShell({ id: parent, parentThreadId: null, createdAt: "2026-06-01T00:00:00.000Z" }),
        forkShell({ id: current, parentThreadId: parent, createdAt: "2026-06-02T00:00:00.000Z" }),
        forkShell({
          id: newestFork,
          parentThreadId: current,
          createdAt: "2026-06-09T00:00:00.000Z",
        }),
        {
          shell: forkShell({
            id: parent,
            parentThreadId: null,
            createdAt: "2026-06-03T00:00:00.000Z",
          }),
          environmentId: cavallo,
        },
      ] as never,
      projection: {
        thread: { id: current },
        subagents: [
          {
            childThreadId: null,
            remoteChild: { environmentId: cavallo, threadId: parent, label: "cavallo" },
            status: "running",
          },
        ],
        contextTransfers: [],
      } as never,
    });

    const ordered = orderWebThreadLineageRows({
      graph,
      rows: immediateThreadRelationships(graph, current),
      currentThreadId: current,
      mergeTargetThreadId: parent,
    }).map((row) => `${row.environmentId ?? "local"}:${row.threadId}`);

    expect(ordered).toEqual([`local:${parent}`, `local:${newestFork}`, `${cavallo}:${parent}`]);
  });

  it("sinks missing nodes and shells without a decoded createdAt", () => {
    const missingTransfer = ThreadId.make("thread-missing-transfer");
    const undated = ThreadId.make("thread-undated-fork");
    const dated = ThreadId.make("thread-dated-fork");

    expect(
      orderedLineageIds({
        threads: [
          forkShell({ id: current, parentThreadId: null, createdAt: "2026-06-01T00:00:00.000Z" }),
          forkShell({ id: undated, parentThreadId: current }),
          forkShell({ id: dated, parentThreadId: current, createdAt: "2026-06-02T00:00:00.000Z" }),
        ],
        projection: {
          thread: { id: current },
          subagents: [],
          contextTransfers: [
            { sourceThreadId: current, targetThreadId: missingTransfer, status: "completed" },
          ],
        },
      }),
    ).toEqual([dated, missingTransfer, undated]);
  });

  it("prefers a newer pending follow-up over a completed task, but keeps a running task over a queued follow-up stamped later", () => {
    const childA = ThreadId.make("thread-child-followup");
    const childB = ThreadId.make("thread-child-running");
    const earlier = DateTime.makeUnsafe("2026-06-01T10:00:00.000Z");
    const later = DateTime.makeUnsafe("2026-06-01T10:05:00.000Z");

    const selected = selectLatestSubagentsByChildThread([
      {
        id: "pending-after-completed",
        childThreadId: childA,
        status: "pending",
        startedAt: null,
        updatedAt: later,
      },
      {
        id: "completed-older",
        childThreadId: childA,
        status: "completed",
        startedAt: earlier,
        updatedAt: earlier,
      },
      {
        id: "queued-behind-running",
        childThreadId: childB,
        status: "pending",
        startedAt: later,
        updatedAt: later,
      },
      {
        id: "still-running",
        childThreadId: childB,
        status: "running",
        startedAt: earlier,
        updatedAt: earlier,
      },
    ]);

    expect(selected.get(childA)?.id).toBe("pending-after-completed");
    expect(selected.get(childB)?.id).toBe("still-running");

    const graph = deriveThreadRelationshipGraph({
      threads: [],
      projection: {
        thread: {
          id: current,
          forkedFrom: null,
          lineage: { rootThreadId: current, parentThreadId: null, relationshipToParent: null },
        },
        subagents: [
          {
            childThreadId: childA,
            status: "pending",
            startedAt: null,
            updatedAt: later,
          },
          {
            childThreadId: childA,
            status: "completed",
            startedAt: earlier,
            updatedAt: earlier,
          },
          {
            childThreadId: childB,
            status: "pending",
            startedAt: later,
            updatedAt: later,
          },
          {
            childThreadId: childB,
            status: "running",
            startedAt: earlier,
            updatedAt: earlier,
          },
        ],
        contextTransfers: [],
      } as never,
    });
    expect(graph.edges).toEqual([
      {
        sourceThreadId: current,
        sourceEnvironmentId: null,
        targetThreadId: childA,
        kind: "subagent",
        status: "pending",
        targetEnvironmentId: null,
      },
      {
        sourceThreadId: current,
        sourceEnvironmentId: null,
        targetThreadId: childB,
        kind: "subagent",
        status: "running",
        targetEnvironmentId: null,
      },
    ]);
  });
});
