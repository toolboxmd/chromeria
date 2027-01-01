import { makeRawThreadShell } from "../../test-fixtures";
import { describe, expect, it } from "vite-plus/test";
import {
  deriveWorkflowGroups,
  projectedSubagentsToRuntime,
} from "@t3tools/client-runtime/state/subagentRuntime";
import type { OrchestrationV2SubagentWorkflow } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";

import { resolveSubagentRowPresentation, workflowRail } from "./threadAgentsPresentation";

const base = {
  title: null,
  prompt: "Audit the timestamps",
  status: "running" as const,
  result: null,
  childThreadId: "thread-child" as never,
};

describe("resolveSubagentRowPresentation", () => {
  it("leads with the result once the agent has settled", () => {
    const row = resolveSubagentRowPresentation({
      ...base,
      status: "completed",
      progress: "Reading files",
      result: "Found two\n  problems",
    });

    expect(row.detail).toBe("Found two problems");
    expect(row.tone).toBe("completed");
    expect(row.statusLabel).toBe("Completed");
  });

  it.each(["working", "waiting_for_children"] as const)(
    "prefers a cleared destination shell to an older %s snapshot",
    (workState) => {
      const remote = {
        ...base,
        status: "completed" as const,
        childThreadId: null,
        remoteChild: {
          environmentId: "remote" as never,
          threadId: "child" as never,
          label: "Remote",
          availability: "current" as const,
          snapshot: { workState } as never,
        },
      };
      expect(resolveSubagentRowPresentation(remote).live).toBe(true);
      const row = resolveSubagentRowPresentation(
        remote,
        true,
        makeRawThreadShell({
          status: "completed",
          activityRunStatus: null,
          pendingBackgroundTasks: [],
        }),
      );
      expect(row.live).toBe(false);
      expect(row.statusLabel).toBe("Completed");
      expect(row.tone).toBe("completed");
    },
  );

  it("offers the thread of a child delegated to a linked environment once attached", () => {
    const remote = {
      ...base,
      childThreadId: null,
      remoteChild: {
        environmentId: "environment-cavallo" as never,
        threadId: "thread-remote" as never,
        label: "cavallo",
      },
    };
    expect(resolveSubagentRowPresentation(remote).canOpenThread).toBe(true);
    expect(
      resolveSubagentRowPresentation({
        ...remote,
        remoteChild: { environmentId: "environment-cavallo" as never, label: "cavallo" },
      }).canOpenThread,
    ).toBe(false);
  });
});

type WorkflowAgent = OrchestrationV2SubagentWorkflow["agents"][number];

const workflowRailOf = (
  agents: ReadonlyArray<WorkflowAgent>,
  status: "running" | "completed" = "running",
) =>
  workflowRail(
    deriveWorkflowGroups(
      projectedSubagentsToRuntime([
        {
          id: "workflow",
          title: "Mobile Stop review",
          prompt: "",
          model: null,
          status,
          result: null,
          startedAt: DateTime.makeUnsafe("2026-08-01T10:00:00.000Z"),
          completedAt: null,
          updatedAt: DateTime.makeUnsafe("2026-08-01T10:00:05.000Z"),
          workflow: {
            phases: [
              { index: 0, title: "Inspect" },
              { index: 1, title: "Verify" },
              { index: 2, title: "Report" },
            ],
            agents,
          },
        },
      ]),
    )[0]!,
  );

const agent = (
  index: number,
  phaseIndex: number | undefined,
  state: WorkflowAgent["state"],
  overrides: Partial<WorkflowAgent> = {},
): WorkflowAgent => ({
  index,
  label: `agent ${index}`,
  state,
  ...(phaseIndex === undefined ? {} : { phaseIndex }),
  ...overrides,
});

describe("workflowRail", () => {
  it("keeps declared phases without agents and gives unphased agents a stop", () => {
    const rail = workflowRailOf([
      agent(1, 0, "completed"),
      agent(2, 1, "running"),
      agent(3, undefined, "queued"),
    ]);

    expect(rail.map((item) => [item.title, item.tone, item.members.length])).toEqual([
      ["Inspect", "completed", 1],
      ["Verify", "working", 1],
      ["Report", "queued", 0],
      ["Other", "queued", 1],
    ]);
  });
});
