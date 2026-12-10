import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadShell,
  type ScheduledTask,
} from "@t3tools/contracts";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import {
  compactT3McpToolOutput,
  SEND_TO_USER_MAX_LENGTH,
  SEND_TO_USER_STATUS_JOB_MAX_LENGTH,
  SEND_TO_USER_STATUS_MAX_LENGTH,
  statusLineFromToolItem,
} from "@t3tools/shared/toolOutput";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { McpSchema, McpServer } from "effect/ai";

import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";

const EPOCH = DateTime.makeUnsafe("2026-12-10T10:00:00.000Z");
const threadId = ThreadId.make("thread:status-lines");
const otherThreadId = ThreadId.make("thread:other");
const taskId = NodeId.make("task:worker-1");
const otherThreadTaskId = NodeId.make("task:other-thread");
const runGroupId = NodeId.make("group:review-1");
const scheduledTaskId = ScheduledTaskId.make("sched:daily-report");
const longScheduledTaskId = ScheduledTaskService.scheduledTaskIdForCommand(
  CommandId.make(
    `command:mcp:thread%3Aenv%3Astatus-lines:schedule-task:${encodeURIComponent("界".repeat(256))}`,
  ),
);
const otherThreadScheduledTaskId = ScheduledTaskId.make("sched:other-thread");
const otherProjectScheduledTaskId = ScheduledTaskId.make("sched:other-project");
const hugeScheduledTaskId = ScheduledTaskId.make(`sched:${"h".repeat(135_177)}`);
const linkedPrUrl = "https://github.com/toolboxmd/chromeria/pull/1259";
const branchPrUrl = "https://github.com/toolboxmd/chromeria/pull/1265";
const dismissedPrUrl = "https://github.com/toolboxmd/chromeria/pull/1200";

const scope: McpInvocationContext.McpInvocationScope = {
  environmentId: EnvironmentId.make("env:status-lines"),
  requestNamespace: "status-lines-session",
  thread: {
    threadId,
    providerSessionId: "status-lines-session",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  issuedAt: 0,
  capabilities: new Set(["orchestration"]),
};

const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "test", version: "1.0.0" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "test", version: "1.0.0" },
  },
  getClient: Effect.die("unused"),
});

const makeSubagent = (
  id: NodeId,
  ownerThreadId: ThreadId,
  overrides: Partial<OrchestrationV2Subagent> = {},
): OrchestrationV2Subagent => ({
  id,
  threadId: ownerThreadId,
  runId: RunId.make("run:1"),
  parentNodeId: NodeId.make("node:parent"),
  origin: "app_owned",
  createdBy: "agent",
  driver: ProviderDriverKind.make("codex"),
  providerInstanceId: ProviderInstanceId.make("codex"),
  providerThreadId: null,
  childThreadId: ThreadId.make(`child:${id}`),
  nativeTaskRef: null,
  prompt: "Work",
  title: "Worker",
  model: "gpt-5",
  status: "running",
  result: null,
  startedAt: EPOCH,
  completedAt: null,
  updatedAt: EPOCH,
  ...overrides,
});

const shell: OrchestrationV2ThreadShell = {
  ...McpToolAccessTestkit.liveThreadShell(threadId),
  pullRequests: [
    {
      host: "github.com",
      repository: "toolboxmd/chromeria",
      number: 1259,
      url: linkedPrUrl,
      source: "agent",
      linkedAt: "2026-12-10T10:00:00.000Z",
      snapshot: null,
      stack: null,
    },
    {
      host: "github.com",
      repository: "toolboxmd/chromeria",
      number: 1200,
      url: dismissedPrUrl,
      source: "stack-dismissed",
      linkedAt: "2026-12-10T09:00:00.000Z",
      snapshot: null,
      stack: null,
    },
  ],
  branchPullRequest: {
    projectId: ProjectId.make("project:mcp-test"),
    repository: "toolboxmd/chromeria",
    number: 1265,
    url: branchPrUrl,
  },
};

const subagents: ReadonlyArray<OrchestrationV2Subagent> = [
  makeSubagent(taskId, threadId),
  makeSubagent(NodeId.make("task:group-member-1"), threadId, { runGroupId }),
  makeSubagent(otherThreadTaskId, otherThreadId),
];

const makeScheduledTask = (
  id: ScheduledTaskId,
  overrides: Partial<ScheduledTask> = {},
): ScheduledTask => ({
  id,
  title: "Daily report",
  projectId: ProjectId.make("project:mcp-test"),
  threadId: null,
  prompt: "Generate daily report",
  schedule: { type: "fixed_time", timeOfDay: "08:00" },
  workspaceStrategy: { type: "root" },
  modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
  runtimeMode: "full-access",
  interactionMode: "default",
  createdBy: "agent",
  creationSource: "web",
  enabled: true,
  createdAt: "2026-12-10T08:00:00.000Z",
  updatedAt: "2026-12-10T08:00:00.000Z",
  nextRunAt: null,
  lastRunAt: null,
  lastRunStatus: "never",
  lastRunError: null,
  runCount: 0,
  ...overrides,
});

const scheduledTasks: ReadonlyArray<ScheduledTask> = [
  makeScheduledTask(scheduledTaskId),
  makeScheduledTask(longScheduledTaskId, {
    title: "Thread-bound check",
    projectId: ProjectId.make("project:other"),
    threadId,
  }),
  makeScheduledTask(otherThreadScheduledTaskId, {
    title: "Another thread schedule",
    threadId: otherThreadId,
  }),
  makeScheduledTask(otherProjectScheduledTaskId, {
    title: "Another project schedule",
    projectId: ProjectId.make("project:other"),
    threadId: null,
  }),
  makeScheduledTask(hugeScheduledTaskId, {
    title: "Unrenderably long schedule id",
    threadId: null,
  }),
];

const testLayer = McpHttpServer.layerMessageToolkit.pipe(
  Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
  Layer.provideMerge(McpProviderSessions.layer),
  Layer.provide(
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      hasReceipt: () => Effect.succeed(false),
      withAgentLinkLock: (_id, effect) => effect,
      getThreadShell: (id) => Effect.succeed(id === threadId ? shell : null),
      getThreadRecords: () => Effect.succeed({ subagents } as never),
    }),
  ),
  Layer.provide(
    Layer.mock(ScheduledTaskService.ScheduledTaskService)({
      list: () => Effect.succeed({ tasks: [...scheduledTasks] }),
    }),
  ),
);

const callSendToUser = (args: Record<string, unknown>) =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    return yield* server
      .callTool({ name: "send_to_user", arguments: args })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
  });

const parseFailure = (result: { readonly content: ReadonlyArray<unknown> }) => {
  const first = result.content[0] as { readonly text?: string } | undefined;
  return first?.text ? (JSON.parse(first.text) as Record<string, unknown>) : undefined;
};

it.effect("enforces 140-char status line limit while keeping 4,000-char plain messages", () =>
  Effect.gen(function* () {
    const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
    yield* mcpSessions.recoversSendToUserResults(scope.thread!.providerInstanceId);
    yield* mcpSessions.beginCodeModeExecute(threadId, "exec-limits");

    const plainMax = "a".repeat(SEND_TO_USER_MAX_LENGTH);
    const plainOk = yield* callSendToUser({ message: plainMax });
    expect(plainOk.isError).not.toBe(true);
    expect(plainOk.structuredContent).toEqual({
      sentMessage: plainMax,
      message: "Shown to the user. Don't repeat it.",
    });

    const plainTooLong = yield* callSendToUser({ message: `${plainMax}a` }).pipe(Effect.flip);
    expect(plainTooLong).toMatchObject({ _tag: "InvalidParams" });

    const statusMax = "b".repeat(SEND_TO_USER_STATUS_MAX_LENGTH);
    const statusOk = yield* callSendToUser({
      message: statusMax,
      status: { kind: "done" },
    });
    expect(statusOk.isError).not.toBe(true);
    expect(statusOk.structuredContent).toEqual({
      statusLine: { kind: "done", text: statusMax },
      message: "Status line shown. Don't repeat it.",
    });
    expect(
      yield* mcpSessions.takeToolResult(threadId, "send_to_user", {
        message: statusMax,
        status: { kind: "done" },
      }),
    ).toEqual({ statusLine: { kind: "done", text: statusMax } });
    yield* mcpSessions.endCodeModeExecute(threadId, "exec-limits");

    const statusTooLong = yield* callSendToUser({
      message: `${statusMax}b`,
      status: { kind: "done" },
    });
    expect(statusTooLong.isError).toBe(true);
    expect(parseFailure(statusTooLong)).toMatchObject({
      _tag: "OrchestratorMcpFailure",
      code: "invalid_request",
    });

    const statusBlank = yield* callSendToUser({
      message: "  \n\t  ",
      status: { kind: "changed" },
    });
    expect(statusBlank.isError).toBe(true);
    expect(parseFailure(statusBlank)).toMatchObject({
      _tag: "OrchestratorMcpFailure",
      code: "invalid_request",
    });

    const invalidKind = yield* callSendToUser({
      message: "Shipped",
      status: { kind: "shipped" },
    }).pipe(Effect.flip);
    expect(invalidKind).toMatchObject({ _tag: "InvalidParams" });
  }).pipe(Effect.provide(testLayer)),
);

it.effect("resolves known job references at the boundary and rejects unknown jobs", () =>
  Effect.gen(function* () {
    const delegated = yield* callSendToUser({
      message: "Worker\n  started",
      status: { kind: "started", job: taskId },
    });
    expect(delegated.isError).not.toBe(true);
    expect(delegated.structuredContent).toEqual({
      statusLine: {
        kind: "started",
        text: "Worker started",
        job: { kind: "delegated_task", id: taskId },
      },
      message: "Status line shown. Don't repeat it.",
    });

    const group = yield* callSendToUser({
      message: "Reviewers found 2 issues",
      status: { kind: "needs_you", job: runGroupId },
    });
    expect(group.isError).not.toBe(true);
    expect(group.structuredContent).toEqual({
      statusLine: {
        kind: "needs_you",
        text: "Reviewers found 2 issues",
        job: { kind: "run_group", id: runGroupId },
      },
      message: "Status line shown. Don't repeat it.",
    });

    const linkedPr = yield* callSendToUser({
      message: "PR 1259 checks failed",
      status: { kind: "failed", job: `${linkedPrUrl}/files` },
    });
    expect(linkedPr.isError).not.toBe(true);
    expect(linkedPr.structuredContent).toEqual({
      statusLine: {
        kind: "failed",
        text: "PR 1259 checks failed",
        job: { kind: "pull_request", id: linkedPrUrl },
      },
      message: "Status line shown. Don't repeat it.",
    });

    const branchPr = yield* callSendToUser({
      message: "PR 1265 merged",
      status: { kind: "done", job: branchPrUrl },
    });
    expect(branchPr.isError).not.toBe(true);
    expect(branchPr.structuredContent).toEqual({
      statusLine: {
        kind: "done",
        text: "PR 1265 merged",
        job: { kind: "pull_request", id: branchPrUrl },
      },
      message: "Status line shown. Don't repeat it.",
    });

    const scheduled = yield* callSendToUser({
      message: "New scheduled task: Daily report, 08:00",
      status: { kind: "changed", job: scheduledTaskId },
    });
    expect(scheduled.isError).not.toBe(true);
    expect(scheduled.structuredContent).toEqual({
      statusLine: {
        kind: "changed",
        text: "New scheduled task: Daily report, 08:00",
        job: { kind: "scheduled_task", id: scheduledTaskId },
      },
      message: "Status line shown. Don't repeat it.",
    });

    expect(longScheduledTaskId.length).toBeGreaterThan(2_048);
    expect(longScheduledTaskId.length).toBeLessThanOrEqual(SEND_TO_USER_STATUS_JOB_MAX_LENGTH);
    const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
    yield* mcpSessions.recoversSendToUserResults(scope.thread!.providerInstanceId);
    yield* mcpSessions.beginCodeModeExecute(threadId, "exec-jobs");
    const longScheduledArgs = {
      message: "New scheduled task: Thread-bound check",
      status: { kind: "changed", job: longScheduledTaskId },
    };
    const longScheduled = yield* callSendToUser(longScheduledArgs);
    expect(longScheduled.isError).not.toBe(true);
    const expectedLongStatusLine = {
      kind: "changed" as const,
      text: "New scheduled task: Thread-bound check",
      job: { kind: "scheduled_task" as const, id: longScheduledTaskId },
    };
    expect(longScheduled.structuredContent).toEqual({
      statusLine: expectedLongStatusLine,
      message: "Status line shown. Don't repeat it.",
    });
    const compacted = compactT3McpToolOutput(
      "t3-code.send_to_user",
      longScheduled.structuredContent,
    );
    expect(compacted).toEqual({ statusLine: expectedLongStatusLine });
    expect(
      statusLineFromToolItem({ toolName: "mcp__t3-code__send_to_user", output: compacted }),
    ).toEqual(expectedLongStatusLine);
    expect(
      statusLineFromToolItem({
        toolName: "mcp__t3-code__send_to_user",
        output: JSON.stringify(longScheduled.structuredContent),
      }),
    ).toEqual(expectedLongStatusLine);
    expect(yield* mcpSessions.takeToolResult(threadId, "send_to_user", longScheduledArgs)).toEqual({
      statusLine: expectedLongStatusLine,
    });
    yield* mcpSessions.endCodeModeExecute(threadId, "exec-jobs");

    // An existing schedule id longer than the shared round-trip boundary is rejected before
    // acknowledgment rather than acknowledged and dropped by compaction/parsing.
    expect(hugeScheduledTaskId.length).toBe(135_183);
    const hugeSchedule = yield* callSendToUser({
      message: "Huge schedule updated",
      status: { kind: "changed", job: hugeScheduledTaskId },
    });
    expect(hugeSchedule.isError).toBe(true);
    expect(parseFailure(hugeSchedule)).toMatchObject({
      _tag: "OrchestratorMcpFailure",
      code: "invalid_request",
    });

    const longUnknownJob = `sched:missing-${"z".repeat(3_000)}`;
    const longUnknown = yield* callSendToUser({
      message: "Done",
      status: { kind: "done", job: longUnknownJob },
    });
    expect(longUnknown.isError).toBe(true);
    const longUnknownFailure = parseFailure(longUnknown);
    expect(longUnknownFailure).toMatchObject({
      _tag: "OrchestratorMcpFailure",
      code: "task_not_found",
    });
    expect(String(longUnknownFailure?.message ?? "")).toContain("...");
    expect(String(longUnknownFailure?.message ?? "").length).toBeLessThan(350);

    for (const accessibleScheduleId of [otherProjectScheduledTaskId, otherThreadScheduledTaskId]) {
      const accepted = yield* callSendToUser({
        message: "Updated existing schedule",
        status: { kind: "changed", job: accessibleScheduleId },
      });
      expect(accepted.isError, accessibleScheduleId).not.toBe(true);
      expect(accepted.structuredContent, accessibleScheduleId).toEqual({
        statusLine: {
          kind: "changed",
          text: "Updated existing schedule",
          job: { kind: "scheduled_task", id: accessibleScheduleId },
        },
        message: "Status line shown. Don't repeat it.",
      });
    }

    for (const unknownJob of [
      "task:does-not-exist",
      "sched:does-not-exist",
      otherThreadTaskId,
      dismissedPrUrl,
      "https://github.com/toolboxmd/chromeria/pull/9999",
    ]) {
      const failed = yield* callSendToUser({
        message: "Done",
        status: { kind: "done", job: unknownJob },
      });
      expect(failed.isError, unknownJob).toBe(true);
      expect(parseFailure(failed), unknownJob).toMatchObject({
        _tag: "OrchestratorMcpFailure",
        code: "task_not_found",
      });
    }

    const blankJob = yield* callSendToUser({
      message: "Done",
      status: { kind: "done", job: "   " },
    });
    expect(blankJob.isError).toBe(true);
    expect(parseFailure(blankJob)).toMatchObject({
      _tag: "OrchestratorMcpFailure",
      code: "invalid_request",
    });
  }).pipe(Effect.provide(testLayer)),
);
